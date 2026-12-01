"""Background inbound-request jobs used by the drill page.

Threading model
---------------
A queued inbound job owns **no thread**: it is a plain object parked in the
pool's bounded wait queue (see :class:`webapp.pool.SwitchPool`).  Only when the
scheduler grants a slot does the pool invoke the job's grant callback, which
submits the actual database work to a fixed thread pool whose worker count
equals the connection-slot count.  Because a granted job has already left the
wait queue and there are only two slots, the number of live background threads
is bounded by the slot count no matter how many orders are queued.

Each running job opens a transaction, inserts one order and then *suspends*
until the operator commits or rolls it back.  The account shown for the job is
read from PostgreSQL itself (``current_user``) inside the open transaction, so
it reflects the connection that is really in use.

A job whose wait-queue deadline (20 seconds by default) passes before a slot is
granted is marked ``timeout`` by the scheduler, frees its waiting position and
can never execute afterwards.
"""

from __future__ import annotations

import itertools
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional

from .pool import (
    Account,
    Lease,
    PoolClosed,
    QueueFull,
    Slot,
    SwitchPool,
    Waiter,
)


class JobError(RuntimeError):
    """The job cannot perform the requested action in its current state."""


# queued    -- accepted, waiting in the bounded queue, owns no thread
# timeout   -- wait deadline passed before a slot was granted; never executes
# failed    -- rejected by shutdown, or its connection/transaction failed
# borrowed  -- slot granted, connection open
# suspended -- transaction open, holding an order until commit/rollback
# committing/aborting -- resolving
# committed/aborted   -- terminal
TERMINAL_STATES = {"timeout", "failed", "committed", "aborted"}


class InboundJob:
    def __init__(
        self,
        job_id: int,
        label: str,
        note: str,
        pool: SwitchPool,
        executor: ThreadPoolExecutor,
    ) -> None:
        self.id = job_id
        self.label = label
        self.note = note
        self._pool = pool
        self._executor = executor
        self._lock = threading.Lock()
        self._commit = threading.Event()
        self._action: Optional[str] = None
        self._cancel_requested = False
        self._slot: Optional[Slot] = None
        self._account: Optional[Account] = None
        self.state = "queued"
        self.account_label: Optional[str] = None
        self.db_user: Optional[str] = None
        self.order_no: Optional[str] = None
        self.error: Optional[str] = None
        self.created_at = time.time()
        self.suspended_at: Optional[float] = None
        self.resolved_at: Optional[float] = None

    # ------------------------------------------------------------- scheduler

    def on_granted(self, slot: Slot, account: Account) -> None:
        """Pool scheduler callback: a slot was reserved for this job.

        Runs on the single pool-driver thread and must not block.  The actual
        database work is handed to the fixed job executor, which is sized so a
        granted job always finds a free worker even when another worker is
        finishing a release around a connect or shutdown window.
        """
        with self._lock:
            if self.state != "queued":
                # Shutdown/expiry raced the grant.  Hand the slot straight back;
                # this job must never run.
                self._pool.release_reserved(slot)
                return
            self._slot = slot
            self._account = account
        try:
            self._executor.submit(self._run, slot, account)
        except RuntimeError:
            # Executor already shut down: nothing will consume this slot.
            with self._lock:
                if self.state == "queued":
                    self.state = "failed"
                    self.error = "应用正在退出，建连取消"
                    self.resolved_at = time.time()
            self._pool.release_reserved(slot)

    def on_expired(self, waiter: Waiter) -> None:
        """Pool scheduler callback: the wait deadline passed or pool closed."""
        with self._lock:
            if self.state != "queued":
                return
            self.resolved_at = time.time()
            if isinstance(waiter.error, PoolClosed):
                self.state = "failed"
                self.error = "应用关闭，排队取消"
            else:
                self.state = "timeout"
                self.error = "受理后等待名额超时，未执行入库"

    # ------------------------------------------------------------------ worker

    def _run(self, slot: Slot, account: Account) -> None:
        lease: Optional[Lease] = None
        conn: Any = None
        abandoned = False
        try:
            with self._lock:
                if self._cancel_requested:
                    # Shutdown happened while the slot was reserved but no
                    # connection was open yet: give the slot back immediately.
                    abandoned = True
                    self.state = "aborted"
                    self.resolved_at = time.time()
            if abandoned:
                self._pool.release_reserved(slot)
                return
            # Connect outside the pool lock: a slow handshake must not stall
            # status reads.
            conn = self._pool.open_connection(account)
            self._pool.mark_borrowed(slot, conn, account.label)
            lease = Lease(self._pool, slot)
            with self._lock:
                if self._cancel_requested:
                    abandoned = True
                else:
                    self.state = "borrowed"
                    self.account_label = account.label
            if abandoned:
                conn.rollback()
                return
            # Reading current_user from the server is the ground truth for the
            # "actual account used by this transaction".
            row = conn.execute("SELECT current_user").fetchone()
            db_user = str(row[0])
            order_no = f"ORD-{int(self.created_at * 1000)}-{self.id:03d}"
            conn.execute(
                "INSERT INTO orders (order_no, account_label, db_user, note) "
                "VALUES (%s, %s, %s, %s)",
                (order_no, account.label, db_user, self.note),
            )
            with self._lock:
                if self._cancel_requested:
                    abandoned = True
                else:
                    self.db_user = db_user
                    self.order_no = order_no
                    self.state = "suspended"
                    self.suspended_at = time.time()
            if abandoned:
                conn.rollback()
                return
            self._commit.wait()
            action = self._action or "commit"
            with self._lock:
                self.state = "committing" if action == "commit" else "aborting"
            if action == "commit":
                conn.commit()
                with self._lock:
                    self.state = "committed"
                    self.resolved_at = time.time()
            else:
                conn.rollback()
                with self._lock:
                    self.state = "aborted"
                    self.resolved_at = time.time()
        except BaseException as exc:
            with self._lock:
                if self.state not in TERMINAL_STATES:
                    self.state = "failed"
                    self.error = _short(exc)
                    self.resolved_at = time.time()
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
        finally:
            if lease is not None:
                lease.release()
            elif slot.state == "reserved":
                # Connection never opened (or never registered): free the slot.
                self._pool.release_reserved(slot)

    # ------------------------------------------------------------------ actions

    def _resolve(self, action: str) -> None:
        with self._lock:
            if self.state != "suspended":
                raise JobError(f"{self.label} 当前状态为 {self.state}，不能提交或回滚")
            self._action = action
            self.state = "committing" if action == "commit" else "aborting"
        self._commit.set()

    def commit(self) -> None:
        self._resolve("commit")

    def abort(self) -> None:
        self._resolve("abort")

    def cancel_for_shutdown(self) -> None:
        """Unblock a job regardless of state; safe to call on queued jobs."""
        with self._lock:
            self._cancel_requested = True
            if self.state == "suspended":
                self._action = "abort"
                self.state = "aborting"
        self._commit.set()

    # ------------------------------------------------------------------ view

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "id": self.id,
                "label": self.label,
                "note": self.note,
                "state": self.state,
                "account": self.account_label,
                "db_user": self.db_user,
                "order_no": self.order_no,
                "error": self.error,
                "created_at": self.created_at,
                "suspended_at": self.suspended_at,
                "resolved_at": self.resolved_at,
            }


class JobRegistry:
    def __init__(self, pool: SwitchPool) -> None:
        self._pool = pool
        self._lock = threading.Lock()
        self._seq = itertools.count(1)
        self._jobs: list[InboundJob] = []
        # A task is only ever submitted after its job was granted a slot, and
        # granted jobs have left the wait queue.  The worker count is sized so
        # every grant always finds a free worker (at most ``size`` running plus
        # ``max_waiters`` grants in flight around connect/shutdown windows);
        # parked queue entries never submit anything and therefore never add a
        # thread.  This also prevents a task from being stranded in the
        # executor's internal queue while a slot is free, which would deadlock
        # the next grant behind an already-finishing worker.
        self._executor = ThreadPoolExecutor(
            max_workers=pool.size + pool.max_waiters,
            thread_name_prefix="inbound",
        )

    def create(self, note: str = "", wait_timeout: Optional[float] = None) -> InboundJob:
        with self._lock:
            job_id = next(self._seq)
            label = f"入库#{job_id}"
            job = InboundJob(
                job_id, label, note.strip(), self._pool, self._executor
            )
            self._jobs.append(job)
        # Enter the bounded queue outside the registry lock.  Rejected requests
        # never become a job: the API surfaces the "try again later" message.
        try:
            self._pool.enqueue(
                label,
                on_granted=job.on_granted,
                on_expired=job.on_expired,
                timeout=wait_timeout,
            )
        except (QueueFull, PoolClosed):
            with self._lock:
                try:
                    self._jobs.remove(job)
                except ValueError:
                    pass
            raise
        return job

    def get(self, job_id: int) -> Optional[InboundJob]:
        with self._lock:
            return next((job for job in self._jobs if job.id == job_id), None)

    def snapshots(self) -> list[dict]:
        with self._lock:
            jobs = list(self._jobs)
        return [job.snapshot() for job in reversed(jobs)]

    def shutdown(self, timeout: float = 10.0) -> None:
        """Abort every unresolved job, expire queued ones, join worker threads."""
        with self._lock:
            jobs = list(self._jobs)
        for job in jobs:
            job.cancel_for_shutdown()
        # Closing the pool expires every queued waiter (freeing waiting
        # positions) and stops its scheduler before worker threads are joined.
        self._pool.close()
        # All granted jobs run inside this executor; wait for their rollback and
        # slot release to finish.  Queued jobs never submitted anything.
        self._executor.shutdown(wait=True, cancel_futures=False)

    def cancel_all(self) -> None:
        """Signal every job to stop, without waiting for their threads."""
        with self._lock:
            jobs = list(self._jobs)
        for job in jobs:
            job.cancel_for_shutdown()


def _short(exc: BaseException) -> str:
    text = str(exc).strip().splitlines()
    return text[0] if text else exc.__class__.__name__
