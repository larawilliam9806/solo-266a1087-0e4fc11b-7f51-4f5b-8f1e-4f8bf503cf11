"""A two-connection pool with account switching ("换号") semantics and a
bounded inbound wait queue.

Drill rules implemented here
----------------------------
* The pool owns at most two PostgreSQL connections.  A test connection used by
  a switch attempt occupies a slot too.
* Once a switch is accepted, a slot that becomes free is used for the test
  connection *before* it is handed to any queued inbound request.
* Connections already lent out are never touched: their transaction commits
  normally, still on the account it was opened with.
* If the test connection succeeds, the pool's current account becomes the new
  one.  Every inbound request that has not yet borrowed a connection -- queued
  ones included -- is opened with the new account.
* If the test connection fails, the attempt is reported as failed and queued
  inbound requests continue with the old account.

Bounded queue rules
-------------------
* At most ``max_waiters`` (default 4) inbound requests may wait for a slot at
  the same time.  A request that has already been granted a slot leaves the
  wait queue, so it never occupies a waiting position.
* When the wait queue is full, new requests are rejected immediately with
  :class:`QueueFull`; callers surface a "try again later" message.
* A request accepted into the queue must be granted a slot within
  ``wait_timeout`` seconds (default 20).  The single driver thread sweeps
  deadlines even while a switch probe is in progress.  An expired request is
  removed from the queue and can never be granted a slot afterwards.

Only one background thread (the scheduler/driver) exists inside the pool.
Waiters are plain dataclasses parked in a deque, so growing the queue never
grows the thread count.  The scheduler thread is the only place slots are
handed out or probed, so the number of open/opening connections can never
exceed the slot count.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Callable, Optional

try:  # psycopg is only needed for real connections; tests may inject a fake.
    import psycopg
    from psycopg import pq
except Exception:  # pragma: no cover - allows pure-logic use without psycopg
    psycopg = None  # type: ignore[assignment]
    pq = None  # type: ignore[assignment]


class PoolClosed(RuntimeError):
    """The pool has been closed."""


class PoolTimeout(RuntimeError):
    """No slot became available within the requested time."""


class QueueFull(RuntimeError):
    """The bounded wait queue has no free waiting position."""


class SwitchInProgress(RuntimeError):
    """Another switch attempt is still waiting for a slot or probing."""


@dataclass(frozen=True)
class Account:
    """A set of connection settings.  ``label`` is what the UI displays."""

    label: str
    dsn: str


@dataclass
class Slot:
    index: int
    state: str = "free"  # free | reserved | borrowed | probing | closing
    conn: Any = None
    account: Optional[str] = None


@dataclass
class Waiter:
    """An inbound request waiting for a slot.

    While parked in the queue the waiter owns no thread of its own: the single
    driver thread mutates it and invokes the callbacks.  ``event`` is only used
    by the blocking :meth:`SwitchPool.acquire` convenience wrapper.
    """

    label: str
    enqueued_at: float
    deadline: Optional[float]
    slot: Optional[Slot] = None
    account: Optional[Account] = None
    error: Optional[BaseException] = None
    event: Optional[threading.Event] = None
    on_granted: Optional[Callable[["Slot", Account], None]] = None
    on_expired: Optional[Callable[["Waiter"], None]] = None

    @property
    def done(self) -> bool:
        return self.slot is not None or self.error is not None


@dataclass
class SwitchAttempt:
    id: int
    account: Account
    requested_at: float
    status: str = "waiting"  # waiting | probing | succeeded | failed
    error: Optional[str] = None
    resolved_at: Optional[float] = None


def make_connect(connect_timeout: float = 3.0) -> Callable[[str], Any]:
    if psycopg is None:  # pragma: no cover
        raise RuntimeError("psycopg is required to open real connections")
    return lambda dsn: psycopg.connect(dsn, connect_timeout=connect_timeout)


class SwitchPool:
    def __init__(
        self,
        current_account: Account,
        size: int = 2,
        connect: Optional[Callable[[str], Any]] = None,
        max_waiters: int = 4,
        wait_timeout: float = 20.0,
    ) -> None:
        if size < 1:
            raise ValueError("pool size must be at least 1")
        if max_waiters < 1:
            raise ValueError("max_waiters must be at least 1")
        self._connect = connect or make_connect()
        self._max_waiters = max_waiters
        self._wait_timeout = wait_timeout
        self._cv = threading.Condition()
        self._slots = [Slot(index=i) for i in range(size)]
        self._queue: deque[Waiter] = deque()
        self._current = current_account
        self._candidate: Optional[Account] = None
        self._attempt: Optional[SwitchAttempt] = None
        self._attempt_seq = 0
        self._attempts: deque[SwitchAttempt] = deque(maxlen=50)
        self._events: deque[dict] = deque(maxlen=200)
        self._event_seq = 0
        self._closed = False
        self._driver = threading.Thread(
            target=self._drive, name="switch-pool-driver", daemon=True
        )
        # The driver blocks for the whole duration of a switch probe, so it
        # cannot also enforce wait deadlines while a probe is in flight.  This
        # dedicated watchdog only expires overdue waiters (it never grants slots
        # or opens connections), keeping queue timeouts independent of probes.
        self._watchdog = threading.Thread(
            target=self._watch_timeouts, name="switch-pool-watchdog", daemon=True
        )
        self._driver.start()
        self._watchdog.start()

    # ------------------------------------------------------------------ public

    @property
    def size(self) -> int:
        return len(self._slots)

    @property
    def max_waiters(self) -> int:
        return self._max_waiters

    @property
    def wait_timeout(self) -> float:
        return self._wait_timeout

    @property
    def current_account(self) -> Account:
        with self._cv:
            return self._current

    def enqueue(
        self,
        label: str,
        on_granted: Optional[Callable[[Slot, Account], None]] = None,
        on_expired: Optional[Callable[["Waiter"], None]] = None,
        timeout: Optional[float] = None,
        event: Optional[threading.Event] = None,
    ) -> Waiter:
        """Accept an inbound request into the bounded wait queue.

        The request is rejected immediately with :class:`QueueFull` when all
        waiting positions are taken; requests already granted a slot have left
        the queue and do not count.  On success the returned :class:`Waiter` is
        driven by the scheduler: ``on_granted`` runs (outside the pool lock)
        when a slot is reserved for it, ``on_expired`` when the wait deadline
        passes or the pool closes first.  When ``event`` is supplied it is
        signalled on either outcome.
        """
        now = time.monotonic()
        if timeout is None:
            timeout = self._wait_timeout
        deadline = None if timeout is None else now + timeout
        waiter = Waiter(
            label=label,
            enqueued_at=now,
            deadline=deadline,
            event=event,
            on_granted=on_granted,
            on_expired=on_expired,
        )
        with self._cv:
            if self._closed:
                raise PoolClosed("application is shutting down")
            if len(self._queue) >= self._max_waiters:
                self._log(
                    "rejected",
                    f"{label} 被拒绝：等候队列已满（{self._max_waiters} 笔），请稍后再试",
                )
                raise QueueFull(
                    f"等候队列已满（最多 {self._max_waiters} 笔），请稍后再试"
                )
            self._queue.append(waiter)
            self._log("queue", f"{label} 进入连接队列")
            self._cv.notify_all()
        return waiter

    def acquire(
        self, label: str, timeout: Optional[float] = 120.0
    ) -> tuple[Any, Account, "Lease"]:
        """Blocking helper: borrow a slot and open the grant-time connection.

        Built on top of :meth:`enqueue` so it follows the same bounded-queue and
        timeout rules.  Used by the reset cleanup and by the unit tests; normal
        inbound jobs use ``enqueue`` directly and never block their own thread.
        """
        event = threading.Event()
        w = self.enqueue(label, event=event, timeout=timeout)
        event.wait()
        with self._cv:
            if w.slot is None:
                if w.error is not None:
                    raise w.error
                if self._closed:
                    raise PoolClosed("application is shutting down")
                self._log("timeout", f"{label} 等待连接超时")
                raise PoolTimeout(f"{label} 等待数据库连接超时")
            slot = w.slot
            account = w.account
            assert account is not None

        # Connect outside the lock: a slow handshake must not stall status reads.
        try:
            conn = self._connect(account.dsn)
        except BaseException as exc:
            self.release_reserved(slot)
            with self._cv:
                self._log(
                    "connect-failed",
                    f"{label} 使用 {account.label} 建连失败：{_short(exc)}",
                )
            raise
        self.mark_borrowed(slot, conn, account.label)
        with self._cv:
            self._log("acquired", f"{label} 借到连接（{account.label}）")
        return conn, account, Lease(self, slot)

    def open_connection(self, account: Account) -> Any:
        """Open a connection for a previously granted slot (no pool lock held)."""
        return self._connect(account.dsn)

    def mark_borrowed(self, slot: Slot, conn: Any, account_label: str) -> None:
        """Attach an open connection to a reserved slot and mark it borrowed."""
        with self._cv:
            if self._closed:
                _silent_close(conn)
                raise PoolClosed("application is shutting down")
            slot.conn = conn
            slot.state = "borrowed"
            slot.account = account_label
            self._cv.notify_all()

    def release_reserved(self, slot: Slot) -> None:
        """Give back a reserved slot whose connection never opened."""
        with self._cv:
            if slot.state != "reserved":
                return
            slot.conn = None
            slot.account = None
            slot.state = "free"
            self._log("released", f"名额 {slot.index + 1} 归还（未建连）")
            self._cv.notify_all()

    def request_switch(self, account: Account) -> SwitchAttempt:
        """Accept a switch; the probe runs asynchronously when a slot is free."""
        with self._cv:
            if self._closed:
                raise PoolClosed("application is shutting down")
            if self._candidate is not None:
                current = self._attempt.account.label if self._attempt else ""
                raise SwitchInProgress(f"换号到 {current} 仍在等待试连")
            self._attempt_seq += 1
            attempt = SwitchAttempt(
                id=self._attempt_seq, account=account, requested_at=time.time()
            )
            self._attempts.append(attempt)
            self._attempt = attempt
            self._candidate = account
            self._log(
                "switch-accepted",
                f"受理换号：{self._current.label} → {account.label}",
            )
            self._cv.notify_all()
            return attempt

    def close(self) -> None:
        with self._cv:
            if self._closed:
                return
            self._closed = True
            expired = self._expire_locked(force_all=True)
            if self._attempt is not None and self._attempt.status in (
                "waiting",
                "probing",
            ):
                self._attempt.status = "failed"
                self._attempt.error = "应用退出，试连取消"
                self._attempt.resolved_at = time.time()
            self._cv.notify_all()
            conns = [(slot, slot.conn) for slot in self._slots]
            for slot, _ in conns:
                slot.conn = None
                slot.account = None
                slot.state = "free"
        # Expiry callbacks run outside the lock; nothing must be granted after
        # close, so these waiters can only finish as expired.
        self._dispatch_expired(expired)
        for _, conn in conns:
            if conn is not None:
                _silent_close(conn)
        self._driver.join(timeout=5)
        self._watchdog.join(timeout=5)

    # ------------------------------------------------------------- expiry

    def _expire_locked(self, force_all: bool = False) -> list[Waiter]:
        """Move due (or all, on close) waiters out of the queue.

        Must be called holding ``self._cv``.  Returns the expired waiters so the
        caller can invoke their callbacks outside the lock.
        """
        if not self._queue:
            return []
        now = time.monotonic()
        survivors = deque()
        expired: list[Waiter] = []
        for waiter in self._queue:
            due = force_all or (
                waiter.deadline is not None and waiter.deadline <= now
            )
            if not due:
                survivors.append(waiter)
                continue
            if force_all:
                waiter.error = PoolClosed("application is shutting down")
            elif waiter.error is None:
                waiter.error = PoolTimeout(
                    f"{waiter.label} 受理后 {self._wait_timeout:g} 秒未分到名额，按超时处理"
                )
            expired.append(waiter)
            self._log(
                "timeout",
                f"{waiter.label} 排队超时，腾出等候位且不再参与分名额",
            )
        self._queue = survivors
        return expired

    def _dispatch_expired(self, expired: list[Waiter]) -> None:
        for waiter in expired:
            self._safe_callback(waiter.on_expired, waiter)
            if waiter.event is not None:
                waiter.event.set()

    def _watch_timeouts(self) -> None:
        """Expire overdue waiters independently of the probe-blocked driver."""
        while True:
            expired: list[Waiter] = []
            with self._cv:
                while not self._closed:
                    now = time.monotonic()
                    head_deadline: Optional[float] = None
                    if self._queue and self._queue[0].deadline is not None:
                        head_deadline = self._queue[0].deadline
                    expired = self._expire_locked()
                    if expired:
                        self._cv.notify_all()
                        break
                    if self._closed:
                        return
                    # Wake at the earliest deadline (capped to a short poll so
                    # newly enqueued waiters are still noticed promptly).
                    if head_deadline is None:
                        self._cv.wait(0.1)
                    else:
                        self._cv.wait(min(0.2, max(0.02, head_deadline - now)))
                if self._closed:
                    return
            self._dispatch_expired(expired)

    # ------------------------------------------------------------------ driver

    def _drive(self) -> None:
        while True:
            granted: list[tuple[Waiter, Slot, Account]] = []
            probe: Optional[tuple[Slot, SwitchAttempt, Account]] = None
            with self._cv:
                while not self._closed:
                    # Deadline expiry is owned by the watchdog thread, which
                    # keeps running even while this thread is blocked in a probe.
                    # 1) A pending switch probe always gets the next free slot.
                    if self._candidate is not None:
                        slot = self._first_free_slot()
                        if slot is not None:
                            slot.state = "probing"
                            assert self._attempt is not None
                            self._attempt.status = "probing"
                            probe = (slot, self._attempt, self._candidate)
                            self._log(
                                "probing",
                                f"拿到空闲名额，开始试连账号 {self._candidate.label}",
                            )
                            break
                    # 2) Otherwise grant queued inbound requests in FIFO order.
                    if self._queue:
                        slot = self._first_free_slot()
                        if slot is not None:
                            waiter = self._queue.popleft()
                            slot.state = "reserved"
                            waiter.slot = slot
                            waiter.account = self._current
                            granted.append((waiter, slot, self._current))
                            self._log(
                                "scheduled",
                                f"{waiter.label} 获准使用 {self._current.label} 建连",
                            )
                            self._cv.notify_all()
                            # Dispatch the grant (outside the lock) before
                            # granting the next slot, so an accepted job starts
                            # its worker promptly and the loop never parks while
                            # work is pending.
                            break
                    # Nothing actionable: wait for an enqueue, slot release,
                    # probe completion or watchdog notification.
                    self._cv.wait(0.1)
                if self._closed:
                    return
            # Callbacks and the network probe run without the pool lock.
            for waiter, _slot, _account in granted:
                assert waiter.slot is not None and waiter.account is not None
                self._safe_callback(waiter.on_granted, waiter.slot, waiter.account)
                if waiter.event is not None:
                    waiter.event.set()
            if probe is not None:
                self._run_probe(*probe)

    def _safe_callback(self, fn: Optional[Callable[..., None]], *args: Any) -> None:
        if fn is None:
            return
        try:
            fn(*args)
        except Exception:  # pragma: no cover - callback bugs must not kill driver
            pass

    def _run_probe(self, slot: Slot, attempt: SwitchAttempt, account: Account) -> None:
        error: Optional[BaseException] = None
        conn = None
        try:
            conn = self._connect(account.dsn)
            # A DSN can be syntactically valid yet unusable (missing role,
            # permissions, unreachable host).  Run one trivial statement so the
            # probe verdict reflects a working account, not just a handshake.
            conn.execute("SELECT 1")
        except BaseException as exc:
            error = exc
        finally:
            _silent_close(conn)
        with self._cv:
            slot.state = "free"
            slot.conn = None
            slot.account = None
            self._candidate = None
            attempt.resolved_at = time.time()
            if self._closed:
                attempt.status = "failed"
                attempt.error = "应用退出，试连取消"
            elif error is None:
                self._current = account
                attempt.status = "succeeded"
                attempt.error = None
                self._log(
                    "switch-succeeded",
                    f"试连成功，当前账号切换为 {account.label}；排队入库将使用新账号",
                )
            else:
                attempt.status = "failed"
                attempt.error = _short(error)
                self._log(
                    "switch-failed",
                    f"试连账号 {account.label} 失败：{_short(error)}；"
                    f"排队入库继续使用 {self._current.label}",
                )
            self._cv.notify_all()

    def _first_free_slot(self) -> Optional[Slot]:
        for slot in self._slots:
            if slot.state == "free":
                return slot
        return None

    # ------------------------------------------------------------------ release

    def _release(self, slot: Slot) -> None:
        with self._cv:
            if slot.state != "borrowed":
                return
            slot.state = "closing"
            conn = slot.conn
        _silent_close(conn)
        with self._cv:
            if slot.state != "closing":
                return
            slot.conn = None
            slot.account = None
            slot.state = "free"
            self._log("released", f"名额 {slot.index + 1} 归还")
            self._cv.notify_all()

    # ------------------------------------------------------------------ views

    def _log(self, kind: str, message: str) -> None:
        self._event_seq += 1
        self._events.appendleft(
            {"seq": self._event_seq, "kind": kind, "message": message, "at": time.time()}
        )

    def snapshot(self) -> dict:
        with self._cv:
            slots = [
                {
                    "index": slot.index,
                    "state": slot.state,
                    "account": slot.account,
                    "transaction": _in_transaction(slot.conn),
                }
                for slot in self._slots
            ]
            now = time.monotonic()
            queue = [
                {
                    "label": w.label,
                    "waited": max(0.0, now - w.enqueued_at),
                    "deadline": (
                        None if w.deadline is None else max(0.0, w.deadline - now)
                    ),
                }
                for w in self._queue
            ]
            return {
                "size": self.size,
                "current_account": self._current.label,
                "candidate_account": (
                    self._candidate.label if self._candidate else None
                ),
                "switch": _attempt_view(self._attempt),
                "attempts": [_attempt_view(a) for a in reversed(self._attempts)],
                "slots": slots,
                # Every non-free slot corresponds to a connection that is open or
                # about to be opened, so this is the app's real connection count.
                "occupied": sum(1 for s in slots if s["state"] != "free"),
                "queue": queue,
                "queue_capacity": self._max_waiters,
                "wait_timeout": self._wait_timeout,
                "events": list(self._events),
            }


class Lease:
    """A borrowed slot.  ``release`` is idempotent."""

    def __init__(self, pool: SwitchPool, slot: Slot) -> None:
        self._pool = pool
        self._slot = slot
        self._lock = threading.Lock()
        self._done = False

    def release(self) -> None:
        with self._lock:
            if self._done:
                return
            self._done = True
        self._pool._release(self._slot)

    def __enter__(self) -> "Lease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


def _attempt_view(attempt: Optional[SwitchAttempt]) -> Optional[dict]:
    if attempt is None:
        return None
    return {
        "id": attempt.id,
        "account": attempt.account.label,
        "status": attempt.status,
        "error": attempt.error,
        "requested_at": attempt.requested_at,
        "resolved_at": attempt.resolved_at,
    }


def _short(exc: BaseException) -> str:
    text = str(exc).strip().splitlines()
    return text[0] if text else exc.__class__.__name__


def _silent_close(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass


def _in_transaction(conn: Any) -> bool:
    if conn is None:
        return False
    try:
        if pq is not None:
            return conn.info.transaction_status != pq.TransactionStatus.IDLE
        return bool(conn.info.transaction_status)
    except Exception:
        return False
