"""Tests for the job registry's queue/thread behavior.

These tests prove the operational requirements of the drill:

* queued inbound orders own no thread -- the background thread count stays
  bounded by the connection-slot count no matter how many orders are queued;
* an order rejected because the wait queue is full raises immediately and is
  not retained;
* an order whose accept-to-grant deadline passes lands in the ``timeout``
  terminal state, frees its waiting position and can never execute;
* granted jobs still suspend and commit/roll back exactly as before.
"""

from __future__ import annotations

import threading
import unittest

from webapp.jobs import JobRegistry
from webapp.pool import Account, QueueFull, SwitchPool

from tests.test_pool import OLD, wait_until


class FetchableConn:
    """Fake connection whose execute() supports the SELECT current_user read."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.closed = False
        self.statements: list[str] = []
        self.info = type("Info", (), {"transaction_status": 0})()
        self._user = dsn.split("://")[-1]

    def execute(self, sql: str, params=None):
        self.statements.append(sql)
        return self

    def fetchone(self):
        return (self._user,)

    def commit(self) -> None:
        self.statements.append("COMMIT")

    def rollback(self) -> None:
        self.statements.append("ROLLBACK")

    def close(self) -> None:
        self.closed = True


def build_registry(max_waiters: int = 4, wait_timeout: float = 20.0):
    counter = {"live": 0, "max": 0, "lock": threading.Lock()}

    def factory(dsn: str) -> FetchableConn:
        with counter["lock"]:
            counter["live"] += 1
            counter["max"] = max(counter["max"], counter["live"])
        conn = FetchableConn(dsn)
        original_close = conn.close

        def close() -> None:
            if not conn.closed:
                original_close()
                with counter["lock"]:
                    counter["live"] -= 1

        conn.close = close  # type: ignore[method-assign]
        return conn

    pool = SwitchPool(
        OLD,
        size=2,
        connect=factory,
        max_waiters=max_waiters,
        wait_timeout=wait_timeout,
    )
    return pool, JobRegistry(pool), counter


class JobQueueTests(unittest.TestCase):
    def test_queued_jobs_add_no_background_threads(self) -> None:
        pool, registry, counter = build_registry()
        try:
            # Occupy both slots with suspended jobs.
            j1 = registry.create("a")
            j2 = registry.create("b")
            self.assertTrue(wait_until(lambda: j1.state == "suspended"))
            self.assertTrue(wait_until(lambda: j2.state == "suspended"))
            baseline = threading.active_count()
            # Four more orders queue up; none may create a thread.
            queued = [registry.create(f"q{i}") for i in range(4)]
            self.assertTrue(wait_until(lambda: len(pool.snapshot()["queue"]) == 4))
            self.assertEqual(threading.active_count(), baseline)
            self.assertTrue(all(j.state == "queued" for j in queued))
            self.assertEqual(counter["max"], 2)
            # A fifth is rejected instantly rather than parked.
            with self.assertRaises(QueueFull):
                registry.create("overflow")
            self.assertEqual(len(registry.snapshots()), 6)
            j1.commit()
            j2.abort()
            self.assertTrue(wait_until(lambda: j1.state == "committed"))
        finally:
            registry.shutdown()

    def test_rejected_request_is_not_retained_and_slot_is_untouched(self) -> None:
        pool, registry, counter = build_registry()
        try:
            j1 = registry.create("a")
            j2 = registry.create("b")
            self.assertTrue(wait_until(lambda: j2.state == "suspended"))
            for i in range(4):
                registry.create(f"q{i}")
            self.assertTrue(wait_until(lambda: len(pool.snapshot()["queue"]) == 4))
            before = len(registry.snapshots())
            with self.assertRaises(QueueFull):
                registry.create("nope")
            self.assertEqual(len(registry.snapshots()), before)
            self.assertEqual(counter["max"], 2)
            j1.abort()
            j2.abort()
        finally:
            registry.shutdown()

    def test_timeout_job_terminates_and_never_runs(self) -> None:
        # A short but realistic deadline: long enough that normal grant
        # scheduling (sub-100ms here) never trips it, so only the deliberately
        # starved job is meant to expire.
        pool, registry, counter = build_registry(wait_timeout=1.0)
        try:
            j1 = registry.create("a")
            j2 = registry.create("b")
            self.assertTrue(wait_until(lambda: j2.state == "suspended"))
            late = registry.create("late")
            self.assertTrue(wait_until(lambda: late.state == "timeout", 8))
            self.assertIsNotNone(late.error)
            self.assertIsNone(late.order_no)
            # Its waiting position is freed: another request fits immediately.
            # Give the replacement a fresh, generous deadline so the test's
            # scheduling latency cannot make an unrelated job expire.
            replacement = registry.create("replacement", wait_timeout=30.0)
            # It was accepted into the freed waiting position (both slots are
            # still held by j1/j2 at this point, so it cannot run yet).
            self.assertTrue(
                wait_until(
                    lambda: any(
                        q["label"] == replacement.label
                        for q in pool.snapshot()["queue"]
                    ),
                    8,
                )
            )
            # Release both slots so the replacement can be granted and run.
            j1.abort()
            j2.abort()
            self.assertTrue(
                wait_until(
                    lambda: replacement.state
                    in ("suspended", "committed", "aborted", "failed"),
                    8,
                )
            )
            # The timed-out job stays terminal and never opened a transaction.
            self.assertEqual(late.state, "timeout")
            self.assertIsNone(late.order_no)
            if replacement.state == "suspended":
                replacement.abort()
        finally:
            registry.shutdown()

    def test_granted_job_suspends_then_commits(self) -> None:
        pool, registry, counter = build_registry()
        try:
            job = registry.create("one")
            self.assertTrue(wait_until(lambda: job.state == "suspended"))
            self.assertEqual(job.account_label, OLD.label)
            self.assertIsNotNone(job.order_no)
            job.commit()
            self.assertTrue(wait_until(lambda: job.state == "committed"))
        finally:
            registry.shutdown()

    def test_shutdown_expires_queued_jobs_and_joins_workers(self) -> None:
        pool, registry, counter = build_registry()
        j1 = registry.create("a")
        j2 = registry.create("b")
        self.assertTrue(wait_until(lambda: j2.state == "suspended"))
        queued = [registry.create(f"q{i}") for i in range(3)]
        self.assertTrue(wait_until(lambda: len(pool.snapshot()["queue"]) == 3))
        registry.shutdown()
        # Queued jobs never ran; running ones were aborted and slots returned.
        self.assertTrue(all(j.order_no is None for j in queued))
        self.assertEqual(counter["live"], 0)


if __name__ == "__main__":
    unittest.main()
