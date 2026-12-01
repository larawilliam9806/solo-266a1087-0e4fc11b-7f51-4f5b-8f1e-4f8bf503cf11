"""Tests for the bounded wait queue, accept-to-grant timeout and the
"queue depth does not grow the thread count" guarantee.

Run from the repository root:

    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import threading
import time
import unittest

from webapp.pool import (
    Account,
    PoolTimeout,
    QueueFull,
    Slot,
    SwitchPool,
    Waiter,
)

from tests.test_pool import FakeConn, FakeServer, OLD, NEW, wait_until


def make_pool(server: FakeServer, wait_timeout: float = 120.0) -> "TrackingPool":
    return TrackingPool(
        OLD,
        size=2,
        connect=server.connect,
        max_waiters=4,
        wait_timeout=wait_timeout,
    )


class TrackingPool(SwitchPool):
    """Pool recording grant/expiry order for assertions."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.granted_labels: list[str] = []
        self.expired_labels: list[str] = []

    def enqueue(self, label: str, timeout=None, **kwargs) -> Waiter:  # type: ignore[override]
        return super().enqueue(
            label,
            on_granted=lambda slot, account, l=label: self.granted_labels.append(l),
            on_expired=lambda w, l=label: self.expired_labels.append(l),
            timeout=timeout,
            **kwargs,
        )


class BoundedQueueTests(unittest.TestCase):
    def test_fifth_waiter_rejected_when_queue_full(self) -> None:
        server = FakeServer()
        pool = make_pool(server)
        try:
            _c1, _a1, a = pool.acquire("hold-A")
            _c2, _a2, b = pool.acquire("hold-B")
            waiters = [pool.enqueue(f"w{i}") for i in range(4)]
            self.assertEqual(len(pool.snapshot()["queue"]), 4)
            with self.assertRaises(QueueFull):
                pool.enqueue("w5")
            # Rejected requests leave no residue behind.
            self.assertEqual(len(pool.snapshot()["queue"]), 4)
            a.release()
            b.release()
            # Only two slots exist, so granted waiters must release theirs for
            # the rest of the queue to be served.
            for w in waiters:
                self.assertTrue(wait_until(lambda w=w: w.slot is not None))
                pool.release_reserved(w.slot)
        finally:
            pool.close()

    def test_granted_waiter_does_not_hold_a_waiting_position(self) -> None:
        server = FakeServer()
        pool = make_pool(server)
        try:
            _c1, _a1, a = pool.acquire("hold-A")
            _c2, _a2, b = pool.acquire("hold-B")
            w1 = pool.enqueue("w1")
            w2 = pool.enqueue("w2")
            self.assertEqual(len(pool.snapshot()["queue"]), 2)
            a.release()
            self.assertTrue(wait_until(lambda: w1.slot is not None))
            # w1 left the queue when granted, so a new request fits even though
            # w2 is still waiting and the granted job still occupies a slot.
            self.assertTrue(
                wait_until(lambda: len(pool.snapshot()["queue"]) == 1)
            )
            w3 = pool.enqueue("w3")
            self.assertEqual(len(pool.snapshot()["queue"]), 2)
            pool.release_reserved(w1.slot)
            b.release()
            self.assertTrue(
                wait_until(lambda: w2.slot is not None and w3.slot is not None)
            )
            self.assertEqual(server.max_live, 2)
            pool.release_reserved(w2.slot)
            pool.release_reserved(w3.slot)
        finally:
            pool.close()

    def test_enqueue_creates_no_extra_threads(self) -> None:
        server = FakeServer()
        pool = make_pool(server)
        try:
            _c1, _a1, a = pool.acquire("hold-A")
            _c2, _a2, b = pool.acquire("hold-B")
            baseline = threading.active_count()
            for i in range(4):
                pool.enqueue(f"w{i}")
            # Four parked waiters must not add a single thread.
            time.sleep(0.15)
            self.assertEqual(threading.active_count(), baseline)
            a.release()
            b.release()
        finally:
            pool.close()

    def test_waiter_times_out_and_frees_its_position(self) -> None:
        server = FakeServer()
        pool = make_pool(server, wait_timeout=0.3)
        try:
            _c1, _a1, a = pool.acquire("hold-A")
            _c2, _a2, b = pool.acquire("hold-B")
            w = pool.enqueue("slow-wait")
            self.assertTrue(
                wait_until(lambda: "slow-wait" in pool.expired_labels, 3)
            )
            self.assertIsInstance(w.error, PoolTimeout)
            self.assertIsNone(w.slot)
            self.assertEqual(pool.snapshot()["queue"], [])
            # The freed position can be taken by a new request immediately.
            w2 = pool.enqueue("replacement", timeout=120)
            self.assertEqual(len(pool.snapshot()["queue"]), 1)
            a.release()
            b.release()
            # Replacement gets a slot; the expired waiter never does.
            self.assertTrue(wait_until(lambda: w2.slot is not None))
            time.sleep(0.1)
            self.assertIsNone(w.slot)
            pool.release_reserved(w2.slot)
        finally:
            pool.close()

    def test_timeout_fires_while_switch_probe_is_still_unresolved(self) -> None:
        server = FakeServer()
        probe_started = threading.Event()
        release_probe = threading.Event()

        def slow_connect(dsn: str) -> FakeConn:
            if dsn == NEW.dsn:
                probe_started.set()
                release_probe.wait(3)
            return server.connect(dsn)

        pool = TrackingPool(
            OLD,
            size=2,
            connect=slow_connect,
            max_waiters=4,
            wait_timeout=0.3,
        )
        try:
            _c1, _a1, a = pool.acquire("hold-A")
            _c2, _a2, b = pool.acquire("hold-B")
            pool.request_switch(NEW)
            a.release()  # probe can start on the freed slot
            self.assertTrue(probe_started.wait(2))
            # Probe is still blocking; a queued inbound order must time out on
            # its own deadline regardless of the pending probe.
            w = pool.enqueue("during-probe")
            self.assertTrue(
                wait_until(lambda: "during-probe" in pool.expired_labels, 3)
            )
            self.assertIsNone(w.slot)
            self.assertEqual(pool.snapshot()["switch"]["status"], "probing")
            release_probe.set()
            b.release()
            self.assertTrue(
                wait_until(
                    lambda: pool.snapshot()["switch"]["status"] == "succeeded"
                )
            )
            time.sleep(0.1)
            self.assertIsNone(w.slot)  # timed-out order can never execute
        finally:
            release_probe.set()
            pool.close()

    def test_grants_follow_fifo_order(self) -> None:
        server = FakeServer()
        pool = make_pool(server)
        try:
            _c1, _a1, a = pool.acquire("hold-A")
            _c2, _a2, b = pool.acquire("hold-B")
            w_first = pool.enqueue("first")
            w_second = pool.enqueue("second")
            pool.enqueue("third")
            a.release()
            # The head of the FIFO queue is granted first.
            self.assertTrue(wait_until(lambda: w_first.slot is not None))
            self.assertIsNone(w_second.slot)
            # Free the slot handed to "first" so "second" can be served next.
            pool.release_reserved(w_first.slot)
            self.assertTrue(wait_until(lambda: w_second.slot is not None))
            # While both slots stay borrowed, "third" remains queued and is
            # never skipped ahead of the others.
            time.sleep(0.1)
            self.assertEqual(
                [q["label"] for q in pool.snapshot()["queue"]], ["third"]
            )
            self.assertEqual(
                pool.granted_labels[-2:], ["first", "second"]
            )
            b.release()
        finally:
            pool.close()

    def test_snapshot_exposes_capacity_and_deadlines(self) -> None:
        server = FakeServer()
        pool = make_pool(server)
        try:
            _c1, _a1, a = pool.acquire("hold-A")
            _c2, _a2, b = pool.acquire("hold-B")
            pool.enqueue("w1")
            snap = pool.snapshot()
            self.assertEqual(snap["queue_capacity"], 4)
            self.assertEqual(snap["wait_timeout"], 120)
            self.assertEqual(snap["queue"][0]["label"], "w1")
            self.assertGreater(snap["queue"][0]["deadline"], 100)
            a.release()
            b.release()
        finally:
            pool.close()


if __name__ == "__main__":
    unittest.main()
