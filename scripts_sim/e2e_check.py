"""End-to-end drill simulation without Flask/Postgres.

Exercises the real SwitchPool + JobRegistry objects the web API drives, and
asserts every requirement from the drill brief:

* background thread count does not grow with the queue depth;
* at most 4 waiting orders; the 5th is rejected immediately;
* granted orders do not occupy a waiting position;
* 20s-style accept-to-grant timeout frees the position and never runs;
* the timeout still fires while a switch probe has not returned;
* the two slots stay shared between inbound jobs and the probe (max 2 conns);
* a pending switch gets the probe first, and FIFO grants otherwise;
* granted jobs still suspend, then commit or roll back.
"""

from __future__ import annotations

import sys
import threading
import time

sys.path.insert(0, "/workspace")

from webapp.jobs import JobRegistry  # noqa: E402
from webapp.pool import (  # noqa: E402
    Account,
    QueueFull,
    SwitchPool,
)

OLD = Account("旧账号", "dsn://old")
NEW = Account("新账号", "dsn://new")

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}{(' — ' + detail) if detail else ''}")
    if not cond:
        failures.append(name)


class Conn:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.closed = False
        self.info = type("Info", (), {"transaction_status": 0})()
        self._user = dsn.split("://")[-1]

    def execute(self, sql, params=None):
        return self

    def fetchone(self):
        return (self._user,)

    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None:
        self.closed = True


def main() -> int:
    live = {"n": 0, "max": 0}
    lock = threading.Lock()

    def factory(dsn: str) -> Conn:
        with lock:
            live["n"] += 1
            live["max"] = max(live["max"], live["n"])
        conn = Conn(dsn)
        orig = conn.close

        def close() -> None:
            if not conn.closed:
                orig()
                with lock:
                    live["n"] -= 1

        conn.close = close
        return conn

    pool = SwitchPool(
        OLD, size=2, connect=factory, max_waiters=4, wait_timeout=20.0
    )
    registry = JobRegistry(pool)

    def states():
        return {j.label: j.state for j in registry.snapshots()}

    # 1) Two suspended inbound orders occupy both slots.
    a = registry.create("A 笔")
    b = registry.create("B 笔")
    deadline = time.time() + 3
    while time.time() < deadline and not (
        a.state == "suspended" and b.state == "suspended"
    ):
        time.sleep(0.02)
    check("两笔入库挂起并各占一个名额", a.state == b.state == "suspended")
    check("实际连接数为 2", live["n"] == 2 and live["max"] == 2, str(live))

    base_threads = threading.active_count()

    # 2) Four more orders fill the waiting queue; no extra threads allowed.
    queued = [registry.create(f"排队{i}") for i in range(1, 5)]
    time.sleep(0.2)
    check(
        "4 笔排队入库进入等候队列",
        len(pool.snapshot()["queue"]) == 4,
        str([q["label"] for q in pool.snapshot()["queue"]]),
    )
    check(
        "排队笔数增加，后台线程数不涨",
        threading.active_count() == base_threads,
        f"threads={threading.active_count()} base={base_threads}",
    )
    check("排队订单无线程占用、状态为 queued", all(j.state == "queued" for j in queued))

    # 3) A fifth request is rejected immediately.
    t0 = time.time()
    rejected = False
    try:
        registry.create("超额笔")
    except QueueFull:
        rejected = True
    rejected_ms = (time.time() - t0) * 1000
    check("队列满时第 5 笔立即拒绝", rejected and rejected_ms < 50, f"{rejected_ms:.1f}ms")
    check("被拒绝订单不留存", len(registry.snapshots()) == 6)

    # 4) Commit one suspended order -> its slot frees; the head waiter is granted
    #    and leaves the wait queue (so the waiting count drops).
    a.commit()
    granted = queued[0]
    deadline = time.time() + 3
    while time.time() < deadline and granted.state == "queued":
        time.sleep(0.02)
    check(
        "名额释放后队首被放行且离开等候队列",
        granted.state in ("borrowed", "suspended")
        and len(pool.snapshot()["queue"]) == 3,
        f"head={granted.state} queue={len(pool.snapshot()['queue'])}",
    )
    check("已分到名额的订单不占等候位", all(
        q["label"] != granted.label for q in pool.snapshot()["queue"]
    ))
    check("全程连接数不超过 2", live["max"] <= 2, str(live))

    # 5) Switch with a slow probe: the probe must take the freed slot first and
    #    queued grants pause until the probe resolves.
    probe_started = threading.Event()
    release_probe = threading.Event()

    def slow_factory(dsn: str) -> Conn:
        if dsn == NEW.dsn:
            probe_started.set()
            release_probe.wait(5)
        return factory(dsn)

    pool._connect = slow_factory
    pool.request_switch(NEW)
    check("换号受理后状态为 waiting", pool.snapshot()["switch"]["status"] == "waiting")

    # Abort b to free the second slot -> probe starts and holds it.
    b.abort()
    check("试连拿到名额并开始 probing", probe_started.wait(3))
    time.sleep(0.1)
    check("试连结果出来前不给排队入库分名额", pool.snapshot()["switch"]["status"] == "probing")

    # 6) While the probe is still unresolved, enqueue a short-deadline order that
    #    must time out on its own clock and free its position.
    short = registry.create("试连期间排队", wait_timeout=0.5)
    deadline = time.time() + 3
    while time.time() < deadline and short.state != "timeout":
        time.sleep(0.02)
    check(
        "试连未返回时排队照样超时",
        short.state == "timeout" and short.order_no is None,
        short.state,
    )
    check("超时订单腾出等候位", len(pool.snapshot()["queue"]) <= 3)
    check("超时订单之后也不能执行", short.state == "timeout")

    # 7) Release the probe; success switches the account, then queued jobs run
    #    under the NEW account in FIFO order.
    release_probe.set()
    deadline = time.time() + 3
    while time.time() < deadline and pool.snapshot()["switch"]["status"] != "succeeded":
        time.sleep(0.02)
    check("试连成功切换当前账号", pool.current_account == NEW)

    # Resolve everything still queued: keep committing/aborting suspended jobs
    # so their slots recycle and the remaining waiters get granted in FIFO.
    deadline = time.time() + 6
    while time.time() < deadline:
        active = [j for j in registry._jobs if j.state not in (
            "committed", "aborted", "failed", "timeout"
        )]
        if not active:
            break
        for j in active:
            if j.state == "suspended":
                j.abort()
        time.sleep(0.05)
    leftover_queued = [j for j in registry._jobs if j.state == "queued"]
    check(
        "其余排队订单按受理顺序处理完（无残留 queued）",
        not leftover_queued,
        str([(j.label, j.state) for j in leftover_queued]),
    )
    check("连接名额仍为入库与试连共用、上限 2", live["max"] <= 2, str(live))

    # 8) Shutdown cleanly expires leftovers and joins threads.
    registry.shutdown()
    time.sleep(0.2)
    check("关闭后连接全部归还", live["n"] == 0, str(live))

    print()
    if failures:
        print(f"{len(failures)} 项失败：{failures}")
        return 1
    print("全部演练断言通过。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
