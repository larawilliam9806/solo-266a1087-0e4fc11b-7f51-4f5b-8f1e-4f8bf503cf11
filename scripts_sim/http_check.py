"""Drive webapp/app.py through its real route table using the Flask stub.

Verifies the HTTP-level contract:
* POST /api/jobs returns 503 + an error message when the wait queue is full;
* GET /api/state exposes queue capacity, wait timeout and per-order states;
* a timed-out order is reported with state "timeout";
* commit/abort and switch endpoints keep working.
"""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts_sim" / "flaskstub"))
sys.path.insert(0, str(ROOT))

from webapp import app as app_module  # noqa: E402
from webapp.config import Settings  # noqa: E402
from webapp.pool import Account  # noqa: E402


class Conn:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.closed = False
        self.info = type("Info", (), {"transaction_status": 0})()

    def execute(self, sql, params=None):
        return self

    def fetchone(self):
        return ("order_old",)

    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None:
        self.closed = True


def fake_factory(dsn: str) -> Conn:
    return Conn(dsn)


settings = Settings(
    old_label="旧账号",
    old_dsn="dsn://old",
    candidate_label="新账号",
    candidate_dsn="dsn://new",
    invalid_dsn="dsn://bad",
    port=8080,
    connect=fake_factory,
)
# Assemble DrillState without invoking its real-connecting constructor: build
# the fake pool/registry first, then attach them to an uninitialized instance.
from webapp.app import DrillState  # noqa: E402
from webapp.pool import SwitchPool  # noqa: E402
from webapp.jobs import JobRegistry  # noqa: E402

state = DrillState.__new__(DrillState)
state.settings = settings
import threading as _t  # noqa: E402

state._lock = _t.Lock()
state._reset_lock = _t.RLock()
state.pool = SwitchPool(
    Account("旧账号", "dsn://old"),
    size=2,
    connect=fake_factory,
    max_waiters=4,
    wait_timeout=0.4,
)
state.jobs = JobRegistry(state.pool)
app_module._state = state

flask_app = app_module.app
fails: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}{(' — ' + detail) if detail else ''}")
    if not cond:
        fails.append(name)


def call(method: str, path: str, payload=None):
    app_module.request.set_json(payload or {})
    handler, kwargs = flask_app.match(method, path)
    result = handler(**kwargs)
    if isinstance(result, tuple) and len(result) == 1:
        return 200, result[0]
    body, status = result
    return status, body[0]


import json


def jcall(method: str, path: str, payload=None):
    status, raw = call(method, path, payload)
    return status, json.loads(raw)


# 1) Fill both slots (two suspended jobs).
for _ in range(2):
    status, body = jcall("POST", "/api/jobs", {"note": "挂起"})
    assert status == 200, body

# wait until suspended
deadline = time.time() + 3
while time.time() < deadline:
    _, st = jcall("GET", "/api/state")
    if all(j["state"] == "suspended" for j in st["state"]["jobs"]):
        break
    time.sleep(0.02)

# 2) Four queued orders fit.
for i in range(4):
    status, body = jcall("POST", "/api/jobs", {"note": "排队"})
    check(f"第 {i+1} 笔排队受理成功", status == 200)

# 3) Fifth is rejected with 503 and an actionable message.
status, body = jcall("POST", "/api/jobs", {"note": "超额"})
check("队列满返回 HTTP 503", status == 503)
check("503 响应包含稍后再试提示", body["ok"] is False and "稍后再试" in body["error"], body.get("error"))

# 4) State snapshot exposes capacity and queue objects.
_, body = jcall("GET", "/api/state")
snap = body["state"]
check("快照含 queue_capacity=4", snap["queue_capacity"] == 4)
check("快照含 wait_timeout", snap["wait_timeout"] == 0.4)
check("快照队列是对象且带剩余秒数", all(
    "label" in q and "deadline" in q for q in snap["queue"]
) and len(snap["queue"]) == 4)

# 5) A queued order times out and is reported as state "timeout".
deadline = time.time() + 3
timeout_seen = False
while time.time() < deadline:
    _, body = jcall("GET", "/api/state")
    if any(j["state"] == "timeout" for j in body["state"]["jobs"]):
        timeout_seen = True
        break
    time.sleep(0.05)
check("超时订单在状态接口显示 timeout", timeout_seen)
check("超时后等候位被腾出", len(body["state"]["queue"]) <= 3)

# 6) Commit/abort endpoints still function on a suspended job.  Re-fetch the
#    live snapshot and commit a job that is suspended right now.
_, body = jcall("GET", "/api/state")
suspended = [j["id"] for j in body["state"]["jobs"] if j["state"] == "suspended"]
check("存在可提交的挂起订单", len(suspended) >= 1)
status, b = jcall("POST", f"/api/jobs/{suspended[0]}/commit")
check(
    "提交接口正常",
    status == 200 and b["job"]["state"] in ("committing", "committed"),
    str(b["job"]["state"]),
)

# 7) Switch endpoint accepts and reports waiting/probing.
status, b = jcall("POST", "/api/switch", {"label": "新账号", "dsn": "postgresql://x"})
check("换号受理接口正常", status == 200 and b["ok"] is True)

# 8) Reset endpoint works (rebuilds pool, truncate uses fake conn).
status, b = jcall("POST", "/api/reset")
check("重置接口正常", status == 200 and b["ok"] is True, str(b))

print()
print("HTTP 层全部断言通过。" if not fails else f"失败：{fails}")
sys.exit(1 if fails else 0)
