"""Minimal in-memory Flask stub (separate dir, loaded via -I sys.path trick).

Only implements the tiny subset of Flask used by webapp/app.py so its routing
and JSON contract can be exercised without installing Flask in this sandbox.
Not part of the shipped application.
"""

from __future__ import annotations

import json as _json
import threading
from typing import Any


class _Request:
    def __init__(self) -> None:
        self._payload: dict = {}

    def set_json(self, payload: dict) -> None:
        self._payload = payload or {}

    def get_json(self, silent: bool = False):
        return self._payload


request = _Request()


class _Response(tuple):
    pass


def jsonify(payload: dict) -> tuple:
    return (_json.dumps(payload, ensure_ascii=False),)


def render_template(name: str, **ctx: Any) -> str:
    return f"rendered:{name}"


class Flask:
    def __init__(self, name: str) -> None:
        # Stored as (method, compiled_regex, raw_path, handler).
        self.routes: dict[tuple[str, str], Any] = {}
        self._patterns: list[tuple[str, Any, Any]] = []

    def _compile(self, path: str):
        import re

        pattern = re.sub(r"<int:([a-zA-Z_]+)>", r"(?P<\1>[0-9]+)", path)
        return re.compile("^" + pattern + "$")

    def _route(self, path: str, methods: list[str]):
        regex = self._compile(path)

        def deco(fn):
            for method in methods:
                self.routes[(method, path)] = fn
                self._patterns.append((method, regex, fn))
            return fn
        return deco

    def match(self, method: str, path: str):
        for m, regex, fn in self._patterns:
            if m != method:
                continue
            match = regex.match(path)
            if match:
                kwargs = {k: int(v) if v.isdigit() else v for k, v in match.groupdict().items()}
                return fn, kwargs
        raise KeyError((method, path))

    def get(self, path: str):
        return self._route(path, ["GET"])

    def post(self, path: str):
        return self._route(path, ["POST"])

    def run(self, *a, **k) -> None:  # pragma: no cover
        raise RuntimeError("stub does not serve")
