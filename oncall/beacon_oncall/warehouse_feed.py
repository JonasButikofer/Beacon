"""A live text feed of what the agents do in the warehouse.

    oncall warehouse                                 follow from now (Ctrl+C to stop)
    oncall warehouse --since 2026-12-03T00:31:20Z --until 2026-12-03T00:32:40Z    replay a past window

Polls the SQL warehouse's query history (near real time) and prints each statement once it finishes,
labelled by what it touched:

    PROD READ      a read-only query on beacon.bronze/silver/gold/ops (the Diagnostician, checks)
    SANDBOX        anything in a beacon.sbx_* schema: create, shallow clones, dbt builds, drop
    DBT            a dbt model or test (the model name comes from dbt's query comment)
    OPS LOG        the handoff's row in beacon.ops.oncall_incidents (code, not an agent)
    PROD WRITE     a write anywhere else. The guardrails should make this impossible; it's shown in red.

Read-only: it only lists query history.
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from datetime import datetime, timezone

from . import config as C

_DBT_COMMENT = re.compile(r"/\*\s*(\{.*?\"app\":\s*\"dbt\".*?\})\s*\*/", re.S)
_WRITE = re.compile(r"^\s*(create|insert|merge|update|delete|drop|alter|truncate|replace|copy|optimize)\b", re.I)
_TABLE_REF = re.compile(r"\bbeacon\.(\w+)\.", re.I)

COLORS = {"PROD READ": "36", "SANDBOX": "32", "DBT": "35", "OPS LOG": "33", "EVAL LOG": "33",
          "PROD WRITE": "1;31", "OTHER": "37"}


def _ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp() * 1000)


def dbt_node(sql: str) -> tuple[str, str] | None:
    """(kind, name) from dbt's query comment, e.g. ("model", "int_macro_daily") or ("test", "not_null_...")."""
    m = _DBT_COMMENT.search(sql)
    if not m:
        return None
    try:
        node = json.loads(m.group(1)).get("node_id") or ""
    except json.JSONDecodeError:
        return None
    parts = node.split(".")
    if len(parts) < 3:
        return "dbt", "setup"                         # dbt's own metadata queries (no node)
    # tests are test.<project>.<name>.<hash>; everything else is <kind>.<project>.<name>
    return parts[0], parts[2] if parts[0] == "test" else parts[-1]


def classify(sql: str) -> tuple[str, str]:
    """(label, short text) for one statement."""
    node = dbt_node(sql)
    m = _DBT_COMMENT.search(sql)
    if m:
        sql = sql[:m.start()] + sql[m.end():]
    text = " ".join(sql.split())
    schemas = {s.lower() for s in _TABLE_REF.findall(text)}
    sandbox = any(s.startswith(C.SANDBOX_SCHEMA_PREFIX) for s in schemas) or \
        bool(re.search(rf"\b{C.SANDBOX_SCHEMA_PREFIX}\w+", text, re.I))
    if node:
        return "DBT", f"{node[0]} {node[1]}" + (" (sandbox)" if sandbox else "")
    if sandbox:
        return "SANDBOX", text
    if _WRITE.match(text):
        if C.ONCALL_INCIDENTS.split(".", 1)[1] in text.lower():
            return "OPS LOG", text
        if "oncall_eval" in schemas:
            return "EVAL LOG", text
        return "PROD WRITE", text
    if schemas or re.match(r"^\s*(select|with|show|describe|explain)\b", text, re.I):
        return "PROD READ", text
    return "OTHER", text


def _fmt(start_ms: int, label: str, seconds: float, body: str, failed: bool, error: str, color: bool) -> str:
    t = datetime.fromtimestamp(start_ms / 1000).strftime("%H:%M:%S")
    out = f"{t} {label:<10} {seconds:5.1f}s  {body}"
    if failed:
        out += f"\n{'':28}FAILED: {' '.join(error.split())[:160]}"
    if color:
        code = "1;31" if failed else COLORS.get(label, "37")
        out = f"\x1b[{code}m{out}\x1b[0m"
    return out


class _Printer:
    """Prints statements, folding dbt's chatter: the several statements dbt sends for one model become one
    line, and a run of passing tests becomes one line. Failures always get their own line."""

    def __init__(self, color: bool, width: int):
        self.color, self.width, self.group = color, width, None

    def flush(self) -> None:
        g, self.group = self.group, None
        if not g:
            return
        names = g["names"]
        short = f"{', '.join(names[:3])}{', ...' if len(names) > 3 else ''}"
        if g["kind"] == "test":
            body = f"tests x{len(names)} passed: {short}"
        elif g["kind"] == "clone":
            body = f"zero-copy SHALLOW CLONE of {len(names)} bronze tables into beacon.{g['name']}: {short}"
        elif g["kind"] == "dbt":
            body = "dbt setup (catalog lookups)"
        else:
            body = f"{g['kind']} {g['name']} built"
        label = "SANDBOX" if g["kind"] == "clone" else "DBT"
        print(_fmt(g["start"], label, g["secs"], body + g["where"], False, "", self.color)[:self.width + 60],
              flush=True)

    def add(self, q) -> str:
        sql = q.query_text or ""
        label, text = classify(sql)
        failed = bool(q.status and q.status.value == "FAILED")
        secs = (q.duration or 0) / 1000
        node = dbt_node(sql) if label == "DBT" else None
        clone = re.search(r"TABLE beacon\.(\w+)\.(\w+) SHALLOW CLONE", text, re.I) if label == "SANDBOX" else None
        if clone and not failed:
            node, text = ("clone", clone.group(1)), ""
            name = clone.group(2)
            if self.group and self.group["key"] == ("clone", clone.group(1)):
                self.group["secs"] += secs
                self.group["names"].append(name)
                self.group["seen"] = time.time()
                return label
            self.flush()
            self.group = {"key": ("clone", clone.group(1)), "kind": "clone", "name": clone.group(1),
                          "names": [name], "secs": secs, "start": q.query_start_time_ms or 0, "where": "",
                          "seen": time.time()}
            return label
        if node and not failed:
            kind, name = node
            key = ("test",) if kind == "test" else (kind, name)
            where = " (sandbox)" if text.endswith("(sandbox)") else ""
            if self.group and self.group["key"] == key:
                self.group["secs"] += secs
                self.group["seen"] = time.time()
                if kind == "test" and name not in self.group["names"]:
                    self.group["names"].append(name)
                return label
            self.flush()
            self.group = {"key": key, "kind": kind, "name": name, "names": [name], "secs": secs,
                          "start": q.query_start_time_ms or 0, "where": where, "seen": time.time()}
            return label
        self.flush()
        print(_fmt(q.query_start_time_ms or 0, label, secs, text[:self.width], failed, q.error_message or "",
                   self.color), flush=True)
        return label


def feed(since: str | None = None, until: str | None = None, interval: float = 2.0, width: int = 110,
         color: bool = True) -> int:
    from databricks.sdk.service.sql import QueryFilter, TimeRange
    from .dbx import workspace
    w = workspace()
    warehouse = os.environ["DATABRICKS_HTTP_PATH"].rstrip("/").rsplit("/", 1)[-1]
    me = w.current_user.me().id
    start = _ms(since) if since else int(time.time() * 1000) - 5_000
    end = _ms(until) if until else None
    seen: set[str] = set()
    counts: dict[str, int] = {}
    if color and os.name == "nt":
        os.system("")                                # turns on ANSI colors in the Windows console
    print(f"Warehouse {warehouse}: statements by you, {'replaying' if end else 'following from'} "
          f"{datetime.fromtimestamp(start / 1000):%H:%M:%S}. Ctrl+C to stop.\n", flush=True)
    printer = _Printer(color, width)
    try:
        while True:
            rng = TimeRange(start_time_ms=start, end_time_ms=end or int(time.time() * 1000))
            resp = w.query_history.list(filter_by=QueryFilter(warehouse_ids=[warehouse], user_ids=[int(me)],
                                                              query_start_time_range=rng), max_results=1000)
            done = [q for q in (resp.res or []) if q.query_id not in seen and q.status and
                    q.status.value in ("FINISHED", "FAILED", "CANCELED")]
            for q in sorted(done, key=lambda q: q.query_start_time_ms or 0):
                seen.add(q.query_id)
                label = printer.add(q)
                counts[label] = counts.get(label, 0) + 1
            if end:
                break
            # Quiet for a while: show the group being built. (Not on every empty poll: a clone or a dbt
            # model can take longer than one poll, and the group would print in pieces.)
            if not done and printer.group and time.time() - printer.group["seen"] > 8:
                printer.flush()
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    printer.flush()
    print("\n" + " · ".join(f"{k}: {v}" for k, v in sorted(counts.items())) if counts else "\nNo statements.")
    if counts.get("PROD WRITE"):
        print("Writes outside the sandbox and the ops log happened. Check them.")
    return 0
