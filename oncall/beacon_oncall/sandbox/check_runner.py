"""Run agent/checks.py from a given checkout against a given schema, outside Databricks.

Runs as its own process so each checkout's config.py / checks.py is imported
fresh. `databricks.sdk.runtime.spark` is replaced by a shim that sends the SQL
to the warehouse, and `beacon.bronze.<table>` constants are pointed at the
sandbox schema. The checks are SELECT-only, so this never writes anything.

    python -m beacon_oncall.sandbox.check_runner --agent-dir <checkout>/agent \
        --schema sbx_x --checks macro_freshness,markets_duplicates
Prints one JSON list of results on the last line of stdout.
"""
from __future__ import annotations

import argparse
import importlib
import json
import sys
import types

NOT_REPRODUCIBLE = {"job_runs"}  # reads the Jobs API, not tables


class _Row(dict):
    def __getattr__(self, k):
        try:
            return self[k]
        except KeyError as e:
            raise AttributeError(k) from e

    def asDict(self):
        return dict(self)


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class _Spark:
    def sql(self, statement: str):
        from beacon_oncall.dbx import execute
        return _Result([_Row(r) for r in execute(statement)])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--agent-dir", required=True)
    ap.add_argument("--schema", required=True, help="schema holding the bronze tables")
    ap.add_argument("--checks", default="", help="comma-separated check function names; empty = all")
    a = ap.parse_args()

    runtime = types.ModuleType("databricks.sdk.runtime")
    runtime.spark = _Spark()
    sys.modules["databricks.sdk.runtime"] = runtime
    sys.path.insert(0, a.agent_dir)
    checks = importlib.import_module("checks")

    for name, value in list(vars(checks).items()):
        if isinstance(value, str) and value.startswith("beacon.bronze."):
            setattr(checks, name, value.replace("beacon.bronze.", f"beacon.{a.schema}.", 1))

    wanted = {c.strip() for c in a.checks.split(",") if c.strip()}
    out = []
    for fn in checks.CHECKS:
        if wanted and fn.__name__ not in wanted:
            continue
        if fn.__name__ in NOT_REPRODUCIBLE:
            out.append({"check_name": fn.__name__, "status": "skipped",
                        "message": "Reads the Jobs API, so it can't be reproduced in a sandbox."})
            continue
        try:
            for r in fn():
                out.append({"check_name": r.check_name, "table_name": r.table_name,
                            "severity": r.severity, "status": r.status, "message": r.message,
                            "observed": r.observed})
        except Exception as e:
            out.append({"check_name": fn.__name__, "status": "error", "message": f"{type(e).__name__}: {e}"})
    print(json.dumps(out, default=str))


if __name__ == "__main__":
    main()
