"""Beacon load test: how do the pipeline and the warehouse behave as the data grows?

Everything runs in a throwaway schema (beacon.lt_<tag>_<k>x). Production tables are only read.
A dedicated serverless warehouse is used so the production one is never resized.

    cd oncall
    uv run python ../loadtest/run_loadtest.py resize --size 2X-Small
    uv run python ../loadtest/run_loadtest.py setup  --scale 10
    uv run python ../loadtest/run_loadtest.py dbt    --scale 10
    uv run python ../loadtest/run_loadtest.py stream --scale 10
    uv run python ../loadtest/run_loadtest.py concurrency --scale 10
    uv run python ../loadtest/run_loadtest.py report
    uv run python ../loadtest/run_loadtest.py cleanup --scale 10

Scale k clones the real rows of markets_raw, company_prices_raw and quotes_raw k times, giving each copy
its own symbol names (AAPL, AAPL_1, AAPL_2, ...). The small tables are shallow clones. Scale 1 is the real data.

A budget tracker adds up (statement seconds x DBU/hour x list price) and refuses to start a step once the
cap is reached. It's an estimate: it leaves out warehouse start-up and the 1 minute idle before auto-stop.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from databricks import sql as dbsql
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results"
WORK = HERE / "work"
load_dotenv(ROOT / ".env")

WAREHOUSE_ID = os.getenv("LOADTEST_WAREHOUSE_ID", "7fbe5cf5498edf61")
HOST = os.environ["DATABRICKS_HOST"].rstrip("/")
TOKEN = os.environ["DATABRICKS_TOKEN"]
CAP_USD = float(os.getenv("LOADTEST_CAP_USD", "15"))
DBU_PER_HOUR = {"2X-Small": 4, "X-Small": 6, "Small": 12, "Medium": 24, "Large": 40}
JOB_USD_PER_HOUR = 1.5                    # serverless job compute allowance; checked against billing afterwards
SCALED = ("markets_raw", "company_prices_raw", "quotes_raw")
TAG = os.getenv("LOADTEST_TAG", "a")

_lock = threading.Lock()


# ---------- plumbing ----------
def api(method: str, path: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(f"{HOST}{path}", method=method, headers={"Authorization": f"Bearer {TOKEN}",
                                 "Content-Type": "application/json"}, data=json.dumps(body).encode() if body else None)
    with urllib.request.urlopen(req, timeout=120) as r:
        raw = r.read()
    return json.loads(raw) if raw else {}


def bundle_files() -> str:
    """Where `databricks bundle deploy -t dev` put the repo files, for the signed-in user."""
    me = api("GET", "/api/2.0/preview/scim/v2/Me")["userName"]
    return f"/Workspace/Users/{me}/.bundle/beacon/dev/files"


def warehouse() -> dict:
    return api("GET", f"/api/2.0/sql/warehouses/{WAREHOUSE_ID}")


def usd_per_dbu() -> float:
    c = connect()
    cur = c.cursor()
    cur.execute("SELECT pricing.default FROM system.billing.list_prices WHERE sku_name LIKE '%SERVERLESS_SQL%' "
                "AND cloud='AWS' AND price_end_time IS NULL LIMIT 1")
    row = cur.fetchone()
    c.close()
    return float(row[0]) if row else 0.70


_conn = None


def connect():
    return dbsql.connect(server_hostname=HOST.replace("https://", ""), http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
                         access_token=TOKEN, session_configuration={"TIMEZONE": "America/New_York", "use_cached_result": "false"})


def _budget_path() -> Path:
    return RESULTS / "budget.json"


def budget() -> dict:
    p = _budget_path()
    return json.loads(p.read_text()) if p.exists() else {"spent_usd": 0.0, "items": []}


def spend(usd: float, what: str) -> None:
    with _lock:
        b = budget()
        b["spent_usd"] = round(b["spent_usd"] + usd, 4)
        b["items"].append({"what": what, "usd": round(usd, 4)})
        RESULTS.mkdir(parents=True, exist_ok=True)
        _budget_path().write_text(json.dumps(b, indent=1))


def check_budget(step: str) -> None:
    spent = budget()["spent_usd"]
    if spent >= CAP_USD:
        sys.exit(f"Budget cap ${CAP_USD:.2f} reached (${spent:.2f} estimated). Not starting: {step}")


def wh_cost(seconds: float) -> float:
    size = warehouse()["cluster_size"]
    clusters = warehouse().get("num_clusters") or 1
    return seconds / 3600 * DBU_PER_HOUR[size] * max(clusters, 1) * _price


_price = 0.70


def timed(cur, sql: str, what: str = "") -> tuple[float, list]:
    t0 = time.time()
    cur.execute(sql)
    rows = cur.fetchall() if cur.description else []
    dt = time.time() - t0
    spend(dt / 3600 * DBU_PER_HOUR[_size] * _price, what or sql[:60])
    return dt, rows


_size = "2X-Small"


def save(scale: int, key: str, value) -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    p = RESULTS / f"{TAG}_{scale}x.json"
    d = json.loads(p.read_text()) if p.exists() else {}
    if isinstance(value, dict) and isinstance(d.get(key), dict) and key.startswith("concurrency_"):
        value = {**d[key], **value}          # several runs of different user counts add up
    d[key] = value
    p.write_text(json.dumps(d, indent=1, default=str))


def schema(scale: int) -> str:
    return f"lt_{TAG}_{scale}x"


def init() -> None:
    global _price, _size
    _size = warehouse()["cluster_size"]
    _price = usd_per_dbu()


# ---------- steps ----------
def cmd_resize(a) -> None:
    w = warehouse()
    api("POST", f"/api/2.0/sql/warehouses/{WAREHOUSE_ID}/edit", {
        "name": w["name"], "cluster_size": a.size, "min_num_clusters": 1, "max_num_clusters": a.clusters,
        "auto_stop_mins": 1, "enable_serverless_compute": True, "warehouse_type": w.get("warehouse_type", "PRO")})
    w = warehouse()
    print(f"warehouse {w['name']}: {w['cluster_size']}, clusters 1..{w['max_num_clusters']}, state {w['state']}")


def source_tables() -> list[str]:
    text = (ROOT / "dbt/models/staging/_sources.yml").read_text(encoding="utf-8")
    return re.findall(r"^\s{6}- name: (\w+)", text, re.M)


def cmd_setup(a) -> None:
    init(); check_budget("setup")
    s, k = schema(a.scale), a.scale
    conn = connect(); cur = conn.cursor()
    timed(cur, f"DROP SCHEMA IF EXISTS beacon.{s} CASCADE")
    timed(cur, f"CREATE SCHEMA beacon.{s}")
    counts, t_all = {}, time.time()
    for t in source_tables():
        src = f"beacon.bronze.{t}"
        try:
            if t in SCALED and k > 1:
                cols = [r[0] for r in timed(cur, f"DESCRIBE TABLE {src}")[1] if r[0] and not r[0].startswith("#")]
                sel = ", ".join(f"CASE WHEN i = 0 THEN symbol ELSE concat(symbol, '_', i) END AS symbol" if c == "symbol"
                                else f"`{c}`" for c in cols)
                timed(cur, f"CREATE TABLE beacon.{s}.{t} LIKE {src}")
                dt, _ = timed(cur, f"INSERT INTO beacon.{s}.{t} SELECT {sel} FROM {src} "
                                   f"CROSS JOIN (SELECT explode(sequence(0, {k - 1})) AS i)", f"fill {t}")
            else:
                timed(cur, f"CREATE TABLE beacon.{s}.{t} SHALLOW CLONE {src}")
            counts[t] = timed(cur, f"SELECT count(*) FROM beacon.{s}.{t}")[1][0][0]
        except Exception as e:
            counts[t] = f"skipped: {str(e)[:120]}"
    save(k, "setup", {"schema": s, "rows": counts, "seconds": round(time.time() - t_all, 1)})
    print(json.dumps(counts, indent=1)); conn.close()


def write_profile(scale: int) -> Path:
    d = WORK / f"profile_{scale}"
    d.mkdir(parents=True, exist_ok=True)
    (d / "profiles.yml").write_text(f"""beacon:
  target: sandbox
  outputs:
    sandbox:
      type: databricks
      host: "{HOST.replace('https://', '')}"
      http_path: "/sql/1.0/warehouses/{WAREHOUSE_ID}"
      token: "{TOKEN}"
      catalog: beacon
      schema: {schema(scale)}
      threads: {os.getenv('LOADTEST_DBT_THREADS', '4')}
""", encoding="utf-8")
    return d


def run_dbt(scale: int, verb: str, extra: list[str], label: str) -> dict:
    exe = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    tgt = WORK / f"target_{scale}_{label}"
    cmd = [str(exe), "--no-use-colors", "--log-path", str(WORK / f"logs_{scale}"), verb, "--target", "sandbox",
           "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(write_profile(scale)), "--target-path", str(tgt),
           "--vars", json.dumps({"bronze_schema": schema(scale)}), *extra]
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=3 * 3600, cwd=ROOT / "dbt")
    wall = time.time() - t0
    spend(wall / 3600 * DBU_PER_HOUR[_size] * _price, f"dbt {verb} {label} {scale}x")
    nodes = []
    rr = tgt / "run_results.json"
    if rr.exists():
        for r in json.loads(rr.read_text())["results"]:
            nodes.append({"node": r["unique_id"].split(".")[-2] if r["unique_id"].startswith("test.") else
                          r["unique_id"].split(".")[-1], "kind": r["unique_id"].split(".")[0], "status": r["status"],
                          "seconds": round(r["execution_time"], 2)})
    return {"verb": verb, "label": label, "wall_seconds": round(wall, 1), "returncode": p.returncode,
            "nodes": nodes, "tail": (p.stdout or p.stderr)[-1500:]}


def cmd_dbt(a) -> None:
    init(); check_budget("dbt")
    k, out = a.scale, []
    fr = ["--full-refresh"] if a.full_refresh else []
    if not a.skip_seed:
        out.append(run_dbt(k, "seed", [], "seed"))
    out.append(run_dbt(k, "run", ["--exclude", "resource_type:snapshot", *fr], "full"))
    for r in out:
        print(r["verb"], r["label"], f"{r['wall_seconds']}s rc={r['returncode']}")
    if out[-1]["returncode"] != 0:
        print(out[-1]["tail"])
    if not a.no_rerun:
        # Second pass: an incremental run with nothing new, to price the "no change" daily run.
        check_budget("dbt incremental")
        out.append(run_dbt(k, "run", ["--exclude", "resource_type:snapshot"], "rerun"))
        print("rerun", out[-1]["wall_seconds"], "s")
    save(k, a.save_as, out)
    if a.tests:
        check_budget("dbt test")
        t = run_dbt(k, "test", [], "test")
        counts = {}
        for n in t["nodes"]:
            counts[n["status"]] = counts.get(n["status"], 0) + 1
        t["status_counts"] = counts
        save(k, "dbt_test", t)
        print("tests", t["wall_seconds"], "s", counts)


def cmd_stream(a) -> None:
    init(); check_budget("stream")
    k, s = a.scale, schema(a.scale)
    conn = connect(); cur = conn.cursor()
    timed(cur, f"CREATE VOLUME IF NOT EXISTS beacon.{s}.landing")
    timed(cur, f"CREATE VOLUME IF NOT EXISTS beacon.{s}.ckpt")
    land, ckpt = f"/Volumes/beacon/{s}/landing", f"/Volumes/beacon/{s}/ckpt/quotes"
    rows = timed(cur, f"SELECT count(*) FROM beacon.{s}.quotes_raw")[1][0][0]
    files = max(8, min(2000, rows // 50_000))
    gen_s, _ = timed(cur, f"INSERT OVERWRITE DIRECTORY '{land}/b1' USING JSON SELECT /*+ REPARTITION({files}) */ "
                          f"symbol, price, volume, trade_time, conditions FROM beacon.{s}.quotes_raw", "generate files")
    table = f"beacon.{s}.quotes_stream"
    timed(cur, f"CREATE TABLE IF NOT EXISTS {table} (symbol STRING, price DOUBLE, volume DOUBLE, trade_time BIGINT, "
               f"conditions ARRAY<STRING>, trade_ts TIMESTAMP, _ingested_at TIMESTAMP)")
    conn.close()
    body = {"run_name": f"loadtest-autoloader-{s}", "tasks": [{
        "task_key": "autoloader", "environment_key": "default",
        "spark_python_task": {"python_file": f"{bundle_files()}/ingest/stream_finnhub_autoloader.py",
                              "parameters": ["--landing", f"{land}/b1", "--checkpoint", ckpt, "--table", table]}}],
        "environments": [{"environment_key": "default", "spec": {"environment_version": "4"}}]}
    run_id = api("POST", "/api/2.1/jobs/runs/submit", body)["run_id"]
    while True:
        r = api("GET", f"/api/2.1/jobs/runs/get?run_id={run_id}")
        if r["state"]["life_cycle_state"] in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            break
        time.sleep(10)
    task = r["tasks"][0]
    out = api("GET", f"/api/2.1/jobs/runs/get-output?run_id={task['run_id']}")
    progress = [json.loads(l[9:]) for l in (out.get("logs") or "").splitlines() if l.startswith("PROGRESS ")]
    exec_s = (task.get("execution_duration") or 0) / 1000
    spend(exec_s / 3600 * JOB_USD_PER_HOUR, f"autoloader {s}")
    conn = connect(); cur = conn.cursor()
    loaded = timed(cur, f"SELECT count(*) FROM {table}")[1][0][0]
    conn.close()
    res = {"rows_generated": rows, "files": files, "generate_seconds": round(gen_s, 1), "run_seconds_exec": exec_s,
           "run_setup_seconds": (task.get("setup_duration") or 0) / 1000, "result": task["state"].get("result_state"),
           "rows_loaded": loaded, "rows_per_second": round(loaded / exec_s) if exec_s else None, "progress": progress,
           "error": out.get("error")}
    save(k, "stream", res)
    print(json.dumps(res, indent=1))


QUERIES = {
    "recent_aggregate": "SELECT symbol, max(obs_date) AS last_day, avg(daily_return) AS avg_ret, max(drawdown) AS dd "
                        "FROM beacon.{s}.mart_market_daily WHERE obs_date >= date_sub(current_date(), {days}) "
                        "GROUP BY symbol ORDER BY avg_ret DESC LIMIT 50",
    "symbol_lookup": "SELECT * FROM beacon.{s}.mart_market_daily WHERE symbol = '{sym}' ORDER BY obs_date DESC LIMIT 30",
    "intraday_today": "SELECT symbol, count(*) AS bars, sum(volume) AS vol FROM beacon.{s}.mart_intraday_bars "
                      "GROUP BY symbol ORDER BY vol DESC LIMIT 20",
}


def cmd_concurrency(a) -> None:
    init(); check_budget("concurrency")
    k, s = a.scale, schema(a.scale)
    c = connect(); cur = c.cursor()
    syms = [r[0] for r in timed(cur, f"SELECT DISTINCT symbol FROM beacon.{s}.mart_market_daily LIMIT 500")[1]]
    c.close()
    results = {}
    for users in a.users:
        lat, errs = [], 0

        def worker(_):
            nonlocal errs
            conn = connect(); cu = conn.cursor(); mine = []
            for _i in range(a.queries):
                name = random.choice(list(QUERIES))
                sym = random.choice(syms)
                q = QUERIES[name].format(s=s, sym=sym, days=random.randint(200, 900), pfx=sym[:2], lim=random.randint(10, 40))
                t0 = time.time()
                try:
                    cu.execute(q); cu.fetchall(); mine.append((name, time.time() - t0))
                except Exception:
                    errs += 1
            conn.close()
            return mine

        t0 = time.time()
        with ThreadPoolExecutor(users) as ex:
            for part in ex.map(worker, range(users)):
                lat += part
        wall = time.time() - t0
        spend(wall / 3600 * DBU_PER_HOUR[_size] * _price * max(warehouse().get("num_clusters") or 1, 1),
              f"concurrency {users}")
        vals = sorted(v for _, v in lat)
        results[users] = {"queries": len(vals), "errors": errs, "wall_seconds": round(wall, 1),
                          "qps": round(len(vals) / wall, 2), "p50": round(statistics.median(vals), 2),
                          "p95": round(vals[int(len(vals) * 0.95) - 1], 2), "max": round(vals[-1], 2),
                          "clusters": warehouse().get("num_clusters"), "size": _size}
        print(users, results[users])
    save(k, f"concurrency_{_size}_{warehouse()['max_num_clusters']}c", results)


def cmd_cleanup(a) -> None:
    init()
    c = connect(); cur = c.cursor()
    cur.execute(f"DROP SCHEMA IF EXISTS beacon.{schema(a.scale)} CASCADE")
    c.close(); print("dropped", schema(a.scale))


def main() -> None:
    ap = argparse.ArgumentParser(); sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("resize"); s.add_argument("--size", required=True); s.add_argument("--clusters", type=int, default=1)
    for name in ("setup", "dbt", "stream", "concurrency", "cleanup"):
        s = sub.add_parser(name); s.add_argument("--scale", type=int, required=True)
        if name == "dbt":
            s.add_argument("--tests", action="store_true")
            s.add_argument("--full-refresh", action="store_true")
            s.add_argument("--skip-seed", action="store_true")
            s.add_argument("--no-rerun", action="store_true")
            s.add_argument("--save-as", default="dbt", help="key in the results file, e.g. dbt_Medium")
        if name == "concurrency":
            s.add_argument("--users", type=int, nargs="+", default=[1, 5, 10, 25])
            s.add_argument("--queries", type=int, default=12)
    sub.add_parser("budget")
    a = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if a.cmd == "budget":
        b = budget(); print(f"estimated spend ${b['spent_usd']:.2f} of ${CAP_USD:.2f} cap"); return
    globals()[f"cmd_{a.cmd}"](a)


if __name__ == "__main__":
    main()
