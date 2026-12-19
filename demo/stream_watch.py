"""Watch rows arrive in beacon.bronze.quotes_raw, live.

    cd oncall && uv run python ../demo/stream_watch.py            # refresh every 2 s
    cd oncall && uv run python ../demo/stream_watch.py --every 1 --symbol-like "BINANCE%"

Each refresh runs the same query you would type by hand:

    SELECT count(*) FROM beacon.bronze.quotes_raw WHERE trade_ts::date = current_date()

and shows how many rows are new since the last refresh, the rate, and how stale the newest
trade and newest load are. Read-only. Credentials come from the repo-root .env.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from databricks import sql as dbsql
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

BARS = "▁▂▃▄▅▆▇█"
G, C, Y, D, B, R = "\033[32m", "\033[36m", "\033[33m", "\033[2m", "\033[1m", "\033[0m"


def spark(vals: list[int]) -> str:
    top = max(vals) or 1
    return "".join(BARS[min(7, round(v / top * 7))] for v in vals)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--every", type=float, default=2.0, help="seconds between refreshes")
    ap.add_argument("--symbol-like", default="%", help="SQL LIKE filter on symbol, e.g. 'BINANCE%%'")
    ap.add_argument("--log", default="", help="also append each refresh to this JSONL file (for recordings)")
    ap.add_argument("--max-seconds", type=int, default=0, help="stop after N seconds (0 = until Ctrl+C)")
    a = ap.parse_args()
    if sys.platform == "win32":
        os.system("")                      # enable ANSI colours in the Windows console
        sys.stdout.reconfigure(encoding="utf-8")

    where = f"trade_ts::date = current_date() AND symbol LIKE '{a.symbol_like}'"
    sql = (f"SELECT count(*) n, count(DISTINCT symbol) syms, max(trade_ts) last_trade, "
           f"max(_ingested_at) last_load, current_timestamp() now FROM beacon.bronze.quotes_raw WHERE {where}")

    conn = dbsql.connect(
        server_hostname=os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/"),
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
        session_configuration={"TIMEZONE": "America/New_York"},
    )
    print(f"{B}beacon.bronze.quotes_raw{R}  {D}waking the warehouse if it was stopped...{R}")
    print(f"{D}SELECT count(*) FROM beacon.bronze.quotes_raw WHERE trade_ts::date = current_date(){R}\n")

    start = time.time()
    first = prev = None
    history: list[int] = []
    cur = conn.cursor()
    try:
        while True:
            t0 = time.time()
            cur.execute(sql)
            n, syms, last_trade, last_load, now = cur.fetchone()
            if first is None:
                first = prev = n
            delta = n - prev
            history = (history + [delta])[-30:]
            rate = (n - first) / max(time.time() - start, 1)
            lag = (now - last_load).total_seconds() if last_load else None
            colour = G if delta > 0 else D
            print(f"\r{time.strftime('%H:%M:%S')}  rows today {B}{n:>10,}{R}  "
                  f"{colour}{'+' + format(delta, ','):>8}{R}  "
                  f"{C}{rate:7.1f} rows/s{R} since start  "
                  f"{Y}last load {'-' if lag is None else f'{lag:5.0f}s ago'}{R}  "
                  f"{G}{spark(history)}{R}   ", end="", flush=True)
            if delta > 0:
                print()                       # keep a line for every refresh that saw new rows
            if a.log:
                with open(a.log, "a", encoding="utf-8") as f:
                    f.write(json.dumps({"t": round(time.time() - start, 2), "clock": time.strftime("%H:%M:%S"),
                                        "n": n, "delta": delta, "rate": round(rate, 1), "lag": lag,
                                        "history": history}) + "\n")
            prev = n
            if a.max_seconds and time.time() - start >= a.max_seconds:
                break
            time.sleep(max(a.every - (time.time() - t0), 0))
    except KeyboardInterrupt:
        pass
    finally:
        print(f"\n\n{B}{(prev or 0) - (first or 0):,}{R} new rows in {time.time() - start:.0f}s")
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
