"""Turn loadtest/results/*.json into tables. Prints markdown; redirect it into a file.

    python loadtest/report.py > loadtest/results/tables.md
"""
import json
from pathlib import Path

R = Path(__file__).resolve().parent / "results"
runs = {}
for p in sorted(R.glob("*_*x.json"), key=lambda p: int(p.stem.split("_")[-1][:-1])):
    runs[int(p.stem.split("_")[-1][:-1])] = json.loads(p.read_text())
scales = list(runs)


def fmt(n):
    return f"{n:,}" if isinstance(n, int) else str(n)


def main_models(run):
    return {n["node"]: n["seconds"] for d in run.get("dbt", []) if d["label"] == "full" for n in d["nodes"]
            if n["kind"] in ("model", "snapshot")}


print("## Scale ladder\n")
print("| Scale | markets_raw | company_prices_raw | quotes_raw | dbt run | dbt re-run, no new data | dbt test | tests (pass/fail) |")
print("|---|---|---|---|---|---|---|---|")
for k in scales:
    r = runs[k]; rows = r["setup"]["rows"]
    d = {x["label"]: x for x in r.get("dbt", [])}
    t = r.get("dbt_test", {}); c = t.get("status_counts", {})
    print(f"| {k}x | {fmt(rows['markets_raw'])} | {fmt(rows['company_prices_raw'])} | {fmt(rows['quotes_raw'])} | "
          f"{d['full']['wall_seconds']:.0f}s | {d['rerun']['wall_seconds']:.0f}s | {t.get('wall_seconds', 0):.0f}s | "
          f"{c.get('pass', 0)}/{c.get('fail', 0)} |")

big, small = scales[-1], scales[0]
mb, ms = main_models(runs[big]), main_models(runs[small])
print(f"\n## Slowest models at {big}x (seconds, and growth versus {small}x)\n")
print(f"| Model | {small}x | {big}x | Growth |")
print("|---|---|---|---|")
for n, sec in sorted(mb.items(), key=lambda x: -x[1])[:10]:
    base = ms.get(n)
    print(f"| {n} | {base} | {sec} | {'-' if not base else f'{sec / base:.1f}x'} |")

for k in scales:
    m = runs[k].get("dbt_Medium")
    if m:
        f = [x for x in m if x["label"] == "full"][0]
        top = sorted(f["nodes"], key=lambda n: -n["seconds"])[:4]
        print(f"\n## Same {k}x build on a Medium warehouse\n")
        print(f"Full refresh: {f['wall_seconds']:.0f}s (2X-Small: {[x for x in runs[k]['dbt'] if x['label']=='full'][0]['wall_seconds']:.0f}s). "
              f"Slowest: " + ", ".join(f"{n['node']} {n['seconds']:.0f}s" for n in top) + ".")

print("\n## Streaming ingest (Auto Loader)\n")
print("| Scale | rows | files | run time | rows/second | result |")
print("|---|---|---|---|---|---|")
for k in scales:
    s = runs[k].get("stream")
    if s:
        print(f"| {k}x | {fmt(s['rows_loaded'])} | {s['files']} | {s['run_seconds_exec']:.0f}s | "
              f"{fmt(s['rows_per_second'])} | {s['result']} |")

print("\n## Concurrent queries\n")
print("| Scale | Warehouse | Users | Queries | Errors | Queries/s | p50 | p95 | Max |")
print("|---|---|---|---|---|---|---|---|---|")
for k in scales:
    for key, res in runs[k].items():
        if key.startswith("concurrency_") and "invalid" not in key:
            for u, v in res.items():
                print(f"| {k}x | {key[12:]} | {u} | {v['queries']} | {v['errors']} | {v['qps']} | {v['p50']}s | "
                      f"{v['p95']}s | {v['max']}s |")
b = json.loads((R / "budget.json").read_text())
print(f"\nEstimated spend: ${b['spent_usd']:.2f}\n")
