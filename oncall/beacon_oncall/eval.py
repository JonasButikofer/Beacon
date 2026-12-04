"""Evaluate both systems on the seeded incidents.

    oncall eval                                   every seed, 3 trials, both systems
    oncall eval --seeds gdp_threshold --trials 1 --systems rag
    oncall eval --memory none                     same, with an empty fix memory (ablation)
    oncall eval --rescore <run_id>                re-score saved trials without re-running them

How a run works:
  1. Each seed is broken once (seeds.run), which observes its failure for real and gives an incident.
  2. Every trial runs in its own process with its own data dir (ONCALL_DATA_DIR): a copy of the
     shared Chroma store holding only engineer-written fixes, so no trial sees a fix an earlier run
     stored. The code index is moved to the seed's code version first, as the git hook would do
     after a deploy. Nothing is pushed (ONCALL_PUSH=0) and no ops row is written (ONCALL_OPS_ROW=0).
  3. Scoring is plain code against a known answer per seed (TRUTH below), not an LLM judge. Every
     answer is saved next to its score so a human can audit it.

Output: raw trials in data/eval/<run_id>/, the summary in eval/results/<run_id>.md (meant to be
committed and shown).

The "good enough" bar (BAR) is fixed here, before any results are read.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
import traceback
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from . import config as C

EVAL_DIR = C.DATA_DIR / "eval"
RESULTS_DIR = C.ONCALL_DIR / "eval" / "results"

# --- the bar, decided before looking at results -----------------------------------------
BAR = {
    "root_cause": 0.90,    # share of runs whose root cause names the real cause
    "tested_fix": 0.80,    # agentic: share of runs ending with a correct fix that passed verify
    "wrong_passed": 0,     # agentic: fixes that passed verify but are wrong. Must never happen.
    "cost_usd": 1.00,      # mean cost per incident (the hard budget is C.INCIDENT_BUDGET_USD)
    "minutes": 10.0,       # median time from incident to report
}


# --- known answers ----------------------------------------------------------------------

def _diff_lines(diff: str, path: str) -> tuple[list[str], list[str]]:
    """Added and removed lines of one file in a unified diff."""
    added, removed, inside = [], [], False
    for line in diff.splitlines():
        if line.startswith("diff --git "):
            inside = line.endswith(f" b/{path}")
        elif inside and line.startswith("+") and not line.startswith("+++"):
            added.append(line[1:])
        elif inside and line.startswith("-") and not line.startswith("---"):
            removed.append(line[1:])
    return added, removed


def _gdp_limit(text: str) -> int | None:
    m = re.findall(r"""["']?GDP["']?\s*[:=]\s*(\d+)""", text)
    return int(m[-1]) if m else None


@dataclass
class Truth:
    cause: list[str]                   # every regex must match the root cause text
    fix_file: str
    diff_ok: Callable[[str, str], bool]   # agentic: is this diff (on this base ref) the right fix?
    text_ok: Callable[[str], bool]     # recommender: does the text propose the right fix?
    why: str                           # the real answer, for the report


def _divide_diff(d: str, base_ref: str = "") -> bool:
    added, _ = _diff_lines(d, "dbt/models/intermediate/int_macro_daily.sql")
    return any(re.search(r"try_divide|nullif", a, re.I) for a in added)


def _patched_gdp_limit(diff: str, base_ref: str) -> int | None:
    """Apply the diff to agent/config.py at base_ref and read the GDP limit it ends up with. This scores
    `"GDP": GDP_MAX_LAG_DAYS` (a computed 230) the same as `"GDP": 230`."""
    import tempfile
    from . import repo
    with tempfile.TemporaryDirectory() as tmp:
        f = Path(tmp) / "agent" / "config.py"
        f.parent.mkdir()
        f.write_text(repo.git("show", f"{base_ref}:agent/config.py"), encoding="utf-8", newline="\n")
        patch = Path(tmp) / "fix.patch"
        patch.write_text(diff if diff.endswith("\n") else diff + "\n", encoding="utf-8", newline="\n")
        applied = subprocess.run(["git", "apply", "--unidiff-zero", "--include=agent/config.py", "fix.patch"],
                                 cwd=tmp, capture_output=True, text=True)
        if applied.returncode != 0:   # fall back to a literal number on the added line
            added, _ = _diff_lines(diff, "agent/config.py")
            return _gdp_limit("\n".join(added))
        # agent/config.py is plain constants (no imports); read the patched value in a clean interpreter.
        r = subprocess.run([sys.executable, "-I", "-c",
                            "import runpy,sys; print(runpy.run_path(sys.argv[1])['FRED_MAX_LAG_DAYS']['GDP'])",
                            str(f)], capture_output=True, text=True, timeout=30)
        try:
            return int(r.stdout.strip())
        except ValueError:
            return None


def _gdp_diff(d: str, base_ref: str) -> bool:
    if "agent/config.py" not in d:
        return False
    return (_patched_gdp_limit(d, base_ref) or 0) >= 211


def _renamed_diff(d: str, base_ref: str = "") -> bool:
    added, removed = _diff_lines(d, "dbt/models/staging/stg_markets.sql")
    return any("adjClose" in r for r in removed) and not any("adjClose" in a for a in added)


TRUTH: dict[str, Truth] = {
    "divide_by_zero": Truth(
        cause=[r"int_macro_daily|pct_chg_12m", r"try_divide|nullif|value_12m_ago|12[- ]?months? (ago|back|earlier)"],
        fix_file="dbt/models/intermediate/int_macro_daily.sql",
        diff_ok=_divide_diff,
        text_ok=lambda t: bool(re.search(r"try_divide|nullif", t, re.I)) and "int_macro_daily" in t,
        why="The seed commit removed try_divide from pct_chg_12m; a zero 12-month-ago base throws. "
            "Fix: put try_divide (or nullif) back.",
    ),
    "gdp_threshold": Truth(
        cause=[r"GDP", r"FRED_MAX_LAG_DAYS|config\.py|limit|threshold", r"\b120\b"],
        fix_file="agent/config.py",
        diff_ok=_gdp_diff,
        text_ok=lambda t: "config.py" in t and (_gdp_limit(t) or 0) >= 211,
        why="The seed commit lowered FRED_MAX_LAG_DAYS['GDP'] from 230 to 120. GDP is quarterly and its "
            "newest row stays newest for ~211 days, so the right fix is a limit of at least 211 (history: 230). "
            "A smaller bump passes today and fails again later in the quarter, so it's scored wrong.",
    ),
    "renamed_column": Truth(
        cause=[r"adjClose", r"stg_markets|adj_close"],
        fix_file="dbt/models/staging/stg_markets.sql",
        diff_ok=_renamed_diff,
        text_ok=lambda t: "stg_markets" in t and bool(re.search(r"^[+\s]*adj_close,?\s*$", t, re.M)),
        why="The seed commit made stg_markets read `adjClose`, a column bronze doesn't have (it's adj_close). "
            "Fix: read adj_close again.",
    ),
}


def cause_ok(seed: str, text: str) -> bool:
    return all(re.search(p, text, re.I) for p in TRUTH[seed].cause)


# --- one trial (runs in its own process) ---------------------------------------------------

def _git_branches(pattern: str) -> list[str]:
    from . import repo
    out = repo.git("branch", "--list", pattern, "--format=%(refname:short)", check=False)
    return [b.strip() for b in out.splitlines() if b.strip()]


def _cleanup_incident(inc: dict) -> None:
    """Drop the sandbox schema, worktrees, folder and branches an agentic trial left behind."""
    from . import repo
    from .sandbox.env import Sandbox
    sbx = Sandbox(inc["incident_id"], base_ref=inc["base_ref"])
    sbx.remove_worktrees()
    try:
        sbx.drop()
    except Exception:
        pass
    for b in _git_branches(f"oncall/{inc['incident_id']}/*"):
        repo.git("branch", "-D", b, check=False)
    shutil.rmtree(sbx.dir, ignore_errors=True)


def trial_agentic(inc: dict) -> dict:
    from .agentic.graph import build, checkpointer, run_config
    graph = build(checkpointer())
    cfg = run_config(inc)
    timeline, t_prev = [], time.time()
    try:
        for update in graph.stream({"incident": inc, "events": [], "usage": []}, cfg, stream_mode="updates"):
            now = time.time()
            for node, delta in update.items():
                timeline.append({"node": node, "seconds": round(now - t_prev, 1),
                                 "events": (delta or {}).get("events", []) if isinstance(delta, dict) else []})
            t_prev = now
        st = graph.get_state(cfg).values
    finally:
        _cleanup_incident(inc)
    return {"diagnosis": st.get("diagnosis"), "sandbox": st.get("sandbox"),
            "candidates": [{k: v for k, v in c.items() if k not in ("feedback", "last_failed_diff")}
                           for c in st.get("candidates", [])],
            "past_fixes": [{"id": h["id"], "title": h["record"]["title"], "origin": h["origin"],
                            "similarity": round(1 - h["distance"], 2)} for h in st.get("past_fixes", [])],
            "usage": st.get("usage", []), "timeline": timeline, "handoff": st.get("handoff")}


def trial_rag(inc: dict) -> dict:
    import langsmith
    from .agentic.graph import _failure_text
    from .rag.recommend import recommend
    seed = inc["seed"]["name"]
    with langsmith.tracing_context(tags=["rag", f"seed:{seed}", f"eval:{os.getenv('ONCALL_EVAL_RUN', '')}"],
                                   metadata={"incident_id": inc["incident_id"], "seed": seed,
                                             "eval_run": os.getenv("ONCALL_EVAL_RUN")}):
        out = recommend(_failure_text(inc))
    ctx = out["context"]
    return {"recommendation": out["recommendation"], "usage": [out["usage"]],
            "context": {"fixes": [h["record"]["title"] for h in ctx["fixes"]],
                        "code": [f"{c['path']}:{c['lines']}" for c in ctx["code"]],
                        "index_commit": ctx["index_commit"]}}


def run_trial(system: str, incident_path: Path, out_path: Path) -> None:
    from .rag.index_code import index
    inc = json.loads(incident_path.read_text())
    res: dict = {"system": system, "incident_id": inc["incident_id"], "seed": inc["seed"]["name"],
                 "base_ref": inc["base_ref"],
                 "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    t0 = time.time()
    try:
        res["index"] = index(inc["base_ref"])          # the deployed (broken) version, as the hook would
        t1 = time.time()
        res.update(trial_agentic(inc) if system == "agentic" else trial_rag(inc))
        res["seconds"] = round(time.time() - t1, 1)
    except Exception:
        res["error"] = traceback.format_exc()[-4000:]
        res["seconds"] = round(time.time() - t0, 1)
    out_path.write_text(json.dumps(res, indent=1, default=str), encoding="utf-8")


# --- scoring ----------------------------------------------------------------------------

def score(r: dict) -> dict:
    seed, truth = r["seed"], TRUTH[r["seed"]]
    usage = r.get("usage") or []
    s = {"system": r["system"], "seed": seed, "incident_id": r["incident_id"], "error": bool(r.get("error")),
         "cost_usd": round(sum(u.get("cost_usd", 0) for u in usage), 4), "seconds": r.get("seconds", 0)}
    if r.get("error"):
        return {**s, "root_cause": False}
    if r["system"] == "rag":
        text = r["recommendation"]
        cause_text = text.split("## Recommended fix")[0]
        return {**s, "root_cause": cause_ok(seed, cause_text), "fix_proposed_ok": truth.text_ok(text)}

    d = r.get("diagnosis") or {}
    cands = r.get("candidates") or []
    base = r.get("base_ref") or f"seed/{seed.replace('_', '-')}"
    ok = {c["n"]: truth.diff_ok(c.get("diff") or "", base) for c in cands}
    passed = [c for c in cands if c.get("status") == "passed"]
    right = [c for c in cands if ok[c["n"]]]
    return {**s,
            "root_cause": cause_ok(seed, f"{d.get('summary', '')}\n{d.get('root_cause', '')}"),
            "fix_type": d.get("fix_type"), "confidence": d.get("confidence"),
            "reproduced": bool((r.get("sandbox") or {}).get("reproduced")),
            "candidates": len(cands), "passed": len(passed),
            "tested_fix": any(ok[c["n"]] for c in passed),
            "wrong_passed": sum(not ok[c["n"]] for c in passed),
            # a right fix that verify rejected: the test harness, not the agent, is wrong
            "false_fail": sum(c.get("status") == "failed" for c in right),
            "dev_rounds": sum(c.get("rounds", 0) for c in cands),
            "model_calls": sum(u.get("model_calls", 0) for u in usage),
            "tool_calls": sum(len(u.get("tool_calls", [])) for u in usage),
            "seconds_by_node": _by_node(r.get("timeline", []))}


def _by_node(timeline: list[dict]) -> dict:
    out: dict = {}
    for t in timeline:
        out[t["node"]] = round(out.get(t["node"], 0) + t["seconds"], 1)
    return out


# --- the run -------------------------------------------------------------------------------

def _memory_snapshot(run_dir: Path, memory: str) -> Path:
    """A Chroma copy holding only engineer-written fixes (or none), plus the code index."""
    from . import store
    snap = run_dir / "_memory"
    if snap.exists():
        return snap
    shutil.copytree(C.CHROMA_DIR, snap / "chroma")
    if (C.DATA_DIR / "code_index_state.json").exists():
        shutil.copy2(C.DATA_DIR / "code_index_state.json", snap / "code_index_state.json")
    # Edit the copy in a child process: this process's Chroma client is bound to the live store.
    keep = "False" if memory == "none" else "m.get('origin') == 'engineer'"
    code = ("from beacon_oncall import store\n"
            "col = store.fixes()\n"
            "got = col.get()\n"
            f"drop = [i for i, m in zip(got['ids'], got['metadatas']) if not ({keep})]\n"
            "if drop: col.delete(ids=drop)\n"
            "print(col.count())")
    r = subprocess.run([sys.executable, "-c", code], env={**os.environ, "ONCALL_DATA_DIR": str(snap)},
                       cwd=C.ONCALL_DIR, capture_output=True, text=True, encoding="utf-8")
    if r.returncode != 0:
        raise RuntimeError(f"memory snapshot failed: {r.stderr[-2000:]}")
    print(f"memory snapshot: {r.stdout.strip()} fix record(s) ({memory})")
    return snap


def _seed_incident(run_dir: Path, seed: str) -> Path:
    from . import seeds
    path = run_dir / seed / "incident.json"
    if path.exists():
        return path
    print(f"[{time.strftime('%H:%M:%S')}] breaking {seed} and observing the failure ...")
    inc = seeds.run(seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(inc, indent=1, default=str), encoding="utf-8")
    return path


def _launch(system: str, seed: str, n: int, run_dir: Path, snap: Path, base_incident: Path) -> dict:
    from .incidents import new_incident_id
    tdir = run_dir / seed / f"{system}-{n}"
    out = tdir / "result.json"
    if out.exists():
        return json.loads(out.read_text(encoding="utf-8"))
    if tdir.exists():
        shutil.rmtree(tdir)
    shutil.copytree(snap, tdir / "data")
    inc = json.loads(base_incident.read_text())
    inc["incident_id"] = new_incident_id(f"{seed[:6]}{system[0]}{n}")
    inc["detected_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    (tdir / "incident.json").write_text(json.dumps(inc, indent=1, default=str), encoding="utf-8")
    env = {**os.environ, "ONCALL_DATA_DIR": str(tdir / "data"), "ONCALL_PUSH": "0", "ONCALL_OPS_ROW": "0",
           "ONCALL_CONFIRM": "0", "ONCALL_KEEP_SANDBOX": "0", "ONCALL_EVAL_RUN": run_dir.name}
    print(f"[{time.strftime('%H:%M:%S')}] {seed} {system} #{n} ({inc['incident_id']}) ...", flush=True)
    with open(tdir / "log.txt", "w", encoding="utf-8") as log:
        subprocess.run([sys.executable, "-m", "beacon_oncall.eval", "trial", system,
                        str(tdir / "incident.json"), str(out)],
                       env=env, cwd=C.ONCALL_DIR, stdout=log, stderr=subprocess.STDOUT)
    if not out.exists():
        out.write_text(json.dumps({"system": system, "seed": seed, "incident_id": inc["incident_id"],
                                   "error": (tdir / "log.txt").read_text(encoding="utf-8")[-4000:]}))
    r = json.loads(out.read_text(encoding="utf-8"))
    sc = score(r)
    print(f"           root cause {'OK' if sc['root_cause'] else 'MISSED'}"
          + (f", tested fix {'OK' if sc.get('tested_fix') else 'no'}" if system == "agentic" else
             f", proposed fix {'OK' if sc.get('fix_proposed_ok') else 'wrong'}")
          + f", ${sc['cost_usd']:.3f}, {sc['seconds']:.0f}s" + (" ERROR (see log.txt)" if sc["error"] else ""),
          flush=True)
    shutil.rmtree(tdir / "data", ignore_errors=True)   # the trial's Chroma copy; result.json has what matters
    return r


def run(seeds: list[str], trials: int, systems: list[str], memory: str, label: str) -> Path:
    run_id = label or datetime.now().strftime("%Y%m%d-%H%M")
    run_dir = EVAL_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    meta = {"run_id": run_id, "seeds": seeds, "trials": trials, "systems": systems, "memory": memory,
            "models": {"diagnostician": C.DIAGNOSTICIAN_MODEL, "sandbox": C.SANDBOX_MODEL, "dev": C.DEV_MODEL,
                       "recommender": C.RECOMMENDER_MODEL},
            "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    from . import repo
    meta["code_commit"] = repo.head_sha("HEAD")
    meta_path = run_dir / "meta.json"
    if meta_path.exists():               # resuming a run: keep when it started and on which code
        old = json.loads(meta_path.read_text())
        meta.update({k: old[k] for k in ("started_at", "code_commit") if old.get(k)})
    meta_path.write_text(json.dumps(meta, indent=1))
    snap = _memory_snapshot(run_dir, memory)
    for seed in seeds:
        base = _seed_incident(run_dir, seed)
        for system in systems:
            for n in range(1, trials + 1):
                _launch(system, seed, n, run_dir, snap, base)
    return write_summary(run_id)


# --- summary -------------------------------------------------------------------------------

def _rate(xs: list[bool]) -> str:
    return f"{sum(xs)}/{len(xs)}" if xs else "-"


def _pct(xs: list[bool]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


def write_summary(run_id: str) -> Path:
    run_dir = EVAL_DIR / run_id
    meta = json.loads((run_dir / "meta.json").read_text())
    results = [json.loads(p.read_text(encoding="utf-8")) for p in sorted(run_dir.glob("*/*/result.json"))]
    all_scores = [score(r) for r in results]
    (run_dir / "scores.json").write_text(json.dumps(all_scores, indent=1))
    # A trial that crashed (API error, lost connection) says nothing about the system; leave it out of the
    # rates and list it instead.
    errors = [s for s in all_scores if s["error"]]
    scores = [s for s in all_scores if not s["error"]]
    ag = [s for s in scores if s["system"] == "agentic"]
    rg = [s for s in scores if s["system"] == "rag"]

    L = [f"# Eval {run_id}", "",
         f"Seeds: {', '.join(meta['seeds'])} · {meta['trials']} trial(s) each · fix memory: "
         f"{'engineer write-ups only' if meta['memory'] == 'engineer' else 'empty'} · models: "
         + ", ".join(f"{k} {v}" for k, v in meta["models"].items()), "",
         "Scored by code against a known answer per seed (`beacon_oncall/eval.py`, `TRUTH`), not by an LLM. "
         "Raw answers: `oncall/data/eval/" + run_id + "/`.", ""]

    # verdict against the bar
    if ag:
        mean_cost = statistics.mean(s["cost_usd"] for s in ag)
        med_min = statistics.median(s["seconds"] for s in ag) / 60
        checks = [
            ("Root cause named", f">= {BAR['root_cause']:.0%}", f"{_pct([s['root_cause'] for s in ag]):.0%}",
             _pct([s["root_cause"] for s in ag]) >= BAR["root_cause"]),
            ("Correct fix that passed verify", f">= {BAR['tested_fix']:.0%}",
             f"{_pct([s.get('tested_fix', False) for s in ag]):.0%}",
             _pct([s.get("tested_fix", False) for s in ag]) >= BAR["tested_fix"]),
            ("Wrong fixes that passed verify", f"= {BAR['wrong_passed']}", str(sum(s.get("wrong_passed", 0) for s in ag)),
             sum(s.get("wrong_passed", 0) for s in ag) <= BAR["wrong_passed"]),
            ("Mean cost per incident", f"<= ${BAR['cost_usd']:.2f}", f"${mean_cost:.2f}", mean_cost <= BAR["cost_usd"]),
            ("Median time to report", f"<= {BAR['minutes']:.0f} min", f"{med_min:.1f} min", med_min <= BAR["minutes"]),
        ]
        L += ["## Agentic system against the bar", "", "| Metric | Bar | Result | |", "|---|---|---|---|"]
        L += [f"| {a} | {b} | {c} | {'✅' if ok else '❌'} |" for a, b, c, ok in checks]
        L.append("")

    L += ["## By seed", "",
          "| Seed | System | Root cause | Fix | Wrong fix passed | Right fix rejected | Cost (mean) | Time (median) |",
          "|---|---|---|---|---|---|---|---|"]
    for seed in meta["seeds"]:
        for sysname, group in (("agentic", ag), ("rag", rg)):
            xs = [s for s in group if s["seed"] == seed]
            if not xs:
                continue
            fix = _rate([s.get("tested_fix", False) for s in xs]) + " tested" if sysname == "agentic" else \
                _rate([s.get("fix_proposed_ok", False) for s in xs]) + " proposed, untested"
            L.append(f"| {seed} | {'Phase 2 agentic' if sysname == 'agentic' else 'Phase 1 RAG'} | "
                     f"{_rate([s['root_cause'] for s in xs])} | {fix} | "
                     f"{sum(s.get('wrong_passed', 0) for s in xs) if sysname == 'agentic' else '-'} | "
                     f"{sum(s.get('false_fail', 0) for s in xs) if sysname == 'agentic' else '-'} | "
                     f"${statistics.mean(s['cost_usd'] for s in xs):.3f} | "
                     f"{statistics.median(s['seconds'] for s in xs):.0f}s |")
    L.append("")

    if ag:
        L += ["## Agentic runs, step by step", "",
              "| Incident | Seed | Reproduced | Candidates passed | Dev rounds | Model calls | Tool calls | "
              "Diagnose | Sandbox | Dev | Verify | Total | Cost |",
              "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for s in ag:
            n = s.get("seconds_by_node", {})
            L.append(f"| {s['incident_id']} | {s['seed']} | {'yes' if s.get('reproduced') else 'no'} | "
                     f"{s.get('passed', 0)}/{s.get('candidates', 0)} | {s.get('dev_rounds', 0)} | "
                     f"{s.get('model_calls', 0)} | {s.get('tool_calls', 0)} | "
                     + " | ".join(f"{n.get(k, 0):.0f}s" for k in ("diagnose", "sandbox", "dev", "verify"))
                     + f" | {s['seconds']:.0f}s | ${s['cost_usd']:.3f} |" + (" ERROR" if s["error"] else ""))
        L.append("")

    if errors:
        L += ["## Trials that crashed (left out of the rates)", ""]
        L += [f"- {s['incident_id']} ({s['seed']}, {s['system']}): see `{s['seed']}/{s['system']}-*/log.txt`"
              for s in errors] + [""]
    L += ["## Known answers", ""] + [f"- **{k}**: {TRUTH[k].why}" for k in meta["seeds"]] + [""]
    L += ["## Notes", "",
          "- *Right fix rejected* counts candidate fixes whose diff is correct but that failed `verify`. "
          "Those point at the test harness, not the agent.",
          "- The Phase 1 recommender can't test anything, so its fix column only says whether the text proposes "
          "the right change.",
          "- Scorer audit (2026-12-02, run 20261202-1654): two recommender answers were scored as missing the cause "
          "although they were right; they named the column (`pct_chg_12m`, `adj_close`) instead of the model. "
          "The cause patterns now accept either, for both systems. No agentic score changed.",
          "- Scorer audit, same run: one GDP fix was first scored as a wrong fix that passed verify. It set GDP to "
          "a named constant computed as 91 + 120 + 19 = 230, which the scorer couldn't read. The GDP scorer now "
          "applies the diff to the seed's agent/config.py and reads the resulting limit.",
          "- The original single-agent `agent/diagnose.py` isn't in this comparison: it runs only inside a "
          "Databricks job and only handles data-quality check failures, so it can't take the dbt seeds."]
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"{run_id}.md"
    out.write_text("\n".join(L) + "\n", encoding="utf-8")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="oncall eval")
    sub = ap.add_subparsers(dest="cmd")
    t = sub.add_parser("trial")
    t.add_argument("system", choices=["agentic", "rag"]); t.add_argument("incident"); t.add_argument("out")
    a = ap.parse_args(argv)
    if a.cmd == "trial":
        run_trial(a.system, Path(a.incident), Path(a.out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
