"""Handoff to the on-call engineer (code, no LLM).

For every candidate fix that passed verification:
  commit on oncall/<incident>/fix-<n> -> push -> draft PR (nothing merges without a human).
Then: write the incident report (Markdown), append a row to beacon.ops.oncall_incidents,
store each tested fix in the shared vector store (origin=agent), and drop the sandbox.

With ONCALL_CONFIRM=1 the graph pauses here (LangGraph interrupt) until the engineer
approves pushing: `oncall resume <incident_id> --approve` (or --reject).
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from langgraph.types import interrupt

from .. import config as C
from .. import dbx, repo, store
from ..sandbox.env import Sandbox
from ..store import FixRecord


def _files_in_diff(diff: str) -> list[str]:
    return sorted(set(re.findall(r"^diff --git a/(\S+) b/", diff, flags=re.M)))


def _pr_base(base_ref: str) -> str | None:
    if base_ref in ("master", "origin/master", "main"):
        return "master"
    if base_ref.startswith("seed/"):
        repo.git("push", "--force", "origin", f"{base_ref}:refs/heads/{base_ref}")
        return base_ref
    remote = repo.git("ls-remote", "--heads", "origin", base_ref, check=False).strip()
    return base_ref if remote else None


def _commit(sbx: Sandbox, c: dict, inc: dict, d: dict, schema: str) -> str:
    wt = sbx.worktree(c["n"])
    repo.git("add", "-A", cwd=wt)
    tests = "\n".join(f"  - {r['step']}: {r['summary']}" for r in c.get("results", []))
    msg = (f"{c['title']}\n\n{c['summary']}\n\nIncident {inc['incident_id']}: {d.get('error_signature', '')}\n"
           f"Root cause: {d['root_cause']}\n\nTested in sandbox beacon.{schema}:\n{tests}\n\n"
           f"Generated-by: beacon-oncall Dev agent ({C.DEV_MODEL})")
    repo.git("commit", "-q", "-m", msg, cwd=wt)
    return repo.head_sha("HEAD", cwd=wt)


def _open_pr(branch: str, base: str, title: str, body: str) -> str:
    repo.git("push", "--force", "-u", "origin", f"{branch}:refs/heads/{branch}")
    with tempfile.NamedTemporaryFile("w", suffix=".md", delete=False, encoding="utf-8") as f:
        f.write(body)
    r = subprocess.run(["gh", "pr", "create", "--draft", "--repo", C.GITHUB_REPO, "--base", base,
                        "--head", branch, "--title", title, "--body-file", f.name],
                       capture_output=True, text=True, encoding="utf-8")
    os.unlink(f.name)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip())
    return r.stdout.strip().splitlines()[-1]


# --- report -----------------------------------------------------------------------

def _usage_table(usage: list[dict]) -> str:
    rows = ["| Agent | Model | Calls | Tokens in / out | Cost | Time |", "|---|---|---|---|---|---|"]
    for u in usage:
        rows.append(f"| {u['agent']} | {u['model']} | {u['model_calls']} | {u['input_tokens']:,} / "
                    f"{u['output_tokens']:,} | ${u['cost_usd']:.3f} | {u['seconds']:.0f}s |")
    total = sum(u["cost_usd"] for u in usage)
    rows.append(f"| **Total** | | | | **${total:.3f}** | {sum(u['seconds'] for u in usage):.0f}s |")
    return "\n".join(rows)


def report(state: dict, prs: dict[int, str], push_note: str) -> str:
    inc, d = state["incident"], state["diagnosis"]
    cands = state.get("candidates", [])
    passed = [c for c in cands if c.get("status") == "passed"]
    sbx = state.get("sandbox") or {}
    if passed:
        headline = f"✅ {len(passed)} tested fix{'es' if len(passed) > 1 else ''} ready for review"
    elif d["fix_type"] == "code_change":
        headline = "⚠️ Diagnosed, but no fix passed the sandbox tests: needs you"
    else:
        headline = f"ℹ️ Diagnosed as {d['fix_type'].replace('_', ' ')}: no code fix needed"

    L = [f"# {headline}", "",
         f"**Incident** `{inc['incident_id']}` · detected {inc['detected_at']} · source `{inc['source']}` · "
         f"code `{inc['base_ref']}`  ",
         f"**Severity** `{d['severity']}`: {d.get('severity_reason', '')}", "",
         "## What broke", d["summary"], "",
         f"## Root cause (confidence: {d['confidence']})", d["root_cause"], ""]
    if d.get("evidence"):
        L += ["**Evidence**", *[f"- {e}" for e in d["evidence"]], ""]

    if sbx:
        L += ["## Reproduced in a sandbox",
              f"Schema `beacon.{sbx['schema']}` with shallow clones of {len(sbx.get('cloned', []))} bronze tables "
              f"and an unpatched checkout of `{inc['base_ref']}`.", ""]
        L += [f"- `{r['step']}` → {'**failed** (reproduced)' if r['failed_before_fix'] else 'passed (not reproduced)'}"
              f": {r['summary']}" for r in sbx.get("repro", [])]
        if sbx.get("notes"):
            L += ["", f"_Sandbox notes:_ {sbx['notes']}"]
        L.append("")

    if cands:
        L += ["## Candidate fixes", ""]
        for c in cands:
            status = {"passed": "✅ passed", "failed": "❌ failed", "pending": "⏸ not tried"}[c.get("status", "pending")]
            L += [f"### Fix {c['n']}: {c['title']} ({status})"]
            if prs.get(c["n"]):
                L.append(f"**Draft PR:** {prs[c['n']]}  ")
            L.append(f"Branch `{c['branch']}` · {c.get('rounds', 0)} dev round(s)")
            L += ["", c.get("summary") or c["approach"], ""]
            if c.get("risk"):
                L += [f"**Review this:** {c['risk']}", ""]
            if c.get("results"):
                L += ["**Sandbox tests on the fix**", *[f"- {'✅' if r['ok'] else '❌'} `{r['step']}`: {r['summary']}"
                                                        for r in c["results"]], ""]
            if c.get("diff"):
                L += ["```diff", c["diff"].strip()[:6000], "```", ""]
    if d.get("manual_actions"):
        L += ["## Manual actions", *[f"- {a}" for a in d["manual_actions"]], ""]

    past = state.get("past_fixes") or []
    if past:
        L += ["## Similar past incidents (from memory)",
              *[f"- **{h['record']['title']}** ({1 - h['distance']:.0%} similar, {h['origin']}): "
                f"{h['record']['fix_summary']}" for h in past], ""]

    L += ["## What to do now"]
    if passed:
        has_dbt = any(s["kind"] == "dbt" for s in sbx.get("plan", []))
        L += [f"1. Review {'the draft PRs' if prs else 'the branches'} above. Each fix passed the steps that "
              f"reproduced the failure{', plus a build of everything downstream (dbt @model)' if has_dbt else ''}.",
              "2. Pick one, mark it ready and merge. Then rerun the failed job (or wait for the next scheduled run).",
              "3. Nothing has been merged or rerun; prod is untouched."]
    elif d["fix_type"] == "code_change":
        L += ["1. Start from the root cause and the failed attempts above; the sandbox output shows where each fell short."]
    else:
        L += [f"1. {a}" for a in d.get("manual_actions") or ["See the root cause above."]]
    if push_note:
        L += ["", f"_{push_note}_"]
    L += ["", "## Cost", _usage_table(state.get("usage", [])), "",
          "<sub>Generated by beacon-oncall: Diagnostician → Sandbox → Dev → Verify (code) → Handoff.</sub>"]
    return "\n".join(L)


def _ops_row(state: dict, prs: dict, report_md: str) -> None:
    inc, d = state["incident"], state["diagnosis"]
    cands = state.get("candidates", [])
    usage = state.get("usage", [])
    dbx.execute(f"""CREATE TABLE IF NOT EXISTS {C.ONCALL_INCIDENTS} (
        incident_id STRING, detected_at TIMESTAMP, finished_at TIMESTAMP, source STRING, base_ref STRING,
        failures STRING, severity STRING, fix_type STRING, category STRING, confidence STRING,
        root_cause STRING, reproduced BOOLEAN, candidates_tried INT, candidates_passed INT,
        pr_urls ARRAY<STRING>, cost_usd DOUBLE, input_tokens BIGINT, output_tokens BIGINT, report STRING)
        USING DELTA COMMENT 'One row per incident handled by the oncall agents (oncall/). Append-only.'""")
    dbx.execute(
        f"""INSERT INTO {C.ONCALL_INCIDENTS} VALUES (:id, :detected, current_timestamp(), :source, :base,
            :failures, :sev, :fix_type, :cat, :conf, :root, :repro, :tried, :passed,
            from_json(:prs, 'array<string>'), :cost, :tin, :tout, :report)""",
        {"id": inc["incident_id"], "detected": inc["detected_at"], "source": inc["source"],
         "base": inc["base_ref"], "failures": json.dumps(inc["failures"], default=str)[:20000],
         "sev": d["severity"], "fix_type": d["fix_type"], "cat": d.get("category"), "conf": d["confidence"],
         "root": d["root_cause"], "repro": bool((state.get("sandbox") or {}).get("reproduced")),
         "tried": sum(c.get("rounds", 0) > 0 for c in cands),
         "passed": sum(c.get("status") == "passed" for c in cands),
         "prs": json.dumps(list(prs.values())), "cost": round(sum(u["cost_usd"] for u in usage), 4),
         "tin": sum(u["input_tokens"] for u in usage), "tout": sum(u["output_tokens"] for u in usage),
         "report": report_md})


def _remember(state: dict, prs: dict) -> list[str]:
    inc, d = state["incident"], state["diagnosis"]
    ids = []
    for c in state.get("candidates", []):
        if c.get("status") != "passed":
            continue
        rec = FixRecord(
            title=c["title"],
            symptom="; ".join(f.get("check_name") or f"{f.get('job')}.{f.get('task')} failed"
                              for f in inc["failures"]) + f". {d['summary']}",
            error_signature=d.get("error_signature", ""), root_cause=d["root_cause"],
            fix_summary=c.get("summary", ""), fix_steps=[c["approach"]],
            files_changed=_files_in_diff(c.get("diff", "")), tables_affected=d.get("affected_tables", []),
            category=d.get("category", "other"),
            severity="high" if d["severity"] == "page_now" else "medium",
            prevention=c.get("risk", ""),
            keywords=d.get("failing_checks", []) + d.get("failing_dbt_models", []))
        ids.append(store.add_fix(rec, origin="agent", source=inc["incident_id"], status="tested_unmerged",
                                 extra={"pr_url": prs.get(c["n"]), "branch": c["branch"]}))
    return ids


def run(state: dict) -> dict:
    inc = state["incident"]
    cands = state.get("candidates", [])
    passed = [c for c in cands if c.get("status") == "passed"]

    push = C.PUSH_BRANCHES
    # The approval requirement travels with the incident (set when the run started), so a resume from a
    # new shell, hours later, still asks. The env var only adds approval, it can't remove it.
    needs_ok = bool(inc.get("require_approval")) or os.getenv("ONCALL_CONFIRM", "0") == "1"
    if passed and needs_ok:
        decision = interrupt({"incident_id": inc["incident_id"],
                              "question": f"Push {len(passed)} tested fix(es) and open draft PRs?",
                              "fixes": [{"n": c["n"], "title": c["title"], "summary": c.get("summary")} for c in passed]})
        push = push and str(decision).lower().startswith("approve")

    sbx = Sandbox(inc["incident_id"], base_ref=inc["base_ref"]) if state.get("sandbox") else None
    prs, notes = {}, []
    for c in passed:
        try:
            _commit(sbx, c, inc, state["diagnosis"], state["sandbox"]["schema"])
        except Exception as e:
            notes.append(f"Commit of fix {c['n']} failed: {e}")
            continue
        if not push:
            continue
        try:
            base = _pr_base(inc["base_ref"])
            if base is None:
                notes.append(f"{inc['base_ref']} is not on GitHub, so fix branches stayed local.")
                continue
            title = f"[oncall] {c['title']}"
            body = (f"Tested fix {c['n']} for incident `{inc['incident_id']}`. Draft: review before merging.\n\n"
                    + report({**state, "candidates": [c]}, {}, ""))
            prs[c["n"]] = _open_pr(c["branch"], base, title, body)
        except Exception as e:
            notes.append(f"PR for fix {c['n']} failed: {e}")
    if passed and not push:
        notes.append("Fix branches were kept local (ONCALL_PUSH=0 or push not approved): "
                     + ", ".join(c["branch"] for c in passed))
    spent = sum(u["cost_usd"] for u in state.get("usage", []))
    if spent >= C.INCIDENT_BUDGET_USD:
        notes.append(f"Stopped at the ${C.INCIDENT_BUDGET_USD:.2f} budget (${spent:.2f} spent); "
                     "steps after that point were skipped, so a human has to finish this one.")
    capped = [u["agent"] for u in state.get("usage", []) if u.get("hit_call_limit")]
    if capped:
        notes.append(f"Model-call cap reached by: {', '.join(capped)}.")

    md = report(state, prs, " ".join(notes))
    path = C.REPORTS_DIR / f"{inc['incident_id']}.md"
    path.write_text(md, encoding="utf-8")
    events = [f"handoff: report {path}"] + [f"handoff: draft PR {u}" for u in prs.values()] + \
             [f"handoff: {n}" for n in notes]

    try:
        events += [f"memory: stored {fid}" for fid in _remember(state, prs)]
    except Exception as e:
        events.append(f"memory: store failed: {e}")
    if C.WRITE_OPS_ROW:
        try:
            _ops_row(state, prs, md)
            events.append(f"ops: row written to {C.ONCALL_INCIDENTS}")
        except Exception as e:
            events.append(f"ops: write failed: {e}")
    if sbx and os.getenv("ONCALL_KEEP_SANDBOX", "0") != "1":
        sbx.remove_worktrees()
        repo.git("branch", "-D", sbx.branch(0), check=False)
        for c in cands:   # keep only branches that hold a tested fix
            if c.get("status") != "passed":
                repo.git("branch", "-D", c["branch"], check=False)
        try:
            sbx.drop()
            events.append(f"sandbox: dropped beacon.{sbx.schema}")
        except Exception as e:
            events.append(f"sandbox: drop failed: {e}")

    return {"handoff": {"report_path": str(path), "pr_urls": prs, "notes": notes,
                        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds")},
            "events": events}
