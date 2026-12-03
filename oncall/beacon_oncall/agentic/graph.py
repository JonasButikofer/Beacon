"""The incident graph (LangGraph).

    recall ─► diagnose ─┬─ code_change ─► sandbox ─┬─ reproduced ─► dev ◄──┐
                        │                          │                 │    │ failed, rounds left
                        │                          │                 ▼    │
                        │                          │              verify ─┘
                        │                          │                 │ passed / out of rounds
                        │                          │                 ▼
                        └─ anything else ──────────┴─ not ──────► handoff ─► END

Agents (LLM): diagnose, sandbox, dev.  Code: recall, verify, routing, handoff.
Pass/fail is decided by `verify` re-running the sandbox test plan, never by an
agent saying it worked. Budget and round limits are checked in code before each
LLM step. A SQLite checkpointer keeps every step, so an incident can pause for
approval (ONCALL_CONFIRM=1) and resume later, even after a restart.
"""
from __future__ import annotations

import operator
import os
import sqlite3
from typing import Annotated, TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph

from .. import config as C
from .. import policy, store
from ..sandbox.env import Sandbox, TestPlan
from . import agents
from .tools import dev_tools, diagnostician_tools, sandbox_tools


class IncidentState(TypedDict, total=False):
    incident: dict
    past_fixes: list[dict]
    diagnosis: dict
    sandbox: dict            # schema, cloned, plan, reproduced, repro, notes
    candidates: list[dict]   # one per candidate fix: branch, status, rounds, summary, diff, results
    idx: int                 # candidate being worked on
    handoff: dict
    usage: Annotated[list[dict], operator.add]
    events: Annotated[list[str], operator.add]


def spent(state: IncidentState) -> float:
    return sum(u["cost_usd"] for u in state.get("usage", []))


def over_budget(state: IncidentState) -> bool:
    return spent(state) >= C.INCIDENT_BUDGET_USD


def _sandbox(state: IncidentState) -> Sandbox:
    inc = state["incident"]
    return Sandbox(inc["incident_id"], base_ref=inc["base_ref"])


def _failure_text(inc: dict) -> str:
    parts = []
    for f in inc["failures"]:
        if f.get("kind") == "check":
            parts.append(f"check {f['check_name']} on {f.get('table_name')}: {f.get('message')}")
        else:
            parts.append(f"{f.get('job')}.{f.get('task')} {f.get('state')}: {f.get('error', '')}\n"
                         f"{(f.get('logs_tail') or f.get('error_trace') or '')[-1500:]}")
    return "\n".join(parts)


# --- nodes ----------------------------------------------------------------------

def recall(state: IncidentState) -> dict:
    hits = store.search_fixes(_failure_text(state["incident"]), k=3)
    ev = (f"memory: {len(hits)} similar past fix(es): " + "; ".join(
        f"{h['record']['title']} ({1 - h['distance']:.0%})" for h in hits)) if hits else \
        "memory: no similar past fixes"
    return {"past_fixes": hits, "events": [ev]}


def diagnose(state: IncidentState) -> dict:
    inc = state["incident"]
    sink: dict = {}
    past = [{"id": h["id"], "similarity": round(1 - h["distance"], 2), **{k: h["record"][k] for k in
             ("title", "error_signature", "root_cause", "fix_summary", "files_changed")}}
            for h in state.get("past_fixes", [])]
    task = (f"Incident {inc['incident_id']} detected {inc['detected_at']} (source: {inc['source']}).\n"
            f"Failing code version: {inc['base_ref']}\n\nFailures:\n{agents.as_json(inc['failures'])}\n\n"
            f"Similar past fixes found in memory:\n{agents.as_json(past) if past else 'none'}")
    run = agents.run_agent("diagnostician", C.DIAGNOSTICIAN_MODEL,
                           diagnostician_tools(inc["base_ref"], sink), agents.DIAGNOSTICIAN, task,
                           C.DIAGNOSTICIAN_MAX_MODEL_CALLS, effort="medium")
    d = sink.get("diagnosis")
    if d is None:   # the agent ran out of calls or never submitted
        why = (f"it hit its cap of {C.DIAGNOSTICIAN_MAX_MODEL_CALLS} model calls" if run.get("hit_call_limit")
               else "it never submitted a diagnosis")
        d = {"summary": f"The Diagnostician did not finish: {why}.", "root_cause": run["final_text"][:2000],
             "evidence": [], "category": "other", "fix_type": "unknown", "error_signature": "",
             "candidate_fixes": [], "severity": "page_now", "severity_reason": "No diagnosis; a human must look.",
             "confidence": "low"}
    if not d.get("evidence"):   # hard check: no evidence, no confident root cause
        d["confidence"] = "low"
    d["candidate_fixes"] = d.get("candidate_fixes", [])[: C.MAX_CANDIDATE_FIXES]
    events = [f"diagnose: {d['fix_type']}, {d['severity']}, confidence {d['confidence']}: {d['root_cause'][:200]}"]
    if run.get("hit_call_limit"):
        events.append(f"guardrail: Diagnostician stopped at its {C.DIAGNOSTICIAN_MAX_MODEL_CALLS}-call cap")
    if spent({"usage": state.get("usage", []) + [run]}) >= C.INCIDENT_BUDGET_USD:
        events.append(f"guardrail: budget ${C.INCIDENT_BUDGET_USD:.2f} reached after diagnose; skipping to handoff")
    return {"diagnosis": d, "usage": [run], "events": events}


def sandbox(state: IncidentState) -> dict:
    sbx = _sandbox(state)
    d, inc = state["diagnosis"], state["incident"]
    sink: dict = {}
    task = (f"Failures to reproduce:\n{agents.as_json(inc['failures'])}\n\n"
            f"Diagnosis: {d['summary']}\nFailing checks: {d.get('failing_checks')}\n"
            f"Failing dbt models: {d.get('failing_dbt_models')}\nAffected tables: {d.get('affected_tables')}")
    run = agents.run_agent("sandbox", C.SANDBOX_MODEL, sandbox_tools(sbx, sink),
                           agents.SANDBOX.format(schema=sbx.schema), task, C.SANDBOX_MAX_MODEL_CALLS,
                           effort="low")
    plan: TestPlan = sink.get("plan") or TestPlan()
    results = sink.get("results", {})
    # Code decides "reproduced": every plan step must have been run on the unpatched code, and failed.
    repro = []
    for step in plan.steps:
        r = results.get((step.kind, step.target))
        if r is None:
            r = sbx.run_step(sbx.base_worktree(), step)
            results[(step.kind, step.target)] = r
        repro.append({"step": step.label(), "failed_before_fix": not r.ok, "summary": r.summary})
    plan = TestPlan([s for s, x in zip(plan.steps, repro) if x["failed_before_fix"]])
    reproduced = bool(plan.steps)
    cands = [{"n": i + 1, "title": c["title"], "approach": c["approach"], "files": c.get("files", []),
              "branch": sbx.branch(i + 1), "status": "pending", "rounds": 0}
             for i, c in enumerate(d.get("candidate_fixes", []))]
    return {"sandbox": {"schema": sbx.schema, "cloned": sbx.cloned, "plan": plan.to_json(), "repro": repro,
                        "reproduced": reproduced, "notes": sink.get("notes", run["final_text"][:1000])},
            "candidates": cands, "idx": 0, "usage": [run],
            "events": [f"sandbox: beacon.{sbx.schema}, reproduced={reproduced}: "
                       + "; ".join(f"{x['step']} -> {'FAIL' if x['failed_before_fix'] else 'pass'}" for x in repro)]}


def dev(state: IncidentState) -> dict:
    sbx = _sandbox(state)
    cands = [dict(c) for c in state["candidates"]]
    c = cands[state["idx"]]
    wt = sbx.worktree(c["n"])
    plan = TestPlan.from_json(state["sandbox"]["plan"])
    d = state["diagnosis"]
    sink: dict = {}
    feedback = f"\n\nYour previous attempt failed verification:\n{c['feedback']}" if c.get("feedback") else ""
    past = state.get("past_fixes") or []
    task = (f"Diagnosis:\n{agents.as_json({k: d.get(k) for k in ('summary', 'root_cause', 'evidence', 'affected_files', 'error_signature')})}\n\n"
            f"Implement candidate fix {c['n']}: {c['title']}\nApproach: {c['approach']}\nFiles: {c['files']}\n\n"
            f"Test plan (must pass after your change): {[s['target'] for s in state['sandbox']['plan']]}\n"
            f"Similar past fixes: {[h['record']['fix_summary'] for h in past] or 'none'}{feedback}")
    run = agents.run_agent(f"dev_fix{c['n']}", C.DEV_MODEL, dev_tools(sbx, wt, plan, sink), agents.DEV, task,
                           C.DEV_MAX_MODEL_CALLS, effort="medium")
    c["rounds"] += 1
    c.update(sink.get("submitted") or {"summary": run["final_text"][:500], "rationale": "", "risk": ""})
    return {"candidates": cands, "usage": [run],
            "events": [f"dev fix-{c['n']} round {c['rounds']}: {c['summary'][:200]}"]}


def verify(state: IncidentState) -> dict:
    """Code, not an agent: replay the test plan on the patched worktree, plus a downstream regression build."""
    sbx = _sandbox(state)
    cands = [dict(c) for c in state["candidates"]]
    i = state["idx"]
    c = cands[i]
    wt = sbx.worktree(c["n"])
    c["diff"] = sbx.diff(wt)
    forbidden = policy.forbidden_changes(c["diff"])
    if not c["diff"].strip():
        c.update(status="failed", feedback="No code was changed.", results=[])
    elif forbidden:
        # Checked before any test runs: deleting the failing test would otherwise make the build pass.
        c.update(status="failed", results=[{"step": "policy", "ok": False, "summary": "; ".join(forbidden)}],
                 feedback="Not allowed, so it wasn't tested: " + "; ".join(forbidden)
                          + ". Fix the root cause without removing or weakening tests or checks.")
    else:
        plan = TestPlan.from_json(state["sandbox"]["plan"])
        results = sbx.run_plan(wt, plan)
        # Regression: also build everything downstream of the fixed models. `@x` = x's children plus all of
        # their ancestors, so a mart that also reads other models finds them in the sandbox.
        # "buildable" drops tests that also need a model outside that set (e.g. a relationships test from
        # stg_markets to dim_symbol). Without it, a correct fix failed on a test it never touched.
        for s in plan.steps:
            if s.kind == "dbt" and " " not in s.target and not s.target.startswith("@"):
                results.append(sbx.dbt(wt, "@" + s.target.strip("+"), indirect="buildable"))
        c["results"] = [{"step": r.step.label(), "ok": r.ok, "summary": r.summary} for r in results]
        ok = all(r.ok for r in results)
        c["status"] = "passed" if ok else "failed"
        c["feedback"] = "" if ok else "\n\n".join(
            f"FAIL {r.step.label()} -> {r.summary}\n{r.detail}" for r in results if not r.ok)
    # Same diff as the last failed round: another round won't change anything.
    stuck = c["status"] == "failed" and c.get("last_failed_diff") == c["diff"]
    if c["status"] == "failed":
        c["last_failed_diff"] = c["diff"]
    done = c["status"] == "passed" or stuck or c["rounds"] >= C.MAX_DEV_ROUNDS or over_budget(state)
    ev = f"verify fix-{c['n']}: {c['status'].upper()} " + "; ".join(
        f"{x['step']} {'ok' if x['ok'] else 'FAIL'}" for x in c.get("results", []))
    return {"candidates": cands, "idx": i + 1 if done else i, "events": [ev]}


def handoff(state: IncidentState) -> dict:
    from .handoff import run as do_handoff
    return do_handoff(state)


# --- routing ----------------------------------------------------------------------

def after_diagnose(state: IncidentState) -> str:
    d = state["diagnosis"]
    if d["fix_type"] == "code_change" and d.get("candidate_fixes") and not over_budget(state):
        return "sandbox"
    return "handoff"


def after_sandbox(state: IncidentState) -> str:
    return "dev" if state["sandbox"]["reproduced"] and state.get("candidates") and not over_budget(state) \
        else "handoff"


def after_verify(state: IncidentState) -> str:
    return "dev" if state["idx"] < len(state["candidates"]) and not over_budget(state) else "handoff"


def build(checkpointer=None):
    g = StateGraph(IncidentState)
    for name, fn in [("recall", recall), ("diagnose", diagnose), ("sandbox", sandbox), ("dev", dev),
                     ("verify", verify), ("handoff", handoff)]:
        g.add_node(name, fn)
    g.add_edge(START, "recall")
    g.add_edge("recall", "diagnose")
    g.add_conditional_edges("diagnose", after_diagnose, ["sandbox", "handoff"])
    g.add_conditional_edges("sandbox", after_sandbox, ["dev", "handoff"])
    g.add_edge("dev", "verify")
    g.add_conditional_edges("verify", after_verify, ["dev", "handoff"])
    g.add_edge("handoff", END)
    return g.compile(checkpointer=checkpointer)


def run_config(incident: dict, *, resume: bool = False) -> dict:
    """Graph config: the checkpoint thread, plus a run name, tags and metadata so each incident is easy to
    find in LangSmith (filter by tag `seed:gdp_threshold`, `eval:<run_id>`, ...). Harmless when tracing is off."""
    seed = (incident.get("seed") or {}).get("name")
    tags = ["agentic", f"source:{incident.get('source')}"] + ([f"seed:{seed}"] if seed else [])
    if os.getenv("ONCALL_EVAL_RUN"):
        tags.append(f"eval:{os.environ['ONCALL_EVAL_RUN']}")
    if resume:
        tags.append("resume")
    return {"configurable": {"thread_id": incident["incident_id"]}, "recursion_limit": 60,
            "run_name": f"{'resume ' if resume else ''}{incident['incident_id']}", "tags": tags,
            "metadata": {"incident_id": incident["incident_id"], "base_ref": incident.get("base_ref"),
                         "summary": incident.get("summary"), "seed": seed,
                         "eval_run": os.getenv("ONCALL_EVAL_RUN"),
                         "models": {"diagnostician": C.DIAGNOSTICIAN_MODEL, "sandbox": C.SANDBOX_MODEL,
                                    "dev": C.DEV_MODEL}}}


def checkpointer() -> SqliteSaver:
    return SqliteSaver(sqlite3.connect(str(C.CHECKPOINT_DB), check_same_thread=False))


def confirm_before_push() -> bool:
    return os.getenv("ONCALL_CONFIRM", "0") == "1"
