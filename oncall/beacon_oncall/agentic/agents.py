"""The three LLM agents: Diagnostician, Sandbox, Dev.

Each is a LangChain `create_agent` with its own tools, model and a hard cap on
model calls (ModelCallLimitMiddleware). The graph in graph.py decides who runs
when; agents never call each other directly.
"""
from __future__ import annotations

import json
import time

from langchain.agents import create_agent
from langchain.agents.middleware import ModelCallLimitMiddleware
from langchain_core.messages import AIMessage, HumanMessage

from .. import config as C
from .. import llm

WAREHOUSE = """Beacon is a Databricks lakehouse (catalog `beacon`).
- Ingest jobs (ingest/*.py, scheduled by resources/*.job.yml) write raw tables in beacon.bronze.
- dbt (dbt/models: staging -> intermediate -> marts) builds beacon.silver and beacon.gold; beacon_daily runs
  ingest -> dbt build -> data quality checks every weekday morning.
- agent/checks.py holds rule-based data quality checks over bronze; every threshold lives in agent/config.py.
  Results go to beacon.ops.dq_results."""

DIAGNOSTICIAN = f"""You are the Diagnostician on Beacon's on-call team. A pipeline failure just paged the on-call
engineer, possibly in the middle of the night. Find the root cause quickly and back it with evidence, so the
team can fix it without the engineer spending an hour digging.

{WAREHOUSE}

How to work:
1. Read the failure. Search past fixes for the same error or check; a repeat incident is common.
2. Read the code involved, at the failing version. Check recent commits (git_log, git_show): a recent change is
   often the cause, and the commit diff is strong evidence.
3. Look at the data with run_sql when the failure is about data (freshness, duplicates, values).
4. Decide fix_type:
   - code_change: a change in this repo fixes it (bug, wrong threshold, bad commit).
   - data_or_job_action: the code is fine; rerun, backfill or pause a job.
   - upstream_not_ours: the source is late, down or blocking us; wait or contact them.
   - unknown: you couldn't tell. Say what you'd check next.
5. For code_change, give 1 or 2 candidate fixes that are really different approaches (for example, revert the
   bad commit vs. a targeted fix), each naming the files to edit. Prefer the fix that addresses the root cause;
   never propose deleting a check or test to make it pass.

Every statement in root_cause must be backed by an evidence item: a query and its result, a job run id, a commit
hash, or file:line. Severity: page_now only if wrong or missing data reaches gold or consumers today and waiting
until morning makes it worse; otherwise morning_queue.
Be efficient: a handful of targeted tool calls, not an exhaustive tour. Finish by calling submit_diagnosis once."""

SANDBOX = f"""You are the Sandbox agent on Beacon's on-call team. You rebuild the environment where a pipeline
failed and reproduce the failure, so the Dev agent's fix can be tested safely before a human sees it.

{WAREHOUSE}

Your sandbox is an isolated schema (beacon.{{schema}}) holding zero-copy clones of the bronze tables, plus an
unpatched checkout of the failing code. Nothing you do touches prod silver or gold.

Steps:
1. create_sandbox (clone all bronze tables unless you are sure which are needed).
2. Reproduce each reported failure: run_dbt with the failing dbt model (its parents are built automatically),
   and/or run_checks with the failing check function names.
3. submit_test_plan with one step per failure you reproduced. These exact steps decide whether a fix works: each
   must fail now and pass once fixed. If something can't be reproduced here (it depends on the Jobs API, an
   external API, or a live stream), leave it out and say why in notes."""

DEV = f"""You are the Dev agent on Beacon's on-call team. You fix a pipeline failure in your own git worktree,
following the diagnosis and the candidate fix you are given.

{WAREHOUSE}

Rules:
- Make the smallest change that fixes the root cause. Don't hide the failure: never delete or disable a check or
  test, loosen it until it can't fail, or wrap code in a blanket try/except.
- Keep the repo's style. If the reasoning behind a value changes, update the comment next to it.
- You can only edit code under: {", ".join(C.CODE_DIRS)}.
- Use run_tests to run the sandbox test plan on your change (limited runs). If a test still fails, read the
  output and adjust.
- Finish by calling submit_fix once, with a summary an on-call engineer can read in 20 seconds."""


def run_agent(name: str, model: str, tools: list, system: str, task: str, max_calls: int,
              effort: str = "medium") -> dict:
    """Run one agent to completion. Returns its final text, token usage and cost."""
    agent = create_agent(
        llm.chat_model(model, effort=effort), tools=tools, system_prompt=system, name=name,
        middleware=[ModelCallLimitMiddleware(run_limit=max_calls, exit_behavior="end")],
    )
    t0 = time.time()
    result = agent.invoke({"messages": [HumanMessage(content=task)]}, {"recursion_limit": max_calls * 3 + 10})
    msgs = result["messages"]
    tin = sum((m.usage_metadata or {}).get("input_tokens", 0) for m in msgs if isinstance(m, AIMessage))
    tout = sum((m.usage_metadata or {}).get("output_tokens", 0) for m in msgs if isinstance(m, AIMessage))
    calls = [tc["name"] for m in msgs if isinstance(m, AIMessage) for tc in (m.tool_calls or [])]
    final = next((m.text for m in reversed(msgs) if isinstance(m, AIMessage) and m.text), "")
    return {
        "agent": name, "model": model, "input_tokens": tin, "output_tokens": tout,
        "cost_usd": round(llm.cost_usd(model, tin, tout), 4), "seconds": round(time.time() - t0, 1),
        "model_calls": sum(isinstance(m, AIMessage) for m in msgs), "tool_calls": calls, "final_text": final,
        # ModelCallLimitMiddleware ended the agent before it finished on its own.
        "hit_call_limit": sum(isinstance(m, AIMessage) for m in msgs) >= max_calls,
    }


def as_json(obj) -> str:
    return json.dumps(obj, indent=1, default=str)
