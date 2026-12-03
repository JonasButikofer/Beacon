"""Seeded incidents: re-introduce a real past bug on a `seed/<name>` branch.

Each seed is a commit a person could plausibly have made, and its failure is
observed for real (dbt runs in a throwaway sandbox; checks run read-only
against prod bronze), so the incident the agents get looks exactly like a
production one. The agents then work from `base_ref = seed/<name>`.

    oncall seed list
    oncall seed divide_by_zero      # writes data/incidents/<id>.json
"""
from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import dataclass

from . import config as C
from . import incidents, repo
from .sandbox.env import Sandbox


@dataclass
class Seed:
    name: str
    path: str
    old: str
    new: str
    commit_msg: str
    kind: str          # "dbt" | "check"
    target: str        # dbt selector or check names
    job_task: str      # how the failure shows up in prod
    history: str       # the real commit this re-breaks


SEEDS = {s.name: s for s in [
    Seed(
        name="divide_by_zero",
        path="dbt/models/intermediate/int_macro_daily.sql",
        old="    -- try_divide: rates and spreads (FEDFUNDS, T10Y2Y) have sat at exactly 0.\n"
            "    (try_divide(c.value, c.value_12m_ago) - 1) * 100 as pct_chg_12m",
        new="    (c.value / c.value_12m_ago - 1) * 100 as pct_chg_12m",
        commit_msg="Simplify pct_chg_12m in int_macro_daily",
        kind="dbt", target="int_macro_daily", job_task="beacon_daily.dbt_build",
        history="00d63f0 Fix divide-by-zero in int_macro_daily pct_chg_12m",
    ),
    Seed(
        name="gdp_threshold",
        path="agent/config.py",
        old='    "GDP": 230,',
        new='    "GDP": 120,',
        commit_msg="Tighten GDP freshness limit to match the other macro series",
        kind="check", target="macro_freshness", job_task="beacon_quality.run_checks",
        history="6a3b744 Raise GDP freshness limit from 200 to 230 days",
    ),
    Seed(
        name="renamed_column",
        path="dbt/models/staging/stg_markets.sql",
        old="    adj_close,\n    adj_volume,",
        new="    adjClose as adj_close,\n    adj_volume,",
        commit_msg="Read adjusted close with Tiingo's field name",
        kind="dbt", target="stg_markets", job_task="beacon_daily.dbt_build",
        history="(none: a new bug, so memory has no exact match)",
    ),
]}


def branch(seed: Seed) -> str:
    return f"seed/{seed.name.replace('_', '-')}"


def create_branch(seed: Seed, base: str = "HEAD") -> str:
    """(Re)create seed/<name> = base + the bad commit, without touching the main checkout."""
    b = branch(seed)
    wt = C.SANDBOX_ROOT / f"_seed_{seed.name}"
    if wt.exists():
        repo.git("worktree", "remove", "--force", str(wt), check=False)
    repo.git("worktree", "add", "-B", b, str(wt), base)
    try:
        f = wt / seed.path
        text = f.read_text(encoding="utf-8")
        if seed.old not in text:
            raise RuntimeError(f"Seed {seed.name}: expected text not found in {seed.path}; the code moved on.")
        f.write_text(text.replace(seed.old, seed.new, 1), encoding="utf-8")
        repo.git("add", seed.path, cwd=wt)
        repo.git("commit", "-q", "-m", seed.commit_msg, cwd=wt)
    finally:
        repo.git("worktree", "remove", "--force", str(wt), check=False)
    return b


def observe(seed: Seed, b: str) -> list[dict]:
    """Run the seeded code once and capture the failure exactly as prod would report it."""
    if seed.kind == "check":
        wt = C.SANDBOX_ROOT / f"_seed_{seed.name}"
        repo.git("worktree", "add", "--detach", str(wt), b)
        try:
            r = subprocess.run([sys.executable, "-m", "beacon_oncall.sandbox.check_runner",
                                "--agent-dir", str(wt / "agent"), "--schema", C.BRONZE_SCHEMA,
                                "--checks", seed.target],
                               capture_output=True, text=True, cwd=C.ONCALL_DIR, timeout=900)
            results = json.loads(r.stdout.strip().splitlines()[-1])
        finally:
            repo.git("worktree", "remove", "--force", str(wt), check=False)
        return [{"kind": "check", **x} for x in results if x["status"] != "pass"]

    sbx = Sandbox(f"seed-{seed.name}", base_ref=b)
    try:
        sbx.create()
        res = sbx.dbt(sbx.base_worktree(), seed.target)
    finally:
        sbx.remove_worktrees()
        sbx.drop()
        repo.git("branch", "-D", sbx.branch(0), check=False)
    if res.ok:
        return []
    job, task = seed.job_task.split(".")
    return [{"kind": "job_task", "job": job, "task": task, "state": "FAILED",
             "error": f"dbt build --select {res.step.target} failed: {res.summary}",
             "logs_tail": res.detail}]


def run(name: str, base: str = "HEAD") -> dict:
    seed = SEEDS[name]
    b = create_branch(seed, base)
    failures = observe(seed, b)
    if not failures:
        raise RuntimeError(f"Seed {name} did not fail; nothing to diagnose.")
    inc = incidents.make_incident(failures, source="seed", base_ref=b, tag=name.split("_")[0])
    inc["seed"] = {"name": seed.name, "re_breaks": seed.history}
    return inc
