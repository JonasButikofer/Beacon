"""Settings shared by the agentic system and the non-agentic recommender.

Tune models, limits and paths here, not inside the agents.
"""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# oncall/beacon_oncall/config.py -> oncall/ -> repo root
ONCALL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = ONCALL_DIR.parent
load_dotenv(REPO_ROOT / ".env")
load_dotenv(ONCALL_DIR / ".env")

DATA_DIR = Path(os.getenv("ONCALL_DATA_DIR", ONCALL_DIR / "data"))
CHROMA_DIR = DATA_DIR / "chroma"
CHECKPOINT_DB = DATA_DIR / "checkpoints.sqlite"
REPORTS_DIR = DATA_DIR / "reports"
STATE_FILE = DATA_DIR / "watch_state.json"
SANDBOX_ROOT = ONCALL_DIR / ".sandboxes"
for _d in (DATA_DIR, REPORTS_DIR, SANDBOX_ROOT):
    _d.mkdir(parents=True, exist_ok=True)

# --- Models (input / output $ per 1M tokens) -------------------------------
# claude-sonnet-5-5  $2 / $10    claude-haiku-5-5  $0.10 / $0.50
PRICES = {
    "claude-opus-5-5": (4.00, 20.00),
    "claude-sonnet-5-5": (2.00, 10.00),
    "claude-haiku-5-5": (0.10, 0.50),
}
DIAGNOSTICIAN_MODEL = os.getenv("ONCALL_DIAGNOSTICIAN_MODEL", "claude-sonnet-5-5")
DEV_MODEL = os.getenv("ONCALL_DEV_MODEL", "claude-sonnet-5-5")
SANDBOX_MODEL = os.getenv("ONCALL_SANDBOX_MODEL", "claude-haiku-5-5")
IDA_MODEL = os.getenv("ONCALL_IDA_MODEL", "claude-haiku-5-5")
RECOMMENDER_MODEL = os.getenv("ONCALL_RECOMMENDER_MODEL", "claude-haiku-5-5")

# --- Limits (hard caps enforced in code, not by prompt) ----------------------
# The env overrides exist to show each limit firing in a demo (see `oncall guardrails`).
MAX_CANDIDATE_FIXES = 2          # fixes the Dev agent tries per incident
MAX_DEV_ROUNDS = 3               # Dev -> Verify loops per candidate
DIAGNOSTICIAN_MAX_MODEL_CALLS = int(os.getenv("ONCALL_DIAGNOSTICIAN_MAX_CALLS", "20"))
SANDBOX_MAX_MODEL_CALLS = int(os.getenv("ONCALL_SANDBOX_MAX_CALLS", "15"))
DEV_MAX_MODEL_CALLS = int(os.getenv("ONCALL_DEV_MAX_CALLS", "25"))
INCIDENT_BUDGET_USD = float(os.getenv("ONCALL_BUDGET_USD", "3.00"))   # past this, hand off with what we have
SQL_ROW_LIMIT = 200
TOOL_OUTPUT_CHARS = 12_000

# --- Warehouse --------------------------------------------------------------
CATALOG = "beacon"
BRONZE_SCHEMA = "bronze"
OPS_SCHEMA = "beacon.ops"
DQ_RESULTS = f"{OPS_SCHEMA}.dq_results"
ONCALL_INCIDENTS = f"{OPS_SCHEMA}.oncall_incidents"
WATCHED_JOBS = ("beacon_daily", "beacon_batch", "beacon_quality")
BUNDLE_TARGET = os.getenv("ONCALL_TARGET", "prod")
SANDBOX_SCHEMA_PREFIX = "sbx_"

# Code the agents may read, and the Dev agent may edit (inside its worktree).
CODE_DIRS = ("ingest", "resources", "sql", "agent", "dbt/models", "dbt/macros",
             "dbt/seeds", "dbt/snapshots", "dbt/tests")
CODE_FILES = ("dbt/dbt_project.yml", "databricks.yml")
CODE_SUFFIXES = (".py", ".sql", ".yml", ".yaml", ".csv", ".md")

# --- Handoff ----------------------------------------------------------------
GITHUB_REPO = os.getenv("ONCALL_GITHUB_REPO", "JonasButikofer/Beacon")
PUSH_BRANCHES = os.getenv("ONCALL_PUSH", "1") == "1"   # ONCALL_PUSH=0 keeps fixes local
WRITE_OPS_ROW = os.getenv("ONCALL_OPS_ROW", "1") == "1"  # ONCALL_OPS_ROW=0 skips ops.oncall_incidents (evals)

# --- Vector store -----------------------------------------------------------
FIXES_COLLECTION = "fixes"
CODE_COLLECTION = "code"
