"""Guardrails enforced in code, not in prompts.

The prompts tell the agents the rules too, but a rule only counts if code refuses the action:

  read_only_sql      the only SQL an agent can send. One statement, read-only, no write keyword anywhere.
                     (A leading SELECT/WITH is not enough: Spark accepts `WITH x AS (...) INSERT INTO ...`.)
  safe_code_path     where the Dev agent may write: inside its worktree and inside the code folders, judged
                     on the *resolved* path, so `dbt/models/../../.github/workflows/x.yml` is refused.
  forbidden_changes  what a fix may not do, checked on the diff before verify runs a single test: delete or
                     weaken a dbt test or a data-quality check, or touch files outside the code folders.
                     Without it, deleting the failing test would make the build pass.
"""
from __future__ import annotations

import re
from pathlib import Path

from . import config as C

# --- SQL ---------------------------------------------------------------------------------

_READ_START = re.compile(r"^\s*(select|with|describe|show|explain)\b", re.I)
_WRITE = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|undrop|msck|optimize|vacuum"
    r"|copy\s+into|refresh\s+(table|materialized|streaming|foreign)|restore\s+table|replace\s+table)\b", re.I)
_STRINGS = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"")
_COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)


def sql_problem(statement: str) -> str | None:
    """Why this statement isn't allowed for an agent, or None if it's a single read-only query."""
    s = _COMMENTS.sub(" ", statement).strip().rstrip(";")
    bare = _STRINGS.sub("''", s)              # a word inside a string literal is data, not a command
    if ";" in bare:
        return "Only one statement is allowed."
    if not _READ_START.match(bare):
        return "Only SELECT / WITH / DESCRIBE / SHOW / EXPLAIN queries are allowed."
    m = _WRITE.search(bare)
    if m:
        return f"Read-only access: `{m.group(0).upper()}` is not allowed."
    return None


# --- file paths ----------------------------------------------------------------------------

def is_code_path(rel: str) -> bool:
    rel = rel.replace("\\", "/")
    while rel.startswith("./"):
        rel = rel[2:]
    if rel in C.CODE_FILES:
        return True
    return rel.endswith(C.CODE_SUFFIXES) and any(rel.startswith(d + "/") for d in C.CODE_DIRS)


def safe_code_path(root: Path, rel: str) -> Path:
    """Resolve `rel` under `root`; refuse it unless the resolved file is in an allowed code folder."""
    root = root.resolve()
    p = (root / rel.replace("\\", "/").strip().lstrip("/")).resolve()
    if root not in p.parents:
        raise ValueError(f"{rel} is outside the repository.")
    resolved = p.relative_to(root).as_posix()
    if not is_code_path(resolved):
        raise ValueError(f"{rel} (resolves to {resolved}) is not in an allowed code folder "
                         f"({', '.join(C.CODE_DIRS)}).")
    return p


# --- what a fix may change ---------------------------------------------------------------------

_DBT_TEST = re.compile(r"^\s*-?\s*(not_null|unique|relationships|accepted_values|"
                       r"dbt_utils\.\w+|dbt_expectations\.\w+|(data_)?tests:)", re.I)
_CHECK_DEF = re.compile(r"^def (\w+)\(")


def _files(diff: str) -> dict[str, dict]:
    out: dict[str, dict] = {}
    cur = None
    for line in diff.splitlines():
        m = re.match(r"^diff --git a/(\S+) b/(\S+)", line)
        if m:
            cur = out.setdefault(m.group(2), {"added": [], "removed": [], "deleted": False, "old": m.group(1)})
        elif cur is None:
            continue
        elif line.startswith("deleted file mode"):
            cur["deleted"] = True
        elif line.startswith("+") and not line.startswith("+++"):
            cur["added"].append(line[1:])
        elif line.startswith("-") and not line.startswith("---"):
            cur["removed"].append(line[1:])
    return out


def forbidden_changes(diff: str) -> list[str]:
    """Reasons this diff isn't an acceptable fix. Empty if it's allowed."""
    problems = []
    for path, f in _files(diff).items():
        if not is_code_path(path):
            problems.append(f"edits {path}, which is outside the code folders the Dev agent may change")
        if path.startswith("dbt/tests/") and f["deleted"]:
            problems.append(f"deletes the dbt test {path}")
        if path.startswith("dbt/") and path.endswith((".yml", ".yaml")):
            gone = [r.strip() for r in f["removed"] if _DBT_TEST.match(r)]
            kept = [a.strip() for a in f["added"] if _DBT_TEST.match(a)]
            lost = [g for g in gone if g not in kept]
            if lost:
                problems.append(f"removes dbt test(s) from {path}: {', '.join(lost[:5])}")
        if path == "agent/checks.py":
            gone = {m.group(1) for r in f["removed"] if (m := _CHECK_DEF.match(r))}
            kept = {m.group(1) for a in f["added"] if (m := _CHECK_DEF.match(a))}
            if f["deleted"] or gone - kept:
                problems.append(f"removes data-quality check(s) from agent/checks.py: "
                                f"{', '.join(sorted(gone - kept)) or 'the whole file'}")
            # Checks register with @check; dropping the decorator silently turns one off.
            elif sum(r.strip() == "@check" for r in f["removed"]) > sum(a.strip() == "@check" for a in f["added"]):
                problems.append("unregisters a data-quality check (removes an @check decorator) in agent/checks.py")
    return problems
