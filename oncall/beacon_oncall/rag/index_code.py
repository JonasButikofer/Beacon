"""Chunk and embed the warehouse code at a git ref (default: master).

Runs on every new warehouse version (git hook on master, or the agentic
watcher when origin/master moves). Only files whose git blob changed since the
last indexed commit are re-embedded; deleted files are removed. So the code
collection always mirrors one version of the warehouse, and every chunk says
which commit it came from.

    oncall index-code --ref master
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from .. import config as C
from .. import repo, store

STATE = C.DATA_DIR / "code_index_state.json"
MAX_LINES = 70
OVERLAP = 10


def chunk(text: str) -> list[tuple[int, int, str]]:
    """Line windows of up to MAX_LINES, ending at a blank line where possible, overlapping a little."""
    lines = text.splitlines()
    if len(lines) <= MAX_LINES:
        return [(1, max(1, len(lines)), text)]
    out, start = [], 0
    while start < len(lines):
        end = min(start + MAX_LINES, len(lines))
        if end < len(lines):
            for j in range(end, start + MAX_LINES // 2, -1):   # back off to a blank line
                if not lines[j - 1].strip():
                    end = j
                    break
        out.append((start + 1, end, "\n".join(lines[start:end])))
        if end >= len(lines):
            break
        start = max(end - OVERLAP, start + 1)
    return out


def _tree(ref: str) -> dict[str, str]:
    """path -> blob sha for every code file at ref."""
    out = {}
    for line in repo.git("ls-tree", "-r", ref).splitlines():
        meta, path = line.split("\t", 1)
        _, kind, blob = meta.split()
        if kind == "blob" and repo.is_code_path(path):
            out[path] = blob
    return out


def state() -> dict:
    return json.loads(STATE.read_text()) if STATE.exists() else {"commit": None, "files": {}}


def index(ref: str = "master", full: bool = False) -> dict:
    sha = repo.head_sha(ref)
    old = {"commit": None, "files": {}} if full else state()
    col = store.code()
    if full and col.count():
        col.delete(where={"path": {"$ne": ""}})
    tree = _tree(sha)
    changed = [p for p, b in tree.items() if old["files"].get(p) != b]
    removed = [p for p in old["files"] if p not in tree]

    for p in changed + removed:
        col.delete(where={"path": p})
    n_chunks = 0
    for p in changed:
        text = repo.git("show", f"{sha}:{p}")
        ids, docs, metas = [], [], []
        for s, e, body in chunk(text):
            ids.append(f"{p}:{s}-{e}")
            docs.append(f"File: {p} (lines {s}-{e})\n{body}")
            metas.append({"path": p, "start_line": s, "end_line": e, "commit": sha,
                          "lang": p.rsplit(".", 1)[-1]})
        for i in range(0, len(ids), 100):
            col.upsert(ids=ids[i:i + 100], documents=docs[i:i + 100], metadatas=metas[i:i + 100])
        n_chunks += len(ids)

    new_state = {"commit": sha, "ref": ref, "files": tree,
                 "indexed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    STATE.write_text(json.dumps(new_state, indent=1))
    return {"commit": sha[:7], "previous_commit": (old.get("commit") or "")[:7] or None,
            "files_reembedded": len(changed), "files_removed": len(removed),
            "chunks_written": n_chunks, "total_chunks": col.count(), "files_indexed": len(tree)}


HOOK = """#!/bin/sh
# beacon-oncall: re-index the warehouse code for the fix recommender whenever master moves.
[ "$(git rev-parse --abbrev-ref HEAD)" = "master" ] || exit 0
(cd "$(git rev-parse --show-toplevel)/oncall" && uv run oncall index-code --ref master > data/index_hook.log 2>&1 &)
"""


def install_hooks() -> list[str]:
    hooks = C.REPO_ROOT / ".git" / "hooks"
    done = []
    for name in ("post-merge", "post-commit"):
        f = hooks / name
        if f.exists() and "beacon-oncall" not in f.read_text():
            continue   # don't overwrite someone else's hook
        f.write_text(HOOK, newline="\n")
        f.chmod(0o755)
        done.append(str(f))
    return done
