"""Git and file helpers. Every path an agent passes is checked against an allowed root."""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

from . import config as C


def git(*args: str, cwd: Path = C.REPO_ROOT, check: bool = True) -> str:
    r = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, encoding="utf-8")
    if check and r.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {r.stderr.strip() or r.stdout.strip()}")
    return r.stdout


def head_sha(ref: str = "HEAD", cwd: Path = C.REPO_ROOT) -> str:
    return git("rev-parse", ref, cwd=cwd).strip()


def current_branch(cwd: Path = C.REPO_ROOT) -> str:
    return git("rev-parse", "--abbrev-ref", "HEAD", cwd=cwd).strip()


def is_code_path(rel: str) -> bool:
    from .policy import is_code_path as allowed
    return allowed(rel)


def safe_path(root: Path, rel: str) -> Path:
    """Resolve `rel` under `root`, refusing anything outside the code folders. The check runs on the
    resolved path (policy.safe_code_path), so `..` can't climb out of an allowed folder."""
    from .policy import safe_code_path
    return safe_code_path(root, rel)


def list_code_files(root: Path = C.REPO_ROOT) -> list[str]:
    out = git("ls-files", cwd=root).splitlines()
    return sorted(f for f in out if is_code_path(f))


def read_file(root: Path, rel: str, start: int = 1, end: int | None = None) -> str:
    p = safe_path(root, rel)
    lines = p.read_text(encoding="utf-8").splitlines()
    end = min(end or len(lines), len(lines))
    body = "\n".join(f"{i:4d}  {lines[i - 1]}" for i in range(max(1, start), end + 1))
    return body[: C.TOOL_OUTPUT_CHARS]


def grep(root: Path, pattern: str, max_hits: int = 60) -> str:
    rx = re.compile(pattern, re.I)
    hits = []
    for rel in list_code_files(root):
        try:
            for i, line in enumerate((root / rel).read_text(encoding="utf-8").splitlines(), 1):
                if rx.search(line):
                    hits.append(f"{rel}:{i}: {line.strip()[:200]}")
                    if len(hits) >= max_hits:
                        return "\n".join(hits) + "\n(more hits truncated)"
        except (UnicodeDecodeError, FileNotFoundError):
            continue
    return "\n".join(hits) or "No matches."


def log(n: int = 15, path: str | None = None, cwd: Path = C.REPO_ROOT, ref: str = "HEAD") -> str:
    args = ["log", f"-{n}", "--date=short", "--format=%h %ad %s", ref]
    if path:
        args += ["--", path]
    return git(*args, cwd=cwd)


# --- reading a version without checking it out (Diagnostician) ---------------

def ls_at(ref: str) -> list[str]:
    return sorted(p for p in git("ls-tree", "-r", "--name-only", ref).splitlines() if is_code_path(p))


def read_at(ref: str, rel: str, start: int = 1, end: int | None = None) -> str:
    rel = rel.replace("\\", "/").strip().lstrip("/")
    if not is_code_path(rel):
        raise ValueError(f"{rel} is not in an allowed code folder ({', '.join(C.CODE_DIRS)}).")
    lines = git("show", f"{ref}:{rel}").splitlines()
    end = min(end or len(lines), len(lines))
    return "\n".join(f"{i:4d}  {lines[i - 1]}" for i in range(max(1, start), end + 1))[: C.TOOL_OUTPUT_CHARS]


def grep_at(ref: str, pattern: str, max_hits: int = 60) -> str:
    out = git("grep", "-n", "-I", "-i", "-E", pattern, ref, "--", *C.CODE_DIRS, *C.CODE_FILES, check=False)
    hits = [h[len(ref) + 1:] if h.startswith(ref + ":") else h for h in out.splitlines()]
    more = "\n(more hits truncated)" if len(hits) > max_hits else ""
    return ("\n".join(h[:240] for h in hits[:max_hits]) + more) or "No matches."


def show(sha: str, cwd: Path = C.REPO_ROOT) -> str:
    if not re.fullmatch(r"[0-9a-fA-F]{4,40}", sha):
        raise ValueError("Give a commit hash.")
    return git("show", "--stat", "--patch", "--format=%h %ad %an%n%s%n%n%b", "--date=short", sha,
               cwd=cwd)[: C.TOOL_OUTPUT_CHARS]
