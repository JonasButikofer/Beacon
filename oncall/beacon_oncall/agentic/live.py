"""Live narration for `oncall run`: one line per graph step as it starts and per tool call as it happens.

Without it the terminal is quiet until a step finishes, which for verify can be minutes. It's a LangChain
callback handler passed in the graph config; the agents inside each node inherit it, so their tool calls
show up too. Pair it with `oncall warehouse` in a second terminal to see the same run from the
warehouse's side.
"""
from __future__ import annotations

import json
import time

from langchain_core.callbacks import BaseCallbackHandler

STEPS = {
    "recall": "recall      search memory for similar past fixes (code)",
    "diagnose": "diagnose    Diagnostician agent: find the root cause, read-only",
    "sandbox": "sandbox     Sandbox agent: clone bronze, reproduce the failure",
    "dev": "dev         Dev agent: write a fix in its own worktree",
    "verify": "verify      code, not an agent: re-run the failure on the fix + downstream build",
    "handoff": "handoff     code: report, draft PR (if allowed), memory, drop the sandbox",
}
# Tools whose result is worth a line of its own (pass/fail of a build or check).
SHOW_RESULT = {"run_dbt", "run_checks", "run_tests", "create_sandbox", "submit_diagnosis", "submit_fix",
               "submit_test_plan"}


def _short(value, n: int = 100) -> str:
    text = value if isinstance(value, str) else json.dumps(value, default=str)
    text = " ".join(text.split())
    return text if len(text) <= n else text[: n - 3] + "..."


class LiveNarrator(BaseCallbackHandler):
    def __init__(self, color: bool = True):
        self.color = color
        self.tools: dict = {}
        self.steps: set = set()

    def _p(self, text: str, code: str = "") -> None:
        if self.color and code:
            text = f"\x1b[{code}m{text}\x1b[0m"
        print(text, flush=True)

    def on_chain_start(self, serialized, inputs, *, run_id, parent_run_id=None, tags=None, metadata=None,
                       **kwargs):
        name = kwargs.get("name") or ""
        # Only the graph's own nodes. An agent's inner graph can share its node's name (the Sandbox agent is
        # called "sandbox"), so skip anything whose parent is a step already announced.
        if name in STEPS and (metadata or {}).get("langgraph_node") == name and parent_run_id not in self.steps:
            self.steps.add(run_id)
            self._p(f"\n[{time.strftime('%H:%M:%S')}] ▶ {STEPS[name]}", "1")

    def on_tool_start(self, serialized, input_str, *, run_id, parent_run_id=None, tags=None, metadata=None,
                      inputs=None, **kwargs):
        name = (serialized or {}).get("name") or kwargs.get("name") or "tool"
        self.tools[run_id] = name
        args = inputs if isinstance(inputs, dict) else input_str
        if isinstance(args, dict):
            if "query" in args:
                args = args["query"]
            elif name.startswith("submit_"):
                args = ""
        self._p(f"           ↳ {name}({_short(args)})", "36")

    def on_tool_end(self, output, *, run_id, parent_run_id=None, **kwargs):
        name = self.tools.pop(run_id, "")
        if name not in SHOW_RESULT:
            return
        text = getattr(output, "content", output)
        first = _short(str(text).strip().splitlines()[0] if str(text).strip() else "", 120)
        code = "31" if first.startswith(("FAIL", "Error")) else "32" if first.startswith("PASS") else "37"
        self._p(f"             {first}", code)
