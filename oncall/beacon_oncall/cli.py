"""Command line for both systems.

Agentic (multi-agent on-call):
  oncall seed list | oncall seed <name>        re-break a real past bug, write an incident file
  oncall run <incident.json> | --latest        run the incident graph
  oncall resume <incident_id> --approve|--reject
  oncall watch [--interval 300]                poll for failures and handle each new one

Non-agentic (two LLMs + vector store):
  oncall ingest-fix <file>... | --commit <sha>...   LLM 1: extract fixes into the vector store
  oncall index-code [--ref master] [--full]         chunk + embed the warehouse code
  oncall install-hooks                              re-index automatically when master moves
  oncall recommend "<error text>" | --file f        LLM 2: recommend a fix (no tools)
  oncall app                                        Gradio UI for the non-agentic system

Shared:
  oncall memory [list|search "<text>"]

Evaluation (both systems on the seeds, scored against known answers):
  oncall eval [--seeds a,b] [--trials 3] [--systems agentic,rag] [--memory engineer|none] [--label x]
  oncall eval --rescore <run_id>                   rebuild the summary from saved trials
  oncall guardrails                                trigger every code guardrail once, write the evidence
  oncall warehouse [--since ISO] [--until ISO]     live (or replayed) feed of the SQL the agents run
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from . import config as C


def _print_events(update: dict) -> None:
    for node, delta in update.items():
        if node == "__interrupt__":
            for it in delta:
                print(f"\n⏸  waiting for approval: {json.dumps(it.value, indent=1, default=str)}")
                print("   resume with: oncall resume <incident_id> --approve | --reject")
            continue
        for ev in (delta or {}).get("events", []):
            print(f"[{time.strftime('%H:%M:%S')}] {node:9s} {ev}")
        for u in (delta or {}).get("usage", []):
            print(f"           {'':9s} {u['agent']}: {u['model_calls']} model calls, "
                  f"{len(u['tool_calls'])} tool calls, ${u['cost_usd']:.3f}, {u['seconds']:.0f}s")


def _finish(graph, cfg) -> int:
    st = graph.get_state(cfg)
    h = st.values.get("handoff")
    if not h:
        return 0
    cost = sum(u["cost_usd"] for u in st.values.get("usage", []))
    d = st.values["diagnosis"]
    passed = [c for c in st.values.get("candidates", []) if c.get("status") == "passed"]
    print("\n" + "=" * 78)
    print(f"PAGE  {st.values['incident']['incident_id']}  [{d['severity']}]")
    print(f"      {d['summary']}")
    print(f"      {len(passed)} tested fix(es) ready" + (f": {', '.join(h['pr_urls'].values())}" if h["pr_urls"] else ""))
    print(f"      report: {h['report_path']}   cost: ${cost:.3f}")
    print("=" * 78)
    return 0


def _live(cfg: dict) -> dict:
    """Add live narration (each step and tool call as it happens) unless ONCALL_QUIET=1."""
    if os.getenv("ONCALL_QUIET", "0") == "1":
        return cfg
    from .agentic.live import LiveNarrator
    if os.name == "nt":
        os.system("")                    # ANSI colors in the Windows console
    return {**cfg, "callbacks": [LiveNarrator(color=os.getenv("NO_COLOR") is None)]}


def run_incident(incident: dict) -> int:
    from .agentic.graph import build, checkpointer, run_config
    from . import incidents
    # Decide now whether a human must approve the push, and keep it in the incident (graph state). Reading
    # ONCALL_CONFIRM at handoff time instead let `oncall resume --reject` from a fresh shell push anyway.
    incident.setdefault("require_approval", os.getenv("ONCALL_CONFIRM", "0") == "1")
    incidents.save(incident)
    print(f"Incident {incident['incident_id']}: {incident['summary']} (code: {incident['base_ref']})")
    graph = build(checkpointer())
    cfg = _live(run_config(incident))
    for update in graph.stream({"incident": incident, "events": [], "usage": []}, cfg, stream_mode="updates"):
        _print_events(update)
    return _finish(graph, cfg)


def resume(incident_id: str, approve: bool) -> int:
    from langgraph.types import Command
    from .agentic.graph import build, checkpointer, run_config
    graph = build(checkpointer())
    cfg = {"configurable": {"thread_id": incident_id}, "recursion_limit": 60}
    incident = graph.get_state(cfg).values.get("incident")
    if incident:
        cfg = _live(run_config(incident, resume=True))
    for update in graph.stream(Command(resume="approve" if approve else "reject"), cfg, stream_mode="updates"):
        _print_events(update)
    return _finish(graph, cfg)


def _load_state() -> dict:
    return json.loads(C.STATE_FILE.read_text()) if C.STATE_FILE.exists() else {"handled": [], "index_commit": None}


def watch(interval: int) -> int:
    from . import incidents, repo
    from .rag.index_code import index
    print(f"Watching {C.DQ_RESULTS} and jobs {', '.join(C.WATCHED_JOBS)} ({C.BUNDLE_TARGET}) every {interval}s.")
    while True:
        st = _load_state()
        try:
            repo.git("fetch", "-q", "origin", "master", check=False)
            sha = repo.head_sha("origin/master")
            if sha != st.get("index_commit"):
                print(f"[{time.strftime('%H:%M:%S')}] new warehouse version {sha[:7]}: {index('origin/master')}")
                st["index_commit"] = sha
            for found, source in ((incidents.latest_dq_failures(), "dq_check"),
                                  (incidents.latest_job_failure(), "job_failure")):
                if found and found[0] not in st["handled"]:
                    ref, failures = found
                    st["handled"].append(ref)
                    C.STATE_FILE.write_text(json.dumps(st))
                    run_incident(incidents.make_incident(failures, source=source, base_ref="origin/master",
                                                         trigger_ref=ref))
        except Exception as e:
            print(f"[{time.strftime('%H:%M:%S')}] watch error: {e}", file=sys.stderr)
        C.STATE_FILE.write_text(json.dumps(st))
        time.sleep(interval)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="oncall", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("seed"); s.add_argument("name")
    s = sub.add_parser("run"); s.add_argument("incident", nargs="?"); s.add_argument("--latest", action="store_true")
    s = sub.add_parser("resume"); s.add_argument("incident_id")
    g = s.add_mutually_exclusive_group(required=True); g.add_argument("--approve", action="store_true")
    g.add_argument("--reject", action="store_true")
    s = sub.add_parser("watch"); s.add_argument("--interval", type=int, default=300)
    s = sub.add_parser("ingest-fix"); s.add_argument("files", nargs="*"); s.add_argument("--commit", nargs="*", default=[])
    s.add_argument("--dry-run", action="store_true")
    s = sub.add_parser("index-code"); s.add_argument("--ref", default="master"); s.add_argument("--full", action="store_true")
    sub.add_parser("install-hooks")
    s = sub.add_parser("recommend"); s.add_argument("text", nargs="?"); s.add_argument("--file")
    s.add_argument("--show-context", action="store_true")
    s = sub.add_parser("memory"); s.add_argument("action", nargs="?", default="list"); s.add_argument("text", nargs="?")
    s = sub.add_parser("app"); s.add_argument("--port", type=int, default=7860); s.add_argument("--share", action="store_true")
    s = sub.add_parser("eval"); s.add_argument("--seeds", default="all"); s.add_argument("--trials", type=int, default=3)
    s.add_argument("--systems", default="agentic,rag"); s.add_argument("--memory", choices=["engineer", "none"],
                                                                        default="engineer")
    s.add_argument("--label", default=""); s.add_argument("--rescore", metavar="RUN_ID")
    s.add_argument("--publish", metavar="RUN_ID", help="write a saved run to beacon.oncall_eval")
    s.add_argument("--no-publish", action="store_true", help="don't write results to beacon.oncall_eval")
    sub.add_parser("guardrails")
    s = sub.add_parser("warehouse"); s.add_argument("--since"); s.add_argument("--until")
    s.add_argument("--interval", type=float, default=2.0); s.add_argument("--width", type=int, default=110)
    s.add_argument("--no-color", action="store_true")
    a = ap.parse_args(argv)
    # Output has ✅ ⏸ etc.; Windows consoles default to cp1252 and would crash mid-run on them.
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    if a.cmd == "seed":
        from . import incidents, seeds
        if a.name == "list":
            for sd in seeds.SEEDS.values():
                print(f"{sd.name:16s} {sd.kind:5s} {sd.target:18s} re-breaks: {sd.history}")
            return 0
        inc = seeds.run(a.name)
        path = incidents.save(inc)
        print(json.dumps(inc["failures"], indent=1, default=str)[:3000])
        print(f"\nIncident written to {path}\nRun it with: oncall run {path}")
        return 0
    if a.cmd == "run":
        from . import incidents
        if a.latest:
            found = incidents.latest_dq_failures() or incidents.latest_job_failure()
            if not found:
                print("No failures in the latest data quality run or watched jobs. Nothing to do.")
                return 0
            src = "dq_check" if found[1][0].get("kind") == "check" else "job_failure"
            return run_incident(incidents.make_incident(found[1], source=src, base_ref="origin/master",
                                                        trigger_ref=found[0]))
        return run_incident(incidents.load(a.incident))
    if a.cmd == "resume":
        return resume(a.incident_id, a.approve)
    if a.cmd == "watch":
        return watch(a.interval)
    if a.cmd == "ingest-fix":
        from .rag import ida
        sources = [(f, ida.read_document(f)) for f in a.files] + [(f"commit {c}", ida.commit_text(c)) for c in a.commit]
        for src, text in sources:
            out = ida.ingest(text, src, save=not a.dry_run)
            print(f"\n## {src}: {len(out['records'])} record(s), ${out['usage']['cost_usd']:.4f}")
            for r, i in zip(out["records"], out["ids"] or [None] * len(out["records"])):
                print(f"- [{i or 'dry-run'}] {r['title']}  ({r['category']})\n  error: {r['error_signature']}\n"
                      f"  fix: {r['fix_summary']}")
        return 0
    if a.cmd == "index-code":
        from .rag.index_code import index
        print(json.dumps(index(a.ref, full=a.full), indent=1))
        return 0
    if a.cmd == "install-hooks":
        from .rag.index_code import install_hooks
        print("\n".join(install_hooks()) or "Hooks exist and aren't ours; left them alone.")
        return 0
    if a.cmd == "recommend":
        from .rag.recommend import recommend
        text = open(a.file, encoding="utf-8").read() if a.file else (a.text or sys.stdin.read())
        out = recommend(text)
        if a.show_context:
            print("Past fixes:", [h["record"]["title"] for h in out["context"]["fixes"]])
            print("Code:", [f"{c['path']}:{c['lines']}" for c in out["context"]["code"]], "\n")
        print(out["recommendation"])
        print(f"\n_{out['usage']['model']}, ${out['usage']['cost_usd']:.4f}_")
        return 0
    if a.cmd == "memory":
        from . import store
        if a.action == "search":
            for h in store.search_fixes(a.text or "", k=5, max_distance=2):
                print(f"{1 - h['distance']:.0%}  [{h['origin']}/{h['status']}] {h['record']['title']}")
        else:
            for f in store.list_fixes():
                print(f"{f['id']}  [{f['origin']}/{f['status']}] {f['title']}  ({f['source']})")
        return 0
    if a.cmd == "app":
        from .rag.app import launch
        launch(a.port, a.share)
        return 0
    if a.cmd == "warehouse":
        from .warehouse_feed import feed
        return feed(a.since, a.until, a.interval, a.width, color=not a.no_color)
    if a.cmd == "guardrails":
        from .guardrails import write
        out = write()
        print(out.read_text(encoding="utf-8"))
        return 0
    if a.cmd == "eval":
        from . import eval as ev
        from .seeds import SEEDS
        def publish(run_id: str) -> None:
            from .eval_store import SCHEMA, publish as pub
            r = pub(run_id)
            run = r["run"]
            print(f"Published to {SCHEMA}: 1 run, {r['trials']} trials, {r['agent_calls']} agent calls. "
                  f"Meets bar: {run['meets_bar']}. LLM ${run['llm_cost_usd']:.2f} + warehouse "
                  f"~${run['warehouse_cost_est_usd']:.2f} (at ${r['usd_per_dbu']:.2f}/DBU).")
        if a.publish:
            publish(a.publish)
            return 0
        if a.rescore:
            print(f"Summary: {ev.write_summary(a.rescore)}")
            if not a.no_publish:
                publish(a.rescore)
            return 0
        seeds = list(SEEDS) if a.seeds == "all" else a.seeds.split(",")
        systems = a.systems.split(",")
        unknown = [x for x in seeds if x not in ev.TRUTH] + [x for x in systems if x not in ("agentic", "rag")]
        if unknown:
            print(f"Unknown seed or system: {unknown}")
            return 1
        out = ev.run(seeds, a.trials, systems, a.memory, a.label)
        print(f"\nSummary: {out}\n")
        print(out.read_text(encoding="utf-8"))
        if not a.no_publish:
            publish(out.stem)
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
