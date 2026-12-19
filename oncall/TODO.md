# beacon-oncall: polish for the IS 590 presentation

Graded against the IS 590 group presentation rubric (Fall 2026). Points in brackets.

## System

- [x] **Verify marked correct fixes as failed.** The downstream regression
  build (`@model`) pulled in a `stg_markets` → `dim_symbol` relationships test
  that the sandbox never builds, so both Nov 25 divide_by_zero runs failed a
  correct `try_divide` fix. Fixed with `--indirect-selection buildable`; same
  patched code went from ERROR=1 to ERROR=0. Good slide material: the eval's
  "right fix rejected" metric flags exactly this.
- [ ] **Evaluation evidence** [10]. Harness built: `oncall eval` (see README,
  "Evaluation"). Bar set 2026-12-02 before results. Remaining: full run
  results into the deck. `agent/diagnose.py` can't take the dbt seeds, so
  the comparison is Phase 2 agentic vs Phase 1 RAG. Optional: `--memory none`
  ablation to show what memory buys.
- [x] **Traces wired** (2026-12-03). LangSmith project `beacon-oncall`: graph
  traced via LangChain, Phase 1 via `wrap_anthropic` + `@traceable`, runs
  named by incident id and tagged `seed:*`, `eval:*`, `agentic`/`rag`.
- [ ] **Trace screenshots for the deck**: one incident tree with per-node
  latency; one model call's tokens/cost next to the report's cost table; a
  tool call that hit a guardrail (`run_sql` → `Read-only access`); the eval
  run filtered by `eval:<run_id>` with latency and cost columns.
- [x] **Show the guardrails firing** [10]. `oncall guardrails` writes
  `eval/results/guardrails.md`: 16/16 code guardrails behave as expected,
  plus the live runs (budget stop, model-call cap, approval pause). Found and
  fixed on the way:
  - SQL guard let `WITH ... INSERT` through (only checked the first word)
  - Dev file guard let `dbt/models/../../.github/...` through
  - "never delete a test" was prompt-only; now checked on the diff in code
  - **approval gate**: `oncall resume --reject` from a new shell pushed
    anyway (read `ONCALL_CONFIRM` at resume time). Demo opened draft PRs
    #2-#5 by accident; all closed, branches deleted.
  - incident ids were per-minute; two runs in one minute collided
  - `oncall run` crashed printing ⏸ on the Windows console
- [ ] **Non-Anthropic agent experiment** (planned). `llm.cost_usd()` now
  raises on a model missing from `PRICES` (2026-12-18; it used to return $0,
  which also disabled the $3 budget guardrail), so add the price first. `chat_model()` hardcodes
  `ChatAnthropic` + `effort`. Swap one agent via `ONCALL_<AGENT>_MODEL` and
  compare with `oncall eval`. The Dev agent is 2/3 of LLM cost; Sandbox is ~1%.
- [ ] Re-run `oncall eval` once, after the new agent (user's call
  2026-12-03). The 2026-12-02 run predates the guardrail wiring; the deck
  should cite a run on the final code. It will also be traced (`eval:<id>`).
- [x] **Approval gate is a real test** (2026-12-18): `tests/test_approval_gate.py`,
  run with `uv run --group dev pytest tests`. Approve pushes, reject pushes
  nothing even with no env var at resume, env can add approval but not remove it.
- [x] Commit `oncall/` (5a9e138, 6af992a on feature/oncall-agents; not pushed).
- [ ] Minor cleanup: 31 KB of old `.sandboxes/` dirs and branch
  `oncall/inc-20261125-2338-gdp/fix-1`. (`seed/*` branches are rebuilt by
  every seed run; no stray `sbx_*` schemas as of 2026-12-03.)
- [x] `oncall run <path>` works from any directory (2026-12-18): tries the path
  as given, then under `oncall/`, then `data/incidents/<name>`.
- [ ] Merge or PR `feature/oncall-agents` into master when it's final (it also
  carries the beacon_daily dashboard-refresh change, 62394b4).

## Presentation

- [ ] **Deck.** Only the one-slide recruiting pitch exists.
- [ ] **Problem & context** [15]. Explain Beacon and a failed nightly pipeline
  to someone outside data engineering. Use real incidents (00d63f0
  divide-by-zero, 6a3b744 GDP threshold, Tiingo 403) and how long each took by
  hand.
- [ ] **Alternatives matrix** [10]. The 28-role ranking is inside this project.
  Score real alternative projects against on-call: sentiment labeling, stance
  review, code-review agent, social/news ingest.
- [ ] **Architecture justification** [10]. The plan said Supervisor (Lab 5);
  the build is sequential with a retry loop. Say why (can't fix before
  reproducing). Tie design mistakes avoided and success metrics to this system.
- [ ] **Cost/benefit, both phases** [10]. Numbers so far: agentic ≈ $0.20
  LLM (Dev $0.13, Diagnostician $0.06, Sandbox $0.002) + ≈ $0.20-0.25
  warehouse per incident at list price (billing tables, eval window); 1-6
  min. RAG ≈ $0.002 and 15 s. Nightly beacon_daily warehouse ≈ $0.15 after
  the auto-stop change. Still to add: build time, upkeep (seeds, code index),
  risks (wrong fix merged, prod rows and code sent to Anthropic and
  LangSmith, prompt injection through error logs), minutes saved vs by hand.
- [ ] **Phase 1 demo.** Include the `adjClose` moment: the recommender says the
  indexed code doesn't contain the column instead of inventing a fix.
- [ ] **Timing.** A run takes 1-5 minutes. Run one live, keep a recording as
  backup. Every member owns a part for Q&A.
- [ ] **Live demo setup** (built 2026-12-03): two terminals side by side,
  left `ONCALL_PUSH=0 uv run oncall run <incident>` (live narration), right
  `uv run oncall warehouse` (SQL feed). Live: gdp_threshold (~1.5 min).
  Recorded: divide_by_zero, which shows dbt reproducing DIVIDE_BY_ZERO, then
  the fix building. Wake the warehouse first: the first query after auto-stop
  took ~10 s. Pre-seed the incident; `oncall seed` itself takes ~30 s.
