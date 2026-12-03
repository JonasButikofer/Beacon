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
- [ ] Re-run `oncall eval` once. The 2026-12-02 run predates the guardrail
  wiring (the policy allows every real fix it produced, so results shouldn't
  move, but the deck should cite a run on the final code).
- [ ] **Turn the hitl stub test into a real test.** The no-network approve /
  reject test lives only in the session scratchpad; add pytest and keep it.
- [ ] Commit `oncall/`. All of it is untracked.
- [ ] Clean up leftovers: old `.sandboxes/` dirs, `oncall/*` and `seed/*`
  branches, stray `beacon.sbx_*` schemas from crashed runs.
- [ ] `oncall run <path>` only works from `oncall/`. Resolve the path from
  anywhere, or add `--latest-seed`.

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
- [ ] **Cost/benefit, both phases** [10]. Add Databricks warehouse cost per
  sandbox run, build time, upkeep (seeds, code index), risks (wrong fix merged,
  prod rows sent to Anthropic, prompt injection through error logs), and
  minutes saved.
- [ ] **Phase 1 demo.** Include the `adjClose` moment: the recommender says the
  indexed code doesn't contain the column instead of inventing a fix.
- [ ] **Timing.** A run takes 1-5 minutes. Run one live, keep a recording as
  backup. Every member owns a part for Q&A.
