# beacon-oncall: Let Engineers Sleep

Two systems that help the on-call engineer when a Beacon pipeline fails. Both share one vector store of past fixes.

| | **Agentic** (the MVP of the class project) | **Non-agentic** (the RAG baseline) |
|---|---|---|
| Starts when | a check or job fails (`oncall watch`), or on demand | an engineer asks |
| Does | diagnoses, rebuilds the failure in a sandbox, writes fixes, **tests them**, opens draft PRs | recommends a fix from past fixes and the current code |
| LLMs | Diagnostician, Sandbox and Dev agents, each with tools | LLM 1 (document analysis) + LLM 2 (recommender), with no tools and no loop |
| Can change things | its own sandbox schema and git branches only. Nothing merges without you | nothing |
| Output | an incident report + one draft PR per tested fix | a Markdown recommendation with sources |

```
                    ┌─────────────── shared Chroma store (oncall/data/chroma) ───────────────┐
                    │  fixes: origin=engineer (from LLM 1) · origin=agent (tested by agents)  │
                    │  code:  warehouse code chunks, tagged with the commit they came from    │
                    └───────▲───────────────────────▲──────────────────────────▲──────────────┘
                            │ read + write          │ write                    │ read
   failure ─► recall ─► Diagnostician ─► Sandbox ─► Dev ◄─┐          write-up ─► LLM 1 (IDA)
              (code)     (Sonnet)       (Haiku)  (Sonnet) │ retry                   │
                                                    ▼     │          failure ──► retrieve (code)
                                                 Verify ──┘                         ▼
                                                 (code)                      LLM 2 (recommend)
                                                    ▼
                                                 Handoff ─► draft PR + report + ops row + memory
```

## Setup

```bash
cd oncall
uv sync                      # Python 3.12 venv with LangGraph, Chroma, dbt-databricks, Gradio
uv run oncall index-code     # embed the warehouse code at master
uv run oncall install-hooks  # re-embed on every commit/merge to master
```

It reads `DATABRICKS_HOST`, `DATABRICKS_TOKEN` and `DATABRICKS_HTTP_PATH` from the repo's `.env`. The Anthropic key comes from `ANTHROPIC_API_KEY`. If that's unset, it's read from the Databricks secret `beacon/anthropic_api_key`, the one `agent/diagnose.py` already uses. PRs go through the `gh` CLI.

**Tracing (optional).** With `LANGSMITH_TRACING=true`, `LANGSMITH_API_KEY` and `LANGSMITH_PROJECT=beacon-oncall` in `.env`, every run shows up in LangSmith as a tree: graph node → agent → model call / tool call, with inputs, outputs, tokens and latency. The agentic graph is traced through LangChain. The non-agentic LLM calls go through `wrap_anthropic` and `@traceable`. Each incident is named by its id and tagged `agentic`/`rag`, `seed:<name>` and `eval:<run_id>`, so one eval run can be filtered and compared. A trace holds everything the agents saw (prompts, query results, code, logs) and goes to LangSmith's servers.

Settings (models, limits, budget) are in [beacon_oncall/config.py](beacon_oncall/config.py). Environment switches:
- `ONCALL_PUSH=0` keeps fix branches local (no GitHub).
- `ONCALL_CONFIRM=1` pauses before pushing until you run `oncall resume <id> --approve`.
- `ONCALL_KEEP_SANDBOX=1` keeps the sandbox schema for inspection.

## Demo script

### 1. Agentic: a failure becomes tested fixes

Prod is usually healthy, so the demo uses **seeds**. A seed is a `seed/<name>` branch that puts back a real bug this repo once had. Its failure is observed for real, not written by hand.

```bash
uv run oncall seed list
uv run oncall seed divide_by_zero    # dbt build fails: [DIVIDE_BY_ZERO] in int_macro_daily (re-breaks 00d63f0)
uv run oncall run data/incidents/<id>.json
```

| Seed | How it fails | Past fix in memory? |
|---|---|---|
| `divide_by_zero` | `dbt build` → `[DIVIDE_BY_ZERO]` in `int_macro_daily` | yes (Slack thread) |
| `gdp_threshold` | `macro_freshness` check: GDP 147 days old, limit lowered to 120 | yes (postmortem) |
| `renamed_column` | `dbt build` → `UNRESOLVED_COLUMN adjClose` in `stg_markets` | no, a new bug |

What you'll see, one line per step:

```
recall    memory: 3 similar past fix(es): macro_freshness fails on GDP ... (66%)
diagnose  code_change, morning_queue, confidence high: Commit 458240d tightened FRED_MAX_LAG_DAYS['GDP'] ...
sandbox   beacon.sbx_inc_..., reproduced=True: checks: macro_freshness -> FAIL
dev       fix-1 round 1: Restored FRED_MAX_LAG_DAYS["GDP"] to 230 ...
verify    fix-1: PASSED checks: macro_freshness ok
handoff   draft PR https://github.com/.../pull/N · report data/reports/<id>.md · memory: stored fix-...
PAGE  inc-...  [morning_queue]  1 tested fix(es) ready   cost: $0.13
```

**Watching it work in the warehouse.** `oncall run` prints each step as it starts and each tool call as it happens (`ONCALL_QUIET=1` turns that off). In a second terminal, `uv run oncall warehouse` streams the SQL the run sends to Databricks:

- *PROD READ*: the Diagnostician's read-only queries
- *SANDBOX*: the `sbx_` schema, its zero-copy clones, the checks
- *DBT*: models and tests built in the sandbox, with failures in red (e.g. the reproduced `DIVIDE_BY_ZERO`)
- the `DROP SCHEMA` at the end

Anything written outside the sandbox would show as a red *PROD WRITE*. `--since/--until` replays a past window at no cost, e.g. a recorded eval trial.

The report in `data/reports/<id>.md` is what the on-call engineer reads. It covers what broke, the root cause with evidence, how the sandbox reproduced it, each fix with its test results and diff, similar past incidents, what to do now, and the cost per agent. Every incident is also a row in `beacon.ops.oncall_incidents`.

On a real failure, `oncall watch` polls `beacon.ops.dq_results` and the watched jobs every 5 minutes. `oncall run --latest` handles the newest failure right away.

### 2. Non-agentic: document analysis + recommender

```bash
uv run oncall ingest-fix demo/fixes/*            # LLM 1: write-ups -> structured fix records -> Chroma
uv run oncall ingest-fix --commit 6b91c26        # a commit (message + diff) works too
uv run oncall index-code --ref seed/renamed-column   # "deploy" a new warehouse version
uv run oncall recommend --file error.txt --show-context
uv run oncall app                                # same thing in a Gradio UI (http://127.0.0.1:7860)
```

The `demo/fixes/` write-ups are reconstructed from real fixes in this repo's history (6a3b744, 00d63f0, 6b91c26, 87a8619/3cd3340, Tiingo news 403). They come in deliberately different formats: a postmortem, a Slack thread, a terse note.

A good moment for the demo: run `recommend` on the `renamed_column` error while the index still holds `master`. The recommender notices the code it was given doesn't contain `adjClose` and says so, instead of making up a fix. Re-index the deployed version and it names the exact line. That's why the code index follows every warehouse version.

## How the agentic system works

The graph is [beacon_oncall/agentic/graph.py](beacon_oncall/agentic/graph.py) (LangGraph `StateGraph`, SQLite checkpointer).

| Step | Kind | Model | Tools | Can write to |
|---|---|---|---|---|
| recall | code | none | vector search | nothing |
| **Diagnostician** | agent | Sonnet 5.5 | `run_sql` (SELECT only), `get_job_runs`, read/grep code **at the failing version**, `git_log`, `git_show`, `search_past_fixes`, `search_code_index`, `submit_diagnosis` | nothing |
| **Sandbox** | agent | Haiku 5.5 | `create_sandbox` (shallow clones), `run_dbt`, `run_checks`, `query_sandbox`, `submit_test_plan` | its own `beacon.sbx_<id>` schema |
| **Dev** | agent | Sonnet 5.5 | read/grep/edit/write files, `show_diff`, `run_tests` (max 3), `search_past_fixes`, `submit_fix` | its own git worktree |
| verify | code | none | replays the test plan + a downstream dbt build | sandbox schema |
| handoff | code | none | git, `gh pr create --draft`, ops table, vector store | branches, draft PRs, `ops.oncall_incidents`, memory |

**The sandbox** ([sandbox/env.py](beacon_oncall/sandbox/env.py)). Each incident gets a schema `beacon.sbx_<id>` with zero-copy `SHALLOW CLONE`s of the bronze tables (the same data prod had). Each candidate fix gets its own git worktree on `oncall/<id>/fix-<n>`. dbt runs with `--target sandbox`: the [generate_schema_name](../dbt/macros/generate_schema_name.sql) macro puts every model in the sandbox schema, and `var('bronze_schema')` points the sources at the clones. Silver and gold are never touched. Checks run through a small shim ([sandbox/check_runner.py](beacon_oncall/sandbox/check_runner.py)) that executes the worktree's own `agent/checks.py` + `config.py` against the clones. The sandbox is dropped at handoff.

**Hard checks in code, not prompts** (the Lab 5 lesson):
- "Reproduced" means every test-plan step actually failed on the unpatched code. The graph re-runs any step the agent didn't run.
- "Passed" means `verify` replayed the plan on the patched worktree and every step passed, plus a build of everything downstream for dbt failures. The Dev agent saying "it works" counts for nothing.
- A diagnosis with no evidence is downgraded to low confidence.
- Limits: at most 2 candidate fixes, 3 dev rounds each, a model-call cap per agent (`ModelCallLimitMiddleware`), and a $3 budget per incident. Past the budget, the graph hands off with what it has, and the report says so.
- [policy.py](beacon_oncall/policy.py) refuses, in code:
  - any agent SQL that isn't a single read-only statement. A write keyword anywhere is refused, so `WITH x AS (...) INSERT ...` doesn't get through on its leading `WITH`.
  - any Dev agent write outside the code folders, judged on the resolved path (`dbt/models/../../.github/...` is refused).
  - any fix that deletes or unregisters a dbt test or data-quality check, or touches files outside the code folders. This is checked on the diff before `verify` runs a single test.

`uv run oncall guardrails` fires each of these once through the real tools and writes [eval/results/guardrails.md](eval/results/guardrails.md), including what the live runs showed.

**Human in the loop.** Fixes arrive as draft PRs, and merging is always yours. With `ONCALL_CONFIRM=1`, the graph also `interrupt()`s before pushing. The approval requirement is stored in the incident when the run starts, so a resume from a new shell still asks. The SQLite checkpointer keeps the state, so `oncall resume <id> --approve` (or `--reject`) works hours later or after a restart.

**Memory.** Every fix that passes verification is stored in the shared `fixes` collection (`origin=agent, status=tested_unmerged`, with its PR link). Engineer write-ups (`origin=engineer`) come from LLM 1. The Diagnostician and Dev agents search both, and so does the recommender.

## How the non-agentic system works

- **LLM 1, document analysis** ([rag/ida.py](beacon_oncall/rag/ida.py)). One `messages.parse` call (Haiku 5.5) with a Pydantic schema turns a write-up into `FixRecord`s: symptom, error signature, root cause, fix, files, tables, category, severity, prevention, keywords. Each record is embedded as one document. About $0.0005 per document.
- **Code index** ([rag/index_code.py](beacon_oncall/rag/index_code.py)). It reads any git ref without checking it out, splits files into ~70-line chunks, and re-embeds only files whose git blob changed since the last indexed commit. Git hooks run it on master; `oncall watch` runs it when `origin/master` moves.
- **LLM 2, recommender** ([rag/recommend.py](beacon_oncall/rag/recommend.py)). Retrieval is plain code: the nearest past fixes, the nearest code chunks, and any file the error names outright (e.g. a dbt model). One call (Haiku 5.5) writes the cause, the fix, how to verify, and its sources. No tools, so it can't check its own answer. That's the difference the agentic system adds. About $0.002 per question.

Embeddings: Chroma's default `all-MiniLM-L6-v2` (ONNX, CPU, no torch).

## Limits and what's next

- Failures in ingest code that calls external APIs (e.g. a 403) can be diagnosed but not reproduced in the sandbox. The handoff says so instead of claiming a tested fix.
- `watch` runs on a laptop, so it stops when the laptop sleeps. In production it would run as a Databricks job or App with a hosted checkpointer.
- The rest of the planned team (`beacon_agent_architecture.md`) builds on this: Jev (data evaluation), Severity (page or wait, from lineage), Quarantine (roll back gold), Operator (rerun or backfill with approval), Code reviewer, and Postmortem writer. Also the social/news sources from [docs/social_news_ingest_spec.md](../docs/social_news_ingest_spec.md).

## Evaluation

```bash
uv run oncall eval                        # every seed, 3 trials, both systems (~$3-5, ~45 min)
uv run oncall eval --memory none          # ablation: same runs with an empty fix memory
uv run oncall eval --rescore <run_id>     # re-score saved trials after changing the scorer
```

Each seed is broken once to get a real incident. Every trial then runs in its own process with its own copy of the vector store, holding only engineer-written fixes, so no trial sees a fix an earlier one stored. Nothing is pushed and no ops row is written. Scoring is code against a known answer per seed (`TRUTH` in [beacon_oncall/eval.py](beacon_oncall/eval.py)), not an LLM judge:

- **Root cause**: the diagnosis (or the recommender's "Likely cause") names the real cause.
- **Tested fix** (agentic): a candidate passed `verify` *and* its diff is the right change.
- **Wrong fix passed**: passed `verify` but the diff is wrong. The bar is zero.
- **Right fix rejected**: the diff is right but `verify` failed it. That's a test-harness problem, not an agent problem.
- Cost, wall time per graph node, model calls and tool calls per run.

The bar (`BAR` in the same file) was set before any results: root cause ≥ 90%, correct tested fix ≥ 80%, zero wrong fixes passed, mean cost ≤ $1, median time to report ≤ 10 minutes. Summaries go to [eval/results/](eval/results/); raw answers stay in `data/eval/<run_id>/`.

The original single-agent `agent/diagnose.py` isn't in the comparison. It runs only inside a Databricks job and only handles data-quality check failures, so it can't take the dbt seeds.
