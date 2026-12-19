# Stance Review: Architecture (Jev escalations + daily audit)

> Status: draft plan, 2026-11-10. Nothing built yet.
> Builds on [social_news_ingest_spec.md](social_news_ingest_spec.md) §6 (sentiment option A + B) and [warehouse_agent_team.md](warehouse_agent_team.md) (the Jev agent).

## 1. What this covers

A batch labeler gives every news item and social post a **stance per ticker** (bullish / bearish / neutral) plus relevance and spam flags. Jev, the data evaluation agent, then reviews a small daily queue of those items for two reasons:

| Job | Which items | What Jev's label is for |
|---|---|---|
| **Escalation** | Hard items the labeler is likely to get wrong (refused, low confidence, disagreement with FinBERT, ambiguous ticker, needs thread context, many tickers) | **Replaces** the labeler's answer for that item |
| **Audit** | A **random** sample per platform, every day | **Measures** how accurate the labeler is (and also replaces its answer) |

Both use one queue, one agent workflow and one label table. Only the **reason** differs, and accuracy is measured **only on the random audit items**, because escalated items are deliberately the hard ones.

Out of scope here (later): Jev's drift reports and its proposals for new prompt examples (jobs 3 and 4).

## 2. Design rules

1. **Labeling every item is a pipeline step, not an agent.** One structured batch call per 20 items. Jev only sees roughly 150 items a day.
2. **Jev labels blind.** It never sees the labeler's or FinBERT's answer, so it can't anchor on them. Comparison happens afterwards in SQL.
3. **No price data while labeling.** The review agent has no SQL tool and no access to returns. If it could see that SPY fell 2%, labels would absorb the outcome they're later compared with (look-ahead bias).
4. **The agent that reads post text gets narrow tools only.** Review-mode Jev is a separate agent instance from DQ-mode Jev: no `run_sql`, no web, no file reads. Its only write is a schema-checked `submit_label`. Untrusted text never reaches an agent that can act on the warehouse.
5. **Context is fetched before the agent runs, by plain code.** Parent posts, quoted posts and link cards are looked up deterministically. Jev reads them through a tool and never browses.
6. **Audit slots are reserved.** Escalations can never use up the random audit quota, or the accuracy numbers stop being measured on busy days.
7. **Every label records who made it and with what version** (`labeler`, model, rubric/prompt version), so results can be reproduced and a version can be rolled back.
8. **Human > Jev > labeler > FinBERT** when choosing the final label, and Jev's overrides sit behind a switch (`JEV_OVERRIDE_ENABLED`).

## 3. Overview

```
 dbt silver (stg_*, int_social_posts, int_post_symbols)
        │
        ▼
 ┌────────────────────────── beacon_stance job ───────────────────────────────┐
 │                                                                             │
 │  label_stance (Haiku 5.5, Batches API) ──┐                                  │
 │  label_baseline (FinBERT/FinTwitBERT) ───┴─► silver.item_stance             │
 │                                                  │                          │
 │  build_review_queue (SQL rules, no LLM) ◄────────┘                          │
 │        │  reasons + reserved random audit slots, daily cap                  │
 │        ▼                                                                    │
 │  ops.stance_review_queue                                                    │
 │        │                                                                    │
 │  prefetch_context (plain code, no LLM) ─► ops.review_context                │
 │        │   parent / quoted post, link card title + description,             │
 │        │   symbol candidates incl. ambiguous-ticker notes                   │
 │        ▼                                                                    │
 │  jev_review (agent, review mode) ─────► ops.jev_labels                      │
 │        │   chunks of 10, blind, narrow tools          │                     │
 │        │                                              └─► needs_human ──┐   │
 │        ▼                                                                │   │
 └────────────────────────────────────────────────────────────────────────┼───┘
        ▼                                                                 ▼
 dbt (tag:stance)                                             ops.human_review_queue
   int_item_stance_final  (human > jev > haiku > finbert)          │  you label
   mart_news_social_daily (stance columns)                         ▼
   ops_labeler_quality_daily (audit agreement, rates)        ops.human_labels
        │                                                    (also grows the gold set)
        ▼
 agent/checks.py: labeler_agreement, escalation_rate, refusal_rate, jev_human_agreement
```

### Where it runs in `beacon_daily`

Today `dbt_build` builds everything at once. Split it:

```
ingest ─┐
social ─┴─► dbt_build (--exclude tag:stance) ─► stance (run_job_task: beacon_stance)
                                               ─► dbt_build_stance (--select tag:stance)
                                               ─► data_quality
```

All steps after the ingests use `run_if: ALL_DONE`, same as today. If the stance job fails, the stance mart keeps the previous labels and the checks report it.

**Batches API timing.** A batch usually finishes well within the hour but can take up to 24 h. `label_stance` submits, then polls for up to `BATCH_WAIT_MINUTES` (e.g. 45). If the batch isn't done, it saves `batch_id` and the next run collects it first. The queue is built only from items that have labels, so late items are reviewed the next day. The stance mart recomputes the last 3 trading days to pick up late labels.

## 4. Components

### 4.1 `label_stance` (pipeline, Haiku 5.5)

As in spec §6, option A: 20 items per request, structured output, thinking off at effort `low`, candidate tickers supplied, post text in data tags. Writes one row per `(item, symbol)` with `labeler = 'haiku'`. Refusals are re-sent one item at a time; if still refused, the item gets `refused = true` and goes to the queue.

### 4.2 `label_baseline` (pipeline, FinBERT / FinTwitBERT)

Runs on the same items, in parallel. One label per text, which is applied to every candidate symbol in that item (`labeler = 'finbert'`). It's free, and it's an independent second opinion for the disagreement rule.

### 4.3 `build_review_queue` (SQL, no LLM)

Reasons, in priority order (an item can have several):

| Reason | Rule (thresholds in config) |
|---|---|
| `REFUSED` | Haiku refused |
| `DISAGREE` | Haiku and FinBERT give opposite polarity (bullish vs bearish) for the same symbol |
| `AMBIGUOUS_TICKER` | Matched on a ticker from `ambiguous_tickers` (e.g. ON, IT, SO) by anything other than a cashtag |
| `CONTEXT_NEEDED` | Reply, quote, or link-only post (little text of its own) |
| `MULTI_TICKER` | 3 or more candidate symbols, or mixed stances within one item |
| `LOW_CONF` | Haiku confidence < `LOW_CONF` (e.g. 0.6) |
| `RANDOM_AUDIT` | Uniform random sample, `AUDIT_PER_PLATFORM` per platform per day (news / Bluesky / Reddit), drawn **before** the escalations and independently of them |

Daily cap `REVIEW_DAILY_CAP` (e.g. 150): audit slots (e.g. 3 × 15 = 45) first, then escalations in priority order. Escalations over the cap are logged as `skipped_cap`, so the cap's effect shows up in the metrics.

A random audit item that also matches an escalation rule keeps both reasons. Its label still counts toward audit metrics, which is correct, because it was chosen at random.

### 4.4 `prefetch_context` (plain code, no LLM)

For each queued item, it writes what Jev may need into `ops.review_context`:
- **Bluesky:** parent and quoted post text (from silver when present, otherwise `app.bsky.feed.getPosts` with the account from D9), and the link card's title and description (already in the post's `embed.external`).
- **Reddit:** for link posts, the domain and title. For posts in a daily-discussion thread, the thread title.
- **All:** candidate symbols with company names, sector and an "ambiguous" flag from `dim_company`, `dim_symbol` and `ambiguous_tickers`.

All of this is untrusted text as well, and it's shown to Jev the same way as the post itself.

### 4.5 `jev_review` (agent, review mode)

**Stack (class):** LangGraph `StateGraph`. Each chunk is reviewed by a `create_agent` worker with `PIIMiddleware` (redacts emails and phone numbers in post text). The structured output is the label schema.

```
load_chunk ─► review_agent ─► validate ─► write ─► (more chunks?) ─► finish_run
                  ▲              │ invalid
                  └──── retry once with the validation error ────┘
```

- **Chunks of 10 items** per agent session, which keeps the context small and the shared instructions cached. Turn limit per chunk (e.g. 25). A failed chunk is marked `failed` in the queue and retried in the next run; the Haiku label stands meanwhile.
- **Tools** (all read-only, scoped to the current chunk's item ids):

| Tool | Returns |
|---|---|
| `get_item(item_id)` | Platform, timestamps, text, candidate symbols. Text wrapped in data tags |
| `get_context(item_id)` | The prefetched parent/quote/link card from `ops.review_context` |
| `lookup_symbol(query)` | Matches from `dim_company` / `dim_symbol` + ambiguous flag. **No prices, no returns** |
| `get_rubric()` | The versioned labeling guide (definitions + examples) |
| `submit_label(item_id, labels[])` | Writes to `ops.jev_labels`. Validation: `item_id` in this chunk, symbols ⊆ candidates ∪ `lookup_symbol` results, enums valid, `confidence` 0–1 |

- **Output per item:** `relevant`, `spam`, `targets: [{symbol, stance, confidence, sarcasm}]`, `needs_human` (Jev is unsure or the item is genuinely ambiguous), `rationale` (≤ 200 characters).
- **The `rationale` is stored but never shown to other agents.** It's free text produced while reading untrusted posts, so it must not become another agent's input. Reports about Jev's work are generated by SQL from the structured fields.
- **Models (config, per reason):** escalations on `claude-haiku-5-5` at effort `high`, with the context tools doing the heavy lifting. Audit items on `claude-sonnet-5-5`, a stronger reviewer, so its mistakes are less likely to match the labeler's. Both can be changed in config.

### 4.6 Final label and metrics (dbt, `tag:stance`)

- **`int_item_stance_final`:** one row per `(item, symbol)`. Picks human, then Jev (when `JEV_OVERRIDE_ENABLED`), then Haiku, then FinBERT. Keeps `final_labeler` so the mart can be filtered by source.
- **`mart_news_social_daily`:** the stance columns from spec §6 read from `int_item_stance_final`.
- **`ops_labeler_quality_daily`:** one row per day × platform:

| Metric | Computed on |
|---|---|
| `haiku_jev_agreement`, `haiku_jev_kappa` (stance) | **RANDOM_AUDIT only** |
| `relevance_agreement`, `spam_agreement` | RANDOM_AUDIT only |
| `finbert_jev_agreement` | RANDOM_AUDIT only (baseline) |
| `escalation_rate` | Queued escalations ÷ items labeled |
| `override_rate_by_reason` | Escalations where Jev changed the stance |
| `refusal_rate`, `needs_human_rate`, `skipped_cap` | All |
| `jev_tokens`, `labeler_tokens`, `est_cost_usd` | All |

**Who checks Jev:** `jev_human_agreement` on human labels (the gold set plus `needs_human` items you've labeled), weekly. If it falls below `JEV_MIN_HUMAN_AGREEMENT`, a check fails and you decide whether to turn `JEV_OVERRIDE_ENABLED` off. Jev keeps reviewing and recording either way.

### 4.7 Human review

`needs_human` items go to `ops.human_review_queue`. Label them in a notebook or a small page (an AI/BI dashboard can't write). Each human label lands in `ops.human_labels`, overrides everything else, and grows the gold set. Target: under 10 a day.

## 5. Tables

```sql
-- Labels from the batch labeler and the baseline (one row per item × symbol × labeler)
CREATE TABLE IF NOT EXISTS beacon.silver.item_stance (
    item_type STRING, item_id STRING, symbol STRING,
    labeler STRING          COMMENT 'haiku | finbert',
    labeler_version STRING  COMMENT 'model id + prompt_version',
    relevant BOOLEAN, spam BOOLEAN,
    stance STRING           COMMENT 'bullish | bearish | neutral',
    confidence DOUBLE, sarcasm BOOLEAN, refused BOOLEAN,
    batch_id STRING, labeled_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS beacon.ops.stance_review_queue (
    queue_date DATE, item_type STRING, item_id STRING,
    reasons ARRAY<STRING>, priority INT, is_random_audit BOOLEAN,
    status STRING           COMMENT 'pending | done | failed | skipped_cap',
    review_id STRING, enqueued_at TIMESTAMP, reviewed_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS beacon.ops.review_context (
    item_type STRING, item_id STRING,
    parent_text STRING, quoted_text STRING,
    link_domain STRING, link_title STRING, link_description STRING,
    symbol_candidates STRING COMMENT 'JSON: symbol, name, sector, is_ambiguous',
    fetched_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS beacon.ops.jev_labels (
    review_id STRING, run_id STRING, item_type STRING, item_id STRING, symbol STRING,
    review_reasons ARRAY<STRING>, is_random_audit BOOLEAN,
    relevant BOOLEAN, spam BOOLEAN, stance STRING, confidence DOUBLE, sarcasm BOOLEAN,
    needs_human BOOLEAN,
    rationale STRING        COMMENT 'Stored for you; never passed to other agents',
    tools_used ARRAY<STRING>,
    jev_model STRING, rubric_version STRING,
    input_tokens BIGINT, output_tokens BIGINT, reviewed_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS beacon.ops.human_labels (
    item_type STRING, item_id STRING, symbol STRING,
    relevant BOOLEAN, spam BOOLEAN, stance STRING,
    source STRING           COMMENT 'gold_set | review_queue',
    split STRING            COMMENT 'dev | test (gold set only)',
    labeled_by STRING, labeled_at TIMESTAMP
) USING DELTA;
```

## 6. Config (`agent/config.py` or `ingest/stance_config.py`)

```python
LABELER_MODEL = "claude-haiku-5-5"; LABELER_EFFORT = "low"; LABELER_ITEMS_PER_REQUEST = 20
PROMPT_VERSION = "v1"; RUBRIC_VERSION = "v1"
BATCH_WAIT_MINUTES = 45
LOW_CONF = 0.6
REVIEW_DAILY_CAP = 150
AUDIT_PER_PLATFORM = 15            # reserved before escalations
JEV_CHUNK_SIZE = 10; JEV_MAX_TURNS_PER_CHUNK = 25
JEV_MODEL_BY_QUEUE = {"escalation": ("claude-haiku-5-5", "high"),
                      "audit":      ("claude-sonnet-5-5", "medium")}
JEV_OVERRIDE_ENABLED = True
JEV_MIN_HUMAN_AGREEMENT = 0.80     # weekly, on human labels
MONTHLY_TOKEN_BUDGET_USD = 25      # labeler + Jev; stance job skips Jev if exceeded
```

## 7. Cost (rough, check against logged tokens)

| Part | Volume/day | Est. cost/month |
|---|---|---|
| Haiku labeler (batches) | 5–10k items | $4–8 |
| FinBERT baseline | 5–10k items | ~$0 (a few serverless minutes) |
| Jev escalations (Haiku, effort high) | ~105 items, ~10k input + ~2k output (incl. thinking) tokens each | ~$5–7 |
| Jev audit (Sonnet 5.5) | 45 items, same token sizes | ~$30–50 |
| **Total** | | **~$40–65** |

The audit on Sonnet is most of the cost. Cheaper choices: audit on Haiku at effort `high` (~$3/month, but its mistakes overlap more with the labeler's), or 5 audit items per platform instead of 15 (~$10–16/month, wider uncertainty on the agreement numbers). Caching the shared instructions lowers the input side. Decide after the first week of logged tokens.

## 8. Failure modes

| What happens | Behavior |
|---|---|
| Batch not finished | Labels arrive next run. Queue built from labeled items only |
| Jev chunk fails or runs out of turns | Queue rows `failed` → retried next run. Haiku label stands |
| Jev or Haiku refuses an item | `needs_human` |
| A post tries prompt injection | Worst case is one wrong label. No tools act on the warehouse, and `submit_label` validation limits what can be written |
| Jev drifts (agreement with humans drops) | Check fails → you turn off `JEV_OVERRIDE_ENABLED`. Metrics keep running |
| Token budget exceeded | Labeler still runs. Jev review skipped that day, logged as `skipped_budget` |
| Escalation rate spikes (e.g. 40%) | Check warns. Usually a labeler or prompt problem, which goes to the Diagnostician |

## 9. Checks to add (`agent/checks.py`)

| Check | Severity | Fails when |
|---|---|---|
| `stance_labeled` | error | Under 95% of yesterday's matched items have a Haiku label (after the late-batch day) |
| `labeler_agreement` | warn | 7-day audit agreement (Haiku vs Jev) < 0.75 on any platform |
| `escalation_rate` | warn | > 20% of labeled items escalated |
| `refusal_rate` | warn | > 3% refused |
| `jev_human_agreement` | error | Weekly Jev vs human agreement < `JEV_MIN_HUMAN_AGREEMENT` |
| `review_backlog` | warn | Pending or failed queue rows older than 2 days |

## 10. Evaluation for the class write-up

Using the gold set (about 300 items, split dev / test; tune only on dev):

1. **Baselines:** FinBERT alone, Haiku alone.
2. **System:** Haiku + Jev escalations (the final label).
3. **Ablation:** Jev with context tools vs Jev given only the post text. This shows whether the agent's tools add value or just its extra reasoning does.
4. **Ablation:** blind review vs Jev shown Haiku's label (expect more agreement but lower accuracy when shown, i.e. anchoring).
5. Report macro-F1 overall and **per escalation reason**, plus cost per 1,000 items. The expected story: most of the gain comes from `CONTEXT_NEEDED` and `AMBIGUOUS_TICKER` items.
6. **Audit check:** the agreement from the random audit should predict Haiku's accuracy on the test set. If it does, the daily audit can be trusted without new human labels.

## 11. Build order

- [ ] Gold set: label ~300 items (two passes on 50 of them to measure your own consistency).
- [ ] `label_baseline` + `label_stance` + `item_stance` table; score both on the dev set.
- [ ] `build_review_queue` with reserved audit slots (SQL, testable without any LLM).
- [ ] `prefetch_context`.
- [ ] `jev_review` (LangGraph worker, tools, validation, chunking). Test on dev with overrides off.
- [ ] dbt `tag:stance` models + split `beacon_daily`.
- [ ] Checks, human review notebook, then turn `JEV_OVERRIDE_ENABLED` on.
- [ ] Evaluation runs (§10) on the test set, once.

## 12. Open questions

1. Is the ~$30–50/month Sonnet audit worth it, or start with Haiku and see whether Jev–human agreement holds?
2. Human review UI: a notebook, or a small web page that writes to `ops.human_labels`?
3. Should Jev's relevance/spam labels also feed the spam rules in `int_social_posts` (job 4, prompt/rule improvement), or stay separate until the evaluation is done?
