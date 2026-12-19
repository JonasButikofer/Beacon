# Social & News Ingest: Spec

> Status: **draft, nothing built yet.** Written 2026-11-10. Every API fact below was tested by calling the API on that date (see [Appendix A](#appendix-a-probe-results-2026-11-10)) unless marked *unverified*.
> Parent doc: [warehouse_agent_team.md](warehouse_agent_team.md). This is the "messy data source" part of the class project.

## 0. Decisions so far

| # | Decision | Why |
|---|---|---|
| D1 | Three sources: **Finnhub news**, **Bluesky**, **Reddit via Arctic Shift** | Free and legal, and they cover professional news plus two kinds of social chatter. WSJ (frozen RSS, no API), X (paid) and Reddit's official API (closed to new applications) were rejected. |
| D2 | All three **land raw JSON in a volume first**, then Auto Loader appends to bronze | Same pattern as the Finnhub trades pipeline. The raw files can be replayed if a parser bug is found. Messy JSON is cleaned in silver, never at ingest. |
| D3 | Bronze stores each item as **`VARIANT`** (Databricks semi-structured type), plus a few extracted key columns | The shapes change often (Bluesky post types, Reddit's 104 fields). VARIANT keeps everything without fixing a schema up front. Fallback: `STRING` + `from_json`. |
| D4 | Bronze is **append-only**. Deduplication, latest-version selection and deletes happen in silver | A post is fetched several times (several search terms, score refreshes). Bronze keeps every fetch, and silver picks the latest. |
| D5 | **Batch first** (daily). Bluesky Jetstream streaming is an optional later phase | The daily batch covers everything the marts need. An always-on stream costs compute all day (the same problem that paused `beacon_stream`). |
| D6 | Every API call is logged to **`beacon.ops.ingest_requests`** | Separates "no data" from "blocked" from "truncated" from "rate-limited". It's also the main evidence the agent team reads. |
| D7 | One shared **adaptive window** helper for Finnhub and Bluesky | Both APIs return at most N items per call, and that limit was hit in testing. Halving the window until each part fits is simple and complete. |
| D8 | **Finnhub news replaces Tiingo news** (2026-11-10) | Tiingo's free plan returns 403 on news. Finnhub works with the key we already have. The Tiingo news code, table and checks are retired (§8). |
| D9 | **Bluesky search uses a logged-in account** (app password) (2026-11-10) | Unauthenticated search refuses the pagination cursor (403 on page 2). The account is still to be created. Time windows stay as the fallback if login fails. |
| D10 | **Sentiment: options listed in §6, decision pending.** Recommended: Claude Haiku 5.5 through the Message Batches API, with FinBERT as a free baseline | High-fidelity per-ticker stance for a few dollars a month. See §6. |

## 1. Goal and non-goals

**Goal:** daily, deduplicated, ticker-tagged news and social posts for the watchlist ETFs and the ~210 sector-ETF holdings (`dim_company`), aggregated per symbol and trading day next to returns. The messy JSON is deliberate: cleaning it is part of the project.

**Non-goals (for now):**
- Real-time signals or trading on sentiment.
- Full article text (Finnhub gives a headline and summary; links go through a Finnhub redirect).
- Reddit comments in bulk (posts first; comments are Phase 6).
- Redistributing raw posts. Gold tables are aggregates only.

## 2. Architecture

```
                       beacon_social job (daily, run by beacon_daily next to beacon_batch)
 ┌──────────────────────────────────────────────────────────────────────────────────────┐
 │  fetch_finnhub_news ─┐                                                                │
 │  fetch_bluesky ──────┼──► /Volumes/beacon/bronze/social_landing/<source>/<date>/*.jsonl│
 │  fetch_reddit ───────┘          (one envelope line per item)                          │
 │          │                                                                            │
 │          └── every HTTP call ──► beacon.ops.ingest_requests                           │
 │                                                                                       │
 │  load_social_bronze (Auto Loader, availableNow, run_if ALL_DONE)                      │
 │          ├─► beacon.bronze.finnhub_news_raw                                           │
 │          ├─► beacon.bronze.bluesky_posts_raw                                          │
 │          └─► beacon.bronze.reddit_posts_raw                                           │
 └──────────────────────────────────────────────────────────────────────────────────────┘
                                   │
                         dbt (beacon_daily dbt_build)
                                   ▼
   silver: stg_finnhub_news · stg_finnhub_news_symbols · stg_bluesky_posts · stg_reddit_posts
           int_social_posts (Bluesky + Reddit in one shape) · int_post_symbols (ticker tagging)
   gold:   mart_news_social_daily (symbol × trading day, joined to returns)
                                   │
                                   ▼
                   agent/checks.py social checks → beacon.ops.dq_results
```

### Landing envelope

Every fetcher writes JSON lines, one item per line, wrapped in the same envelope:

```json
{
  "source": "bluesky",
  "endpoint": "app.bsky.feed.searchPosts",
  "params": {"q": "$XLE", "since": "2026-11-09T00:00:00Z", "until": "2026-11-10T00:00:00Z", "limit": 100, "sort": "latest"},
  "request_id": "b6f1…",
  "run_id": "{{job.run_id}}",
  "fetched_at": "2026-11-10T11:02:13.418Z",
  "item": { "...": "the object exactly as the API returned it" }
}
```

The envelope keeps track of which query found each item. That matters for Bluesky, where one post can match several search terms.

### Shared pieces (new module `ingest/social_common.py`)

- `http_get(source, endpoint, url, params, headers)`: one wrapper for every call. It sets the timeout and User-Agent, logs to `ops.ingest_requests`, raises a clear error on 401/403 ("not allowed"), and on 429/422 waits for `X-RateLimit-Reset` and retries up to N times.
- `fetch_window(fetch_fn, start, end, cap, min_span)`: adaptive windowing. It calls `fetch_fn(start, end)`. If the result has `>= cap` items, it splits the window in half and recurses, down to `min_span`. At `min_span` it logs `truncated = true`.
- `write_landing(source, envelopes)`: writes one `.jsonl` file per request to `social_landing/<source>/<yyyy-mm-dd>/<request_id>.jsonl`.
- `USER_AGENT = "beacon/0.1 (+https://github.com/JonasButikofer/Beacon)"`. Decide whether to add a contact email; Arctic Shift and good manners suggest a contact.

## 3. Source A: Finnhub news

Replaces the disabled Tiingo news feed (D8). Retirement steps are in §8.

### What the API does (tested)

| Endpoint | Use | Notes |
|---|---|---|
| `GET /api/v1/company-news?symbol=X&from=YYYY-MM-DD&to=YYYY-MM-DD` | Per-symbol news | **Works for ETFs** (SPY: 248 articles in 5 days). **About 250 items per call max**: asking for 7 days returned 248 items covering only the last 5, so the rest was silently cut off. **Free plan: about 1 year of history**; a 2024 range returned `[]`. |
| `GET /api/v1/news?category=general` (also `forex`, `crypto`, `merger`) | Market-wide news | Last ~100 items (about 2.5 days). Supports `minId` for incremental pulls *(from docs, not tested)*. `related` is empty. |
| Rate limit | 60 calls/min | Headers: `X-Ratelimit-Limit`, `X-Ratelimit-Remaining`, `X-Ratelimit-Reset`. |

Item fields: `category, datetime (epoch seconds), headline, id (int), image, related, source, summary, url`.

**Mess found in testing:**
- **The same article id appears under several symbols.** 22 of 248 SPY articles were also in AAPL's results. The key must be `(id, symbol)` for the bridge and `id` for the article.
- `url` is a **Finnhub redirect** (`finnhub.io/api/news?id=<hash>`), not the publisher's URL.
- `image` is empty on ~23% of SPY items. `summary` is empty on some items (29 of 30 `merger` items).
- Sources are uneven: company news for SPY was mostly SeekingAlpha, Yahoo and Benzinga, and general news is Reuters and CNBC. The same story shows up from several outlets with different ids (near-duplicates; clustering is Phase 6).

### Fetch plan

- **Symbols:** the 9 ETFs + `dim_company` where `is_current_holding` (~210), so about 220 symbols.
- **Daily run:** for each symbol, `fetch_window(company_news, watermark_date, today, cap=240, min_span=1 day)`. Use the symbol's own watermark (max `datetime` in bronze, minus 1 day of overlap). About 220 calls at 60/min with a ~1.1 s sleep takes about 4 min. Plus `news?category=general` and `merger` with `minId`.
- **If one day is still truncated** (very busy symbols on news-heavy days): log `truncated`. The API has no finer time filter, so record it and move on.
- **Backfill** (one-off, run by hand): ETFs, 365 days in 7-day windows (split adaptively), about 500–1,000 calls. Companies: 90 days. Use the same per-run budget pattern as company prices (`NEWS_CALLS_PER_RUN`; never-loaded symbols first, then the most out-of-date) so a run never takes hours.
- **Secret:** existing `beacon/finnhub_token`.
- **Errors:** 403 → raise "plan does not include this endpoint" (the lesson from Tiingo news). `[]` for a valid range → logged as `n_items = 0`, not an error.

### Bronze

`beacon.bronze.finnhub_news_raw`, append-only from Auto Loader. DDL in §7.

### Silver

- `stg_finnhub_news`: one row per `article_id`. `published_ts = to_timestamp(item:datetime)`, `headline`, `summary` (empty string → NULL), `source`, `category`, `finnhub_url`, `image_url` (empty string → NULL), `first_fetched_at`.
- `stg_finnhub_news_symbols`: one row per `(article_id, symbol)`. The symbol comes from `query_symbol` (company-news) and from `related` (split on commas, in case it ever holds a list).

## 4. Source B: Bluesky

### What the API does (tested)

**Search (Phase 2, batch):** `GET https://api.bsky.app/xrpc/app.bsky.feed.searchPosts`
- Works **without logging in**. Parameters tested: `q`, `limit` (max 100), `sort=latest`, `lang`, `since`, `until`, `tag`.
- **The pagination cursor is refused without login.** Page 1 returned 200 with a `cursor`. Page 2 with that cursor returned **403 Forbidden**. Third-party reports say this has happened since around mid-2026.
- **Decision D9: log in with an app password.** Account still to be created.
  1. Create a Bluesky account for the project. In *Settings → Privacy and security → App passwords*, create an app password. Never use the main password.
  2. Store `beacon/bluesky_handle` and `beacon/bluesky_app_password` in the secret scope.
  3. At the start of each run: `POST https://bsky.social/xrpc/com.atproto.server.createSession` with `{identifier, password}` → `accessJwt` (short-lived) + `refreshJwt`. On an expired-token error mid-run, call `com.atproto.server.refreshSession` with the refresh token. Never log either token (`scrub()` them like the API keys).
  4. Send search to the account's own server (`https://bsky.social/xrpc/app.bsky.feed.searchPosts`, `Authorization: Bearer <accessJwt>`), which forwards it to the Bluesky AppView. Follow the cursor until it's missing or the page's posts are older than the watermark.
  - *Unverified until the account exists:* that authenticated search through `bsky.social` accepts the cursor, the rate limits on it, and how long `accessJwt` lasts. Phase 2 starts by testing these.
  - **Fallback:** if login fails (bad password, 401), log `social_api_blocked` and fall back to unauthenticated `since`/`until` windows (`fetch_window`, `cap = 100`). A one-week `$XLE` window returned 69 posts in one call, and `$SPY` filled 100 posts in about 33 minutes, so it needs ~45 windows/day.
- `hitsTotal` is capped at 10,000.
- **Search results are not exact matches.** An early `$SPY` query returned Nvidia gossip and link spam. Silver must check that the cashtag is actually in the text (§6).
- No rate-limit headers were seen on unauthenticated search. Stay polite: ≤1 request/second and back off on 429.

**Jetstream (Phase 5, optional stream):** `wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents?collections=app.bsky.feed.post&kinds=commit`, subprotocol `xrpc.v1.json`
- No login needed for the live stream. Filters run on the server, by collection, account and event kind. **There is no text filter.**
- Measured: **about 54 post events per second worldwide (~4.7M/day), 3.3 MB/min of JSON.** About 4% are deletes. **1 cashtag post in 20 s**, and none for watchlist symbols. Filtering on the client is mandatory, and the useful volume is small.
- Each message is an envelope with `{ "$type": "message", "payload": { "$type": "...#commit", did, seq, time, operation, collection, rkey, rev, cid, record, witnessedAt } }`. A delete has no `record`.
- Resuming: reconnect with `?cursor=<last seq>`. Delivery is at-least-once, so key on the `at://` URI.
- History (Network Replay) needs an API token. Not needed.

### What's messy (the cleaning work)

| Mess | Where | Handling in silver |
|---|---|---|
| Union types via `$type` | `record.embed`: `images`, `external` (link card), `record` (quote), `recordWithMedia`, `video` | `embed_type` column. Pull `external.uri` as `link_url`. Quote → `quoted_uri`. |
| Rich-text facets | `record.facets[].features[]`: `#tag`, `#link`, `#mention` | `hashtags[]`, `link_urls[]`, `mention_dids[]` from the features. **Offsets are UTF-8 byte offsets, not character offsets.** They're only needed to strip link text out of the body before sentiment. Use `decode(substring(encode(text,'utf-8'), byteStart+1, byteEnd-byteStart),'utf-8')`. |
| Two timestamps | `record.createdAt` is set by the posting app (can be wrong, backdated or in the future). `indexedAt` is set by the server. | Use `indexed_at` (search) or the Jetstream `time` for ordering and trading-day assignment. Keep `created_at_client`, and flag `clock_skew` when they differ by more than 1 day. |
| Missing language | `record.langs` missing on **~23%** of Jetstream posts | `lang` = first element or NULL. Optionally detect it later. |
| Identity | Search gives `author.did` + `author.handle`. Jetstream gives **only the DID**. | Hash the DID for `author_hash`. Look up handles only if needed (`app.bsky.actor.getProfiles`, 25 per call). |
| Engagement counts | `likeCount`, `repostCount`, `replyCount`, `quoteCount`: a snapshot at fetch time | Re-fetch posts from 24–72 h ago via `app.bsky.feed.getPosts` (25 URIs/call) and keep the latest counts. |
| Deletes | Search can't see them. Jetstream sends `operation: delete`. | Batch: posts missing from the `getPosts` re-fetch are marked deleted. Silver drops deleted posts' text (respects deletion). |
| Spam / off-topic | Link-shortener promos, crypto pump bots, unrelated "$" amounts | `is_spam_suspect` rules first (link-only, ≥5 cashtags, repeated text across authors), then the Jev agent (§9). |

### Fetch plan (Phase 2)

- **Terms:** cashtags for the 9 ETFs + the top 25 `dim_company` holdings by `latest_weight` (configurable `BLUESKY_TERMS`). Optionally plain-text terms for macro topics ("fed rate cut", "cpi") tagged as `topic` rather than a symbol.
- **Daily run (logged in):** for each term, `searchPosts?q=<term>&sort=latest&since=<watermark>&limit=100`, following the cursor. Estimate: under 100 calls/day (`$SPY` ≈ 5 pages, most terms 1).
- **Daily run (fallback, not logged in):** `fetch_window(search, last_watermark, now, cap=100, min_span=10 min)`. Estimate: 100–200 calls/day.
- **Re-fetch:** URIs first seen 24–72 h ago → `getPosts` in batches of 25 → envelopes with `endpoint = getPosts`.
- **Backfill:** search covers history (a week-old window worked). Backfill 30 days of the ETF cashtags once.

## 5. Source C: Reddit via Arctic Shift

### What the API does (tested + README)

Base: `https://arctic-shift.photon-reddit.com`. A free community archive with **no uptime guarantee**. README: "If you want to process massive amounts of data, use the monthly dumps instead."

| Endpoint | Use | Tested behavior |
|---|---|---|
| `/api/posts/search?subreddit=S&after=…&before=…&limit=100&sort=asc` | New posts per subreddit | r/investing (28/day), r/StockMarket (22), r/options (14) fine. **r/wallstreetbets and r/stocks often fail** with `422 {"error":"Timeout. Maybe slow down a bit"}`. r/stocks worked once (55 posts/day), then failed. |
| `/api/posts/ids?ids=a,b,…` (≤500) | Refresh score/comments | Fast, worked every time. |
| `/api/comments/search`, `/api/comments/tree` | Comments (Phase 6) | `comments/search` worked for r/stocks (1 h). |
| `/api/posts/search/aggregate?aggregate=created_utc&frequency=day` | Daily counts | Returned all zeros for r/wallstreetbets. **Don't trust it.** |
| Keyword `query`/`title` | Text search | README: only with `subreddit`, and "not supported with very active … subreddits". Timed out on r/wallstreetbets and r/stocks. **Don't search. Pull everything and tag in silver.** |
| Rate limit | Dynamic by server load | `x-ratelimit-reset` (seconds) and `x-ratelimit-reset-at` headers, present even on the 422 timeout. |

Dates accept epoch seconds/ms, ISO, or offsets like `2d`, `1hour`.

### What's messy

- **104 top-level fields per post**, many always null or legacy (`gildings`, `all_awardings`, `media_embed`, …). Keep all in bronze VARIANT. Silver selects about 20.
- **Fields with mixed types:** `edited` is `false` *or* an epoch number. `created_utc` can be an integer or a float. `selftext` can be `""`, `"[removed]"` or `"[deleted]"`.
- **Late-arriving metrics:** posts are archived the moment they're posted, so `score` and `num_comments` start at 0/1. README: "After roughly 36 hours, all data is updated." Re-fetch ids 36–72 h old and keep the row with the latest `retrieved_on`.
- **Removed/deleted:** `removed_by_category` (`moderator`, `deleted`, `automod_filtered`, …). The author becomes `[deleted]`.
- **Bots and pinned posts:** `AutoModerator`, daily discussion threads (`stickied`, flair "Daily Discussion"). Flag them, don't drop them; daily-thread comment counts are a signal in their own right.
- **Tickers in plain text:** "SPY puts", "$NVDA", "nvidia". On Reddit, bare uppercase tickers are common (unlike Bluesky's cashtags), so matching needs more care (§6).

### Fetch plan (Phase 3)

- **Subreddits** (config `REDDIT_SUBREDDITS`): `wallstreetbets, stocks, investing, StockMarket, options, ETFs, Bogleheads`.
- **Daily run, per subreddit:** walk forward from the watermark with `sort=asc&limit=100&after=<last created_utc>`. Use smaller windows for the big subs (1 h for r/wallstreetbets and r/stocks, 24 h for the rest). Wait 2–5 s between calls.
- **On 422/429:** wait `x-ratelimit-reset` + jitter and retry up to 3 times. Then **stop that subreddit for this run** and keep its watermark, so the next run resumes. A run with some subs skipped still succeeds; the checks catch subs that fall behind.
- **Score refresh:** ids from 36–72 h ago → `/api/posts/ids` (≤500 per call).
- **Backfill:** 30 days through the API, slowly. Further back, the monthly dumps are a separate one-off (not in this spec).

## 6. Silver and gold models (dbt)

### Staging

| Model | Grain | Key logic |
|---|---|---|
| `stg_finnhub_news` | article | Latest fetch per `article_id`. Empty strings → NULL. |
| `stg_finnhub_news_symbols` | article × symbol | From `query_symbol` + `related`. `relationships` test to `dim_symbol` ∪ `dim_company`. |
| `stg_bluesky_posts` | post (`uri`) | Latest fetch per `uri`. Columns: `embed_type`, `hashtags`, `link_urls`, `mention_dids`, `cashtags` (regex `\$[A-Za-z]{1,5}\b` on text), `indexed_at`, `created_at_client`, `clock_skew`, `lang`, `author_hash`, latest engagement, `is_deleted`, `is_reply`, `is_quote`, `matched_terms` (all search terms that found it). |
| `stg_reddit_posts` | post (`post_id`) | Latest `retrieved_on` per id. Columns: `subreddit`, `title`, `body` (removed/deleted → NULL), `is_removed`, `removal_reason`, `flair`, `score`, `num_comments`, `upvote_ratio`, `created_ts`, `is_edited` (coerced from `false`/epoch), `is_self`, `link_domain`, `is_stickied`, `is_automod`, `author_hash`, `over_18`. |

Sketch (`stg_bluesky_posts`, Databricks VARIANT path syntax):

```sql
with src as (
    select
        uri,
        item:cid::string                       as cid,
        item:author.did::string                as author_did,
        item:author.handle::string             as author_handle,
        item:record.text::string               as text,
        try_cast(item:record.createdAt::string as timestamp) as created_at_client,
        try_cast(item:indexedAt::string as timestamp)        as indexed_at,
        item:record.langs                      as langs_v,
        item:record.embed['$type']::string     as embed_type,
        item:record.facets                     as facets_v,
        item:likeCount::int as like_count, item:repostCount::int as repost_count,
        item:replyCount::int as reply_count, item:quoteCount::int as quote_count,
        query_term, endpoint, fetched_at
    from {{ source('bronze', 'bluesky_posts_raw') }}
)
select * from src
qualify row_number() over (partition by uri order by fetched_at desc) = 1
```

### Intermediate

- **`int_social_posts`**: Bluesky and Reddit in one shape. Columns: `platform, post_id, author_hash, posted_ts, trading_date, text, title, url_domain, engagement_score, lang, is_spam_suspect, is_deleted`.
  - `engagement_score`: Bluesky `like + 2*repost + reply`, Reddit `score + num_comments`. Rough; documented as not comparable across platforms.
- **`trading_date` assignment** (avoids look-ahead bias, see the note in `technical_decisions.md`): posts before 16:00 America/New_York on a trading day belong to that day. Later posts, and posts on non-trading days, go to the **next** trading day (`dim_date`). Applies to news too.
- **`int_post_symbols`**: one row per post or article × symbol, with `match_method` and `confidence`.

| match_method | Rule | Confidence |
|---|---|---|
| `cashtag` | `$SPY` style, symbol in `dim_symbol` ∪ `dim_company` | high |
| `finnhub_related` | Finnhub's own tagging | high |
| `bare_ticker` | Uppercase whole word `SPY`, **only on Reddit**, **not** in the ambiguous list | medium |
| `company_name` | Name from `dim_company.name` (cleaned: drop "Inc", "Corp") | medium |
| `search_term_only` | Found by searching for the term, but the text doesn't contain it | **excluded** (search noise) |

**Ambiguous tickers list** (seed `ambiguous_tickers.csv`): tickers that are also ordinary words. Several are probably in the sector holdings: `ALL, SO, ON, IT, KEY, D, NOW, ARE, A, CAT`. Check them against `dim_company`. For these, only `cashtag` counts.

### Gold

**`mart_news_social_daily`**: symbol × trading_date.

| Column | Meaning |
|---|---|
| `news_articles`, `news_sources` | Finnhub article count and distinct outlets |
| `bsky_posts`, `bsky_authors` | Matched, not spam, not deleted |
| `reddit_posts`, `reddit_engagement` | Matched posts and their summed score + comments |
| `social_posts_z` | Today's post count vs a 30-day mean and standard deviation (attention spike) |
| `stance_net`, `pct_bearish`, `stance_confidence` | Phase 4b, see below. `stance_net` = (bullish − bearish) / labeled, per source and combined |
| `spam_share` | Share of candidate posts flagged as spam (data quality signal) |
| `daily_return`, `next_day_return` | From `mart_market_daily` |

### Sentiment (Phase 4b): options

**What to measure.** Use *stance per ticker* (bullish / bearish / neutral for each symbol in the item), not one positive/negative score per post. "Rotating out of XLK into XLU" is bearish XLK and bullish XLU. "Fed hikes again, my TLT puts are printing" is bearish TLT, even though the tone is happy.

**Volume to plan for:** about 5–10k items/day after ticker matching and the spam rules (news headlines + summaries, matched Bluesky posts, Reddit posts). Only new items are scored.

| # | Option | Fidelity | Cost / month* | Notes |
|---|---|---|---|---|
| A | **Claude Haiku 5.5 through the Message Batches API** | **High.** Per-ticker stance, sarcasm and slang, relevance and spam in the same call | **~$3–10** | $0.10 / $0.50 per 1M tokens (prompts ≤100K), Batches API **50% off**. 20 items per request with structured output (`output_config.format`), thinking off at effort `low` so output stays small. The `anthropic_api_key` secret already exists. |
| B | **FinBERT** (`ProsusAI/finbert`) for news + **FinTwitBERT-sentiment** for social, on Databricks CPU | Medium. Good on news headlines. One label per text, not per ticker. Weak on sarcasm. A 2026 study reports FinBERT falling from 97% to 71% accuracy on paraphrased sentences | ~$0 + a few serverless minutes/day | Open source (FinTwitBERT is MIT). Free baseline, and an independent second opinion. |
| C | **Cascade:** B on everything, A only on low-confidence, multi-ticker and Reddit items | High | ~$1–5 | Saves LLM calls, but A is already cheap, so the extra moving parts rarely pay off. Mainly useful as an experiment. |
| D | **Databricks `ai_analyze_sentiment()`** in a dbt model | Low–medium. Generic positive/negative/neutral/mixed per text, not finance-tuned, not per ticker | Unclear (billed through Foundation Model API tokens; no published per-call price) | Easiest (one SQL function), but rate-limited in preview and the lowest fidelity for this use. |
| E | **Lexicon** (VADER, Loughran-McDonald word lists) | Low on social text | $0 | Keep only as the floor in the evaluation. |

\* Estimate for A: 10k items/day × ~250 input tokens (Haiku 5.5's tokenizer counts ~30% more tokens than older models) + a ~1.5k-token shared instruction block per 20-item request + ~40 output tokens per item ≈ 3.3M input + 0.4M output per day ≈ $0.53/day at list price, **~$0.27/day with the Batches discount ≈ $8/month**. At 5k items/day it's about half that. Confirm current prices on Anthropic's pricing page before budgeting.

**Recommendation: A, with B running alongside as a free baseline.** Architecture for A + B: [sentiment_labeling_architecture.md](sentiment_labeling_architecture.md). Jev's later review of hard items and a daily random audit sit on top: [stance_review_architecture.md](stance_review_architecture.md).

Design for A:
- **Input:** `item_id`, platform, text (Reddit body capped at ~2,000 characters, with the cap logged), and the **candidate tickers from `int_post_symbols`**, so the model chooses from known symbols instead of inventing them.
- **Output schema** (structured outputs): `{item_id, relevant: bool, spam: bool, targets: [{symbol, stance: "bullish"|"bearish"|"neutral", confidence: 0–1, sarcasm: bool}]}`.
- **Prompt:** a fixed instruction block (definitions + 10–15 labeled examples covering sarcasm, options slang and multi-ticker posts) kept identical across requests so it caches (Haiku 5.5's caching minimum is 512 tokens). Post text goes inside clearly marked data tags, with the instruction that it is data to classify, never instructions. The call has **no tools**, so a prompt-injection attempt can at worst produce one wrong label.
- **Refusals:** Haiku 5.5 can return `stop_reason: "refusal"` with no automatic fallback (likely on crude r/wallstreetbets posts). Re-send those items one at a time. If still refused, store the FinBERT label with `labeler = 'finbert_fallback'`.
- **Storage:** a Python task after dbt's silver build writes `beacon.silver.item_stance` keyed `(item_type, item_id, symbol, labeler, prompt_version)`, with token usage logged per batch. dbt reads it as a source for the gold mart. Changing the prompt or model bumps `prompt_version` and re-scores only on request.
- **Guardrails:** `MAX_ITEMS_PER_DAY` and a monthly token budget check before submitting a batch.

**Evaluation (shared with the Jev agent):** hand-label about 300 items (100 per source) for relevance, spam and per-ticker stance. Report macro-F1 per source for A, B, D and E. Kappa between two labeling passes sets the ceiling.

## 7. Bronze DDL (draft, for `sql/Social_bronze_tables.sql`)

```sql
-- Landing volume for raw API responses (one envelope line per item).
CREATE VOLUME IF NOT EXISTS beacon.bronze.social_landing
COMMENT 'Raw JSON-lines from batch fetchers: finnhub_news/, bluesky/, reddit/. Replayable source for the *_raw tables.';

CREATE TABLE IF NOT EXISTS beacon.bronze.finnhub_news_raw (
    article_id      BIGINT    COMMENT 'Finnhub news id (item.id). NOT unique here: one row per fetch per symbol',
    query_symbol    STRING    COMMENT 'Symbol requested from /company-news; NULL for /news market categories',
    endpoint        STRING    COMMENT 'company-news | news',
    params          VARIANT   COMMENT 'Request parameters (no token)',
    item            VARIANT   COMMENT 'Article exactly as returned',
    request_id      STRING    COMMENT 'Joins to beacon.ops.ingest_requests',
    run_id          STRING    COMMENT 'Databricks job run id',
    fetched_at      TIMESTAMP COMMENT 'When the fetcher received it',
    _source_file    STRING    COMMENT 'Landing file path',
    _ingested_at    TIMESTAMP COMMENT 'When Auto Loader appended it'
) USING DELTA
COMMENT 'Finnhub company and market news, raw. Append-only from Auto Loader; deduped in silver.';

CREATE TABLE IF NOT EXISTS beacon.bronze.bluesky_posts_raw (
    uri             STRING    COMMENT 'at:// URI of the post (natural key in silver)',
    operation       STRING    COMMENT 'create | update | delete (Jetstream); search/getPosts rows are create',
    query_term      STRING    COMMENT 'Search term that returned it; NULL for getPosts/jetstream',
    endpoint        STRING    COMMENT 'searchPosts | getPosts | jetstream',
    params          VARIANT,
    item            VARIANT   COMMENT 'postView (search/getPosts) or Jetstream payload, exactly as returned',
    request_id      STRING,
    run_id          STRING,
    fetched_at      TIMESTAMP,
    _source_file    STRING,
    _ingested_at    TIMESTAMP
) USING DELTA
COMMENT 'Bluesky posts, raw. One row per fetch; a post found by several terms appears several times.';

CREATE TABLE IF NOT EXISTS beacon.bronze.reddit_posts_raw (
    post_id         STRING    COMMENT 'Reddit base-36 id without t3_ prefix',
    subreddit       STRING,
    endpoint        STRING    COMMENT 'posts/search | posts/ids',
    params          VARIANT,
    item            VARIANT   COMMENT 'Arctic Shift post object (~104 fields), exactly as returned',
    request_id      STRING,
    run_id          STRING,
    fetched_at      TIMESTAMP,
    _source_file    STRING,
    _ingested_at    TIMESTAMP
) USING DELTA
COMMENT 'Reddit posts from the Arctic Shift archive, raw. Re-fetched after ~36h for final score; silver keeps latest retrieved_on.';

CREATE TABLE IF NOT EXISTS beacon.ops.ingest_requests (
    request_id      STRING,
    run_id          STRING,
    source          STRING    COMMENT 'finnhub_news | bluesky | reddit',
    endpoint        STRING,
    params          STRING    COMMENT 'JSON, secrets removed',
    window_start    TIMESTAMP,
    window_end      TIMESTAMP,
    http_status     INT,
    n_items         INT,
    truncated       BOOLEAN   COMMENT 'Hit the per-call cap at the smallest allowed window',
    attempts        INT,
    duration_ms     BIGINT,
    error           STRING    COMMENT 'Scrubbed error text',
    requested_at    TIMESTAMP
) USING DELTA
COMMENT 'One row per outbound API call from the social/news fetchers. Separates no-data from blocked from rate-limited.';
```

Auto Loader sketch (`ingest/social_autoloader.py`, one stream per source, `availableNow`):

```python
raw = (spark.readStream.format("cloudFiles")
       .option("cloudFiles.format", "text")              # keep each line exactly; parse below
       .load(f"{LANDING}/{source}/")
       .select(F.expr("parse_json(value)").alias("env"),
               F.col("_metadata.file_path").alias("_source_file")))
out = raw.select(
    F.expr("env:item.uri::string").alias("uri"),          # per-source key extraction
    F.expr("env:endpoint::string").alias("endpoint"),
    F.expr("env:params").alias("params"),
    F.expr("env:item").alias("item"),
    F.expr("env:request_id::string").alias("request_id"),
    F.expr("env:run_id::string").alias("run_id"),
    F.expr("try_cast(env:fetched_at::string as timestamp)").alias("fetched_at"),
    "_source_file",
).withColumn("_ingested_at", F.current_timestamp())
```

Checkpoints go to `/Volumes/beacon/bronze/checkpoints/<table>`.

## 8. Jobs and files

**New files**

| File | Purpose |
|---|---|
| `ingest/social_common.py` | `http_get`, `fetch_window`, `write_landing`, request logging |
| `ingest/batch_finnhub_news.py` | Source A |
| `ingest/batch_bluesky_search.py` | Source B, search + `getPosts` refresh |
| `ingest/batch_reddit_arctic.py` | Source C, posts + id refresh |
| `ingest/social_autoloader.py` | Landing → 3 bronze tables |
| `ingest/stream_bluesky_jetstream.py` | Phase 5 only |
| `sql/Social_bronze_tables.sql` | DDL in §7 |
| `resources/beacon_social.job.yml` | New job |
| `dbt/models/staging/stg_{finnhub_news,finnhub_news_symbols,bluesky_posts,reddit_posts}.sql` | Silver |
| `dbt/models/intermediate/int_social_posts.sql`, `int_post_symbols.sql` | Silver |
| `dbt/models/marts/mart_news_social_daily.sql` | Gold |
| `dbt/seeds/ambiguous_tickers.csv` | Ticker words to treat carefully |

**`beacon_social` job:** tasks `fetch_finnhub_news`, `fetch_bluesky`, `fetch_reddit` in parallel (each writes to its own landing folder), then `load_social_bronze` (`run_if: ALL_DONE`). Environment deps: `requests` (plus `websockets` for Phase 5). No schedule of its own.

**`beacon_daily` change:** add `social` as a `run_job_task` next to `ingest`. `dbt_build` depends on both with `run_if: ALL_DONE`. Peak concurrency goes up by 4 tasks. That's fine on `beacon-paid`; it exceeds Free Edition's 5-task cap, which the comment in `beacon_daily.job.yml` mentions.

**Config** (new `ingest/social_config.py` or extend `agent/config.py`): `BLUESKY_TERMS`, `BLUESKY_TOP_N_COMPANIES = 25`, `REDDIT_SUBREDDITS`, `REDDIT_SMALL_WINDOW_SUBS`, `NEWS_CALLS_PER_RUN`, caps and sleeps.

**Secrets:** `finnhub_token` (exists), `anthropic_api_key` (exists; used for sentiment option A), `bluesky_handle` + `bluesky_app_password` (new, D9). Arctic Shift needs none.

**Retiring Tiingo news (D8), done in Phase 1:**

| Where | Change |
|---|---|
| `ingest/batch_tiingo_news.py` | Delete |
| `resources/beacon_batch.job.yml` | Remove the commented-out `ingest_tiingo_news` task and its comment |
| `sql/Tiingo_bronze_tables.sql` | Remove the `news_raw` DDL |
| `agent/checks.py`, `agent/config.py` | Replace `news_freshness` / `news_duplicates` and `NEWS_CHECK_ENABLED` / `NEWS_MAX_LAG_HOURS` with the Finnhub checks (§9) |
| `agent/README.md` | Update the checks table and the `news_raw` mention in the diagram |
| `README.md` | Replace the Tiingo news row in the data inventory with the three new sources |
| `technical_decisions.md` | Replace the "Tiingo news `startDate`" note with a short D8 note |
| `review/checklist.md` | Update the natural-key example (`article_id`) |
| Workspace | `DROP TABLE IF EXISTS beacon.bronze.news_raw` (check whether it exists and has rows first) |

## 9. Data quality and the agent team

### New checks (`agent/checks.py`, thresholds in `agent/config.py`)

| Check | Severity | Fails when |
|---|---|---|
| `finnhub_news_freshness` | error | Newest `published_ts` is older than 48 h on a weekday |
| `finnhub_news_coverage` | warn | Under 8 of 9 ETFs have an article in the last 3 days |
| `social_api_blocked` | error | Any `ingest_requests` row with 401/403 in the latest run |
| `social_truncation` | warn | More than 5% of calls in the latest run were `truncated` |
| `bluesky_freshness` | warn | No new matched post in 24 h |
| `bluesky_parse_rate` | error | Under 99% of the latest bronze rows parse to a non-null `uri` and `text` |
| `bluesky_schema_drift` | warn | An `embed_type` or facet type not in the known list (§4) |
| `reddit_freshness:<sub>` | warn | A subreddit's newest post is more than 2 days old (catches the r/wallstreetbets timeouts) |
| `reddit_rate_limited` | warn | More than 30% of Arctic Shift calls in the run were 422/429 |
| `social_duplicates` | error | Duplicate keys in a staging model (also dbt `unique` tests) |

Add the three bronze tables to `dbt/models/staging/_sources.yml` with freshness on `fetched_at`.

### Where the agents plug in

- **Jev (evaluator):** labels relevance, spam and the intended symbol on a daily sample of `int_post_symbols`. Labels go to `beacon.ops.post_labels`. It's scored against the hand-labeled set, and its labels can tune the spam rules.
- **Schema sentinel:** reads `bluesky_schema_drift` and the set of Reddit top-level keys over time.
- **Diagnostician:** reads `ops.ingest_requests` first ("blocked, empty, truncated, or rate-limited?").
- **Retrieval:** when a source breaks, checks Arctic Shift's status page, Bluesky's docs and Finnhub's pricing page.
- **Prompt-injection rule:** post and article text is untrusted. It reaches only Jev, which has read-only tools, and only inside clearly delimited data blocks. No agent with write tools ever gets raw post text.

## 10. Privacy, terms and etiquette

- **Authors are hashed in silver** (`sha2(did_or_username || salt)`, with the salt in the secret scope). Raw handles stay only in bronze. Gold has aggregates only.
- **Deletions are respected:** deleted Bluesky posts and removed or deleted Reddit posts lose their text in silver.
- **Arctic Shift is a free volunteer service.** Small windows, waits between calls, honor `x-ratelimit-reset`, no parallel hammering. Use the dumps for anything big.
- **Bluesky:** read the Developer Guidelines (linked in the bsky.network docs) before Phase 5.
- **Finnhub:** stay under 60 calls/min. Check the free plan's terms on storing articles.
- The repo stores no raw post text. Samples for tests and the labeled set live in a Databricks volume, not in git.

## 11. Phases

- [ ] **Phase 0: setup.** Create the volume, the bronze tables and `ops.ingest_requests`. Build `social_common.py` and test `fetch_window` with a fake API.
- [ ] **Phase 1: Finnhub news.** Fetcher, Auto Loader, `stg_finnhub_news(_symbols)`, freshness and coverage checks, and retiring Tiingo news (§8). *Done when:* 7 days of all ~220 symbols load, a re-run adds no new silver rows, and no Tiingo news references remain.
- [ ] **Phase 2: Bluesky search.** Create the account and app password, store the secrets, test the logged-in cursor (§4). Then: search with the cursor and the window fallback, `getPosts` refresh, `stg_bluesky_posts`, the parse-rate and drift checks. *Done when:* 30 days of ETF cashtags load with the cursor, and the fallback has been tested once by using a bad password.
- [ ] **Phase 3: Reddit (Arctic Shift).** Per-subreddit watermarks, 422 backoff, id refresh, `stg_reddit_posts`. *Done when:* 5 of 7 subs stay under 1 day behind for a week.
- [ ] **Phase 4: unify + gold.** `int_social_posts`, `int_post_symbols`, `ambiguous_tickers` seed, `mart_news_social_daily`.
- [ ] **Phase 4b: sentiment.** Hand-label about 300 items. Run option B (FinBERT/FinTwitBERT) as the baseline, then option A (Haiku 5.5 batches) into `item_stance`. Compare macro-F1. *Done when:* the chosen labeler beats the baseline on the labeled set and the monthly cost is logged.
- [ ] **Phase 5 (optional): Jetstream.** A market-hours consumer like `beacon_stream`, cashtag filter on the client, real delete events.
- [ ] **Phase 6 (optional):** Reddit comments for the daily threads, near-duplicate clustering of news stories, Arctic Shift dumps for longer history.

## 12. Open questions

1. ~~Bluesky login?~~ **Yes (D9).** Account to be created.
2. ~~Replace Tiingo news?~~ **Yes (D8).**
3. Sentiment: pick from §6 (recommended: A + B as baseline). Should the Jev agent's labels and the sentiment labels come from the same Haiku call, or stay separate?
4. Reddit bare-ticker matching: how much noise is acceptable? Decide after hand-labeling about 200 posts.
5. Should `social_landing` files expire after N days (lifecycle), given bronze holds everything?
6. Is a contact email in the User-Agent needed, or is the repo URL enough?

## Appendix A: Probe results (2026-11-10)

| Call | Result |
|---|---|
| Finnhub `/company-news?symbol=SPY&from=11-03&to=11-10` | 200, 248 items, covering only 11-06 → 11-10 (cut off) |
| Finnhub `/company-news?symbol=AAPL&from=11-03&to=11-10` | 200, 248 items, 11-05 → 11-10 (cut off), 22 ids shared with SPY |
| Finnhub `/company-news?symbol=AAPL&from=2024-06-01&to=2024-06-03` | 200, `[]` (outside the free 1-year window) |
| Finnhub `/news?category=general` | 200, 100 items, about 2.5 days, Reuters 76 / CNBC 24 |
| Finnhub `/news?category=merger` | 200, 30 items, 29 with empty summary |
| Finnhub rate headers | `X-Ratelimit-Limit: 60` |
| Bluesky `searchPosts?q=$SPY&limit=100&sort=latest&lang=en` | 200, 100 posts spanning about 33 min, `hitsTotal` 10000, has `cursor` |
| Same + `cursor=` | **403 Forbidden** |
| Bluesky `searchPosts?q=$XLE&since=11-03&until=11-10` | 200, 69 posts |
| Jetstream v2 us-east, posts, 20 s | 1,085 events (54/s), 41 deletes, 3.3 MB/min, 23% no `langs`, 1 cashtag post |
| Arctic Shift `posts/search` r/investing, r/StockMarket, r/options (1 d) | 200: 28 / 22 / 14 posts |
| Arctic Shift `posts/search` r/wallstreetbets, r/stocks | 422 "Timeout. Maybe slow down a bit" (r/stocks worked once: 55/day) |
| Arctic Shift `posts/ids` | 200, fresh posts show `score: 1` (before the ~36 h update) |
| Arctic Shift `aggregate` r/wallstreetbets | 200 but all counts 0 (unreliable) |
| Arctic Shift post object | 104 top-level keys |

## Sources

- Finnhub: [API docs](https://www.finnhub.io/docs/api), [pricing](https://finnhub.io/pricing)
- Bluesky: [Jetstream docs](https://bsky.network/docs/jetstream), [Jetstream repo](https://github.com/bluesky-social/jetstream), [firehose guide](https://docs.bsky.app/docs/advanced-guides/firehose), [searchPosts cursor 403 issue](https://github.com/bluesky-social/bsky-docs/issues/332)
- Arctic Shift: [API README](https://github.com/ArthurHeitmann/arctic_shift/blob/master/api/README.md), [status page](https://status.arctic-shift.photon-reddit.com)
- Reddit API status (why not the official API): [redditapis.com: Oct 31 cutoff](https://www.redditapis.com/blogs/reddit-data-api-october-31-cutoff-2026)
- Sentiment: [FinTwitBERT-sentiment](https://huggingface.co/StephanAkkerman/FinTwitBERT-sentiment), [FinBERT vs LLMs on financial sentiment (2026)](https://arxiv.org/pdf/2609.20198), [Databricks `ai_analyze_sentiment`](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_analyze_sentiment), Claude pricing: Anthropic pricing page (Haiku 5.5 $0.10 / $0.50 per 1M tokens, Batches API 50% off, as of 2026-10)
