# Postmortem: macro_freshness failing on GDP

**Date:** 2026-10-26 · **Severity:** low (no bad data, false alarm) · **Fixed in:** 6a3b744

## What happened
The `macro_freshness` check in `beacon_quality` started failing with
`Stale (days behind, limit): {'GDP': (208, 200)}`. The diagnose task flagged it as an
error-severity failure, so the job failed and emailed me. Every other FRED series was current.

## Root cause
The limit was wrong, not the data. FRED dates GDP to the first day of the quarter, and BEA's
first print comes out about 30 days after the quarter ends, so the newest GDP row is already
~120 days old on the day it lands. It then stays the newest row until the next quarter's print,
~211 days after its obs_date. A 200-day limit fails for ~11 days before every release.

## Fix
Raised `FRED_MAX_LAG_DAYS["GDP"]` in `agent/config.py` from 200 to 230 (211 plus ~3 weeks for a
late BEA release) and rewrote the comment above it so the reasoning is next to the number.
Checked `beacon.bronze.macro_raw`: latest GDP obs_date was 2026-04-01, as expected.

## Prevention
Freshness limits for quarterly series need to be set from the release calendar, not copied
from the monthly series (100 days).
