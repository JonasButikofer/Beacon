# Incident: job compute blocked on Free Edition (2026-10-16)

All jobs failed to start on 10-16: the workspace hit Free Edition's compute quota and job compute was
blocked. beacon_stream and beacon_quotes_loader (intraday Finnhub websocket + Auto Loader, market hours
every weekday) were using about 75% of the quota.

Fix (87a8619, 3cd3340): paused beacon_stream and beacon_quotes_loader, made their schedule a deploy-time
variable `intraday_schedule` (default PAUSED, turn on with `--var intraday_schedule=UNPAUSED`), ran
beacon_daily on weekdays only, and set `QUOTES_CHECK_ENABLED = False` in agent/config.py so the
`quotes_last_session` check doesn't fail every day while the stream is off.

Not a code bug: an infrastructure / quota limit. Moved to a paid workspace on 10-26.
