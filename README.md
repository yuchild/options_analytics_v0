# Options analytics v2 — staged upgrade

Keep the original opt schema and scripts unchanged. The new opt_v2 schema starts empty; the 3,635 holiday test rows remain in opt. Apply sql/migrate_v2.sql to the existing database. Use scripts/collect_v2.py --symbols AAPL --test for validation. Test observations are excluded from production views. Run scripts/run_v2.sh for intraday or scripts/run_v2.sh --daily after market close. Do not enable cron until tests pass.

Configuration: existing .env is retained. Optional V2_PRIORITY (space-separated symbols), V2_EXPIRATIONS (default 3). WORKERS and REQUEST_DELAY remain unchanged. Intraday batches include priority symbols plus one of twelve disjoint slices of the remaining universe, assigned by clock minute. Full clock hours target complete coverage; opening/closing partial hours do not guarantee it. Daily mode requests all expirations after close with a four-hour soft deadline. Quotes are observations, not synchronized closing prices. A single flock prevents overlap when using the wrapper. Failed slots are logged but not automatically retried; daily runs are unique by New York session date. No hard network deadline or cross-process pacing beyond the wrapper. No production SLA established.

After validation, candidate cron entries (Pacific local time, confirm calendar and timezone):

    */5 6-12 * * 1-5 /absolute/repo/scripts/run_v2.sh
    5 13 * * 1-5 /absolute/repo/scripts/run_v2.sh --daily

Calendar checks suppress holidays and out-of-session intraday calls. Early-close daily collection waits until 13:05 Pacific under this candidate schedule. Do not run legacy cron concurrently. No automatic deletion.

Portability: preserve git repository, private .env separately, requirements and pg_dump -Fc of options_analytics_v0 and stock_analytics_v0. Restore into PostgreSQL with pg_restore and recreate local roles/venv. The original archive script exports only opt; v2 archive and Spark integration are pending, so do not purge either schema. Use PostgreSQL backups until normalized Parquet export is validated.
