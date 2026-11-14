# Horizon operations

## T2.5 blame line retention

`blame_commit_summary` is retained for every run. `blame_records` is retained for the newest
`HORIZON_BLAME_LINE_RETENTION_RUNS` newest complete runs per repository (default `1`). A run
without a summary is never pruned and does not qualify as a prune candidate. Incomplete runs are
never pruned. The `prune_blame_lines`
step runs after the completion manifest commits, in its own transaction; a prune failure does
not turn a completed run back into an incomplete run.

The first prune only marks old line rows as free space; ordinary Postgres vacuum can reuse that
space internally, but the database file does not shrink. To return space to Supabase, run
`VACUUM (FULL) horizon_gt_features.blame_records` once from the SQL editor at a quiet time.
`VACUUM FULL` locks the table while it runs. Do not run it as part of the weekly pipeline.

Before enabling the first prune on a database with historical complete runs, apply the additive
schema and run Dagster job `backfill_blame_commit_summary`. It only inserts missing summaries;
running it again is safe. Verify the job succeeded before allowing retention to remove old lines.

To exercise the actual source-to-prune blame graph offline, run `./nx run horizon-dag:fixture-t25`
with `HORIZON_TEST_DATABASE_URL` pointing to a loopback-only throwaway Postgres. It creates a
temporary local Git repository, injects synthetic Gitea and Authentik responses, and checks the
run manifest, summary conservation, and asset checks. With `DAGSTER_HOME` set, the fixture uses
the persistent Dagster instance so the run is available in the Dagster UI history.
