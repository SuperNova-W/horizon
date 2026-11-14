# Horizon operations

## Monitoring and safe reruns (T7.2)

Source assets that call Gitea, Authentik, or People Portal use three retries, starting at
30 seconds with exponential backoff. There is currently no Claude source asset in this
branch; future Claude network assets must use the same Dagster `RetryPolicy`.
`horizon_run_failure_sensor` formats failed runs with job, failed step, first error line,
run URL, and repository when tagged. Set `HORIZON_SLACK_WEBHOOK_URL` to enable delivery;
messages redact likely credentials, URLs with embedded credentials, and email addresses.
The project gate adapter accepts a failed-state writer and a logical failure alert
callback, for project or ranking status failures without a failed Dagster step. Local
contract fixtures exercise both callbacks. The real project/ranking run tables and
publishers are absent from this branch, so there is no production logical-status poller
to register yet. Tests inject a stub webhook only.

The project publication gate evaluates source timestamps against the supplied `as_of`:
projects, pull requests, survey answers and SOW documents must be present, complete and
no older than eight days. Exactly eight days old is accepted; future timestamps fail.
Every repository in the complete project manifest needs a complete `pipeline_runs` row
within the same window. An empty pull-request collection is valid only when its fetch
manifest is complete. The survey contract is `survey_rounds` joined to
`survey_answers` by `round_id` and filtered by round season; SOW freshness is from
`sow_documents` by project and season. Neither contract is implemented in this branch,
so their fixture adapters report unavailable/missing instead of treating no rows as a
successful fetch. There is no production `project_runs` table/publisher yet; local tests
use explicitly named T3.4/T5.3/T4.1 contract fixtures and do not count as real publication.
On gate failure, persist status `failed` and a reason in the eventual project-run
contract; consumers must retain the previous good published snapshot.

For a historical ranking/project recomputation, start a new Dagster run with the same
source config and an explicit `as_of` in run config. The new Dagster run ID keeps the
result separate; completed historical runs are untouched. To re-run one repository,
launch `blame_ownership` with `ops.gitea_repository.config.org` and `.repo`; this writes
a new repository run and does not reconstruct an arbitrary historical roster, PR set,
or force-push state from today's latest-state source tables. A past `as_of` therefore
does not imply that current source data represents the past.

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
