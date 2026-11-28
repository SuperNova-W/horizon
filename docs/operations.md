# Horizon operations

## Monitoring and safe reruns (T7.2)

Source assets that call Gitea, Authentik, or People Portal use three retries, starting at
30 seconds with exponential backoff. There is currently no Claude source asset in this
branch; future Claude network assets must use the same Dagster `RetryPolicy`.
`horizon_run_failure_sensor` formats failed runs with job, failed step, a safe
exception category, run URL, and repository when tagged. It reads step-failure records
from the failed Dagster run. Set `HORIZON_SLACK_WEBHOOK_URL` to enable delivery; message
context is allowlisted and exception details are discarded. The registered
`horizon_logical_failure_sensor` polls the exact `horizon_projects.project_runs` and
`horizon_ranking.ranking_runs` contracts when present, alerting for logical failed states
even if Dagster reports success. Missing contracts are reported as unavailable, and the
cursor prevents duplicate alerts. Tests use explicitly named local contract fixtures and
a stub webhook only.

The source checks and gate compare timestamps to a timezone-aware `horizon/as_of` Dagster
run tag (or the gate adapter's explicit argument). There is no project-level historical
run config yet. Sources must be complete and no older than eight days; exactly eight
days is accepted and future timestamps fail. Every active project's expected repository
needs a complete fresh `pipeline_runs` row. An empty pull-request collection is valid
when its per-repository fetch totals prove a complete fetch. Survey freshness uses
`survey_rounds` joined to `survey_answers` by `round_id` and filtered by round season;
a fresh round proves a successful export even when it has zero answers. SOW freshness
uses the season export in `sow_documents`; a project with no SOW is valid when the export
has fresh documents for other projects. A completely empty SOW batch has no fetch
manifest contract yet, so it is reported unavailable instead of inferred as a successful
empty export. The registered checks surface missing future source contracts explicitly.

The database gate adapter reads the exact contracts when available and atomically marks
an existing `project_runs` row failed on missing or stale inputs. It never marks a run
successful or updates a publication pointer; on failure consumers must retain the last
good published snapshot. Project/scoring publishers are outside this branch. Local tests
use exact-named T3.4/T5.3/T4.1 fixtures only; these do not represent production tables or
published outputs.

For a historical ranking/project recomputation, start a new Dagster run with a new run
ID and set the `horizon/as_of` tag to a timezone-aware instant. The new run ID keeps the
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

This feature delivery does not authorize pruning live data or running `VACUUM`/`VACUUM FULL`
against a live database. Do not perform live retention cleanup or compaction as part of this
delivery.

Before enabling the first prune on a database with historical complete runs, apply the additive
schema and run Dagster job `backfill_blame_commit_summary`. It only inserts missing summaries;
running it again is safe. Verify the job succeeded before allowing retention to remove old lines.

To exercise the actual source-to-prune blame graph offline, run `./nx run horizon-dag:fixture-t25`
with `HORIZON_TEST_DATABASE_URL` pointing to a loopback-only throwaway Postgres. It creates a
temporary local Git repository, injects synthetic Gitea and Authentik responses, and checks the
run manifest, summary conservation, and asset checks. With `DAGSTER_HOME` set, the fixture uses
the persistent Dagster instance so the run is available in the Dagster UI history.


## T2.6 commit history

`git_commits` and `git_commit_coauthors` hold the latest observed default-branch state per
organization/repository/commit. Re-run `blame_ownership` for a repository after a force-push;
the write transaction marks commits no longer reachable from the current default branch as
`on_default_branch = false`, refreshes current commit fields, and replaces co-author rows for
commits seen in that run. Re-running the same snapshot is idempotent. `member_commit_activity`
combines those active default-branch commits with commits retained from PR-linked commit messages.

This is current-state storage, not historical reconstruction: a later run does not preserve the
old default-branch roster or make it possible to answer what `on_default_branch` was on an earlier
`as_of` date. Do not backdate this data as though it were a historical snapshot. Missing or
ambiguous identity matches remain NULL; a resolved member with no surviving code gets genuine
zero metrics from downstream calculations. The local acceptance runner is
`./nx run horizon-dag:fixture-t26` with `HORIZON_TEST_DATABASE_URL` set to a disposable local
Postgres database; it uses only temporary Git data and synthetic clients.

## T7.3 weekly orchestration (non-hosting scope)

`weekly_sources_schedule` targets `weekly_sources` every Sunday at 23:59 in
`America/New_York`. Each scheduled run is tagged with its New York ISO week and configured
season. `weekly_repository_fanout_sensor` emits per-repository `blame_ownership` RunRequests
after a successful tagged source run. It counts queued, not-started, starting and running
repository runs, plus cursor reservations not yet persisted by Dagster, and allows at most four
active requests. A new source-run ID permits an explicit weekly source rerun while preserving
normal cycle deduplication.

`weekly_projects_sensor` waits for active selected-repository runs even when older fresh data
exists. Once all current-cycle repository runs are terminal (including failures), or genuinely
absent repository evidence has an independently fresh complete pipeline manifest, it can target
the future T5 project job. `weekly_ranking_sensor` accepts either a T5 success or failure and
uses the configured season's prior `horizon_api.publications` project pointer as fallback. These
sensors currently report an explicit unavailable `SkipReason` in production because the T5 and
T4 publishing assets/jobs have not landed. Contract-only fixture jobs prove their dispatch and
fallback interfaces; they do not publish data. The complete-pipeline acceptance gate remains
open.

`horizon_weekly` is the reviewable shared graph of currently registered assets. It is manually
runnable and repository assets require explicit `org` and `repo` configuration; it does not
claim to fan out across every project in a single run. To exercise this actual graph offline,
run `./nx run horizon-dag:fixture-t73` with `HORIZON_TEST_DATABASE_URL` set to loopback-only
throwaway Postgres. The fixture creates a temporary Git repository and synthetic People Portal,
Authentik, and Gitea payloads, then verifies that real source and per-repository database assets
write complete manifests. Survey, project, and ranking publications remain outside its scope.
Container and hosting packaging are excluded from this feature delivery.

The first prune only marks old line rows as free space; ordinary Postgres vacuum can reuse that
space internally, but the database file does not shrink. To return space to Supabase, run
`VACUUM (FULL) horizon_gt_features.blame_records` once from the SQL editor at a quiet time.
`VACUUM FULL` locks the table while it runs. Do not run it as part of the weekly pipeline.
