# Scheduled Horizon pipeline

The `Horizon pipeline` GitHub Actions workflow refreshes the complete club pipeline at **11:59 p.m.
America/New_York every four calendar days**, starting **December 7, 2026**. The first dates are
December 7, 11, 15, 19, 23, 27, 31 and January 4. The local time stays the same through daylight
saving changes. GitHub can delay scheduled jobs.

GitHub checks the calendar daily; `pipeline/automation_schedule.py` runs the expensive pipeline
only on the four-day dates. A day-of-month expression such as `*/4` would restart its interval
each month. Jobs delivered just after midnight still use the preceding 11:59 p.m. tick.

The workflow needs to be merged into the repository's default branch to receive scheduled events.
Only code on GitHub is executed: local uncommitted changes are not included. Disable the older
`weekly_sources_schedule` in any separately running Dagster daemon to avoid duplicate schedules.

## Two-stage execution

The scheduled workflow now has a hard boundary between source collection and analysis.

- **Pool (`--pool`)** receives the database, Authentik, roster source and Gitea settings. It captures
  the season roster, repositories, PRs/reviews/activity, SOW metadata and files, and repository blame
  evidence. It makes no model calls. A pool is eligible for analysis only after every repository's
  completeness check passes and a complete pool marker is committed.
- **Signals (`--signals`)** is a separate job that receives only the database and LLM settings. It
  reads the persisted pool, performs SOW breakdown, PR matching, findings, metrics and ranking
  explanations, then publishes project and ranking results. Its preflight rejects any configured
  Authentik, Gitea or People Portal URL/token, and its resource map contains local guards in place
  of those clients. It selects an unconsumed complete pool for the configured season no older than
  `HORIZON_POOL_MAX_AGE_HOURS` (default 24).

The Actions dispatch modes are `check`, `pool`, `signals` and `run`. `signals` can be dispatched by
itself to retry analysis against a pool without contacting the source servers. `run` and scheduled
events run pool followed by signals. A complete pool is consumed once; a failed signals attempt can
be retried against that same pool. The jobs remain serialized by workflow concurrency.

Pool preflight reports an unhealthy upstream with exit code `78`. The pool step converts only that
code to a successful job with output `skipped=true`; the signals condition checks that output and
does not run after the skipped pool. Other pool errors keep a failing job.

## Repository configuration

In **Settings → Secrets and variables → Actions**, configure these repository secrets:

| Secret | Purpose |
|---|---|
| `HORIZON_DATABASE_URL` | Reachable Horizon Postgres connection with the existing pipeline write permissions |
| `HORIZON_GITEA_API_TOKEN` | Pool job: read Gitea API and clone repositories over HTTPS |
| `HORIZON_AUTHENTIK_API_TOKEN` | Pool job: read the full onboarded identity roster used by repository blame |
| `HORIZON_PEOPLEPORTAL_SERVICE_TOKEN` | Pool job only, required when `HORIZON_ROSTER_SOURCE=peopleportal` |
| `GEMINI_API_KEY` | Signals job: model calls when `HORIZON_LLM_PROVIDER=gemini` (default) |
| `ANTHROPIC_API_KEY` | Signals job: model calls when `HORIZON_LLM_PROVIDER=anthropic` |

Configure these repository variables:

| Variable | Default / purpose |
|---|---|
| `HORIZON_GITEA_URL` | Required Gitea origin |
| `HORIZON_AUTHENTIK_URL` | Required Authentik origin |
| `HORIZON_ROSTER_SOURCE` | `authentik` by default; set to `peopleportal` to use People Portal exports |
| `HORIZON_PEOPLEPORTAL_BASE_URL` | Required only when `HORIZON_ROSTER_SOURCE=peopleportal` |
| `HORIZON_SOW_DOWNLOAD_HOSTS` | Additional allowed SOW download hosts, if needed |
| `HORIZON_SEASON_TYPE` | `FALL` |
| `HORIZON_SEASON_YEAR` | `2026`; update the season variables for the next semester |
| `HORIZON_LLM_PROVIDER` | `gemini` |
| `HORIZON_GEMINI_MODEL` | `gemini-3.8-flash` |
| `HORIZON_GEMINI_FALLBACK_MODELS` | `gemini-3.5-flash-lite` |
| `HORIZON_ANTHROPIC_MODEL` | `claude-sonnet-5-5` |
| `HORIZON_POOL_MAX_AGE_HOURS` | `24`; maximum age of a complete pool accepted by signals |

Both modes require Authentik credentials for repository identity resolution. With
`HORIZON_ROSTER_SOURCE=peopleportal`, People Portal must expose working `/api/horizon/projects`,
`/api/horizon/sows` and `/api/horizon/survey-responses` endpoints; configure its origin variable
and service-token secret. With `authentik` (the default), projects are read from Authentik,
surveys use the valid empty export until survey ingestion is deployed, and SOWs are read from the
private `horizon_projects.sow_files` database table. Import SOWs with
`python scripts/upload_sows.py <folder>` using the same database URL and season as the pipeline.
Pool preflight validates database, Authentik, Gitea and selected roster-source connectivity using
lightweight ping requests; it does not fetch a roster. Signals preflight requires only database and
LLM configuration and refuses to start if any upstream source URL or token is present. An absent or
unreadable SOW database source makes pool ingestion fail before the complete marker is written.

## Loading SOW files (Authentik mode)

SOWs are client contracts: keep them out of git and out of Actions artifacts. Put the season's
files in one local folder with a map from Gitea org (the Authentik project group name, for example
`MITREFALL2026`) to file name, then load them:

```bash
cat > /path/to/sows/sow_map.json <<'JSON'
{"MITREFALL2026": "MITRE SOW 2026 Fall.docx", "EnosysFALL2026": "SOW_Enosys_UMD_v1.2.docx"}
JSON
.venv/bin/python scripts/upload_sows.py /path/to/sows --season-type FALL --season-year 2026
```

Each org keeps one current file per season: a changed file replaces it (`replaced`), an identical
one is skipped (`unchanged`). Orgs left out of the map keep what is stored. If the table is empty
for the season, preflight fails; during a run, an unavailable SOW source leaves the stored current
SOWs in place instead of marking them removed.

## Check and dispatch

Open **Actions → Horizon pipeline → Run workflow** and select:

- **check** (default): verify pool credentials and source connectivity, with no database writes or model calls.
- **pool**: ingest sources and process every repository, then write a complete pool marker.
- **signals**: consume the latest eligible unconsumed pool and publish project signals and rankings.
- **run**: run pool followed by signals. A manual run does not change the four-day calendar.

The runner reuses the existing `weekly_sources`, `blame_ownership`, `weekly_projects` and
`weekly_ranking` jobs. Repositories run sequentially. ERROR integrity checks and missing logical
publications fail the workflow; WARN checks keep their existing behavior. Pool omits the blame
retention/pruning asset. Dagster state and clones are temporary; raw data and SOWs are not uploaded
as Actions artifacts. The pool source run ID is attached to downstream runs, and each project run
records the pool marker it consumed.

GitHub may automatically disable schedules in public repositories after 60 days without repository
activity; re-enable the workflow in Actions if that happens.

References: [GitHub scheduling and timezone support](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule).
