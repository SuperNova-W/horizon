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

## Repository configuration

In **Settings → Secrets and variables → Actions**, configure these repository secrets:

| Secret | Purpose |
|---|---|
| `HORIZON_DATABASE_URL` | Reachable Horizon Postgres connection with the existing pipeline write permissions |
| `HORIZON_GITEA_API_TOKEN` | Read Gitea API and clone repositories over HTTPS |
| `HORIZON_AUTHENTIK_API_TOKEN` | Read the full onboarded identity roster used by repository blame |
| `HORIZON_PEOPLEPORTAL_SERVICE_TOKEN` | Required only when `HORIZON_ROSTER_SOURCE=peopleportal` |
| `GEMINI_API_KEY` | Model calls when `HORIZON_LLM_PROVIDER=gemini` (default) |
| `ANTHROPIC_API_KEY` | Model calls when `HORIZON_LLM_PROVIDER=anthropic` |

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

Both modes require Authentik credentials for repository identity resolution. With
`HORIZON_ROSTER_SOURCE=peopleportal`, People Portal must expose working `/api/horizon/projects`,
`/api/horizon/sows` and `/api/horizon/survey-responses` endpoints; configure its origin variable
and service-token secret. With `authentik` (the default), projects are read from Authentik,
surveys use the valid empty export until survey ingestion is deployed, and SOWs are read from the
private `horizon_projects.sow_files` database table. Import SOWs with
`python scripts/upload_sows.py <folder>` using the same database URL and season as the pipeline.
Preflight validates the selected sources, Gitea and database connectivity before any pipeline
writes. An absent or unreadable SOW database source fails preflight.

## Check and run

Open **Actions → Horizon pipeline → Run workflow** and select:

- **check** (default): verify credentials and upstream sources, with no database writes or model calls.
- **run**: check prerequisites, then ingest sources, process each repository, publish projects and
  finally publish rankings. A manual run does not change the four-day calendar.

The runner reuses the existing `weekly_sources`, `blame_ownership`, `weekly_projects` and
`weekly_ranking` jobs. Repositories run sequentially. ERROR integrity checks and missing logical
publications fail the workflow; WARN checks keep their existing behavior. Scheduled runs omit
the blame retention/pruning asset and do not finalize rankings. Concurrent publication workflows
are serialized. Dagster state and clones are temporary; raw data and SOWs are not uploaded as
Actions artifacts.

GitHub may automatically disable schedules in public repositories after 60 days without repository
activity; re-enable the workflow in Actions if that happens.

References: [GitHub scheduling and timezone support](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule).
