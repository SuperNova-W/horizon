# Scheduled Horizon pipeline

The homelab (yash-server) collects the club's data, generates the LLM signals and publishes a new
snapshot at **11:59 p.m. America/New_York every four calendar days**, starting **December 7, 2026**:
December 7, 11, 15, 19, 23, 27, 31, January 4 and so on. The local time stays the same through
daylight saving changes. The GitHub Actions workflows that used to do this were removed on
2026-12-28.

A systemd user timer starts `deploy/homelab/run-pipeline.sh` every night, and
`pipeline/automation_schedule.py` lets the expensive part run only on the four-day dates. A
day-of-month expression such as `*/4` would restart its interval each month. A run started before
11:59 p.m. still belongs to the previous night's date. Server layout, logs and updates are in
[`deploy/homelab/README.md`](../deploy/homelab/README.md). To see what a run did, open the data flow page
([`docs/data-flow.md`](data-flow.md)). Disable the older
`weekly_sources_schedule` in any separately running Dagster daemon to avoid duplicate schedules.

## Two-stage execution

The scheduled run has a hard boundary between source collection and analysis.

- **Pool (`--pool`)** receives the database, Authentik, roster source and Gitea settings. It captures
  the season roster, repositories, PRs/reviews/activity, SOW metadata and files, and repository blame
  evidence. It makes no model calls. A pool is eligible for analysis only after every repository's
  completeness check passes and a complete pool marker is committed.
- **Signals (`--signals`)** is a separate container run that receives only the database and LLM settings. It
  reads the persisted pool, performs SOW breakdown, PR matching, findings, metrics and ranking
  explanations, then publishes project and ranking results. Its preflight rejects any configured
  Authentik, Gitea or People Portal URL/token, and its resource map contains local guards in place
  of those clients. It selects an unconsumed complete pool for the configured season no older than
  `HORIZON_POOL_MAX_AGE_HOURS` (default 24).

`run-pipeline.sh` passes `pipeline.env` to both stages and blanks the source settings for signals. A
complete pool is consumed once; a failed signals attempt can be retried against that same pool
without contacting the source servers.

Pool preflight reports an unhealthy upstream with exit code `78`. The script tries twice more, 20
minutes apart, and then treats it as a clean skip without starting signals. Any other failure fails the
systemd unit. Either way the run is **caught up the next night**: `run-pipeline.sh` writes the scheduled
date of every run that published to `last-complete`, and a four-day date stays due until it is covered.
Delete `last-complete` to go back to the plain calendar.

## Settings

All settings live in `~/apps/horizon/pipeline.env` on the server, never in the repository.

| Setting | Purpose |
|---|---|
| `HORIZON_DATABASE_URL` | Horizon Postgres connection with the pipeline's write permissions |
| `HORIZON_GITEA_URL`, `HORIZON_GITEA_API_TOKEN` | Pool: read the Gitea API and clone repositories over HTTPS |
| `HORIZON_AUTHENTIK_URL`, `HORIZON_AUTHENTIK_API_TOKEN` | Pool: read the full onboarded identity roster used by repository blame |
| `HORIZON_ROSTER_SOURCE` | `authentik`; set to `peopleportal` to use People Portal exports |
| `HORIZON_PEOPLEPORTAL_BASE_URL`, `HORIZON_PEOPLEPORTAL_SERVICE_TOKEN` | Pool, required only when `HORIZON_ROSTER_SOURCE=peopleportal` |
| `HORIZON_SOW_DOWNLOAD_HOSTS` | Additional allowed SOW download hosts, if needed |
| `HORIZON_SEASON_TYPE`, `HORIZON_SEASON_YEAR` | `FALL`, `2026`; update both for the next semester |
| `HORIZON_LLM_PROVIDER` | Signals: `gemini` or `anthropic` |
| `GEMINI_API_KEY`, `HORIZON_GEMINI_MODEL`, `HORIZON_GEMINI_FALLBACK_MODELS` | Signals: used when the provider is `gemini` |
| `HORIZON_GEMINI_EMBEDDING_MODEL` | Signals: retrieval in SOW matching; empty means keywords only |
| `ANTHROPIC_API_KEY`, `HORIZON_ANTHROPIC_MODEL` | Signals: used when the provider is `anthropic` |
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

## Leaving a project out

`pipeline/project_settings.yaml` has two switches per project; a project that is not listed gets
both as `true`:

- `in_horizon: false` leaves the project and its members out completely: no collection, no model calls, no
  project page, no ranking. A member who is also on another project is still ranked there.
- `progress_list: false` is for a project without a SOW. It keeps its page and its members keep their
  rank, but Horizon makes no SOW model calls and does not ask for a SOW.

Both apply from the next pool and can be switched back the same way. Nothing is deleted. Names include
the semester, so a project that returns in the spring needs its own entry.

## Loading SOW files (Authentik mode)

SOWs are client contracts: keep them out of git. Put the season's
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

## Check and run by hand

On the server, in `~/apps/horizon`:

```bash
docker compose --profile jobs run --rm pipeline pipeline.automation --check  # credentials only, no writes or model calls
./run-pipeline.sh --manual                                                   # pool, then signals; publishes a snapshot
```

A manual run does not change the four-day calendar. Repositories run sequentially. ERROR integrity
checks and missing logical publications fail the run; WARN checks keep their existing behavior. Pool
omits the blame retention/pruning asset. Each project run records the pool marker it consumed.
