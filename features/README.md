# Horizon feature specs

Each feature below is written so it can be handed to an engineer or pasted into a coding agent as-is. The same text, with the shared context repeated in every feature, is in the Scope column of the Horizon PR Ladder sheet. When a spec and this file disagree, fix both.

Decisions behind these specs (Fall 2026 pilot):

- Rank engineers (compared within their project) and tech leads (compared club-wide). PMs, designers and project leads are not ranked yet.
- Scores are deterministic: metric percentiles, weighted bucket scores, 0 to 100 overall. Claude (Anthropic API) only explains scores, breaks SOWs into tasks, and matches PRs to tasks.
- Rubric v1 follows the Horizon Weights Draft (engineer buckets 30/20/15/15/10/10) with event attendance and weekly-report regularity removed until those data sources exist.
- A score is published only when at least 60% of its weight has data. Missing data is never a zero.
- The peer-rating survey runs monthly, is anonymous to the person rated, and works like this: engineers rate their tech lead and project lead, the project lead rates tech leads, tech leads rate engineers.
- Each weekly run calculates in `horizon_ranking` and `horizon_projects`, then publishes read models into `horizon_api` in one transaction. The Horizon API reads only `horizon_api`.
- Rankings are visible to the exec board only. Project pages (with the SOW timeline) are visible to the project's members and exec.
- The project health rubric (T5.1) is not decided yet. Production hosting is not decided yet.

## Project context and working rules
You are working in the TechOps monorepo (github.com/candiedoperation/TechOps), an Nx workspace. Run every task through Nx from the repo root: `./nx run <project>:<target>`. Read CLAUDE.md and AGENTS.md before starting.

Projects you may touch:
- People Portal server: `peopleportal/server` (TypeScript, Express with tsoa controllers in `src/controllers`, MongoDB via mongoose models in `src/models`, Authentik holds users and teams). Nx project `pplserver` (targets `build`, `test-unit`, `test-integration`). tsoa regenerates `src/routes.ts` and the OpenAPI spec on `build`; the Python SDK used by Horizon is regenerated with `./nx run pplsdk-py:generate`.
- People Portal web: `peopleportal/webui` (React, TypeScript, Vite, Tailwind). Nx project `pplui` (targets `build`, `lint`, `test`).
- Horizon pipeline: `horizon/pipeline` (Python 3.11+, Dagster assets, psycopg 3). Nx project `horizon-dag`; `./nx run horizon-dag:check` runs build, ruff and pytest. Writes to Supabase Postgres through `HORIZON_DATABASE_URL`. All DDL lives in `horizon/pipeline/schema.sql` and is applied idempotently by the `feature_store_schema` asset.
- Horizon API: `horizon/server` (FastAPI). Nx project `horizonserver`.

What Horizon is: an internal tool for the AppDev club. Each semester it (1) ranks members (the Fall 2026 pilot ranks engineers and tech leads only; PMs, designers and project leads are not ranked) and (2) tracks each project's progress against its Statement of Work (SOW). Scores are deterministic math; an LLM is used only to break SOWs into tasks, match PRs to tasks and write explanations, and it never produces a score. The target LLM is Anthropic Claude (Python `anthropic` SDK, key in `ANTHROPIC_API_KEY`, model in `HORIZON_ANTHROPIC_MODEL`, default `claude-sonnet-5-5`). Since 2026-12-03 the provider is pluggable (`pipeline/llm.py`): `HORIZON_LLM_PROVIDER=gemini` (key in `GEMINI_API_KEY`) is used for initial testing, and switching back to Claude is that one setting, with no code change.

Shared facts:
- The canonical person ID everywhere is the Authentik user pk, stored as TEXT.
- A project is a top-level Authentik group with attributes `teamType = PROJECT`, `seasonType` (FALL or SPRING) and `seasonYear`. Its Gitea organization name equals the Authentik group `name`. Project teams have a "Leadership" subteam (project lead and tech leads) and an "Engineering" subteam (engineers, PMs, designers). A member's role title is free text stored per team in the user's Authentik attribute `roles` ({teamPk: roleTitle}).
- Git authors and Gitea logins resolve to Authentik pks only through the shared resolver in `horizon/pipeline/identity.py` (unique email match; Gitea login = Authentik username; T1.3 adds case-insensitive matching and manual aliases). Never write your own matching.
- Supabase schemas: `horizon_gt_features` (ingested sources and deterministic features, exists), `horizon_projects` (SOW and project health, Track 5), `horizon_ranking` (member ranking, Track 4), `horizon_api` (published read models written at the end of each weekly run; the only schema the website API reads). The live Supabase database already has the current `schema.sql`. Only add tables or columns with `CREATE ... IF NOT EXISTS` / `ADD COLUMN IF NOT EXISTS`; never drop or rename existing objects.

Working rules: branch from `master` with a branch named `<feature-id>-<short-name>` (for example `t4-1-ranking-schema`); one PR per feature; at most two new Dagster assets per PR unless this spec says otherwise; never commit secrets (add new settings to `horizon/.env.example` with empty values); every new function that computes a number gets a unit test with a small hand-checked fixture; finish only when the "Done when" list passes.

## Track 1 — Project and pull request source data

Owner: Yash

- [T1.1](#t11-project-roster-and-gitea-pull-request-source-tables) Project roster and Gitea pull request source tables
- [T1.2](#t12-people-portal-roster-and-git-identity-done) People Portal roster and Git identity (done)
- [T1.3](#t13-case-insensitive-identity-matching-and-manual-aliases) Case-insensitive identity matching and manual aliases

### T1.1: Project roster and Gitea pull request source tables

#### Task
Build the shared source tables every later track reads: which projects exist this semester, who is on them in what role, which repositories belong to them, and every pull request, review and review request in those repositories. Tracks 4 (ranking), 5 (SOW and project health) and 6 (website) all depend on these tables, so publish the table definitions below exactly as written.

#### Inputs
1. People Portal Horizon API, built in T3.1: `GET {PEOPLEPORTAL_BASE_URL}/api/horizon/projects?seasonType=FALL&seasonYear=2026` with header `Authorization: Bearer {HORIZON_SERVICE_TOKEN}`. Response:
```
{"seasonType":"FALL","seasonYear":2026,"generatedAt":"<ISO time>","roleMappingVersion":"2026-11-v1",
 "projects":[{"projectPk":"<authentik group pk>","name":"<group name = Gitea org>","friendlyName":"...",
   "teamStartDate":"YYYY-MM-DD or null","teamEndDate":"YYYY-MM-DD or null","archived":false,
   "members":[{"userPk":"123","username":"jdoe","email":"j@x.edu","name":"Jane Doe",
     "roles":["tech_lead"],"roleTitles":{"<subteam or project pk>":"Tech Lead"},"tenureSemesters":3}]}]}
```
Until T3.1 merges, test against a JSON fixture with this exact shape.
2. Gitea API (existing `GiteaClient` in `horizon/pipeline/resources.py`, token `HORIZON_GITEA_API_TOKEN`): `GET /orgs/{org}/repos` (paginate), `GET /repos/{org}/{repo}/pulls?state=all` (paginate), `GET /repos/{org}/{repo}/pulls/{n}/reviews`, and `GET /repos/{org}/{repo}/issues/{n}/timeline` for `review_request` events (these carry the requested reviewer and the time of the request; review turnaround in Track 4 is measured from them). Reuse the pagination checks already in `GiteaClient` (`test_gitea_pagination.py`).

#### Build
1. Settings: add `peopleportal_base_url`, `peopleportal_service_token`, `season_type`, `season_year` to `PipelineSettings` (`horizon/pipeline/config.py`, env prefix `HORIZON_`).
2. A small `PeoplePortalClient` Dagster resource (httpx, same style as `AuthentikClient`) with `get_projects(season_type, season_year)`. Validate the payload with pydantic; fail the asset on any malformed member.
3. Semester window per project: `window_start = teamStartDate`, `window_end = teamEndDate`; when either is null use the semester defaults in a new file `horizon/pipeline/semesters.yaml` (`FALL 2026: start 2026-08-31, end 2026-12-11`; mark those values as placeholders for the exec board to confirm).
4. Assets (this feature may add four assets because the tables are a single contract): `peopleportal_projects` (projects + members), `project_repositories` (repos per project org, skip archived and empty repos), `gitea_pull_requests` (PRs + reviews + review requests for every project repo), and `persist_project_sources` (upserts all of it).
5. Add a Dagster job `ingest_project_sources` and a helper that yields one `RunRequest` per project repository for the existing blame/ownership job, keyed `org/repo`, so T7.3 can schedule a full-club run.

#### Tables (add to schema.sql)
```
horizon_gt_features.projects (
  project_pk TEXT PRIMARY KEY, season_type TEXT NOT NULL, season_year INT NOT NULL,
  name TEXT NOT NULL, gitea_org TEXT NOT NULL, friendly_name TEXT NOT NULL,
  window_start DATE NOT NULL, window_end DATE NOT NULL, archived BOOLEAN NOT NULL,
  retrieved_at TIMESTAMPTZ NOT NULL)
horizon_gt_features.project_members (
  project_pk TEXT REFERENCES horizon_gt_features.projects, authentik_user_pk TEXT,
  username TEXT, email TEXT, display_name TEXT, roles TEXT[] NOT NULL,
  role_titles JSONB NOT NULL, tenure_semesters INT NOT NULL, role_mapping_version TEXT NOT NULL,
  retrieved_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (project_pk, authentik_user_pk))
horizon_gt_features.project_repositories (
  project_pk TEXT, organization TEXT, repository TEXT, default_branch TEXT,
  retrieved_at TIMESTAMPTZ, PRIMARY KEY (organization, repository))
horizon_gt_features.gitea_pull_requests (
  organization TEXT, repository TEXT, number BIGINT, title TEXT NOT NULL, body TEXT NOT NULL,
  author_login TEXT NOT NULL, author_pk TEXT, state TEXT NOT NULL CHECK (state IN ('open','closed')),
  merged BOOLEAN NOT NULL, created_at TIMESTAMPTZ NOT NULL, merged_at TIMESTAMPTZ, closed_at TIMESTAMPTZ,
  base_branch TEXT, head_branch TEXT, html_url TEXT NOT NULL, retrieved_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (organization, repository, number))
horizon_gt_features.gitea_pr_reviews (
  organization TEXT, repository TEXT, pr_number BIGINT, review_id BIGINT,
  reviewer_login TEXT NOT NULL, reviewer_pk TEXT, state TEXT NOT NULL, submitted_at TIMESTAMPTZ,
  retrieved_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (organization, repository, pr_number, review_id))
horizon_gt_features.gitea_pr_review_requests (
  organization TEXT, repository TEXT, pr_number BIGINT, event_id BIGINT,
  requested_login TEXT NOT NULL, requested_pk TEXT, requested_at TIMESTAMPTZ NOT NULL,
  retrieved_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (organization, repository, pr_number, event_id))
```
These are latest-state tables: upsert by primary key, never append duplicates. Resolve `author_pk`, `reviewer_pk` and `requested_pk` through one helper, `resolve_gitea_login(login, roster)` in `horizon/pipeline/identity.py`, that compares the Gitea login with the Authentik username case-insensitively; keep them NULL when unresolved. T1.3 later adds manual aliases inside that same helper, so do not resolve logins anywhere else.

#### Done when
- A run against a real project org fills all six tables; re-running changes only `retrieved_at` and changed rows.
- Asset checks fail on zero projects, zero repositories for a non-empty org, or a PR page count mismatch.
- Unit tests cover payload validation, window fallback, login resolution and pagination of the timeline endpoint.
- `./nx run horizon-dag:check` passes.

#### Out of scope
Scoring, SOW logic, the weekly schedule (T7.3).

### T1.2: People Portal roster and Git identity (done)

#### Status: done. Use this as reference; do not rebuild it.
What exists on `master` (from branch `feat/horizon-identity-pull-requests`):
- `AuthentikClient.get_peopleportal_roster()` in `horizon/pipeline/resources.py` reads every page of People Portal's onboarded-user directory filter (pk, username, email, name, active).
- `horizon/pipeline/identity.py` `resolve_git_identities()` links a Git author email to an Authentik pk only when exactly one roster user has that email; others are stored as `unmatched` or `ambiguous_email` and never guessed. Matching is currently case-sensitive.
- Tables: `horizon_gt_features.member_roster_snapshot` (one row per user per run) and `horizon_gt_features.git_identity_mapping` (one row per raw Git identity per run with `match_method`, evidence counts).
- PR reviewers resolve by Authentik username = Gitea login (`horizon/pipeline/pull_requests.py`).

#### Known follow-up
Case-insensitive matching, Gitea no-reply addresses and manual aliases are added in T1.3.

### T1.3: Case-insensitive identity matching and manual aliases

#### Task
Resolve more Git commits and Gitea logins to an Authentik pk. Today `resolve_git_identities()` in `horizon/pipeline/identity.py` matches only an exact, case-sensitive email. A mixed-case email (`Jane.Doe@Gmail.com`), a Gitea no-reply address or a personal email someone committed with stays `unmatched`. Unmatched work is invisible to Track 4 and can push a member below the 0.60 coverage gate, so they end up unranked. Ambiguous matches must still never be guessed.

#### Matching order (the first rule that finds exactly one pk wins)
1. Manual alias: a row in `identity_aliases` for (`email`, normalized email) or (`gitea_login`, normalized login).
2. Email match after normalization: `strip()` then `casefold()` on both the Git email and the roster email.
3. Gitea no-reply address: when the email's domain equals the setting `gitea_noreply_domain` (the Gitea server's `NO_REPLY_ADDRESS`, for example `noreply.<gitea host>`), treat the local part as a Gitea login and resolve it with rule 4.
4. Logins only: Authentik username equals the Gitea login, compared case-insensitively.
If a rule finds more than one pk, stop there and record `ambiguous_email`; do not fall through to the next rule. If no rule matches, record `unmatched`. An alias always wins over a directory match, because it is an explicit human decision.

#### Schema (add to schema.sql)
```
horizon_gt_features.identity_aliases (
  alias_kind TEXT NOT NULL CHECK (alias_kind IN ('email','gitea_login')),
  alias_value TEXT NOT NULL CHECK (alias_value = lower(btrim(alias_value))),
  authentik_user_pk TEXT NOT NULL,
  note TEXT NOT NULL,                 -- why the alias is correct, e.g. 'personal laptop email, confirmed by the member on Slack'
  created_by TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (alias_kind, alias_value))

ALTER TABLE horizon_gt_features.git_identity_mapping ADD COLUMN IF NOT EXISTS match_basis TEXT;
  -- 'manual_alias' | 'exact_email' | 'casefold_email' | 'gitea_noreply_login'; NULL when unresolved
```
Keep the existing `match_method` values (`directory_email`, `ambiguous_email`, `unmatched`) so the existing CHECK constraints stay untouched. Every resolved row gets `match_method = 'directory_email'`, and `match_basis` records which rule matched (`exact_email` when the raw strings are identical, `casefold_email` when only normalization made them equal).

Also add the view `horizon_gt_features.unresolved_identities` for whoever maintains aliases: one row per unresolved or ambiguous email, using the latest complete `pipeline_runs` row per repository. Columns: `author_email`, `author_names` (array), `match_method`, `blame_lines`, `pull_request_commits`, `repositories` (array of `org/repo`), `last_seen`. Order by `blame_lines` descending.

#### Build
1. In `identity.py`, add `normalize_email()`, `normalize_login()` and one shared function, `resolve_person(*, email=None, login=None, roster, aliases, noreply_domain) -> Resolution(authentik_user_pk, match_method, match_basis, candidate_count)`. Make `resolve_git_identities()`, the login crosswalk in `pull_requests.py` and T1.1's `resolve_gitea_login()` all call it. Keep their public signatures; pass `aliases` as a keyword argument that defaults to empty.
2. Load aliases once per run with a new `PostgresResource.read_identity_aliases()`, called from the existing `identity_clusters` asset. Fail the run if an alias points at a pk that is not in that run's roster snapshot.
3. Add the setting `gitea_noreply_domain` (`HORIZON_GITEA_NOREPLY_DOMAIN`; empty turns rule 3 off) to `PipelineSettings` and `horizon/.env.example`.
4. Add the asset check `identity_coverage`: WARN when more than 10% of a repository's eligible blame lines (use `classify_source_path`) have no resolved pk. Put the top 5 unresolved emails and their line counts in the check metadata.
5. Write `horizon/docs/identity.md`: how the exec board adds an alias (an `INSERT` example with a filled-in `note`), that an alias is added only after the member confirms the email or login is theirs, and that it takes effect on the next weekly run.

#### Done when
- Unit tests:
  - a mixed-case email resolves with basis `casefold_email`;
  - a Gitea no-reply email resolves through its login;
  - an alias wins over a directory match;
  - two roster users whose emails are equal after casefolding stay `ambiguous_email`;
  - an alias pointing at an unknown pk fails the run;
  - Gitea logins resolve case-insensitively.
- Re-running identity on a repository that was already processed leaves every previously resolved identity on the same pk.
- `./nx run horizon-dag:check` passes.

#### Out of scope
Fuzzy name matching (never), a web UI for aliases.

## Track 2 — Gitea ingestion and engineering contribution

Owner: Yash

- [T2.1](#t21-gitea-repository-and-blame-capture-done) Gitea repository and blame capture (done)
- [T2.2](#t22-ownership-and-engineering-contribution-metrics-done) Ownership and engineering contribution metrics (done)
- [T2.3](#t23-gitea-pull-request-review-counts-done) Gitea pull request review counts (done)
- [T2.4](#t24-pr-linked-commit-messages-for-sow-evidence-done) PR-linked commit messages for SOW evidence (done)
- [T2.5](#t25-blame-commit-summary-and-line-level-retention) Blame commit summary and line-level retention
- [T2.6](#t26-commit-history-and-co-authors-per-repository) Commit history and co-authors per repository

### T2.1: Gitea repository and blame capture (done)

#### Status: done. Use this as reference; do not rebuild it.
- Assets `gitea_repository` and `blame_capture` (`horizon/pipeline/assets/source.py`, `capture.py`) clone a repository's default branch and run `git blame --line-porcelain -w -M -C` on every tracked file, so whitespace-only edits and moved or copied code keep their original author.
- `blame_records` (`assets/parse.py`, parser in `pipeline/blame_parser.py`) keeps all 14 porcelain fields per line, including `authored_at_epoch` (used for activity and end-loading metrics) and `reaches_history_boundary` (initial-import lines).
- Persisted to `horizon_gt_features.blame_records` (one row per surviving line per run) with run metadata in `horizon_gt_features.pipeline_runs` (one run per organization/repository). T2.5 adds the compact `blame_commit_summary` table that later tracks read, and keeps line-level rows only for each repository's latest complete run.
- Checks `capture_is_non_empty`, `capture_accounts_for_every_tracked_file`, `records_carry_every_field`, `records_parse_completely` stop a run from silently producing empty data.
- One Dagster run processes one repository, selected through run config. T1.1 adds a helper that launches one run per project repository.

### T2.2: Ownership and engineering contribution metrics (done)

#### Status: done. Use this as reference; do not rebuild it.
- `pipeline/ownership.py` `classify_source_path()` decides whether a file is eligible source code (excludes lockfiles, vendored and generated directories, non-code suffixes).
- `horizon_gt_features.engineering_contribution` has one row per run, repository and resolved person (`authentik_user_pk`) with: `eligible_source_lines`, `non_boundary_surviving_lines` (surviving lines excluding the initial import), `log_non_boundary_surviving_lines` (log1p), `repository_ownership_share`, `files_owned`, `majority_owned_files` (files where the person holds more than 50% of eligible lines), `surviving_commits` (distinct commits with at least one surviving line).
- `horizon_gt_features.eligible_file_ownership` has the per-file breakdown.
- These are inputs to Track 4's code ownership bucket. A project with several repositories needs its rows summed per person across that project's repositories (Track 4 does this).

### T2.3: Gitea pull request review counts (done)

#### Status: done. Use this as reference; do not rebuild it.
- Assets in `pipeline/assets/pull_requests.py` read every PR and review page per repository and write cumulative counts to `horizon_gt_features.member_pr_review_counts` (`member_id`, `dagster_run_id`, `reviews_written_count`, `approvals_given_count`, `changes_requested_count`).
- Reviewers resolve through the Authentik username to Gitea login crosswalk; unresolved reviewers fail the `pr_reviewers_resolve_or_need_review` check as warnings for review.
- These counts are not detailed enough for Track 4 (no PR author, no timestamps), so T1.1 adds the per-PR, per-review and per-review-request tables that Track 4 reads instead.

### T2.4: PR-linked commit messages for SOW evidence (done)

#### Status: done. Use this as reference; do not rebuild it.
- `horizon_gt_features.pr_linked_commit_messages` stores one row per commit attached to a PR: `organization`, `repository`, `pull_request_number`, `commit_sha`, `author_name`, `author_email`, `authentik_user_pk`, `identity_resolution`, `committed_at`, `message`, `dagster_run_id`.
- Only commits linked to PRs are stored; there is no repository-wide commit feed.
- Track 5 uses these messages (with PR titles and bodies from T1.1) as evidence when matching PRs to SOW tasks. Track 4 parses `Co-authored-by:` trailers from these messages for the collaborative-PR metric.

### T2.5: Blame commit summary and line-level retention

#### Task
`persist_blame_records` (through `PostgresResource.write_blame_records` in `horizon/pipeline/storage.py`) copies one row per surviving line of every repository on every weekly run. That table grows by the full size of every club codebase each week and will run into Supabase's storage limit during the semester. Tracks 4 and 5 only need per-file, per-commit totals. Add a compact summary table that every downstream feature reads instead, and keep line-level rows only for each repository's latest complete run.

#### Schema (add to schema.sql)
```
horizon_gt_features.blame_commit_summary (
  run_id TEXT NOT NULL REFERENCES horizon_gt_features.pipeline_runs(run_id),
  organization TEXT NOT NULL, repository TEXT NOT NULL,
  blamed_file_path TEXT NOT NULL,
  commit_sha TEXT NOT NULL,
  author_name TEXT NOT NULL, author_email TEXT NOT NULL,
  authentik_user_pk TEXT,
  identity_resolution TEXT NOT NULL CHECK (identity_resolution IN ('directory_email','ambiguous_email','unmatched')),
  authored_at TIMESTAMPTZ NOT NULL,            -- to_timestamp(authored_at_epoch)
  eligible BOOLEAN NOT NULL,                   -- classify_source_path(blamed_file_path)[0]
  eligibility_reason TEXT NOT NULL,            -- classify_source_path(blamed_file_path)[1]
  reaches_history_boundary BOOLEAN NOT NULL,
  line_count INTEGER NOT NULL CHECK (line_count > 0),
  PRIMARY KEY (run_id, organization, repository, blamed_file_path, commit_sha))
CREATE INDEX IF NOT EXISTS blame_commit_summary_member_idx
  ON horizon_gt_features.blame_commit_summary (run_id, authentik_user_pk) WHERE eligible;
CREATE INDEX IF NOT EXISTS blame_commit_summary_repo_idx
  ON horizon_gt_features.blame_commit_summary (organization, repository, run_id);
```
One row means: as of the run's source commit, this many lines of this file still come from this commit. Inside one file a commit has exactly one author and one boundary flag, so the key is unique. Assert that: raise if a (file, commit) group has two different authors or boundary flags.

#### Build
1. Write a pure function `summarize_blame(records, identities) -> list[BlameCommitSummary]` in `horizon/pipeline/blame_summary.py`. Fill `authentik_user_pk` and `identity_resolution` exactly the way `write_blame_records` does: look up (`author_name`, `author_email`) in the run's `IdentityCluster`s and fail if any identity is missing.
2. Add the asset `persist_blame_commit_summary` (group `07_database`, inputs `blame_records` and `identity_clusters`, same shape as `persist_blame_records`). In one transaction it runs `DELETE ... WHERE run_id = %s`, then a `COPY`. Add it as an input of `pipeline_run_completed`, so a run is only complete once its summary exists. The row count goes into `persisted_counts` under `blame_commit_summary`.
3. Add the asset check `summary_matches_blame`:
   - `sum(line_count)` for the run equals the number of parsed blame records;
   - for every resolved pk, the eligible `line_count` sum equals `engineering_contribution.eligible_source_lines` summed for that pk;
   - the eligible, non-boundary sum equals `non_boundary_surviving_lines`.
   Fail on any difference.
4. Retention: add the asset `prune_blame_lines`, which runs after `pipeline_run_completed` in its own transaction, so a failed prune never un-completes a run.
   - It deletes `blame_records` rows for the same organization/repository whose `run_id` is not among the newest N complete runs.
   - Setting `blame_line_retention_runs` (`HORIZON_BLAME_LINE_RETENTION_RUNS`, default 1).
   - It never deletes rows of an incomplete run, and never those of a run that has no `blame_commit_summary` rows.
   - Log and return the deleted row count.
   Summary rows and every other table are kept for all runs.
5. Backfill: a Dagster job `backfill_blame_commit_summary`. For every complete `pipeline_runs` row that has `blame_records` but no summary rows, it reads the lines file by file in batches, builds the summary with the same function and writes it. Run it once in production before the first prune.
6. Document in `horizon/docs/operations.md` that Postgres only reuses freed space after the first prune. To give the space back to Supabase, run `VACUUM (FULL) horizon_gt_features.blame_records` once from the SQL editor at a quiet time; it locks the table while it runs.

#### Downstream
T4.2 and T5.7 read `blame_commit_summary` and `engineering_contribution`, never `blame_records`. Keep `blame_records` for debugging the latest run.

#### Done when
- Unit tests: `summarize_blame` on a fixture with two files, three commits, one boundary commit and one ineligible file returns the hand-counted rows; two authors for one (file, commit) raises.
- Integration test against the local debug Postgres: after two complete runs of the same repository only the newer run's `blame_records` remain and both runs' summary rows remain; a run without summary rows is never pruned.
- Running the backfill twice inserts nothing the second time.
- `./nx run horizon-dag:check` passes.

### T2.6: Commit history and co-authors per repository

#### Task
Blame only sees lines that still exist. Work that was later rewritten or deleted disappears from it, and a squash merge collapses a PR's commits into one commit dated at merge time. Track 4's consistency bucket (`active_week_ratio`, `end_loading`) and Track 5's `active_contributors` need to know when people worked. Store each repository's default-branch commit history with co-authors, and combine it with the PR-branch commits that T2.4 already stores.

#### Source
`blame_capture` (`horizon/pipeline/assets/capture.py`) already makes a full, single-branch clone inside `workspace.clone(...)`, so the whole default-branch history is available there. Inside that same `with` block, run:
```
git log --no-merges --no-renames --numstat --date=unix \
  --format=%x1e%H%x1f%P%x1f%an%x1f%ae%x1f%at%x1f%cn%x1f%ce%x1f%ct%x1f%s%x1f%(trailers:key=Co-authored-by,valueonly,separator=%x1d)
```
- `\x1e` starts each commit and `\x1f` separates fields; co-author values are separated by `\x1d`.
- The numstat lines (`added<TAB>deleted<TAB>path`, with `-` for binary files) follow each header.
- Write the raw output next to the blame capture (add a method `GitWorkspace.commit_log_path(run_id, repository)` that returns `<repo slug>.log.txt` in the same captures directory), so a run can be re-parsed without re-cloning.

#### Schema (add to schema.sql)
```
horizon_gt_features.git_commits (
  organization TEXT NOT NULL, repository TEXT NOT NULL, commit_sha TEXT NOT NULL,
  parent_shas TEXT[] NOT NULL,
  author_name TEXT NOT NULL, author_email TEXT NOT NULL,
  authentik_user_pk TEXT,
  identity_resolution TEXT NOT NULL CHECK (identity_resolution IN ('directory_email','ambiguous_email','unmatched')),
  authored_at TIMESTAMPTZ NOT NULL,
  committer_name TEXT NOT NULL, committer_email TEXT NOT NULL, committed_at TIMESTAMPTZ NOT NULL,
  subject TEXT NOT NULL,
  files_changed INTEGER NOT NULL, lines_added INTEGER NOT NULL, lines_deleted INTEGER NOT NULL,
  eligible_lines_added INTEGER NOT NULL, eligible_lines_deleted INTEGER NOT NULL,
      -- numstat rows whose path passes classify_source_path; binary rows count 0
  on_default_branch BOOLEAN NOT NULL,          -- set false when a later run no longer sees the commit (force-push)
  first_seen_run_id TEXT NOT NULL, last_seen_run_id TEXT NOT NULL,
  PRIMARY KEY (organization, repository, commit_sha))
CREATE INDEX IF NOT EXISTS git_commits_member_idx
  ON horizon_gt_features.git_commits (authentik_user_pk, authored_at);

horizon_gt_features.git_commit_coauthors (
  organization TEXT NOT NULL, repository TEXT NOT NULL, commit_sha TEXT NOT NULL,
  coauthor_name TEXT NOT NULL, coauthor_email TEXT NOT NULL,
  authentik_user_pk TEXT,
  identity_resolution TEXT NOT NULL CHECK (identity_resolution IN ('directory_email','ambiguous_email','unmatched')),
  PRIMARY KEY (organization, repository, commit_sha, coauthor_email),
  FOREIGN KEY (organization, repository, commit_sha)
    REFERENCES horizon_gt_features.git_commits ON DELETE CASCADE)

ALTER TABLE horizon_gt_features.git_identity_mapping
  ADD COLUMN IF NOT EXISTS git_commit_count BIGINT NOT NULL DEFAULT 0;

CREATE OR REPLACE VIEW horizon_gt_features.member_commit_activity AS
-- one row per person per commit they authored or co-authored; Tracks 4 and 5 read only this view for "when did they work"
SELECT g.organization, g.repository, g.commit_sha, g.authentik_user_pk, 'author' AS credit,
       g.authored_at AS activity_at, 'default_branch' AS source,
       g.eligible_lines_added + g.eligible_lines_deleted AS eligible_lines_changed
  FROM horizon_gt_features.git_commits g
 WHERE g.on_default_branch AND g.authentik_user_pk IS NOT NULL
UNION ALL
SELECT c.organization, c.repository, c.commit_sha, c.authentik_user_pk, 'co_author',
       g.authored_at, 'default_branch', g.eligible_lines_added + g.eligible_lines_deleted
  FROM horizon_gt_features.git_commit_coauthors c
  JOIN horizon_gt_features.git_commits g USING (organization, repository, commit_sha)
 WHERE g.on_default_branch AND c.authentik_user_pk IS NOT NULL
UNION ALL
SELECT p.organization, p.repository, p.commit_sha, p.authentik_user_pk, 'author',
       p.committed_at, 'pr_branch', NULL::INTEGER
  FROM (SELECT DISTINCT ON (organization, repository, commit_sha) *
          FROM horizon_gt_features.pr_linked_commit_messages
         ORDER BY organization, repository, commit_sha, (authentik_user_pk IS NULL)) p
 WHERE p.authentik_user_pk IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM horizon_gt_features.git_commits g
                    WHERE g.organization = p.organization AND g.repository = p.repository
                      AND g.commit_sha = p.commit_sha);
```
The third branch picks up commits that only exist on PR branches (for example the original commits of a squash-merged PR). Commits that are on the default branch are never counted twice.

#### Build
1. `GitWorkspace.commit_log(clone) -> str` runs the command above with `blame_timeout_seconds` as the timeout; `blame_capture` writes the result to `commit_log_path`.
2. Write a parser `parse_commit_log(text) -> list[GitCommit]` in `horizon/pipeline/commit_log_parser.py`:
   - parse each `Co-authored-by` value as `Name <email>`;
   - skip malformed trailers and count them in the asset metadata;
   - compute the eligible line counts with `classify_source_path`.
3. Two assets:
   - `git_commit_history` parses the log and resolves authors and co-authors. Use the shared resolver in `identity.py` (T1.3 extends it); never write separate matching.
   - `persist_git_commit_history` upserts `git_commits` (updating `last_seen_run_id`, the identity fields and `on_default_branch = true`), replaces the co-author rows for every commit seen, then sets `on_default_branch = false` for this repository's commits whose `last_seen_run_id` is not the current run. All of this happens in one transaction, and the asset is an input of `pipeline_run_completed`.
4. Feed commit authors into identity evidence: count them in `git_commit_count` (evidence source `git_log`), so an email that only appears in commit history still shows up as unmatched.
5. Add the asset check `commit_log_parses_completely`: the number of `\x1e` records equals the number of parsed commits. Add a WARN check that every non-boundary `commit_sha` in this run's `blame_commit_summary` (T2.5) exists in `git_commits`; merge commits can legitimately be missing, so list them in metadata.

#### Done when
- Parser tests on a fixture log covering a binary numstat row, an empty commit (no numstat lines), two co-author trailers on one commit and a malformed trailer.
- Integration test against the local debug Postgres: on a second run after a simulated force-push, the commit that disappeared has `on_default_branch = false`, and co-author rows are replaced, not duplicated.
- View test: a squash-merged PR's original commit appears once with source `pr_branch`; a commit that is both on the default branch and in `pr_linked_commit_messages` appears once with source `default_branch`.
- `./nx run horizon-dag:check` passes.

#### Out of scope
Commits on branches without a PR (not visible from a single-branch clone), and scoring.

## Track 3 — Monthly peer-rating survey (People Portal)

Owner: Abdul

- [T3.1](#t31-role-mapping-and-the-horizon-service-api-in-people-portal) Role mapping and the Horizon service API in People Portal
- [T3.2](#t32-monthly-peer-rating-survey-data-model-and-assignments) Monthly peer-rating survey: data model and assignments
- [T3.3](#t33-survey-form-and-submission-in-people-portal) Survey form and submission in People Portal
- [T3.4](#t34-survey-export-to-horizon-and-supabase-ingestion) Survey export to Horizon and Supabase ingestion

### T3.1: Role mapping and the Horizon service API in People Portal

#### Task
Give Horizon a machine-to-machine way to read People Portal, and make People Portal the single place that decides each member's role on a project. Horizon (Python) and the survey (T3.2) both depend on these roles.

#### Build
1. Service auth: add a tsoa security scheme `horizon` in `peopleportal/server/src/auth.ts`. It accepts `Authorization: Bearer <token>` and compares the token in constant time with `process.env.HORIZON_SERVICE_TOKEN`. No OIDC session. Reject with 401 when the variable is unset. Document the variable in the server's env example.
2. Role mapping: new file `peopleportal/server/src/utils/roles.ts` exporting `ROLE_MAPPING_VERSION = "2026-11-v1"` and `normalizeRole(teamContext, roleTitle)` returning one of `project_lead | tech_lead | engineer | pm | designer | unknown`. Rules, first match wins, case-insensitive:
   - title matches `project\s*lead` (on the root project team or its Leadership subteam) -> `project_lead` (the team creator is stored as "Project Lead", see `DashboardTeamsList.tsx`)
   - title in the Leadership subteam matches `tech(nical)?\s*lead` -> `tech_lead`
   - title matches `product\s*manager|\bpm\b` -> `pm`
   - title matches `ui|ux|design` -> `designer`
   - title in the Engineering subteam matches `engineer|developer|swe|\bml\b|backend|frontend|full.?stack|ios|android|mobile` -> `engineer`
   - anything else -> `unknown`
   A person can have several roles on one project (for example project lead and tech lead); return all of them.
3. Tenure: `tenureSemesters` = number of distinct (seasonType, seasonYear) pairs across every PROJECT team the user belongs to, including archived teams and the current one. Use the Authentik client's `includeArchived` option. If archiving removes members in practice, note that in the PR description.
4. New controller `peopleportal/server/src/controllers/HorizonController.ts`, route prefix `/api/horizon`, `@Security("horizon")`:
   - `GET /api/horizon/projects?seasonType=FALL&seasonYear=2026` returns exactly:
```
{"seasonType":"FALL","seasonYear":2026,"generatedAt":"<ISO>","roleMappingVersion":"2026-11-v1",
 "projects":[{"projectPk":"...","name":"<group name = Gitea org>","friendlyName":"...",
   "teamStartDate":"YYYY-MM-DD or null","teamEndDate":"YYYY-MM-DD or null","archived":false,
   "members":[{"userPk":"123","username":"...","email":"...","name":"...",
     "roles":["engineer"],"roleTitles":{"<team pk>":"Software Engineer"},"tenureSemesters":2}]}]}
```
   Members come from the project group and all of its subteams, de-duplicated by userPk. Include archived projects with `archived: true`.
5. Rebuild so `routes.ts` and the OpenAPI spec update, then regenerate the Python SDK (`./nx run pplsdk-py:generate`).

#### Done when
- Unit tests for `normalizeRole` cover every rule, multiple roles and unknown titles; unit test for tenure counting.
- Integration test: a request without the token gets 401; with the token returns the shape above for a seeded project (use `./nx run pplserver:seed` data or a test fixture).
- `./nx run pplserver:test-unit` and `./nx run pplserver:build` pass.

#### Out of scope
Survey models (T3.2), SOW endpoints (T5.2).

### T3.2: Monthly peer-rating survey: data model and assignments

#### Task
Create the monthly survey that feeds Track 4's "peer ratings" (engineers) and "leadership ratings" (tech leads). Each month a round opens; People Portal works out who must rate whom from the project rosters (T3.1 roles).

#### Who rates whom (per project, per round)
- Each engineer rates their tech lead(s) and their project lead on the four lead questions.
- The project lead rates each tech lead on `lead_proactiveness`, `lead_design`, `lead_stakeholder` (not guidance).
- Each tech lead rates each engineer on the four engineer questions.
- Engineers do not rate other engineers. PMs and designers neither rate nor are rated in this pilot. Never create a self-rating (a project lead who is also the tech lead).

#### Questions (new file `peopleportal/server/src/config/surveyQuestions.ts`, `SURVEY_VERSION = "2026-11-v1"`)
Every answer is 1, 2 or 3, or N/A ("Not enough interaction to say", stored as null). N/A is never a low score.
- `eng_timeliness`: "Did they finish their tasks on time?" (1 Below expectations, 2 Met expectations, 3 Exceeded expectations)
- `eng_proactiveness`: "Were they proactive about the project's progress?" (same labels)
- `eng_design`: "Did they contribute to the design of the project?" (1 No contribution, 2 Played along, 3 Influenced the tech stack or project)
- `eng_collaboration`: "Were they a pleasant and collaborative teammate?" (1 Below, 2 Met, 3 Exceeded expectations)
- `lead_proactiveness`: "Were they proactive about the project's progress?" (1 Below, 2 Met, 3 Exceeded)
- `lead_design`: "Did they contribute to the design of the project?" (1 No contribution, 2 Played along, 3 Influenced the tech stack or project)
- `lead_stakeholder`: "Did they present at or contribute to stakeholder meetings?" (1 Below, 2 Met, 3 Exceeded)
- `lead_guidance`: "Did they give clear tasks and help you when you were stuck?" (1 Below, 2 Met, 3 Exceeded). Asked by engineers only.

#### Mongo models (`peopleportal/server/src/models/`)
- `SurveyRound`: `roundId`, `seasonType`, `seasonYear`, `month` ("YYYY-MM"), `opensAt`, `closesAt`, `status` (scheduled | open | closed), `surveyVersion`, timestamps. Unique on (seasonType, seasonYear, month).
- `SurveyAssignment`: `roundId`, `projectPk`, `respondentPk`, `respondentRole`, `rateePk`, `rateeRole`, `questionKeys` [string], `status` (pending | submitted), `submittedAt`. Unique on (roundId, projectPk, respondentPk, rateePk).
- `SurveyResponse`: `assignmentId` (unique), `roundId`, `projectPk`, `respondentPk`, `rateePk`, `rateeRole`, `answers` [{questionKey, value: 1|2|3|null}], `submittedAt`.

#### Rounds
- Use the existing Agenda client (`src/clients/AgendaClient`) to create a round automatically on the 24th of every month at 00:00 America/New_York, open for 7 days (November 2026: Nov 24 to Nov 30 23:59), for the active season. Creating a round generates all assignments from current rosters (reuse T3.1's role logic directly, not over HTTP).
- Exec-only endpoints (`@Security("executive")`): create a round now, close a round, regenerate assignments for a round (idempotent; never deletes submitted ones).

#### Done when
- Unit tests: assignment generation for a project with 1 PL, 2 TLs, 4 engineers, 1 PM gives exactly the expected pairs; no self-pairs; regenerate is idempotent.
- Agenda job registered and tested with a fake clock.
- `./nx run pplserver:test-unit` passes.

#### Out of scope
The member-facing form (T3.3) and export to Horizon (T3.4).

### T3.3: Survey form and submission in People Portal

#### Task
Let members see and answer their pending survey assignments in the People Portal web app, anonymously to the person rated.

#### Build (server, `peopleportal/server`)
- `@Security("oidc")` endpoints in a new `SurveyController.ts`:
  - `GET /api/surveys/me` -> the caller's assignments in open rounds, each with ratee name, ratee role, project name and the question definitions (text, labels, N/A).
  - `POST /api/surveys/assignments/{assignmentId}` with `{answers:[{questionKey, value}]}`. Validate: caller is the respondent, round is open, every `questionKey` of the assignment is answered exactly once with 1, 2, 3 or null, no extra keys. One submission per assignment; a second submit returns 409.
- Anonymity: no endpoint ever returns another person's answers or tells a ratee who rated them. Only the Horizon service export (T3.4) sees respondent ids.

#### Build (web, `peopleportal/webui`)
- New page `src/pages/Surveys.tsx`, route `/surveys`, linked from the dashboard navigation with a badge showing the count of pending assignments.
- One card per ratee: name, role, project, then each question with three labelled radio options plus "Not enough interaction to say". Submit is disabled until every question has a choice. Show a clear "Your answers are anonymous to the person you are rating" note.
- Empty state when nothing is pending; closed rounds are not shown.
- Follow existing component patterns in `src/components` and React Query usage elsewhere in the app.

#### Done when
- Server unit tests for each validation rule and the 409 on resubmit.
- Web tests (`./nx run pplui:test`) for: submit disabled until complete, N/A counts as answered, successful submit removes the card.
- `./nx run pplui:lint`, `./nx run pplui:build`, `./nx run pplserver:test-unit` pass.

### T3.4: Survey export to Horizon and Supabase ingestion

#### Task
Move survey responses into Supabase so Track 4 can score them, and compute per-person, per-semester rating averages.

#### Build (People Portal)
- `GET /api/horizon/survey-responses?seasonType=FALL&seasonYear=2026`, `@Security("horizon")` (from T3.1). Returns `{"surveyVersion":"...","rounds":[{roundId, month, opensAt, closesAt, status}],"responses":[{responseId, roundId, projectPk, respondentPk, respondentRole, rateePk, rateeRole, questionKey, value, submittedAt}]}` with one row per answered question (value null for N/A). Regenerate the Python SDK.

#### Build (Horizon, `horizon/pipeline`)
1. Asset `survey_responses` (reuse the `PeoplePortalClient` resource from T1.1; add `get_survey_responses`) and asset `persist_survey_responses` that upserts into:
```
horizon_gt_features.survey_rounds (round_id TEXT PRIMARY KEY, season_type TEXT, season_year INT,
  month TEXT, opens_at TIMESTAMPTZ, closes_at TIMESTAMPTZ, status TEXT, retrieved_at TIMESTAMPTZ)
horizon_gt_features.survey_answers (response_id TEXT, question_key TEXT, round_id TEXT,
  project_pk TEXT, respondent_pk TEXT, respondent_role TEXT, ratee_pk TEXT, ratee_role TEXT,
  value SMALLINT CHECK (value IN (1,2,3)), submitted_at TIMESTAMPTZ, retrieved_at TIMESTAMPTZ,
  PRIMARY KEY (response_id, question_key))
```
2. Pure function `semester_rating_means(answers)` in `horizon/pipeline/survey.py` returning, per (project_pk, ratee_pk, question_key): first the mean of non-null values within each round, then the mean of those round means across rounds; plus `respondent_count` (distinct respondents with a non-null answer across the semester) and `rounds_counted`. Track 4 imports this function.

#### Done when
- Unit tests for `semester_rating_means`: N/A excluded, round-then-semester averaging, a question with only N/A answers produces no value.
- Re-running ingestion is idempotent.
- `./nx run horizon-dag:check` and `./nx run pplserver:test-unit` pass.

## Track 4 — Member ranking

Owner: Michael M.

- [T4.1](#t41-ranking-schema-rubric-v1-and-ranking-runs) Ranking schema, rubric v1 and ranking runs
- [T4.2](#t42-code-consistency-and-tenure-metrics) Code, consistency and tenure metrics
- [T4.3](#t43-review-collaboration-and-survey-rating-metrics) Review, collaboration and survey rating metrics
- [T4.4](#t44-delivery-against-the-sow-metrics) Delivery against the SOW metrics
- [T4.5](#t45-scoring-read-models-and-publishing-the-ranking) Scoring, read models and publishing the ranking
- [T4.6](#t46-claude-explanations-finalization-and-calibration) Claude explanations, finalization and calibration

### T4.1: Ranking schema, rubric v1 and ranking runs

#### Task
Create the `horizon_ranking` schema (where Track 4 calculates) and the shared `horizon_api` publication table (where finished results are published for the website), the versioned rubric file, and the Dagster assets that start a ranking run and snapshot who is ranked in which role. Every later Track 4 feature writes into these tables.

#### How ranking works (the whole track in one paragraph)
Once a week the pipeline (scheduled in T7.3) starts a ranking run for the current semester. It computes raw metrics per member and project (T4.2 to T4.4), converts each metric to a percentile inside the member's comparison group, combines percentiles into bucket scores using the metric shares, combines buckets into a 0 to 100 score using the bucket weights, and ranks members inside their group (T4.5). Claude writes a plain-language explanation (T4.6). Finally the run is published (T4.5): denormalized read models are written to the `ranking_*` tables in the `horizon_api` schema and the publication pointer is switched to the new run in one transaction, so the website never sees a half-written run. Every weekly run is provisional; the exec board marks one final at semester end. Only exec board members can read ranking data (T7.1).

#### Two layers (important)
- Calculation layer, schema `horizon_ranking`: normalized, one row per run per fact, written while a run is in progress. Only the pipeline reads and writes it.
- Serving layer, schema `horizon_api`: one table per website screen, written only at publish time, read by the Horizon API (T6.2). Its shapes are a contract with Track 6; do not change a column or JSON field without updating T6.2 to T6.8.

#### Rubric v1 (create `horizon/pipeline/ranking/rubrics/v1.yaml`, load and validate with pydantic)
Every metric has `key`, `label` (plain English, shown on the website), `unit` (lines, files, commits, PRs, hours, ratio, rating_1_3, semesters), `share` inside its bucket and `direction` (`higher_is_better` or `lower_is_better`, which flips the percentile to 100 minus percentile). Every bucket has `key`, `label` and `weight`.
Engineer (comparison group: engineers on the same project):
- code_ownership 30%: files_majority_owned 40%, non_boundary_lines 35%, surviving_commits 25%
- delivery 20%: verified_completion 70%, on_time_rate 30%
- consistency 15%: active_week_ratio 62.5%, end_loading 37.5% (lower_is_better)
- review_collaboration 15%: prs_reviewed 40%, review_turnaround_hours 30% (lower_is_better), collaborative_prs 30%
- peer_ratings 10%: eng_timeliness 25%, eng_proactiveness 25%, eng_design 25%, eng_collaboration 25% (rated by the tech lead)
- club_engagement 10%: tenure_semesters 100%
Tech lead (comparison group: all tech leads in the club this semester):
- team_delivery 30%: team_verified_completion 70%, team_on_time_rate 30%
- review_unblocking 25%: team_prs_reviewed 35%, review_turnaround_hours 35% (lower_is_better), review_spread 30%
- leadership_ratings 25%: lead_proactiveness 25%, lead_design 25%, lead_stakeholder 25%, lead_guidance 25%
- team_consistency 10%: team_end_loading 100% (lower_is_better)
- own_code 5%: files_majority_owned 50%, non_boundary_lines 50%
- club_engagement 5%: tenure_semesters 100%
Rules: publish a score only when coverage is at least 0.60; `min_group_size: 2`. The loader rejects a rubric whose bucket weights or metric shares do not each sum to 100. Event attendance and weekly report regularity from the original weights doc are left out on purpose (no data yet); their shares were redistributed inside their buckets as above.

#### How every signal is calculated (reference; deterministic, no LLM)
This is the whole calculation on one card, so the schema below makes sense. The exact edge cases and worked examples are in T4.2 (code and consistency), T4.3 (reviews and ratings), T4.4 (delivery) and T4.5 (scoring). If this card and those specs ever disagree, the feature spec wins; fix the card.
Notation:
- P = the member's project; R(P) = its repositories (`project_repositories`).
- W = [window_start, window_end] in America/New_York, and E = min(as_of, window_end).
- "Counting review" = state APPROVED, REQUEST_CHANGES or COMMENT, by someone other than the PR author.

Engineer signals (raw values written to `metric_values.raw_value`):
- `files_majority_owned` = Σ over R(P) of `engineering_contribution.majority_owned_files` (files where the member owns more than 50% of eligible surviving lines).
- `non_boundary_lines` = Σ over R(P) of `engineering_contribution.non_boundary_surviving_lines` (surviving eligible lines, initial-import lines excluded).
- `surviving_commits` = |distinct (repository, commit_sha) in `blame_commit_summary` with eligible = true and the member as author|.
- `verified_completion` = Σ completion_value of the due SOW tasks the member owns / |those tasks|, with done = 1, partial = 0.5, not done = 0.
- `on_time_rate` = |owned done tasks with completed date ≤ due date| / |owned done tasks with a due date|.
- `active_week_ratio` = |ISO weeks in [window_start, E] with at least one `member_commit_activity` row for the member| / |ISO weeks in [window_start, E]|.
- `end_loading` (lower is better) = eligible lines the member added in the last 21 days of W / eligible lines the member added in W, from `git_commits`. Only computed after the semester ends.
- `prs_reviewed` = |teammates' PRs with at least one counting review by the member in [window_start, E]|.
- `review_turnaround_hours` (lower is better) = the median, over review requests to the member, of the hours from the request to the member's next counting review on that PR. An unanswered request counts as E − requested_at.
- `collaborative_prs` = |merged PRs in W where the member is a contributor and there are at least 2 contributors|. Contributors = the PR author, the resolved commit authors and the resolved `Co-authored-by` people.
- `eng_timeliness`, `eng_proactiveness`, `eng_design`, `eng_collaboration` = the mean, over survey rounds, of each round's mean non-N/A answer (1 to 3) from the tech lead.
- `tenure_semesters` = `project_members.tenure_semesters`.

Tech lead signals:
- `team_verified_completion` = Σ completion_value of all due tasks of P / |due tasks|.
- `team_on_time_rate` = |done tasks with completed date ≤ due date| / |done tasks with a due date|.
- `team_prs_reviewed` = |PRs by engineers of P with a counting review by the tech lead|.
- `review_turnaround_hours`: the same formula as for engineers.
- `review_spread` = |engineers with at least one PR that the tech lead reviewed| / |engineers with at least one PR|.
- `lead_proactiveness`, `lead_design`, `lead_stakeholder`, `lead_guidance` = round-then-semester means; at least 2 respondents are required.
- `team_end_loading` = the end_loading formula over everyone on team(P).
- `files_majority_owned`, `non_boundary_lines` and `tenure_semesters`: as for engineers.

Missing data: write `raw_value = NULL` with a `missing_reason`, never 0. The exception is a member whose Git identity resolves but who has no surviving code: their code metrics are a real 0.

From raw values to a rank (T4.5), inside comparison group g (engineers of one project, or all tech leads):
1. Percentile: over the n members with a non-null value, r = the average 1-based ascending rank (ties share the mean rank) and p = 100 · (r − 1) / (n − 1). Use p = 100 − p for lower-is-better metrics. n = 1 gives NULL.
2. Bucket score = Σ share · p / Σ share over the metrics with a percentile, and bucket coverage = Σ share of those metrics.
3. Overall = Σ weight · bucket / Σ weight over the buckets with a score, and coverage = Σ weight · bucket coverage.
4. Status: fewer than 2 members in g → group_too_small; coverage < 0.60 → insufficient_data; otherwise ranked, with competition ranks (1, 2, 2, 4) and ties within 1e-9.

Where each step is stored:
- raw values, percentiles and group sizes → `horizon_ranking.metric_values`;
- bucket scores, coverage, overall score, status and rank → `horizon_ranking.member_scores`;
- the published copies → `horizon_api.ranking_leaderboard` and `horizon_api.ranking_member_detail`.

#### Calculation schema (add to `horizon/pipeline/schema.sql`)
```
CREATE SCHEMA IF NOT EXISTS horizon_ranking;

horizon_ranking.rubric_versions (
  rubric_version TEXT PRIMARY KEY,              -- 'v1'
  definition JSONB NOT NULL,                    -- parsed YAML incl. labels and units
  definition_sha256 TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now())

horizon_ranking.ranking_runs (
  ranking_run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  dagster_run_id TEXT NOT NULL UNIQUE,           -- re-running the same Dagster run reuses the row
  season_type TEXT NOT NULL CHECK (season_type IN ('FALL','SPRING')),
  season_year INT NOT NULL,
  as_of TIMESTAMPTZ NOT NULL,
  rubric_version TEXT NOT NULL REFERENCES horizon_ranking.rubric_versions,
  role_mapping_version TEXT NOT NULL,
  project_run_id TEXT,                           -- the published Track 5 run used for delivery metrics
  source_runs JSONB NOT NULL,                    -- {"org/repo": "<pipeline_runs.run_id>"}
  status TEXT NOT NULL CHECK (status IN ('running','scored','published','failed')),
  failure_reason TEXT,
  is_final BOOLEAN NOT NULL DEFAULT false,
  finalized_by TEXT, finalized_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ)
CREATE UNIQUE INDEX ranking_runs_one_final ON horizon_ranking.ranking_runs (season_type, season_year) WHERE is_final;
CREATE INDEX ranking_runs_season ON horizon_ranking.ranking_runs (season_type, season_year, as_of DESC);

horizon_ranking.ranked_members (
  ranking_run_id UUID REFERENCES horizon_ranking.ranking_runs ON DELETE CASCADE,
  authentik_user_pk TEXT, project_pk TEXT,
  role TEXT NOT NULL CHECK (role IN ('engineer','tech_lead')),
  display_name TEXT NOT NULL, role_title TEXT, project_name TEXT NOT NULL,
  comparison_group TEXT NOT NULL,                -- 'project:<project_pk>:engineer' or 'club:tech_lead'
  tenure_semesters INT NOT NULL,
  window_start DATE NOT NULL, window_end DATE NOT NULL,
  PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk))

horizon_ranking.metric_values (                  -- long format: one row per member per metric per run
  ranking_run_id UUID, authentik_user_pk TEXT, project_pk TEXT,
  bucket_key TEXT NOT NULL, metric_key TEXT NOT NULL,
  raw_value DOUBLE PRECISION,                    -- NULL when missing
  missing_reason TEXT,                           -- required when raw_value IS NULL
  percentile DOUBLE PRECISION CHECK (percentile BETWEEN 0 AND 100),  -- set by T4.5, direction applied
  group_size INT,
  evidence JSONB NOT NULL DEFAULT '{}',          -- small: ids, counts, links; never raw survey answers
  PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk, metric_key),
  FOREIGN KEY (ranking_run_id, authentik_user_pk, project_pk) REFERENCES horizon_ranking.ranked_members ON DELETE CASCADE,
  CHECK (raw_value IS NOT NULL OR missing_reason IS NOT NULL))

horizon_ranking.member_scores (                  -- one row per ranked member per run; buckets and explanation inline
  ranking_run_id UUID, authentik_user_pk TEXT, project_pk TEXT,
  buckets JSONB NOT NULL,                        -- {"code_ownership": {"weight":0.30,"score":71.2,"metric_coverage":1.0}, ...}
  overall_score DOUBLE PRECISION CHECK (overall_score BETWEEN 0 AND 100),  -- NULL unless status = 'ranked'
  coverage DOUBLE PRECISION NOT NULL CHECK (coverage BETWEEN 0 AND 1),
  status TEXT NOT NULL CHECK (status IN ('ranked','insufficient_data','group_too_small')),
  rank_in_group INT, ranked_in_group INT,
  explanation JSONB,                             -- set by T4.6: {"summary","bucket_notes","data_gaps","model","prompt_version","input_sha256"}
  PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk),
  FOREIGN KEY (ranking_run_id, authentik_user_pk, project_pk) REFERENCES horizon_ranking.ranked_members ON DELETE CASCADE)
CREATE INDEX member_scores_member_history ON horizon_ranking.member_scores (authentik_user_pk, ranking_run_id);

horizon_ranking.calibration_notes (              -- written by T4.6 CLI and the T6.7 API
  note_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  ranking_run_id UUID NOT NULL REFERENCES horizon_ranking.ranking_runs,
  authentik_user_pk TEXT NOT NULL, project_pk TEXT NOT NULL, reviewer_pk TEXT NOT NULL,
  agrees BOOLEAN NOT NULL, comment TEXT NOT NULL, suggested_change JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now())
```
Why this shape: metric rows stay long (new metrics need no migration); bucket scores and the explanation live in JSONB on the one score row, because they are always read together and never filtered on. Volumes are small (about 150 members x 30 metrics x 15 weekly runs per semester, under 100k rows), so keep every run for history and do not partition.

#### Shared publication table (add to schema.sql; Track 5 uses it too)
```
CREATE SCHEMA IF NOT EXISTS horizon_api;
horizon_api.publications (
  domain TEXT NOT NULL CHECK (domain IN ('ranking','ranking_final','projects')),
  season_type TEXT NOT NULL, season_year INT NOT NULL,
  run_id TEXT NOT NULL,                           -- ranking_run_id::text or project run_id
  as_of TIMESTAMPTZ NOT NULL,
  published_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  previous_run_id TEXT,
  PRIMARY KEY (domain, season_type, season_year))
```
The website always reads the run named here. Publishing a new run is an upsert of this row inside the same transaction that writes the read models (T4.5, T5.8).

#### Build
1. Package `horizon/pipeline/ranking/` with `rubric.py` (load and validate YAML) and `__init__.py`.
2. Asset `ranking_run` (config: `season_type`, `season_year`, `as_of` default now, `rubric_version` default `v1`): upsert the rubric into `rubric_versions`; insert a `ranking_runs` row (status `running`) keyed by the Dagster run id; record in `source_runs` the latest `complete` `horizon_gt_features.pipeline_runs.run_id` per project repository with `completed_at <= as_of`, and in `project_run_id` the run currently published in `horizon_api.publications` for domain `projects` (NULL if none). Set status `failed` with a reason if any project repository has no complete run in the 8 days before `as_of`.
3. Asset `ranked_members`: from `horizon_gt_features.projects` and `project_members` (T1.1) for the season, one row per (member, project) where roles include `tech_lead` (ranked as tech lead) or else `engineer`. Skip archived projects. `window_end` is capped at `as_of`.
4. Grant nothing to `anon` or `authenticated`; T7.1 adds the API roles and grants.

#### Done when
- Rubric loader tests: v1 loads; a rubric whose weights sum to 99 is rejected; every metric has a label and unit.
- Test that `ranked_members` ranks a member with both roles as tech_lead and skips pm/designer/project_lead-only members.
- `schema.sql` applies twice in a row without error against the local debug Postgres (`horizon/dev/local-debug`).
- `./nx run horizon-dag:check` passes.

### T4.2: Code, consistency and tenure metrics

#### Task
Compute the blame-based and tenure metrics for every ranked member and write them to `horizon_ranking.metric_values` (schema from T4.1). Missing data must be written as a row with `raw_value = NULL` and a `missing_reason`, never as 0.

#### Sources (all in Supabase, `horizon_gt_features`)
- `engineering_contribution` and `blame_commit_summary` (T2.5), filtered to the `pipeline_runs.run_id` recorded per repository in `ranking_runs.source_runs`, and to repositories in `project_repositories` for the member's project. Never read `blame_records` (T2.5 prunes it).
- `member_commit_activity` and `git_commits` (T2.6) for the project's repositories. These are latest-state, so filter by date (`activity_at` / `authored_at` on or before the run's `as_of`), not by run id.
- `project_members.tenure_semesters`.
If T2.5 or T2.6 has not merged yet, build and test against fixture rows with exactly the columns in those specs.

#### Metrics (same definition for engineers and tech leads unless noted)
- `files_majority_owned`: sum of `majority_owned_files` across the project's repositories for the member.
- `non_boundary_lines`: sum of `non_boundary_surviving_lines` across the project's repositories. Store the raw sum in `raw_value` and `log1p(sum)` in `evidence.log1p`. Note: percentiles do not change under log scaling, so ranking uses the raw sum; the log value is for display.
- `surviving_commits`: count of distinct (`repository`, `commit_sha`) in `blame_commit_summary` where `eligible` is true and `authentik_user_pk` is the member, across the project's repositories.
- `active_week_ratio`: distinct ISO weeks (America/New_York) containing at least one `member_commit_activity` row for the member in the project's repositories (author or co-author; for `source = 'default_branch'` only rows with `eligible_lines_changed > 0`; `pr_branch` rows always count), counting only weeks inside [window_start, min(as_of, window_end)]. Divide by the number of ISO weeks that range touches (a partial first or last week counts as a week). Put the active week list and the count per `source` in `evidence`.
- `end_loading` (engineers) / `team_end_loading` (tech leads): from `git_commits` with `on_default_branch` in the project's repositories, `authored_at` inside the window: the sum of `eligible_lines_added` authored in the last 21 days of the window divided by the sum over the whole window. For engineers: commits the member authored. For tech leads: commits authored by any member of the tech lead's project team. A denominator of 0 gives NULL with reason `no_eligible_lines`. Only computed when `window_end` is the real end of the semester (as_of on or after `teamEndDate`); before that, write NULL with reason `semester_not_finished`.
- `tenure_semesters`: from `project_members`.
Missing reasons to use: `no_resolved_git_identity` (the member has no resolved rows in `blame_commit_summary` or `member_commit_activity`), `no_eligible_lines`, `semester_not_finished`.

#### Exact formulas
Notation:
- m = the member; P = the member's project; R(P) = the repositories in `project_repositories` for P; run(r) = `ranking_runs.source_runs["org/repo"]` for repository r.
- tz = America/New_York; local_date(t) = the calendar date of timestamp t in tz.
- W = [window_start, window_end], the project's window as local dates (inclusive), and E = min(local_date(as_of), window_end).
- S = the `blame_commit_summary` rows with run_id = run(r) for some r in R(P) and `eligible = true`.
- C(m) = the `engineering_contribution` rows with run_id = run(r) for some r in R(P) and `authentik_user_pk = m`.
- team(P) = the `project_members` of P whose `roles` contain 'engineer' or 'tech_lead'.

Metrics:
- files_majority_owned(m) = Σ_{rows in C(m)} majority_owned_files.
- non_boundary_lines(m) = Σ_{rows in C(m)} non_boundary_surviving_lines, with evidence.log1p = ln(1 + non_boundary_lines(m)).
- surviving_commits(m) = |{(repository, commit_sha) : row in S, row.authentik_user_pk = m}|. A commit that touches several files counts once.
- active_week_ratio(m) = |A(m)| / |K|, where:
  - week(d) = the ISO (isoyear, isoweek) of local date d;
  - K = {week(d) : window_start ≤ d ≤ E}, the weeks the window has touched so far;
  - A(m) = {week(local_date(a.activity_at)) : a in `member_commit_activity`, a.authentik_user_pk = m, a.repository in R(P), window_start ≤ local_date(a.activity_at) ≤ E, and (a.source = 'pr_branch' or a.eligible_lines_changed > 0)}.
- end_loading(m), or team_end_loading for a tech lead:
  - G = the `git_commits` rows with on_default_branch, repository in R(P), window_start ≤ local_date(authored_at) ≤ window_end, and an author pk equal to m (engineers) or in team(P) (tech leads);
  - late(c) is true when local_date(c.authored_at) ≥ window_end − 20 days, so the last 21 days count, both ends inclusive;
  - end_loading = Σ_{c in G, late(c)} eligible_lines_added / Σ_{c in G} eligible_lines_added.
  - It is only computed when local_date(as_of) ≥ window_end; otherwise the value is NULL with reason `semester_not_finished`. A denominator of 0 gives NULL with reason `no_eligible_lines`.
- tenure_semesters(m) = `project_members.tenure_semesters`.

Missing versus zero:
- If m has no resolved rows in S and none in `member_commit_activity` for R(P), write every code metric as NULL with reason `no_resolved_git_identity`.
- If m does have resolved Git activity but no surviving eligible code, files_majority_owned, non_boundary_lines and surviving_commits are 0, not NULL: the data exists and it says zero.
- active_week_ratio is 0 when K is non-empty and A(m) is empty.

#### Worked example (fixture for the unit tests)
Window 2026-08-31 (Mon) to 2026-12-11 (Fri) and as_of 2026-11-08 (Sun), so E = 2026-11-08. K = ISO weeks 36 to 45 of 2026, 10 weeks.
- Member A's activity falls in weeks 36, 37, 40, 41 and 45 → active_week_ratio = 5 / 10 = 0.5.
- A `pr_branch` row dated 2026-11-09 is after E and is ignored. A `default_branch` row with eligible_lines_changed = 0 (a lockfile-only commit) is ignored.
- A's rows in S, as (repository, commit, file, lines): (api, c1, a.ts, 10), (api, c1, b.ts, 5), (api, c2, a.ts, 3), (web, c9, x.tsx, 7) → surviving_commits = 3 (c1 counted once).
- end_loading with as_of = 2026-12-12: the late window is 2026-11-21 to 2026-12-11. A's eligible_lines_added is 400 inside W, of which 100 fall in the late window → end_loading = 100 / 400 = 0.25.

#### Build
- Pure functions in `horizon/pipeline/ranking/metrics_code.py` that take plain Python rows and return `MetricValue` dataclasses; the asset `code_and_tenure_metrics` reads Postgres, calls them and writes rows in one transaction.
- Every row's `evidence` lists the repositories and run ids used and the line/commit counts behind the number.

#### Done when
- Unit tests with a hand-built fixture of 3 members across 2 repositories that check every metric, the ISO-week boundary, the 21-day window and each missing reason.
- Re-running the asset for the same ranking run replaces its rows (no duplicates).
- `./nx run horizon-dag:check` passes.

### T4.3: Review, collaboration and survey rating metrics

#### Task
Compute pull request review metrics and survey-based rating metrics for every ranked member and write them to `horizon_ranking.metric_values`.

#### Sources (Supabase, `horizon_gt_features`)
- `gitea_pull_requests`, `gitea_pr_reviews`, `gitea_pr_review_requests` (T1.1), limited to the member's project repositories and to events inside [window_start, window_end].
- `pr_linked_commit_messages` (T2.4) for `Co-authored-by:` trailers.
- `survey_answers` and the function `semester_rating_means` in `horizon/pipeline/survey.py` (T3.4).
- Teammates = other members of the same project from `project_members`.

#### Metrics
Engineers:
- `prs_reviewed`: number of distinct PRs authored by a teammate on which the member submitted at least one review (state APPROVED, REQUEST_CHANGES or COMMENT; ignore PENDING).
- `review_turnaround_hours`: median, over review requests addressed to the member, of hours from `requested_at` to the member's first submitted review on that PR after the request. Requests never answered by the window end count as the hours until window end. NULL with reason `no_review_requests` if there were none.
- `collaborative_prs`: number of merged PRs the member authored, or contributed a commit to, that have more than one distinct resolved commit author or a `Co-authored-by:` trailer resolving (by email) to another roster member.
- `eng_timeliness`, `eng_proactiveness`, `eng_design`, `eng_collaboration`: the semester mean from `semester_rating_means` for this member as ratee (answers come from their tech lead). Missing reason `no_ratings`.
Tech leads:
- `team_prs_reviewed`: distinct PRs authored by engineers on their project that the tech lead reviewed.
- `review_turnaround_hours`: as above, for requests addressed to the tech lead.
- `review_spread`: share of the project's engineers who authored at least one PR in the window and had at least one PR reviewed by the tech lead.
- `lead_proactiveness`, `lead_design`, `lead_stakeholder`, `lead_guidance`: semester means where the tech lead is the ratee (engineers and the project lead rate; guidance is engineers only). Require `respondent_count >= 2`; otherwise NULL with reason `too_few_respondents`.

#### Exact formulas
Notation:
- m = the member; P = the project; R(P) = its repositories; tz = America/New_York.
- W = [start of window_start, end of window_end] in tz, and E = min(as_of, end of window_end).
- Teammates(m) = the `project_members` of P except m. Eng(P) = members of P with role 'engineer'.
- A review v counts when v.state is in {APPROVED, REQUEST_CHANGES, COMMENT} (PENDING never counts) and v.reviewer_pk ≠ the PR's author_pk. Compare logins case-insensitively when a pk is NULL.
- median(X) = the middle value of X sorted ascending; for an even |X|, the mean of the two middle values.

Engineer metrics:
- prs_reviewed(m) = |{PR in R(P) : PR.author_pk in Teammates(m), and some counting review v by m on PR has v.submitted_at in [W start, E]}|.
- review_turnaround_hours(m): for every request q in `gitea_pr_review_requests` with q.requested_pk = m, q.requested_at in [W start, E], on a PR in R(P) not authored by m:
  - t(q) = the earliest v.submitted_at among counting reviews by m on the same PR with v.submitted_at ≥ q.requested_at;
  - h(q) = (t(q) − q.requested_at) in hours if t(q) exists and t(q) ≤ E, else (E − q.requested_at) in hours, so an unanswered request counts as still waiting;
  - review_turnaround_hours(m) = median over all q of h(q). No requests → NULL with reason `no_review_requests`.
  - A re-request after a review is a new q.
- collaborative_prs(m) = |{PR in R(P) : PR.merged, PR.merged_at in [W start, E], m in Contributors(PR), |Contributors(PR)| ≥ 2}|, where:
  - Contributors(PR) = ({PR.author_pk} ∪ {authentik_user_pk of the PR's commits in `pr_linked_commit_messages`} ∪ {pks resolved from the PR's Co-authored-by trailers}) ∩ roster pks, NULLs removed;
  - a trailer is a line matching (case-insensitive) `^co-authored-by:\s*(.*?)\s*<([^>]+)>\s*$`, and the email resolves through the shared resolver in identity.py.
- eng_timeliness, eng_proactiveness, eng_design, eng_collaboration for engineer m and question key q:
  - μ(k) = the mean of the non-null answers (1 to 3) to q about m in round k;
  - value = the mean of μ(k) over the rounds k that have at least one non-null answer.
  This is exactly `semester_rating_means` (T3.4). No answers → NULL with reason `no_ratings`.

Tech lead metrics:
- team_prs_reviewed(t) = |{PR in R(P) : PR.author_pk in Eng(P), and some counting review by t has submitted_at in [W start, E]}|.
- review_turnaround_hours(t) = the same formula as for engineers, using requests addressed to t.
- review_spread(t) = |{e in Eng(P) : e authored a PR in R(P) created in [W start, E] that t reviewed (counting review in [W start, E])}| / |{e in Eng(P) : e authored at least one PR in R(P) created in [W start, E]}|. A denominator of 0 gives NULL with reason `no_engineer_prs`.
- lead_proactiveness, lead_design, lead_stakeholder, lead_guidance = the same round-then-semester mean with t as the ratee (engineers and the project lead rate; guidance is engineers only). If `respondent_count` < 2 → NULL with reason `too_few_respondents`.

#### Worked example (fixture)
Turnaround for engineer B, with E = 2026-11-08 18:00:
- PR #12: requested Mon 2026-11-02 10:00, B reviewed 16:00 → 6 h;
- PR #15: requested Tue 2026-11-03 09:00, B reviewed Thu 09:00 → 48 h;
- PR #20: requested Sat 2026-11-07 12:00, unanswered → E − request = 30 h.
median(6, 30, 48) = 30, so review_turnaround_hours = 30.
- A PENDING review by B on PR #20 does not count.
- B's own PR #18 with a request to B is skipped.

Ratings for engineer C, question `eng_design`: September answers [3, 2] → 2.5; October [2] → 2.0; November only N/A → round skipped. Value = (2.5 + 2.0) / 2 = 2.25.

#### Build
- Pure functions in `horizon/pipeline/ranking/metrics_reviews.py` and `metrics_survey.py`; one asset `review_and_rating_metrics` that writes all rows for the run.
- `evidence` lists the PR numbers or survey round ids behind each value.

#### Done when
- Unit tests with fixtures for: self-reviews ignored, PENDING ignored, turnaround median with an unanswered request, co-author trailer parsing (case-insensitive, multiple trailers), review spread with an engineer who opened no PRs, and the two-respondent rule.
- `./nx run horizon-dag:check` passes.

### T4.4: Delivery against the SOW metrics

#### Task
Turn Track 5's SOW task status into the delivery metrics for engineers and tech leads, and write them to `horizon_ranking.metric_values` (schema in T4.1).

#### Source
`horizon_projects.sow_task_status` and `horizon_projects.sow_tasks` (T5.3, T5.4) for the project run recorded in `ranking_runs.project_run_id` (the Track 5 run that was published when this ranking run started). Apply manual overrides from `horizon_projects.sow_task_overrides` set before `ranking_runs.as_of` (latest per task wins). Only tasks with `due_date <= as_of` count ("due so far"); tasks with no due date count only once the semester has ended.

Completion value per task: done = 1, partial = 0.5, not done = 0 (`sow_task_status.completion_value`).

#### Metrics
Engineers (tasks they own: `authentik_user_pk = ANY(sow_task_status.owner_pks)`, owners being the resolved authors of the merged PRs matched to the task):
- `verified_completion`: mean completion value over the member's due tasks.
- `on_time_rate`: among the member's tasks with completion value 1, the share where `completed_at <= due_date` (end of day America/New_York).
- No owned due tasks: NULL with reason `no_owned_tasks`. No SOW or no published project run: NULL with reason `no_sow`.
Tech leads (all of the project's due tasks):
- `team_verified_completion`: mean completion value over all due tasks.
- `team_on_time_rate`: share of done tasks completed on or before their due date.

#### Exact formulas
Notation:
- P = the project; T = its `sow_tasks` in the breakdown used by the project run `ranking_runs.project_run_id`.
- For task t: cv(t) = `sow_task_status.completion_value` (1, 0.5 or 0) and owners(t) = `owner_pks`, both after applying the latest `sow_task_overrides` row with set_at ≤ as_of.
- due(t) = the task's due_date (local date, America/New_York), done_on(t) = local_date(completed_at), and today = local_date(as_of). When an override marks a task done and completed_at is NULL, use the override's set_at as completed_at.
- Due set D = {t in T : due(t) ≤ today} ∪ {t in T : due(t) is NULL and today ≥ window_end}.

Engineer metrics:
- verified_completion(m) = Σ_{t in D, m in owners(t)} cv(t) / |{t in D : m in owners(t)}|.
- on_time_rate(m) = |{t in D : m in owners(t), cv(t) = 1, due(t) not NULL, done_on(t) ≤ due(t)}| / |{t in D : m in owners(t), cv(t) = 1, due(t) not NULL}|. A denominator of 0 gives NULL with reason `no_done_tasks`.
- No t in D with m in owners(t) → both NULL with reason `no_owned_tasks`. No SOW, or project_run_id is NULL → both NULL with reason `no_sow`.

Tech lead metrics (the whole project):
- team_verified_completion = Σ_{t in D} cv(t) / |D|. If D is empty → NULL with reason `no_due_tasks`.
- team_on_time_rate = |{t in D : cv(t) = 1, due(t) not NULL, done_on(t) ≤ due(t)}| / |{t in D : cv(t) = 1, due(t) not NULL}|. A denominator of 0 gives NULL with reason `no_done_tasks`.

#### Worked example (fixture)
today = 2026-11-08. Tasks:
- T1: due 10-01, done 09-28, owners {A}
- T2: due 10-15, done 10-20, owners {A, B}
- T3: due 11-01, partial, owners {B}
- T4: due 11-05, not done, owners {}
- T5: due 12-01, done 11-02, owners {A}; not yet due, so it is excluded from D
D = {T1, T2, T3, T4}.
- A: owned due tasks T1, T2 → verified_completion = (1 + 1) / 2 = 1.0; on_time_rate = 1 on time (T1) / 2 done = 0.5.
- B: owned T2, T3 → verified_completion = (1 + 0.5) / 2 = 0.75; on_time_rate = 0 / 1 = 0.
- Tech lead: team_verified_completion = (1 + 1 + 0.5 + 0) / 4 = 0.625; team_on_time_rate = 1 / 2 = 0.5.
- Separate case: an override with set_at 2026-11-07 marks T4 done with owners {C}. completed_at becomes 2026-11-07, which is after the due date of 11-05, so C's verified_completion = 1.0 and on_time_rate = 0 / 1 = 0.

#### Build
- Pure functions in `horizon/pipeline/ranking/metrics_delivery.py`; asset `delivery_metrics` writes the rows in one transaction; `evidence` lists task keys, statuses and matched PR numbers.
- If `project_run_id` is NULL the asset still succeeds and writes NULL rows with reason `no_sow`.

#### Done when
- Unit tests for partial credit, an override applied, a task without due date before and after semester end, an engineer owning zero tasks, and a NULL project run.
- `./nx run horizon-dag:check` passes.

### T4.5: Scoring, read models and publishing the ranking

#### Task
Turn the metric rows from T4.2 to T4.4 into percentiles, bucket scores, overall scores and ranks, build the website's read models in `horizon_api`, and publish the run atomically.

#### Scoring math (pure functions in `horizon/pipeline/ranking/scoring.py`)
Notation, used in every formula below:
- g = one comparison group. Engineers: g = (project_pk, 'engineer'), all engineers on one project. Tech leads: g = ('club', 'tech_lead'), all tech leads this season. A person who is ranked on two projects has one row per (person, project) and is scored separately in each.
- |g| = number of `ranked_members` rows in the group, with or without data.
- x(i,m) = `raw_value` of metric m for member i (NULL when missing).
- s(m) = the metric's share inside its bucket and w(b) = the bucket weight, both from the rubric and both converted to fractions (40% → 0.40, 30 → 0.30).
- dir(m) = +1 for `higher_is_better`, −1 for `lower_is_better`.
Keep every intermediate value as an unrounded double. Round only for display (1 decimal), never before ranking.

1. Percentile per metric. Let V(m) = {i in g : x(i,m) is not NULL} and n = |V(m)|.
   - Average 1-based ascending rank: r(i,m) = 1 + #{j in V(m) : x(j,m) < x(i,m)} + (#{j in V(m) : x(j,m) = x(i,m)} − 1) / 2. Ties therefore share the mean of the ranks they occupy. Compare raw values exactly, with no tolerance.
   - p(i,m) = 100 · (r(i,m) − 1) / (n − 1), so it ranges from 0 to 100.
   - If dir(m) = −1: p(i,m) = 100 − p(i,m).
   - If n = 1: p(i,m) = NULL, and append the missing reason `group_too_small` to that member's row. If n = 0, every p is NULL and the existing missing reasons stay.
   - Members with x(i,m) = NULL get p(i,m) = NULL; they are not ranked last.
   - Write `percentile` = p(i,m) and `group_size` = n back to `metric_values`.
2. Bucket score. For member i and bucket b, let A(i,b) = {m in b : p(i,m) is not NULL}.
   - score(i,b) = Σ_{m in A(i,b)} s(m) · p(i,m) / Σ_{m in A(i,b)} s(m)
   - metric_coverage(i,b) = Σ_{m in A(i,b)} s(m), a number from 0 to 1.
   - If A(i,b) is empty: score(i,b) = NULL and metric_coverage(i,b) = 0.
3. Overall score and coverage. Let B(i) = {b : score(i,b) is not NULL}.
   - coverage(i) = Σ_{all buckets b} w(b) · metric_coverage(i,b), a number from 0 to 1.
   - overall(i) = Σ_{b in B(i)} w(b) · score(i,b) / Σ_{b in B(i)} w(b). The buckets that have data are re-weighted to sum to 1, so a missing bucket is never scored as 0; it only lowers coverage. If B(i) is empty, overall(i) = NULL.
4. Status, in this order:
   - |g| < `min_group_size` (2) → `group_too_small`;
   - coverage(i) < 0.60 → `insufficient_data`;
   - otherwise `ranked`.
   Only `ranked` rows get `overall_score`, `rank_in_group` and `ranked_in_group`.
5. Rank, standard competition ranking among the `ranked` rows of g:
   - rank(i) = 1 + #{j ranked in g : overall(j) > overall(i) + 1e-9};
   - two scores within 1e-9 of each other are a tie and share the rank, and the next rank skips (1, 2, 2, 4);
   - `ranked_in_group` = number of `ranked` rows in g.
6. Asset `member_scores` writes `horizon_ranking.member_scores`, with the buckets as JSONB `{key: {"score", "metricCoverage"}}`, and sets the run status to `scored`.

#### Worked example (use it as the unit-test fixture; values are rounded to 4 decimals)
Project X has 4 engineers, A, B, C and D, and the semester is not finished, so `end_loading` is NULL for everyone with reason `semester_not_finished`. Raw values:
```
metric (share, direction)               A      B      C      D
files_majority_owned (0.40, +)          12     5      5      1
non_boundary_lines (0.35, +)            1200   300    300    50
surviving_commits (0.25, +)             40     22     15     6
verified_completion (0.70, +)           1.00   0.75   0.50   NULL (no_owned_tasks)
on_time_rate (0.30, +)                  0.80   1.00   0.50   NULL (no_owned_tasks)
active_week_ratio (0.625, +)            0.9    0.6    0.6    0.3
end_loading (0.375, -)                  NULL   NULL   NULL   NULL
prs_reviewed (0.40, +)                  14     9      3      6
review_turnaround_hours (0.30, -)       30     5      12     NULL (no_review_requests)
collaborative_prs (0.30, +)             4      2      2      0
eng_timeliness (0.25, +)                3.0    2.5    2.0    2.0
eng_proactiveness (0.25, +)             2.5    3.0    2.0    1.5
eng_design (0.25, +)                    3.0    2.5    2.5    2.0
eng_collaboration (0.25, +)             3.0    3.0    2.0    2.0
tenure_semesters (1.00, +)              4      2      1      1
```
Percentiles:
- `files_majority_owned`: n = 4 and B, C tie on 5, so the ranks are D 1, B 2.5, C 2.5, A 4. Percentiles: A 100, B 50, C 50, D 0.
- `review_turnaround_hours`: n = 3, ranks B 1, C 2, A 3, giving 0, 50, 100. Flipped for lower-is-better: B 100, C 50, A 0, and D is NULL.
- `eng_timeliness`: C and D tie on 2.0 (rank 1.5), so the percentiles are A 100, B 66.667, C 16.667, D 16.667.
- `end_loading`: n = 0, so it is NULL for everyone.
```
bucket (weight)                 A        B        C        D
code_ownership (0.30)           100      54.1667  45.8333  0
delivery (0.20)                 85       65       0        NULL (coverage 0)
consistency (0.15)              100      50       50       0          (coverage 0.625 for all)
review_collaboration (0.15)     70       71.6667  30       19.0476    (D coverage 0.70)
peer_ratings (0.10)             87.5     75       29.1667  8.3333
club_engagement (0.10)          100      66.6667  16.6667  16.6667
coverage                        0.94375  0.94375  0.94375  0.69875
overall                         91.25    61.6667  30.3333  6.6964
status / rank                   ranked 1 ranked 2 ranked 3 ranked 4
```
Two of these worked out by hand:
- D's review_collaboration = (0.40 · 33.333 + 0.30 · 0) / (0.40 + 0.30) = 19.0476.
- D's overall = (0.30 · 0 + 0.15 · 0 + 0.15 · 19.0476 + 0.10 · 8.3333 + 0.10 · 16.6667) / 0.80 = 6.6964, and D's coverage = 0.30 + 0 + 0.15 · 0.625 + 0.15 · 0.70 + 0.10 + 0.10 = 0.69875 (at least 0.60, so D is ranked).

Extra cases the tests must also cover:
- a project with 1 engineer → `group_too_small`, no score;
- an engineer with coverage 0.5999 → `insufficient_data`;
- two overall scores 1e-12 apart → same rank.

#### Read models (add to schema.sql, schema `horizon_api`; written only by the publish step)
```
horizon_api.ranking_leaderboard (                -- one row per ranked member per published run; powers the rankings table
  ranking_run_id UUID NOT NULL, season_type TEXT NOT NULL, season_year INT NOT NULL, as_of TIMESTAMPTZ NOT NULL,
  authentik_user_pk TEXT NOT NULL, project_pk TEXT NOT NULL,
  display_name TEXT NOT NULL, project_name TEXT NOT NULL,
  role TEXT NOT NULL, comparison_group TEXT NOT NULL, comparison_group_label TEXT NOT NULL,  -- 'Engineers on Project X' / 'All tech leads'
  status TEXT NOT NULL, overall_score DOUBLE PRECISION, coverage DOUBLE PRECISION NOT NULL,
  rank_in_group INT, ranked_in_group INT, tenure_semesters INT NOT NULL,
  bucket_scores JSONB NOT NULL,                    -- {"code_ownership": 71.2, "delivery": null, ...}
  PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk))
CREATE INDEX ranking_leaderboard_list ON horizon_api.ranking_leaderboard
  (ranking_run_id, role, comparison_group, status, rank_in_group);
CREATE INDEX ranking_leaderboard_member ON horizon_api.ranking_leaderboard (authentik_user_pk, as_of DESC);

horizon_api.ranking_member_detail (              -- one JSON document per member per published run; powers the member page
  ranking_run_id UUID NOT NULL, authentik_user_pk TEXT NOT NULL, project_pk TEXT NOT NULL,
  document JSONB NOT NULL,
  PRIMARY KEY (ranking_run_id, authentik_user_pk, project_pk))
```
`document` must follow exactly this shape (camelCase, the API returns it unchanged):
```
{"rankingRunId": "...", "asOf": "ISO", "rubricVersion": "v1",
 "member": {"userPk": "123", "name": "...", "role": "engineer", "roleTitle": "...", "projectPk": "...", "projectName": "..."},
 "overall": {"status": "ranked", "score": 74.1, "coverage": 0.9, "rankInGroup": 2, "rankedInGroup": 5,
             "comparisonGroup": "project:<pk>:engineer", "comparisonGroupLabel": "Engineers on Project X"},
 "buckets": [{"key": "code_ownership", "label": "Code ownership", "weight": 0.30, "score": 71.2, "metricCoverage": 1.0,
              "note": "<T4.6 bucket note or null>",
              "metrics": [{"key": "files_majority_owned", "label": "Files majority-owned", "unit": "files",
                           "direction": "higher_is_better", "share": 0.40, "rawValue": 12, "percentile": 75.0,
                           "groupSize": 5, "missingReason": null, "evidence": {...}}]}],
 "explanation": {"summary": "...", "dataGaps": ["..."], "model": "...", "generated": true} or null,
 "history": [{"rankingRunId": "...", "asOf": "ISO", "status": "ranked", "overallScore": 70.3, "rankInGroup": 3}]}
```
`history` lists every earlier published run of the same semester for this member and project, oldest first, plus this run.

#### Publish step (asset `publish_ranking`, runs after `member_scores` and, when present, `member_explanations` from T4.6)
In ONE transaction:
1. `DELETE FROM horizon_api.ranking_leaderboard WHERE ranking_run_id = $run` and the same for `ranking_member_detail` (makes re-publishing the same run idempotent).
2. Insert all rows for the run (use `COPY` or `executemany` in batches of 500).
3. Upsert `horizon_api.publications` for (`ranking`, season) with `run_id`, `as_of`, `previous_run_id` = the old value.
4. Set `ranking_runs.status = 'published'` and `published_at`.
If anything fails, roll back, set the run `failed` with the reason, and leave the previous publication in place. Never publish a run whose status is not `scored`.

#### Asset checks
- Every ranked member has exactly one `member_scores` row and one leaderboard row after publish.
- Ranks within a group are 1..k with ties handled as above; no `overall_score` unless status is `ranked`.
- The published run id in `publications` equals the run just written.
- Every `document` validates against a pydantic model of the shape above (keep that model in `horizon/pipeline/ranking/read_models.py`; T6.2 imports the same field names).

#### Done when
- Unit tests reproduce every number in the worked example above to 1e-4 (store the fixture as `tests/fixtures/ranking_worked_example.json`), plus the extra cases listed under it.
- An integration test against the local debug Postgres: publishing run A then run B leaves `publications` pointing at B with `previous_run_id` A, and a failure injected mid-publish leaves it pointing at A.
- `./nx run horizon-dag:check` passes.

### T4.6: Claude explanations, finalization and calibration

#### Task
Add a plain-language explanation for each ranked member before the run is published, and give the exec board a way to finalize a semester's ranking and record calibration feedback.

#### Explanations (asset `member_explanations`, runs after `member_scores` and before `publish_ranking`)
- For each `member_scores` row of the run, build an input JSON with: role, comparison group label and size, status, overall score, coverage, each bucket's label, weight and score, and each metric's label, unit, raw value, percentile and missing reason. Nothing else: no other members' names or numbers, no survey answers, no respondent ids.
- Call Claude (`anthropic` SDK, model from `HORIZON_ANTHROPIC_MODEL`) with a tool that forces: `{"summary": str (at most 120 words), "bucket_notes": {bucket_key: str (at most 40 words)}, "data_gaps": [str]}`. Validate with pydantic; retry once; on a second failure store a deterministic fallback built from the numbers with `"generated": false`.
- Prompt file `horizon/pipeline/ranking/prompts/explain_v1.md` (`prompt_version = "explain-v1"`): explain the numbers only, never re-estimate or change a score, never call missing data low performance, mention the comparison group, plain English for the exec board.
- Write the result to `horizon_ranking.member_scores.explanation` together with `model`, `prompt_version` and `input_sha256` (sha256 of the input JSON). If an earlier run already has an explanation with the same `input_sha256`, copy it instead of calling the API.
- At most 4 concurrent requests; retry on rate limits with backoff. If the Anthropic API is down, the asset finishes with fallbacks so publishing is never blocked.
- `publish_ranking` (T4.5) copies `summary`, `data_gaps` into `document.explanation` and each bucket note into `document.buckets[].note`.

#### Finalization and calibration (CLI: `python -m pipeline.ranking.admin`)
- `finalize --ranking-run-id <id> --by <authentik pk>`: only for a `published` run; in one transaction sets `is_final`, `finalized_by`, `finalized_at` and upserts `horizon_api.publications` for domain `ranking_final`. Refuses if another run is already final for the semester unless `--replace`.
- `compare --base <run id> --candidate <run id>`: writes a CSV and a Markdown report of score and rank changes per member (used to compare rubric versions).
- `add-note`: inserts into `horizon_ranking.calibration_notes` (the T6.7 API does the same from the website).

#### Done when
- Unit tests with a mocked Anthropic client: valid output stored, invalid output retried then fallback, cache hit skips the call, the input JSON contains no other member's data.
- CLI tests for finalize rules (including the `ranking_final` publication) and for the compare report on two fixture runs.
- `ANTHROPIC_API_KEY` and `HORIZON_ANTHROPIC_MODEL` documented in `horizon/.env.example`.
- `./nx run horizon-dag:check` passes.

**Dagster stage:** `08_ranking` starts with `ranking_run`, which opens a run in `horizon_ranking.ranking_runs` for one semester. It stores the rubric version from `pipeline/ranking/rubrics/`, the latest complete feature run per project repository, and the published projects run. It fails the run when any repository has no complete run in the 8 days before `as_of`. `ranked_members` then snapshots who is ranked in which role: tech leads in one club-wide group, engineers per project. Teams where engineers don't review PRs get a row in `horizon_ranking.project_review_settings` with `engineers_review_prs = false`. Their engineers' `review_collaboration` bucket is then excluded, its 15% is split equally over the other five engineer buckets, and the run records this in `ranked_members.excluded_buckets`. `code_and_tenure_metrics` then writes each member's code ownership, consistency and tenure rows to `horizon_ranking.metric_values` (`pipeline/ranking/metrics_code.py`). Blame metrics come from `blame_commit_summary` and `engineering_contribution` for the run's `source_runs`; activity comes from `member_commit_activity` and `git_commits`, filtered by date. Missing data is NULL with a `missing_reason`, never 0. `review_and_rating_metrics` adds the review, collaboration and survey rating rows (`metrics_reviews.py`, `metrics_survey.py`) from T1.1's Gitea PR tables, `pr_linked_commit_messages` and T3.4's survey answers, read as of the run's `as_of`; an engineer whose review bucket is excluded gets no review rows. `delivery_metrics` adds the delivery rows (`metrics_delivery.py`): the mean completion value of the due SOW tasks an engineer owns, or of all the project's due tasks for a tech lead, from T5.4's `sow_task_status` for the run's `project_run_id`, with the latest `sow_task_overrides` row set by `as_of` applied; with no published project run the rows are NULL with `no_sow`. Rubric weights come from `rubrics/v1.yaml`, not the draft weights below. A published rubric version is immutable; change it by adding a new version file.

## Track 5 — SOW tracking and project health

Owner: Arshia & Vishal

- [T5.1](#t51-project-health-rubric-blocked-on-a-decision) Project health rubric (blocked on a decision)
- [T5.2](#t52-sow-upload-and-horizon-sow-api-in-people-portal) SOW upload and Horizon SOW API in People Portal
- [T5.3](#t53-sow-ingestion-and-claude-task-breakdown) SOW ingestion and Claude task breakdown (2026-12-03: `sow-breakdown-v3` adds a recommended pace on the UMD calendar; see docs/project-health-rubric.md. `sow-breakdown-v4` asks for detailed, week-sized tasks with at least one task due in every teaching week)
- [T5.4](#t54-match-pull-requests-to-sow-tasks-task-status-and-owners) Match pull requests to SOW tasks, task status and owners
- [T5.5](#t55-engineering-flow-metrics-per-project) Engineering flow metrics per project
- [T5.6](#t56-review-quality-metrics-per-project) Review quality metrics per project
- [T5.7](#t57-ownership-and-capacity-metrics-per-project) Ownership and capacity metrics per project
- [T5.8](#t58-risk-flags-project-read-models-and-publishing) Risk flags, project read models and publishing
- [T5.9](#t59-claude-weekly-sow-findings-per-project) Claude weekly SOW findings per project

### T5.1: Project health rubric (blocked on a decision)

#### Status: not started. Blocked until Yash approves a rubric. Do not write scoring code for this yet.
#### Task
Prepare a one-page proposal (a Markdown file at `horizon/docs/project-health-rubric-proposal.md`, opened as a PR for review) for how Horizon should judge a project's health each week. Yash will choose; the code in T5.5 to T5.8 computes the raw metrics either way.

The proposal must cover, for each candidate dimension (delivery against SOW, engineering flow, review quality, ownership and capacity, risk):
- the exact metrics it uses, all of which must come from tables that exist after T1.1 and T5.3 to T5.8 (name the table and column);
- whether higher or lower is better and the thresholds or percentile method for "on track / at risk / off track";
- what happens when data is missing (missing is never "bad");
- a suggested weight, with weights summing to 100;
- two worked examples using realistic numbers for a 5-person project.
Keep it to what can be computed from Gitea and the SOW; Horizon has no CI, deploy or incident data.

### T5.2: SOW upload and Horizon SOW API in People Portal

#### Task
Let a project's leadership upload the semester's Statement of Work once at the start of the semester, and let Horizon download it.

#### Build (server, `peopleportal/server`)
- Mongo model `ProjectSow`: `sowId`, `projectPk`, `seasonType`, `seasonYear`, `fileName`, `contentType` (application/pdf or the DOCX type), `s3Key`, `sizeBytes`, `sha256`, `uploadedBy` (user pk), `uploadedAt`. Unique on (projectPk, seasonType, seasonYear): one SOW per project per semester, no replacement after upload. Exec can delete it (to allow a corrected upload).
- Upload flow: copy the existing presigned upload pattern used for resumes in `ATSController.ts` (`createPresignedPost`, then `validateS3FileSignature` from `src/utils/s3-validation.ts`). Allow PDF and DOCX only, max 15 MB. Store under `sows/{seasonYear}-{seasonType}/{projectPk}.{ext}`.
- Endpoints (`@Security("oidc")` plus a check that the caller is in the project's Leadership subteam, or exec):
  - `POST /api/projects/{projectPk}/sow/upload-url` -> presigned POST
  - `POST /api/projects/{projectPk}/sow/confirm` -> validates the uploaded object, computes sha256, saves `ProjectSow`
  - `GET /api/projects/{projectPk}/sow` -> metadata plus a 15-minute presigned download URL (any member of the project, or exec)
  - `DELETE /api/projects/{projectPk}/sow` -> exec only
- Horizon service endpoint (`@Security("horizon")` from T3.1): `GET /api/horizon/sows?seasonType=FALL&seasonYear=2026` -> `[{sowId, projectPk, seasonType, seasonYear, fileName, contentType, sha256, uploadedBy, uploadedAt, downloadUrl}]`.
- Regenerate the Python SDK.

#### Build (web, `peopleportal/webui`)
On the project team page, a "Statement of Work" card: upload button for leadership when none exists (PDF/DOCX, shows progress and errors), otherwise file name, uploader, date and a download link.

#### Done when
- Server tests: wrong file type rejected (signature check), second upload rejected with 409, non-leadership user gets 403, service endpoint requires the token.
- Web test for the upload card states.
- `./nx run pplserver:test-unit`, `./nx run pplui:test`, `./nx run pplui:build` pass.

### T5.3: SOW ingestion and Claude task breakdown

#### Task
Create the `horizon_projects` calculation schema, download each project's SOW into Horizon, and have Claude break it into a dated list of tasks. These tasks drive the SOW timeline on the website (T6.6) and Track 4's delivery scores.

#### How a Track 5 run works
Once a week (scheduled in T7.3) a project run starts: SOW tasks are refreshed (this feature), PRs are matched to tasks (T5.4), weekly metrics and risk flags are computed (T5.5 to T5.8), Claude writes findings (T5.9), and T5.8 publishes the run to the `horizon_api` read models in one transaction. Everything in `horizon_projects` is the calculation layer: only the pipeline reads it. The website reads only `horizon_api` (T6.3).

#### Schema (add to `horizon/pipeline/schema.sql`)
```
CREATE SCHEMA IF NOT EXISTS horizon_projects;
horizon_projects.project_runs (
  run_id TEXT PRIMARY KEY,                       -- Dagster run id
  season_type TEXT NOT NULL, season_year INT NOT NULL, as_of TIMESTAMPTZ NOT NULL,
  source_runs JSONB NOT NULL DEFAULT '{}',       -- {"org/repo": "<pipeline_runs.run_id>"} used for ownership metrics
  status TEXT NOT NULL CHECK (status IN ('running','computed','published','failed')),
  failure_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ)
CREATE INDEX project_runs_season ON horizon_projects.project_runs (season_type, season_year, as_of DESC);
horizon_projects.sow_documents (
  sow_id TEXT PRIMARY KEY, project_pk TEXT NOT NULL, season_type TEXT NOT NULL, season_year INT NOT NULL,
  file_name TEXT NOT NULL, content_type TEXT NOT NULL, sha256 TEXT NOT NULL,
  uploaded_by_pk TEXT NOT NULL, uploaded_at TIMESTAMPTZ NOT NULL, retrieved_at TIMESTAMPTZ NOT NULL,
  UNIQUE (project_pk, season_type, season_year))
horizon_projects.sow_breakdowns (
  breakdown_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  sow_id TEXT NOT NULL REFERENCES horizon_projects.sow_documents, sha256 TEXT NOT NULL,
  model TEXT NOT NULL, prompt_version TEXT NOT NULL, warnings JSONB NOT NULL DEFAULT '[]',
  raw_output JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (sow_id, sha256, prompt_version))
horizon_projects.sow_tasks (
  task_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  breakdown_id UUID NOT NULL REFERENCES horizon_projects.sow_breakdowns ON DELETE CASCADE,
  project_pk TEXT NOT NULL, task_key TEXT NOT NULL,        -- stable, e.g. 'M2-T3'
  title TEXT NOT NULL, description TEXT NOT NULL, acceptance_criteria TEXT NOT NULL,
  deliverable_type TEXT NOT NULL CHECK (deliverable_type IN ('code','design','documentation','research','other')),
  milestone TEXT, due_date DATE, due_date_source TEXT NOT NULL CHECK (due_date_source IN ('stated','inferred','none')),
  source_ref TEXT NOT NULL,                                 -- page/section in the SOW
  sort_order INT NOT NULL,
  UNIQUE (breakdown_id, task_key))
CREATE INDEX sow_tasks_project ON horizon_projects.sow_tasks (project_pk, breakdown_id);
```
The current breakdown for a project is the newest `sow_breakdowns` row for its current `sow_documents.sha256` at the current `prompt_version`. A SOW is broken down once (Claude is called again only if the file or prompt version changes), so weekly runs are cheap.

#### Build
1. Extend the `PeoplePortalClient` resource (T1.1) with `get_sows(season_type, season_year)` and a file download.
2. Asset `project_run` (config: `season_type`, `season_year`, `as_of` default now): insert the `project_runs` row (status `running`, keyed by the Dagster run id) and fill `source_runs` with the latest complete `pipeline_runs.run_id` per project repository with `completed_at <= as_of`.
3. Asset `sow_documents`: fetch metadata, download files whose sha256 is new, upsert metadata. Files stay on local disk for the run only (never in Postgres).
4. Asset `sow_tasks`: for each SOW without a breakdown at the current `prompt_version`, call Claude:
   - PDF: send the file as a `document` content block (base64) so page numbers are preserved. DOCX: extract text with `python-docx` and send it as text.
   - Context in the prompt: project name, semester window (`horizon_gt_features.projects.window_start/window_end`) and today's date.
   - Force structured output with a tool whose input schema is `{"tasks":[{"task_key","title","description","acceptance_criteria","deliverable_type","milestone","due_date (YYYY-MM-DD or null)","due_date_source","source_ref"}],"warnings":[str]}`.
   - Prompt rules (file `horizon/pipeline/projects/prompts/sow_breakdown_v1.md`, `prompt_version = "sow-breakdown-v1"`): one task per concrete deliverable a team can finish in roughly 1 to 3 weeks; split large milestones; never invent a date: `stated` when the SOW gives it, `inferred` only when the SOW gives a week or phase that maps to a date inside the semester window, otherwise null and `none`; every task cites its page or section; list ambiguities in `warnings`.
   - Validate with pydantic (due dates inside the window, unique task keys); retry once, then mark that project's breakdown as failed in the asset log and continue with the other projects (a broken SOW must not block the whole run).

#### Done when
- Unit tests with a mocked Anthropic client for: PDF and DOCX paths, invalid output retry, a date outside the window rejected, unchanged sha256 skipping the call, one failing project not failing the run.
- One manual run against a real sample SOW, with the resulting task list pasted into the PR description.
- `./nx run horizon-dag:check` passes.

### T5.4: Match pull requests to SOW tasks, task status and owners

#### Task
Every run, decide for each SOW task which pull requests delivered it, whether it is done, partial or not started, whether it is overdue, and who did it. This feeds the vertical SOW timeline (T6.6) and Track 4's delivery metrics (T4.4).

#### Schema (add to schema.sql)
```
horizon_projects.sow_task_matches (
  run_id TEXT REFERENCES horizon_projects.project_runs, task_id UUID REFERENCES horizon_projects.sow_tasks,
  organization TEXT, repository TEXT, pr_number BIGINT,
  confidence TEXT NOT NULL CHECK (confidence IN ('high','medium','low')),
  reason TEXT NOT NULL,                     -- one sentence citing PR title/commit evidence
  PRIMARY KEY (run_id, task_id, organization, repository, pr_number))
horizon_projects.sow_task_status (
  run_id TEXT REFERENCES horizon_projects.project_runs, task_id UUID REFERENCES horizon_projects.sow_tasks,
  as_of TIMESTAMPTZ NOT NULL,
  completion TEXT NOT NULL CHECK (completion IN ('done','partial','not_done')),
  completion_value DOUBLE PRECISION NOT NULL CHECK (completion_value IN (0, 0.5, 1)),
  timeline_status TEXT NOT NULL CHECK (timeline_status IN ('done','in_progress','not_started','overdue')),
  evidence_state TEXT NOT NULL CHECK (evidence_state IN ('supported','uncertain','none')),
  completed_at TIMESTAMPTZ,                 -- latest merged_at of high/medium matched merged PRs when done
  owner_pks TEXT[] NOT NULL DEFAULT '{}',   -- resolved authors of matched merged PRs (commit authors + PR author)
  rationale TEXT NOT NULL,
  PRIMARY KEY (run_id, task_id))
horizon_projects.sow_task_overrides (      -- written by leads/exec through T6.7; latest row per task wins
  override_id UUID PRIMARY KEY DEFAULT gen_random_uuid(), task_id UUID REFERENCES horizon_projects.sow_tasks,
  completion TEXT CHECK (completion IN ('done','partial','not_done')), owner_pks TEXT[],
  reason TEXT NOT NULL, set_by_pk TEXT NOT NULL, set_at TIMESTAMPTZ NOT NULL DEFAULT now())
```

#### Build
1. Candidate PRs per project: from `horizon_gt_features.gitea_pull_requests` in the project's repositories created inside the semester window, with their linked commit messages (`pr_linked_commit_messages`).
2. Claude call per project per run (prompt `horizon/pipeline/projects/prompts/sow_match_v1.md`, `prompt_version = "sow-match-v1"`): input = the task list (key, title, description, acceptance criteria, due date) and the PR list (number, title, body truncated to 1,500 chars, state, merged_at, commit messages truncated to 300 chars each). Forced tool output: `{"matches":[{"task_key","pr_number","repository","confidence","reason"}],"completion":[{"task_key","completion","rationale"}]}`. Rules in the prompt: a PR can match several tasks; only judge `done` when merged PRs cover the acceptance criteria; open PRs can only support `partial`; no match means `not_done`, with `evidence_state = none`, never a claim of failure. Split the PR list into batches of at most 150 PRs if needed.
3. Deterministic post-processing (pure functions, unit tested), never left to the LLM:
   - `completion_value`: done 1, partial 0.5, not_done 0.
   - `evidence_state`: supported if any high match, uncertain if only medium/low, none if no match.
   - `timeline_status`: done if completion = done; overdue if not done and `due_date < as_of`; in_progress if partial or a matched open PR exists; else not_started.
   - `completed_at`: latest `merged_at` among high/medium merged matches, when done.
   - `owner_pks`: union of `author_pk` of matched merged PRs and resolved `authentik_user_pk` of their commits.
   - The latest `sow_task_overrides` row for a task replaces completion/owners and records it in `rationale`.
4. Assets `sow_task_matches` and `sow_task_status`, each writing all of the run's rows in one transaction. Publishing, and the run's final status, is handled by T5.8.
5. Judgment cache (deliberate deviation, 2026-12-24): `horizon_projects.sow_match_judgments` stores each validated (task, evidence item) judgment, including "not linked" answers.
   - **Key.** The prompt version plus a SHA-256 of the prompt and tool schema, the task content (key, title, description, acceptance criteria, due date), and the evidence item. An evidence item is `evidence_kind`, `evidence_id` and a content hash; for a PR, that is org/repo/number plus title, body and commit messages. The key does not include the answering model, which is recorded on the row.
   - **What gets judged.** Only PRs with an unjudged pair are sent, with the full task list, and only their unjudged pairs are stored. Unchanged inputs therefore give identical links with no model call. A prompt change re-judges everything.
   - **Completion.** Completion is derived, not taken from the model. `done` needs a high-confidence matched PR merged as of the run; `partial` means any other matched PR is merged or open; otherwise the task is `not_done`. An open PR that merges later turns its task done without a new model call.
6. Direct commits as evidence (deliberate deviation, 2026-12-24). Some teams push straight to the default branch without PRs.
   - **Which commits count.** A single-parent commit on the default branch, inside the project's work window, at or before `as_of`. It must not be in `pr_linked_commit_messages`, and its subject must not name one of the repo's PR numbers.
   - **Matching.** These commits are matched by a separate prompt (`prompts/sow_commit_match_v1.md`, tool `sow_commit_match`) and cached as `evidence_kind='commit'`, with evidence id `org/repo@sha`.
   - **Storage.** Links go to `horizon_projects.sow_task_commit_matches`.
   - **Completion.** A linked commit counts as a merged PR: `merged_at` = `committed_at`, and its author is the owner.

#### Done when
- Unit tests for every deterministic rule above, including overrides and overdue.
- Mocked-Claude test that invalid task keys or PR numbers in the output are dropped and logged, not stored.
- `./nx run horizon-dag:check` passes.

### T5.5: Engineering flow metrics per project

#### Task
Compute weekly engineering-flow numbers for each project so the project page can show trends. These are raw metrics; T5.8 combines them with the other Track 5 metrics into the project health score (rubric project-health-v1, T5.1).

#### Schema (add to schema.sql)
```
horizon_projects.project_metrics (
  run_id TEXT REFERENCES horizon_projects.project_runs, project_pk TEXT NOT NULL,
  week_start DATE NOT NULL,                 -- Monday, America/New_York; one row per week since window_start
  metric_key TEXT NOT NULL, value DOUBLE PRECISION, missing_reason TEXT,
  evidence JSONB NOT NULL DEFAULT '{}',
  PRIMARY KEY (run_id, project_pk, week_start, metric_key))
```
T5.6 and T5.7 write to the same table with their own metric keys.

#### Metrics (per project per week, from T1.1 tables, project repositories only)
- `prs_opened`, `prs_merged`.
- `open_prs_end_of_week`: PRs open at the week's end.
- `median_open_pr_age_days`: median age of those open PRs at week end.
- `median_time_to_first_review_hours`: for PRs opened that week, hours from creation to the first submitted review by someone other than the author (NULL with reason `no_reviews` if none).
- `median_time_to_merge_hours`: for PRs merged that week, creation to merge.
- `prs_touched`: distinct PRs opened or merged that week (the health score’s Flow dimension needs at least 3).

#### Exact formulas
Notation:
- P = the project; R(P) = its repositories; tz = America/New_York; PRs = the `gitea_pull_requests` rows in R(P).
- Week w = [Monday 00:00, next Monday 00:00) in tz, with `week_start` = that Monday. Weeks run from the week containing window_start up to the week containing as_of.
- end(w) = min(next Monday 00:00, as_of). The current week is partial; set evidence.partial_week = true.
- A counting review = state in {APPROVED, REQUEST_CHANGES, COMMENT} by a login other than the PR author (compared case-insensitively).
- first_review(pr) = the earliest submitted_at of a counting review on pr.
- median = the middle value, or the mean of the two middle values for an even count.

Metrics per week w:
- prs_opened(w) = |{pr : created_at in w}|.
- prs_merged(w) = |{pr : merged and merged_at in w}|.
- open_prs_end_of_week(w) = |O(w)|, where O(w) = {pr : created_at < end(w) and (closed_at is NULL or closed_at ≥ end(w))}. Gitea sets closed_at when a PR is merged.
- median_open_pr_age_days(w) = median over pr in O(w) of (end(w) − created_at) in days, as a fraction. O(w) empty → NULL with reason `no_open_prs`.
- median_time_to_first_review_hours(w) = median over pr created in w of h(pr), where:
  - h(pr) = first_review(pr) − created_at in hours, if first_review(pr) ≤ as_of;
  - otherwise, if pr is still open at as_of, h(pr) = as_of − created_at in hours (still waiting);
  - otherwise (closed or merged with no review) pr is excluded. merged_prs_without_review_share in T5.6 covers those.
  - No eligible PRs → NULL with reason `no_reviews`.
  - Store the counts of reviewed, waiting and excluded PRs in evidence.
- median_time_to_merge_hours(w) = median over pr merged in w of (merged_at − created_at) in hours. None → NULL with reason `no_merged_prs`.
- prs_touched(w) = |{pr : created_at in w, or merged and merged_at in w}|. A PR opened and merged in the same week counts once. This is a real 0 when nothing happened.
Values are recomputed for every past week on every run, so late data such as a review added later can change earlier weeks; the page always shows the latest run.

#### Worked example (fixture)
Week of 2026-11-02, as_of 2026-11-08 23:59:
- PR #30: opened Mon 09:00, first review Mon 15:00, merged Tue 09:00;
- PR #31: opened Wed 10:00, no review, still open;
- PR #32: opened Thu 12:00, merged Thu 13:00 with no review.

Results:
- prs_opened = 3 and prs_merged = 2;
- median_time_to_first_review_hours = median(6 for #30, 109.98 for #31, still waiting) = 57.99; #32 is excluded;
- median_time_to_merge_hours = median(24, 1) = 12.5;
- open_prs_end_of_week = 1 (#31), with median_open_pr_age_days = 4.58;
- prs_touched = 3 (#30, #31 and #32; #30 and #32 were opened and merged that week but count once).

#### Build
Pure functions in `horizon/pipeline/projects/metrics_flow.py`; asset `project_flow_metrics`.

#### Done when
Unit tests with a fixture of PRs across 3 weeks covering each metric and week boundaries; `./nx run horizon-dag:check` passes.

### T5.6: Review quality metrics per project

#### Task
Add review-process metrics per project per week to `horizon_projects.project_metrics` (table from T5.5). These describe how code review works on the team; they are not build or production-quality measures.

#### Metrics (from `gitea_pr_reviews` and `gitea_pull_requests`)
- `merged_prs_without_review_share`: share of PRs merged that week with no submitted review from someone other than the author.
- `changes_requested_share`: share of PRs reviewed that week that received at least one REQUEST_CHANGES.
- `reviews_per_merged_pr`: submitted reviews on PRs merged that week divided by those PRs.
- `distinct_reviewers`: number of distinct reviewers active that week.
- `merged_prs_approved_share`: share of PRs merged that week that had an APPROVED counting review at or before the merge.

#### Exact formulas
Same notation as T5.5 (weeks, counting reviews, author excluded case-insensitively). Let M(w) = {pr : merged, merged_at in w}.
- merged_prs_without_review_share(w) = |{pr in M(w) : no counting review with submitted_at ≤ merged_at}| / |M(w)|. M(w) empty → NULL with reason `no_merged_prs`.
- changes_requested_share(w) = |{pr : ≥ 1 counting review submitted in w, and ≥ 1 REQUEST_CHANGES among them}| / |{pr : ≥ 1 counting review submitted in w}|. A denominator of 0 gives NULL with reason `no_reviews`.
- reviews_per_merged_pr(w) = Σ_{pr in M(w)} |{counting reviews on pr with submitted_at ≤ merged_at}| / |M(w)|. M(w) empty → NULL with reason `no_merged_prs`.
- distinct_reviewers(w) = |{reviewer identity : a counting review submitted in w}|. The identity is reviewer_pk, or the lower-cased login when the pk is NULL. This is a real 0 when there were no reviews.

- merged_prs_approved_share(w) = |{pr in M(w): a counting APPROVED review has submitted_at ≤ merged_at}| / |M(w)|. M(w) empty → NULL with reason `no_merged_prs`. An approval after merge does not count.

#### Worked example (fixture)
Using the T5.5 week:
- #30 had 1 APPROVED review before its merge and #32 had none → merged_prs_without_review_share = 1/2 = 0.5;
- reviews_per_merged_pr = (1 + 0) / 2 = 0.5;
- the only reviewed PR, #30, got an APPROVED review, so changes_requested_share = 0/1 = 0;
- distinct_reviewers = 1.
- merged_prs_approved_share = 1/2 = 0.5.
- A COMMENT by #31's own author does not count.

#### Build
Pure functions in `horizon/pipeline/projects/metrics_review.py`; asset `project_review_metrics`.

#### Done when
Unit tests for self-review exclusion, weeks with zero merges (NULL with reason `no_merged_prs`, not 0), and an approval submitted after the merge (does not count toward `merged_prs_approved_share`); `./nx run horizon-dag:check` passes.

### T5.7: Ownership and capacity metrics per project

#### Task
Show whether a project's code depends on one person and how much of the team is contributing, written to `horizon_projects.project_metrics` with `week_start` = the run's week.

#### Metrics (from `engineering_contribution` and `blame_commit_summary` (T2.5) for the latest complete `pipeline_runs` row per project repository at the project run's `as_of`, summed across the project's repositories; `member_commit_activity` (T2.6); and `project_members`. Never read `blame_records`, which T2.5 prunes.)
- `bus_factor_50`: smallest number of people whose combined eligible surviving lines exceed 50% of the project's eligible surviving lines.
- `top_owner_share`: largest single person's share of eligible surviving lines.
- `ownership_hhi`: Herfindahl index (sum of squared shares) across people.
- `active_contributors`: members with at least one `member_commit_activity` row in the project's repositories with `activity_at` in the 14 days before `as_of` (default-branch rows only when `eligible_lines_changed > 0`).
- `team_size_engineering`: number of members with role engineer or tech_lead.
- `unresolved_identity_share`: share of eligible lines whose author has no resolved Authentik pk (high values mean the other numbers are unreliable).

#### Exact formulas
Notation:
- R(P) = the project's repositories, each at its latest complete `pipeline_runs` row with completed_at ≤ as_of.
- L(p) = Σ line_count over `blame_commit_summary` rows (eligible = true) for resolved person p across R(P). This includes people who are not on the roster of P.
- U = Σ line_count over the same rows with authentik_user_pk NULL.
- T = Σ_p L(p) + U is all eligible surviving lines, and T_res = Σ_p L(p) is the resolved ones.

Metrics:
- bus_factor_50 = the smallest k such that, with people sorted by L(p) descending, Σ_{i ≤ k} L(p_i) > 0.5 · T. Ties do not change k. If even all resolved people do not exceed 0.5 · T → NULL with reason `too_many_unresolved`. T = 0 → NULL with reason `no_eligible_lines`.
- top_owner_share = max_p L(p) / T.
- ownership_hhi = Σ_p (L(p) / T_res)², ranging from 1/N to 1. T_res = 0 → NULL.
- unresolved_identity_share = U / T.
- active_contributors = |{p in project_members of P : some `member_commit_activity` row has repository in R(P), as_of − 14 days < activity_at ≤ as_of, and (source = 'pr_branch' or eligible_lines_changed > 0)}|.
- team_size_engineering = |{p in project_members of P : roles contain 'engineer' or 'tech_lead'}|.

#### Worked example (fixture)
L(A) = 600, L(B) = 300, L(C) = 50 and U = 50, so T = 1000 and T_res = 950.
- bus_factor_50 = 1, because 600 > 500;
- top_owner_share = 0.60;
- ownership_hhi = (600/950)² + (300/950)² + (50/950)² = 0.39889 + 0.09972 + 0.00277 = 0.50139;
- unresolved_identity_share = 0.05.

If instead U = 600 (L as above, T = 1550): the cumulative resolved lines are 600, 900 and 950, against a threshold of 775. k = 2, because 900 > 775.

#### Build
Pure functions in `horizon/pipeline/projects/metrics_ownership.py`; asset `project_ownership_metrics`.

#### Done when
Unit tests on a fixture (including ties for bus factor and a project with only unresolved authors); `./nx run horizon-dag:check` passes.

### T5.8: Risk flags, project read models and publishing

#### Task
Produce simple, explainable risk flags per project, build the website's project read models in `horizon_api`, and publish the Track 5 run atomically. This is the last step of every weekly project run.

#### Risk flags (calculation layer, add to schema.sql)
```
horizon_projects.project_risk_flags (
  run_id TEXT REFERENCES horizon_projects.project_runs, project_pk TEXT NOT NULL,
  flag_key TEXT NOT NULL, severity TEXT NOT NULL CHECK (severity IN ('info','warning','critical')),
  message TEXT NOT NULL, evidence JSONB NOT NULL,
  PRIMARY KEY (run_id, project_pk, flag_key))
```
Thresholds live in `horizon/pipeline/projects/risk_rules.yaml` (`rules_version = "risk-v1"`, provisional until T5.1 is approved). No LLM.
- `overdue_tasks`: at least 1 overdue task (warning); at least 3, or more than 25% of due tasks (critical).
- `no_sow`: no SOW 21 days after window_start (warning).
- `no_recent_merges`: no merged PR in the last 14 days (warning).
- `review_bottleneck`: median time to first review above 72 hours for 2 consecutive weeks (warning).
- `single_owner`: `bus_factor_50 = 1` and engineering team size at least 3 (warning).
- `unresolved_identities`: `unresolved_identity_share > 0.2` (info: other numbers may be unreliable).
Each message is one sentence a project lead can act on and cites the numbers.

#### Exact formulas for the flags
Notation:
- today = local_date(as_of) in America/New_York.
- D = the tasks with due_date < today; Over = {t in D : timeline_status = 'overdue'}.
- The thresholds are the values in `risk_rules.yaml` (shown here as the v1 defaults).

Flags:
- overdue_tasks: critical if |Over| ≥ 3 or (|D| > 0 and |Over| / |D| > 0.25); otherwise warning if |Over| ≥ 1; otherwise no flag.
- no_sow: has_sow is false and today ≥ window_start + 21 days.
- no_recent_merges: today ≥ window_start + 14 days and no PR in R(P) has merged_at in (as_of − 14 days, as_of].
- review_bottleneck: in both of the last two complete weeks (not the partial current week), median_time_to_first_review_hours is non-null and > 72.
- single_owner: bus_factor_50 = 1 and team_size_engineering ≥ 3.
- unresolved_identities: unresolved_identity_share > 0.20.

Summary numbers:
- tasks_total = |all tasks|; tasks_due = |{t : due_date ≤ today}|;
- tasks_done = |{cv = 1}|, tasks_partial = |{cv = 0.5}| and tasks_overdue = |Over|;
- percent_complete = Σ cv(t) over all tasks / tasks_total (0 when there are no tasks), using overrides as in T5.4.

#### Worked example (fixture)
Using the 5 tasks of the T4.4 example with today = 2026-11-08: D = {T1, T2, T3, T4} and Over = {T3, T4}, because both are not done and past due. |Over| / |D| = 0.5 > 0.25, so overdue_tasks is critical.
- percent_complete = (1 + 1 + 0.5 + 0 + 1) / 5 = 0.70.
- tasks_due = 4, tasks_done = 3, tasks_partial = 1 and tasks_overdue = 2.

#### Read models (add to schema.sql, schema `horizon_api`; written only by the publish step)
```
horizon_api.project_summaries (                  -- one row per project per published run; powers the project list and access checks
  run_id TEXT NOT NULL, season_type TEXT NOT NULL, season_year INT NOT NULL, as_of TIMESTAMPTZ NOT NULL,
  project_pk TEXT NOT NULL, friendly_name TEXT NOT NULL, window_start DATE NOT NULL, window_end DATE NOT NULL,
  has_sow BOOLEAN NOT NULL,
  tasks_total INT NOT NULL, tasks_due INT NOT NULL, tasks_done INT NOT NULL, tasks_partial INT NOT NULL,
  tasks_overdue INT NOT NULL, percent_complete DOUBLE PRECISION NOT NULL,  -- sum(completion_value) / tasks_total, 0 when no tasks
  risk_counts JSONB NOT NULL,                    -- {"info":0,"warning":2,"critical":0}
  member_pks TEXT[] NOT NULL,                    -- everyone on the project (for "can this user see it")
  leadership_pks TEXT[] NOT NULL,                -- project lead + tech leads (findings and overrides)
  PRIMARY KEY (run_id, project_pk))
CREATE INDEX project_summaries_members ON horizon_api.project_summaries USING GIN (member_pks);

horizon_api.project_detail (                     -- one document per project per published run; powers the left column of the project page
  run_id TEXT NOT NULL, project_pk TEXT NOT NULL, document JSONB NOT NULL, PRIMARY KEY (run_id, project_pk))

horizon_api.project_sow_timeline (               -- one document per project per published run; powers the right-rail timeline
  run_id TEXT NOT NULL, project_pk TEXT NOT NULL, document JSONB NOT NULL, PRIMARY KEY (run_id, project_pk))
```
`project_detail.document` (camelCase, returned unchanged by the API):
```
{"runId":"...","asOf":"ISO","projectPk":"...","friendlyName":"...",
 "metrics":{"weeks":["2026-09-07", ...],                  -- week_start Mondays, oldest first
            "series":{"prs_merged":[3,5,...],"median_time_to_first_review_hours":[12.5,null,...], ...},
            "labels":{"prs_merged":"PRs merged", ...},"units":{"prs_merged":"PRs", ...}},
 "ownership":{"busFactor50":2,"topOwnerShare":0.41,"activeContributors":4,"teamSizeEngineering":5,"unresolvedIdentityShare":0.03},
 "riskFlags":[{"key":"overdue_tasks","severity":"warning","message":"...","evidence":{...}}],
 "findings":[{"findingId":"...","type":"milestone_risk","severity":"warning","summary":"...","taskKeys":["M2-T3"],"prRefs":[{"repository":"...","number":41}],"reviewStatus":"open"}]}
```
`project_sow_timeline.document`:
```
{"runId":"...","asOf":"ISO","projectPk":"...",
 "sow":{"sowId":"...","fileName":"...","uploadedAt":"ISO"} or null,
 "progress":{"total":18,"done":7,"partial":2,"notStarted":6,"overdue":3,"percentComplete":0.44},
 "tasks":[{"taskId":"...","taskKey":"M1-T1","title":"...","description":"...","acceptanceCriteria":"...","milestone":"...",
           "dueDate":"2026-10-02","dueDateSource":"stated","sourceRef":"p.3, section 2.1",
           "timelineStatus":"done","completion":"done","evidenceState":"supported","completedAt":"ISO",
           "owners":[{"userPk":"123","name":"..."}],
           "matchedPrs":[{"repository":"...","number":41,"title":"...","url":"...","merged":true,"mergedAt":"ISO","confidence":"high","reason":"..."}],
           "override":{"completion":"done","reason":"...","setBy":"...","setAt":"ISO"} or null}]}
```
Tasks are ordered by `dueDate` ascending (nulls last), then `sort_order`. Owner names come from `horizon_gt_features.project_members`.

#### Publish step (asset `publish_projects`; runs after T5.4 to T5.7 and, when present, T5.9)
1. Set `project_runs.status = 'computed'` once all calculation assets succeeded.
2. In ONE transaction: delete any existing read-model rows for this `run_id` (idempotent re-publish); insert one row per project into each of the three tables (batches of 500); upsert `horizon_api.publications` for (`projects`, season) with `run_id`, `as_of`, `previous_run_id`; set `project_runs.status = 'published'`, `published_at`.
3. On any error roll back, set the run `failed` with the reason, keep the previous publication, and let T7.2 alert.
4. Track 4's ranking run (T4.1) reads the publication made here, so in the weekly job this asset must finish before `ranking_run` starts (T7.3).

#### Asset checks
- One summary, one detail and one timeline row per non-archived project after publish.
- `percent_complete` between 0 and 1; `tasks_done + tasks_partial <= tasks_total`.
- Every `document` validates against the pydantic models in `horizon/pipeline/projects/read_models.py` (T6.3 uses the same field names).

#### Done when
- Unit tests per risk rule (including boundaries) and for the document builders (task ordering, owner names, override placement, empty-SOW project).
- Integration test against the local debug Postgres for atomic publish and rollback, as in T4.5.
- `./nx run horizon-dag:check` passes.

### T5.9: Claude weekly SOW findings per project

#### Task
Once per run, have Claude write up to five short findings per project about delivery against the SOW (for example a milestone at risk, scope that no PR touches, work done that is not in the SOW), stored for exec and project leads to review. Findings never change task status or scores and never create Gitea issues.

#### Schema (add to schema.sql)
```
horizon_projects.sow_findings (
  finding_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id TEXT REFERENCES horizon_projects.project_runs, project_pk TEXT NOT NULL,
  finding_type TEXT NOT NULL CHECK (finding_type IN ('milestone_risk','uncovered_scope','unplanned_work','evidence_gap','other')),
  severity TEXT NOT NULL CHECK (severity IN ('info','warning','critical')),
  summary TEXT NOT NULL, task_ids UUID[] NOT NULL DEFAULT '{}', pr_refs JSONB NOT NULL DEFAULT '[]',
  model TEXT NOT NULL, prompt_version TEXT NOT NULL,
  review_status TEXT NOT NULL DEFAULT 'open' CHECK (review_status IN ('open','accepted','dismissed')),
  reviewed_by TEXT, reviewed_at TIMESTAMPTZ)
```

#### Build
- Input to Claude: the task list with this run's status, evidence state and due dates; this run's risk flags (T5.8); PRs merged in the last 14 days that matched no task. Forced tool output with the fields above (task keys and PR numbers, mapped back to ids in code; drop any reference that does not exist).
- Prompt `horizon/pipeline/projects/prompts/sow_findings_v1.md`: every finding must cite at least one task or PR, use cautious language ("no matching PR found" not "not done"), at most 5 findings, at most 50 words each. (2026-12-03: `sow-findings-v2` also names tasks by title in summaries, never by task key; keys stay in `task_keys`.)
- Asset `sow_findings`.

#### T5.9 staged implementation contract
- T5.9 owns the private `sow_findings` SQL table and the four additive private `project_runs` provenance fields: baseline run ID, baseline-frozen timestamp, analysis input SHA-256, and findings manifest. T5.8 reuses these fields and the pure typed snapshot contracts in `projects/analysis_contracts.py`.
- The registered asset depends on the typed T5.8 `project_risk_flags` key. Until T5.8 exists, its only registration is a `SourceAsset` explicitly marked `external_unimplemented`; no risk values or empty-success result are synthesized. The isolated T5.9 SQL acceptance test supplies a named typed-and-digested risk boundary fixture only.
- Before any model call or finding write, T5.9 verifies the immutable business run, frozen baseline marker, persisted analysis SHA-256, sorted nonarchived project roster, and canonical digest of the exact SQL risk rows. It uses the actual fresh T5.3 fetch proof and T5.3 parser/T5.4 task, match and status rows; every current-run match must reference one of the exact selected task IDs for the same project. Only each risk flag's key, severity and message reach the provider; its private evidence stays in SQL and the input digest. It never changes tasks, scores, health or public documents.
- A private per-project manifest distinguishes `complete` (including an actually validated zero-finding response) from `no_sow` (proven by the successful current source fetch, with no model call). Missing or failed fetch evidence is not a no-SOW result. Findings rows and the terminal manifest commit in one transaction; a same-business-run replay validates the SQL rows and digests without repeating a model call.
- Provider execution is bounded to two total attempts, SDK retries disabled, four active calls maximum and a finite timeout. Invalid schema/caps reject the complete response. Unknown task/PR references are discarded, citationless findings are dropped, PR identity includes organization and repository privately, and public mapping must expose only `org/repo` plus number. No model-selected number or task state is stored.
- T5.8's frozen deterministic Risk formula includes validated open `evidence_gap` categories. Claude cannot assign a score or task status, but those validated categories can indirectly influence that future deterministic dimension; findings remain review suggestions rather than proven defects.

#### Done when
Mocked-provider reference/cap tests, registered actual T5.3/T5.4 inputs with only the named typed T5.8 boundary fixture, valid zero versus no-SOW proof, terminal no-call replay, SQL digest/tamper rejection, atomic rollback, no task or score mutation, and `./nx run horizon-dag:check` with zero skipped tests. The feature acceptance does not close the actual T5.8 risk-producer, health, publisher, weekly/API/UI or native-browser gate.

## Track 6 — Horizon API and website

Owner: Taran

- [T6.1](#t61-horizon-web-app-shell) Horizon web app shell
- [T6.2](#t62-horizon-rest-api-foundations-and-ranking-endpoints) Horizon REST API: foundations and ranking endpoints
- [T6.3](#t63-horizon-rest-api-project-and-sow-timeline-endpoints) Horizon REST API: project and SOW timeline endpoints
- [T6.4](#t64-rankings-page) Rankings page
- [T6.5](#t65-member-ranking-detail-page) Member ranking detail page
- [T6.6](#t66-project-page-with-the-vertical-sow-timeline) Project page with the vertical SOW timeline
- [T6.7](#t67-corrections-sow-task-overrides-and-calibration-notes) Corrections: SOW task overrides and calibration notes
- [T6.8](#t68-event-shortlist-builder) Event shortlist builder
- [T6.9](#t69-tech-lead-suggestions-for-a-new-project-prototype) Tech lead suggestions for a new project (prototype)

### T6.1: Horizon web app shell

#### Task
Create the Horizon website as a new Nx project, with sign-in, navigation and the shared layout every later page uses. It reads only from the Horizon REST API (`horizon/server`, T6.2 and T6.3); it never talks to Supabase, People Portal or Claude directly.

#### Build
- New Nx project `horizonui` at `horizon/web`: React 18, TypeScript, Vite, Tailwind, React Query, React Router. Copy tooling conventions (ESLint config, Vitest, Tailwind setup) from `peopleportal/webui`. Targets: `serve`, `build`, `lint`, `test`.
- Sign-in: Authentik OIDC authorization-code flow with PKCE using `oidc-client-ts`. Vite env: `VITE_HORIZON_OIDC_ISSUER`, `VITE_HORIZON_OIDC_CLIENT_ID`, `VITE_HORIZON_API_URL`. Send the access token as `Authorization: Bearer` on every API call. The provider is set up in T7.1; until then use a mocked auth context in tests.
- API client: one typed module `src/api/client.ts` with TypeScript types generated from the API's OpenAPI schema (`openapi-typescript` against `GET /api/v1/openapi.json`); every response has the envelope `{data, meta}` described in T6.2. Use React Query with the publication `runId` in query keys so data refreshes when a new weekly run is published.
- After sign-in call `GET /api/v1/me` and keep `{userPk, name, isExec, projects:[{projectPk, friendlyName, isLeadership}]}` in a React context.
- Layout: left navigation with "Rankings" (only when `isExec`) and "Projects"; top bar with a semester selector (from `GET /api/v1/semesters`) and the user menu.
- Shared components: data table (sorting, pagination), score bar (0 to 100), status badge, freshness label built from `meta` ("Data as of Sun Nov 8, published 2h ago"; shows a "Stale" badge when `meta.stale` is true), empty, loading and error states (error messages come from the API error body), and a 403 page.
- Routes: `/rankings`, `/rankings/members/:userPk`, `/rankings/shortlist`, `/projects`, `/projects/:projectPk`, `/projects/lead-matching`. Pages are placeholders until T6.4 to T6.9.

#### Done when
- `./nx run horizonui:lint`, `./nx run horizonui:test`, `./nx run horizonui:build` pass.
- Tests: non-exec users do not see Rankings and get the 403 page on `/rankings`; unauthenticated users are redirected to sign-in; the freshness label renders the stale state.

### T6.2: Horizon REST API: foundations and ranking endpoints

#### Task
Build the Horizon REST API in `horizon/server` (FastAPI) on top of the published read models in Supabase, and implement the ranking endpoints (exec board only).

#### How Tracks 4 and 5 lay out the data you read
The pipeline runs weekly. Each run calculates in private schemas (`horizon_ranking`, `horizon_projects`) and then publishes into the `horizon_api` schema in one transaction. The API reads ONLY `horizon_api` (plus `horizon_gt_features.project_members` for `/me`); never query the calculation schemas, so a half-finished run can never reach a user.
- `horizon_api.publications (domain, season_type, season_year) -> run_id, as_of, published_at, previous_run_id`. Domains: `ranking` (latest weekly ranking), `ranking_final` (the exec-finalized ranking, if any), `projects` (latest project run). This is the first query of every request: it tells you which run to read.
- `horizon_api.ranking_leaderboard`: one flat row per ranked member per published run (name, project, role, comparison group and label, status, overall score, coverage, rank in group, tenure, `bucket_scores` JSONB). Indexed for list queries by `(ranking_run_id, role, comparison_group, status, rank_in_group)` and for history by `(authentik_user_pk, as_of DESC)`.
- `horizon_api.ranking_member_detail`: one ready-made JSON `document` per member per run (member, overall, buckets with metrics, explanation, history). Its exact shape is in T4.5; the API returns it as-is.
- `horizon_api.project_summaries`, `project_detail`, `project_sow_timeline`: the same pattern for projects (T5.8), used in T6.3.
- Old runs stay in these tables, so passing an older `run` id returns that week's data.

#### Database access
- psycopg 3 `AsyncConnectionPool` from `HORIZON_API_DATABASE_URL`, which uses the Supabase transaction pooler (port 6543) and the read-only role `horizon_api_reader` (created in T7.1, SELECT on `horizon_api` and `horizon_gt_features.project_members` only). Set `prepare_threshold=None` because the transaction pooler does not support prepared statements.
- Every endpoint does at most three indexed queries: resolve the run from `publications`, read the rows, and (for lists) a `count(*)` with the same filter.
- SQL lives in `horizon/server/app/queries/*.sql` files loaded at startup; no ORM.

#### API conventions (apply to T6.3 to T6.9 too)
- Base path `/api/v1`. JSON, camelCase. OpenAPI at `/api/v1/openapi.json`, docs at `/api/v1/docs`.
- Season parameter `season=FALL-2026` (default: the latest season in `publications`).
- Run parameter `run=current` (default; the `ranking` or `projects` publication), `run=final` (the `ranking_final` publication; 404 if none) or a specific run id.
- Response envelope: `{"data": ..., "meta": {"runId","asOf","publishedAt","isFinal","stale"}, "page": {"limit","offset","total"}}` (`page` only on lists). `stale` = `published_at` older than 8 days.
- Errors: `{"error": {"code": "not_found|forbidden|bad_request|unavailable", "message": "..."}}` with the matching HTTP status. Never reveal whether a project exists to someone who cannot see it (404, not 403).
- Pagination: `limit` (default 50, max 200) and `offset`.
- Caching: `ETag` = runId (+ user pk for filtered lists) and `Cache-Control: private, max-age=300`; answer `If-None-Match` with 304.
- Auth: the `current_user` and `require_exec` dependencies from T7.1 (`horizon/server/app/auth.py`). Every `/api/v1/rankings*` request writes one row to `horizon_access.audit_log` (T7.1).

#### Endpoints in this feature
- `GET /api/v1/me` -> `{userPk, name, isExec, projects:[{projectPk, friendlyName, isLeadership}]}` from `horizon_gt_features.project_members` for the current season.
- `GET /api/v1/semesters` -> distinct seasons in `publications`, newest first, with which domains are published.
- `GET /api/v1/rankings/runs?season` (exec) -> published ranking runs of the season for the run selector: `[{runId, asOf, isFinal, isCurrent}]` (from `ranking_leaderboard` distinct runs joined to `publications`).
- `GET /api/v1/rankings?season&run&role=engineer|tech_lead&projectPk&status&limit&offset` (exec) -> rows from `ranking_leaderboard`: `{userPk, name, projectPk, projectName, role, comparisonGroup, comparisonGroupLabel, status, overallScore, coverage, rankInGroup, rankedInGroup, tenureSemesters, bucketScores}`. Order: comparison group, then ranked rows by rank, then unranked rows by name.
- `GET /api/v1/rankings/members/{userPk}?season&run` (exec) -> `[document, ...]` from `ranking_member_detail` (a list, because someone on two projects has two documents). 404 if the member is not in that run.

#### Build
- App layout: `horizon/server/app/main.py`, `db.py`, `auth.py` (T7.1), `models.py` (pydantic response models that import the read-model field names from `horizon/pipeline/ranking/read_models.py` and `projects/read_models.py`), `routers/rankings.py`, `routers/me.py`, `queries/`.
- Add Nx targets `test` (pytest) and `lint` (ruff) to `horizon/server/project.json`.

#### Done when
- pytest against the local debug Postgres seeded by `horizon/server/tests/fixtures/horizon_api.sql` (two published runs of one semester, one final): non-exec gets 403 on every ranking endpoint; `run=current|final|<id>` resolves correctly; pagination and ordering; 304 on matching ETag; `stale` computed correctly; audit rows written.
- `./nx run horizonserver:test` and `./nx run horizonserver:lint` pass.

### T6.3: Horizon REST API: project and SOW timeline endpoints

#### Task
Add the project endpoints to the Horizon REST API, reading the project read models that Track 5 publishes. Visible to members of that project and to exec.

#### What Track 5 publishes (read only these)
- `horizon_api.publications` row for domain `projects` names the current project run.
- `horizon_api.project_summaries`: one flat row per project per run with progress counts (`tasks_total`, `tasks_due`, `tasks_done`, `tasks_partial`, `tasks_overdue`, `percent_complete`), `risk_counts`, `has_sow`, and the access arrays `member_pks` and `leadership_pks` (GIN-indexed).
- `horizon_api.project_detail.document`: weekly metric series, ownership numbers, risk flags and findings (shape in T5.8).
- `horizon_api.project_sow_timeline.document`: SOW info, progress and the ordered task list with owners and matched PRs (shape in T5.8).
- Live, not published: `horizon_projects.sow_task_overrides` (corrections made through T6.7 after the run). Read it only to show "pending" overrides; the read role gets SELECT on that one table (T7.1).

#### Access rule (one query)
Exec sees every project. Anyone else sees a project only when their pk is in `member_pks` of the current summary row: `WHERE run_id = $run AND ($is_exec OR member_pks @> ARRAY[$user_pk])`. Not visible means 404.

#### Endpoints
- `GET /api/v1/projects?season&run` -> rows from `project_summaries`: `{projectPk, friendlyName, windowStart, windowEnd, hasSow, tasksTotal, tasksDue, tasksDone, tasksPartial, tasksOverdue, percentComplete, riskCounts, isLeadership}`; ordered by friendly name; `meta` from the `projects` publication.
- `GET /api/v1/projects/{projectPk}?season&run` -> `{summary, detail}` where `summary` is the row above and `detail` is `project_detail.document`. Remove `detail.findings` unless the user is exec or in `leadership_pks`.
- `GET /api/v1/projects/{projectPk}/sow-timeline?season&run` -> `project_sow_timeline.document`, plus for each task a `pendingOverride` filled from `sow_task_overrides` rows set after the run's `as_of` (latest per task), so a correction shows immediately as "pending next run".
- `GET /api/v1/projects/{projectPk}/history?season` -> `[{runId, asOf, percentComplete, tasksOverdue, riskCounts}]` across the season's published runs (from `project_summaries`), for a progress-over-time chart.

#### Done when
- pytest with the fixture database for: access rule (member, non-member gets 404, exec), findings hidden from non-leadership, pending overrides merged, run selection, ETag/304.
- `./nx run horizonserver:test` passes.

### T6.4: Rankings page

#### Task
Build `/rankings` in `horizonui` for the exec board, on top of `GET /api/v1/rankings` and `GET /api/v1/rankings/runs` (T6.2).

#### Build
- Filters (kept in the URL query string): semester, role (engineer / tech lead), project (engineers only), run selector (current, final if it exists, or any listed run with its date).
- Table columns map directly to the API rows: rank in group, name, project, role, overall score (score bar), coverage %, status badge, and one small bar per bucket from `bucketScores` with a tooltip showing the bucket label and score. Bucket labels and weights come from the first member detail document or a static map of rubric v1 (`src/rubric.ts`).
- `insufficient_data` and `group_too_small` rows appear after ranked rows, greyed, with no score and a tooltip explaining the status.
- Header: freshness label from `meta`, rubric version, "Provisional" or "Final" badge.
- Engineers are compared within their project, so when role = engineer, group rows by `comparisonGroupLabel` with a sub-header per project; tech leads are one club-wide list.
- Row click goes to `/rankings/members/:userPk?season=...&run=...` (same run).

#### Done when
Component tests with mocked API responses for: grouping by comparison group, unranked rows ordering, filter changes update the URL and refetch, run selector; `./nx run horizonui:lint`, `test` and `build` pass.

### T6.5: Member ranking detail page

#### Task
Build `/rankings/members/:userPk` so an exec can see exactly why a member got their score. It renders the `document` from `GET /api/v1/rankings/members/{userPk}` (T6.2, shape in T4.5) without recomputing anything.

#### Build
- If the API returns two documents (member on two projects), show a project switcher.
- Header from `document.member` and `document.overall`: name, role, project, overall score, "2 of 5 engineers on Project X" (rank, rankedInGroup, comparisonGroupLabel), coverage, status.
- Explanation box from `document.explanation`, labelled "Generated explanation of the numbers below"; show `dataGaps` as a list; if `generated` is false, label it "Summary (automatic)".
- One section per `document.buckets[]`: label, weight, score, note, then each metric: label, raw value formatted by `unit` (lines, files, commits, PRs, hours, ratio as %, rating as "2.6 / 3", semesters), percentile, and the missing reason in words (map reason codes such as `no_review_requests` to sentences in `src/copy/missingReasons.ts`). Evidence: PR numbers link to Gitea, SOW task keys link to the project page timeline.
- Trend chart from `document.history` (score and rank over the semester's published runs).
- A "Flag for calibration" button (enabled in T6.7).

#### Done when
Component tests for missing metrics, insufficient-data members (no score, reasons shown), two-project switcher, unit formatting and evidence links; lint/test/build pass.

### T6.6: Project page with the vertical SOW timeline

#### Task
Build `/projects` and `/projects/:projectPk`. The main feature is a vertical progress timeline of SOW tasks in a right-hand rail, rendered from `project_sow_timeline.document` via `GET /api/v1/projects/{projectPk}/sow-timeline` (T6.3, shape in T5.8).

#### Build
- `/projects`: one card per row of `GET /api/v1/projects`: name, progress bar (`percentComplete`), overdue count, risk badges from `riskCounts`, "No SOW yet" when `hasSow` is false, freshness label.
- `/projects/:projectPk` (desktop: two columns; mobile: timeline below the main content).
  - Left (wide), from `GET /api/v1/projects/{projectPk}`: summary numbers, risk flags (`detail.riskFlags`), weekly charts from `detail.metrics` (PRs merged per week, median time to first review, median open PR age; x axis = `weeks`), ownership numbers (`detail.ownership`), findings (`detail.findings`, only present for exec and leadership) and a progress-over-time chart from `/history`.
  - Right rail (about 360 px, sticky): "SOW progress" header with an overall bar (`progress.percentComplete`, done / total, overdue count), then the vertical timeline of `tasks` in the order given. Each node: status icon and colour from `timelineStatus` (done: green check; in_progress: blue half circle; not_started: grey circle; overdue: red), title, due date (or "No date"), owner names, and an expand toggle showing description, acceptance criteria, `sourceRef`, matched PRs with confidence and reason, and the override (applied) or `pendingOverride` ("pending next run"). A "Today" marker sits between past and future due dates.
- Empty state when `sow` is null: explain that the project lead uploads the SOW in People Portal and link to the team page.

#### Done when
Component tests for status rendering, ordering with undated tasks, today marker placement, pending override display, empty state and the hidden findings panel; lint/test/build pass.

### T6.7: Corrections: SOW task overrides and calibration notes

#### Task
Let people fix what the automation gets wrong, with an audit trail, without editing published data. Corrections are stored in calculation-layer tables and picked up by the next weekly run.

#### Endpoints (`horizon/server`)
- `POST /api/v1/projects/{projectPk}/sow-tasks/{taskId}/override` with `{completion?: "done"|"partial"|"not_done", ownerPks?: [str], reason: str (required)}`. Allowed for users in that project's `leadership_pks` (current `project_summaries` row) and exec. Check that `taskId` belongs to the project's current timeline document. Inserts into `horizon_projects.sow_task_overrides`; returns the stored override. T5.4 applies it from the next run; until then T6.3 shows it as `pendingOverride`.
- `GET /api/v1/projects/{projectPk}/sow-tasks/{taskId}/overrides` -> history of overrides for the task.
- `POST /api/v1/rankings/calibration-notes` with `{rankingRunId, userPk, projectPk, agrees, comment, suggestedChange?}` (exec only). Check the member exists in that run's leaderboard. Inserts into `horizon_ranking.calibration_notes`.
- `GET /api/v1/rankings/calibration-notes?run` (exec) -> notes for a run.
- Writes use a second pool from `HORIZON_API_WRITER_DATABASE_URL` with the role `horizon_api_writer` (T7.1: INSERT on exactly these two tables, SELECT on what the checks need). Reads stay on the read-only pool.

#### Web (`horizonui`)
- Timeline task detail: "Correct this" form (status, owners chosen from project members, required reason) for leadership and exec; on success, refetch the timeline.
- Member detail page: "Flag for calibration" dialog (agree or disagree, comment, optional suggested change).

#### Done when
API tests: an engineer on the project cannot override, another project's lead cannot, reason required, task from another project rejected, audit fields set; web tests for both forms; all checks pass.

### T6.8: Event shortlist builder

#### Task
Let the exec board build a shortlist of members for an exclusive event from the published ranking.

#### Build
- API: `GET /api/v1/rankings/shortlist-candidates?season&run&role&minScore&minCoverage&projectPk&minTenure&limit&offset` (exec, audited). One query on `horizon_api.ranking_leaderboard` for the resolved run, filtered on `status = 'ranked'` and the given minimums; returns the leaderboard rows plus email (join `horizon_gt_features.project_members`).
- Page `/rankings/shortlist`: the filters, a table of candidates with bucket scores, checkboxes to build a shortlist in the browser, and CSV export (name, email, role, project, score, rank in group, run date). Shortlists are not stored in this version.

#### Done when
API and component tests for the filters and the CSV contents; checks pass.

### T6.9: Tech lead suggestions for a new project (prototype)

#### Task
Prototype a tool that, given a new project's SOW, suggests past tech leads who fit it. Exec only; lower priority than T6.1 to T6.7.

#### Build
- API `POST /api/v1/lead-matching` with SOW text (or a PDF upload, extracted server-side): Claude extracts required skills (forced tool output `{"skills":[str], "domains":[str]}`); the client can edit the lists and call `POST /api/v1/lead-matching/candidates` with them.
- Candidates: members ranked as tech lead in any `ranking_final` publication, plus engineers with `rank_in_group = 1` in the current publication. Evidence per candidate: latest overall score and rank (from `ranking_leaderboard`) and the file types they own most lines of (from `horizon_gt_features.eligible_file_ownership`, grouped by extension), matched against the skills list. Show fit, gaps and evidence; nothing is stored.
- Page `/projects/lead-matching` with editable skill chips and the candidate list.

#### Done when
API tests with a mocked Claude client; a component test that editing skills re-ranks candidates; checks pass.

## Track 7 — Access, operations and discovery

Owner: Yash

- [T7.1](#t71-access-control-for-horizon-data) Access control for Horizon data
- [T7.2](#t72-run-monitoring-retries-and-safe-backfills) Run monitoring, retries and safe backfills
- [T7.3](#t73-weekly-pipeline-schedule-and-deployable-container) Weekly pipeline schedule and deployable container
- [T7.D](#t7d-claude-skills-use-case-discovery) Claude Skills use case (discovery)

### T7.1: Access control for Horizon data

#### Task
Make sure only the right people can see Horizon data: rankings for the exec board only; a project's pages for that project's members and exec. This covers sign-in for the API (T6.2) and the database roles the pipeline and API use in Supabase.

#### Build
1. Authentik: document the exact click-path in `horizon/docs/auth-setup.md` to create an OAuth2/OpenID provider and application "Horizon" (public client, PKCE, redirect URIs for local and production, scopes `openid profile email` plus a groups claim). Confirm the claim that lists group names and that the exec group appears as `ExecutiveBoardMembers` (see `peopleportal/server/src/config.ts`). Add `HORIZON_OIDC_ISSUER` and `HORIZON_OIDC_CLIENT_ID` to `horizon/.env.example`.
2. `horizon/server/app/auth.py`: verify the bearer JWT with the issuer's JWKS (cache keys, refresh on unknown `kid`), check `iss`, `aud`, `exp`; map the subject to the Authentik user pk; `is_exec` = groups claim contains `ExecutiveBoardMembers`. Dependencies: `current_user`, `require_exec`. Project access is checked in T6.3 against `horizon_api.project_summaries.member_pks`.
3. Database roles (document the one-time `CREATE ROLE ... LOGIN PASSWORD` commands in `auth-setup.md`; put all GRANTs in `schema.sql` so they re-apply):
   - `horizon_pipeline`: owns every Horizon schema; used by Dagster through `HORIZON_DATABASE_URL` (direct connection or session pooler, port 5432, because publish transactions are long).
   - `horizon_api_reader`: USAGE on `horizon_api`, SELECT on all its tables (and `ALTER DEFAULT PRIVILEGES` so new ones follow); SELECT on `horizon_gt_features.project_members`, `horizon_gt_features.eligible_file_ownership` and `horizon_projects.sow_task_overrides`. Nothing else. Used by the API through `HORIZON_API_DATABASE_URL` (transaction pooler, port 6543).
   - `horizon_api_writer`: INSERT (and SELECT) on `horizon_projects.sow_task_overrides` and `horizon_ranking.calibration_notes` only. Used by T6.7 through `HORIZON_API_WRITER_DATABASE_URL`.
4. Audit log: `horizon_access.audit_log (id BIGSERIAL PRIMARY KEY, at TIMESTAMPTZ NOT NULL DEFAULT now(), user_pk TEXT NOT NULL, endpoint TEXT NOT NULL, params JSONB NOT NULL, allowed BOOLEAN NOT NULL)` in `schema.sql`; INSERT granted to `horizon_api_reader`. FastAPI middleware writes a row for every `/api/v1/rankings*` request, allowed or denied.
5. Supabase public API: enable row level security on every table in `horizon_gt_features`, `horizon_projects`, `horizon_ranking`, `horizon_api` and `horizon_access`, add no policies for `anon` or `authenticated`, revoke all on those schemas from `anon` and `authenticated`, and confirm none of them is listed under the project's exposed API schemas. RLS also applies to `horizon_api_reader` and `horizon_api_writer`, so give each an explicit `USING (true)` policy on exactly the tables it is granted. Never use FORCE ROW LEVEL SECURITY; the owner role `horizon_pipeline` is not subject to RLS.

#### Done when
- pytest for token validation (expired, wrong audience, bad signature, unknown kid refresh), exec detection and audit rows.
- An SQL test script `horizon/server/tests/test_grants.sql` run against the local debug Postgres proves: the reader can SELECT `horizon_api.ranking_leaderboard` but not `horizon_ranking.metric_values`; the writer can INSERT an override but cannot UPDATE or DELETE one; `anon` can read nothing.
- A manual check recorded in the PR: a Supabase anon-key request to a Horizon table is denied.
- `./nx run horizonserver:test` and `./nx run horizon-dag:check` pass.

### T7.2: Run monitoring, retries and safe backfills

#### Task
Make pipeline failures visible and make sure a broken source never publishes a misleading ranking or project status.

#### Build
- Retries: add `RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL)` to every asset that calls Gitea, Authentik, People Portal or Claude.
- Alerts: a Dagster run-failure sensor that posts to a Slack incoming webhook (`HORIZON_SLACK_WEBHOOK_URL`) with job name, failed step, error first line and a link to the Dagster run. Also alert when a ranking run or project run ends `failed`.
- Freshness checks (asset checks): `projects` and `gitea_pull_requests` retrieved within the last 8 days; every project repository has a complete `pipeline_runs` row within 8 days; survey and SOW sources retrieved within 8 days.
- Publication gate: T4.1 already fails a ranking run when sources are stale; add the same gate to `horizon_projects.project_runs` (status `failed` with reason) so the website keeps showing the last good run with a stale label.
- Backfill: document in `horizon/docs/operations.md` how to recompute a ranking or project run for a past `as_of` (run config), why it is safe (new run id, older runs untouched), and how to re-run a single repository.

#### Done when
Tests for the sensor message formatting and the project-run gate; `./nx run horizon-dag:check` passes.

### T7.3: Weekly pipeline schedule and deployable container

#### Task
Run the whole pipeline automatically once a week in the right order, so each run ends with Track 5 and then Track 4 published to `horizon_api`, and package it so it can be deployed (the host is not decided yet).

#### Weekly order (Sunday 23:59 America/New_York)
1. `weekly_sources` job: T1.1 project sources and pull requests, T3.4 survey answers, T5.3 SOW documents.
2. One blame/ownership run per project repository (RunRequests from T1.1's helper), at most 4 in parallel.
3. `weekly_projects` job, started by a sensor once every repository run of step 2 has finished (or the 8-day freshness rule in T7.2 allows the missing ones): T5.3 `project_run` and `sow_tasks`, T5.4 to T5.7, T5.8 `project_risk_flags`, T5.9 `sow_findings`, then T5.8 `publish_projects`.
4. `weekly_ranking` job, started by a run-status sensor when `weekly_projects` succeeds: T4.1 `ranking_run` (it records the project run just published), T4.2 to T4.6, then T4.5 `publish_ranking`.
If step 3 fails, step 4 still runs against the previous project publication (T4.4 then uses that older run) so rankings are not blocked; T7.2 alerts on the failure.

#### Build
- Jobs and sensors as above in `horizon/pipeline/definitions.py`; `ScheduleDefinition(cron_schedule="59 23 * * 0", execution_timezone="America/New_York")` on `weekly_sources`; every run tagged `horizon/week=<ISO week>` and `horizon/season=FALL-2026` so a week's runs can be found together.
- Each publish step is idempotent (T4.5, T5.8), so re-running a failed week from the Dagster UI is safe.
- `horizon/Dockerfile` (Python 3.11 slim, git, the pipeline package with `[pipeline,orchestration]` extras) and `horizon/docker-compose.yml` running `dagster-webserver` and `dagster-daemon` with a Postgres-backed Dagster instance (`dagster.yaml`); the same image runs the FastAPI server with a different command. All secrets come from env.
- Document in `horizon/docs/operations.md`: env vars, outbound access needed (Gitea, Authentik, People Portal, Supabase, Anthropic API), the persistent volume for Dagster storage, and how to re-run one week.

#### Done when
- Tests that the schedule has the right cron and timezone, that the projects sensor waits for repository runs, and that the ranking sensor fires after `weekly_projects` succeeds and also after it fails.
- `docker compose up` locally starts the webserver and daemon and the schedule appears in the UI (screenshot in the PR).
- `./nx run horizon-dag:check` passes.

### T7.D: Claude Skills use case (discovery)

#### Task
Write a one-page proposal at `horizon/docs/claude-skills-proposal.md` for how Claude Skills could help the exec board use Horizon (for example a skill that answers "who should lead project X?" or "summarise this week's project risks" from the Horizon API). No production code.

The proposal must state: the user (exec board, project leads), 2 to 3 concrete questions they would ask, which existing Horizon API endpoints each answer would use, what data must never be exposed (rankings to non-exec, survey respondents), and one acceptance test per question.
