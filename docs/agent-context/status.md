> **Current state (2026-12-05):** the two sections below supersede
> [`handoff-2026-12-04.md`](handoff-2026-12-04.md). The Authentik roster + database SOW plan is
> built, the Actions Authentik secret works, and scheduled runs are split into `pool` and `signals`.

## Data flow page and run history — 2027-01-02

- **Run history is kept.** The nightly run used to throw away everything Dagster recorded. With `DAGSTER_HOME` set it now keeps 90 days.
- **Two read-only pages served under Vercel**, proxied through Tailscale Funnel on port `8443` (updated 2027-01-02 at Yash's request): the Horizon data flow page (`pipeline/data_flow/`) at `/dagster-ui` and read-only Dagster at `/dagster`. How to read them: [`docs/data-flow.md`](../data-flow.md).
- **Twelve stages instead of 21 groups.** Groups had clashing numbers and links that ran backwards. Now every stage reads only from earlier ones, and a test keeps it so. Asset names, jobs and results did not change.

## Project switches, missed runs and new SOWs — 2027-01-01

- **Projects can be left out** (`pipeline/project_settings.yaml`). `in_horizon: false` stores the project as archived when the pool reads the roster, and every later stage already skips archived projects: no collection, no model calls, no page, no ranking. Enosys AI and Structora are off because neither has a repository on Gitea (Yash).
- **Projects without a progress list.** `progress_list: false` drops any SOW before it is stored, and the site no longer asks for one. IonQ is set this way: it is a research project with its own process (Yash). Its members are still ranked, and its tech leads score 0 for delivery.
- **Missed runs are caught up.** The December 31 run was skipped because Authentik did not answer one check, and the next date was four days away. `run-pipeline.sh` now asks again twice, 20 minutes apart, and a date that did not publish stays due every night until one run does (`last-complete`).
- **A new SOW needs no hand-written note.** Horizon drafts a glossary for a project that has none, and every unproven task gets a second look on its own. Measured in [`docs/sow-matching.md`](../sow-matching.md): 63 of 70 answers match the hand-tuned ones, up from 58, and the other 7 show too little credit. Stored judgments did not change.

## Ranking rubric v3 — 2027-01-01

How it works: [`docs/member-ranking.md`](../member-ranking.md). Engineer weights are the same as v2. Tech leads are now 60% team delivery, 20% reviews, 10% consistency, 5% own code, 5% club engagement (Yash: keeping the project on pace is their job).

- **Dates.** Two projects had a team end date three days after they started, so their consistency and review numbers were empty. Ranking now runs every project to the last day of classes at least, as SOW matching already did (`academic_calendar.work_window`). The project page shows the corrected end date.
- **Code** counts only this semester, and counts code written as well as code still there. Shared commits are split between co-authors. Merge commits count for nobody: history leaves them out, so their lines used to be "still there" without ever being "written".
- **Delivery** for engineers is their share of the finished tasks. The old number was 100% for almost everyone.
- **Ties.** Scores are whole numbers and equal scores share a rank (1, 2, 2, 4), like US News.
- **Reviews** show a dash and count for nobody on a team that recorded too little. This Fall that is every team: only tech leads and project leads reviewed.
- **Only merged work counts.** Consistency used to count commits from open and closed PRs. They now count only when the PR was merged, into any branch: one team collects its PRs on a shared branch that later goes to main.
- **No repository.** Checked on Gitea 2027-01-01: two Fall projects have an organization with no repositories. Both are now left out of Horizon (see above). A project with an empty organization that is not left out says that no Gitea repository is linked to Horizon.
- **Everyone is ranked** (Yash, 2027-01-01). A part nobody in the group has data for is set aside; a part only some are missing scores 0 for them. So a project without a repository is ranked on club engagement alone, and a tech lead without a SOW scores 0 for delivery.
- **Zero scores zero.** A tie at 0 used to score up to half the points.
- **Without a repository** SOW completion is now missing, not 0, because nothing could be checked.
- **No schema change.** Update the API and the pipeline together.
- **Known gap:** merged experiment configs and results are not source code, so research work like that is not credited.

## Commits are linked to members with Gitea push records (T1.3) — 2027-01-01

- **Rules** (`pipeline/identity.py`, [`docs/commit-authors.md`](../commit-authors.md)): club email, then the Gitea account that first pushed the commits, then the pull request author. Names are never compared and nobody links authors by hand.
- **New:** asset `gitea_pushed_commits` (`GET /repos/{owner}/{repo}/activities/feeds`) and check `identity_coverage`, which warns when more than 10% of a repository's code has no known author. It replaces `git_identity_mappings_need_review`, which warned about every single unlinked author.
- **Checked on prod Gitea, read-only:** all 658 commits of Fall 2026 are linked. The push rule agreed with all 38 authors it could be compared with by full name.
- **Known gap:** work committed before a repository moved to Gitea has no push record. In one project, about a quarter of the surviving code stays unlinked for that reason.
- No schema change and no new setting. It takes effect at the next pool run after deploying.

## SOW completion follows proof — 2026-12-31

Finished projects read as "in trouble". The raw Gemini answers showed why: links changed from run to run on the same work, one project lost all 33 links to a garbled repository name, dates Horizon suggested were treated as deadlines, and winter break counted as inactivity.

- **Matching prompts** `sow-match-v3` and `sow-commit-match-v2`: judge the outcome, not the wording; every link must rest on the evidence.
- **Project notes** (`pipeline/projects/prompts/projects/<season>-<year>/<project>.md`): vocabulary, how work landed, and what is kept outside the repository. They must not contain PR numbers or verdicts. A first draft did, and the model credited another project's PR #39 with this project's work; a test now blocks that. Editing a note re-judges only its project.
- **Proof check** (`pipeline/projects/proof.py`, `prompts/sow_proof_v1.md`): a second call asks, five tasks at a time, what proves each task. Code checks that every quote is really in the evidence. Only a proven link stays `high`, which is what makes a task done. This stopped bug fixes from counting as user testing.
- **Signals:** risk rules `risk-v2` (no critical overdue flag from suggested dates, no inactivity flag during breaks), findings `sow-findings-v3` (missing evidence is something to confirm), rubric `project-health-v4` (only SOW-stated dates can be past-due gaps).
- **Limits.** Work that leaves no trace in a repository (user testing, demos, papers) stays "not found" until a person confirms it. Two fresh judgments of the same work can still differ by one or two tasks; stored judgments do not change between runs.
- **Quota.** A first run after a prompt change makes about 5 to 8 matching and proof calls per project with a statement of work, on top of the usual findings and ranking calls. The free tier allows 500 a day for `gemini-3.5-flash-lite`.

## Matching retrieves evidence and learns from corrections — 2026-12-31

- **Retrieval** (`pipeline/projects/retrieval.py`): the proof check now gets, for each task, the evidence, repository documents and past corrections that fit it best. Ranking combines keywords with Gemini embeddings. Vectors are plain arrays in Postgres, so no extension is needed. If embeddings fail, the run continues with keywords only. Retrieval suggests; it never hides something the first pass linked.
- **Corrections** (`scripts/corrections.py`): a recorded answer overrides that task's status and becomes an example for similar tasks, in any project. Use `--outside` when the work left no trace in the repository, so it does not teach the model to credit missing evidence. See [`docs/sow-matching.md`](../sow-matching.md).
- **Schema, additive:** `horizon_gt_features.repository_documents`, `horizon_projects.text_embeddings` and `sow_task_overrides.is_example`. Run `init-db.sh` when deploying. Documents are collected in the pool stage.
- **Proof rules added:** when the strongest proof is still open, a merged helper beside it cannot make the task done. Any task the first pass linked gets a second look if it was not proven.
- **After the semester.** Once the last day of classes has passed, runs raise no risk flags and write no findings, because nobody is left to act on them. The web app now says "Unconfirmed" and "Confirmed" instead of "Overdue" and "Complete": the number is the share of tasks with proof, not the state of the project. `corrections.py finish PROJECT` closes a delivered project in one step.
- **Risk trend is stable.** Part of `project-health-v4`: it counts only rule-based flags, not the findings the model wrote. The same work had scored 82 and then 71 because the model split its findings differently.
- **What was measured.** 60 tasks, compared with one reading of the repositories that no project lead has checked: 52 agreed without retrieval or notes, 53 with retrieval, 58 with retrieval and the project notes. Evidence from the wrong project was never credited.

## Tech lead matching removed — 2027-01-01

Yash decided to drop it. It only ever offered the top engineer of each project and recognized seven languages. The page, `POST /api/v1/lead-matching` and its model call are gone, so the API server needs no model key. Old links open the dashboard. The pipeline still stores `file_type_evidence` with each ranking row; no schema changed.

## "What Changed This Week" shows one row per project — 2027-01-01

- The dashboard card was a grid of sentences. It now has one row per project with health, SOW tasks confirmed and pull requests, before and after. Task names are inside the row. Projects that got worse come first.
- `GET /api/v1/portfolio` has a new field, `projectChanges`, with every stored comparison by project. `changes` is unchanged; the demos still use it.
- A note appears when the health rubric changed between the two snapshots, because some moves then come from the scoring.
- Risks are no longer compared after the semester. Flags stop being raised then, and the card had called that "Risk cleared".

## Unranked members say why — 2026-12-31

54 of 96 members had "insufficient data", because people commit with personal emails, and two projects have no repository in Gitea. T1.3 above links the commits.

- **Reasons:** the rankings API returns `statusReason`, and the web app shows "No code repository" or "No linked commits".
- **Side effect:** health scores can move, because ownership is now measured on commits that had no owner before. One project's largest owner went from 6% to 80% of the code.
- **Dropped connections** (`pipeline/safe_http.py`): a connection Gitea drops mid-reply is now retried like a timeout. It used to end the whole pool run.

## GitHub workflows removed; the homelab runs the pipeline — 2026-12-28

- Yash decided that LLM signals and snapshots are generated only on the homelab. `.github/workflows/pipeline.yml` and `ci.yml` were deleted, so pull requests no longer run tests automatically. Run the commands in the README's Test section before merging.
- `docs/github-actions.md` became [`docs/scheduled-pipeline.md`](../scheduled-pipeline.md).
- `run-pipeline.sh` now blanks the source settings for the signals stage. Without that, signals preflight refused to start on the homelab. Checked on the server: preflight fails with the settings visible and passes with them blanked. A full scheduled run has not happened yet; the next is 2026-12-31.

## Snapshot calendar and the nightly homelab run — 2026-12-28

- **Calendar.** The dashboard's "View portfolio as of" dropdown is now a month calendar (`webui/src/features/portfolio/SnapshotCalendar.tsx`). Only days with a published snapshot can be chosen, and it also shows on phones, where the dropdown was hidden. Days are read from the API's snapshot labels; if a label has no full date, the old dropdown is used.
- **Project links keep the chosen snapshot.** They used `periodId`, which the published project page ignores, so it always opened the latest run. They now pass `run`. Project pages also show dates in New York time, like the rankings.
- **Nightly run.** `deploy/homelab/run-pipeline.sh` piped its calendar gate through `tee /dev/stderr`, which fails under systemd, so every night ended as "Not a pipeline day." with a success status. No scheduled homelab run had started before this fix. A failing gate now fails the unit.

## Direct commits count as SOW evidence — 2026-12-24

Yash decided on 2026-12-24 that commits pushed straight to a repo count as evidence, the same way PRs do. The trigger was one project whose repos have no PRs, only direct commits, and which showed 0 of 14 tasks done.

- **Which commits (`pipeline/projects/commit_evidence.py`).**
  - A commit counts when it is on the default branch, has one parent, falls inside the project's work window, is dated at or before `as_of`, and belongs to no PR.
  - A commit also does not count when its subject names one of the repo's PR numbers (`#N`).
  - Merge commits and PR commits are excluded, so nothing is counted twice.
- **Matching.**
  - The commits go through their own prompt (`prompts/sow_commit_match_v1.md`, tool `sow_commit_match`), in batches of up to 200.
  - The calls use the same per-project isolation, retry and fail-closed rules as PR matching.
  - Judgments go into `sow_match_judgments` with `evidence_kind='commit'` and evidence id `org/repo@sha`.
  - Links are stored in `horizon_projects.sow_task_commit_matches`, which is new and private, in the same transaction as the PR links.
- **Completion.**
  - A linked commit counts like a merged PR: its `committed_at` is the merge time.
  - `derive_completion` and `build_status` use PRs and commits together.
  - `sow_status_integrity` takes `completed_at` from both.
  - `sow_matches_integrity` rejects any commit link that is not a real default-branch commit of a repo in that project.
- **Checked on a copy of the local data (Gemini).**
  - 203 candidate commits produced 28 commit links. The project with no PRs went from 0/14 done to 4 done and 6 partial.
  - A second pass made 0 model calls and produced the same links.
  - Both integrity checks passed.
- **Not changed.** Member delivery in ranking (`metrics_delivery.py`) still reads PR matches only.

## SOW breakdown runs once per semester — 2026-12-24

Yash's decision on 2026-12-24 is that the SOW breakdown runs once a semester. Progress for the rest of the semester is measured against those tasks, and the
rule that every teaching week needs a task stays.

- **Prompt pinned per season (`horizon_projects.sow_breakdown_seasons`).**
  - The first `sow_tasks` run of a season pins the current `sow-breakdown-vN` (`pin_season_prompt`).
  - Every task-selection query (T5.3, T5.4, T5.8, T5.9, checks, publish) compares against
    `horizon_projects.breakdown_prompt_version(season_type, season_year, default)` instead of the code constant.
  - A later prompt change therefore applies from the next semester on. A SOW that arrives late is broken down with the season's pinned prompt; old prompt files stay on disk (`prompt_path`).
- **Revised SOWs are held (`horizon_projects.sow_revisions`).**
  - When a project already has a complete breakdown this semester and a different file arrives, `sow_documents` keeps the broken-down document current and records the new file as held.
  - It does not write the new file into `sow_files` and logs a warning.
- **Admin override (`scripts/sow_freeze.py`).**
  - `status` shows the pinned prompt and the held revisions.
  - `accept --project X` accepts a held revision. The next pool run makes it current, and the next signals run breaks it down.
  - `pin-prompt --version sow-breakdown-vN` moves a whole season to another prompt, so every SOW is broken down again.
- **Checked on a copy of the local data.** After the schema applied, Fall 2026 pinned `sow-breakdown-v4` and selection returned exactly the published run's 85 tasks.
- **Test isolation.** Three `tests/test_t53_assets_db.py` tests now use their own season years, because they read every current SOW of a season. The file passes 11/11 on a fresh database.

## Stable, cached T5.4 matching — 2026-12-24

- **Why.** Gemini is nondeterministic. Two matching runs on the same data shared only 24% of their links, and that churn reached the project health scores. The product owner approved a cache.
- **Judgment cache (`horizon_projects.sow_match_judgments`, new and private).**
  - Each row stores one validated judgment for one (task, evidence item) pair. "Not linked" answers are stored too.
  - The key has three parts:
    - the prompt contract: `prompt_version` plus a SHA-256 of the prompt text and tool schema;
    - a hash of the task content: key, title, description, acceptance criteria and due date;
    - the evidence item: `evidence_kind` (`pull_request` today, commits later), `evidence_id` (`org/repo#n`) and a hash of its title, body and commit messages as sent.
  - The answering model (often the `gemini-3.5-flash-lite` fallback) is recorded on the row but is not part of the key.
- **Matching.**
  - Only PRs with an unjudged pair go to the model, still with the full task list. Only their unjudged pairs are stored, and a stored judgment always wins.
  - A new or edited PR is the only one judged. An edited or new task re-judges only its own pairs. A prompt change re-judges everything.
  - A malformed answer is never cached, so those pairs are asked again on the next run.
  - New judgments and the run's links commit in one transaction, and the links are read back from the stored judgments.
  - New metadata: `pairs`, `cached_pairs`, `judged_prs`, `judged_pairs`, `unjudged_pairs`, `cache_hit_rate` and `answered_models`, in total and per project.
- **Completion is deterministic.**
  - `done` needs a high-confidence matched PR merged as of the run. `partial` means any other matched PR is merged or still open. Otherwise the task is `not_done`.
  - The model's completion answers are no longer used. On the two published local runs this rule agreed with them on 167 of 170 task statuses.
  - An open PR that later merges turns its task done with no model call.
  - `sow_task_status` derives completion again from the persisted links and fails closed if the result differs from the matching asset's output.
- **Live check (throwaway copy of the local DB).**
  - Pass 1 made 4 calls and judged 2,926 pairs into 75 links. All 4 calls were answered by the fallback model.
  - Pass 2 made 0 calls and produced identical links and statuses.

## LLM calls survive Gemini overloads and stop losing answers silently — 2026-12-24

- **Client (`pipeline/llm.py`).**
  - Four attempts per model with jittered backoff, about 2–16 s apart.
  - A `MALFORMED_FUNCTION_CALL` answer is retried.
  - A `MAX_TOKENS` answer reports `stop_reason="max_tokens"` even when a function call is present.
  - Usage records thinking and cached tokens.
  - `thinking(client, "low")` sets Gemini's thinking level, which now also counts against the output limit. It is used for matching, findings and explanations.
- **Matching (`sow_task_matches`).**
  - No model call for a project with no candidate PRs.
  - Output limit raised from 4096 to 16384 tokens. A cut-off batch is split in half instead of dropped.
  - One client per asset.
  - A project the provider refuses is retried once, 90 s after the others. If it is still refused, the asset fails closed before writing.
  - Metadata gives per-project candidates, calls, splits and dropped batches. A project with candidates but no match logs a warning.
- **Breakdown retries.** Retries are now plain user turns that name the actual validation error. The rejected function call is no longer replayed, which Gemini 3 refuses without its thought signature, and an assistant-final turn is no longer used, which Claude refuses. A cut-off answer is never kept.
- **Explanations.** Concurrency rose from 4 to 8. When Gemini's client has already retried an overload, `explain` falls back instead of retrying it again.

## Calmer project health (v3), local-run fixes and no publication history card — 2026-12-23

- **Rubric `project-health-v3`** (proposed, see `docs/project-health-rubric.md`). Measures score
  gradually instead of 100/50/0. A dimension is the mean of its measures, not the worst one. Small
  samples and non-teaching weeks are skipped, and PRs merged is paced by teaching weeks. The web
  app says "Watch" / "Needs attention" instead of "At risk" / "Off track".
- **Fixes found in a full local run:**
  - `automation.py` subsets `blame_ownership` before execution, so resources no longer conflict.
  - Re-running `sow_documents` keeps `sow_files.uploaded_at` when the file is unchanged.
  - `sow_fetch_integrity` checks a signals run against the pool's source proof.
- **Web app.** The project page no longer shows the "Publication history" card.

## Source health and write guards — 2026-12-05

- Pool preflight now stops on unhealthy upstream health/connection/protection errors with a
  dedicated skip result; credential and configuration failures remain failures. Mid-pool
  protection aborts remain visible failures and cannot write a complete pool marker.
- Gitea's shared pagination helper now routes through `safe_http`. Existing source assets stage
  complete listings before persistence; write helpers use a single transaction per asset, while
  repository blame manifests become complete only after every persistence asset succeeds.
- Actions maps only exit 78 to a successful pool job with `skipped=true`, and gates signals on that
  output. Fakes-only verification: full suite 692 passed / 70 skipped; Ruff and workflow YAML parse
  passed. No production service or database was contacted.

## Two-stage scheduled pipeline — 2026-12-05

- Split scheduled execution into `pool` and `signals` jobs. Pool gathers upstream data and writes a
  complete marker after all repository manifests pass; signals receives only database and LLM
  settings, requires a fresh unconsumed marker, and records pool provenance on project runs.
- Dispatch modes are `check`, `pool`, `signals` and `run`. Signals reads SOW metadata and file bytes
  from persisted tables and has local guards instead of Authentik, Gitea, People Portal and git
  resources. See `docs/github-actions.md` for configuration and job boundaries.
- No production endpoints or credentials were used during implementation.

## Scheduled runs without People Portal — 2026-12-04

Branch `pipeline-without-peopleportal` (from `main` 63c68f9). Decided by Yash on 2026-12-04.

- **Roster from Authentik.** Scheduled runs accept `HORIZON_ROSTER_SOURCE=authentik` (the workflow
  default via the repository variable `HORIZON_ROSTER_SOURCE`). That mode needs only the Authentik
  URL and token; the People Portal settings become optional. `peopleportal` keeps its old checks.
- **SOWs stored in the Horizon database.** Private table `horizon_projects.sow_files` (additive DDL,
  no `horizon_api` grant). `scripts/upload_sows.py <folder> [--map sow_map.json]` loads files keyed
  by Gitea org and reports inserted/replaced/unchanged. `AuthentikRosterClient` reads that table in
  the `HORIZON_SOW_DIR` export shape; `HORIZON_SOW_DIR` still overrides it for local runs.
- **Stored SOWs are never wiped by a missing source.** `SowSourceUnavailable` (no source configured,
  database unreadable or empty for the season, People Portal unreachable or 5xx) makes
  `sow_documents` keep current rows and report `source_unavailable`. A source that answers with an
  empty list still retires current rows.
- **Unreadable SOW files reuse the latest completed breakdown** for the same SOW and SHA, from any
  prompt version, reported as `reused_stale_breakdowns`. No completed breakdown means that project
  fails as before.
- Surveys stay empty in Authentik mode; rubric v2 has no survey buckets.
- **Live state, 2026-12-04.** Prod People Portal has no `HORIZON_SERVICE_TOKEN` and its
  `/api/horizon/*` routes redirect to login, so People Portal mode cannot work yet. People Portal's
  own Authentik token reads users and groups (200) and is now in local `horizon/.env`; the old
  Horizon token was expired. `horizon_projects.sow_files` exists in Supabase (no `anon` or
  `authenticated` access) and holds the six Fall 2026 SOWs (Agroecology, Amazon Kuiper, Booz Allen
  Hamilton, Children's National, Enosys v1.2, MITRE); IonQ and Structora have none. Local
  `python -m pipeline.automation --check` in Authentik mode passes every preflight line.
- The Actions secret `HORIZON_AUTHENTIK_API_TOKEN` already works: a one-request ping from Actions
  on 2026-12-05 (run 47489431520) returned 200. No secret changes are needed.
- **Next:** merge this branch (and `work-2026-12-04` for repository discovery), dispatch `check`,
  then `run`.

## Free Vercel/Render deployment preparation — 2026-12-03

## Repositories outside project orgs are found automatically — 2026-12-04

- **Problem.** `project_repositories` only listed each project's own Gitea org. Agroecology Lab's
  org is empty; the team works in `rparikh6/Agroecology-Lab-OARS-Project` (67 PRs), so it was
  published as "No code yet". Children's National also works in `eriedy/CNH-F26-TackleVision`
  besides its org repos.
- **Fix: automatic discovery** (`pipeline/repository_discovery.py`). Each source run also searches
  every Gitea repository (the token is a Gitea admin). It attaches a personal, non-fork, non-empty
  repository to project P when its owner is on P's roster, at least 2 of its owner and
  collaborators are P's members, they are more than half of those people, no other project ties,
  and it was updated after P's window started. On 2026-12-04 live data this attaches the two
  repositories above (15/15 and 6/6 members) and skips one-person sandboxes and forks. Near misses
  (tie, owner not a member, minority) are logged and listed in `unclear_outside_org` metadata.
- **Overrides.** `pipeline/project_repositories.yaml` has `include` (project name → owner/repo) and
  `exclude` lists for when the rule is wrong. A missing included repository fails the run.
- **Provenance.** `project_repositories.source` (additive column): `org`, `discovered` or
  `configured`.
- **Takes effect** on the next source run. **Tests:** `tests/test_outside_org_repositories.py`;
  pipeline suite 704 passed; the T1.1 fixture run persisted `source`.

## Source credential follow-up — 2026-12-04

- User requested reuse of the existing local Authentik token, explaining its expiration config
  was changed. Copied that token into the GitHub Actions secret `HORIZON_AUTHENTIK_API_TOKEN`
  without displaying its value. A fresh authenticated `GET /api/v3/core/users/` still returned
  HTTP 403 with JSON detail `Token invalid/expired`; successful roster access is not verified.
- User supplied `https://corp.appdevclub.com/org/people`. Set the GitHub Actions variable and
  local `.env` setting `HORIZON_PEOPLEPORTAL_BASE_URL=https://corp.appdevclub.com`; `/org/people`
  is the UI path. Unauthenticated Horizon API endpoint requests redirect to `/api/auth/login`.
- Actions still lacks `HORIZON_PEOPLEPORTAL_SERVICE_TOKEN`. No full pipeline rerun or data write
  was started while that source credential remains absent.

## Manual pipeline refresh attempt — 2026-12-03

- User requested a pipeline trigger. Dispatched `Horizon pipeline` on GitHub `main` with
  `mode=run`: https://github.com/SuperNova-W/horizon/actions/runs/47258929973.
- Calendar and dependency installation passed. Configuration preflight stopped before source
  ingestion, model calls or database writes because Actions is missing secret
  `HORIZON_AUTHENTIK_API_TOKEN`, variable `HORIZON_PEOPLEPORTAL_BASE_URL`, and secret
  `HORIZON_PEOPLEPORTAL_SERVICE_TOKEN`. Existing published snapshots were unchanged.
- Add those source settings, then dispatch `mode=run` again. The existing local Authentik token
  previously returned HTTP 403; do not copy that invalid token into Actions as a workaround.

## Free Vercel/Render deployment — 2026-12-03

- User explicitly requested frontend deployment to Vercel and backend deployment to Render,
  using computer use and free hosting only. This supersedes the older no-hosting scope for this task.
- Prepared `render.yaml` with one Free Python API service, no Render database/disk/worker,
  `.python-version` for Python 3.11 and `webui/vercel.json` with a production build and SPA routing.
  The API proxy rewrite uses the observed Render hostname.
- Frontend lint/build/production checks pass. The API imports without Dagster and its existing
  process-health/OpenAPI endpoints pass. See `docs/deployment.md` for settings and cost controls.
- User requested Brave; existing GitHub sign-in worked there for both hosting accounts.
  Render `horizon-api` is live at `https://horizon-api-utf6.onrender.com` on a Free instance in Ohio.
  The Render workspace is Hobby with no card on file. Vercel's RoadLens scope is Hobby; the
  frontend import selects Vite with root directory `webui`.
- The deployment source includes the current local activity, SOW, project-signal and weekly-change
  work, plus the two unpublished local commits with their original authorship. Integration-test
  call-count assertions now account for the SOW teaching-week coverage retry. Pipeline tests:
  695 passed / 2 skipped; API: 109 passed / 4 fixture-only skips; web: 209 passed plus production
  build/fixture-exclusion checks. No live database migration or pipeline execution was run.
- The Vercel API rewrite targets the observed Render hostname and disables rewrite caching.
  PR #2 is merged; main commit `63c68f9682ef201cb65bc3f7acff100bc8ef7601` passed CI and is
  live on Render. The frontend is live at `https://horizon-livid-gamma.vercel.app`.
- The user resumed the existing Horizon Supabase Free project and explicitly approved storing
  the local database connection as `HORIZON_API_DATABASE_URL` in Render. Environment deploy
  `dep-dc92ifvavr4c73brbk0g` succeeded at approximately 21:46 New York time. Supabase is Healthy;
  a read-only `anon` connection verified Fall 2026 project and ranking publications. The prior
  pooler ENOTFOUND error was caused by the paused project and has cleared.
- Verified HTTP 200 through Vercel for semesters, portfolio, projects and ranking-run endpoints.
  Brave shows eight dashboard projects, 42 open PRs and populated member rankings. Existing
  snapshots remain stale: projects November 15, rankings November 21. Missing activity fields
  and weekly changes need a new pipeline publication. No live schema migration/materialization
  was run by the hosting repair. Temporary test PostgreSQL clusters were stopped and removed.


## Four-day GitHub Actions pipeline — 2026-12-03

- User requested an automatic pipeline refresh every four days at 11:59 p.m. New York time,
  using People Portal's service API. `.github/workflows/pipeline.yml` ticks daily in
  `America/New_York`; its date gate starts December 7, 2026 and preserves the interval across
  months, years and DST. Manual dispatch defaults to read-only prerequisite checks.
- `pipeline/automation.py` reuses the existing source, per-repository, project and ranking jobs.
  It verifies this execution's repository manifests and logical publication ledgers; repository
  freshness is evaluated after fanout. ERROR checks stop publication, WARN checks remain warnings,
  and scheduled repository runs omit blame pruning. No daemon or app hosting is needed.
- 30 focused tests and all four real Dagster job configurations validated. Working local Gitea
  and Gemini credentials and the existing database connection were copied into encrypted Actions
  secrets. Live verification still needs People Portal service credentials, a working Authentik
  token. The resumed database connection now works locally and from Render; no live full-pipeline
  run was started.
- Scheduling was merged in `SuperNova-W/horizon` PR #1 after Python/web CI and secret scanning
  passed. The workflow is active on GitHub `main`. Read-only check run `47177691023` passed its
  calendar job, installed dependencies and stopped before data writes because the People Portal
  URL/service token and Authentik token are missing from Actions. The database connection also
  now connects after the user resumed Supabase. The application updates were subsequently
  published in PR #2 using an isolated worktree; the original workspace edits are preserved.
  See `docs/github-actions.md` for variables, secrets and manual checks.

## Week-over-week project changes, stored in Postgres — 2026-12-03

- **New stage `horizon_projects/project_weekly_changes`** (group `14_project_health`, after health,
  before publication; `pipeline/projects/weekly_changes.py` + `weekly_changes_asset.py`). It is an
  addition to T5.8 that is not in the 41 specs.
  - Health, SOW tasks and risk flags are compared with the **baseline**: the last published run of
    the season whose `as_of` is before this run's New York calendar week. A Sunday run compares with
    the previous Sunday; a midweek rerun still compares with last Sunday.
  - PR activity (merged, opened, open at week end, median time to first review and to merge)
    compares the latest complete week with the week before, inside the same run.
  - A new SOW breakdown gives one "broken down again" row instead of false task diffs. A rubric
    change suppresses the score comparison.
- **Tables (additive).** `horizon_projects.project_weekly_changes` (private, one row per comparison,
  including zeros and unchanged values, for analytics) and `horizon_api.project_weekly_changes`
  (public copy, anon SELECT). `publish_projects` copies the rows in its publication transaction; the
  publication digest is unchanged, so earlier publications still replay.
- **Dashboard.** `GET /api/v1/portfolio` returns up to 12 notable lines in `changes` and a new
  `changesState` (`computed`, `no_baseline`, `unavailable`). If the table is missing, the portfolio
  still loads with `unavailable`. The card text now describes the computed changes.
- **First run.** Publications from before this change have no rows, so the first run after
  deployment shows "no earlier snapshot" plus activity changes; full comparisons start a week later.
- **Tests.** `tests/test_weekly_changes.py`, `tests/test_weekly_changes_db.py`, the T5.8 end-to-end
  chain (now runs the stage and checks the public copy), and `server/tests/test_portfolio_changes_api.py`.
## Dashboard activity connected to pipeline publications — 2026-12-03

- Source ingestion now captures open PR count and oldest open PR timestamp, paginated open
  issues (excluding PRs), and branches with commits ahead of the default branch. Counts are
  stored per source run in the additive private `repository_activity` table.
- Project analysis freezes the latest completed source snapshot at its cutoff; the publisher
  includes this activity in each immutable project detail document. The portfolio API reads
  those fields instead of hardcoding three dashboard cards to NULL.
- Missing repository coverage or failed optional reads stays NULL; observed zeros remain zero.
  Older publications retain their weekly Open PRs fallback and unavailable new metrics. New
  source ingestion and project publication are required to populate the new fields.
- Verification: the T1.1 source fixture persisted activity through the real assets; the
  registered T5.8 chain published it and the portfolio HTTP endpoint returned it. API tests
  (109), web tests (209), lint, build and production-output checks passed. The full pipeline run had 642 passed,
  25 skipped and two existing SOW integration assertions expecting one model call where the
  weekly-coverage retry now makes two (`test_t53_assets_db`, `test_t54_sow_matching_db`).
  Verification used disposable local databases and synthetic sources; no live run was started.

## Cleaner risk flags and findings panels — 2026-12-03

- **Web UI.** The project page's Risk flags and Findings panels were redesigned
  (`webui/src/features/projects/ProjectSignals.tsx`). Each item has a title, a severity dot and
  muted detail text, sorted by severity, with severity counts in the panel header.
- **Task names, not keys.** Finding chips show task titles taken from the SOW timeline and link to
  the task. The UI also strips keys from older summaries (`signal-text.ts`).
- **Prompt `sow-findings-v2`.** Summaries name tasks by title and never by key; keys stay in
  `task_keys`. Findings are regenerated on the next weekly run.

## Detailed SOW tasks, one due every teaching week — 2026-12-03

- **Prompt `sow-breakdown-v4`.** Yash asked for detailed SOW tasks and at least one due each week.
  - Tasks are about one week of work, not 1 to 3 weeks (a deliberate change from the T5.3 spec).
  - Descriptions name what to build and the main steps; acceptance criteria are checkable.
  - The message lists the pace window's teaching weeks (`teaching_weeks` in
    `pipeline/academic_calendar.py`); a team starting Sep 8 has 14, so at least 14 tasks.
  - When scope is small, deliverables are split into sequential steps rather than new scope.
- **Enforcement.** A valid plan that leaves a week empty is sent back once with the empty weeks
  named. A plan still short is kept with a warning. `schedule_tasks` then re-spreads paced tasks in
  order so every week has one, whenever there are enough; SOW-stated dates never move.
- **Output budget.** `max_tokens` rose from 8192 to 16384 for the longer breakdowns.
- **Rerun.** The new prompt version breaks every SOW down again on the next weekly run.

## Project health v2, a UMD-paced SOW schedule and better PR matching — 2026-12-03

- **Rubric `project-health-v2`.** Yash approved it on 2026-12-03 (details in
  `docs/project-health-rubric.md`).
  - Flow and Quality read the trailing 4 complete weeks.
  - Projects with no repository show "No code yet", and projects with no SOW show "No SOW yet",
    instead of "Insufficient Data".
- **Recommended pace.** `sow-breakdown-v3` recommends a finish date for every SOW task on the UMD Fall
  2026 calendar (`pipeline/academic_calendar.py`: classes Aug 31 to Dec 11, Labor Day, Fall Break,
  Thanksgiving). Delivery and the timeline follow it. SOW-stated dates win, and member ranking uses
  only stated dates.
- **Matching prompt.** `sow-match-v2` asks for every contributing PR; on the same MITRE input,
  Flash-Lite went from 1 match to 8–14.
- **Work window.** Matching uses the roster window but never ends it before UMD's last day of
  classes.
- **Data issue.** The roster gives Amazon Leo and Booz Allen Hamilton a team end date of
  2026-09-11, which kept all their PRs out of matching. Fix those team end dates in People Portal.
- **Live result** (Gemini Flash-Lite, the only Gemini model with quota on the current key):
  - Amazon and Booz Allen: Watch (60).
  - Children's National: At Risk (23).
  - MITRE: At Risk (8).
  - Agroecology, Enosys and Structora: No code yet.
  - IonQ: No SOW yet.
- **Known limitation.** Flash-Lite's PR matching varies from run to run (3 to 14 matches on the
  same input, even at temperature 0). Expect steadier Delivery scores with gemini-3.8-flash or
  Claude.

## Pluggable LLM provider and a full Gemini run — 2026-12-03

- **Pluggable LLM.** `HORIZON_LLM_PROVIDER` (`anthropic` by default, or `gemini`) picks who answers
  every model call. Gemini runs behind the same `messages.create` surface as Claude, so no call
  site changed. Claude stays the target; switching back is one setting.
- **Gemini models.** `gemini-3.8-flash` is the main model and `gemini-3.5-flash-lite` the fallback.
  Pro models have no quota on the current key.
- **HTTPS clones.** `HORIZON_GIT_CLONE_PROTOCOL=https` clones with the Gitea token, kept out of
  argv and logs. The club's Gitea now allows git over HTTPS.
- **Live run.** The full pipeline ran on live Gitea data (6 repositories, 6 SOWs) into a local
  database, with Gemini for every model call. The roster was replayed from the Nov 15 export,
  because the Authentik token has expired, People Portal's T3.1 endpoint is not deployed and the
  test Supabase project rejects logins (likely paused).
- **Results.** Every stage succeeded. Gemini broke the SOWs into 33 tasks, where Claude found 72 on
  Nov 15. All 96 member explanations were generated, and lead matching extracted skills correctly.
- **Gemini quirks.**
  - Its AUTO tool mode returned malformed arguments, so Anthropic's `auto` maps to Gemini's
    VALIDATED mode.
  - Per-minute 429s are waited out on the same model; a spent daily quota moves to the fallback.
- **Before switching to Claude.** The Nov 15 run saw `claude-sonnet-5-5` reject forced
  `tool_choice`, and used `claude-sonnet-4-6` instead. Recheck this when moving back to Claude.

## Standalone repository and full team integration — 2026-11-28

Horizon now lives in its own private repository, `SuperNova-W/horizon`. It was extracted from
TechOps `horizon/` with `git filter-repo --subdirectory-filter horizon`, which keeps every commit
and its original author. `main` contains:

- TechOps master plus the Track 4 stack: Michael's #147-#153 and the 15 PRs stacked on them.
- The T1.1 stack (TechOps PRs #172-#179).
- The T2.5/T2.6 stack, not yet opened as TechOps PRs.
- Arshia's #124, #154 and #155.
- `yash/final-integration`, with T3 (Horizon side), T5.3-T5.9, T6 (including Taran's commits)
  and T7.

Where two implementations overlapped, the team's code won:

- **T4:** Michael's ranking code replaces the earlier T4 version. `pipeline/graph_layout.py` maps his
  asset keys, so his files are unchanged.
- **T5.5/T5.6:** values come from Arshia's functions, through `pipeline/projects/run_metrics.py`.
- **T6.9:** file-type evidence is now frozen in Michael's member snapshot and copied to the
  leaderboard.
- **Publication ledger:** Michael's publish now writes `horizon_api.publication_runs`, and its check
  verifies that row.
- **End-to-end test:** the new `tests/test_ranking_api_integration_db.py` publishes the worked example
  and reads it back through the API.

Verified on 2026-11-28:

- 639 pipeline tests, with T5.8 and T5.9 run against their registered fixture databases.
- 104 API tests.
- 205 web tests.
- ruff, eslint, tsc, the Vite build and the production-output check.

Open:

- The T2 staging run on the App Dev staging environment (the server was unreachable on
  2026-11-27).
- An integrated end-to-end fixture to replace the dropped T7.3 script.
- A fresh Authentik token.
- TechOps PR #171 is an accidental duplicate and should be closed.

## Integrated baseline and next findings contract — 2026-11-15

30/37 activefeature baselines independentlyapproved/locallyintegrated; not fullproject completion.
T62resolver/T65member/T57ownership bundlesverified. Canonical combined horizon-dag:check495passed,
zero skips, Ruff/build pass on44b37b9; T65lateracceptance-doconly2e8fa43 leavesproductunchanged.
ActualT58/fullweekly/generatedTS/remainingfeatures and finaladditiveSupabasegate remainopen.
T46featurefull486/0skip now sourcefrozen2d58dac, independentreviewnotyet; T66sameTaranpageadapteractive.

RootfrozeT59→T58stagedcontract: fourprivate provenancefields singleownedbyT59first, actualriskboundary
explicitfixtureuntilT58exists, nofakecomputedrisk/findingstages. ExactScopeT58open evidence_gap
categories feed deterministicRiskformula; LLMneverassignsnumbers, indirecteffectexplicitlydisclosed.
Calendarreportinganchor preservesNOTNULL/datecontract ifobservedweeksabsent, missingreasonretained.
SixexactT59actorpairs55531–36 registeredwith154no-connectguardchecks/zero skips. No featurealgorithm
or livedata operation is included in this preparatorycommit. All userexclusions unchanged.

## T6.2 immutable publication resolver closure — 2026-11-15

Master and required Sol approve `259e8ca27704c73912dae0347e20fe5692f3a6c6`, based on9af256e.
Explicit season+published ranking UUID resolves even when no alias pointer exists. Current/final and
omitted-season selection preserve their pointer-based policy; missing ledger still404 after warming.
The resolver remains one mandatory SQL fetch before cached data/304. No cache, schema, DTO or
OpenAPI contract changed. Same owner repaired the SQL CTE cardinality and corresponding parameter tuple.

Master independently passed the full59-test server suite plus both original counterexamples:
61passed/zero skips, lint/export clean. Sol independently passed59/zero skips, original2counterexamples
and lint/export. Cold ranking/member query budgets remain3/2; warm and304 remain1resolver.
Master's actual T4.5 publisher data was read through this backend with exact two-project documents,
NULLs/privacy and200/304 verified; raw input metrics were fixtures. Full all-real source/publisher gate
remains open. Evidence: t62-master-resolver-full-and-counter.log, t62-master-resolver-lint-openapi.log,
T6-ranking-resolver-boss-final-review.md and t65-master-api-proof.log. No remote/live operation.

## T4.6 independent acceptance — 2026-11-15

Master and required Solapprove final43cafe48217fc487a5abe35c1be1fd1a5aaead27 (product72885f).
Eachfull492tests/zero skips/Ruff/build, independentRoot8/Sol4counterprobes andrealpersistentasset/
publication/admin/API proof pass. Sameowner repairedfourindependentfindings; finaltest-onlyhelper
correction causallyreachesstrictnumeric/actualSQLrollbackbody (eachaffected2/zero skips+lint).
SolsevenoriginalnativeJPEGviews/hashes verified; Rootinspectedgroup/run. Exactprivateinputs/cache/
fallback/hash/blockingpublisher/adminimmutablefinalpointer policies verified, publicallowlist unchanged.

Rootactualretainedrankings cbce0f61-498e-46bf-8479-7680feb006fc and744f1135-19f4-48e2-9636-21a51e3a0dd0,
all3checksTRUE, fallback4/provider0 then cache4, immutableweekly/docs/ledger andoldfinalprovenance
preserved. Anonymouscurrent/final/explicitB200/304/isFinaltrue andoldAfalse, exactmemberdoc/privacy.
Rawnumericinputs synthetic; actualT58/delivery/allmetrics/completeweekly/UI/finalgraphgate staysopen.
Evidence T4_6_MASTER_REVIEW.md, t4-6-boss-review.md and t46-master-*; Rootbundleintegration follows.
No newDDL/identity/scorealgorithm/heldT67API/auth/hosting/live/remoteoperation.

## T4.4 independent acceptance — 2026-11-14

Master and required Sol reviewer approve final `fe3e421bc8a8d845d6974bc13132853b5bd83c14`.
Each independently passed the full numeric baseline `f79e748`: **440 tests, zero skips**, Ruff/build.
A late Master observability finding was repaired by the same feature owner: terminal replay now
reports the persisted business ranking ID, row/member/NULL counts, grouped reasons and read-only retry.
Each reviewer passed the affected registered SQL test on the final code; stored rows remain unchanged.
The feature's focused target passed44/0skip, and final source/diff/authorship/secret scan are clean.

Master retained actual T5.3/T5.4 producer-to-delivery proof: Dagster
`d8097009-1f6a-4534-808b-dac117b92b49`, ranking `6e7612b6-e3d5-4649-bff2-bd3e3cc74a53`,
project run `a33da86c-965b-4ff0-9bef-4bbcacce8ef2`. Source tasks API-1 done1/DOC-2 not_done0
both belong to user-100; engineer/TL completion0.5 and on-time1.0 match SQL. Sol independently
repeated this path, tested running overrides/terminal-final replay and verified five native Dagster views.
ONLY future T5.8 publication ledger/summary/timeline is a named fixture; full actual publisher, all-real
ranking input and whole-pipeline gates remain open. Existing sources/components/identities reused;
no live schema, external API, hosting or remote operations. Root bundle/integration handoff follows.

## T5.7 independent acceptance — 2026-11-15

Master and required Sol approve final ea7c4bcb4a09f5cadda976d9cda01a9739bc8d3c, basebf52db4.
Master full432/zero skips/build/Ruff and3independent hand probes pass. Sol retains431baseline plus
final17affected/probes, actual parent/subset SQL and six original native horizontal Dagster views.
Master retained actual business69bb8e08-3873-43e1-81d4-97bd69bb72d7 → subsetc8ae8af4-5e6b-4496-a4ee-bd66183c86a2:
48rows/6projects/19NULLs/oneweek,12peerkeys preserved and rollback verified; no child business rows.
Only eligible evidence counter was repaired by the same owner after Sol found it counted ineligible rows.
No numeric formula changed. Current activity/roster limitations, actual health/publish/fullweekly and
final whole-project graph readability gates remain open. Evidence T5_7_MASTER_REVIEW.md and
track5/T5.7-BOSS-FINAL.md. No live/remote/hosting operation.

## T5.7 ownership/capacity metrics — feature implementation locally verified (2026-11-14)

Branch `t5-7-project-ownership`, based on `bf52db4d6d6b0092a3ac020592cd0b8e55ee0467`, adds
the pure ownership calculator, one registered `horizon_projects/project_ownership_metrics`
asset, its `project_ownership_metric_integrity` check, and `weekly_projects` wiring. It replaces
only the eight T5.7 keys in the shared `project_metrics` table, for the current New York Monday
week. It reuses the immutable `ProjectRun` pin map, T2.5 blame summaries, T2.6 activity view,
and exact current roster. No schema, resolver, raw source or parallel activity view was added.

`./nx run horizon-dag:check` passed **431 tests, zero skips**, with build and Ruff clean on the
feature-owned 55516 database; inherited T4.5 fixture acceptance was injected to the feature-owned
55519 fixture database. The actual registered parent `ProjectRun` business run and subset retry
were `0165b0fd-d1eb-4afa-8fd4-4dcff5f822e8` and `afdbbf50-e5ae-447e-a7af-710372cf3c6a`.
Both automatic checks passed. SQL reconciled 48 T5.7 rows across six projects in one current
week, preserving all seven T5.5 flow keys and five T5.6 review keys. Hand SQL matched A600/B300/
C50/U50 (bus1, top0.6, HHI0.5013850415512465, unresolved0.05, former0.05); exact-half tie
bus2; only-unresolved and zero-line reasons; missing-pin NULLs; roster-only team size; and active
PM inclusion in contributors but exclusion from engineers. Corruption rejection and injected
insert-failure rollback passed. This is feature-side evidence only: Root/Sol independent approval
and native visual review are still pending. Full project delivery and hosting remain excluded.
Boss's independent review also found the `eligible_summary_rows` evidence counter included
ineligible pinned summaries. The counter now advances only after the eligibility filter; mixed
and ineligible-only evidence regressions pass. The focused ownership unit/database target passed
13 tests and Ruff passed. The numeric metric formulas and prior full-suite evidence are unchanged.

## T5.6 independent acceptance — 2026-11-14

Master and required Sol reviewer independently approve code `f13d76dd727e2f6d5bad1314e3fd02e2811603b6`.
Each clean actor checkout passed **404 tests, zero skips**, Ruff and build. Master also passed seven
separate hand-computed boundary probes and a separately seeded registered parent/subset flow:
`b55bcdaf-ad7e-44b7-a547-3997dce2dbe3` → `a77753b4-c3f0-406c-af74-9c84031b6af5`.
Both automatic checks passed; ten rows stayed under the business parent and no child business rows
were created. SQL matched no-review share0, changes-requested1/3, reviews/merge1, distinct3,
approved share0.5 and five missing-source NULLs. Sol's separate guide fixture and six native Dagster
views passed. Only an EOF blank line was trimmed after these gates; no numeric code changed.
T1 source-content/current-roster limitations remain explicit. T5.8 publication and whole-pipeline
acceptance remain open. Evidence: expanded-scope-2026-11-14/evidence/t56-master-* and
track5/T5.6-BOSS-FINAL.md. Root integration/bundle handoff follows; no remote/live operations.

## T6.5 retained-history fixture isolation — 2026-11-15

Final test-only0f91fbf isolates the new multi-project publisher fixture from unrelated retained2026
history. No product SQL/UI/assertion changed. Master combined31publisher/zero skips and Sol affected
1/zero skips pass, retaining prior actual data. Full164UIproductacceptance remains as recorded below.
Evidence T6_5_MASTER_REVIEW.md, canonical-t44-t56-t65-isolated-publisher.log and current Sol report.

## T6.5 independent acceptance — 2026-11-15

Master and required Sol reviewer approve final code `9e220f9eb6c8e94407bdf2c54eae9cce908e9d3f`
(product code `f71ef75162f7977cffda27ae44b2733cefe32ed7`, bounded test-harness follow-ups only).
Each independently passed164 UI tests across21 files with zero skips. Typecheck/lint/build and the
uncached strict production verifier pass; no demo fixtures/runtime enter production. Existing Taran
MemberPage, chart/layout/query/cache infrastructure and original author history are retained.

Master actual schema→scoring→ranking publication run `c38c2312-84d5-478d-9b93-92a9e8622b64`,
ranking `906163bc-3f22-4a3c-a2c1-1754f94d6353`, passed both automatic integrity checks.
Raw metric inputs were synthetic; serving documents were produced by real assets. The current public
API returned exact matching two-project documents (ranked91.25 and group-too-small NULL score/rank),
no Authorization header/private sentinel, and conditional304. Source-response SHA256 is
`76472c1aeed588016a83215bb27b586c29e8a8232676ef0b03d9b8c02eda3b58`.
Sol independently repeated real publication/API/SQL and four native browser views; Root inspected
original ranked/null/missing-reason screenshots. Final all-real metric and project-publication gate stays open.

Root found missing nullable-field validation, same-number cross-repository evidence collapse and
alias-based back/project navigation; same owner repaired them before approval. Full-test host-load
failures were preserved and resolved by separate bounded5-second async queries/15-second whole-test
budgets, preserving all assertions/mocks/164tests/serial settings/product behavior. Task evidence links
remain explicitly qualified CURRENT project timeline links with season/anchor; no ranking UUID is
passed as a project run. No new backend, client, DTO hierarchy, authentication, hosting or remote work.

# Horizon status (as of 2026-11-14, 04:00 ET)

## T5.6 review-process metrics — feature implementation locally verified (2026-11-14)

Branch `t5-6-project-review`, based on the approved `2560d34` integrated baseline, adds the
five exact live-scope review metrics through a pure calculator and one registered
`horizon_projects/project_review_metrics` asset in the shared `project_metrics` table. The
automatic `project_review_metric_integrity` check consumes the immutable `ProjectRun` business
snapshot. No schema change or identity resolver was added; reviewer identity is namespace-tagged
as source PK or casefolded login, and self-review exclusion remains case-insensitive by login.

On the feature-owned disposable databases (`55507/horizon_t56_feature` and
`55510/horizon_t56_feature_fixture`), `./nx run horizon-dag:check` passed **404 tests, 0 skipped**,
with build and Ruff clean. The registered synthetic parent materialization is business run
`e76cb947-504d-4337-8995-1cafc5a3a1c9`; the successful subset retry execution is
`da9b745c-9f2d-4a97-83a7-c659534c414b`. SQL reconciled 10/10 rows across two projects and one
week; the checked project's hand-calculated values were no-review share 0, changes-requested
share 0.25, reviews per merged PR 4/3, distinct reviewers 4, and approved-merge share 2/3. The
missing-pin project had five `source_unavailable` NULL rows. The subset created no child business
run or metric rows; T5.5/T5.7 sentinel keys survived and an injected mid-insert exception rolled
the replacement back. No user data, live schema, external source, publisher, or hosting path was
used. Independent Master/Sol review now passes as recorded above; the overall weekly publication
gate remains open.

## Active delivery snapshot — 2026-11-14, Master verification

28 of37 active feature rows have verified baselines. This is not whole-project completion. Canonical now includes approved T4.3/T5.5/T5.6/T6.3 and all14 original Taran commits plus reviewed public UI/cache, with all existing Arshia/People Portal work retained. Latest combined code1c9b434:396pipeline tests/zero skips/Ruff/build;58APItests/zero skips/lint;156UItests/lint/uncached strict production build pass. T5.6 independently adds404pipeline/zero-skip proof plus seven Master boundary probes; newly registered T5.7 target guards pass87tests and inherited fixture guards24tests. Actual scoring with final delivery inputs and actual T5.8 project publications remain required retests.

Remaining feature implementations: T4.6; T5.7–T5.9; T6.5,T6.6,T6.8,T6.9; T7.3 full integration. T6.5/T6.6 existing Taran pages are already imported and need exact adapters, not rebuilds. Final T6.1 OpenAPI-generated TypeScript types and whole-app cross-domain selection check also remain. Exclusions unchanged: T1.3deferred,T6.7held,T7.1removed,T7.Dskipped. Usernoquestions/nohosting/remote writes. Final complete left-to-right pipeline gate stays OPEN.

## T4.3 review and semester rating metrics — Master/Sol approved (2026-11-14)

Approved sourcec26d394 on t4-3-review-survey-metrics, based onbd91eae, reuses T3.4 semester means/current proof, T2.6 parser/resolver, T4.1 immutable ranking snapshot and T4.2 key-scoped writer. One new asset, no DDL. Independently Master/Sol each308pipeline tests/zero skips plus Ruff/build passed. Five separately authored pure counters and actual SQL frozen-season counter fail original90ebb and passfixed: same-PR review spread, future trailer cutoff, UTC/DST/fold timing, frozen project season, zero/all-N/A TL respondent reason, casefold self-review even conflicting pks. Equal-round means and two distinct valid respondents preserved.

Master actual local HTTP/SDK→T3.4→T4.1/T4.2→T4.3 runc37d833f-1a44-4b7b-9456-e6081ee92684, ranking721cb1f5-22cd-4442-9241-5d02c6854230: four ranked members/28T4.3 rows, survey proof1round/4answers, both checks pass and SQL design3/lead design2.5/guidanceNULLtoo_few_respondents. Sol own persistent run8e6fcc29-940c-4f3f-8aed-b89375352945 repeats28/4/16NULL and T4.2 row preservation; five native horizontal CUA views approved. Feature persistent97101cbf-ffea-4cf0-b2ba-ed2295d22baf retained. Raw respondents/contact fields remain private; public PR evidence canonical. Full Track4 scoring with real delivery metrics, final freeze and whole weekly pipeline remain open. No live schema/data, paid APIs, hosting or remote writes.

## T4.2 code, consistency and tenure metrics (2026-11-14)

Feature branch `t4-2-code-consistency-tenure` (base `a9aa2aba3f64867cc8eaf723c25475f0fc2a0e12`)
implements pure T4.2 metrics, a guarded transactional writer and the `horizon_ranking/code_and_tenure_metrics`
Dagster asset. Review iteration 2 fixes exact `as_of` filtering for end-loading, permits valid
empty terminal snapshot replay while rejecting incomplete nonempty terminal rows, and uses the
T4.1 frozen `ranked_members.window_start` while retaining the real project end. The full
`./nx run horizon-dag:check` passed 169 tests, 0 failed, 0 skipped, with build and Ruff clean
on feature suite `127.0.0.1:55455/horizon_t42_agent`. Targeted regressions passed 8/8.
The fresh actual `./nx run horizon-dag:fixture-t73` materialized 38/38 available assets and all
required source/ranking/T4.2 checks passed on the separate fixture database
`127.0.0.1:55458/horizon_t42_agent_fixture`. Main Dagster run:
`500a724d-3e2b-46d5-bd45-9a85cecff4ac`, ranking snapshot:
`393655fd-7bd2-4d47-83a6-07234198bcc5`; multi-project Dagster run:
`a7860a8c-cc55-44bc-8b86-5dbdf60e3dfc`, ranking snapshot:
`bbdfdcb6-831d-4970-829c-de1706193612` (four ranked rows, 20 T4.2 metric rows). Fixture output confirmed real T2.5/T2.6
dependencies feeding T4.1 then T4.2, with no computed metric rows seeded. SQL assertions in DB
regressions verified frozen-start denominator, exact end-loading boundary/as_of cutoff, empty
terminal replay and integrity check, incomplete terminal rejection, peer metric preservation,
writer rollback, and terminal immutability. A nonempty terminal replay with four real and two
NULL metric values confirms output metadata reports the actual NULL count (2). Optional survey and SOW source-contract freshness
checks remain false because those source features are unregistered and outside T4.2 inputs. No
live database or external source was used. CUA visual review is pending independent review.

## Full active-ladder work resumed — 2026-11-14

Yash clarified that all active features must be completed. The earlier five-feature
packet is a verified foundation, not whole-project completion. Current scope is in
`autonomous-delivery.md`; all active Tracks 3–6 are now authorized. Preserve the
four prior exclusions and no-hosting rule. The full implemented-code publication
gate must close after the remaining real implementations and local integration pass.

Dagster orientation is horizontal and was verified after reload. Shared graph wiring
now preserves explicit keys in source, project, ranking and serving schemas while
requiring labels and ordered groups on new assets. The existing 35-asset graph is
unchanged. Master local verification: 94 tests passed, zero skips, including an
actual cross-schema dependency/check execution fixture.

Later autonomous-delivery scope and policy changes are recorded in
[`autonomous-delivery.md`](autonomous-delivery.md). In particular T7.1 is cancelled, aliases are
deferred, T7.D/hosting are skipped, and the real complete-pipeline gate stays open. Feature-specific
verification below is updated on each feature branch; older next-action lists are historical.

Update this file whenever something below changes. Dates are absolute.

## T5.3 SOW ingestion and Claude breakdown — locally verified; corpus correction pending independent review (2026-11-15)

Feature branch `t5-3-sow-ingestion`, based on `d0cb94407fa7e37cce5d3b8d9722e7e633fbb538`,
is approved after Boss5 final review at `5be3c5814c76a28fd2741f8cae9a3be0ff18ac79`. The
branch reuses Arshia's T5.2 SOW controller/SDK contract and the real `PeoplePortalClient`; the
earlier PR141 head audit at `1dca539` contained no T5.3 ingestion implementation. No PR was
created, pushed, or merged by this work.

T5.3 adds exactly three assets: `horizon_projects/sow_documents`, `horizon_projects/project_run`,
and `horizon_projects/sow_tasks`, with their real `weekly_sources` / `weekly_projects` consumers
and dependency edges. `sow_documents` retains historical source rows and enforces one current
document per project/semester using `is_current` and a partial unique index. It writes successful
fetch proof in the same transaction as validated current-row reconciliation; valid empty exports
have zero row counts and are successful. Shared `lock_source_fetch_scope` serializes source/season
updates and rejects a delayed stale first fetch. Completed same-run replays are read-only and
compare immutable proof, validated metadata fingerprint and persisted rows. Signed download URLs
are excluded from the source fingerprint and never persisted.

Breakdowns are keyed by exact `(sow_id, sha256, prompt_version)` and retain old history on source
replacement. Uncached breakdowns fetch a fresh file at operation time, verify SHA and clean up the
temporary file. PDF and DOCX use actual parsers. Structured tasks keep private raw output and
private evidence; only explicit source-supported PKs/usernames resolved through the shared
resolver and project roster become `assignee_pks`. T5.4 must preserve these explicit assignments
when unioning PR-derived contributors, including for unfinished tasks. The additive
`assignee_pks TEXT[]`, private `assignee_evidence JSONB`, and tool citation fields are approved
spec drift. The task asset owner is `innovateshah`, spec tag is `T5.3`, and its real upstreams are
`project_run` and `sow_documents`.

The `sow_fetch_integrity` and `sow_task_integrity` checks are registered and passed on actual
materializations. Boss review reran the complete local suite: 198 passed, 0 skipped; build and
Ruff passed. Root's combined fresh suite passed 217 tests, 0 skipped. Root also ran the local
People Portal HTTP/controller + Mongo + generated SDK + real `PeoplePortalClient` download/SHA
consumer into the registered Dagster T5.3 assets twice; Dagster runs
`27631470-94b3-46b3-9ce1-aa433bf251cc` and `a92ae704-d855-4bc0-b3d9-a5883eab1028` both
  succeeded with both checks and SQL/cache counts reconciled for one synthetic SOW: completed
  proof and document count 1, current SOW 1, selected exact-SHA/prompt breakdown 1, cache hit 1,
  persisted task 1, newly inserted tasks 0, missing breakdowns 0, and null/invalid due dates and
  invalid roster/evidence references all 0. Boss's final independent review approved `5be3c58`.

The 2026-11-15 actual-corpus correction is implemented on `t5-3-real-sow-corpus-repair`, based
exactly on `a81d1fde0acbcf9a4499f4ac999071d00ba2c462`. It preserves DOCX paragraph/table block
order, with a synthetic interleaved-block regression and four private real-file order checks
(D01, D07, D08, D09). Prompt/cache generation is now the shared `sow-breakdown-v2`; the v1 file,
breakdown rows, tasks, and terminal project-run history are retained. The registered feature
database Dagster run `b9bda667-c7e5-4e28-b2f1-a72fe812b63b` seeded same-SHA v1 history, generated
v2 once, and fed only v2 keys `API-1`/`DOC-2` into T5.4 (one match, two status rows). Repeated run
`e274f94c-b241-43d3-b1c0-27b2afd6e29a` reused v2 with zero additional breakdown model calls;
SQL retained both generations, and `sow_tasks` reported cached=1, newly inserted=0, persisted=2.
T5.3 source tests also passed registered source/task checks with committed proof and valid empty
export coverage. All nine private originals were rechecked against the sanitized SHA/size manifest;
four expected-order checks and 16 hand-golden contract cases passed. The repair-specific targeted
selection passed 41 tests. Root's shared allowlists now include the exact registered T5.3 fixture
pair plus no-connect acceptance/crossed-target rejection tests. Final full Nx check with only the
assigned `HORIZON_TEST_DATABASE_URL` (55467) and `T45_FIXTURE_DATABASE_URL` (55470) passed build,
Ruff and 537 tests with zero skips. Raw contracts, renderings and goldens remain outside Git in
the private audit directory. No Anthropic key was available; no actual Claude request or
semantic-quality claim was made. This correction awaits independent review.

The hand-checked synthetic parsed task is `API-1 — Deliver dashboard — due 2026-11-20 — source
ref Section API — assignees []`. No member/client SOW was supplied; acceptance used generated
synthetic PDF/DOCX bytes and local synthetic service boundaries. No real Anthropic, Authentik,
Gitea, People Portal account, or S3 was used; this does not claim T5.4–T5.9 publishers or the
complete weekly product pipeline. The T5.3 project-run asset creates truthful `running` state;
it does not create computed or published state. Future T5.8 work owns the later calculation /
publication transitions.

The T5.3 acceptance harness now shares the parsed libpq test-target guard and accepts only the
six registered loopback database pairs 55467–55472; keyword DSNs, query/hostaddr overrides,
multi-host lookalikes, routing environment overrides and all other targets are rejected before
connection or mutation. See `review-notes.md` for the review sequence and counters. Native UI
evidence and per-feature commands/run metadata are in the external expanded-scope handoff.

## T5.4 SOW matching and task status — implementation complete, review pending (2026-11-14)

Branch `t5-4-sow-matching` is based on `c652a6f206dada6efe3077e37b99ff085bb07f14`. It reuses
T5.3's parsed current-SOW tasks, `project_run` source-run snapshot, existing bounded
`SowBreakdownClient`/Anthropic factory, canonical project roster and pinned
`pr_linked_commit_messages`; there is no duplicate identity resolver or model client. It adds
exactly two ordered assets, `horizon_projects/sow_task_matches` and
`horizon_projects/sow_task_status`, in `11_project_matching`, plus two blocking SQL integrity
checks. `weekly_projects` depends on both assets and checks. Deterministic postprocessing unions
matches across 150-PR batches, derives completion/evidence/timeline/owners, preserves T5.3 SOW
assignees on unfinished tasks, and applies only the latest override at or before `as_of`.

The full pipeline check passed build, Ruff and 303 tests with zero skips. The existing T4.5 fixture
test guard now accepts the three exact T5.4 actor fixture pairs in addition to its original T4.5
pairs; this approved test-infrastructure-only extension let the T4.5 actual fixture test run
against this worker's own 55482 fixture DB. No production guard or schema behavior changed. The
targeted T4.5/T5.4 fixture and no-connect guard suites passed 39 tests. A registered local Dagster flow
consumed tasks parsed from a synthetic PDF and recorded stub tool outputs, with assertions for
151 candidate PRs split 150+1, future-source cutoffs, 1500/300-character truncation, invalid
reference warnings, stable cross-batch completion, owner retention, overrides, retries and
rollback. The separate fixture database exercised the actual `pending_sow_task_overrides` view as
read-only `anon`, including private-schema denial and write denial. No real Anthropic call, live
database, paid service, hosting, deployment, push, PR or tracker write was used. Independent
Boss5/Root review is still pending; this is not a complete project publisher claim.

Independent review counterexamples were fixed: status matching IO now carries run/scope/task-set
provenance, is reconciled against the current run's persisted match rows before writes and again
under the project-run lock, and status derives only from persisted facts. Foreign-run, absent or
tampered provenance and altered in-memory matches fail closed without changing existing rows.
Completion rationale now includes only proposals supporting the selected outcome, with stable
deduplication. Regressions cover losing-batch no-evidence rationale, open-only downgrades, an
actual parsed T5.3→T5.4 A→B stale-payload subset rerun, missing/tampered provenance, no mutation,
and a valid same-run idempotent retry.

Fresh registered DB acceptance run `a1674e23-4c78-4911-b2fb-0d70df000a74` persisted 2 parsed
tasks, 1 matching row and 2 status rows; both blocking SQL integrity checks passed. The full
`horizon-dag:check` output is captured at `horizon-land/t5-4-review1-full-gates.log` (294 passed,
zero skips, build/Ruff clean); the focused acceptance output is at
`horizon-land/t5-4-review1-acceptance.log`.

Review 2 removed the pending-view DB test's hardcoded feature-fixture URI. It now requires the
caller-injected `T45_FIXTURE_DATABASE_URL`, validates one exact registered T5.4 fixture pair
before connecting, and has no actor fallback. The no-connect routing tests cover all three
registered fixtures, missing input, invalid/cross-pair actor URLs and rerouted hosts. The targeted
view suite passed 10 tests on own fixture target 55482. Final full-check output is
`horizon-land/t5-4-review2-full-gates.log`: 303 passed, zero skipped, build/Ruff clean.

Approved test-infrastructure drift: extend only the T4.5 test fixture allowlist with the exact
T5.4 fixture pairs (55482/`horizon_t54_feature_fixture`, 55483/`horizon_t54_boss_fixture`,
55484/`horizon_t54_master_fixture`) and test acceptance/rejection before connection. This is
shared local fixture validation; it adds no production target or permissions.

Approved input drift retains T5.3 `assignee_pks` in private status ownership even when no PR is
matched, unioned with roster-valid merged PR and pinned commit contributors. The additive
security-barrier `horizon_api.pending_sow_task_overrides` view exposes only its approved nine
columns to the existing `anon` SELECT allowlist. This implements Root's pending-override boundary;
T6.7 remains held, and the view is not a correction writer or UI.

## Track 3.1 local delivery (2026-11-14)

Branch `t3-1-role-service-api` implements the People Portal Horizon project roster endpoint,
versioned role mapping, tenure calculation, fail-closed service bearer authentication, generated
tsoa routes/OpenAPI, and Python SDK generation. Verification: `pplserver:test-unit` passed 152
tests (including real local HTTP requests with and without the token); `pplserver:build` passed;
`pplsdk-py:generate` passed. The generated Python SDK sources are intentionally ignored by
`peopleportal/sdk/python/.gitignore`; generated OpenAPI at `peopleportal/server/dist/swagger.json`
is also ignored build output. The tracked tsoa route is `peopleportal/server/src/routes.ts`.
The generated Python `HorizonApi` and existing T1.1 `PeoplePortalClient` each consumed a seeded
response over local HTTP on `127.0.0.1:3310`; both parsed project `synthetic-1` and the three
expected roles. Only the Authentik boundary was synthetic; no external service or staging was used.
Independent review remains pending.

2026-11-14 review follow-up: `./nx run pplserver:horizon-acceptance` is now a durable acceptance
target. It starts the real generated People Portal route on loopback with only the Authentik
boundary replaced by fixtures; checks absent, wrong, and unset-token 401s plus the exact seeded
response; then exercises generated `HorizonApi`, T1.1 `PeoplePortalClient`, and the real
`peopleportal_projects` Dagster asset. It chooses an ephemeral loopback port and cleans up its
server. Use the task-local Python 3.11 shim on `PATH` and `HORIZON_ENV_FILE=''`. Saved successful
run: `horizon-land/t3-1-review-acceptance.log`.
Review reruns: `./nx run pplserver:test-unit` (153 passed, 0 failed, 0 skipped),
`./nx run pplserver:build`, and `./nx run pplserver:prettier-check` with pinned Prettier 3.9.10
all pass. Logs are saved beside the worktree as `horizon-land/t3-1-review-unit.log`,
`t3-1-review-build.log`, and `t3-1-review-prettier.log`.
Iteration 3 reran unit coverage with Discord disabled in the test bootstrap and its configured
login path stubbed; 153 passed, no failures/skips. Acceptance self-checks blocked non-loopback
HTTP, HTTPS, TCP, TLS, fetch and DNS calls, then passed the actual loopback route, generated SDK
and T1.1 Dagster consumer. Evidence: `horizon-land/t3-1-review-local-only-unit.log`,
`t3-1-review-local-only-prettier.log`, and `t3-1-review-isolated-acceptance.log`.

Iteration 4 fixes the raw Authentik subteam wire-name contract through the exported pure
`projectSubteamContext(project, subteam)` helper in `peopleportal/server/src/utils/roles.ts`.
The registered HTTP route acceptance now uses realistic generated technical names and seasons;
the generated SDK, T1.1 client, and `peopleportal_projects` Dagster asset all still consume it
with tech-lead and engineer roles intact. `pplserver:test-unit` passes 155 tests with zero
failures/skips, `pplserver:build`, `pplserver:prettier-check`, SDK generation and the normal-path
loopback acceptance pass. Evidence is in `horizon-land/t3-1-context-fix-unit.log`,
`t3-1-context-fix-build.log`, `t3-1-context-fix-prettier.log`, and
`t3-1-context-fix-acceptance-spaces.log`.
Iteration 5 derives the original managed parent prefix by stripping the exact season/year suffix
from the raw root technical name, preserving existing child roles after root display-name changes.
It also recognizes children created after a root rename when their technical name exactly uses the
current root friendlyName prefix passed to `createSubTeam`; child friendly names and unrelated
prefixes cannot override or invent context.
Reverification: 155 unit tests passed with zero skips; build, pinned Prettier, generated SDK and
loopback HTTP/SDK/T1.1/Dagster acceptance passed. Logs:
`horizon-land/t3-1-rename-prefix-unit.log`, `t3-1-rename-prefix-build.log`,
`t3-1-rename-prefix-prettier.log`, and `t3-1-rename-prefix-acceptance.log`.

## On `master`

| PR | What | Merged |
|---|---|---|
| #126 to #133 | The original Horizon branch, landed as 8 stacked, segmented PRs: blame validation and ownership models; Postgres storage; identity resolution, PR assets and the Authentik roster; local debug stack; pipeline plan and diagram; an older specs README; fail-closed ranking API foundation and audit; reference-aligned web UI | 2026-11-12 (squash, by IanCou) |
| #140 | Horizon API and web: fixes for reading Track 4 runs and rows, bearer-token auth from the web UI, error envelope, 6 regression tests (details in `review-notes.md`) | 2026-11-14 (squash, commit `c7f3ed5`) |

What that means in code:
- `horizon/pipeline`: T1.2 and T2.1 to T2.4 (blame capture, ownership, PR review counts,
  PR-linked commit messages) are done.
- `horizon/server` (FastAPI, Nx `horizonserver`) and `horizon/webui` (React, Nx `horizonui`)
  hold Taran's T6.1 shell and part of T6.2. Note the web app lives at `horizon/webui`, not
  `horizon/web` as the T6.1 spec says.
- Not on master yet: T1.1, T1.3, T2.5 (independently verified on `t2-5-blame-commit-summary`), T2.6 (independently verified on `t2-6-commit-history` on 2026-11-14; 68 tests passed, no skips), any of Track 3, Track 4 (no `horizon_ranking`
  schema yet), Track 5 beyond the T5.1/T5.2 PRs below, T7.1 to T7.3.

## T6.2 published ranking API — feature branch `t6-2-published-ranking-api`

2026-11-14: implementation and independent Boss6 review approved at `22c888e`.
The public `/api/v1` ranking endpoints read published `horizon_api` rows through an async,
read-only `anon` boundary. The additive `publication_runs` ledger supplies historical
`publishedAt` and stale metadata; future publishers must write it atomically with serving rows
and the pointer. Canonical T4.5 ranking document validation lives in the pure
`horizon/pipeline/ranking/read_models.py` contract.

Fixture-backed acceptance passed: `horizonserver:test` 37 passed, 0 skipped; API lint passed.
The disposable local PostgreSQL fixture verifies endpoint behavior and database boundaries; it
does not establish that real T4.5/T5.8 publishers or published production rows exist. Retest the
API with those publishers' actual rows when available. No live schema application, hosting, or
deployment was performed.

2026-11-14: Taran's existing `PublicationCache` was adapted in place on isolated branch
`t6-2-peer-cache-reuse` from frozen base `9d6947a`. It now uses bounded async single-flight
producers and stores validated immutable JSON payloads per selected ranking run; every request,
including warm hits and 304s, still resolves its publication through SQL before cache access.
Cold/warm query budgets are ranking 3/1 and member detail 2/1. Cache lifecycle is per app and
closes before the async database pool. Boss round-one fixes now ensure unknown/invalid ranking
and member representations cannot receive conditional 304 responses, and waiter cleanup is
scoped to its own single-flight generation. The exact T6.2 scoped Nx gate passed 49 tests, zero
skips; server lint passed. At that point the imported T6.3 project SQL tests still skipped; the
registered PostgreSQL adapter acceptance is completed in the T6.3 entry below. This cache check
did not claim actual T4.5/T5.8 publisher rows. No external or live service was used.

2026-11-14: A final resolver audit found explicit-season UUID ranking/member reads incorrectly
returned 404 when all mutable alias pointers were absent but immutable ledger and documents
remained. The resolver now builds the requested-season row directly from an explicit season;
pointer-derived latest season remains the omitted-season path, and current/final still require
their pointers. Regression coverage passes cold/warm/304 explicit reads, missing-ledger 404 after
warming, and current/final/default 404 with no pointers. On isolated branch
`t6-2-publication-resolver-repair` from `9af256e`, `horizonserver:test-t62` passed 50 tests with
zero skips, full `horizonserver:test` passed 59 with zero skips, and server lint passed. No schema
or OpenAPI change was needed. Real publisher-row retest remains open.

## T6.3 project API reconciliation — feature branch `t6-3-project-api-reconciliation`

2026-11-14: Adapted Taran's existing `app/projects.py` handlers to the shared asynchronous
read-only database, SQL loader, publication cache, and public metadata/error conventions. Project
selection uses the projects publication ledger and TEXT run IDs; list/history use the shared
paginated envelope. Project documents use the pure `pipeline/projects/read_models.py` contract.
Pending overrides read the actual nine-column T5.4 serving view and enter the ETag only as live
pending state. History is queried dynamically from the published ledger on every request to reveal
backfilled runs without a pointer change.

`horizonserver:test` passed 58 tests, zero failures and zero skips on the reserved Luna PostgreSQL
fixture; its reset reapplies the real `feature_store_schema` Dagster asset before view tests.
`horizonserver:lint`, `horizon-dag:lint`, and OpenAPI export passed. The nine project SQL cases
cover the former skipped peer scenarios plus current-pointer, stale-age, and older-history
backfill regressions. OpenAPI adds the four project routes and makes no semantic changes to existing
paths/components. Detailed source/query/privacy evidence is in
[`T6.3-handoff.md`](T6.3-handoff.md).

This does not claim actual T5.8 publisher output. Summary/detail/timeline rows are local contract
fixtures; final API integration against the real T5.8 publisher documents remains open. No UI,
hosting, live schema application, external service, push, PR, merge, or tracker write was performed.

## T6.4 rankings page — feature branch `t6-4-rankings-page`

2026-11-14: Implemented URL-backed semester, role, engineer project, run and offset filters;
strict T6.2 response parsing; grouped ranking tables; null/unranked handling; freshness and
publication badges; and exact-run member links. Round-one review fixes add API-latest semester
defaulting, complete paginated project choices pinned to a resolved run, stable rubric columns,
composite user/project row keys, corrected tech-lead weights and delayed-response/history tests.
Round-two review fixes retain explicit current-publication UUIDs as dated choices distinct from the
moving current alias, expose project-choice failures with retry and no partial list, and show project
names with context only for duplicate-name disambiguation. `./nx run horizonui:lint`, `test`
(114 passed across 15 files), and `build` pass. The approved disposable API fixture previously
passed `horizonserver:test` (37 passed); API8054/web5176 CUA confirmed explicit current UUID,
moving alias and history restoration, final freshness, default latest semester and ordinary named
project choices. Evidence remains synthetic; no actual Track 4 publisher output is available yet.
Round-three test stabilization (2026-11-14) resolves the URL-effect assertion race and models 450
ranking members across three named projects, with Gamma first appearing on page three. Vitest workers
are capped at four to avoid concurrent jsdom worker contention. Reuse cleanup on top of `9ecfb18`
consolidates the T6.4 adapters into the existing T6.2 contract module, extends the existing registry
and hooks, and renders through Taran's `DataTable` with its optional unranked row class. Serial static
Nx gates pass: `horizonui:lint`, `horizonui:test` (116 passed, 14 files, 0 skipped),
`horizonui:build`, and `horizonui:verify-production`. Earlier independent stabilization runs recorded
112/114, then 114/114; those failures and the repeat are retained in review notes. This was a source-only
reuse refactor with behavior covered by the existing RankingsPage suite; no CUA rerun was needed. No
actual Track 4 publisher output is available yet.

## T4.5 ranking scoring and publication — feature branch `t4-5-ranking-score-publish`

2026-11-14: Implemented the two scoped assets, `horizon_ranking.member_scores` and
`horizon_api.publish_ranking`, on the T4.1/T2.4 contracts. Scoring uses persisted rubric
definitions, role-applicable metric values, tie-aware percentiles, coverage thresholds and
comparison-group ranks. Publication validates shared T6.2 documents and writes leaderboard,
member details, the immutable publication ledger, current/previous pointer and run status in one
transaction. Published and scored retries are read-only; empty runs retain a ledger. Public metric
evidence uses a metric-specific allowlist, including PR URLs whose canonical path exactly matches
their structured organization/repository/number, and excludes nested private payloads. The existing
shared `rankedInGroup` API contract now accepts null for nonranked rows.

The worked input fixture produces overall scores A 91.25, B 61.6667, C 30.3333 and D 6.6964.
`horizon-dag:check` passed 208 tests; the real-asset disposable Postgres suite passed 14 tests and
recorded feature runs `04ba0a2e-b83b-4828-b797-d8b67b6773db` / `d14c6f71-c34b-4809-a0a5-ad702502dad0`
and actual-fixture run `0f0fc72a-4b7f-4a6f-ae86-65d42b909365`. `horizonserver:test` passed 40,
server lint passed, the existing T6.2 DTO/parser tests passed 8, the full UI suite passed 117 tests,
and UI lint/build/production verification passed. The current branch API runtime served the actual fixture on loopback port 58045;
ranking list and member detail returned the expected scores/ranks with no private evidence sentinel.
These inputs are explicitly metric fixtures, not T4.3/T4.4 source outputs. Final Track 4 approval
still requires rerunning scoring/publication against the real T4.3 and T4.4 metric assets once they
land. No hosting, deployment or live-database operation was performed.

Post-freeze privacy review tightened PR URL publication: a ref URL is retained only when its
canonical `/organization/repository/pulls/number` path exactly matches its structured fields.
Pure helper/API evidence tests, the published-document regression, the full pipeline check and the
actual-fixture check all pass. Current-branch API detail on loopback port 58045 returned only the
canonical PR reference; the temporary API server was stopped after verification.

## Ready but not pushed (Yash must push; agents here cannot)

Both were built and tested on 2026-11-13/14 and are committed locally as Yash. Git bundles are
on Yash's Mac in `~/Documents/App Dev/Infra/horizon-land/` (`t1-1.bundle`, `t7-1.bundle`).

| Branch | Commit | Feature | Tests |
|---|---|---|---|
| `t1-1-project-sources` | Replayed original T1.1 commit onto `horizon/session-base` (`5d846ea`) | **T1.1** project roster and Gitea PR source tables (6 tables, 4 schema-prefixed Dagster assets, 3 blocking checks, `project_source_runs` completion manifest) | `./nx run horizon-dag:check` with local `HORIZON_TEST_DATABASE_URL`: 49 passed; Dagster fixture run `57e26097-c9cc-4cd4-9381-2381636e3c9a` wrote 1 row per source table and a complete manifest. Ready for independent boss review; see branch tip and fixture command in handoff. |
| `t7-1-access-control` | `4b65aa3` | **T7.1** access control: `access.sql` (RLS on every Horizon table, revokes from `anon`/`authenticated`, reader and writer grants and `USING (true)` policies), audit log, OIDC alias settings, `docs/auth-setup.md`, `test_grants.sql` | 65 pass with a local Postgres (62 without) |
| `t7-2-run-monitoring` | Local feature commit | **T7.2** shared source retry policy, registered run/logical-failure sensors, registered source freshness checks, fail-closed project-run adapter, and exact known `horizon_api` anonymous grants | `./nx run horizon-dag:check`: 73 passed, 0 skipped on isolated PG 55435; gitleaks clean; independent review pending |

## T7.3 non-hosting orchestration (current branch)

The local `t7-3-weekly-pipeline` branch adds the Sunday 23:59 America/New_York `weekly_sources`
schedule, New York ISO week and configured-season tags, `horizon_weekly` as the manually
reviewable shared graph of currently implemented assets, and a per-repository fanout sensor
with a four-run active cap and cursor-backed pending reservations. Projects/ranking sensor
factories emit real RunRequests when exact named target jobs are supplied; production registers
no fake T4/T5 jobs and reports their unavailable contracts clearly. The complete-pipeline gate
remains open until the actual project/ranking publishers land. Local verification is
`./nx run horizon-dag:fixture-t73` (actual shared graph, temporary local Git, fake APIs, local
Postgres) and `./nx run horizon-dag:check`; see `docs/operations.md` for exact behavior and
dependencies. Hosting/container acceptance is excluded.

2026-11-14: Track 7 boss independently approved the authorized non-hosting scope: 92 tests
passed with zero skips on a fresh isolated Postgres cluster, and persistent Dagster run
`f00c5bc1-3147-4e41-b3a3-5d16b1ce8c5f` materialized all 35 real available assets with complete
source/repository manifests. Sixteen available checks passed; missing survey/SOW contracts
remain explicitly unavailable. All 35 keys are schema-prefixed, nine ordered stage groups hold
at most ten assets each, and owner/spec/purpose/run metadata was verified in the browser.
Master verification and final real publication completion remain separate gates.

`t7-1-access-control` was stacked on the two #140 commits (`1a6215e`, `053eaad`). #140 is now
squash-merged, so rebase before opening the PR:
`git rebase --onto origin/master 053eaad t7-1-access-control`.
Both PRs target `master` and need Ian's approval (see `workflow.md`).

## Open PRs touching Horizon

| PR | Author | Feature | State and next step |
|---|---|---|---|
| #134 | mamidannaarshia (Arshia) | T5.2 SOW upload + `/api/horizon/sows` | **Approved by Yash 2026-11-14.** Tested end to end on staging (upload, confirm, S3 object, delete, 401s). Before merging: someone with access clicks "Approve workflows to run" so CI runs; Arshia runs prettier on 5 files (CI will fail otherwise) and stops swallowing S3 delete errors. Merging deploys People Portal to prod. Overlaps Mohammed's T3.1 service-token auth. |
| #135 | MichaelHiddenMB (Michael) | T4.1 ranking schema and runs | Closed automatically; peer implementation replayed locally as `d39dce9`, iteration 1 fixes committed on `t4-1-ranking-schema-reuse`, ready for root review. No remote branch or PR changed. See `review-notes.md`. |
| #141 | innovateshah | T5.3 SOW ingestion and Claude breakdown | Opened 2026-11-14. Its audited head `1dca539` had no T5.3 ingestion implementation. The separate local implementation on `t5-3-sow-ingestion` was approved by Boss5 at `5be3c58`; remote PR #141 was not changed by that work. |
| #124 | mamidannaarshia (Arshia) | T5.1 project health rubric proposal | Waiting on Yash's rubric decision. Decide, then merge or request changes. |
| #123 | tvworks22 (Taran) | T6.1 + partial T6.2 (original PR) | Superseded by #132/#133 and #140. Close it with a short thank-you comment pointing at those PRs. |

T5.2 reuse/repair is frozen on local branch `t5-2-sow-upload-reuse` from approved base
`b915e07`. PR134's implementation remains its original Arshia-authored commit; the
Yash-authored repair commits preserve reuse while fixing T3.1 role context, mutable upload-key,
DOCX validation, persistence and failure handling. Local Mongo/HTTP and regenerated SDK
acceptance use synthetic fixtures only; no peer branch or remote was changed. Independent Boss
review passed 185 server tests, 42 UI tests, both builds, and the real card upload/progress/error,
member download and executive delete flows. The 607-byte PDF download SHA and CUA screenshots are
recorded in the review evidence and `/Users/supernova/Documents/App Dev/Infra/horizon-land/expanded-scope-2026-11-14/track5/boss-t52-cua`.

## Staging cleanup still to do (Ian's box, ask first)

Staging is still running Arshia's #134 build (`people-portal:branch-staging/pr-134-sow-upload`).
When testing is finished:
1. Point `PP_IMAGE` back at `people-portal:branch-master` and force a redeploy (see
   `staging.md`).
2. Delete the temporary branch: `git push origin --delete staging/pr-134-sow-upload`.
3. Remove the scratch file `/tmp/sow.txt` on the box.
4. Tell Ian that an Authentik recovery link was generated for the admin user and that staging was
   redeployed.

Also leftover on origin: branch `horizon/land-segmented` (from the closed #125); safe to delete.

## Next actions, in order

1. Yash pushes T1.1 and T7.1 (commands in `workflow.md`), then open both PRs and ask Ian to
   review.
2. #134: approve the CI run, get the prettier fix, merge once green.
3. Michael re-opens T4.1; verify, approve, squash-merge.
4. Review #141 (T5.3).
5. Close #123; decide on #124.
6. T2.5 and T2.6 passed independent review on 2026-11-14. The combined Track 2 check passed 68 tests with no skips; real offline Dagster runs passed all 10 checks, including force-push replacement, co-author deduplication and persisted-count reconciliation. T1.3 remains deferred by the session decision.
7. Roll staging back (above).

## Open questions for Yash

- Has the `public`-schema change that came out of the T7.1 follow-up decisions (2026-11-14) been
  run against the live Supabase database? Unconfirmed; ask Yash before assuming either way.
  Either way, `access.sql` must be applied before any Horizon data is reachable through the
  Supabase API.
- T5.1 rubric choice (Arshia's proposal in #124). A reminder to ask was scheduled for Nov 16.
- Should missing delivery data count as 0 instead of NULL? (No answer yet.)
- A resolved member with Git activity but no surviving code gets real zeros, not NULL. Proposed,
  not confirmed.
- Delivery bias: owners come only from merged PRs, so unfinished tasks never count against
  anyone. Proposed fix: take assignees from the SOW in T5.3. No answer yet.
- Production hosting is undecided. Semester dates 2026-08-31 to 2026-12-11 are placeholders.

## On hold

- A one-shot local dev stack script for People Portal + Slack (`setup-dev-stack.sh`, on Yash's Mac
  in `~/Documents/App Dev/Infra/`). Only syntax-checked; Yash paused this on 2026-11-14.

## Live schema application — 2026-11-14

Master applied the verified T1.1 + T2.5 `horizon/pipeline/schema.sql` at revision
`51ea0f91358d088ac29ab5a0f1b2eb8298327b8a` through the `feature_store_schema` asset on
2026-11-14 at 05:47:48 America/New_York (10:47:48 UTC). Schema materialization run:
`5b91aa69-636b-40f3-b43f-184724742634`.

- Executed SQL SHA-256: `345d5f008aee3cb35a9df31ba5f3c58da249385001546847e19ce4ced6876ce9`.
  The exact static statements are the file at that revision; a copy accompanies the local handoff
  as `evidence/t1-t25-live-schema.sql`.
- Added the dedicated `horizon_gt_features` schema with 19 source/feature/manifest tables,
  including the six T1.1 source tables, source completion manifest and T2.5 blame summary.
- Existing legacy `public` tables and all their row counts were preserved. No data was migrated,
  pruned or deleted. Anonymous source-schema access is denied; legacy raw-table RLS is unchanged.
- Published project/ranking read models do not exist yet. Public read-model grants are separate
  T7.2 work, not evidence that the missing publishers or full weekly pipeline are implemented.
- No application hosting/deployment was performed. Credentials were supplied only through an
  environment reference and are absent from the SQL, logs and handoff.

Master applied the independently verified T2.6 schema at revision
`a471a3cd7590520d20efd8ad57092af11e599cdd` through the same schema-only asset on
2026-11-14 at 06:20:07 America/New_York (11:20:07 UTC). Run:
`e1ec1b7d-7cd7-4181-977c-b0d208e61619`. The additive change creates `git_commits`,
`git_commit_coauthors`, the member activity view and the identity evidence count column.
Schema SHA-256: `c88b2baa8c1a834e9cc71a84466efb2493122a8b1345c82cda32da0aa5c0539a`.
Exact SQL and before/after metadata are in `horizon-land/evidence/t26-live-schema.sql`
and `supabase-schema-t26.json`. Every preexisting table count was preserved; anonymous
source-schema access remains denied. No source execution, live backfill or pruning occurred.

Master applied the verified T7.2 schema adjunct at revision
`4990095d16eb33b62243ed180abf4a6852eec934` on 2026-11-14 at 06:23:39
America/New_York (11:23:39 UTC) through `feature_store_schema` run
`ada5079c-ecf5-480f-8ab3-0fd4d4035184`. SHA-256:
`d3d600c5575eb1b197bd69265c896fcdf8d8958c3d68c4f0f6c46fc040c37d45`.
This prepares the empty `horizon_api` namespace and anonymous usage; its six known
published read-model tables do not exist yet, so no published rows or successful
public app are claimed. Existing source/legacy row counts and raw privacy were
preserved. Exact SQL and metadata: `horizon-land/evidence/t72-live-schema.sql` and
`supabase-schema-t72.json`. Reapply the schema after the real publisher tables land
to grant those existing tables SELECT only. No default wildcard grants were added.

## Authorized delivery verified — 2026-11-14

Master approved T1.1, T2.5, T2.6, T7.2 and the non-hosting scope of T7.3. The final
independent pipeline check passed 92 tests, zero failures/skips, with build/Ruff clean.
The real weekly source job 71233db5-49bf-4391-8175-baade2c7ca96 generated a sensor
request that executed repository job 87424824-860f-4e8d-9e98-1ca5c9f50ac2; both
source/repository manifests completed and the repeated sensor tick produced no duplicates.
Available-graph job 2a945322-e8eb-4c2f-ab2a-6aad8efe5b2c materialized 35/35 real assets
with 16 current checks passing and only the two absent survey/SOW contracts unavailable.
API 36 tests and lint, plus web lint/tests/build, passed on the reused open-access baseline.

Master's browser review covered the global graph, all nine groups, weekly job, schedule,
asset run/row/null metadata and successful 53-step timeline. The local reviewed job remains
open at http://127.0.0.1:3054/locations/pipeline.definitions/jobs/horizon_weekly. Schedules
and sensors are registered and stopped; no real upstream source or Slack call was made.
Live sheet scopes and upstream master/PR heads were rechecked before handoff, unchanged.
No sheet checkbox, remote branch, PR or teammate message was changed. Bundles/reports are
in the user's horizon-land delivery directory.

The unified verified schema at 75b0950934db0b8447a173a7b2271a4a9998189b was reapplied
idempotently through feature_store_schema on 2026-11-14 at 07:06:57 America/New_York
(12:06:57 UTC), run f823b377-e787-4f49-87f3-7f6f145bb617. SHA-256:
`a5eca4c5f4a894db9fb90132e2477abbd50da252312e110dd97005e742c3229e`.
Every preexisting table count was preserved. Exact SQL/metadata are delivered as
`evidence/final-live-schema.sql` and `evidence/supabase-schema-final.json`. Sources remain
private; horizon_api is prepared but has no real published read-model tables yet.
No live source execution, backfill, prune, VACUUM, data migration or hosting occurred.

The real survey/SOW→project→ranking→publication→API acceptance gate remains OPEN by
Yash's decision, pending teammates' actual implementations. T1.3 is deferred in full,
T7.D skipped, T7.1 removed, T6.7 on hold. Hosting/container criteria are excluded.
Contract fixtures are explicitly identified and never count as real publishers.

### T3.2 — Monthly peer-rating survey (2026-11-14)

Implementation is complete and ready for review on `t3-2-monthly-survey-assignments`, based on approved T3.1 commit `b915e07934d533c25e9cde71c356c18665f033a0`. Added immutable `2026-11-v1` question definitions, real Mongo round/assignment/response models and indexes, monthly Agenda jobs, executive-only round create/close/regenerate endpoints, and assignment derivation from the shared T3.1 roster provider. Unit coverage checks the exact 22 baseline pairs, role overlaps, question sets, no self/PM pairs, New York November 2026/DST boundaries, lifecycle and invalid month. Local Mongo acceptance persists 22 assignments and confirms idempotent regeneration preserves a submitted row's question snapshot. `./nx run pplserver:test-unit` passed 156 tests, zero failures/skips; `./nx run pplserver:survey-acceptance` passed against dedicated loopback MongoDB port 27025; `./nx run pplserver:build` and pinned prettier check passed. No external services were used. The approved multi-role interpretation is recorded in `review-notes.md` and `integration-contracts.md`.

## 2026-11-14 — Current integration checkpoint

Eighteen of 37 active rows are independently verified: ten foundations plus T3.1, T3.2, T4.1, T4.2, T5.1, T5.2, T6.2 and T6.4. The existing Arshia SOW upload and Taran frontend/backend are reused. Current missing-feature work is T3.3 survey form, T4.5 deterministic scoring/publication and T5.3 actual SOW ingestion. Combined server regression passed 192 tests with no failures/skips and actual provider/survey/SOW acceptances passed. Details and feature bundles are under horizon-land/expanded-scope-2026-11-14 and horizon-land/RUN_STATUS.md outside the checkout. Final real publisher/API/web and complete horizontal Dagster review remain open. No hosting or expanded-scope live schema operations have occurred.

### T3.3 — Survey form and submission (2026-11-14)

Locally approved by independent Sol review and Master at code50130284 on t3-3-survey-form-submission. Authenticated member routes are /api/surveys/me and /api/surveys/assignments/{assignmentId}; existing executive round routes and People Portal permissions remain. Canonical text identity, cached roster names, strict exact question/value validation, transactional assignment snapshot/response writes and one-time submission preserve respondent privacy and immutable role/question snapshots. The UI has independent card loading/errors, N/A, removal and shared badge updates. Standalone MongoDB returns generic503 with no partial writes; replica set required.

Master/Boss verified165server tests/0skip and real registered HTTP/Mongo replica acceptance, including large text IDs, closed/wrong-owner rejection, malformed IDs, rollback, concurrent submit and regeneration races. Final Master UI checks:46tests, full lint0errors with the same17baseline warnings, build and pinned formatting. Necessary existing lint errors were removed using honest types, unchanged initializer side effects and shared context/variant modules; no suppression or peer feature redesign. OrgChart retains domain teamContext arrays through a library adapter, initial/lazy children, siblings and navigation. Independent native synthetic visual review passed. Strict discriminator/export and actual app-config type regressions were repaired and tested.

The usual build's plain tsc does not check referenced appconfig. An additional real app-config check has zero new diagnostics compared with the pre-cleanup baseline; four existing diagnostic groups remain in unrelated app-sidebar/editor-theme/nav-user/calendar files (five occurrences). This is not a claim that the broader People Portal app typecheck is clean. Root evidence/normalized comparison and preserved original failures are in the external handoff. No external service, hosting, live schema or remote write was performed. The whole weekly Horizon pipeline remains unfinished.


### T3.4 — Survey export and Supabase ingestion (2026-11-14)

Locally approved at codea610b399 on t3-4-survey-export-ingestion, basea0def79. Reuses the T3.3 submitted response and immutable assignment-role snapshots through the service-token-only /api/horizon/survey-responses route. The regenerated Python SDK preserves required nullable rating values using the documented post-tsoa OpenAPI correction. Missing value is rejected; explicitnull is N/A, and bool/string/fraction/out-of-range values are rejected before persistence.

Exactly two real assets survey_responses/persist_survey_responses validate exports and transactionally upsert private rounds/answers with independent SQL counts and shared source_fetch_runs proof. Fetch-start timestamps plus the season lock reject delayed older empty/nonempty exports; completed same-run retries preserve proof and current markers read-only. Aggregate na_answers metadata contains no respondent attribution. The pure semester_rating_means returns the frozen RatingMean contract, omits all-N/A keys, averages each round before equally weighting rounds, and counts distinct non-null respondents. T4.3 must import it and select current rows by latest successful proof markers, including valid empty proof; integration-contracts.md defines the filter.

Independent Master208pipeline tests/0skip, Ruff/build, real ownMongo27036→registeredHTTP→generatedSDK→PeoplePortalClient→Dagster→PostgreSQL55475 twice passed, runsa5947df4-280a-4dda-875c-ed661a306633 and68710065-a970-48d6-8785-aa862cd2b007 (one round/six answers, exact proof and idempotent SQL). SolBoss3 independently passed203full+195PPserver/0skip, final36affectedtests/format, ownHTTP/SQL/CUA and old-code mutation proofs. Missing-value old-client mutation fails; strict current client passes. Actual mixed-N/A persistence+read-only retry metadata matches SQL2answers/1NULL. Seven native browser screenshots confirm horizontal lineage/groups/owner/kinds/checks and actual successful runs. Final canonical combined276pipeline/0skip plus195server/0skip and pinnedformat passed after stacking realSOW/ranking code.

The feature-local full fixture materialized40/40 assets and passed survey freshness. Its SOW check was intentionally false because that branch lacks T5.3; this does not claim whole-project completion. Exact paired Mongo/PG actor guards preserve ordinary T3.3 compatibility and reject unsafe/cross-actor/routing targets before connection. No external services, live schema, hosting or remote writes were used. Track3 implementation is complete; final whole-project real-dependency and deployment-free handoff gates remain open.

## 2026-11-14 — T5.4 final Master/Sol approval

T5.4 code082bd99d138fa8f9d4639dfd25fc64144c39d223 approved. Same-agent fixes bind matching output to the exact running project scope/task fingerprint and authoritative current-run SQL, reject foreign/missing/tampered provenance before writes, and keep winning completion rationales coherent. Final fixture test requires an injected guarded exact actor fixture; no hardcoded fallback. Master and Sol separately ran303 pipeline tests/zero skips plus Ruff/build on their own suite/fixture pairs. Master actual registered parsed PDF→T5.3→T5.4 runa740a2f5-cfd4-44d3-92eb-2fa0f3361a06 succeeded with two tasks/one match/two statuses; SQL confirms done1/uncertain vs unfinished0/none, explicit SOW owner retained and security-barrier view. Final test transitions the disposable project run to computed to exercise immutability; T5.8 still owns real publication lifecycle. Sol persistent run6c194d6b-09d5-4430-81bc-1ff15d87c31d, six assets/four checks and native horizontal CUA approved. No project publisher or whole weekly completion claim.

Earlier294-review gate touched the feature fixture in one hardcoded test and was not accepted as all-own proof. Same Luna repaired it; independent final303 checks use only assigned actor pairs. No cross-actor cleanup was attempted. Master local canonical replays d88f43a/6fcd2c2/0c3b987 preserve survey registrations and other guards. Full-project integration remains open; all external boundaries synthetic and no live changes, hosting or remote writes.

## T5.5 Engineering flow metrics — implementation complete, Root review pending (2026-11-14)

Branch `t5-5-project-flow` is based on `77ae4041bcff196ca2b9d6d148e34adb7acc2cec`.
It adds the seven live T5.5 PR-flow metrics to the shared `horizon_projects.project_metrics`
schema and registers one real project calculation asset/check in group
`12_project_metrics`. The writer follows the real T5.3 project run, validates all pinned source
runs before replacing only its own keys, records per-row provenance and limitations, and commits
all project/week rows atomically. It preserves peer-feature metric keys and leaves the project
run `running`.

Root policy is applied: complete source pins establish repository eligibility, but T1.1's
latest-state PR/review rows cannot be historically pinned; exact event-time cutoffs and this
limitation appear in private evidence. Full first calendar week, New York/DST elapsed time,
current partial week, missing-source NULLs, true empty-source zeros and fail-closed malformed
chronology are covered. The completeness check validates the project-run row, every current
exact-season nonarchived project/week pair, all seven keys, finite nonnegative values and
key-specific missing reasons. T1.1 project-roster history is not versioned, so subsequent check
re-evaluation uses the current roster and fails visibly if it differs.

`./nx run horizon-dag:check` passed build, Ruff and 361 tests with zero skips using own feature
database `127.0.0.1:55501/horizon_t55_feature` and own fixture
`127.0.0.1:55504/horizon_t55_feature_fixture`. The real registered Dagster fixture run
`ba20285f-6717-4592-9735-e96ef40b9ebc` persisted 14 rows for two projects across one week,
passed independent SQL reconciliation/checks and stayed `running`. The required actual
flow-only child retry `c671313f-f28d-4e3b-9405-635b6ae67ade` reused that parent business
run through Dagster IO; the automatically evaluated check passed for both execution IDs, and
SQL confirms the child execution ID has no project-run or metric rows. The check validates
the loaded immutable project-run scope and now distinguishes its business run ID from the
child execution ID. Regression coverage
deliberately deleted a metric (integrity check failed), retried (row restored and peer sentinel
preserved), verified whole-asset rollback, rejected a missing project run and accepted a valid
empty season. Feature-agent CUA was deferred to independent review; no live database, external source or publish/hosting action is claimed.

## 2026-11-14 — T6.4 latest peer UI reconciliation

The latest Taran PR123 head32f424f was rechecked and its14new commits replayed in original order with Taran authorship preserved. Public UI/shared foundation1736a58, existing PublishedRankings adapter422cda1 and cache repair9d6947a are independently approved. Existing Taran pages/styles/motion/lazy loading/DataTable are retained; the rankings page uses the existing single T6.2 DTO/registry/hooks with URL filters, pinned run IDs, complete project choices, pagination/error/race/NULL safeguards. No page was rebuilt.

Source suite156tests/21files/0skip, lint, build and strict production verifier pass. Master independently passed158tests including two separately written cache counterexamples, lint and uncached default/API/mock production builds; every build excludes fixture/demo/MSW code. Sol review independently passed156tests and all three production modes. Actual local API8054 browser checks cover current/final/explicitUUID/TL grouping/unranked rows; native feature and Boss screenshots/hashes are retained in external evidence. Shared8054 reads synthetic T6.2 fixture data, with no identity or DB writes.

Review found integration regressions evicting the newly fetched current query itself and evicting immutable UUID data first loaded through current selection. Permanent tests now prove own-query retention, no redundant active-observer refetch, immutable UUID retention and scoped invalidation. The source mock boundary stays strict DEV+compiletime-allowed+explicitmock; Vitest-only config supplies test constants, with no production test-mode bypass.

This is UI/T6.4 approval only. The isolated peer import still contains existing T6.3/T6.5/T6.6 code awaiting exact backend/document adaptation. T6.2 shared async payload-cache integration is next. Full API suite and mainline peer-stack integration remain open; no approval is claimed for those pending features. T6.8/T6.9 are absent and must be implemented; T6.7 remains held. All production/live/hosting/remote operations remain excluded.

## 2026-11-14 — T5.5 final Master/Sol approval

Approved code64122223985095a8c1fdadfbc01903ebcd20333a. Master/Sol separately361tests/zero skips plus Ruff/build on owned55503/55506 and55502/55505. The actual registered parent→subset counter failed original9ded because check queried child execution ID instead of persisted business ID. Same Luna fixed the check to consume/verify exact ProjectRun scope, and original independent retry now succeeds: Solparentbb5dc2e9-63ae-4da3-bdc9-38050a4f1929→subset4450acea-14c5-4424-a0d8-b260583a17f8, both automatic checksTRUE,14rows underparent/no childbusinessrows. Seven real SQL metric values and seven source_unavailableNULL rows reconcile. Six independent native CUA views verified horizontal lineage/group/job/detail/subsetSUCCESS; all reviewer services stopped/browser released. Table/key-preservation/rollback/empty/source-boundary rules passed; latest-state source and current-roster limitation remains explicit. Real full project publisher/weekly gate still open. No live/hosting/remote writes.

## 2026-11-14 — T6.3 final Master/Sol approval

Approved codef82aa91e72c90b2ad634b24beaf3c9b2ef2cc4eb (source54c77c8). Master/Sol independently full58APItests/zero skips, all nine separately authored Master counterexamples, lint and structural OpenAPI compatibility pass on distinct owned55450/55451. Original9a failed omitted-season pending/history defaults, runlatest policy, explicit ledger without pointers, detail/timeline asOf conditional validation and exact health/finding enums; same Luna closed all cases and strict date/NULL/risk-count/numeric contracts. Actual feature_store_schema and real T5.4 security-barrier nine-field view/anon grants/private+write denial are exercised; T5.8 summary/detail/timeline documents remain clearly labeled contract fixtures. Dynamic history includes late published backfills without stale cache. Canonical source stack preserves all14 original Taran commits/UI/cache and real survey/SOW/ranking/flow code. Actual real T5.8 publisher output still required at final gate; no UI redesign, live data/schema, hosting or remote writes.

## T4.4 delivery metrics — implementation complete, frozen T5.8 publication retest pending (2026-11-14)

Branch `t4-4-delivery-metrics` implements pure `verified_completion`, `on_time_rate`,
`team_verified_completion`, and `team_on_time_rate` calculations plus the single
`horizon_ranking/delivery_metrics` asset. The asset depends on frozen `ranked_members` and the real
T5.4 `sow_task_status` producer, preserves T4.2/T4.3 keys through the existing key-scoped writer,
and is an explicit input to T4.5 scoring. It does not add schema DDL.

The selector pins `RankingRun.project_run_id` and checks the published project run, matching
season/as_of publication ledger, frozen summary `has_sow`, and shared `ProjectTimelineDocument`
(run/project/as_of, SOW identity, unique task IDs, progress total). A registered non-NULL scenario
executes the existing T5.3 parse and T5.4 status/match assets, then fixture-binds only the future
T5.8 publication ledger/summary/timeline boundary. Thus numeric task values, owners, and matches
come from the actual local source assets, while publication is not claimed as real. The selector
requires exact task and status sets, private status `as_of` equal to the selected project run's
`as_of`, and one consistent historical breakdown; missing, all-deleted, extra, cross-SOW, and
mismatched-as-of proofs fail before writes. A NULL project run succeeds with `no_sow` without
touching future project serving tables.

The final feature-owned `./nx run horizon-dag:check` output is recorded in
`expanded-scope-2026-11-14/evidence/t44-full-check.log`; registered loopback databases are
`horizon_t44_feature` / `horizon_t44_feature_fixture` on 55492/55495. Acceptance covers worked
A/B/TL values, overrides and fallback, NY-local due/completion and DST folds, future due and
semester-end undated tasks, NULL/no-SOW/empty-set reasons, status/proof failures, key-scoped peer
preservation, terminal replay, and integrity rejection of nonfinite/out-of-range ratios or invalid
missing reasons. The actual T5.8 publisher and final scoring integration remain open; no full
Track4 score or whole-pipeline acceptance is claimed.


## T5.3 real-document follow-up Master acceptance — 2026-11-15

Master and SAME Sol5 independently accepted 4a6eec1 on 2026-11-15: each full537/zero skips/Ruff/build; Root23/Sol25 private corpus checks, all nine originals unchanged, four ordering failures repaired, v1 retained/v2 selected once then cached. No real Claude request/key; semantic quality, citation/date grounding and joint complete-pipeline acceptance remain explicitly unverified.
## T5.9 Master acceptance — 2026-11-15

Master and SAME Sol5 independently accepted a877c12 on 2026-11-15: each full527/zero skips/Ruff/build, four unchanged counters and two actual registered cases. Root retained run4c959ac1-9eaf-423d-95a9-48d243e08e1b and read-only subset/terminal replays; seven native Dagster JPEGs verified. T5.8 risk is explicitly external/unimplemented; actual risk/health/publication/full-weekly and real Claude quality remain open. Additive private DDL has not been applied live.
## T6.6 independent acceptance — 2026-11-15

Master and SAME Sol6 approved product c2d09906 after each full172/zero skips, seven unchanged negative UI probes, lint/typecheck/build/uncached production checks. Reused Taran project pages/client/cache/styles; fixed nullable/season/run selection and inherited mobile sidebar cascade. Independent fresh mobile/desktop original screenshots and exact geometry show hidden closed sidebar, drawer/Escape/focus, no overflow/stacked rail and preserved desktop256/64 sidebar/360rail. Actual anonymous API/SQL contract fixtures pass; these do not replace T5.8 publisher output. Final actual publisher, nullable activeContributors, generated TypeScript and complete weekly integration remain open. No hosting/live/remote operation; Yash authorship and redacted Gitleaks pass.

## T6.8 independent acceptance — 2026-11-15

Master and SAME Sol6 approved source989037348e589139e555ce1f018e91253eeb3c27: each API75/zero skips and final UI197/zero skips plus lint/typecheck/build/uncached production verifier. Reuses the existing Taran shell/client/table/rubric and API resolver/cache; one filtered serving query, canonical-person context selection and exact six-column safe browser CSV. Two independent URL/filter findings were fixed by the same implementer. Native desktop/mobile selection/pagination/validation/export passed; Master also read actual retained T4.6 publisher/finalizer rows through the new API with exact scores/ranks, query budget and privacy checks without database writes. No new DDL/dependencies/scoring or contact data. Generated TypeScript, T6.9 and complete combined weekly acceptance remain open.
