# Review notes: what was tested, what was found, what drifted from the spec

## T5.7 — ownership and capacity metrics (2026-11-14)

- Added one pure calculator and one registered `horizon_projects/project_ownership_metrics`
  asset with its SQL-backed `project_ownership_metric_integrity` check. The asset consumes the
  real `ProjectRun` and actual project-source, completed-run, pinned blame-summary, default
  branch activity and PR-linked activity dependencies. It replaces only eight T5.7 keys in the
  existing table and writes only the run's current New York Monday week.
- Root froze T=0, T_res=0, all-unresolved, no-repository and missing-pin semantics before work.
  Missing any project repository pin makes seven source-dependent keys NULL/`source_unavailable`;
  the unique current engineer/tech_lead roster count remains observable. No repo is an observed
  empty scope. Pin validation rejects malformed, incomplete, wrong-repository and future proofs
  before replacement. The source snapshot note records that activity and roster content remain
  latest-state; no historical reconstruction or identity aliasing is claimed.
- The actual registered feature fixture used only ports 55516/55519. The parent and subset
  automatic checks passed with business run `0165b0fd-d1eb-4afa-8fd4-4dcff5f822e8` and retry
  execution `afdbbf50-e5ae-447e-a7af-710372cf3c6a`. SQL reconciled 48 rows (six projects, one
  week); all seven flow and five review keys survived, and no child metric rows were written
  under the subset execution ID. A deliberate 0.9 top-share corruption failed the integrity
  check, repair restored it, and an injected seventh-insert error rolled back all eight-key
  replacement. Exact rows/math and commands are in
  `expanded-scope-2026-11-14/evidence/t57-feature-acceptance.md`.
- Unit cases cover strict-half ties, unresolved-only and zero-line projects, former members,
  active PM versus engineers, UTC activity-window boundaries, DST current-week selection,
  no-repository known zeros, missing pins and invalid pins. The full Nx check passed 431 tests,
  zero skips, plus build/Ruff. Root/Sol independent code approval and Sol/Boss5 native visual
  review remain open; no feature acceptance or whole-project completion is claimed here.
- Boss found `eligible_summary_rows` counted every pinned row before filtering ineligible rows.
  The counter now increments after `eligible=true` validation. Permanent ineligible-only and
  mixed-row assertions confirm evidence counts (0 and 1) while ineligible line counts remain
  excluded from all formulas. Focused Nx unit/database tests passed 13/13 and Ruff passed; no
  full-suite rerun was needed for this evidence-only correction.

## T5.6 — review-process metrics (2026-11-14)

- The live T5.6 scope requires five project/week keys, including
  `merged_prs_approved_share`. Implementation reuses T5.5's New York Monday week windows, UTC
  instants, latest-state T1.1 source limitation, source-pin validation, and project-run transaction
  pattern. Counting reviews are limited to the three approved states and exclude the PR author by
  casefolded login. A post-merge review may affect the weekly review-process denominator but never
  the pre-merge approval/no-review/review-count numerators. Reviewer identities are tagged PK
  versus casefolded login, with no alias matching.
- Feature-owned `55507/horizon_t56_feature` and `55510/horizon_t56_feature_fixture` acceptance:
  `./nx run horizon-dag:check` passed 404 tests with zero skips, plus build/Ruff. The actual
  registered parent→subset flow produced business run
  `e76cb947-504d-4337-8995-1cafc5a3a1c9` and subset execution
  `da9b745c-9f2d-4a97-83a7-c659534c414b`; automatic checks passed for both. Independent SQL
  verified 10 rows, five source-unavailable NULLs for the missing-pin project, the five worked
  values recorded in `status.md`, no child run/metrics, key preservation and atomic rollback.
- Regressions cover self-review exclusion, login casefolding/namespace collisions, zero-merge NULL
  reasons, real zero distinct reviewers, late approval exclusion, chronology errors, mismatched
  business scope, out-of-range values, malformed JSON evidence and a corrupted NULL
  `distinct_reviewers` value under complete source. The latter is rejected; source-unavailable
  still produces five NULLs. No independent Boss review or native CUA approval is claimed here.

## T5.5 — engineering flow metrics (2026-11-14)

- Added seven exact live-scope keys to the shared, additive
  `horizon_projects.project_metrics` table. The real registered
  `horizon_projects/project_flow_metrics` asset follows T5.3's running project run and uses
  T1.1's persisted PR/review tables. It replaces only its seven keys in one transaction, refuses
  non-running retries, validates every pin before the delete, and leaves other feature keys and
  history untouched.
- New York Monday weeks are generated from the full calendar week containing `window_start`
  through the week containing `as_of`. The current week ends at `as_of`; event counts use
  `[week_start,end)`, while first-review observation uses `submitted_at <= as_of`. Durations
  use UTC elapsed time across DST. If `as_of` is earlier in the same calendar week than a
  midweek `window_start`, that containing partial week is still emitted; if `as_of` is in an
  earlier calendar week, the project emits no weeks.
- A complete pinned repository with no PRs is observed empty and produces count zeros plus the
  key-specific median reasons. Any required repository with no pin makes all seven rows NULL
  with `source_unavailable`. Malformed/wrong-repository/future pins and pre-creation review,
  merge or close timestamps fail before feature replacement. Review qualification is limited to
  APPROVED, REQUEST_CHANGES and COMMENT with a submitted timestamp and a different
  case-folded login; self-review and uncounted states do not become observations.
- T1.1 PR/review rows are latest-state and carry no historical source `run_id`. The project run
  pins repository eligibility/provenance only; event times are cut off at `as_of`. Every
  evidence row records this limitation. The source project roster and its `window_start` also
  have no versioned project-run snapshot. Consequently, later re-evaluation of the completeness
  check reconciles against the current exact-season nonarchived project roster; if that roster
  changes, a missing/extra project-week will fail the check instead of claiming historical
  roster reconstruction.
- The SQL-backed integrity check verifies the project-run exists, exact project/week coverage,
  exactly seven keys per pair, key-specific NULL reasons, finite/nonnegative values, and
  source-pin provenance. A registered Dagster fixture materialized 14 rows for two projects and
  one week; SQL reconciled 7 observed values and 7 NULL/source-unavailable values, the
  independent check passed, a deliberately deleted metric failed the check, and retry restored
  it while preserving a T5.6-like sentinel key. A separate valid empty season returned zero
  rows; a missing project-run failed the check. A synthetic insert fault proved rollback.
- The three-week fixture covers full-week behavior, boundary merge/close, unioned touched PRs,
  late first review, self-review, excluded reviews and 169-hour DST. The worked Nov 2 example
  independently asserts all seven requested values and reviewed/waiting/excluded denominators.
  `./nx run horizon-dag:check` passed build, Ruff and 361 tests with zero skips on the
  feature-owned 55501 suite DB and registered 55504 T4.5 fixture DB. Actual Dagster run:
  `409a8ec7-3c9b-4cd9-af61-bf1f2acf00d2`; it remains `running`, as T5.8 owns later
  project-run publication transitions. No live/external source was used.
- Boss's registered subset-retry reproduction found that a new Dagster execution ID is not the
  T5.3 project-run business ID. The integrity check now consumes the real `ProjectRun` asset
  input, compares its immutable season/year/as_of/source-run scope with the persisted row, and
  reports execution and business IDs separately. It accepts verifiable running/computed/
  published history and rejects missing, failed or mismatched business scope. This keeps valid
  child execution retries independent of their business snapshot ID.
- Regression now runs the registered parent job then a real flow-only child job in the same
  Dagster instance. Both automatic checks pass, the child emits 14 rows against the parent's
  run ID, and SQL proves the child execution ID has neither a project-run nor metric rows.
  Parent execution/business ID `ba20285f-6717-4592-9735-e96ef40b9ebc`; child execution ID
  `c671313f-f28d-4e3b-9405-635b6ae67ade`. The same suite retains the corrupted-row rejection,
  row repair, terminal-writer refusal, missing-run rejection, empty-season success and
  transaction rollback regressions. Final `./nx run horizon-dag:check`: 361 passed, zero skips;
  build and Ruff pass. Captured log: `/tmp/t5-5-retry-check-final.log`.

## T4.2 — 2026-11-14

- Added a reusable `MetricValue` dataclass and a shared metric-row replacement helper. The
  T4.2 asset takes a row lock and calls T4.1's `assert_run_writable` before writing metrics
  for a running run. Replays of a terminal run with previously persisted T4.2 rows are
  read-only; an empty terminal T4.1 roster replays with zero rows, while nonempty terminal
  rosters must have complete role-applicable T4.2 rows. Only T4.2 metric keys are replaced.
- Resolved identity is separate from eligible activity weeks: a docs/lockfile-only resolved
  row establishes a real zero for eligible code, while it does not add an active week. A
  member with no resolved rows gets `no_resolved_git_identity`; their activity ratio is NULL
  under that identity-missing rule. `end_loading` remains `semester_not_finished` until local
  `as_of` reaches the actual `projects.window_end`, even though T4.1 caps ranked snapshot
  `window_end` at `as_of`.
- Hand-checked fixtures cover the exact 36–45 ISO-week range, an after-as_of PR, default
  branch zero-line activity, distinct commit/repository identity, inclusive 21-day start,
  no-eligible-lines and no-resolved-identity reasons, actual semester end, team denominator,
  and tenure. `horizon-dag:check`: 168 passed, zero failed/skipped.
- Actual Dagster fixture `horizon_weekly` persisted T2.5/T2.6 rows, then the T4.1 snapshot
  and T4.2 metrics; no computed metric rows were seeded. See status.md for run IDs. The
  primary project's data came from actual source assets and temporary Git. The broader
  multi-project fixture uses synthetic upstream contracts for its additional project rows.
- T4.2 says no resolved Git identity makes all code metrics NULL, and also says
  `active_week_ratio` is zero for a nonempty week denominator with no active weeks. The
  implementation applies the identity-missing rule first: zero consistency is reported for
  known resolved activity without eligible active weeks; complete identity absence is NULL
  with its explicit reason.
- The activity source is additionally bounded by the exact `as_of` timestamp before local
  calendar-day week calculation, so a same-day future timestamp cannot create a week. Blame
  identity presence is restricted to eligible summary rows from the ranking run's pinned
  repository source run; latest activity presence remains latest-state and counts any resolved
  row at or before `as_of`, including zero-eligible-lines default-branch activity. Regression
  fixtures cover both same-day-after-as_of activity and ineligible/unpinned blame rows.

- Review iteration 2 passes exact `as_of` into the pure end-loading calculation, excluding
  later same-day commits for member and team metrics. Unit and DB fixtures pin the local late
  window start inclusively and the exact end-day cutoff. DB coverage changes current
  `projects.window_start` after the T4.1 snapshot and verifies the saved `ranked_members` start
  drives the active-week denominator; `projects.window_end` still controls completion. Terminal
  tests cover scored/published/final empty snapshots, incomplete nonempty snapshots, and no
  mutation; writer tests confirm peer-feature preservation and rollback after a forced insert
  failure. Fresh fixture materialized 38/38 available assets. Run IDs are in status.md.
- Final review correction separates actual `raw_value IS NULL` counts from NULL rows missing a
  reason in terminal replay metadata; the latter still exclusively drives the integrity guard.
  A Postgres-backed terminal replay with four real and two valid NULL metric rows asserts
  `persisted_rows=6`, `ranked_members=1`, and `null_rows=2`. `horizon-dag:check` passes 169
  tests with zero failures/skips, build and Ruff clean.

## T3.1 local implementation (2026-11-14)

- Implements the exact sheet response, including only projects matching the requested season;
  tenure is computed first across every PROJECT root group returned by Authentik, including
  archived roots (`includeArchived: true`). Role titles stay keyed by the membership group pk,
  so a person can have multiple normalized roles without collapsing Leadership and Engineering.
- The built-in `OrgController.archiveTeam` path archives shared resources, then stamps
  `archivedAt`/`archivedBy` using `AuthentikClient.archiveGroup`; it does not remove group members.
  `removeAllTeamMembers` is called by the separate `deleteTeam` path for subteams. The endpoint's
  archived tenure therefore preserves memberships under the current built-in archive flow. A
  separately modified/externally removed upstream membership remains a limitation because
  Authentik does not expose a membership history snapshot here.
- Memberships with missing/blank role titles produce `unknown` only if no nonblank title maps
  to a role; a member's actual nonblank unsupported title maps to `unknown`. Supplied blank titles
  remain in `roleTitles`, and missing titles are not invented.
- Service-token verification reuses the exact `horizon-service-auth.ts` helper introduced in
  open PR #134 (commit `cc9d889`) and uses the corresponding `horizon` tsoa bearer scheme.
- Python SDK generation succeeded. The generated Python source tree is ignored by the existing
  `peopleportal/sdk/python/.gitignore`; OpenAPI output at `peopleportal/server/dist/swagger.json`
  is also ignored build output. The generated tsoa route at `peopleportal/server/src/routes.ts`
  is tracked.
- Iteration 2 adds `pplserver:horizon-acceptance`, a reproducible loopback run over the actual
  registered route and the real T1.1 Dagster asset; saved passing output is
  `horizon-land/t3-1-review-acceptance.log`.
- Iteration 3 keeps that acceptance local-only. The shared test bootstrap sets Discord's
  placeholder variables to empty strings so later `loadEnvironmentFiles()` calls cannot restore
  `.env.test`'s fake token; the configured-path Discord unit test uses a synthetic `login` stub.
  A test helper blocks non-loopback HTTP, HTTPS, TCP, TLS, fetch and DNS calls; acceptance
  self-checks each blocked path before it starts the fixture-backed local route. The Python
  consumer independently blocks DNS/TCP, verifies its block before importing SDK/Dagster, and
  disables Dagster telemetry. Passing acceptance log:
  `horizon-land/t3-1-review-isolated-acceptance.log`; isolated unit log:
  `horizon-land/t3-1-review-local-only-unit.log`.
- Iteration 4 exports and uses `projectSubteamContext(project, subteam)` from `utils/roles.ts`.
  It recognizes exact legacy `Leadership`/`Engineering` labels, the established raw-project-name
  seasonal form, and the current `createNewTeam` form (where `OrgController.createSubTeam` passes
  the root `friendlyName` as `parentName`). The latter is accepted only if that friendly name
  regenerates the exact raw project name using `sanitizeGroupName`; the subteam technical name
  must also exactly match the season-suffixed label. Arbitrary display labels are ignored, so a
  renamed or spoofed subteam `friendlyName` cannot change verified context. Unknown technical
  names or missing project season metadata remain unknown; no fuzzy or arbitrary friendly-name
  match is attempted. The role mapping version and taxonomy are unchanged. Current fixture
  acceptance uses `OrionFALL2026`, `OrionLeadershipFALL2026`, and
  `OrionEngineeringFALL2026`; see `horizon-land/t3-1-context-fix-acceptance-spaces.log`.
- Iteration 5 strips the exact sanitized `<seasonType><seasonYear>` suffix from the raw root
  technical name to recover the original managed parent prefix. This keeps existing generated
  children classifiable after the root's friendlyName changes. Since `createSubTeam` passes the
  current root friendlyName as `parentName`, a child whose exact technical name uses that current
  prefix is also recognized after a rename. Child friendlyName is never used to infer context;
  unrelated prefixes remain unknown. Acceptance tests a renamed root and both old/new child forms;
  updated output is `horizon-land/t3-1-context-fix-acceptance-spaces.log`.

## #140 (merged 2026-11-14): Track 4 integration bugs in the API and web UI

Found by running Taran's API and web UI against a local Postgres seeded with Track 4 shaped data.
Fixed in `horizon/server` and `horizon/webui`; 6 regression tests added; `openapi.json`
regenerated.

- `Run.status` accepted only some values; it is now `Literal["running","scored","published","failed"]`
  (matches `horizon_ranking.ranking_runs`). `RankingRow.status` is
  `["ranked","insufficient_data","group_too_small"]`.
- `select_run` could pick an unpublished run; it now filters `status == "published"`.
- Unranked rows are sorted by `name.casefold()` after ranked rows (spec: "unranked rows by name").
- Member history returned runs newer than the selected run; it is now limited to runs with
  `(as_of, id) <= selected`.
- `bucket_scores` arrives as a JSON mapping; a before-validator accepts it. `weight` and
  `comparison_group_label` are optional.
- psycopg: `prepare_threshold=None` (required by Supabase's transaction pooler).
- Starlette `HTTPException`s now use the `{error: {code, message}}` envelope.
- Web UI: the auth adapter exposes `getAccessToken`, and the API client sends
  `Authorization: Bearer <token>` with `credentials: 'omit'` (it relied on cookies before).
- Deliberate drift: the API is served under `/api/...` as Taran built it, not `/api/v1/...` as in
  T6.2. Moving to `/api/v1` is still open.

## T4.1, Michael (PR #135, auto-closed; locally reused on 2026-11-14)

- Tested in a container on top of T1.1: schema applies twice cleanly, ranking runs work on T1.1
  data, 81 tests pass with both branches stacked.
- Local repair selects the lexicographically first `project_pk` among a person's active tech-lead
  memberships as their single `club:tech_lead` context. Other tech-lead contexts are omitted from
  that ranking snapshot; source `project_members` rows and separate engineer rows remain intact.
  Private `ranking_runs.selection_evidence` records selected and omitted contexts. Selection is
  order-independent and covered by a reversed-input fixture.
- Same-Dagster-ID retries now leave existing run provenance and state unchanged. Latest complete
  source-run ties are ordered by `run_id` descending. T4.1 scope tables are created additively and
  the shared publication table exists before the T7.2 permissions block runs.
- Iteration 1 verification on 2026-11-14: `./nx run horizon-dag:check` passed 132 tests with zero
  skips. A fresh single-database Postgres at loopback `55447` applied the schema twice; the
  `fixture-t73` full Dagster run materialized 37/37 assets and passed both ranking checks.
  Same-ID retry reused its stored timestamp/source/project pointer after a real second repository
  run and project-pointer update; four explicit mismatches were rejected without DB mutation.
  Read-only retries preserved scored, published and final snapshots; a committed stale-source
  failure remained failed after a real recovery run. A valid six-membership roster fixture
  preserved all source rows and produced four ranked contexts, including one TL per person and a
  separate engineer context. The exact run IDs and commands are in the handoff. Local synthetic
  sources only; no live DB, external API, hosting or real member data.
- Retry contract: same Dagster ID locks and reuses the stored config and provenance. Omitted
  `as_of` reads the persisted timestamp; conflicting explicit season/year/as_of/rubric inputs fail
  before mutation. Failed rows are terminal; corrected upstream data requires a new Dagster ID.
  Snapshot assets are read-only after `snapshot_complete`, `scored`, `published`, or `is_final`.
  T4.2–T4.4 metric writers must call `ranking.store.assert_run_writable` inside their write
  transaction. T4.5 may transition running→scored→published only in its transaction; finalization
  changes only publication/final metadata and must never reopen calculation writes.
- The registered `ranking_source_provenance` and `ranked_member_snapshot_integrity` checks validate
  source manifests/freshness, expected row count, one club-wide TL per person, TL precedence,
  comparison group, capped windows and private context evidence. Their DB fixture also injects a
  corrupt row and verifies a failed check without allowing a terminal retry to repair/overwrite it.
- The multi-project DB fixture uses valid unique `(project_pk, authentik_user_pk)` keys and confirms
  the source memberships remain present while the snapshot selects one TL context and retains a
  separate engineer context. The selection rule remains an inferred product decision from the
  current session override.
- Additive private schema drift: `ranking_runs.selection_evidence` retains the selected/omitted
  TL contexts, and `ranking_runs.snapshot_complete` prevents replacement of even an empty completed
  roster snapshot. Neither column is exposed through `horizon_api`.
- Iteration 1 fixture Dagster run IDs: full graph `3843c619-6a40-487d-9266-edb0370825a6`,
  later real repository run `cfdd64c3-5d83-432c-a6d4-2c0daffeebf2`, terminal stale failure
  `a410e274-d2e1-4552-b365-6b1c4a165090`, recovery repository run
  `d011b852-2cae-4187-93e4-427980c8f6db`, multi-project ranking run
  `e1908cfe-8493-4c2e-9d78-57ec46280e7a`.

## #134, Arshia: T5.2 SOW upload (approved 2026-11-14, not merged)

Tested on staging on 2026-11-14:
- Upload URL 200, confirm 201; the S3 object was 133,666 bytes, `application/pdf`, starting with
  `%PDF-1.5`.
- Delete removes both the Mongo record and the S3 object (DELETE 204, Mongo count 0, S3 404).
  An earlier "delete doesn't work" report turned out to be an unaccepted confirm dialog.
- `/api/horizon/sows` returns 401 with no token and with a wrong token.
- Not confirmed: rejection of a fake PDF (wrong signature) and the presigned download link.

Requested changes:
- Prettier fails on 5 files; run `npx prettier@3.9.10 --write` on them.
- `storage.remove(...).catch(() => undefined)` silently ignores S3 delete failures; log them
  (and consider failing the request).
- The `horizon` service-token scheme overlaps with Mohammed's T3.1; agree on one implementation.

# T6.4, rankings page (2026-11-14)

Implemented a live adapter for the approved public T6.2 endpoints, with strict response parsing
and URL-persisted filters. Project choices come from complete, paginated engineering rankings
pinned to the resolved run ID because T6.3's project listing API is not yet available. Bucket
labels and v1 weights use the allowed static rubric map.

The shared public-read flag is enabled for the integrated T6.2 read surface; live calls still use
same-origin `/api/v1` requests with `credentials: omit`. Vite proxies `/api` to the reserved
loopback API port 8054 in development. This does not enable the isolated fictional demo path.
CUA reviewed the local API fixture at `http://127.0.0.1:5176/rankings?season=FALL-2026&role=engineer&run=current`;
the fixture shows current engineering scores, named project choices, run selection, and the
final run's stale metadata. These are API contract fixtures, not Track 4 publisher results.

Round-one Boss review findings fixed on 2026-11-14: absent season selects and writes the latest
API semester (including projects-only empty rankings); project choices use complete pagination
pinned to the resolved run ID and clear on incompatible filters; bucket columns follow rubric
order and show unavailable cells for missing values; row keys combine user and project IDs;
tech-lead weights now sum to 100 with `code_ownership` at 0; and delayed responses plus browser
back/forward restoration are covered by tests. `horizonui:lint`, `horizonui:test` (110 passed),
and `horizonui:build` pass. Local CUA observed current rankings, final rankings, and honest empty
Spring 2027 rankings. Synthetic fixture only; real publisher outputs remain unverified.

Round-two Boss findings fixed on 2026-11-14: every run now has a dated option, including the
current publication UUID, separate from the moving `current` alias; project-choice query failures
show a retry action, disable incomplete choices, and retain a selected project without exposing its
identifier; ordinary choice labels show names only, with comparison-group context for duplicate
names and IDs only if duplicate names also have identical context. Regressions cover explicit UUID
selection/history, failed later-page retry without partial choices, meaningful duplicate-name
context and the identical-context fallback. `horizonui:lint`, `horizonui:test` (114 passed across
15 files), and `horizonui:build` pass. Local CUA verified the real fixture's explicit current UUID
selection/date and exact-run member links, the `current` alias plus back restoration, the final run
and stale notice, omitted-season default to Spring 2027, and named project `Alpha`. Synthetic fixture
only; real publisher output remains unverified.

Round-three stabilization on 2026-11-14 preserves earlier acceptance evidence: the first Boss and
Root reruns at d1c6ba0 each recorded 112/114, with the latest-semester URL checked synchronously
before its navigation effect settled and a demo Mira Solen initial read exceeding the default async
wait under contention. Boss also recorded one unchanged-code repeat at 114/114; that repeat was not
considered sufficient acceptance. Fixes now wait for the latest-season URL and associated request,
retain 450 ranking rows across all three pages while offering only three distinct project options
(Alpha/Beta/Gamma; Gamma first appears on offset 400), and cap Vitest at four workers after observing
15 jsdom files fan out in parallel. The existing demo read and pagination assertions already awaited
the expected visible rows and navigation; reducing competing workers addresses the observed
contention without changing demo behavior or adding sleeps/timeouts. Serial static gates on the
stabilized tree: `./nx run horizonui:lint --output-style=static` PASS;
`./nx run horizonui:test --output-style=static` 114 passed, 15 files, 0 skipped;
`./nx run horizonui:build --output-style=static` PASS. Awaiting Root and Boss independent reruns.

Reuse cleanup (2026-11-14), requested after the T6 integration audit: `provisional/t62.ts` is now
one source for the published T6.2 DTOs, runtime parsers and operation builders; original
`DraftT62*` types and `rankingPublication` remain. The separate `contracts/t64.ts` and test file
were removed after their logic/tests moved into T6.2. `registry.ts` now exposes only the approved
`publishedRankings` capability while old cursor-based registry fields remain unset; the isolated
fictional demo registry/client is untouched. `provisional/hooks.ts` adds the semester/run/offset
hooks and complete project-choice discovery using the existing shared hook and query client. The
page no longer owns raw query/operation wiring and reuses `DataTable`; its optional `rowClassName`
keeps unranked styling. `useHorizonReadQuery` only gained optional `staleTime`/`retry` forwarding.
Focused registry/offset contract tests were added. Serial final gates: lint PASS; tests 116 passed,
14 files, 0 skipped; build PASS; `verify-production` PASS (no demo runtime, fixture, reserved API
path or MSW worker in production). Rendering, routes and URL semantics were preserved, so no CUA
rerun was needed for this source-only refactor. Synthetic API fixture remains the only end-to-end
backend evidence; real publisher output remains unverified.

## T6.2, published ranking API (2026-11-14)

- Replaced the unavailable store with async parameterized SQL over `horizon_api` only. The
  connection is bounded, disables prepared statements, sets the transaction read-only, and
  assumes the existing `anon` role locally. It has no token, identity, audit, or private-schema
  path.
- Implemented `/api/v1/semesters`, `/rankings/runs`, `/rankings`, and `/rankings/members/{userPk}`
  with the live camelCase envelope, stored rank ordering, 50/200 limit defaults, publication
  timestamps, final/current/explicit UUID selection, eight-day stale state, public cache headers,
  and normalized ETags/304. The run-list ETag tracks the returned history/current/final flags;
  ranking and member ETags track selected publication metadata as well as normalized filters.
- Added `horizon/pipeline/ranking/read_models.py` as pure canonical T4.5 document validation.
  It includes the top-level `rankingRunId`, `asOf`, and `rubricVersion`; no scores or documents are
  generated by this API feature.
- Deliberate additive contract drift: `horizon_api.publication_runs` stores immutable per-run
  publication metadata beside the mutable `publications` pointer. Publishers must insert this
  ledger row in the same transaction as serving data and the pointer; idempotent repeats preserve
  original metadata. The API uses it for historical run selection and `publishedAt` freshness,
  including valid empty publications. The ledger key is TEXT as approved; ranking IDs are UUIDs
  because the T4.5 serving rows use a UUID `ranking_run_id`. The latest default season is selected
  from all domain pointers in `publications`; a newer projects-only season therefore yields no
  ranking publication (404) instead of falling back to an older semester.
- Fixture evidence is synthetic only and does not certify T4.5/T5.8 publishers. Re-test API reads
  against actual published rows when those publishers are implemented.
- Test setup rejects unsafe database targets before connecting: only the reserved loopback
  Postgres/database pairs are allowed, and URI routing overrides, service/host-address options,
  keyword DSNs, and libpq routing environment overrides fail closed. Real API tests cover both an
  absent `anon` role and a connection principal that cannot assume it. The obsolete stub `ports.py`
  and `services.py` have been removed.

2026-11-14 resolver follow-up: explicit season plus a published ranking UUID resolves from
`publication_runs` even when the mutable `publications` pointer table is empty. The requested
season row is now constructed directly for explicit seasons; latest season remains pointer-derived
only when omitted. `current` and `final` still require their alias pointers. The no-pointer API
regression covers cold/warm ranking and member reads, matching 304s, missing-ledger 404 after
warming, and current/final/default 404 with no pointers. Scoped tests passed 50 with zero skips;
full server tests passed 59 with zero skips; Ruff passed. No schema, DTO, or OpenAPI shape changed.
Real T4.5 publisher rows remain an integration retest.

## T1.1, Yash (branch `t1-1-project-sources`, not pushed)

Implementation choices worth knowing:
- `resolve_gitea_login(login, roster)` compares case-insensitively and returns `None` when two
  roster users match (never guesses).
- Review requests: team requests and removed requests (`review_request_removed`) are skipped; only
  user requests are stored.
- Members and repositories that disappear from a project are deleted on the next write (latest
  state), per project.
- Settings: `HORIZON_PEOPLEPORTAL_BASE_URL`, `HORIZON_PEOPLEPORTAL_SERVICE_TOKEN` (alias
  `HORIZON_SERVICE_TOKEN`), `HORIZON_SEASON_TYPE`, `HORIZON_SEASON_YEAR`.
- `semesters.yaml` holds FALL 2026 = 2026-08-31 to 2026-12-11, marked as placeholders.
- Jobs: `ingest_project_sources`, and `blame_ownership` with `blame_run_requests()` yielding one
  RunRequest per project repository.

2026-11-14 rebased T1.1 review notes:
- Replayed the existing feature commit onto `horizon/session-base` (`5d846ea`); it includes the current open-access/docs baseline.
- The newer testing instruction overrides the older “real project org” wording: acceptance runs against a seeded local fake org and local Postgres. No upstream People Portal, Gitea, Authentik or staging connection is used.
- Deliberate stronger guard: every non-archived project requires at least one usable repository, even when its People Portal roster is empty. The live acceptance line only names a non-empty org; this guard errs toward stopping incomplete project-source ingestion.
- The T7.3-owned `horizon_weekly` job is not present in this branch. The T1.1 `ingest_project_sources` job remains; the global weekly pipeline must wire it when T7.3 is implemented.
- Three source checks are blocking, preventing source persistence when the project list, repositories, or reported PR counts are invalid.
- The persistence transaction writes an additive `project_source_runs` row with status `complete`, the source retrieval start time, Dagster run ID and actual scoped database row counts. Duplicate source keys are rejected before any write.
- Verified locally on PostgreSQL through Dagster: run `57e26097-c9cc-4cd4-9381-2381636e3c9a`, one row in each of the six source tables, complete manifest, all three checks passed. `./nx run horizon-dag:check` ran the DB acceptance test with `HORIZON_TEST_DATABASE_URL` set: 49 passed. Independent review is pending.

## T7.1, Yash (branch `t7-1-access-control`, not pushed)

- `horizon/pipeline/access.sql` runs after `schema.sql` (from `storage.ensure_schema`) and is
  idempotent. `horizon_access.apply_access()` enables RLS on every Horizon table (never FORCE),
  revokes everything from `anon` and `authenticated`, grants the reader and writer roles and adds
  `USING (true)` policies through `horizon_access.ensure_policy(...)`. Works when applied by a
  non-superuser owner.
- Server settings: the API database URL field is `api_database_url` and reads only
  `HORIZON_API_DATABASE_URL`. (With pydantic-settings `populate_by_name`, a field named
  `database_url` also picked up `HORIZON_DATABASE_URL`, which would have given the API the
  pipeline's owner credentials.) Aliases `HORIZON_OIDC_ISSUER` and `HORIZON_OIDC_CLIENT_ID`; JWKS
  defaults to `{issuer}/jwks/`.
- Audit: middleware writes a row for 401/403 responses on `/api/rankings*` (allowed requests are
  audited in the route), through `run_in_threadpool`.
- The one-time `CREATE ROLE ... LOGIN PASSWORD` steps are in `horizon/docs/auth-setup.md`.

## 2026-11-14 — T7.2 monitoring boundaries

- Source retries cover current Gitea, Authentik and People Portal network assets. No Claude
  network asset exists in this branch; the shared policy is documented for future Claude assets.
- Blocking freshness checks cover current People Portal project and Gitea PR source assets.
  The reusable gate selects T3.4 survey timestamps by joining answers to season-bearing rounds,
  T5.3 SOW timestamps by project and semester, and complete T2 `pipeline_runs` by repository.
  Those external source assets and the production project/ranking publishers are not present here.
- The project-run gate writes only `failed` through a caller-supplied adapter and returns neutral
  `allowed` on success; it never fabricates a production success status. Contract-fixture tests
  prove a failed write leaves the prior fixture publication untouched and invokes the stub alert.
- Public read grants in `schema.sql` are limited to the six named, existing `horizon_api` tables
  and the existing `anon` role; missing roles/schemas/tables are skipped. Raw feature schemas
  are not granted. No live Supabase connection or schema application was made.
- Optional integer settings ignore blank values and retain defaults (FALL 2026 and one retained
  blame run); malformed non-empty values still fail validation.
- Review iteration 1: alert formatting now uses allowlisted exception categories and strict job,
  step, repository, run-ID and run-URL validation; unknown exception text is discarded. The
  registered logical sensor polls exact project/ranking run contracts with a stable cursor. Its
  scratch-PG test covers a Dagster-success / logical-failure state with a stub webhook.
- Freshness checks and the database gate validate every relevant timestamp, reject future or
  ambiguous instants, compare the persisted project/repository manifest, and require complete
  expected-repository pipeline runs. A fresh matching-season survey round proves fetch even with
  zero answers; a project without a SOW remains valid when season export documents prove the
  batch. An all-empty SOW export remains unavailable because the contract has no fetch manifest.
- The `horizon_api` adjunct prepares only the empty schema, grants SELECT on the six named models,
  and revokes existing anon write privileges on only those models. Local tests seed those exact
  read-model fixtures, verify anon reads and write denials including TRUNCATE, and preserve the
  unrelated legacy public RLS fixture. No upstream database or service was contacted.
- Final feature verification: `HORIZON_ENV_FILE='' HORIZON_TEST_DATABASE_URL=<loopback 55435>
  ./nx run horizon-dag:check` — 73 passed, 0 skipped; pinned gitleaks 8.30.1 — no leaks. The
  operations guide now documents `horizon/as_of` (the current tag contract), source limitations,
  no historical reconstruction from latest-state tables, and no live pruning/VACUUM authorization.
# 2026-11-14 — T2.5 shared schema application safety

While adding the T2.5 summary table, schema review found existing `schema.sql` normalization
blocks that dropped legacy `pipeline_runs` constraints and the PR-linked commit primary key,
and rewrote legacy `running` rows. T2.5 removes those destructive operations. Schema application
now retains compatible constraints/keys and fails with a migration-required error for incompatible
legacy manifest constraints, noncanonical legacy statuses, or a different PR commit primary key.
This is shared live-application safety drift discovered during T2.5, not part of T2.5's summary
data model. The live database must be inspected and any required migration handled deliberately;
no production operation was performed by this branch.


## T2.6, Yash (commit history and co-authors)

- Raw default-branch `git log` output is captured beside blame while the full clone is alive;
  parsed runs can be repeated from that log without another clone. Incomplete headers/numstat
  rows fail closed, while malformed co-author trailers are counted and skipped.
- Deliberate view SQL improvement: the contract is one activity row per person/organization/
  repository/commit. The view deduplicates a primary author also listed as a co-author and multiple
  co-author emails resolving to the same Authentik PK, preferring the author credit. PR fallback
  is suppressed only by a currently active default-branch commit, so a force-pushed-away commit
  can remain visible through its PR history. A squash PR's original commits remain `pr_branch`.
- Valid repeated co-author trailers with the same exact email are deduplicated in trailer order
  (first name wins) before persistence; the count is included in parser metadata. Unresolved and
  ambiguous history-only authors/co-authors remain visible through the shared identity resolver.
- Persisted commit and co-author counts originate from the resolved input, then reconcile against
  the latest-state database rows before the run manifest can complete. The warning check compares
  current-run persisted summaries against current-run persisted commit rows.
- Latest-state limitation: a later run marks missing default-branch commits inactive and replaces
  the co-author rows for seen commits. It cannot reconstruct the old branch roster or status for
  a historical `as_of`; consumers should treat it as present-state history with authored dates.
- Validation runs only against synthetic fixtures and local PostgreSQL; no external services or
  live database were used.

## T7.3 non-hosting orchestration

- Scheduled `weekly_sources` at Sunday 23:59 `America/New_York`, tagging the New York ISO week
  and configured season. The shared graph job `horizon_weekly` selects only currently implemented
  assets and is explicitly a manually reviewable graph, not an all-club one-shot run.
- Repository fanout keys include ISO week, season, repository and source run ID. The sensor
  reserves pending requests in its cursor across source runs and counts queued/not-started,
  starting and running repository runs toward the four-run cap. A fresh older complete repo run
  does not bypass an active run. Terminal repository failures count as terminal; absent run
  evidence can use only an independently fresh, timestamp-aware complete pipeline manifest.
- Projects/ranking sensor factories can target exact future jobs and emit real RunRequests.
  Tests exercise named contract jobs with Dagster's ephemeral instance and real run records,
  including T5 Dagster failure, logical-failure manifest despite Dagster success, and prior
  published project pointer fallback. Production Definitions register no fabricated publisher
  jobs: until T5/T4 assets land the sensors explain the missing stage with `SkipReason`.
- Offline `fixture-t73` executed all 35 real available asset definitions against temporary local
  Git, synthetic service clients and loopback Postgres. All 35 materialized; the exact fixture
  source manifest and current-run `pipeline_runs` row were complete, and required source/repo
  checks passed. Survey freshness was false because the contract evidence was unavailable. The
  reused local DB reported SOW freshness true; that result is not evidence of a production SOW
  publisher. No external APIs, live database, hosting or deployment were used.

- 2026-11-14 boss final sweep: fresh isolated Postgres and real `horizon_weekly` run
  `f00c5bc1-3147-4e41-b3a3-5d16b1ce8c5f` materialized 35/35 available assets; 16 checks passed,
  while absent survey/SOW contracts were both explicitly unavailable. Shared graph keys/checks
  were remapped with Dagster APIs while preserving compute node names and actual dependencies;
  nine stage groups, owner/spec descriptions, and run IDs were visually reviewed. A focused
  real sensor regression fixed cross-source reservation release and counts CANCELING as active.
  No real project/ranking publisher or hosting completion is claimed.

## 2026-11-14 — Full-project integration contract decisions

Master recorded deliberate cross-track drifts in `integration-contracts.md`: one deterministic primary project context per club-wide tech lead (all source memberships preserved); immutable serving-only `publication_runs` ledger for historical publication timestamps and empty runs; private successful-fetch manifests for valid empty optional survey/SOW exports; and current-only SOW document uniqueness preserving historical replacements. New domain-prefixed assets retain their own labels and ordered groups. These policies implement the expanded session scope without hosting, extra login roles, private-data grants, or live destructive operations. Each owning feature must test its contract; this note does not claim those features complete. Optional-fetch shared infrastructure passed the local 97-test check with zero skips; live application remains pending.

## 2026-11-14 — T3.1/T4.1/T6.2 combined verification
Master approved T3.1 at1b06b38, T4.1 at1d86a4b and T6.2 atacc132ca (code22c888e), then integrated and independently passed135 pipeline tests and37 API tests with zero skips. Package integration preserves T4 pure reexports and T6 shared document contracts; permissions tests cover all seven serving tables. T3.1 test isolation corrected an import-time dummy-Discord gateway request before approval. T4.1's historical integrity checks compare against current roster/repository memberships: later membership changes can flag historical replay while its snapshot stays immutable. Actual survey/SOW/project/ranking publishers and final integration remain open. The approved survey multi-role policy is recorded in integration-contracts.md for T3.2 and downstream features. No live operations or hosting.

## 2026-11-14 — Shared pipeline test target guard
Master extended the API fixture safety correction to pipeline pytest after confirming T7.2 schema tests could previously drop schemas and the anon role using an arbitrary HORIZON_TEST_DATABASE_URL. Validation now runs before test collection, checks effective libpq routing against explicit task-owned loopback targets, and rejects query/environment overrides and API-only clusters. Nineteen no-connect tests cover valid targets and rejection paths; horizon-dag:check passed 154 tests with zero skips. Production code and live databases are unchanged.

## 2026-11-14 — T3.2 survey multi-role contract

T3.2 implements the Root-approved multi-role policy from `integration-contracts.md`: tech-lead duties suppress engineer duties, project-lead duties remain independent, and PL+engineer without TL contributes both valid question sets while using `project_lead` as its representative respondent label. Exact question keys are unioned in immutable survey order and downstream consumers must read keys and canonical identities, not infer eligibility from the label. This deliberate clarification overrides a simple one-role-per-person reading of the original feature spec.

## 2026-11-14 — T5.2 local reuse repairs

- Reused PR134 (`cc9d889`) as its original Arshia-authored commit. Its T3.1 shared token helper,
  `expressAuthentication` branch, and `tsoa` service scheme overlapped the approved base; the
  existing canonical T3.1 code was retained unchanged.
- Presigned uploads use a random per-issuance temporary key under
  `sows/{seasonYear}-{seasonType}/{projectPk}/{uploadId}.{ext}`. Confirmation copies verified
  content to a separate random confirmed key and removes the temporary object. This deliberate key
  drift is required because a previously issued POST URL remains capable of overwriting its own
  object until expiry; a confirmed SOW must not refer to that mutable object. A Mongo unique index
  still guarantees one confirmed document per project and semester.
- Uploader Authentik PKs are string-valued through Mongoose, API and UI. Leadership uses the
  approved T3.1 `normalizeRole` mapping on project owner and Leadership membership role titles;
  suffix matching on arbitrary team names is removed.
- DOCX checks validate bounded ZIP central/local records, CRCs, required OOXML content types,
  package relationships and `word/document.xml`. Storage absence is distinguished from other S3
  failures. Confirm/delete operations propagate failed storage operations; delete removes S3 first
  so Mongo metadata survives an S3 deletion failure. S3 and Mongo cannot share a transaction: a
  Mongo failure after successful S3 deletion can leave a metadata row with a missing object and is
  surfaced for repair.
- Verification is local only: synthetic Authentik and S3 doubles, valid generated PDF/OOXML bytes,
  task-owned Mongo on loopback 27026, HTTP handlers on loopback 3311, and regenerated SDK client.
  No real People Portal, Authentik, S3 or service endpoint was contacted.

## 2026-11-14 — Combined survey/SOW integration checkpoint

Master integrated corrected T3.1/T3.2 and Arshia's existing T5.2 while retaining both survey and SOW controllers, original peer authorship, shared role adapter and all pinned formatting targets. Conflicted generated routes were regenerated through the normal Nx server build, rather than hand-maintained. Combined unit suite passed 192 tests, zero failures/skips; actual provider/SDK/Dagster, survey HTTP/Mongo/Agenda and SOW HTTP/Mongo/SDK acceptances all passed. Master used its own dedicated Mongo targets. An initial combined survey invocation omitted its required URI and safely failed before connection; the corrected explicit target passed. No live or hosting operations.

T4.2 and the minimal T6.4 reuse cleanup are also approved: separate Master/Boss pipeline suites passed 169 tests and real 38-asset fixtures; separate UI suites passed 116 tests with lint/build/production isolation. The T4.5/T5.3 dedicated PostgreSQL target registration passed 37 no-connect guard tests. Full source-to-project/ranking publication remains open until the missing implementations and final real-dependency gate pass.

## 2026-11-14 — T4.5 ranking scoring and atomic publication

Implemented only the two scoped assets: `member_scores` and `publish_ranking`. Scoring reuses the
persisted T4.1 rubric/run contract and available T2.4 metric rows; no T4.3/T4.4 placeholder assets
were added. Scoring retries verify terminal rows without recalculation. The publication transaction
atomically inserts API leaderboard/details, immutable `publication_runs` history and the
current/previous pointer, then transitions the run to published. Failures roll back serving writes
and the pointer; an already-published run is verified read-only, including when a later run is now
current. Empty scored runs are published to history. Public evidence passes through the shared
metric-specific allowlist with positive numeric PR numbers and credential-free HTTP(S) `pr_refs`
whose exact `/organization/repository/pulls/number` path matches the structured identity. Private
and percent-encoded paths, credentials, mismatched organization/repository/number, query and
fragment URLs, and malformed port/IPv6 authorities are rejected. Pure helper and published JSON
regressions confirm only canonical refs survive; private raw evidence and arbitrary nested evidence
are dropped.

The shared public document model now permits null `rankedInGroup` for nonranked members. API row
conversion preserves null, and the existing T6.2 TypeScript DTO/parser accepts it. Score integrity
checks exact snapshot membership and competition ranks using the scoring epsilon. Publisher
integrity compares member identity sets in both API models and validates document identities and
schemas. Tests tamper with missing score rows, rank values, leaderboard IDs and document IDs. The
unscored Dagster test materializes a test-only input so it exercises the publisher and asserts its
status refusal rather than failing on a missing upstream IO value.

Verification on isolated loopback databases: `horizon-dag:check` 208 passed; dedicated T4.5
Postgres integration 14 passed (suite runs `04ba0a2e-b83b-4828-b797-d8b67b6773db`,
`d14c6f71-c34b-4809-a0a5-ad702502dad0`; separate fixture run
`0f0fc72a-4b7f-4a6f-ae86-65d42b909365`). Failure injection confirmed no partial read models or
ledger rows. The `anon` fixture role read all four public T4.5 relations and was denied private
metric and feature tables. Current-branch API runtime on temporary port 58045 returned published
list/detail data with the expected scores, rank count and history, and no private evidence sentinel.
The post-freeze PR URL privacy regression passed through the current API against actual published
fixture data at `FALL-2026`: only the exact canonical ref appeared, and the temporary API server was
stopped after verification.
`horizonserver:test` 40 passed; server lint passed; T6.2 contract tests 8 passed; the full UI suite
passed 117 tests across 14 files, and UI lint, build and production verification passed. A no-connect
harness guard accepts only the three approved effective T4.5 fixture tuples (feature, boss and
master) and rejects suite databases and rerouted DSNs. All inputs are explicitly worked-example metric fixtures. This
does not certify the complete Track 4 path: rerun against real T4.3/T4.4 outputs after those assets
land. No live DB, external API, hosting or deployment operation was used.
## 2026-11-14 — T5.3 SOW ingestion and task breakdown

- Implemented on `t5-3-sow-ingestion` from base `d0cb94407fa7e37cce5d3b8d9722e7e633fbb538`.
  Reused Arshia's T5.2 upload/list controller and generated SDK contract, then consumed it through
  the real `PeoplePortalClient`; the PR141 audit at `1dca539` did not contain an ingestion
  implementation. Local commit sequence: feature `b365f75`, shared ordered source-fetch helper
  `6c76da5`, review corrections `4f84afe`, and six-target acceptance guard `5be3c58`.
- Boss5 independent review found delayed stale source fetches could replace newer current rows,
  explicit assignment evidence was lost when task and ownership citations came from different
  document sections, cached task metadata underreported persisted rows and rollback counts, and
  two required integrity checks/handoff records were absent. The fixes serialize source/season
  commits with a shared advisory lock, reject stale first-time writes, make completed retries
  immutable/read-only, retain separately cited explicit ownership evidence, reconcile counts from
  committed SQL, and register source/task integrity checks. DB regressions exercise nonempty and
  empty stale-export races, completed A→B→A replay, separate-section citations, cache metadata and
  induced later-task failure rollback.
- The acceptance harness now uses the exact parsed, shared local database target guard and the
  six T5.3 feature/Boss/Master and fixture pairs on loopback ports 55467–55472. It rejects
  unrelated targets, substring matches, keyword/query/hostaddr/multi-host routes and PG routing
  environment overrides before database connections or source service work. Focused test coverage
  accepts all six pairs and rejects unsafe examples without connecting.
- Final Boss5 approval: `5be3c58`. Boss's independent pipeline suite passed 198 tests with zero
  skips; Root's fresh combined suite passed 217 tests with zero skips. Root additionally ran the
  HTTP/controller + task-owned Mongo + generated SDK + actual PeoplePortalClient + registered
  Dagster acceptance twice, with successful Dagster runs
  `27631470-94b3-46b3-9ce1-aa433bf251cc` and
  `a92ae704-d855-4bc0-b3d9-a5883eab1028`. Both source/task checks passed and cached metadata
  reconciled with SQL for one synthetic SOW: completed source proof/document count 1, current SOW
  1, selected exact-SHA/prompt breakdown 1, cache hit 1, persisted task 1, newly inserted tasks 0,
  missing breakdowns 0, and null/invalid due dates and invalid roster/evidence refs all 0. The
  project run remained `running`, as T5.8 owns future computation and publication transitions.
- Exact graph scope is three real assets: `sow_documents`, `project_run`, `sow_tasks`; the task
  asset's true upstreams are `project_run` and `sow_documents`. The asset has owner `innovateshah`,
  group `10_project_calculation`, and `spec: T5.3`. Source fetch history uses
  `is_current` plus a partial current-row unique index, preserving inactive SOWs and their
  breakdown/task history. Approved additive spec drift retains `assignee_pks TEXT[]` and private
  `assignee_evidence JSONB`; supported explicit identifiers are resolved only through shared
  identity and project roster membership. Source proof/current markers are written atomically;
  the source fingerprint excludes volatile signed URLs; replacement history is not destructively
  deleted.
- The hand-checked sample task from valid synthetic PDF/DOCX fixtures is `API-1 — Deliver
  dashboard — due 2026-11-20 — source ref Section API — assignees []`. No actual client/member SOW
  was provided. The local acceptance used a deterministic Claude boundary and synthetic identity,
  storage and service fixtures; it did not call real Anthropic, Authentik, Gitea, a People Portal
  account, or S3. This approval covers T5.3 implementation, not downstream T5.4–T5.9 publishers
  or a complete weekly product pipeline. Native Dagster evidence remains in the T5.3 external
  handoff directory.

## 2026-11-15 — T5.3 actual SOW corpus order and cache repair

- Correction branch `t5-3-real-sow-corpus-repair` starts at exact approved canonical base
  `a81d1fde0acbcf9a4499f4ac999071d00ba2c462`; the prior T5.3 branch/history remains preserved.
  The real-file audit had shown four DOCX schedule tables reordered after later section headings
  because extraction gathered paragraphs and tables in separate passes. `document_text` now walks
  the actual OOXML body blocks, preserving interleaved paragraph/table order and table row/cell
  order. A synthetic interleaving regression and private expected-order assertions for D01/D07/D08/
  D09 cover the repair. All nine original size/SHA/format/build-message checks and 16 private
  hand-golden contract cases passed after the fix; originals were rechecked unchanged against the
  sanitized private manifest. Raw SOW content, rendered files, manual goldens and oracle outputs
  remain outside Git.
- The corrected extraction shares `PROMPT_VERSION = sow-breakdown-v2` with current task selection
  and T5.4 current-generation checks. The old v1 prompt, breakdown, and task remain available as
  immutable history. On the registered feature DB, actual Dagster T5.3→T5.4 run
  `b9bda667-c7e5-4e28-b2f1-a72fe812b63b` retained v1 and generated one same-SHA v2 generation;
  T5.4 selected only `API-1`/`DOC-2`, then wrote one match and two status rows. Cached repeat
  `e274f94c-b241-43d3-b1c0-27b2afd6e29a` made zero extra breakdown calls, preserved both
  generations and reported one cache hit, zero new tasks and two persisted current tasks. Existing
  terminal project-run protections remain unchanged. Source proof/current-marker and task
  integrity acceptance passed, including proof for a valid empty export.
- Repair-specific targeted tests passed 41/41. Root's separate guard commit registers the exact
  T5.3 fixture tuples for feature/Boss/Master in both inherited fixture allowlists and adds
  no-connect accepted-target/crossed-target tests. Final full Nx check used only the assigned
  feature 55467 and fixture 55470 pairs, passed build and Ruff, and reported 537 passed with zero
  skips. The earlier 525+2-skipped run was superseded by this complete result. No Anthropic key or
  request was used; real Claude semantic quality remains unverified. Independent review of this
  correction is pending.

## 2026-11-14 — T3.3 final independent verification

The survey form implementation was corrected to use only its registered member routes, read the assignment snapshot inside the Mongo transaction, preserve exact TEXT identities and role/question snapshots, reject coercion/duplicate/missing keys, and isolate each card's busy/error state. Full unit concurrency was capped at4 after measured host contention; no production timeout or acceptance skip was added. Real local Mongo replica/HTTP and synthetic OIDC boundaries verify the behavior; standalone transactions failclosed503 without partial writes.

The literal full UI lint gate initially matched91baseline errors/17warnings and was not waived. Necessary cleanup removed unused bindings while preserving initializers/module effects, split existing context/variant exports and updated consumers, and typed data/errors honestly. OrgChart now adapts its domain node (including teamContext:string[]) to the library datum, preserving lazy child, sibling, navigation and depth behavior. Native synthetic visual checks and focused event/drag/guard tests passed. Review caught a coercing discriminator, missing type export and introduced realapp typing errors; all were fixed on the same feature agent. No any/doublecast/suppression or peer feature redesign was accepted.

Final Master46UI tests, lint0error17identicalbaselinewarnings, build, pinnedformat and independent Sol approval at50130284. Actual appconfig typecheck (beyond the usual build) adds zero diagnostics against the true baseline. Five preexisting diagnostic occurrences in four groups remain: app-sidebar duplicate object property, editor-theme type-only import, nav-user duplicate pk and calendar classNames. Those unrelated legacy issues are disclosed; they are not newly introduced or represented as fixed. Backend165/0skip and realMongo/HTTP acceptance remain valid; later UI-only fixes do not change server behavior. All services/data are task-owned synthetic fixtures; no wholepipeline/publication claim.

## 2026-11-14 — T3.4 final independent review

The service export retains immutable submitted role/question identity, required nullable values and private respondent attribution. The SDK nullable OpenAPI patch is deliberate contract repair. Shared proof/current markers preserve empty-export semantics and history; no public raw respondent fields were added. The deterministic aggregation contract is shared with T4.3, with equal round weighting and distinct valid respondent counts.

Root reproduced a delayed old HTTP response overwriting newer SQL because retrieval was stamped after the request; the same feature agent moved the stamp before it. Real overlapping empty/nonempty asset tests fail against the old code and pass fixed. Sol review also found feature-only hardcoded actor URIs, omitted value accepted as N/A, and an averaging fixture that could not distinguish pooled weighting. Exact paired actor guards, required-key rejection and an unequal-count/different-means fixture close those findings. Missing-value mutation proof fails old code; current client passes. N/A metadata is aggregate-only; independent actual SQL/persist/retry proof confirms2answers/1NULL/na_answers1. Pinned formatting and ordinary T3.3 compatibility pass.

Final source codea610b399 approved by SolBoss3 and Master. Root208pipeline/0skip and own realMongo/HTTP/SDK/Dagster/SQL twice pass; final canonical276pipeline/195server/0skip plusformat pass. Native horizontal browser evidence and all original failures remain in the external review reports. Successful proof represents an actual retrieval even when empty; old-marker rows must not be aggregated merely by season. No live schema/data or external calls; final complete weekly pipeline remains unfinished.

## 2026-11-14 — T5.4 SOW matching and status (independent review pending)

- Implemented on `t5-4-sow-matching` from exact base `c652a6f206dada6efe3077e37b99ff085bb07f14`.
  Reuses T5.3 tasks, the project-run pinned repository source runs, `SowBreakdownClient` and its
  bounded Anthropic factory, `pr_linked_commit_messages`, and the canonical project roster. New
  pipeline assets are exactly `sow_task_matches` and `sow_task_status`; both are stage 11,
  owned by `team:innovateshah`, tagged `spec: T5.4`, and registered in the weekly project graph.
  `sow_matches_integrity` and `sow_status_integrity` check task/project/PR scope, season and
  source-run provenance, future cutoffs, evidence confidence, completion/timeline timestamps,
  canonical owners and exact row counts.
- The matching prompt receives only task keys/descriptive fields and allowlisted PR repository,
  number, title, truncated body, as-of state/merge time and truncated commit-message text. It is
  not given private task IDs, assignees, PR URLs, author identifiers, or raw source attribution.
  Full `(organization,repository,number)` identity is validated against the current project's
  candidates. Same-name repository or PR-number collisions are dropped and recorded as private
  warnings. Valid matches merge deterministically across batches; done requires an eligible
  matched merged PR from that same batch, while an unrelated later batch cannot erase earlier
  valid evidence. Owner resolution consumes only existing canonical pks. The asset transactions
  check and lock the exact running `project_runs` scope before replacing scoped rows, then
  independently reconcile SQL row counts after commit.
- Pure tests cover 150+1 chunking, strict tool fields, invalid/ambiguous references, response-order
  independent confidence/reason merging, no-match/partial/done/evidence/timeline thresholds,
  mixed open/merged PRs, low-confidence merged completion with NULL `completed_at`, explicit and
  NULL/empty owner overrides, project-roster validation, SOW owner retention, and overdue dates.
  The registered Dagster DB test materializes a parsed synthetic PDF task breakdown then both T5.4
  assets with a recorded stub tool; it exercises 151 candidates in 150+1 batches, future-created
  PR and future commit exclusion, future merge interpreted as open at `as_of`, source truncation,
  ambiguous/bad model references and stable batch completion. It checks two actual parsed tasks:
  one merged match and one unfinished task retaining its SOW assignee without a PR. It also checks
  as-of/latest-tie overrides, same-run row counts and both asset check functions. Injecting a
  second-status-row failure confirms the transaction preserves the prior committed status set;
  matching replacement retry is idempotent and a write failure rolls back its scoped delete.
- The separate owned fixture database installs actual schema DDL, writes a synthetic override and
  reads the real security-barrier `horizon_api.pending_sow_task_overrides` view under `SET ROLE
  anon` in a read-only transaction. It verifies the exact projection, no private-schema SELECT,
  and no write path. No new role or private-schema grant was added by production DDL; the fixture
  creates its local anon test role only to exercise the existing serving contract.
- Full `./nx run horizon-dag:check` initially completed build and Ruff clean with 292 passed and
  zero skips. The existing T4.5 test fixture guard was extended, with Root approval, to accept the
  exact three T5.4 actor fixture pairs alongside its original T4.5 pairs. This is test-only shared
  fixture routing; the production guard/schema are unchanged. The T4.5 DB test ran against this
  worker's own fixture DB (55482), and its exact-pair, cross-pair rejection, and no-connect guard
  tests passed; combined targeted T4.5/T5.4 tests: 39 passed. The captured full check is
  `horizon-land/t5-4-full-gates-final.log`.
- First independent Boss5 review found two contract counterexamples. Fixes bind matching output
  to project-run ID, season/as_of/source_runs, and a SHA-256 selected-task snapshot; status rejects
  missing/foreign/stale scope, requires valid proposal task IDs, exactly reconciles match keys,
  confidence and reasons to persisted same-run SQL rows before writes, and rechecks those facts
  under the project-run lock. Status derives only from persisted matches. Actual T5.3→T5.4 A→B
  regression verifies a stale payload cannot create rows, missing/tampered scope and altered
  matches cannot mutate the original rows, and a valid same-run retry still succeeds. Rationale
  deterministically includes only proposals with the winning completion value, excluding losing
  batch no-evidence claims; added response-order and open-only/downgrade fixtures.
- The revised full `./nx run horizon-dag:check` passed build and Ruff with 294 tests, zero skips.
  Fresh registered DB acceptance printed run `a1674e23-4c78-4911-b2fb-0d70df000a74`: 2 actual
  parsed tasks, 1 match, 2 status rows; both SQL integrity checks passed, as did retry and injected
  rollback assertions. Logs: `horizon-land/t5-4-review1-full-gates.log` and
  `horizon-land/t5-4-review1-acceptance.log`. T5.4 awaits re-review; no push, PR, merge or upstream
  status update was performed.
- Review 2 found the serving-view DB test ignored injected fixture routing. It now requires
  `T45_FIXTURE_DATABASE_URL`, validates the exact T5.4 fixture allowlist before any connection,
  and has no hardcoded feature-actor fallback. No-connect tests cover all three injected actor
  fixture pairs, missing input (skip without a connection), ordinary actor DBs, cross-pair DBs,
  non-T5.4 fixtures and host rerouting. The complete view suite passed 10 tests against this
  worker's injected 55482 fixture. Final qualified `horizon-dag:check`: 303 passed, zero skips,
  build/Ruff clean; log `horizon-land/t5-4-review2-full-gates.log`. This test isolation fix does
  not alter product schema or serving behavior. T5.4 awaits final independent re-review.
- Approved spec drift: carry validated T5.3 SOW assignees into status owners even without matched
  PR delivery evidence, then union canonical merged PR/commit contributors. Approved Root serving
  boundary drift: add the curated pending-override view and its anon SELECT grant. T6.7 remains
  held. Matching does not mark the project run computed or claim project publication; T5.8 owns
  that lifecycle and publisher.
- Approved test-only drift: the T4.5 fixture guard lists the exact 55482/83/84 T5.4 fixture pairs
  so the cross-feature DB suite can run without using another actor's database.

## 2026-11-14 — integration-only test routing and live T5.5 mirror

Approved T5.4 is now stacked with all four real Track3 features. Register six exact disposable T5.5 actor pairs55501–55506 after verifying ports free; add no-connect acceptance and cross-pair rejection. Prior T5.4 registered component tests now use the shared explicit caller-injected suite guard so they can run inside later approved feature/full integration suites; pending-view test still accepts only exact registered actor fixture pairs, with no fallback. Its fixtures and T4.5 fixtures union approved T4.3/T5.5 pairs. Production routing, live schemas and source-feature bundle remain unchanged. Duplicate T5.4 fixture entries from additive stacking were removed.

Fresh live T5.5 spreadsheet A7:G7 contains seven metrics including prs_touched, its distinct opened-or-merged formula and worked example. The older repository mirror omitted it. User explicitly chooses spreadsheet/no questions; align only T5.5 mirror with that authoritative scope. Source snapshot/guide already carried seven. Root initially compared the stale mirror and incorrectly challenged the seventh key; corrected against live before implementation. All7 remain required and Flow health gating needs prs_touched. External guide records four explicit boundary/source policies. Combined canonical pipeline at this stage341passed/zero skips plus Ruff/build, before eight additional no-connect routing cases.

## 2026-11-14 — T5.4 final independent acceptance

Master own55481/55484 and Sol own55480/55483 qualified checks each303passed/0failed/0skipped with Ruff/build. Root actual runa740a2f5-cfd4-44d3-92eb-2fa0f3361a06 and separate SQL spot-check verify actual parsed tasks, status and security-barrier projection; source082bd99 independently approved. Both initial semantic counterexamples and the discovered hardcoded fixture routing are closed by the same feature agent. Prior failed and cross-actor evidence remains disclosed in external T5.4-BOSS-FINAL.md and Master logs. Final complete weekly publication/real downstream consumption still pending; no T6.7 correction writer or auth/role expansion.

## 2026-11-14 — T4.3 feature verification

The T4.3 implementation reuses T3.4 `semester_rating_means` and its distinct respondent count, T2.6 trailer parsing and `resolve_git_identities`, T4.1 ranked-member/source provenance, and T4.2's transactional `replace_metric_values`. It adds no tables or columns. Review/request matching is by full `(organization, repository, PR number)`; login case-folding exists only for self-exclusion, including when known pks conflict; identity resolution remains unchanged. Survey answer evidence contains aggregate counts and round IDs, never response IDs or respondent/contact fields. T4.5 public evidence accepts the same canonical full PR-reference shape.

Initial feature-local `./nx run horizon-dag:check` passed 300 tests, 0 skips, with build and Ruff clean using only assigned Postgres pairs 55485/55488. The direct T4.3 Dagster/SQL integration tests exercise current proof and metric persistence; they seed current T3.4 source rows/proof directly and do not claim the separate full source-ingestion or publication fixture. The shared real-source HTTP/People Portal integration and native browser review remain for the owning root/reviewer gate.



## 2026-11-14 — Latest Taran Track6 public UI reuse

Replayed all14new peer commits through32f424f, preserving original Taran author/order and presentation/style/performance work. Necessary public contract changes use canonical asynchronous API DTOs, shared client/context/registry/query hooks and explicit dev-only fixture source. Auth/executive/audit gates and default production fiction are not restored. No parallel UI/transport/query stack was accepted.

Root reproduced current-query self-eviction and immutable-UUID eviction during pointer refresh; source repair9d6947a excludes the originating query and classifies mutable resources by actual URI. Separate Root counter tests and permanent active-observer/pinned/scope tests pass. Source156 and Master158tests, full lint/build and uncached default/API/mock production isolation pass, plus independent Sol/browser/native evidence against actual local T6.2 DTO responses. Labels/selectors were adapted to Taran presentation while canonical URL/filter/pinning/project-choice/pagination/race/NULL/metadata behaviors remained tested.

The imported T6.3 project API still needs async/current-document/projection adaptation, and member/project pages need exact T4.5/T5.8 input adapters. UI acceptance is not full API or remaining-page acceptance. These are required subsequent fixes to existing peer code; only missing shortlist/lead matching are new Track6 features. Backend cache will adapt Taran's existing class to bounded async immutable payloads, always resolving SQL publication metadata first, rather than restoring pointer caching or blocking Future waits. No live data, hosting, push/PR/merge/tracker/team write was performed.


## 2026-11-14 — T6.2 async publication payload cache reuse

Adapted Taran's existing `PublicationCache` in place and wired it to the canonical T6.2 ranking
and member handlers. A per-app lifecycle owns bounded async single-flight loaders and validated
JSON-byte entries; cancellation of a caller does not cancel a shared loader, and shutdown drains
cache-owned producers before closing the read pool. Payload keys use the normalized season,
resolved immutable run and all operation/filter/page/member inputs. Publication selection,
fresh `isFinal`/stale metadata and 304 checks are always resolved from SQL per request. Cold and
warm query counts are 3/1 for ranking pages and 2/1 for member detail, with matching 304s doing
the resolver query only. `horizonserver:test-t62` passed 46 tests with zero skips; server lint
passed. The broader imported server test command reported 8 skips in the unadapted T6.3 project
SQL suite because the fixture requires a non-root process and `initdb`/`pg_ctl`; no T6.3 acceptance
claim is made. This is still fixture-contract evidence: real T4.5 publisher rows must be retested.

Round-one independent Boss review identified two cases and both are covered now: member and
ranking conditional requests validate/load the selected payload before returning 304, so unknown
members remain 404 and malformed uncached documents/rows remain 503. Async flight waiter counts
are owned by the generation object, so late cleanup from a failed old flight cannot decrement a
replacement flight's bounded count. Regression suite includes deterministic failure/retry ordering
with a two-waiter cap, wildcard and exact unknown-member validators, malformed member/ranking
payloads with wildcard validators, and valid recovery. Scoped Nx API/database/cache/read-model
checks pass 49 tests with zero skips; `horizonserver:lint` passes. No full T6.3 acceptance is
claimed.
# T6.3 project API adapter decisions (2026-11-14)

The async reconciliation reuses the existing `app/projects.py` route surface and
the shared `ReadDatabase`/`PublicationCache` lifecycle. Project selection is
resolved from `publication_runs` in the `projects` domain; project run IDs stay
TEXT, valid empty published runs resolve, and `run=final` is 404. An omitted
season selects the latest season across all current publications. Project list
and history use the shared 50/200 limit and offset envelope. History remains an
uncached ledger-backed page/count query on every request, so a backfilled older
publication changes the response and ETag even without a pointer move.

Detail and timeline documents are validated with the pure shared
`pipeline.projects.read_models` contract and returned in their published
camelCase shape. Summary SQL selects the public fields explicitly and omits the
member and leadership arrays. Timeline pending rows use only the nine-column
`horizon_api.pending_sow_task_overrides` view, are queried after the immutable
timeline cache resolves, match validated task IDs and selected project/season,
and require `set_at > as_of`. Pending values are included in the timeline ETag;
the published applied override and progress remain unchanged.

The API fixture reapplies the real `feature_store_schema` asset on the reserved
Luna database after its disposable fixture reset. SQL acceptance checks the
actual nine-column view, its anon read grant, denied raw source reads and denied
writes, strict timestamp/tie ordering, duplicate `taskKey` values keyed by
`taskId`, nullable versus empty owners, unchanged applied overrides, live
ETag/304 behavior, and cold/warm query counts. The fixture's project summary,
detail, and timeline rows remain explicit contract fixtures, not output from an
unimplemented T5.8 publisher; that real-publisher joint test remains the final
integration gate.

## 2026-11-14 — integrated review/flow/project API acceptance

Master/Sol independently approve T4.3 sourcec26d394 (308/0skip plus all six original counterexamples and actual T3.4 HTTP/SDK→ranking/code/review metrics), T5.5 source6412222 (361/0skip, real parent→subset business-run check repaired), and T6.3 sourcef82aa91 (58/0skip plus nine separately authored Master counterexamples, actual schema/view and additive OpenAPI). The canonical stack preserves all14 original Taran author commits, reviewed public UI/cache and all prior survey/SOW code. Raw project/member document adaptations T6.5/T6.6 and actual T5.8 publisher retests remain open.

Registered exact local test actor pairs for T4.4 (55492–55497), T5.6 (55507–55512) and dedicated T6.5 publication fixtures (55513–55515) after checking ports free. Unioned inherited fixture allowlists; no API reset-guard widening or production role/routing changes. T4.3 helper reserves2100–2198 instead of including T5.5’s2199, and exhausted fixture seasons fail explicitly rather than count as skipped acceptance. This is integration-only deterministic test isolation.

## 2026-11-14 — T4.3 final independent acceptance

All six original counterexamples and ambiguous DST fold/earliest response are closed in c26d394 by the same Luna. Master/Sol308/zero skips/Ruff/build and actual current-proof HTTP ingestion→real ranking/code/review chain pass. Missing survey proof fails before writes; valid empty proof yields correct role-specific NULL reasons. Frozen ranking season is used, and project-season drift fails asset/check before replacement while preserving existing rows. Five native independent Sol browser views show real horizontal dependencies/metadata/success. Gitleaks/authorship/additive/one-asset checks pass. Earlier300 seeded-only proof is superseded by actual Source/T3.4 acceptance, not represented as full project publication. Canonical integration keeps all SOW/flow/API and original Taran code; final all-real-metric/publisher gate remains open.

## 2026-11-14 — T5.5 independent acceptance

Original actual registered child retry recomputed correct data under parent ProjectRun but check failed on child execution ID. Same-agent6412222 binds the check to business snapshot and validates scope, reports both IDs and preserves all completeness/corruption guards. Master/Sol361/0skip/Ruff/build and Sol original retry/SQL/native six-view review pass. Source limits and all failed evidence retained; no final whole-pipeline claim.

## 2026-11-14 — T6.3 counterexample closure

Master nine independent tests failed original9a and pass54c77c8: resolved default season applies to pending/history; no legacy latest alias; valid pinned ledger is independent of current pointers; document asOf matches immutable selected ledger before conditional304; live health/finding enums accept valid context/unavailable/warning and reject invalid healthy. Same-agent strict date/numeric/severity-count and nullable ownership contracts preserve exact futurepublisher data. Master/Sol full58/0skip/lint and all9counters plus unchanged old OpenAPI paths/schemas pass. Actual pending view privacy/query-budget proof retained; true T5.8 producer retest remains open.

The authoritative live T5.6 Scope includes fifth metric merged_prs_approved_share and its after-merge exclusion acceptance. The stale mirror omitted it; aligned this section only to live scope before dispatch, as user directs use spreadsheet/no questions. No new scope was invented.

## T5.6 independent acceptance closure — 2026-11-14

Master's initial source review found that the integrity check could accept observed
`distinct_reviewers=NULL/no_reviews`. The same Luna fixed it before the frozen `f13d76d` source.
Master and Sol independently verified the explicit corruption rejection; complete observations
retain real zero and missing repository pins produce `source_unavailable`. Separate full404/0skip
checks, registered business-run retry, source SQL math, rollback/peer preservation and native Sol
visual checks passed. Master added seven independent boundary probes outside product tests.
The final handoff trims a cosmetic EOF blank line only; no algorithm change after verification.

## T5.7 preparatory local target registration — 2026-11-14

Root verified55516–55521 free and centrally registered six exact suite/fixture actor pairs plus
no-connect positive/mismatched-pair checks and the two inherited fixture allowlists. No service or
feature implementation started in this wiring change. Root's omitted-zero/source policy is recorded
in integration-contracts.md and the T5.7 Sol guide; no alias or historical-activity reconstruction added.

## T4.4 delivery metric implementation (2026-11-14)

The feature check passes all registered pipeline tests with zero skips, Ruff, and build on the
T4.4 loopback databases (latest output: `evidence/t44-full-check.log`). Pure acceptance covers the
live worked example, partial credit, individual and whole-team ownership, NY-local due/completion
dates and DST-fold ordering, override cutoff/tie/NULL inheritance/empty ownership/fallback
completion, future due and semester-end undated tasks, no-SOW/no-owned/no-due/no-done reasons,
and finite ratio/reason integrity. The registered Dagster acceptance retains peer metric values,
terminal replay and incomplete-snapshot rejection.

For non-NULL project selection, a registered test executes the existing T5.3 parse and T5.4 match
assets and uses their private task/status/match outputs. Local PDF content and PeoplePortal/Claude
responses are stubbed. Only the future T5.8 published project ledger, summary and immutable
timeline boundary is contract-fixtured; there is no T5.8 publisher claim. The asset selects the
published project run pinned by the ranking snapshot, validates same-season and as-of bounds,
timeline and SOW identities, exact task/status IDs, and every private status as-of against the
pinned project-run as-of. Missing/all-deleted/extra/mismatched status and cross-SOW proofs fail
before writes. Actual T5.8 publisher integration remains an explicit final retest requirement.

## T4.4 independent acceptance closure — 2026-11-14

Master found tuple-row selection, repeated-hour override ordering and weak numeric/reason integrity
before source freeze; same Luna repaired them and added explicit non-NULL manifest corruption cases.
Actual T5.3/T5.4 parsing/matching/status assets now feed delivery, rather than only SQL-seeded private
rows. Only the unavailable T5.8 publisher remains a documented contract fixture. Each reviewer passed
440/0skip plus actual SQL/source proof and Sol native CUA. Late terminal replay metadata was absent;
fe3e421 adds only persisted-own-row metadata and a registered unchanged-rows regression. Master/Sol
both passed the affected1test/0skip; Sol lint and feature44focused tests pass. Numeric baseline and
lineage unchanged, so no redundant full-suite/CUA repetition. Final shared all-real publisher gate stays open.

## T4.6 preparatory contracts and actor guards — 2026-11-14

Root froze explanation input/cache/version/model provenance, bounded validation/retry policy and
final-pointer timestamp/idempotence semantics in integration-contracts.md and the T4.6 Sol guide.
Registered six exact actor targets55522–55527 plus central/inherited no-connect test cases; no service
or feature implementation started. These are implementation policies for omitted details, not numeric
score changes. T5.8 real publication and all-real final source/ranking integration remain open.

## T6.2 explicit immutable run lookup — 2026-11-15

Root reproduced two404s after deleting only owned local alias pointers while published ranking ledger
and member documents remained. requested_season selected FROM an empty latest-season CTE.
The same owner now supplies an explicit season row independently; only omitted season consults the
latest pointer. Mandatory SQL validation/cache/304 policy is preserved. Master61 and Sol59+2 tests
pass with zero skips, lint/export unchanged, actual publisher/API data verified separately. All pointer/
ledger fixture mutations are restored; no live data operation or public contract expansion occurred.

## T6.5 independent closure — 2026-11-15

The same feature owner adapted Taran's existing member page and centralized the exact published
member contract in the existing T6.2 parser/registry; member.ts only reexports it. Root findings for
full PR identity, strict required-nullable fields and pinned navigation were closed with regressions.
Feature/Root/Sol final164 UI tests pass, as do prior product typecheck/lint/build/strict verifier.
Root/Sol real publisher and anonymous API proofs match exact SQL with NULLs and privacy intact;
original native browser captures are retained. Current-project task links are intentionally labelled;
historical cross-domain run mapping remains a documented limitation, not a fabricated mapping.

Root/Sol failed test traces remain in evidence. Host saturation exposed the implicit1-second query
wait and then its5-second whole-test collision. Test-only6ffd833/9e220f9 introduce bounded5-second
query waits within15-second overall tests, retaining all assertions/count/mocks/serial workers and
production behavior. After task-owned resource cleanup, independent final164/0skip checks passed.
The public API backend also receives a separately reviewed T6.2 resolver repair; no API rewrite inT6.5.

## T6.6 owned local fixtures and timeline policy — 2026-11-15

Root registered three exact disposable fixture pairs55528/29/30, each with its feature/boss/master
name; both pipeline schema and API fixture guards reject crossed pairs before connection. No live
or existing retained publication data may be reset. Taran's existing project pages/timeline are reused.
Today uses UTC date-only boundaries; keep publisher order, put marker before first dated today/future
task or after last dated task if all past, omit when all undated. Duplicate task keys retain one stable
first-match anchor and distinct task-ID React keys. Actual T5.8 publisher integration remains open.

## T5.7 independent acceptance closure — 2026-11-15

Same owner repaired ineligible-summary evidence counts; Master full432/0skip and3hand probes plus
Sol431baseline/final17affected/actual SQL/native views pass. Immutable business-parent replacement
retains peer keys, fails corruption and rolls back partial inserts. Master retained48rows/19NULLs and
separate subset execution. Latest-state activity/current roster caveat remains, and the actualT58/full
weekly/final global readability gate is explicitly not inferred from this feature acceptance.

## T6.5 integration fixture isolation closure — 2026-11-15

Root combinedpublisher found unrelatedFALL2026test ledger'last-good-run' colliding with the newtest's
historylookup. SameLuna0f91 uses a separate syntheticseason, preserving assertions and all productcode.
Root combined31/0skip and Sol affected1/0skip pass with prior data retained; failing log is preserved.

## T5.9/T5.8 staged contract inference — 2026-11-15

Rootadopts specificT58formula overgeneralT59wording: validated open evidence_gap categories affect
fixedRiskmath indirectly; Claudeassignsnonumbers/changesnotaskstatus. NotclaimedLLMindependent.
Noobservedreportingweek uses explicitcalendarMondayanchor withno_reporting_week missingFlow/Quality,
not fabricatedvalues or nullablemodeldrift. Freezepriorpublicationonce, stalepublishfails, completezero
findings distinct fromnoSOW/incomplete. Fourprivateprovenancefields areownedbyT59first andT58reuses.
Rootregisters sixexact55531–36actorpairs and154no-connectchecks; future riskproducer remains an
explicitintegrationgate, nofakecomputedasset. BindingRootENDfreeze inT5.9-BINDING-CONTRACT.md.

## T4.6 independent acceptance and causal regression closure — 2026-11-15

Four independentbugs fixed bysameLuna: finalizationdeadlock, longfallbacklabel, Boolean numericcoercion,
wrong canonicalhash acceptedby publisher. Bothreviewers full492/0skip andrealpersistentSQL/CLI/API,
Solnativeviews andRoot8counterspass. Finaltwo negativeDBtests no longerpassonmissingIO: source
materialized, directstrictnumericcause/provider0/no writes, triggersequence2/partialrollbackzero rows.
Eachaffected2tests/0skip/lintpass; productunchanged72885f. Rawmetricfixtures disclosed; all-realT58/
metrics/weekly/finalgraphgate remainsopen. No newliveDDL, privategrants, numericcode orhosting.

## T5.3 corpus follow-up inherited local fixture guards — 2026-11-15

Rootcorrectsitsbrief: globalT53actorpairswereregistered, butT45andT54pendingview privatefixture
allowlistsomitted55470/71/72. Addedonlytheseexistingexactfeature/boss/masterfixturepairs plus
positiveandcrossed-pairno-connectchecks. SameT53ownerusesown55467suite/55470fixtureforzero-skip
fullgate; neverreuseanotheractorDB. No productionDDL/runtime/featurealgorithm change.


## T5.3 real-document follow-up Master acceptance — 2026-11-15

Master and SAME Sol5 independently accepted 4a6eec1 on 2026-11-15: each full537/zero skips/Ruff/build; Root23/Sol25 private corpus checks, all nine originals unchanged, four ordering failures repaired, v1 retained/v2 selected once then cached. No real Claude request/key; semantic quality, citation/date grounding and joint complete-pipeline acceptance remain explicitly unverified.

## T5.9 Master acceptance — 2026-11-15

Master and SAME Sol5 independently accepted a877c12 on 2026-11-15: each full527/zero skips/Ruff/build, four unchanged counters and two actual registered cases. Root retained run4c959ac1-9eaf-423d-95a9-48d243e08e1b and read-only subset/terminal replays; seven native Dagster JPEGs verified. T5.8 risk is explicitly external/unimplemented; actual risk/health/publication/full-weekly and real Claude quality remain open. Additive private DDL has not been applied live.


## T5.8 actor fixture preparation — 2026-11-15

Root registers only six exact loopback T58 suite/fixture pairs: feature55537/55540, boss55538/55541, Master55539/55542. Inherited T45 and pending-view fixture guards accept only the three exact T58 fixture pairs. New no-connect cases prove crossed actor names fail before any connection. This is test infrastructure, not risk/health/publisher implementation or live DDL.


## T6.8 API fixture preparation — 2026-11-15

Root reserves only three exact disposable API fixture pairs: feature55543/horizon_t68_feature_fixture, boss55544/horizon_t68_boss_fixture, Master55545/horizon_t68_master_fixture. The existing API seeding guard and six no-connect tests accept these exact pairs and reject crossed/rerouted names before a connection. No database is created or reset by the guard tests. Initial broad test_db invocation omitted fixture credentials and reported two fixture setup errors; the six affected no-connect tests subsequently passed. No product API or UI behavior changed in this preparation.

## T6.6 independent acceptance — 2026-11-15

Master and SAME Sol6 approved product c2d09906 after each full172/zero skips, seven unchanged negative UI probes, lint/typecheck/build/uncached production checks. Reused Taran project pages/client/cache/styles; fixed nullable/season/run selection and inherited mobile sidebar cascade. Independent fresh mobile/desktop original screenshots and exact geometry show hidden closed sidebar, drawer/Escape/focus, no overflow/stacked rail and preserved desktop256/64 sidebar/360rail. Actual anonymous API/SQL contract fixtures pass; these do not replace T5.8 publisher output. Final actual publisher, nullable activeContributors, generated TypeScript and complete weekly integration remain open. No hosting/live/remote operation; Yash authorship and redacted Gitleaks pass.


## T6.9 isolated verification preparation — 2026-11-15

Root registers only six exact disposable pipeline suite/fixture pairs55546–51 and three separate API fixture pairs55552–54, with matching horizon_t69 actor names. The inherited T45 and pending-view guards accept only pipeline fixture49/50/51; API seeding stays restricted to API52/53/54. No pipeline destructive-test registration for API clusters. No-connect tests cover every new exact pair and crossed/rerouted rejection. No database or feature implementation is created by this preparation.


## Final T7.3 actor verification preparation — 2026-11-15

Root registers six exact pipeline suite/retained-fixture pairs55561–66 with horizon_t73 actor names and inherited fixture64/65/66 guards. Shared strict acceptance validates these pairs and rejects crossed actors, API clusters, routing options and libpq environment overrides before connecting. SAME T7.3 owner must replace the runner's obsolete T3.4 private guard with this helper during implementation. Original proposed55555–60 was rejected before mutation because55555 was unavailable; no process or resource was touched. New DB and Dagster3083/84/85 ports checked free; no cluster/service created by preparation.
