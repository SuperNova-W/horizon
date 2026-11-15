# Cross-track integration contracts — 2026-11-14

These decisions supplement SESSION_OVERRIDE.md. They are deliberate implementation drifts where indicated and must appear in the final handoff.

## One club-wide tech-lead row
T4.1 preserves all project memberships, but emits one tech-lead ranking row per person in club:tech_lead. When a person leads several projects, select the lexicographically first project_pk as its ranking context. Record selected and omitted contexts in private evidence. Separate engineer memberships on other projects remain eligible. This resolves duplicate rows within the club-wide comparison group deterministically; flag this inferred policy in the handoff.

## Immutable public publication metadata
T6.2 owns initial additive horizon_api.publication_runs DDL: domain, run_id TEXT, season_type, season_year, as_of, published_at; primary key (domain,run_id), with a season/history index. T4.5/T5.8 publishers and T4.6 finalizer insert this serving-only ledger in the same transaction as serving documents and publications pointer. Metadata remains immutable on retries. Re-publishing the same run must not set previous_run_id to itself. This supports truthful historical publishedAt, freshness, and valid empty publications. Public read allowlist now has seven known serving tables; raw schemas remain inaccessible. Reuse existing anon role and read-only transactions, add no login roles. Additive spec drift.

## Optional-source successful-fetch evidence
Canonical ce7eac9 provides private horizon_gt_features.source_fetch_runs plus pipeline/source_fetches.py. Survey and SOW ingestion must record a successful export in the same transaction as validated source upserts. Expected counts derive from input; actual counts must come independently from SQL scoped to the current fetch. Include explicit current/last_seen_fetch_run_id markers so removed source rows are not treated as current. A successful empty export records zero counts; failed network/validation produces no successful evidence. T7 gates must verify freshness and independently reconcile counts, rather than fabricate placeholder data.

The helper neither opens a separate connection nor commits. Source writes and evidence use the same caller-owned transaction and exceptions escape the transaction context. Local Nx check passed 97 tests with zero skips (evidence/shared-source-fetches-check.log). No live schema application yet.

### T3.4 current survey snapshot for T4.3
Survey history is retained; `last_seen_fetch_run_id` marks rows observed by a completed export but does not delete rows omitted by later exports. T4.3 must select the latest complete `source_fetch_runs` row for `source_key='survey'` and the requested season, ordered by `retrieved_at DESC, completed_at DESC, dagster_run_id DESC`. A valid empty export is still the latest proof and yields no current rounds or answers. Filter `survey_rounds` and `survey_answers` by that proof's `dagster_run_id` marker (answers join rounds for season); never aggregate historical rows merely by season. This keeps current aggregates accurate while preserving audit history.

## SOW replacement preserves history
Initial T5.3 sow_documents DDL should use is_current and a partial unique index on (project, season) WHERE is_current, rather than a global uniqueness constraint that prevents a corrected upload with a new sourceSowId after an executive deletion. Keep inactive historical document rows, breakdowns and task foreign keys. Reconcile disappearing source documents non-destructively. This is a deliberate initial-DDL drift. Root must inspect live state before applying; never drop an unexpected live constraint.

Split source/project jobs cannot share deleted temporary paths or expired signed URLs. When an uncached breakdown is needed, retrieve a fresh local document, verify its sha256, and keep its file lifetime within that operation.

## Domain graph and ordering
Canonical 2b6c815 preserves explicit keys in horizon_gt_features, horizon_projects, horizon_ranking and horizon_api. New assets retain their own complete labels and ordered stage groups. Use project stages 10–15 and ranking stages 20 onward after the existing source stages; real dependencies determine order. Do not put newly appended assets into the per-repository blame subset by subtracting only source assets. Dagster orientation is horizontal through the browser's persisted asset-graph-direction preference; no third-party patch.

## Survey multi-role assignment policy
T3.2 uses one assignment per exact respondent/ratee/project/round pair. A tech-lead role suppresses engineer duties; retain project-lead duties independently. Union questions from eligible duties in stable question order and choose representative labels TL > PL > engineer. Without a TL role, PL+engineer duties may both contribute; the representative PL label does not remove legitimately eligible engineer questions. TL+PL ratees are labeled tech_lead. Never self-rate or mutate submitted questions/roles on regeneration. T3.4/T4.3 aggregate actual question keys and identities, rather than inferring eligibility solely from a representative respondentRole. This deterministic inferred policy is a deliberate drift to flag in the final handoff.

## SOW assignments and unfinished ownership

T5.3 retains explicit SOW assignments in `sow_tasks.assignee_pks TEXT[]`, sorted and unique, with private `assignee_evidence JSONB`. Its structured tool includes identifiers plus source text/reference. An explicit source PK must belong to that project's roster; an explicit source username can resolve only through the shared resolver and project-roster validation. A model claim that happens to name a valid PK is insufficient without source support. Ambiguous names remain unassigned with private warnings; no fuzzy/alias matcher is added. T5.4 unions these retained assignments with PR-derived contributors, including unfinished tasks. This additive schema/tool drift implements Yash's explicit delivery-bias decision.

## Ranking score/publication contracts

The exact T4.5 rule gives nonranked rows NULL `overallScore`, `rankInGroup` and `rankedInGroup`. Shared read models, existing API serializers and the existing t62 DTO/parser must accept the nullable count; do not invent a second contract. Published-run retries verify immutable existing documents/ledger and return read-only without changing timestamps or pointers, including when a newer run is current. A terminal scored retry must not recalculate against subsequently changed sources. A successful retry never rewinds the current publication or sets its previous pointer to itself.

## Destructive database test isolation
Pipeline pytest validates the effective libpq URI before collection. Only explicitly registered task-owned loopback database/port pairs in tests/conftest.py are accepted; routing overrides, remote hosts, unknown databases and the separate API fixture clusters are rejected before any test can connect. New feature test clusters must be registered deliberately. API fixtures retain their separate strict target guard. This fixes a real gap in the former schema/role cleanup tests, rather than changing production database behavior. Local validation passed 154 tests with zero skips.

## Public metric evidence references

T4.5 publishes metric-specific allowlisted evidence, preserving aggregate counts, safe repository/run identifiers, task keys and survey round IDs without raw respondent IDs, contacts or arbitrary nested source JSON. PR evidence uses `pr_refs: [{organization, repository, number, url}]`; number is a positive integer. A supplied URL must be credential-free HTTP(S), have valid authority/port, and exactly match the canonical path for the validated organization/repository/PR number. Reject arbitrary or encoded private paths and query/fragment payloads. Positive numeric `pr_numbers` may be retained for compatibility. T4.3/T4.4 produce this common shape and T6.5 renders these references; no separate evidence contract.


## 2026-11-14 — T5.4 batch reconciliation and public pending overrides

Root froze the remaining matching ambiguity before implementation. Candidate PR identity is full organization/repository/number, sorted and batched at150. Only actual batch candidates are eligible; ambiguous short repository references are dropped. Union matches across batches, high>medium>low confidence and deterministic reason tie-breaking. A done proposal requires a retained merged match in that same batch; open-only evidence supports at most partial, and no match means not_done. Merge eligible proposals done>partial>not_done so an unrelated batch cannot erase valid evidence. Confidence/evidence_state and completed_at retain the sheet's independent rules; do not invent a high-confidence-only completion gate. Latest as_of-bounded override wins by(set_at,override_id); NULL fields preserve computed values, explicit empty owner list clears them. Retain source-supported SOW assignees for unfinished tasks. Linked commits use the existing project_run-pinned dagster_run_id and full PR identity in pr_linked_commit_messages, excluding committed_at afteras_of; never use raw names/emails as an alternate resolver.

T5.4 will add a curated security-barrier view horizon_api.pending_sow_task_overrides after its actual task/override DDL. Exposed columns only override_id,task_id,project_pk,season_type,season_year,completion,owner_pks,reason,set_at. No set_by_pk, contacts/respondents/rawdocument/assignee evidence. Existing anon receives SELECT on the view only; private calculation/source schemas remain denied. This deliberate serving-boundary correction supersedes the spreadsheet's direct private override SELECT sentence. T6.3 merges only matching published timeline tasks/season/project and corrections strictly after selected run.as_of, latest(set_at,override_id), as pendingOverride{completion,ownerPks,reason,setAt}; no applied progress/status recomputation. Include actual pending rows in ETag/version. T6.7 writer/UI remains held. The view is not implemented by this decision; T5.4 owns it, and finalactualschema/publication tests remain required.

Registered future T5.4 disposable targets: suitefeature55479/horizon_t54_feature, Boss55480/horizon_t54_boss, Master55481/horizon_t54_master; fixtures55482/horizon_t54_feature_fixture,55483/horizon_t54_boss_fixture,55484/horizon_t54_master_fixture. Parsed guard accepts only exact pairs; no cluster created or other target widened. Feature actors use only their own assigned pairs.


## 2026-11-14 — T4.3 verification targets and frozen survey source

Registered T4.3 suite pairs: feature55485/horizon_t43_feature, Boss55486/horizon_t43_boss, Master55487/horizon_t43_master. Fixture pairs55488/horizon_t43_feature_fixture,55489/horizon_t43_boss_fixture,55490/horizon_t43_master_fixture. The shared pipeline guard rejects all other routing. T4.5's actual publisher fixture test also accepts these exact fixture pairs and the already approved T5.4 fixture pairs55482–55484, allowing each actor to run the complete suite without skips or cross-actor database writes. No production target or role changed.

T4.3 must import the actual T3.4 semester_rating_means/RatingMean and use completed current-source proof markers (including valid empty proof), not an alternate averaging function or historical rows filtered only by season. Submitted role labels are representative for multi-role respondents; actual question keys are authoritative under the approved assignment policy. Case-insensitive login comparison in the T4.3 self-review exclusion rule is only a comparison, not new identity resolution: aliases/case-folded identity assignment remain deferred in T1.3.

### T4.4 frozen project task manifest and T6.5 task links

T4.4 uses the immutable projects publication selected by ranking_runs.project_run_id. Same-season project_run/ledger and project.as_of<=ranking.as_of required. Frozen published summary/timeline identify whether a SOW exists and exact selected task IDs; numeric completion/owners/timestamps come only from private T5.4 statuses/tasks plus latest overrides<=ranking.as_of. Timeline.asOf equals project.as_of; exact status/manifest/task→breakdown→SOW association catches missing or extra rows, including all statuses deleted. Never choose current SOW/latest project run on retry. Valid empty SOW yields correct empty-set reasons; missing project/noSOW yields no_sow. T5.8 is not implemented yet: fixture boundary disclosed until final real-producer retest. No parallel snapshot table.

T6.5 retains ranking resolvedUUID for member/back/history, but never passes it as a project-domain run. Until a public cross-domain mapping exists, task keys link to same-season encoded anchor explicitly labelled current project timeline; evidence text stays the published task key. No hidden private lookup or invented project run. T5.6 distinct reviewer IDs namespace canonical PK versus casefold login to avoid accidental string collisions without new matching/aliases.

## T5.7 launch contracts — 2026-11-14

Ownership/capacity reuses existing source summaries, member_commit_activity, shared project_metrics,
calendar and business ProjectRun contracts. Root freezes omitted NULL policy: T=0 gives NULL/no_eligible_lines
for bus_factor_50,top_owner_share,unresolved_identity_share,former_member_line_share; HHI has
NULL/no_resolved_lines whenever T_res=0. T>0 with only unresolved lines gives known top_owner_share0,
unresolved_identity_share1,former_member_line_share0, bus_factor NULL/too_many_unresolved and HHI
NULL/no_resolved_lines. Complete observed empty/no-repository source scope has activity counts0 and
real roster-only team size. Missing any required repository pin makes the seven source-dependent values
NULL/source_unavailable; team_size_engineering remains the unique current engineer/tech-lead roster
count. Use UTC instants for the14-day activity interval, local New York Monday for the current week.
Source pins authenticate exact repo eligibility; activity view and roster remain latest-state, not historical
snapshot claims. Sum eligible blame_commit_summary once; engineering_contribution is not added again,
and its non-boundary line count is not falsely equated with all eligible lines.

Registered exact local test actor pairs after verifying free:55516/horizon_t57_feature,
55517/horizon_t57_boss,55518/horizon_t57_master,55519/horizon_t57_feature_fixture,
55520/horizon_t57_boss_fixture,55521/horizon_t57_master_fixture. Both inherited fixture allowlists
accept these three fixture pairs. No API reset guard, live role or production routing changes.

## T4.6 launch boundaries — 2026-11-14

Explanations add a genuine scores→explanations→publish dependency using the existing score rows,
publisher and bounded Anthropic client. They write text/provenance only and cannot change any score.
Canonical input_sha256 hashes only the exact allowlisted own-member numeric input JSON. Cache reuse
requires the same explain-v1 prompt and requested model, preserves actual original model/generated flag,
and may reuse validated fallbacks. Private requested_model distinguishes deterministic fallback origin
from the requested provider model; public explanation still uses the existing allowlist. Unknown keys
are rejected, notes must match exact role bucket keys, summary<=120words and notes<=40words;
data_gaps is bounded to32 nonempty entries of<=40words. At most4 active provider calls and2 total
attempts per member (including invalid output/rate limits); one finite capped backoff, SDK retries
must not multiply the bound. All unavailable-provider paths finish with deterministic fallbacks.
No public generatedAt field; any private generation timestamp retains original UTC provenance on copy.

Finalize preserves original weekly published_at/ledger; ranking_final points at the SAME publishedrun,
as_of and original publication timestamp. finalized_at/by are separate, same-target retry idempotent,
--replace atomically unsets only the old is_final flag and keeps old scores/docs/finalization provenance.
Serialize by semester, validate published ledger before mutating, leave weekly current pointer unchanged.
No new ranking_final immutable ledger row or serving-doc copy is needed: existing API derives final state
from the pointer and immutable ranking ledger. CLI calibration notes remain authorized; T6.7 API/UI held.

Registered exact local actors after free-port check:55522/horizon_t46_feature,55523/horizon_t46_boss,
55524/horizon_t46_master,55525/horizon_t46_feature_fixture,55526/horizon_t46_boss_fixture,
55527/horizon_t46_master_fixture. Both inherited fixture allowlists accept the three fixture pairs;
API reset guard is unchanged. No service created by this preparation; no live role/routing/schema changes.
