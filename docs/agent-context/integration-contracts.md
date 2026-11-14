# Cross-track integration contracts — 2026-11-14

These decisions supplement SESSION_OVERRIDE.md. They are deliberate implementation drifts where indicated and must appear in the final handoff.

## One club-wide tech-lead row
T4.1 preserves all project memberships, but emits one tech-lead ranking row per person in club:tech_lead. When a person leads several projects, select the lexicographically first project_pk as its ranking context. Record selected and omitted contexts in private evidence. Separate engineer memberships on other projects remain eligible. This resolves duplicate rows within the club-wide comparison group deterministically; flag this inferred policy in the handoff.

## Immutable public publication metadata
T6.2 owns initial additive horizon_api.publication_runs DDL: domain, run_id TEXT, season_type, season_year, as_of, published_at; primary key (domain,run_id), with a season/history index. T4.5/T5.8 publishers and T4.6 finalizer insert this serving-only ledger in the same transaction as serving documents and publications pointer. Metadata remains immutable on retries. Re-publishing the same run must not set previous_run_id to itself. This supports truthful historical publishedAt, freshness, and valid empty publications. Public read allowlist now has seven known serving tables; raw schemas remain inaccessible. Reuse existing anon role and read-only transactions, add no login roles. Additive spec drift.

## Optional-source successful-fetch evidence
Canonical ce7eac9 provides private horizon_gt_features.source_fetch_runs plus pipeline/source_fetches.py. Survey and SOW ingestion must record a successful export in the same transaction as validated source upserts. Expected counts derive from input; actual counts must come independently from SQL scoped to the current fetch. Include explicit current/last_seen_fetch_run_id markers so removed source rows are not treated as current. A successful empty export records zero counts; failed network/validation produces no successful evidence. T7 gates must verify freshness and independently reconcile counts, rather than fabricate placeholder data.

The helper neither opens a separate connection nor commits. Source writes and evidence use the same caller-owned transaction and exceptions escape the transaction context. Local Nx check passed 97 tests with zero skips (evidence/shared-source-fetches-check.log). No live schema application yet.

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
