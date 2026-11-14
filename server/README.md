# Horizon T6.2 read API

This is a **fail-closed implementation foundation, not a completed live ranking integration**. HTTP schemas and business behavior are implemented and tested with fictional repository fixtures. No production ranking tables are invented. **Horizon is open to everyone (decided 2026-11-14): there is no sign-in, no executive-only endpoint and no audit log.**

## Run

Use Python 3.11+ and the existing TechOps Nx wrapper. From the repository root:

```sh
./nx run horizonserver:serve
./nx run horizonserver:test
./nx run horizonserver:lint
./nx run horizonserver:export-openapi
```

On the inspected machine, the default Python is too old. Select the installed supported interpreter:

```sh
PATH="/opt/homebrew/Caskroom/miniconda/base/bin:$PATH" ./nx run horizonserver:serve
```

Use the same prefix for backend tests/lint on this machine. Other machines should select their own supported Python. Dependencies install into the ignored `horizon/server/.venv`. The greeting remains at <http://127.0.0.1:8000/>; interactive OpenAPI is at <http://127.0.0.1:8000/docs>. `openapi.json` is a generated HTTP contract artifact, not storage or policy approval.

No People Portal SDK is needed by these endpoints. The old import only demonstrated SDK generation; removing that unused dependency avoids regenerating unrelated People Portal files when starting Horizon. No People Portal application or SDK files were changed.

## HTTP behavior

| Endpoint | Behavior once the read store is connected |
| --- | --- |
| GET `/api/semesters` | Persisted project-bearing semesters, never dates invented by the API |
| GET `/api/rankings` | Semester/run selection, role/project filters, stable page/pageSize pagination |
| GET `/api/rankings/members/{userPk}` | Persisted component/metric/evidence/explanation details and completed-run semester history |

Every endpoint is public: no token, cookie or identity is read. Missing store integration: **503**, never mock results or silently empty data. No matching completed publication/member: **404**. Invalid query: **422**. API responses use `Cache-Control: no-store`; errors do not echo query inputs, SQL, credentials, or library messages.

Queries use `seasonType=FALL|SPRING` (matching People Portal's season convention), `seasonYear=2000..2200`, `role=engineer|tech_lead`, optional `projectPk`, `run=latest|final|<uuid>`, `page=1..1000000`, `pageSize=1..100`. Member detail uses semester and run selection. Sorting is comparison group, rank (null last), user ID, project ID, then role. Empty filtered pages are valid; missing publications are not fabricated empty results.

`latest` selects the maximum completed run by `asOf`, with UUID as a deterministic tie breaker. `final` selects the latest completed final run, **without fallback**. The final-rule/timestamp/tie-break meaning is **provisional and requires Track 4 approval**: the repository has no ranking-run semantics to resolve it. Failed and running runs are excluded even when explicitly selected by UUID. No score is calculated in FastAPI. Insufficient-data overall scores and ranks must be null. Staleness is strictly greater than eight days since run `asOf`, independent of HTTP/query cache age.

Coverage as a 0–1 fraction, bucket weights as 0–1, 0–100 scores/percentiles, status literals, and detail-envelope names are implemented HTTP draft choices, not approved Track 4 storage/scoring contracts. Raw metrics, evidence references, and `claude_generated` explanations have separate typed fields. No request invokes Claude, Supabase HTTP, or People Portal.

## Storage blockers

`HORIZON_DATABASE_URL` is backend-only. `ReadDatabase` uses psycopg 3 pooling with bounded connections/waiters/timeouts, repeatable-read read-only transactions, a local statement timeout, parameterized diagnostic SQL, and lifespan cleanup. It performs no migrations. The pool is lazy; no ranking request can use it until a real repository adapter is implemented and reviewed.

`horizon/pipeline/schema.sql` defines deterministic `horizon_gt_features` source/identity/engineering tables only. It does not define `horizon_ranking` or ranking publications/runs yet (Track 4). Ownership counts are not final scores. The existing Dagster write resource is unchanged; importing it into FastAPI would unnecessarily pull in Dagster and its write/schema behavior.

Therefore `get_store()` deliberately returns an unavailable adapter. The protocols describe an integration seam, not guessed table names or an approved SQL mapping. Actual persisted ranking queries, index plans, database pagination/history, field redaction and membership semantics remain **unimplemented** pending the Track 4 contracts. Future SQL should perform filtering/pagination in the database inside a coherent read snapshot; the fixture service currently filters typed in-memory persisted-output stand-ins for tests only.

## Tests and optional local PostgreSQL

The default test suite uses entirely fictional records and FastAPI dependency overrides confined to tests. It covers public access (no auth headers), run rules, null scores, metadata, filtering, pagination, history, missing metrics/evidence, errors, and OpenAPI (no security schemes).

There is no Docker or psql executable available in the inspected environment, and no explicit local test DSN was configured. The optional real-Postgres test therefore skips, rather than falling back to Supabase:

```sh
# Supply through a private local environment; never paste a credential into Git.
HORIZON_TEST_DATABASE_URL='<local-debug DSN>' ./nx run horizonserver:test
```

The test permits only loopback port 55432 and database `horizon_debug`, verifies a real read-only transaction and parameter binding, and does not create tables or alter existing records. Its execution would verify the pool, not missing production ranking SQL. `horizon/dev/local-debug` has a synthetic source-feature stack, not a persisted Track 4 publication fixture. No production database was accessed or changed.
