# Horizon public ranking API (T6.2)

FastAPI reads only published rows in `horizon_api`. All routes are public and do not inspect
identity, authorization headers, cookies, or contact data. The serving connection uses
`HORIZON_API_DATABASE_URL`, a bounded psycopg 3 `AsyncConnectionPool`, and a repeatable-read,
read-only transaction with `SET LOCAL ROLE anon`. Requests fail closed if the connection cannot
assume `anon`. Prepared statements are disabled for transaction-pooler compatibility.

## Routes

- `GET /api/v1/semesters`
- `GET /api/v1/rankings/runs?season=FALL-2026`
- `GET /api/v1/rankings?season=FALL-2026&run=current&role=engineer&projectPk=...&status=ranked&limit=50&offset=0`
- `GET /api/v1/rankings/members/{userPk}?season=FALL-2026&run=current`
- OpenAPI: `/api/v1/openapi.json`; docs: `/api/v1/docs`.

Responses use camelCase `{data, meta, page}` envelopes (the season and run-selector lists omit
`meta` because they do not select one ranking run). An omitted season resolves to the newest
season in `horizon_api.publications` across all domains; if that season has no ranking publication,
ranking reads return 404 instead of silently using an older semester. `run` may be `current`,
`final`, or a published Track 4 UUID. `publishedAt` and the eight-day `stale` flag come from the immutable
`horizon_api.publication_runs` ledger, not `as_of`. Lists default to 50 rows, cap at 200, and use
persisted ranks with deterministic tie breakers. ETags include the selected run and normalized
query state; ranking-run-list ETags also include returned run and current/final state. Successful
responses use `Cache-Control: public, max-age=300`.

Ranking pages and member documents use a bounded per-app async TTL/LRU cache for validated,
immutable payloads only. Each request still resolves its publication from SQL before checking
the cache or honoring a 304, so current/final pointers and the published-time stale boundary
remain fresh. Cold ranking pages use three indexed data queries (resolve, count, rows); warm
pages and matching 304s use one resolver query. Cold member detail uses two queries; warm
detail and matching 304s use one. Payload cache defaults are 256 entries, 60 seconds, 32
in-flight loaders, 64 waiters per key, and a five-second loader timeout. These settings can
be changed with `HORIZON_PUBLICATION_CACHE_*`; there is no cached publication-pointer TTL.

## Publication ledger contract

`horizon/pipeline/schema.sql` additively creates `horizon_api.publication_runs` with
`PRIMARY KEY(domain, run_id)` and a season/history index. A publisher must insert the immutable
ledger row in the same transaction as its serving rows and pointer. Repeated publication of the
same key must preserve its original `as_of` and `published_at`. This is a deliberate additive
contract beyond the original pointer-only API draft; it supports valid empty publications and
stable historical publication times. T4.5/T5.8 writers must implement this shared contract.

The ranking document validation model is `horizon/pipeline/ranking/read_models.py`. It contains
only pure Pydantic field contracts and can be imported without Dagster, source clients, or runtime
resources. T4.5 writers must validate and publish the same shape. This branch contains no scoring
or publisher implementation.

## Local verification

Use Python 3.11 and Nx from the workspace root:

```sh
HORIZON_API_DATABASE_URL='<local read connection>' ./nx run horizonserver:serve
PATH="/path/to/horizon-land/tools:$PATH" HORIZON_ENV_FILE='' ./nx run horizonserver:test
PATH="/path/to/horizon-land/tools:$PATH" HORIZON_ENV_FILE='' ./nx run horizonserver:test-t62
PATH="/path/to/horizon-land/tools:$PATH" HORIZON_ENV_FILE='' ./nx run horizonserver:lint
PATH="/path/to/horizon-land/tools:$PATH" HORIZON_ENV_FILE='' ./nx run horizonserver:export-openapi
```

The endpoint tests require a disposable local Postgres at `HORIZON_TEST_DATABASE_URL`. The test
fixture resets `horizon_api`, `horizon_ranking`, `horizon_projects`, and `horizon_gt_features` in
that database. Before connecting, it parses psycopg's effective connection parameters and accepts
only `127.0.0.1`/`localhost` on `55449/horizon_debug`, `55450/horizon_api_verify`, or
`55451/horizon_api_verify`; query overrides, service/host-address routing, keyword DSNs and every
other target fail closed. Libpq routing environment overrides also fail closed. It inserts
synthetic contract data only, including two published runs
and one final run; it is not evidence that Track 4 or Track 5 publishers exist or work. Production
rows must be retested once the actual publishers are available.


## Project reads imported for integration

The existing peer implementation adds project list/detail, SOW timeline and history routes.
Their source is retained for adaptation to the public asynchronous pool and exact Track 5
publication contracts. This isolated import is not an acceptance claim: private override reads,
legacy metadata and UUID-only project run selection must be repaired before integration.
