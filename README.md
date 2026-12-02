# App Dev Horizon

Horizon is the AppDev club's internal tool. It ranks engineers and tech leads with deterministic
math and tracks each project against its Statement of Work (SOW).

This repository was extracted on 2026-11-28 from `horizon/` in the TechOps monorepo, with its full
history and original authors. People Portal, Gitea and Authentik, which Horizon reads from, stay in
TechOps.

New contributors and coding agents: read [`AGENTS.md`](AGENTS.md) first.

## Layout

| Path | What it is |
|---|---|
| `pipeline/` | Dagster pipeline (Python 3.11): sources, blame and ownership, project health, ranking |
| `pipeline/schema.sql` | Postgres schemas `horizon_gt_features`, `horizon_projects`, `horizon_ranking`, `horizon_api` (additive only) |
| `server/` | FastAPI read API over `horizon_api` |
| `webui/` | React and Vite web app |
| `features/README.md` | The feature specs, T1.1 to T7.D (the source of truth) |
| `docs/`, `dev/` | Architecture, agent context, local debug stack |

## Setup

```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -e ".[test,pipeline,orchestration]"
(cd server && ../.venv/bin/python -m pip install -r requirements-dev.txt)  # resolves -e .. from server/
cp .env.example .env          # fill in locally; never commit it
(cd webui && npm ci)
```

## Run

```bash
DAGSTER_HOME=$PWD/.dagster .venv/bin/dagster dev -m pipeline.definitions   # pipeline UI
(cd server && PYTHONPATH=.:.. ../.venv/bin/python -m uvicorn main:app --port 8054)
(cd webui && npm run dev)
```

## Test

Database tests run only against registered throwaway local databases (see
`pipeline/database_target_guard.py` and `server/tests/conftest.py`). Without these variables they
skip:

```bash
export TEST_POSTGRES_URL=postgresql://postgres@127.0.0.1:55432/postgres
export HORIZON_TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:55432/horizon_debug
PYTHONPATH=. .venv/bin/python -m pytest -q          # pipeline: 639 tests
.venv/bin/ruff check pipeline tests scripts

cd server && HORIZON_TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:55449/horizon_debug \
  PYTHONPATH=.:.. ../.venv/bin/python -m pytest -q tests  # API: 104 tests
cd ../webui && npm test && npm run lint && npm run build    # web: 205 tests
```

The Nx `project.json` files are kept so the folder still works if it is copied back into TechOps.
Nothing here needs Nx.

## Team

Yash Ponnaganti leads Horizon. Michael McCarroll built Track 4 ranking, Arshia Mamidanna the T5.1
rubric proposal and the T5.5/T5.6 project metrics, Taran Vijay the Track 6 web app and the API's
first version, and Atheesh Thirumalairajan the original Horizon folder and People Portal SDK. Ian
Coutinho maintains the repository and staging. See [CONTRIBUTORS.md](CONTRIBUTORS.md) for who built
what.
