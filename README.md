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
# Blame clones over SSH by default; HORIZON_GIT_CLONE_PROTOCOL=https uses the Gitea token instead.
(cd webui && npm ci)
```

## Try it locally

`bash scripts/run_local.sh` starts a private Postgres (pgserver, nothing installed
system-wide), the API on port 8054 and the web app on port 5174, then opens the browser.
Ctrl-C stops all three. Pass a pipeline-run export to load real data; exports hold member data,
so keep them outside the repository.

## Run

```bash
DAGSTER_HOME=$PWD/.dagster .venv/bin/dagster dev -m pipeline.definitions   # pipeline UI
(cd server && PYTHONPATH=.:.. ../.venv/bin/python -m uvicorn main:app --port 8054)
(cd webui && npm run dev)
```

The pipeline runs on the homelab every four days; see [the schedule and settings](docs/scheduled-pipeline.md).
A private page shows every step and what the last runs did: [seeing the data flow](docs/data-flow.md).
How it decides that a task is done, and how to correct it: [SOW matching](docs/sow-matching.md).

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

## LLM provider

Model calls (SOW breakdown, PR matching, findings and ranking explanations) go
through `pipeline/llm.py`. `HORIZON_LLM_PROVIDER` picks the provider, and no code changes when it
does:

| Setting | Claude (default) | Gemini (initial testing) |
|---|---|---|
| `HORIZON_LLM_PROVIDER` | `anthropic` | `gemini` |
| Key | `ANTHROPIC_API_KEY` | `GEMINI_API_KEY` |
| Model | `HORIZON_ANTHROPIC_MODEL` | `HORIZON_GEMINI_MODEL`, plus `HORIZON_GEMINI_FALLBACK_MODELS` |

- **Gemini fallback.** When the main model stays overloaded or its daily quota is spent, the
  fallback model answers. Results record the model that actually answered.
- **Explanation cache.** Cached explanations are reused only within the same model family, so
  switching provider regenerates them.
- **SOW breakdowns are kept.** Cached breakdowns are reused across providers, so task keys stay
  stable for the PR matches that reference them.

## Team

Yash Ponnaganti leads Horizon. Michael McCarroll built Track 4 ranking, Arshia Mamidanna the T5.1
rubric proposal and the T5.5/T5.6 project metrics, Taran Vijay the Track 6 web app and the API's
first version, and Atheesh Thirumalairajan the original Horizon folder and People Portal SDK. Ian
Coutinho maintains the repository and staging. See [CONTRIBUTORS.md](CONTRIBUTORS.md) for who built
what.
