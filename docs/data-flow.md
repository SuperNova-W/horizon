# Seeing the data flow

Two read-only pages show how data moves through the pipeline and what the last runs did:

- **Horizon data flow** (`/dagster-ui`) is the map. Four phases, twelve stages, and the steps inside each stage, with results, times, row counts, checks and errors. Start here.
- **Dagster** (`/dagster`) is the full detail behind it: every run, event, log line and asset.

Both are proxied from Vercel via Tailscale Funnel on port `8443` (Yash asked to publish them under the Vercel site on 2027-01-02). Because errors and logs can name repositories and members, treat both URLs as public. Addresses and commands: [`deploy/homelab/README.md`](../deploy/homelab/README.md#data-flow-pages).

## Finding a problem

1. The headline says where the last run failed, or how many checks to look at. Pick an older run at the top right to compare.
2. Click the stage, then the step. The side panel shows the error and its repository, the checks, and the numbers of this run next to the last good run. A sudden drop is usually the cause.
3. "Reads from" and "Used by" lead to the steps before and after it.
4. The table at the bottom lists the repositories, slowest first. A name opens that run in Dagster.

"Warning" means that a check found something odd and the run went on. "Blame summary commits in history" warns on most runs: merge commits are left out of the history on purpose. "Stopped" means that the run ended without saying why, for example when the container was killed.

## How it works

- `run-pipeline.sh` runs the same four jobs as before. With `DAGSTER_HOME` set, `pipeline/automation.py` keeps their history for 90 days; without it, nothing is kept. Values passed between steps stay in the job container and are deleted with it (`deploy/homelab/dagster.yaml`).
- `pipeline/data_flow/data.py` reads the map from the real asset graph and the results from Dagster's history. Runs belong together when they share `horizon/source_run_id`. Numbers from the repository jobs are added up over all repositories. Only whole numbers are shown, so no step can put a name there by accident.
- The map hides a link when a longer way round already shows it. Pointing at a stage highlights its direct neighbours.
- Both pages are read-only. Dagster runs with `--read-only` and without its daemon, so its sensors and schedules cannot start a second pipeline.

## Changing the pipeline

Stages are Dagster asset groups (`pipeline/graph_layout.py`, or `group_name` on the asset). Every new asset needs a plain name in `pipeline/data_flow/stages.py`; a test fails until it has one. A stage may only read from earlier stages, and a test checks that too.

## On your own machine

```bash
export DAGSTER_HOME="$PWD/.dagster" && mkdir -p "$DAGSTER_HOME"
python -m pipeline.data_flow.app                                   # http://127.0.0.1:8062
dagster-webserver -m pipeline.definitions --read-only -p 8063      # full detail
```

Runs that were started with the same `DAGSTER_HOME` appear on both pages.
