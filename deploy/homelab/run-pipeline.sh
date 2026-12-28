#!/usr/bin/env bash
# Nightly entry point (systemd timer): calendar gate, then pool, then signals.
# See docs/scheduled-pipeline.md. Usage: run-pipeline.sh [--manual]
set -euo pipefail
cd "$(dirname "$0")"
compose() { docker compose --profile jobs "$@"; }
# Captured rather than piped through `tee /dev/stderr`: under systemd stderr is a socket that cannot be
# reopened, so tee failed and every night looked like "not a pipeline day". A failing gate now fails the unit.
gate=$(compose run --rm pipeline pipeline.automation_schedule "$@")
echo "$gate"
if [[ "$gate" != *"pipeline due: True"* ]]; then
  echo "Not a pipeline day."; exit 0
fi
set +e
compose run --rm -e HORIZON_PIPELINE_STAGE=pool pipeline pipeline.automation --pool
status=$?
set -e
if [ "$status" -eq 78 ]; then echo "Pool skipped (nothing new)."; exit 0; fi
[ "$status" -eq 0 ] || exit "$status"
# Signals refuses to start if it can see any source setting, and pipeline.env holds them all.
compose run --rm -e HORIZON_PIPELINE_STAGE=signals \
  -e HORIZON_AUTHENTIK_URL= -e HORIZON_AUTHENTIK_API_TOKEN= \
  -e HORIZON_GITEA_URL= -e HORIZON_GITEA_API_TOKEN= \
  -e HORIZON_PEOPLEPORTAL_BASE_URL= -e HORIZON_PEOPLEPORTAL_SERVICE_TOKEN= \
  -e HORIZON_SOW_DOWNLOAD_HOSTS= \
  pipeline pipeline.automation --signals
