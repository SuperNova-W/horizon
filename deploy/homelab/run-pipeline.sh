#!/usr/bin/env bash
# Nightly entry point (systemd timer): calendar gate, then pool, then signals.
# Mirrors .github/workflows/pipeline.yml. Usage: run-pipeline.sh [--manual]
set -euo pipefail
cd "$(dirname "$0")"
compose() { docker compose --profile jobs "$@"; }
if ! compose run --rm pipeline pipeline.automation_schedule "$@" | tee /dev/stderr | grep -q "pipeline due: True"; then
  echo "Not a pipeline day."; exit 0
fi
set +e
compose run --rm -e HORIZON_PIPELINE_STAGE=pool pipeline pipeline.automation --pool
status=$?
set -e
if [ "$status" -eq 78 ]; then echo "Pool skipped (nothing new)."; exit 0; fi
[ "$status" -eq 0 ] || exit "$status"
compose run --rm -e HORIZON_PIPELINE_STAGE=signals pipeline pipeline.automation --signals
