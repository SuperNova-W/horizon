#!/usr/bin/env bash
# Run Horizon on this computer: a private Postgres, the API (port 8054) and the web app
# (port 5174), then open the browser. Ctrl-C stops all three.
#
#   bash scripts/run_local.sh [SNAPSHOT_DIR]
#
# SNAPSHOT_DIR (or HORIZON_LOCAL_SNAPSHOT) is a pipeline-run export to load into the empty
# local database; default: ../horizon-local-data/horizon-snapshot next to this repository.
# LLM settings (HORIZON_LLM_PROVIDER, GEMINI_API_KEY, ...) are read from .env for lead matching.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$PWD"
SNAPSHOT="${1:-${HORIZON_LOCAL_SNAPSHOT:-$ROOT/../horizon-local-data/horizon-snapshot}}"
VENV="$ROOT/.venv"
API_PORT=8054
WEB_PORT=5174

have() { command -v "$1" >/dev/null 2>&1; }
say() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

pick_python() {
  for candidate in python3.13 python3.12 python3.11; do
    have "$candidate" && { echo "$candidate"; return 0; }
  done
  if have pyenv; then
    local version
    version=$(pyenv versions --bare 2>/dev/null | grep -E '^3\.1[1-9](\.|$)' | sort -t. -k2,2n -k3,3n | tail -1 || true)
    [ -n "$version" ] && { echo "$(pyenv root)/versions/$version/bin/python3"; return 0; }
  fi
  have uv && { echo uv; return 0; }
  return 1
}

if [ ! -x "$VENV/bin/python" ]; then
  say "Creating the Python environment"
  PY=$(pick_python) || { echo "Horizon needs Python 3.11 or newer: brew install python@3.11 (or install uv)."; exit 1; }
  if [ "$PY" = uv ]; then uv venv --seed --python 3.11 "$VENV"; else "$PY" -m venv "$VENV"; fi
fi
if [ ! -f "$VENV/.horizon-local-ready" ]; then
  say "Installing Python packages (first run only)"
  "$VENV/bin/python" -m pip install -q --upgrade pip
  "$VENV/bin/python" -m pip install -q -e ".[pipeline]" pgserver
  (cd server && "$VENV/bin/python" -m pip install -q -r requirements.txt)
  touch "$VENV/.horizon-local-ready"
fi

have npm || { echo "The web app needs Node.js 20 or newer: brew install node"; exit 1; }
if [ ! -d webui/node_modules ]; then
  say "Installing web packages (first run only)"
  (cd webui && npm ci --no-audit --no-fund)
fi

for port in $API_PORT $WEB_PORT; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    echo "Port $port is already in use; stop whatever is running there and try again."; exit 1
  fi
done

# Read only the LLM settings from .env (lead matching); never evaluate the file as shell code.
if [ -f .env ]; then
  while IFS= read -r line || [ -n "$line" ]; do
    key="${line%%=*}"; value="${line#*=}"
    case "$key" in
      HORIZON_LLM_PROVIDER|GEMINI_API_KEY|HORIZON_GEMINI_MODEL|HORIZON_GEMINI_FALLBACK_MODELS|ANTHROPIC_API_KEY|HORIZON_ANTHROPIC_MODEL)
        value="${value%\"}"; value="${value#\"}"; value="${value%\'}"; value="${value#\'}"
        export "$key=$value" ;;
    esac
  done < .env
fi

say "Starting the local database"
DB_URL=$("$VENV/bin/python" scripts/local_stack.py up "$SNAPSHOT")

PIDS=()
kill_tree() {  # npx and uvicorn start child processes; stop the whole tree
  local child
  for child in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$child"; done
  kill "$1" 2>/dev/null || true
}
cleanup() {
  trap - INT TERM EXIT
  say "Stopping"
  for pid in "${PIDS[@]:-}"; do [ -n "$pid" ] && kill_tree "$pid"; done
  wait 2>/dev/null || true
  "$VENV/bin/python" scripts/local_stack.py down || true
}
trap cleanup INT TERM HUP EXIT

say "Starting the API on http://127.0.0.1:$API_PORT"
(cd server && HORIZON_API_DATABASE_URL="$DB_URL" PYTHONPATH="$ROOT/server:$ROOT" \
  exec "$VENV/bin/python" -m uvicorn app.main:app --host 127.0.0.1 --port $API_PORT) &
PIDS+=($!)

say "Starting the web app on http://127.0.0.1:$WEB_PORT"
(cd webui && VITE_HORIZON_DATA_SOURCE=api VITE_HORIZON_API_PROXY_TARGET="http://127.0.0.1:$API_PORT" \
  exec npx vite --port $WEB_PORT --strictPort) &
PIDS+=($!)

for _ in $(seq 60); do
  if curl -sf "http://127.0.0.1:$API_PORT/api/v1/semesters" >/dev/null && curl -sf "http://127.0.0.1:$WEB_PORT" >/dev/null; then
    say "Horizon is running: http://127.0.0.1:$WEB_PORT  (Ctrl-C to stop)"
    if [ "$(uname)" = Darwin ]; then open "http://127.0.0.1:$WEB_PORT" || true
    elif have xdg-open; then xdg-open "http://127.0.0.1:$WEB_PORT" >/dev/null 2>&1 || true; fi
    wait || true
    exit 0
  fi
  sleep 1
done
echo "Horizon did not start within a minute; see the messages above."
exit 1
