#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Load .env only for variables that are not already provided by the host panel.
if [[ -f .env ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line%$'\r'}"
    [[ -z "$line" || "$line" == \#* || "$line" != *=* ]] && continue
    key="${line%%=*}"
    val="${line#*=}"
    key="$(echo "$key" | xargs)"
    if [[ -n "$key" && -z "${!key+x}" ]]; then
      # Strip matching surrounding single or double quotes if present.
      if [[ ( "$val" == \"*\" && "$val" == *\" ) || ( "$val" == \'*\' && "$val" == *\' ) ]]; then
        val="${val:1:${#val}-2}"
      fi
      export "$key=$val"
    fi
  done < .env
fi

DATA_DIR="${DATA_DIR:-/home/container/data}"
DB_PATH="${DB_PATH:-$DATA_DIR/server.db}"
HOST="${HOST:-0.0.0.0}"
PORT="${PORT:-8080}"

export DATA_DIR DB_PATH HOST PORT

mkdir -p "$DATA_DIR"
mkdir -p "$(dirname "$DB_PATH")"

# Dependency installation is intentionally separated from startup so a transient
# network/pip failure cannot break restarts on Wispbyte.
# Install manually once (or when requirements.txt changes):
#   python3 -m pip install --no-cache-dir -r requirements.txt
# To opt in to automatic install on boot, set AUTO_INSTALL_DEPS=1 explicitly.
if [[ "${AUTO_INSTALL_DEPS:-0}" == "1" ]]; then
  if command -v python3 >/dev/null 2>&1; then
    if ! python3 -m pip install --no-cache-dir -r requirements.txt; then
      echo "[start.sh] WARNING: pip install failed; continuing with already installed packages." >&2
    fi
  fi
fi

# Prefer a local virtualenv if present, otherwise use system uvicorn.
# Single worker keeps RAM usage low within Wispbyte's 512MB limit.
if [[ -x "$SCRIPT_DIR/.venv/bin/uvicorn" ]]; then
  exec "$SCRIPT_DIR/.venv/bin/uvicorn" src.main:app --host "$HOST" --port "$PORT" --workers 1
elif command -v uvicorn >/dev/null 2>&1; then
  exec uvicorn src.main:app --host "$HOST" --port "$PORT" --workers 1
else
  exec python3 -m uvicorn src.main:app --host "$HOST" --port "$PORT" --workers 1
fi
