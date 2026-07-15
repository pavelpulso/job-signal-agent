#!/usr/bin/env bash
# Daily cron run (full pipeline). Log: log.txt or CRON_LOG.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
LOG="${CRON_LOG:-$ROOT/log.txt}"
if [[ -x "$ROOT/.venv/bin/python" ]]; then
  exec "$ROOT/.venv/bin/python" -u "$ROOT/main.py" >>"$LOG" 2>&1
else
  exec python3 -u "$ROOT/main.py" >>"$LOG" 2>&1
fi
