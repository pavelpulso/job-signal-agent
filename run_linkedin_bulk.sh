#!/usr/bin/env bash
# Bulk LinkedIn run: JobSpy only, all SEARCH_QUERIES, up to 100 scorings per run.
# Log: log.txt or CRON_LOG. Fresh scrape: JOBSPY_CACHE_ENABLED=false ./run_linkedin_bulk.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"
LOG="${CRON_LOG:-$ROOT/log.txt}"

export JOBSPY_ONLY=true
export JOBSPY_SITES=linkedin
export FETCH_ADZUNA=false
export FETCH_REMOTIVE=false
export FETCH_JOBSPY=true
export JOBSPY_MAX_QUERIES="${JOBSPY_MAX_QUERIES:-14}"
export JOBSPY_RESULTS_WANTED="${JOBSPY_RESULTS_WANTED:-28}"
export MAX_JOBS_TO_SCORE="${MAX_JOBS_TO_SCORE:-100}"

PY="$ROOT/.venv/bin/python"
if [[ ! -x "$PY" ]]; then PY=python3; fi
exec "$PY" -u "$ROOT/main.py" >>"$LOG" 2>&1
