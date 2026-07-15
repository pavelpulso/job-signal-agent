#!/usr/bin/env bash
# One-time setup for a fresh clone (public demo or personal fork).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

echo "→ Python venv"
if [[ ! -x "$ROOT/.venv/bin/python" ]]; then
  python3 -m venv .venv
fi
"$ROOT/.venv/bin/pip" install -U pip
"$ROOT/.venv/bin/pip" install -r requirements.txt

echo "→ Config files (skipped if already exist)"
[[ -f .env ]] || cp .env.example .env
[[ -f candidate_profile.txt ]] || cp candidate_profile.example.txt candidate_profile.txt
[[ -f search_queries.json ]] || cp search_queries.example.json search_queries.json
[[ -f matching_rules.txt ]] || cp matching_rules.example.txt matching_rules.txt

chmod +x run_daily.sh run_linkedin_bulk.sh 2>/dev/null || true

cat <<'EOF'

Done. Job Signal Agent — next steps:
  1. Edit .env — Groq, Telegram, Google Sheets keys
  2. Edit candidate_profile.txt — matching criteria
  3. Optional: search_queries.json, matching_rules.txt
  4. Place google_creds.json (service account JSON) in project root
  5. Run: ./.venv/bin/python -u main.py

Docs: docs/CASE_STUDY.md · docs/GITHUB_SETUP.md · docs/LINKEDIN_POST.md

EOF
