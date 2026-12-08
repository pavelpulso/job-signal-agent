# Job Signal Agent

[![CI](https://github.com/pavelpulso/job-signal-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/pavelpulso/job-signal-agent/actions/workflows/ci.yml)
![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)
![License MIT](https://img.shields.io/badge/license-MIT-green)

A Python pipeline that scrapes job listings (LinkedIn, Indeed via JobSpy; Adzuna and Remotive optional), drops postings that fail hard rules with plain regex, and spends LLM calls only on the survivors. A Groq-hosted Llama model scores each one against a plain-text candidate profile and returns structured JSON (score, verdict, pros, cons). Results go to Telegram (score ≥ 6) and a Google Sheet with a per-job audit log. I built it for a friend outside tech, who needed a daily shortlist instead of 200 alert emails.

## Architecture

```mermaid
flowchart LR
  subgraph fetch [Fetch]
    JS[JobSpy: LinkedIn, Indeed]
    AD[Adzuna, optional]
    RM[Remotive, optional]
  end
  subgraph rules [Deterministic pre-filter, no LLM]
    DED[Dedup by key and URL]
    GEO[Geo rules]
    LANG[Blocking-language regex]
  end
  subgraph llm [LLM scoring]
    PROMPT[matching_rules.txt + candidate_profile.txt]
    GROQ[Groq chat completions, JSON mode]
    POST[Parse, clamp 1-10, geo cap]
  end
  subgraph out [Delivery]
    TG[Telegram, score >= 6]
    GS[Google Sheets: Jobs, JobDescriptions, PipelineLog]
  end
  JS --> DED
  AD --> DED
  RM --> DED
  DED --> GEO --> LANG --> GROQ
  PROMPT --> GROQ
  GROQ --> POST
  POST --> TG
  POST --> GS
```

## Why rules first, LLM second

- **Questions with a yes/no answer belong to code.** "Is German required?" and "Is this hybrid outside Barcelona?" are regex checks (`filter_language_mismatches`, `filter_geo_barcelona_or_remote` in `main.py`). They are free, deterministic and explainable in logs.
- **The LLM handles judgment.** Is "Account Manager" really cold outbound? Is this a renewals role? Is Spanish "preferred" or effectively mandatory? Those need reading, so only these postings reach the model.
- **The LLM is not trusted on hard constraints.** After scoring, `apply_location_policy_cap` forces the score down to 2 when the posting fails the geo rules, even if the model rated it high. The golden set covers this case.
- **Policy lives in files**, not in code: `candidate_profile.txt`, `matching_rules.txt`, `search_queries.json`. Changing what counts as a match needs no deploy.

## Model and failure handling

All of this is in `score_job` and `_groq_post_chat_completions`:

- Model: `llama-3.3-70b-versatile` on Groq by default, overridable with `GROQ_MODEL`. Temperature 0.2, `json_object` response format.
- If the API rejects `response_format` (HTTP 400), the request is retried once without it, and the reply is parsed leniently (fenced JSON and surrounding text are tolerated).
- Rate limits: up to 3 attempts per key, honoring `Retry-After`. A very long `Retry-After` (daily limit) skips to the next key in `GROQ_API_KEYS`.
- Scores are clamped to 1–10; malformed output raises and is retried.
- There is no fallback to a second provider. Key rotation is the only failover.

## Eval

`tests/golden/jobs.json` holds 28 synthetic postings (fictional companies, no real data). Each has an expected pre-filter outcome (`keep`, `drop_geo`, `drop_language`); 18 also have a recorded model reply and an expected score band.

| Check | Cases | Result |
|---|---|---|
| Pre-filter verdict (geo and language rules, offline) | 28 | 28/28 pass |
| Scoring with a recorded model reply: parsing, clamping, geo cap, Telegram threshold, prompt wiring | 18 | 18/18 pass |
| Live scoring against the real model (optional) | 16 | not run in CI |

What this does and does not show: the pre-filter check exercises the real rules. The scoring check replaces the network call with a hand-written reply, so it tests everything around the model (prompt assembly, JSON parsing, clamping, the location cap, the notify threshold), not the model's judgment. Judgment is covered by live mode.

```bash
source .venv/bin/activate   # created by ./setup.sh, or use any venv
pip install -r requirements-dev.txt
python -m pytest -v                                  # offline, no API key
GOLDEN_LIVE=1 GROQ_API_KEY=... python -m pytest -v   # adds live scoring against the golden bands
```

CI runs the offline suite on Python 3.11 and 3.12 (`.github/workflows/ci.yml`).

## Quick start

```bash
git clone https://github.com/pavelpulso/job-signal-agent.git
cd job-signal-agent
./setup.sh
```

Edit `.env`, `candidate_profile.txt`, `search_queries.json`, and add `google_creds.json` for Sheets. Templates ship as `*.example.*` files.

```bash
source .venv/bin/activate
python -u main.py                          # full run
MAX_JOBS_TO_SCORE=10 python -u main.py     # smoke test
python main.py --fetch                     # collect into .cache/pending_jobs.json
python main.py --score                     # score the pending jobs only
```

| File | Purpose |
|---|---|
| `candidate_profile.txt` | Skills, languages, location, anti-patterns |
| `matching_rules.txt` | System prompt: hard blockers and scoring anchors |
| `search_queries.json` | Titles and locations to scrape |
| `.env` | Groq, Telegram, Sheets credentials; full list in `.env.example` |

For a daily cron: `0 12 * * 1-5 /path/to/job-signal-agent/run_daily.sh`

## Other scripts

- `run_linkedin_bulk.sh`: LinkedIn-only run with higher query and scoring limits.
- `reset_and_run.py`: development reset. Clears the Sheets tabs, purges the bot's Telegram messages, then runs `main.py`. Destructive; do not point it at a live sheet.

## Disclaimer

Personal job-search tool. Scraping may violate platform terms of service. LLM scores are advisory. Not affiliated with LinkedIn, Indeed, Groq or Google.

[MIT License](LICENSE) · [Case study](docs/CASE_STUDY.md)
