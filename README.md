# Job Signal Agent

<h3 align="center">Turn 200 job listings into 15 ranked matches — before your morning coffee.</h3>

<p align="center">
  <strong>Hybrid AI pipeline in Python</strong> — scrape LinkedIn & Indeed, filter noise with rules, score with Groq LLM, deliver to Telegram + Google Sheets.
</p>

<p align="center">
  <a href="https://github.com/pavelpulso/job-signal-agent/actions/workflows/ci.yml"><img src="https://github.com/pavelpulso/job-signal-agent/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/python-3.10%2B-blue" alt="Python 3.10+">
  <img src="https://img.shields.io/badge/LLM-Groq-orange" alt="Groq">
  <img src="https://img.shields.io/badge/AI-hybrid%20pipeline-purple" alt="Hybrid AI">
  <img src="https://img.shields.io/badge/license-MIT-green" alt="MIT">
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#what-this-demonstrates">Portfolio</a> ·
  <a href="docs/CASE_STUDY.md">Case study</a>
</p>

---

**Job Signal Agent** is a production Python automation I built and run daily — open-sourced as a portfolio piece.

It answers one question recruiters and hiring managers care about: *can this developer ship pragmatic AI that actually works in production?*

Not a ChatGPT wrapper. Not a Jupyter notebook. A **cron-ready agent** with dedup, rate-limit handling, observability, and config you can change without touching code.

<!-- discoverability: python llm groq ai-agent prompt-engineering job-automation linkedin indeed telegram google-sheets hybrid-ai production-pipeline portfolio -->

---

## Results at a glance

| Metric | Typical run |
|--------|-------------|
| Raw listings fetched | ~100–130 / day |
| Removed before LLM (regex) | ~15–25% |
| Scored & logged to Sheets | all new jobs |
| Pushed to Telegram | score ≥ 6/10 (~45%) |
| Human review time | **minutes**, not hours |

---

## The problem

Job alerts are broken:

- **200 titles** in the inbox → **15** actually fit
- "Account Manager" = SDR in disguise
- "Remote" = India-only, buried in paragraph four
- Same posting, three sources, zero dedup

**ChatGPT in a browser doesn't fix this.** No cron. No dedup. No audit trail. No token budget.

---

## The solution

| Stage | Tech | Why |
|-------|------|-----|
| **Fetch** | [JobSpy](https://github.com/speedyapply/JobSpy) — LinkedIn, Indeed | Real listings, daily |
| **Pre-filter** | Regex — languages, geography | Junk removed **before** LLM tokens |
| **Score** | Groq LLM + candidate profile | Role fit, seniority, sales vs CS |
| **Deliver** | Telegram + Google Sheets | Mobile alerts + full audit log |

> **Hybrid AI:** deterministic rules for blockers, LLM for judgment. Policy in **files**, not hardcoded.

```bash
python main.py --fetch   # collect → .cache/pending_jobs.json
python main.py --score   # Groq scoring only
```

---

## What this demonstrates

Built by **[Pavel](https://github.com/pavelpulso)** — for anyone evaluating engineering + AI skills:

| Skill | Evidence in this repo |
|-------|----------------------|
| **Pragmatic AI** | LLM only where regex can't decide |
| **Production thinking** | Dedup, key rotation, split pipeline, `PipelineLog` |
| **Config-driven design** | Profile, queries, rules = plain files |
| **Cost control** | Pre-filters, batch limits, multi-key Groq failover |
| **End-to-end delivery** | Scrape → score → Telegram → Sheets |

→ Deep dive: **[docs/CASE_STUDY.md](docs/CASE_STUDY.md)**

---

## Architecture

```mermaid
flowchart LR
  subgraph fetch [Fetch]
    JS[JobSpy]
    AD[Adzuna optional]
    RM[Remotive optional]
  end
  subgraph filter [Pre-filter — no LLM]
    DED[Dedup]
    GEO[Geo rules]
    LANG[Language regex]
  end
  subgraph score [Score]
    GROQ[Groq LLM]
    PROF[candidate_profile.txt]
    RULES[matching_rules.txt]
  end
  subgraph out [Output]
    TG[Telegram ≥6/10]
    GS[Google Sheets]
    LOG[PipelineLog]
  end
  JS --> DED
  AD --> DED
  RM --> DED
  DED --> GEO --> LANG --> GROQ
  PROF --> GROQ
  RULES --> GROQ
  GROQ --> TG
  GROQ --> GS
  GROQ --> LOG
```

---

## Quick start

```bash
git clone https://github.com/pavelpulso/job-signal-agent.git
cd job-signal-agent
chmod +x setup.sh && ./setup.sh
```

Edit `.env`, `candidate_profile.txt`, `search_queries.json`, add `google_creds.json`.

```bash
./.venv/bin/python -u main.py
MAX_JOBS_TO_SCORE=10 ./.venv/bin/python -u main.py   # smoke test
```

| File | Purpose |
|------|---------|
| `candidate_profile.txt` | Skills, languages, location, anti-patterns |
| `search_queries.json` | Job titles + locations to scrape |
| `matching_rules.txt` | LLM hard blockers & scoring policy |
| `.env` | Groq, Telegram, Sheets credentials |

---

## Output

**Telegram** (score ≥ 6/10):

```
Score: 8/10 ⭐⭐⭐⭐⭐⭐⭐⭐··
━━━━━━━━━━━━━━━━━━━
Customer Success Manager
🏢 Example MedTech SA
📍 Barcelona, Spain

Strong fit — location, existing-account CS, healthcare context
  ✅ Location match
  ✅ Renewal / farming focus
  ❌ Spanish C1 listed as preferred
```

**Google Sheets:** `Jobs` · `JobDescriptions` · `PipelineLog`

---

## Stack & keywords

**Stack:** Python · JobSpy · Groq · Telegram Bot API · Google Sheets · GitHub Actions

**Topics:** `python` `llm` `groq` `ai-agent` `prompt-engineering` `job-automation` `linkedin-scraper` `indeed` `telegram-bot` `google-sheets` `hybrid-ai` `automation` `portfolio-project` `python-automation` `llm-pipeline` `production-ai`

---

## Configuration

| Variable | Description |
|----------|-------------|
| `GROQ_API_KEY` / `GROQ_API_KEYS` | LLM scoring |
| `TG_BOT_TOKEN`, `TG_CHAT_ID` | Telegram delivery |
| `GOOGLE_SHEETS_ID`, `GOOGLE_CREDS_FILE` | Spreadsheet output |
| `CANDIDATE_PROFILE_FILE` | Profile text path |
| `SEARCH_QUERIES_FILE` | JSON search list |
| `MATCHING_RULES_FILE` | LLM system rules |
| `MAX_JOBS_TO_SCORE` | Batch limit per run |
| `JOBSPY_SITES` | e.g. `linkedin,indeed` |

→ Full list: [`.env.example`](.env.example)

---

## Production

```bash
chmod +x run_daily.sh
0 12 * * 1-5 /path/to/job-signal-agent/run_daily.sh
```

Bulk LinkedIn: `run_linkedin_bulk.sh`

---

## Author

**Pavel** — Python developer. I build AI automations that ship, not slide decks.

- GitHub: [@pavelpulso](https://github.com/pavelpulso)
- Case study: [docs/CASE_STUDY.md](docs/CASE_STUDY.md)
- LinkedIn draft: [docs/LINKEDIN_POST.md](docs/LINKEDIN_POST.md)

---

## Disclaimer

Personal job-search tool. Scraping may violate platform ToS — use responsibly. LLM scores are advisory. Not affiliated with LinkedIn, Indeed, Groq, or Google.

**License:** [MIT](LICENSE)
