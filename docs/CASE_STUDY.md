# Case study: Job Signal Agent

> How I built a production hybrid-AI pipeline — and what it demonstrates about my engineering.

**Repo:** [github.com/pavelpulso/job-signal-agent](https://github.com/pavelpulso/job-signal-agent)

---

## The ask

Build a **daily feed of relevant roles** from LinkedIn and Indeed — not another alert with 200 irrelevant titles.

Constraints:

- Titles mislead ("Account Manager" = SDR)
- Location is vague ("Spain" ≠ commute-friendly metro)
- Language requirements hide mid-description
- Same job appears across sources
- Manual ChatGPT review doesn't scale

---

## My approach: hybrid AI, not LLM-everything

### 1. Policy in files, not in code

| File | Role |
|------|------|
| `candidate_profile.txt` | Skills, languages, location, anti-patterns |
| `search_queries.json` | What to scrape |
| `matching_rules.txt` | LLM hard blockers |

Non-developers can tune matching without a deploy. This is how I'd structure any AI product surface.

### 2. Cheap filters before expensive inference

Regex removes ~15–25% of listings on language and geography — **before Groq sees them**.

Benefits:

- Zero token cost
- Deterministic, explainable logs
- Faster runs under rate limits

### 3. LLM where judgment matters

Groq scores 1–10 with structured JSON: verdict, pros, cons.

Good for: role nuance, sales intensity, seniority, industry fit.  
Bad for: "is French required?" — regex already answered that.

Post-processing **caps scores** when the model overfits on title similarity but location fails rules.

### 4. Outputs people actually open

- **Telegram** — mobile, links, only ≥ 6/10
- **Google Sheets** — history, dedup keys, `PipelineLog` per-row debug
- **Split `--fetch` / `--score`** — cron-friendly batching

---

## Stack

Python 3.10+ · JobSpy · Groq API · Telegram · Google Sheets · GitHub Actions

---

## Results (production runs)

| Metric | Value |
|--------|-------|
| Raw fetch | ~100–130 / day |
| Pre-filter removal | ~15–25% |
| New vs sheet history | ~40–80 |
| Telegram hit rate (≥6) | ~45% of scored |
| Review time | minutes vs hours |

---

## What this proves

1. I know **when not to use an LLM**
2. I ship **observable** systems (`PipelineLog`, prompt snapshots)
3. I design for **cost and rate limits** (key rotation, batch caps)
4. I treat prompts as **config**, not magic strings in code
5. I can own a pipeline **end-to-end** — scrape to notification

---

## Next iteration

- Embedding-based near-dedup across sources
- Prompt A/B tracking against outcomes
- Optional human approve-before-send gate

---

*Pavel · [GitHub](https://github.com/pavelpulso)*
