# LinkedIn post draft

Repo: **https://github.com/pavelpulso/job-signal-agent**  
Add a screenshot (Telegram or Sheets, keys redacted) before posting.

---

## Post (English)

**I stopped scrolling job boards — here's the production agent I shipped instead**

Job search at scale is a **filtering problem**, not a motivation problem.

I open-sourced **Job Signal Agent** — a Python pipeline I run in production:

→ Scrape LinkedIn / Indeed (JobSpy)  
→ Pre-filter languages & geography with regex — **zero LLM cost**  
→ Score survivors with Groq against a plain-text candidate profile  
→ Push ≥ 6/10 matches to Telegram; log everything to Google Sheets  

**Why not "just use ChatGPT"?**

No dedup. No cron. No audit trail. No token budget. Rules trapped in a chat thread.

The part I'm proud of: **hybrid design** — deterministic blockers first, LLM only for nuance (role fit, sales vs CS, seniority).

~100 listings in → ~15 high-signal matches out. Minutes of review, not hours of scrolling.

🔗 https://github.com/pavelpulso/job-signal-agent  
Stack: Python · JobSpy · Groq · Telegram · Google Sheets · MIT

#AI #Python #Automation #LLM #BuildInPublic #JobSearch #OpenSource

---

## Featured section (one line)

**Job Signal Agent** — hybrid AI job pipeline in Python. Scrape → pre-filter → Groq LLM score → Telegram. https://github.com/pavelpulso/job-signal-agent
