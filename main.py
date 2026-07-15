"""
Job Signal Agent — hybrid AI job pipeline in Python.

Fetch → pre-filter (regex) → score (Groq LLM) → Telegram + Google Sheets.
Sources: JobSpy (LinkedIn, Indeed, …) + optional Adzuna / Remotive.
Modes: full pipeline, or split `--fetch` / `--score`.
Config: candidate profile, search queries, matching rules (see *.example.*).
"""

import hashlib
import os
import sys
import json
import re
import time
import requests
import gspread
from gspread.utils import rowcol_to_a1
from datetime import datetime
from dotenv import load_dotenv
from google.oauth2.service_account import Credentials
from io import StringIO
from pathlib import Path
from html import escape as html_escape, unescape
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

load_dotenv()

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(line_buffering=True)
    except (OSError, ValueError):
        pass

# ──────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────

ADZUNA_APP_ID  = os.getenv("ADZUNA_APP_ID")
ADZUNA_API_KEY = os.getenv("ADZUNA_API_KEY")
GROQ_MODEL     = os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")
TG_BOT_TOKEN   = os.getenv("TG_BOT_TOKEN")
TG_CHAT_ID     = os.getenv("TG_CHAT_ID")
SHEETS_ID      = os.getenv("GOOGLE_SHEETS_ID")
CREDS_FILE     = os.getenv("GOOGLE_CREDS_FILE", "google_creds.json")
PIPELINE_DISPLAY_NAME = (os.getenv("PIPELINE_DISPLAY_NAME") or "Job Signal Agent").strip()
PROMPT_SNAPSHOTS_DIR = Path(os.getenv("PROMPT_SNAPSHOTS_DIR", "prompt_snapshots"))
# Лимит ячейки Google Sheets ~50k символов; оставляем запас
SHEETS_MAX_DESCRIPTION_CHARS = int(os.getenv("SHEETS_MAX_DESCRIPTION_CHARS", "49000"))

def _parse_optional_positive_int(env_value):
    raw = (env_value or "").strip()
    if not raw:
        return None
    try:
        value = int(raw)
        return value if value > 0 else None
    except ValueError:
        return None


MAX_JOBS_TO_SCORE = _parse_optional_positive_int(os.getenv("MAX_JOBS_TO_SCORE"))

# Лист JobDescriptions: колонка «Описание» — CLIP, чтобы строки не раздувались
SHEET_DESCRIPTION_TEXT_CLIP = os.getenv("SHEET_DESCRIPTION_TEXT_CLIP", "true").lower() in (
    "1",
    "true",
    "yes",
)
SHEET_DESCRIPTION_CLIP_LAST_ROW = int(os.getenv("SHEET_DESCRIPTION_CLIP_LAST_ROW", "5000"))
# Опционально: ширина колонки «Описание» на листе JobDescriptions (px)
SHEET_DESCRIPTION_COLUMN_WIDTH_PX = _parse_optional_positive_int(
    os.getenv("SHEET_DESCRIPTION_COLUMN_WIDTH_PX")
)
SHEET_JOBS_BODY_ROW_HEIGHT_PX = _parse_optional_positive_int(os.getenv("SHEET_JOBS_BODY_ROW_HEIGHT_PX"))
SHEET_JOBS_BODY_ROW_HEIGHT_END_ROW = int(os.getenv("SHEET_JOBS_BODY_ROW_HEIGHT_END_ROW", "3000"))

# JobSpy — https://github.com/speedyapply/JobSpy (pip install python-jobspy, Python ≥ 3.10)
JOBSPY_ENABLED = os.getenv("JOBSPY_ENABLED", "true").lower() in ("1", "true", "yes")
JOBSPY_RESULTS_WANTED = int(os.getenv("JOBSPY_RESULTS_WANTED", "12"))
JOBSPY_HOURS_OLD = int(os.getenv("JOBSPY_HOURS_OLD", "168"))
JOBSPY_MAX_QUERIES = max(1, int(os.getenv("JOBSPY_MAX_QUERIES", "6")))
JOBSPY_PAUSE_SECONDS = float(os.getenv("JOBSPY_PAUSE_SECONDS", "4"))
# Для LinkedIn без этого в scrape_jobs поле description часто пустое — лист JobDescriptions окажется пустым.
# Отключить (быстрее, меньше запросов к LinkedIn): JOBSPY_LINKEDIN_FETCH_DESCRIPTION=false
JOBSPY_LINKEDIN_FETCH_DESCRIPTION = os.getenv("JOBSPY_LINKEDIN_FETCH_DESCRIPTION", "true").lower() in (
    "1",
    "true",
    "yes",
)
JOBSPY_COUNTRY_INDEED = (os.getenv("JOBSPY_COUNTRY_INDEED") or "Spain").strip()
JOBSPY_GOOGLE_SEARCH_TERM = (os.getenv("JOBSPY_GOOGLE_SEARCH_TERM") or "").strip()
_JOBSPY_SITE_ALIASES = {"ziprecruiter": "zip_recruiter", "zip-recruiter": "zip_recruiter"}
_JOBSPY_SITES_ALLOWED = frozenset(
    {"linkedin", "indeed", "glassdoor", "google", "zip_recruiter", "bayt", "bdjobs"}
)
_raw_jobspy_sites = [x.strip().lower().replace("-", "_") for x in (os.getenv("JOBSPY_SITES") or "linkedin,indeed").split(",") if x.strip()]
JOBSPY_SITE_LIST = []
for _s in _raw_jobspy_sites:
    JOBSPY_SITE_LIST.append(_JOBSPY_SITE_ALIASES.get(_s, _s))
JOBSPY_SITE_LIST = [s for s in JOBSPY_SITE_LIST if s in _JOBSPY_SITES_ALLOWED]
# Дисковый кеш ответов scrape_jobs (снижает нагрузку на LinkedIn/Indeed)
JOBSPY_CACHE_DIR = Path(os.getenv("JOBSPY_CACHE_DIR", ".cache/jobspy"))
JOBSPY_CACHE_ENABLED = os.getenv("JOBSPY_CACHE_ENABLED", "true").lower() in ("1", "true", "yes")
JOBSPY_CACHE_TTL_SECONDS = int(os.getenv("JOBSPY_CACHE_TTL_SECONDS", "10800"))
# Только JobSpy: не дергать Adzuna / Remotive (тест или обход лимитов API)
JOBSPY_ONLY = os.getenv("JOBSPY_ONLY", "false").lower() in ("1", "true", "yes")
# Сбор вакансий по отдельности (если не JOBSPY_ONLY). По умолчанию только JobSpy — Adzuna/Remotive опционально.
FETCH_ADZUNA = os.getenv("FETCH_ADZUNA", "false").lower() in ("1", "true", "yes")
FETCH_REMOTIVE = os.getenv("FETCH_REMOTIVE", "false").lower() in ("1", "true", "yes")
FETCH_JOBSPY = os.getenv("FETCH_JOBSPY", "true").lower() in ("1", "true", "yes")
# Раздельный запуск: см. PIPELINE_MODE / --fetch / --score и PENDING_JOBS_PATH ниже
PENDING_JOBS_PATH = Path(os.getenv("PENDING_JOBS_PATH", ".cache/pending_jobs.json"))
# Локальный реестр всех фетчей (легковесная «база» в JSON): удобно для приоритезации и аудита источников.
FETCHED_JOBS_STORE_PATH = Path(os.getenv("FETCHED_JOBS_STORE_PATH", ".cache/fetched_jobs_store.json"))


def load_groq_api_keys():
    """
    Список ключей Groq по порядку: сначала все из GROQ_API_KEYS (через запятую),
    иначе один GROQ_API_KEY.
    """
    raw = (os.getenv("GROQ_API_KEYS") or "").strip()
    if raw:
        return [k.strip() for k in raw.split(",") if k.strip()]
    single = (os.getenv("GROQ_API_KEY") or "").strip()
    return [single] if single else []


GROQ_API_KEYS_LIST = load_groq_api_keys()


def _groq_key_label(api_key):
    if not api_key or len(api_key) < 8:
        return "***"
    return f"…{api_key[-4:]}"


MIN_SCORE = 6  # Минимальный скор для отправки в Telegram
GROQ_MAX_RETRIES = 3
GROQ_RETRY_DELAY_SECONDS = 20
GROQ_REQUEST_PAUSE_SECONDS = 2
GROQ_HTTP_TIMEOUT = int(os.getenv("GROQ_HTTP_TIMEOUT", "90"))
GROQ_MAX_TOKENS = int(os.getenv("GROQ_MAX_TOKENS", "1024"))
GROQ_USE_JSON_OBJECT = os.getenv("GROQ_USE_JSON_OBJECT", "true").lower() in ("1", "true", "yes")
# Если Groq отдаёт Retry-After больше этого — не засыпаем на десятки минут (лимит дня/аккаунта)
GROQ_MAX_RETRY_AFTER_SECONDS = int(os.getenv("GROQ_MAX_RETRY_AFTER_SECONDS", "300"))
# При 429 реально спим не дольше N сек (Retry-After может быть сотни секунд)
GROQ_RATE_LIMIT_SLEEP_CAP = int(os.getenv("GROQ_RATE_LIMIT_SLEEP_CAP", "120"))

# Кеш HTTP-ответов источников вакансий (Adzuna / Remotive), не Groq
JOBS_API_CACHE_DIR = Path(".cache/job_api")
JOBS_API_CACHE_ENABLED = os.getenv("JOBS_API_CACHE_ENABLED", "true").lower() in ("1", "true", "yes")
JOBS_API_CACHE_TTL_SECONDS = int(os.getenv("JOBS_API_CACHE_TTL_SECONDS", "28800"))
# Лог исходящих сообщений бота (для сброса / удаления через reset_and_run.py)
TELEGRAM_SENT_IDS_PATH = Path(".cache/telegram_sent_message_ids.jsonl")
# Раньше было [:800] — требования по языкам часто ниже по тексту; не попадали ни в regex, ни в Groq.
JOB_DESCRIPTION_MAX_CHARS = int(os.getenv("JOB_DESCRIPTION_MAX_CHARS", "20000"))
# Adzuna search отдаёт ~500 символов description; полный текст — на странице вакансии.
ADZUNA_PAGE_DESC_CACHE_DIR = Path(".cache/adzuna_page_desc")
ADZUNA_PAGE_FETCH_ENABLED = os.getenv("ADZUNA_PAGE_FETCH_ENABLED", "true").lower() in (
    "1",
    "true",
    "yes",
)
ADZUNA_PAGE_FETCH_TIMEOUT = int(os.getenv("ADZUNA_PAGE_FETCH_TIMEOUT", "18"))
ADZUNA_PAGE_FETCH_RETRIES = int(os.getenv("ADZUNA_PAGE_FETCH_RETRIES", "4"))
ADZUNA_PAGE_DESC_CACHE_TTL_SECONDS = int(
    os.getenv("ADZUNA_PAGE_DESC_CACHE_TTL_SECONDS", "86400")
)
ADZUNA_PAGE_FETCH_PAUSE_SECONDS = float(os.getenv("ADZUNA_PAGE_FETCH_PAUSE_SECONDS", "0.6"))

BLOCKING_LANGUAGE_PATTERNS = {
    "German": r"\b(german|deutsch|alem[aá]n|dach)\b",
    "French": r"\b(french|fran[cç]ais|franc[eé]s|francophones?)\b",
    "Italian": r"\b(italian|italiano)\b",
    "Dutch": r"\b(dutch|nederlands|neerland[eé]s|holland[a-z]*)\b",
    "Danish": r"\b(danish|danish-speaking|dan[eé]s)\b",
    "Portuguese": r"\b(portuguese|portugu[eê]s)\b",
    "Polish": r"\b(polish|polaco)\b",
    "Swedish": r"\b(swedish|sueco)\b",
    "Norwegian": r"\b(norwegian|noruego)\b",
    "Finnish": r"\b(finnish|fin[eé]s)\b",
    "Arabic": r"\b(arabic|[aá]rabe)\b",
    "Czech": r"\b(czech|checo)\b",
    "Chinese": r"\b(chinese|mandarin|chino)\b",
    "Japanese": r"\b(japanese|japon[eé]s)\b",
}

LANGUAGE_REQUIREMENT_CUE_PATTERN = re.compile(
    r"\b("
    r"fluent|native|speaker|speaking|speak|speaks|bilingual|proficient|"
    r"required|requirement|must|need|necessary|mandatory|"
    r"preferred|prefer|prioriti[sz]e|plus|"
    r"market|territory|region|"
    r"nivel|nativo|fluido|obligatorio|requisito|imprescindible|valorable|mercado"
    r")\b",
    flags=re.IGNORECASE,
)

SHEET_HEADERS = [
    "Key", "Date", "Score", "Verdict", "Role", "Company",
    "Location", "Salary Min", "Salary Max",
    "Pros", "Cons", "Source", "Link",
    "TG msg id",
]
JOB_DESCRIPTIONS_SHEET_NAME = os.getenv("JOB_DESCRIPTIONS_SHEET_NAME", "JobDescriptions")
DESCRIPTION_SHEET_HEADERS = ["Key", "Description"]
PIPELINE_LOG_SHEET_NAME = os.getenv("PIPELINE_LOG_SHEET_NAME", "PipelineLog")
PIPELINE_LOG_HEADERS = [
    "Time",
    "Key",
    "Source",
    "Role",
    "Company",
    "Location",
    "Score",
    "Verdict",
    "Link",
    "TG msg id",
    "Telegram",
    "Jobs sheet",
    "Descriptions sheet",
    "Note",
]

GENERIC_SCORING_SYSTEM_PROMPT = """
You are a deterministic recruiting match evaluator.

Return ONLY one valid JSON object. No markdown, no comments, no text outside JSON.
The user prompt language and job description language may vary; write JSON string values in the language requested in the user prompt.

Evaluation order:
1. Check hard blockers first. Hard blockers must dominate role/title similarity.
2. Then evaluate location/work authorization, role fit, language fit, sales intensity, industry context, seniority, and salary.
3. Use only facts explicitly present in the job text. Unknown salary, format, or language is neutral.
4. Apply location, language, seniority, and industry preferences from the candidate profile and matching rules file.

Scoring anchors:
- 9-10: excellent fit with no blockers; strong role fit, location/remote fit, languages fit, and realistic requirements.
- 7-8: good fit with only moderate risks.
- 5-6: possible but has clear concerns or partial mismatch.
- 3-4: weak fit or one severe non-language mismatch.
- 1-2: hard blocker or clearly unsuitable.
""".strip()

LEGACY_SCORING_SYSTEM_PROMPT = """
You are a deterministic recruiting match evaluator.

Return ONLY one valid JSON object. No markdown, no comments, no text outside JSON.
The user prompt is in Russian and the job description can be in English, Spanish, Catalan, or Russian.
Write all JSON string values in Russian.

Evaluation order:
1. Check hard blockers first. Hard blockers must dominate role/title similarity.
2. Then evaluate location/work authorization, role fit, language fit, sales intensity, industry context, seniority, and salary.
3. Use only facts explicitly present in the job text. Unknown salary, format, or language is neutral.

Hard blockers:
- If the job requires OR prioritizes a language other than English, Spanish, Catalan, Russian, or Ukrainian, score 1-2.
  Treat phrases like "fluent in French", "French customers", "DACH/German speaker", "Italian market",
  "native Portuguese", "francophone", or "we prioritize candidates..." as a blocker.
- If the job requires Spanish native/C1, score no higher than 4 because the candidate has Spanish B2.
- Profile may note strong spoken/operational fluency alongside B2; still treat as not native/C1 for roles that explicitly need native-level written voice, legal/medical marcom ownership, or ultra-dense specialist terminology at speed.
- If the job requires Catalan native/C1/fluent, score no higher than 4; basic/optional Catalan is acceptable.
- Location (hard):
  (A) Hybrid or on-site: ONLY if the workplace is in the Barcelona metropolitan area / Catalonia commute zone.
      Hybrid or on-site anchored in another city (Madrid, Valencia, Málaga, Bilbao, Sevilla, etc.) — score no higher than 2.
  (B) Remote: ONLY if the role is remote for EU, EEA, Spain-as-remote, or Ukraine (WFH, distributed, "remote EU", "work from anywhere in Europe", Ukrainian/Russian-speaking remote team per profile).
      Generic "remote" tied to US-only, India/Philippines/LATAM hubs, or other non-EU/non-Ukraine anchors without EU/UA scope — score no higher than 2.
  (C) Vague Spain on-site with no Barcelona and no acceptable remote — score no higher than 2.
- If the location is clearly outside EU/EEA/Ukraine-remote scope and not covered by (A), score no higher than 3.
- Exception: fully remote roles where Ukrainian or Russian is the primary working language per candidate profile may score normally if otherwise a fit within EU/UA remote scope.
- If the job is mostly SDR/BDR/hunter/new-business cold sales, score no higher than 5.

Scoring anchors:
- 9-10: excellent fit with no blockers; strong role fit, location/remote fit, languages fit, and realistic requirements.
- 7-8: good fit with only moderate risks.
- 5-6: possible but has clear concerns or partial mismatch.
- 3-4: weak fit or one severe non-language mismatch.
- 1-2: hard blocker or clearly unsuitable.
""".strip()


def _resolve_candidate_profile_path() -> Path:
    explicit = (os.getenv("CANDIDATE_PROFILE_FILE") or "").strip()
    if explicit:
        return Path(explicit)
    if Path("candidate_profile.txt").is_file():
        return Path("candidate_profile.txt")
    return Path("candidate_profile.txt")


CANDIDATE_PROFILE_PATH = _resolve_candidate_profile_path()


def load_candidate_profile_text():
    if not CANDIDATE_PROFILE_PATH.is_file():
        raise FileNotFoundError(
            f"Missing candidate profile: {CANDIDATE_PROFILE_PATH.resolve()}\n"
            "Copy candidate_profile.example.txt → candidate_profile.txt (or set CANDIDATE_PROFILE_FILE in .env)."
        )
    text = CANDIDATE_PROFILE_PATH.read_text(encoding="utf-8").strip()
    if not text:
        raise ValueError(f"Candidate profile is empty: {CANDIDATE_PROFILE_PATH}")
    return text


def _legacy_ru_scoring_enabled() -> bool:
    return os.getenv("LEGACY_RU_SCORING", "").lower() in ("1", "true", "yes")


def load_scoring_system_prompt() -> str:
    candidates: list[Path] = []
    env_path = (os.getenv("MATCHING_RULES_FILE") or "").strip()
    if env_path:
        candidates.append(Path(env_path))
    candidates.extend([Path("matching_rules.txt"), Path("matching_rules.example.txt")])
    for path in candidates:
        if path.is_file():
            custom = path.read_text(encoding="utf-8").strip()
            if custom:
                return custom
    if _legacy_ru_scoring_enabled():
        return LEGACY_SCORING_SYSTEM_PROMPT
    return GENERIC_SCORING_SYSTEM_PROMPT


SCORING_SYSTEM_PROMPT = load_scoring_system_prompt()
CANDIDATE_PROFILE = load_candidate_profile_text()


class GroqRateLimitError(Exception):
    pass

DEFAULT_SEARCH_QUERIES = [
    {"what": "Customer Success Manager", "where": "Barcelona"},
    {"what": "Customer Success", "where": "Barcelona"},
    {"what": "Key Account Manager", "where": "Barcelona"},
    {"what": "Account Manager", "where": "Barcelona"},
    {"what": "Field Application Specialist", "where": "Barcelona"},
    {"what": "Office Manager", "where": "Barcelona"},
    {"what": "Executive Assistant", "where": "Barcelona"},
    {"what": "Personal Assistant", "where": "Barcelona"},
    {"what": "Quality Assurance Coordinator", "where": "Barcelona"},
    {"what": "Client Success Manager", "where": "Barcelona"},
    {"what": "Customer Success Specialist", "where": "Barcelona"},
    {"what": "Office Administrator", "where": "Barcelona"},
    {"what": "Customer Success Manager remote", "location_override": "European Union"},
    {"what": "Account Manager remote", "location_override": "European Union"},
    {"what": "Customer Success remote", "location_override": "Ukraine"},
]


def load_search_queries() -> list[dict]:
    candidates: list[Path] = []
    env_path = (os.getenv("SEARCH_QUERIES_FILE") or "").strip()
    if env_path:
        candidates.append(Path(env_path))
    candidates.extend([Path("search_queries.json"), Path("search_queries.example.json")])
    for path in candidates:
        if not path.is_file():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as e:
            print(f"  ⚠️  Search queries file {path}: {e}", flush=True)
            continue
        if isinstance(data, list) and data:
            print(f"  📋 Search queries loaded from {path}", flush=True)
            return data
    return list(DEFAULT_SEARCH_QUERIES)


SEARCH_QUERIES = load_search_queries()

REMOTIVE_TITLE_KEYWORDS = (
    "account manager",
    "key account",
    "customer success",
    "csm",
    "field application",
    "application specialist",
    "office manager",
    "personal assistant",
    "executive assistant",
    "administrative assistant",
    "operations coordinator",
    "quality assurance",
    "qa coordinator",
    "quality coordinator",
)


def _jobs_api_cache_path(url):
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()
    return JOBS_API_CACHE_DIR / f"{digest}.json"


def fetch_json_cached(url, *, label, timeout=10):
    """
    GET JSON с дисковым кешем. Ключ — полный URL (включая ключи Adzuna в query).
    """
    now = time.time()
    cache_path = _jobs_api_cache_path(url)

    if JOBS_API_CACHE_ENABLED and JOBS_API_CACHE_TTL_SECONDS > 0 and cache_path.is_file():
        try:
            entry = json.loads(cache_path.read_text(encoding="utf-8"))
            age = now - float(entry.get("fetched_at", 0))
            if age < JOBS_API_CACHE_TTL_SECONDS:
                print(f"  💾 cache hit {label} ({int(age)}s old)")
                return entry["data"]
        except (json.JSONDecodeError, OSError, KeyError, TypeError, ValueError):
            pass

    r = requests.get(url, timeout=timeout)
    r.raise_for_status()
    data = r.json()

    if JOBS_API_CACHE_ENABLED and JOBS_API_CACHE_TTL_SECONDS > 0:
        JOBS_API_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(
            json.dumps({"fetched_at": now, "data": data}, ensure_ascii=False),
            encoding="utf-8",
        )

    return data


# Убираем разметку из описаний (Remotive/Adzuna часто отдают HTML) — меньше шума для Groq и regex.
_HTML_SCRIPT_STYLE = re.compile(
    r"(?is)<\s*(?:script|style|noscript)\b[^>]*>.*?</\s*(?:script|style|noscript)\s*>"
)
_HTML_COMMENTS = re.compile(r"(?s)<!--.*?-->")
_HTML_BR = re.compile(r"(?i)<\s*br\s*/?>")
_HTML_BLOCK_CLOSE = re.compile(r"(?is)</(?:p|div|section|article|header|footer|h[1-6]|tr|li)\s*>")
_HTML_ANY_TAG = re.compile(r"<[^>]+>")


def job_description_html_to_plaintext(text) -> str:
    """HTML → плоский текст: сущности, переносы по блочным тегам, без тегов."""
    raw = text if isinstance(text, str) else ""
    if not raw or not raw.strip():
        return ""
    s = _HTML_SCRIPT_STYLE.sub(" ", raw)
    s = _HTML_COMMENTS.sub(" ", s)
    s = _HTML_BR.sub("\n", s)
    s = _HTML_BLOCK_CLOSE.sub("\n", s)
    s = _HTML_ANY_TAG.sub(" ", s)
    s = unescape(s)
    s = re.sub(r"[ \t\f\v]+", " ", s)
    s = re.sub(r"[ \t]*\n[ \t]*", "\n", s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s.strip()


def clip_job_description(text):
    raw = job_description_html_to_plaintext(text)
    if JOB_DESCRIPTION_MAX_CHARS <= 0:
        return raw
    return raw[:JOB_DESCRIPTION_MAX_CHARS]


def _adzuna_public_page_url_ok(url: str) -> bool:
    host = urlsplit(url).netloc.lower()
    return host.endswith("adzuna.es") or host.endswith("adzuna.com")


def _adzuna_page_desc_cache_path(url: str) -> Path:
    digest = hashlib.sha256(normalize_url(url).encode("utf-8")).hexdigest()
    return ADZUNA_PAGE_DESC_CACHE_DIR / f"{digest}.json"


def _extract_description_from_adzuna_html(html: str) -> str:
    """Достаёт самый длинный JSON-литерал поля description из HTML страницы Adzuna."""
    candidates = []
    for m in re.finditer(r'"description"\s*:\s*"((?:[^"\\]|\\.)*)"', html):
        raw = m.group(1)
        try:
            decoded = json.loads(f'"{raw}"')
        except json.JSONDecodeError:
            continue
        if isinstance(decoded, str) and len(decoded.strip()) > 200:
            candidates.append(decoded.strip())
    return max(candidates, key=len) if candidates else ""


def fetch_adzuna_full_description_from_page(url: str) -> str:
    if not url or not ADZUNA_PAGE_FETCH_ENABLED or not _adzuna_public_page_url_ok(url):
        return ""
    cache_path = _adzuna_page_desc_cache_path(url)
    now = time.time()
    if ADZUNA_PAGE_DESC_CACHE_TTL_SECONDS > 0 and cache_path.is_file():
        try:
            entry = json.loads(cache_path.read_text(encoding="utf-8"))
            age = now - float(entry.get("fetched_at", 0))
            if age < ADZUNA_PAGE_DESC_CACHE_TTL_SECONDS:
                return str(entry.get("description", "") or "")
        except (OSError, ValueError, TypeError):
            pass

    try:
        ADZUNA_PAGE_DESC_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
            ),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
        }
        r = None
        for attempt in range(1, ADZUNA_PAGE_FETCH_RETRIES + 1):
            r = requests.get(
                url,
                timeout=ADZUNA_PAGE_FETCH_TIMEOUT,
                headers=headers,
            )
            if r.status_code == 429 and attempt < ADZUNA_PAGE_FETCH_RETRIES:
                wait = min(2.0 * attempt, 15.0)
                print(
                    f"  ⏳ Adzuna.es 429, пауза {wait:.0f}s (попытка {attempt}/{ADZUNA_PAGE_FETCH_RETRIES})…",
                    flush=True,
                )
                time.sleep(wait)
                continue
            r.raise_for_status()
            break
        if r is None:
            return ""
        text = _extract_description_from_adzuna_html(r.text)
        if text:
            cache_path.write_text(
                json.dumps({"fetched_at": now, "description": text}, ensure_ascii=False),
                encoding="utf-8",
            )
        return text
    except Exception as e:
        print(f"  ⚠️  Adzuna page fetch {url[:60]}…: {e}", flush=True)
        return ""


def enrich_adzuna_jobs_from_public_pages(jobs):
    """Подменяет короткий snippet из API на полный текст со страницы (для фильтра языков и Groq)."""
    if not ADZUNA_PAGE_FETCH_ENABLED:
        return jobs
    upgraded = 0
    for job in jobs:
        if job.get("source") != "Adzuna":
            continue
        cur = job.get("description") or ""
        if len(cur) > 650:
            continue
        page_desc = fetch_adzuna_full_description_from_page(normalize_url(job.get("url", "")))
        if page_desc and len(page_desc) > len(cur):
            job["description"] = clip_job_description(page_desc)
            upgraded += 1
            time.sleep(ADZUNA_PAGE_FETCH_PAUSE_SECONDS)
    if upgraded:
        print(
            f"  📄 Adzuna: подгружено полное описание со страницы для {upgraded} вакансий",
            flush=True,
        )
    return jobs


# ──────────────────────────────────────────
# 1. FETCH: ADZUNA
# ──────────────────────────────────────────

def fetch_adzuna():
    print("📡 Fetching from Adzuna...")
    jobs = []

    for s in SEARCH_QUERIES:
        url = (
            f"https://api.adzuna.com/v1/api/jobs/es/search/1"
            f"?app_id={ADZUNA_APP_ID}&app_key={ADZUNA_API_KEY}"
            f"&results_per_page=20"
            f"&what={s['what'].replace(' ', '%20')}"
            f"&where={s['where']}"
            f"&content-type=application/json"
        )
        try:
            data = fetch_json_cached(
                url,
                label=f"Adzuna {s['what']} / {s['where']}",
            )
            for item in data.get("results", []):
                jobs.append({
                    "id":          item.get("id", ""),
                    "title":       item.get("title", ""),
                    "company":     item.get("company", {}).get("display_name", ""),
                    "location":    item.get("location", {}).get("display_name", ""),
                    "salary_min":  item.get("salary_min"),
                    "salary_max":  item.get("salary_max"),
                    "description": clip_job_description(item.get("description", "")),
                    "url":         item.get("redirect_url", ""),
                    "source":      "Adzuna",
                    "created":     item.get("created", ""),
                })
        except Exception as e:
            print(f"  ⚠️  Adzuna error ({s}): {e}")
        time.sleep(0.5)

    print(f"  ✅ Adzuna: {len(jobs)} jobs fetched")
    return jobs


# ──────────────────────────────────────────
# 2. FETCH: REMOTIVE
# ──────────────────────────────────────────

def fetch_remotive():
    print("📡 Fetching from Remotive...")
    jobs = []
    categories = ["customer-service", "sales", "account-management", "business-development", "operations", "qa", "medical"]

    for cat in categories:
        try:
            url = f"https://remotive.com/api/remote-jobs?category={cat}&limit=50"
            data = fetch_json_cached(url, label=f"Remotive {cat}")
            for item in data.get("jobs", []):
                title = item.get("title", "").lower()
                # Фильтр релевантных ролей
                if not any(kw in title for kw in REMOTIVE_TITLE_KEYWORDS):
                    continue
                jobs.append({
                    "id":          str(item.get("id", "")),
                    "title":       item.get("title", ""),
                    "company":     item.get("company_name", ""),
                    "location":    item.get("candidate_required_location", "Worldwide"),
                    "salary_min":  None,
                    "salary_max":  None,
                    "description": clip_job_description(item.get("description", "")),
                    "url":         item.get("url", ""),
                    "source":      "Remotive",
                    "created":     item.get("publication_date", ""),
                })
        except Exception as e:
            print(f"  ⚠️  Remotive error ({cat}): {e}")

    print(f"  ✅ Remotive: {len(jobs)} jobs fetched")
    return jobs


# ──────────────────────────────────────────
# 2b. FETCH: JobSpy (LinkedIn, Indeed, Google, …)
# ──────────────────────────────────────────


def _jobspy_proxies_list():
    raw = (os.getenv("JOBSPY_PROXIES") or "").strip()
    if not raw:
        return None
    return [p.strip() for p in raw.split(",") if p.strip()]


def _jobspy_scrape_cache_path(kwargs: dict) -> Path:
    """Стабильный ключ кеша по параметрам scrape_jobs (без verbose)."""
    sig = {
        "site_name": sorted(kwargs.get("site_name") or []),
        "search_term": kwargs.get("search_term"),
        "location": kwargs.get("location"),
        "results_wanted": kwargs.get("results_wanted"),
        "hours_old": kwargs.get("hours_old"),
        "linkedin_fetch_description": bool(kwargs.get("linkedin_fetch_description")),
        "country_indeed": kwargs.get("country_indeed"),
        "google_search_term": kwargs.get("google_search_term"),
        "proxies": kwargs.get("proxies"),
    }
    raw = json.dumps(sig, sort_keys=True, ensure_ascii=False, default=str)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
    return JOBSPY_CACHE_DIR / f"{digest}.json"


def _jobspy_cell(row, pd, key: str, default: str = "") -> str:
    if key not in row.index:
        return default
    v = row[key]
    if pd.isna(v):
        return default
    s = str(v).strip()
    return s if s and s.lower() != "nan" else default


def _jobspy_salary_int(row, pd, key: str):
    if key not in row.index:
        return None
    v = row[key]
    if pd.isna(v) or v is None or v == "":
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _jobspy_row_to_job(row) -> dict:
    """Строка DataFrame jobspy → тот же dict, что Adzuna/Remotive."""
    import pandas as pd

    title = _jobspy_cell(row, pd, "title")
    company = _jobspy_cell(row, pd, "company")
    job_url = _jobspy_cell(row, pd, "job_url")
    site = _jobspy_cell(row, pd, "site") or "jobspy"
    desc = _jobspy_cell(row, pd, "description")

    loc_bits = []
    for k in ("city", "state", "country"):
        if k in row.index and not pd.isna(row[k]):
            bit = str(row[k]).strip()
            if bit and bit.lower() != "nan":
                loc_bits.append(bit)
    location = ", ".join(loc_bits) if loc_bits else _jobspy_cell(row, pd, "location")

    digest = hashlib.sha256(job_url.encode("utf-8")).hexdigest()[:20] if job_url else hashlib.sha256(
        f"{title}|{company}".encode("utf-8")
    ).hexdigest()[:20]

    return {
        "id": digest,
        "title": title,
        "company": company,
        "location": location or "",
        "salary_min": _jobspy_salary_int(row, pd, "min_amount"),
        "salary_max": _jobspy_salary_int(row, pd, "max_amount"),
        "description": clip_job_description(desc),
        "url": job_url,
        "source": f"JobSpy:{site}",
        "created": _jobspy_cell(row, pd, "date_posted"),
    }


def assemble_jobs():
    """Собрать вакансии из включённых источников (учитывают JOBSPY_ONLY и FETCH_*)."""
    if JOBSPY_ONLY:
        print("  ℹ️  Sources: JobSpy only (JOBSPY_ONLY=true), Adzuna and Remotive skipped.", flush=True)
        return fetch_jobspy(force=True)

    chunks: list = []
    if FETCH_ADZUNA:
        if ADZUNA_APP_ID and ADZUNA_API_KEY:
            chunks.extend(fetch_adzuna())
        else:
            print(
                "  ⚠️  Adzuna: FETCH_ADZUNA=true but missing ADZUNA_APP_ID / ADZUNA_API_KEY — skip.",
                flush=True,
            )
    if FETCH_REMOTIVE:
        chunks.extend(fetch_remotive())
    if FETCH_JOBSPY:
        chunks.extend(fetch_jobspy())
    if not chunks:
        print(
            "  ⚠️  No jobs returned (or all FETCH_* disabled). "
            "Check FETCH_JOBSPY / JOBSPY_SITES / python-jobspy.",
            flush=True,
        )
    return chunks


def fetch_jobspy(*, force: bool = False):
    """Indeed / LinkedIn / Google Jobs и др. через библиотеку JobSpy."""
    if not force and not JOBSPY_ENABLED:
        print("📡 JobSpy: disabled (JOBSPY_ENABLED=false).", flush=True)
        return []
    if not JOBSPY_SITE_LIST:
        print("📡 JobSpy: empty JOBSPY_SITES — skip.", flush=True)
        return []

    try:
        from jobspy import scrape_jobs
    except ImportError:
        print(
            "  ⚠️  JobSpy: python-jobspy not installed. Run: pip install -U python-jobspy",
            flush=True,
        )
        return []

    print("📡 Fetching from JobSpy…", flush=True)
    jobs = []
    proxies = _jobspy_proxies_list()
    queries = SEARCH_QUERIES[:JOBSPY_MAX_QUERIES]

    for spec in queries:
        what = spec["what"]
        if spec.get("location_override"):
            loc = str(spec["location_override"]).strip()
        else:
            where = spec["where"]
            loc = f"{where}, Spain" if where.lower() not in ("spain", "españa") else "Spain"

        site_names = list(JOBSPY_SITE_LIST)
        if "google" in site_names and not JOBSPY_GOOGLE_SEARCH_TERM:
            site_names = [s for s in site_names if s != "google"]
            if len(site_names) < len(JOBSPY_SITE_LIST):
                print(
                    "  ℹ️  JobSpy: google убран из запроса (задай JOBSPY_GOOGLE_SEARCH_TERM — см. README JobSpy).",
                    flush=True,
                )

        if not site_names:
            continue

        kwargs = {
            "site_name": site_names,
            "search_term": what,
            "location": loc,
            "results_wanted": JOBSPY_RESULTS_WANTED,
            "hours_old": JOBSPY_HOURS_OLD,
            "verbose": 0,
        }
        if proxies:
            kwargs["proxies"] = proxies
        if JOBSPY_LINKEDIN_FETCH_DESCRIPTION and "linkedin" in site_names:
            kwargs["linkedin_fetch_description"] = True
        if any(s in ("indeed", "glassdoor") for s in site_names):
            kwargs["country_indeed"] = JOBSPY_COUNTRY_INDEED
        if "google" in site_names and JOBSPY_GOOGLE_SEARCH_TERM:
            kwargs["google_search_term"] = JOBSPY_GOOGLE_SEARCH_TERM

        cache_path = _jobspy_scrape_cache_path(kwargs)
        now = time.time()
        df = None
        if JOBSPY_CACHE_ENABLED and JOBSPY_CACHE_TTL_SECONDS > 0 and cache_path.is_file():
            try:
                entry = json.loads(cache_path.read_text(encoding="utf-8"))
                age = now - float(entry.get("fetched_at", 0))
                if age < JOBSPY_CACHE_TTL_SECONDS and entry.get("dataframe_json"):
                    import pandas as pd

                    df = pd.read_json(StringIO(entry["dataframe_json"]), orient="records")
                    print(
                        f"  💾 cache hit JobSpy ({what} @ {loc}, {int(age)}s old)",
                        flush=True,
                    )
            except (OSError, ValueError, TypeError, KeyError):
                df = None

        if df is None:
            try:
                df = scrape_jobs(**kwargs)
            except Exception as e:
                print(f"  ⚠️  JobSpy error ({what} / {loc}): {e}", flush=True)
                time.sleep(JOBSPY_PAUSE_SECONDS)
                continue

            if JOBSPY_CACHE_ENABLED and JOBSPY_CACHE_TTL_SECONDS > 0:
                try:
                    JOBSPY_CACHE_DIR.mkdir(parents=True, exist_ok=True)
                    cache_path.write_text(
                        json.dumps(
                            {
                                "fetched_at": now,
                                "dataframe_json": df.to_json(orient="records", date_format="iso"),
                            },
                            ensure_ascii=False,
                        ),
                        encoding="utf-8",
                    )
                except OSError as e:
                    print(f"  ⚠️  JobSpy cache write: {e}", flush=True)

        n_before = len(jobs)
        for _, row in df.iterrows():
            jobs.append(_jobspy_row_to_job(row))
        added = len(jobs) - n_before
        print(f"  … JobSpy +{added} ({what} @ {loc})", flush=True)
        time.sleep(JOBSPY_PAUSE_SECONDS)

    print(f"  ✅ JobSpy: {len(jobs)} jobs fetched")
    li_empty = sum(
        1
        for j in jobs
        if str(j.get("source", "")).startswith("JobSpy:linkedin")
        and not (str(j.get("description") or "").strip())
    )
    if li_empty:
        print(
            f"  ℹ️  JobSpy: {li_empty} вакансий LinkedIn без поля description. "
            f"Частая причина — кеш в {JOBSPY_CACHE_DIR} со scrape без linkedin_fetch_description: "
            f"очисти каталог или подожди TTL ({JOBSPY_CACHE_TTL_SECONDS}s).",
            flush=True,
        )
    return jobs


# ──────────────────────────────────────────
# 3. DEDUP
# ──────────────────────────────────────────

def deduplicate(jobs):
    seen = set()
    unique = []
    for j in jobs:
        key = build_job_key(j)
        url = normalize_url(j.get("url", ""))
        if key in seen or (url and url in seen):
            continue

        seen.add(key)
        if url:
            seen.add(url)
        unique.append(j)
    print(f"  🔀 After dedup: {len(unique)} unique jobs")
    return unique


def detect_blocking_languages(job):
    title = str(job.get("title", "") or "")
    text = f"{title}\n{job.get('description', '')}"
    detected = []

    for language, pattern in BLOCKING_LANGUAGE_PATTERNS.items():
        for match in re.finditer(pattern, text, flags=re.IGNORECASE):
            start = max(match.start() - 90, 0)
            end = min(match.end() + 90, len(text))
            context = text[start:end]
            matched = match.group(0).lower()

            if language == "Polish" and matched == "polish":
                structural_polish = re.search(
                    r"\b("
                    r"polish[- ]speaking|polish speakers?|polish language|polish market|"
                    r"fluent(?:ly)?(?: in)? polish|native(?:[- ]level)?(?: in)? polish|"
                    r"polish\s*\(?native\)?|proficient(?: in)? polish|"
                    r"speak(?:s|ing)? polish|"
                    r"polish\s+(?:required|mandatory|needed)|"
                    r"polaco|język polski"
                    r")\b",
                    context,
                    flags=re.IGNORECASE,
                )
                if not structural_polish:
                    continue

            # DACH in title is usually a region/language market. Other language mentions
            # need a nearby requirement/priority cue to avoid false-dropping incidental text.
            if language == "German" and re.search(r"\bdach\b", title, flags=re.IGNORECASE):
                detected.append(language)
                break
            if LANGUAGE_REQUIREMENT_CUE_PATTERN.search(context):
                detected.append(language)
                break

    return detected


def filter_language_mismatches(jobs):
    filtered_jobs = []
    removed = []

    for job in jobs:
        languages = detect_blocking_languages(job)
        if languages:
            removed.append((job, languages))
            continue
        filtered_jobs.append(job)

    if removed:
        print(f"  🚫 Filtered by unsupported languages: {len(removed)} jobs")
        for job, languages in removed[:10]:
            print(f"     - {job['title']} @ {job['company']} ({', '.join(languages)})")
        if len(removed) > 10:
            print(f"     ... and {len(removed) - 10} more")
    else:
        print("  🚫 Filtered by unsupported languages: 0 jobs")

    return filtered_jobs, removed


# География: hybrid/onsite — только Barcelona metro; remote — только EU / Ukraine-контекст (см. job_geo_accepts).
_GEO_DESC_PREVIEW_CHARS = 8000
_LOCATION_BARCELONA_RE = re.compile(
    r"\b(barcelona|catalonia|catalunya|metropolitan\s+barcelona|"
    r"l\s*'?\s*hospitalet|hospitalet\s+de\s+llobregat|badalona|"
    r"sant\s*cugat|terrassa|sabadell|castelldefels|esplugues|gav[aà]|cornell[aà]|"
    r"el\s*prat|viladecans|montgat|montcada)\b",
    re.I,
)
_HYBRID_RE = re.compile(r"\bhybrid\b", re.I)
_WFH_REMOTE_SIGNAL_RE = re.compile(
    r"\b("
    r"fully\s*remote|100\s*%?\s*remote|remote[-\s]first|remote[-\s]only|remote\s+role|"
    r"work\s*from\s*home|wfh|teletrabajo|teletraball|telework|home[-\s]based|"
    r"distributed\s+team|work\s*from\s*anywhere|anywhere\s+in\s+(the\s+)?(eu|eea|europe|iberia)|"
    r"remote\s*\(?\s*spain|remote\s*\(?\s*europe|remote\s*\(?\s*eu|remote\s+within\s+eu|"
    r"based\s+anywhere\s+in\s+eu|eu[-\s]wide\s+remote|location\s*type\s*:\s*remote"
    r")\b",
    re.I,
)
_EU_UA_REMOTE_SCOPE_RE = re.compile(
    r"\b("
    r"european\s+union|\beu\b|\beea\b|europe|european|iberia|spain|españa|schengen|emea|"
    r"ukraine|україн|ukrainian|united\s+kingdom|\buk\b|ireland|germany|france|poland|"
    r"netherlands|belgium|portugal|italy|sweden|norway|denmark|finland|austria|czech|"
    r"work\s*from\s*anywhere|anywhere\s+in\s+(the\s*)?(eu|eea|europe)|"
    r"remote\s*\(?\s*(eu|europe|eea|spain|ukraine|iberia)\)?|within\s+(the\s+)?(eu|eea)"
    r")\b",
    re.I,
)
_OTHER_ES_OFFICE_CITY_RE = re.compile(
    r"\b(madrid|valencia|málaga|malaga|bilbao|sevilla|seville|zaragoza|palma|"
    r"murcia|alicante|granada|vigo|san\s+sebastián|donostia|pamplona|oviedo|salamanca|toledo|"
    r"burgos|logroño|santander|tarragona|lleida|girona|cordoba|córdoba)\b",
    re.I,
)
_BAD_REMOTE_HUB_RE = re.compile(
    r"\b("
    r"india|pakistan|bangladesh|philippines|vietnam|china(?!\s+europe)|"
    r"mexico|brazil|argentina|colombia|south\s+africa|nigeria|kenya|indonesia|thailand"
    r")\b",
    re.I,
)
_LOCATION_US_ONLY_REMOTE_RE = re.compile(
    r"\b(us[-\s]only|usa\s+only|united\s+states\s+only|must\s+be\s+in\s+the\s+us|"
    r"contiguous\s+us|us\s+time\s+zones?|americas[-\s]only|latam[-\s]only)\b",
    re.I,
)


def _job_geo_text_blob(job: dict) -> str:
    desc = str(job.get("description") or "")[:_GEO_DESC_PREVIEW_CHARS]
    return "\n".join(
        [
            str(job.get("title") or ""),
            str(job.get("location") or ""),
            desc,
        ]
    )


def job_geo_accepts(job: dict) -> bool:
    """
    Hybrid / on-site — только Barcelona metro.
    Remote — только при явном EU / EEA / Spain-remote / Ukraine-контексте (и без US-only / офшорных хабов).
    """
    blob = _job_geo_text_blob(job)
    if not blob.strip():
        return False
    if _LOCATION_US_ONLY_REMOTE_RE.search(blob):
        return False

    if _LOCATION_BARCELONA_RE.search(blob):
        return True

    if _HYBRID_RE.search(blob):
        return False

    if not _WFH_REMOTE_SIGNAL_RE.search(blob):
        return False

    if _BAD_REMOTE_HUB_RE.search(blob):
        return False

    if _EU_UA_REMOTE_SCOPE_RE.search(blob):
        return True

    if _OTHER_ES_OFFICE_CITY_RE.search(blob):
        return False

    return False


def apply_location_policy_cap(job: dict, parsed: dict) -> dict:
    """Если модель завысила скор, а география не проходит правила — жёсткий потолок."""
    if job_geo_accepts(job):
        return parsed
    out = dict(parsed)
    cap = 2
    if int(out.get("score") or 0) > cap:
        out["score"] = cap
        cons = list(out.get("cons") or [])
        note = (
            "Location: requires Barcelona metro office/hybrid or remote EU/Ukraine — "
            "job does not fit."
        )
        if note not in cons:
            cons.append(note)
        out["cons"] = cons[:8]
    return out


def filter_geo_barcelona_or_remote(jobs: list) -> tuple[list, list]:
    kept, removed = [], []
    for job in jobs:
        if job_geo_accepts(job):
            kept.append(job)
        else:
            removed.append(job)
    if removed:
        print(f"  🌍 Filtered by location (not Barcelona / not remote EU·UA): {len(removed)} jobs")
        for job in removed[:10]:
            loc = (job.get("location") or "").strip() or "—"
            print(f"     - {job.get('title')} @ {job.get('company')} ({loc})")
        if len(removed) > 10:
            print(f"     ... and {len(removed) - 10} more")
    else:
        print("  🌍 Filtered by location (Barcelona / remote EU·UA): 0 jobs")
    return kept, removed


def normalize_url(url):
    raw_url = str(url or "").strip()
    if not raw_url:
        return ""

    parsed = urlsplit(raw_url)
    query = [
        (key, value)
        for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if not key.lower().startswith("utm_")
        and key.lower() not in {"fbclid", "gclid", "msclkid"}
    ]
    path = parsed.path.rstrip("/") or parsed.path

    return urlunsplit((
        parsed.scheme.lower(),
        parsed.netloc.lower(),
        path,
        urlencode(sorted(query)),
        "",
    ))


def build_job_key(job):
    if job.get("id"):
        return f"{job.get('source', '').strip()}:{str(job['id']).strip()}"

    parts = [
        job.get("source", ""),
        job.get("title", ""),
        job.get("company", ""),
        normalize_url(job.get("url", "")),
    ]
    return ":".join(part.lower().strip() for part in parts)


# ──────────────────────────────────────────
# 4. SCORE WITH GROQ
# ──────────────────────────────────────────


def _parse_llm_json(content):
    text = (content or "").strip()
    if not text:
        return None

    if text.startswith("```"):
        parts = text.split("```")
        for part in parts:
            part = part.strip()
            if part.lower().startswith("json"):
                part = part[4:].strip()
            if part.startswith("{"):
                text = part
                break

    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass

    start, end = text.find("{"), text.rfind("}")
    if start != -1 and end != -1 and end > start:
        try:
            return json.loads(text[start : end + 1])
        except json.JSONDecodeError:
            return None
    return None


def normalize_scoring(parsed):
    if not isinstance(parsed, dict):
        raise ValueError("Ответ Groq не является JSON-объектом")

    raw_score = parsed.get("score")
    try:
        score = int(raw_score)
    except (TypeError, ValueError):
        raise ValueError(f"Некорректный score в ответе Groq: {raw_score!r}")
    score = max(1, min(10, score))

    def normalize_text(value):
        return value.strip() if isinstance(value, str) else ""

    def normalize_list(value):
        if value is None:
            return []
        if isinstance(value, str):
            return [value.strip()] if value.strip() else []
        if isinstance(value, list):
            return [str(item).strip() for item in value if str(item).strip()]
        return [str(value).strip()] if str(value).strip() else []

    return {
        "score": score,
        "verdict": normalize_text(parsed.get("verdict")),
        "pros": normalize_list(parsed.get("pros")),
        "cons": normalize_list(parsed.get("cons")),
    }


def _groq_post_chat_completions(api_key, payload):
    r = requests.post(
        "https://api.groq.com/openai/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        json=payload,
        timeout=GROQ_HTTP_TIMEOUT,
    )
    if r.status_code == 400 and "response_format" in payload:
        payload = {k: v for k, v in payload.items() if k != "response_format"}
        r = requests.post(
            "https://api.groq.com/openai/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            json=payload,
            timeout=GROQ_HTTP_TIMEOUT,
        )
    return r


def _uses_ru_score_prompt() -> bool:
    return _legacy_ru_scoring_enabled()


def build_score_prompt(job, candidate_profile: str) -> str:
    salary_str = ""
    if job["salary_min"] and job["salary_max"]:
        salary_str = f"€{int(job['salary_min'])}–{int(job['salary_max'])}/year"
    elif job["salary_min"]:
        salary_str = f"from €{int(job['salary_min'])}/year" if not _uses_ru_score_prompt() else f"от €{int(job['salary_min'])}/year"

    if _uses_ru_score_prompt():
        return f"""
Задача: оценить, насколько вакансия подходит кандидату по профилю ниже.

Важное правило: сначала проверь стоп-факторы. Хорошее совпадение по названию роли
не компенсирует неподходящий язык, локацию или чистый cold-sales профиль.

=== ПРОФИЛЬ КАНДИДАТА ===
{candidate_profile}

=== ВАКАНСИЯ ===
Название: {job['title']}
Компания: {job['company']}
Локация: {job['location']}
Зарплата: {salary_str or 'не указана'}
Описание: {job['description']}

=== ИНСТРУКЦИЯ ===
Порядок анализа:
1. Языки: есть ли требование или приоритет языка вне допустимого набора из профиля.
2. Локация: hybrid и офис — по правилам system prompt; remote — только допустимый EU/UA контекст.
3. Роль и задачи: CS, AM existing clients, офис/админ/EA/PA, field/product specialist — по профилю.
4. Продажи: farming/renewals ок; SDR/BDR/hunter/new business cold sales — сильный минус.
5. Индустрия и seniority: по профилю; неизвестная зарплата — нейтрально.

Верни JSON строго в этой схеме:
{{
  "score": 1,
  "verdict": "Короткий итог на русском: подходит / можно рассмотреть / не подходит и почему",
  "pros": ["1-3 фактических плюса из вакансии"],
  "cons": ["1-4 фактических риска или стоп-фактора из вакансии"]
}}

Если есть стоп-фактор по языку, обязательно укажи его в verdict и cons.
"""

    return f"""
Task: score how well this job matches the candidate profile below.

Important: check hard blockers first. A good title match does NOT compensate for wrong language, location, or pure cold-sales roles.

=== CANDIDATE PROFILE ===
{candidate_profile}

=== JOB ===
Title: {job['title']}
Company: {job['company']}
Location: {job['location']}
Salary: {salary_str or 'not specified'}
Description: {job['description']}

=== INSTRUCTIONS ===
Analysis order:
1. Languages: required or prioritized languages outside the profile's acceptable set.
2. Location: apply rules from the system prompt and profile (hybrid/on-site vs remote scope).
3. Role fit: account management, customer success, operations, admin/EA — per profile preferences.
4. Sales intensity: farming/renewals OK; SDR/BDR/cold outbound — strong minus.
5. Industry and seniority: per profile; unknown salary is neutral.

Return JSON strictly in this schema:
{{
  "score": 1,
  "verdict": "Short summary: strong fit / consider / pass and why",
  "pros": ["1-3 factual pros from the job text"],
  "cons": ["1-4 factual risks or blockers from the job text"]
}}

If there is a language blocker, mention it in verdict and cons.
"""


def save_scoring_artifact(job, user_prompt: str, raw_content: str, parsed: dict) -> str | None:
    """
    Полный промпт + сырой ответ Groq + JSON — для офлайн-оптимизации в другой модели.
    Один файл на календарный день (добавление блоков по мере скоринга).
    """
    try:
        PROMPT_SNAPSHOTS_DIR.mkdir(parents=True, exist_ok=True)
        day = datetime.now().strftime("%Y-%m-%d")
        path = PROMPT_SNAPSHOTS_DIR / f"{day}.txt"
        now = datetime.now().isoformat(timespec="seconds")
        sep = (
            "\n\n"
            + "=" * 72
            + f"\n# {now}  {build_job_key(job)}\n"
            + "=" * 72
            + "\n\n"
        )
        body = (
            sep
            + f"=== META ===\n"
            f"job_key: {build_job_key(job)}\n"
            f"title: {job.get('title')}\n"
            f"company: {job.get('company')}\n"
            f"url: {job.get('url')}\n"
            f"source: {job.get('source')}\n"
            f"profile_file: {CANDIDATE_PROFILE_PATH}\n"
            f"groq_model: {GROQ_MODEL}\n"
            f"exported_at: {now}\n\n"
            f"=== SYSTEM MESSAGE ===\n{SCORING_SYSTEM_PROMPT}\n\n"
            f"=== USER MESSAGE ===\n{user_prompt}\n\n"
            f"=== GROQ RAW ===\n{raw_content}\n\n"
            f"=== PARSED JSON ===\n"
            f"{json.dumps(parsed, ensure_ascii=False, indent=2)}\n"
        )
        with path.open("a", encoding="utf-8") as f:
            f.write(body)
        return str(path)
    except OSError as e:
        print(f"  ⚠️  Не удалось записать снимок промпта: {e}", flush=True)
        return None


def normalize_sheet_description_text(desc: str) -> str:
    """Текст для ячейки «Описание»: без HTML, с лимитом длины (как при записи новых строк)."""
    text = job_description_html_to_plaintext(desc)
    if len(text) <= SHEETS_MAX_DESCRIPTION_CHARS:
        return text
    return (
        text[:SHEETS_MAX_DESCRIPTION_CHARS]
        + "\n…[truncated: Google Sheets cell limit; full text in prompt_snapshots]"
    )


def score_job(job):
    if not GROQ_API_KEYS_LIST:
        print("  ⚠️  Не заданы GROQ_API_KEY или GROQ_API_KEYS в .env", flush=True)
        return None, ""

    user_prompt = build_score_prompt(job, CANDIDATE_PROFILE)

    # True только если был 429 с огромным Retry-After (дневной лимит / жёсткий throttle)
    groq_daily_limit_hit = False

    for key_index, api_key in enumerate(GROQ_API_KEYS_LIST):
        print(
            f"  🔑 Groq ключ {key_index + 1}/{len(GROQ_API_KEYS_LIST)} {_groq_key_label(api_key)}",
            flush=True,
        )

        for attempt in range(1, GROQ_MAX_RETRIES + 1):
            try:
                print(
                    f"     … Groq API, попытка {attempt}/{GROQ_MAX_RETRIES} "
                    f"(таймаут {GROQ_HTTP_TIMEOUT}s)",
                    flush=True,
                )
                payload = {
                    "model": GROQ_MODEL,
                    "messages": [
                        {"role": "system", "content": SCORING_SYSTEM_PROMPT},
                        {"role": "user", "content": user_prompt},
                    ],
                    "max_tokens": GROQ_MAX_TOKENS,
                    "temperature": 0.2,
                }
                if GROQ_USE_JSON_OBJECT:
                    payload["response_format"] = {"type": "json_object"}

                r = _groq_post_chat_completions(api_key, payload)

                if r.status_code == 429:
                    retry_after_raw = r.headers.get("Retry-After", str(GROQ_RETRY_DELAY_SECONDS))
                    try:
                        retry_after = int(retry_after_raw)
                    except ValueError:
                        retry_after = GROQ_RETRY_DELAY_SECONDS
                    if retry_after > GROQ_MAX_RETRY_AFTER_SECONDS:
                        groq_daily_limit_hit = True
                        print(
                            f"  ⚠️  Groq 429: Retry-After={retry_after}s на ключе "
                            f"{_groq_key_label(api_key)} — следующий ключ…",
                            flush=True,
                        )
                        break
                    if attempt < GROQ_MAX_RETRIES:
                        sleep_sec = min(retry_after, GROQ_RATE_LIMIT_SLEEP_CAP)
                        extra = f" (Retry-After был {retry_after}s)" if sleep_sec < retry_after else ""
                        print(
                            f"  ⏳ Groq 429: пауза {sleep_sec}s{extra}, повтор…",
                            flush=True,
                        )
                        time.sleep(sleep_sec)
                        continue
                    print(
                        f"  ⚠️  Groq 429 после {GROQ_MAX_RETRIES} попыток на ключе "
                        f"{_groq_key_label(api_key)} — следующий ключ…",
                        flush=True,
                    )
                    break

                r.raise_for_status()
                content = r.json()["choices"][0]["message"]["content"]
                if content is None:
                    raise ValueError("Пустой ответ content от Groq")
                content = content.strip()

                parsed = _parse_llm_json(content)
                if parsed is None:
                    raise ValueError(f"Не удалось разобрать JSON: {content[:240]!r}…")
                parsed = normalize_scoring(parsed)
                parsed = apply_location_policy_cap(job, parsed)
                artifact_path = save_scoring_artifact(job, user_prompt, content, parsed)
                return parsed, (artifact_path or "")

            except GroqRateLimitError:
                print(f"  ⚠️  Groq rate limit for '{job['title']}'", flush=True)
                raise

            except Exception as e:
                if attempt < GROQ_MAX_RETRIES:
                    print(
                        f"  ⏳ Groq error, retry in {GROQ_RETRY_DELAY_SECONDS}s: {e}",
                        flush=True,
                    )
                    time.sleep(GROQ_RETRY_DELAY_SECONDS)
                    continue

                print(f"  ⚠️  Groq error for '{job['title']}': {e}", flush=True)
                break

    if groq_daily_limit_hit:
        print("  ⚠️  Groq: жёсткий лимит (429) на всех перебранных ключах", flush=True)
        raise GroqRateLimitError("Все ключи Groq исчерпаны по лимиту")
    return None, ""


# ──────────────────────────────────────────
# 5. SEND TO TELEGRAM
# ──────────────────────────────────────────


def _telegram_posted_date_line(job: dict) -> str:
    """Строка с датой публикации от источника (JobSpy date_posted → job['created']), только если есть значение."""
    raw = job.get("created")
    if raw is None:
        return ""
    s = str(raw).strip()
    if not s or s.lower() in ("nan", "none"):
        return ""
    pretty: str | None = None
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", s)
    if m:
        y, mo, d = m.group(1), m.group(2), m.group(3)
        pretty = f"{d}.{mo}.{y}"
    else:
        try:
            iso = s.replace("Z", "+00:00")
            dt = datetime.fromisoformat(iso)
            pretty = dt.strftime("%d.%m.%Y")
        except ValueError:
            pretty = None
    label = "📅 Posted"
    if pretty is not None:
        return f"\n{label}: {html_escape(pretty, quote=False)}"
    return f"\n{label}: {html_escape(s, quote=False)}"


def _append_telegram_sent_log(chat_id, message_id):
    if chat_id is None or message_id is None:
        return
    try:
        TELEGRAM_SENT_IDS_PATH.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(
            {"chat_id": chat_id, "message_id": message_id},
            ensure_ascii=False,
        )
        with TELEGRAM_SENT_IDS_PATH.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError as e:
        print(f"  ⚠️  Не удалось записать лог Telegram: {e}", flush=True)


def send_telegram(job, scoring) -> tuple[str, str]:
    """
    Отправка в Telegram. HTML + экранирование — Markdown ломался на _, *, [] в заголовках вакансий.
    Возвращает (message_id или '', текст ошибки API / сети).
    """
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        print("  ⚠️  Telegram: не заданы TG_BOT_TOKEN или TG_CHAT_ID", flush=True)
        return "", "not_configured"

    score = int(scoring.get("score") or 0)
    stars = "⭐" * score + "·" * (10 - score)

    def h(s):
        return html_escape(str(s or ""), quote=False)

    salary_str = ""
    if job["salary_min"] and job["salary_max"]:
        salary_str = f"\n💰 €{int(job['salary_min'])}–{int(job['salary_max'])}/year"
    elif job["salary_min"]:
        salary_str = f"\n💰 from €{int(job['salary_min'])}/year"

    title = h(job["title"])
    company = h(job["company"])
    location = h(job["location"])
    verdict = h(scoring.get("verdict", ""))
    url = (job.get("url") or "").strip()
    safe_href = html_escape(url, quote=True) if url else ""

    pros = "\n".join(f"  ✅ {h(p)}" for p in scoring.get("pros") or [])
    cons = "\n".join(f"  ❌ {h(c)}" for c in scoring.get("cons") or [])

    posted_line = _telegram_posted_date_line(job)

    link_line = (
        f'🔗 <a href="{safe_href}">Open job</a>\n\n'
        if safe_href
        else "🔗 (no link)\n\n"
    )
    text = (
        f"<b>Score: {score}/10</b> {stars}\n"
        f"━━━━━━━━━━━━━━━━━━━\n"
        f"<b>{title}</b>\n"
        f"🏢 {company}\n"
        f"📍 {location}"
        f"{posted_line}"
        f"{salary_str}\n"
        f"{link_line}"
        f"<i>{verdict}</i>\n"
    )
    if pros:
        text += f"\n{pros}"
    if cons:
        text += f"\n{cons}"

    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
            json={
                "chat_id": TG_CHAT_ID,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=10,
        )
        try:
            data = r.json()
        except ValueError:
            print(f"  ⚠️  Telegram: не JSON в ответе ({r.status_code}): {r.text[:400]}", flush=True)
            return "", "invalid_json_response"
        if not data.get("ok"):
            err = str(data.get("description") or data)
            print(f"  ⚠️  Telegram API: {err}", flush=True)
            return "", err
        if data.get("result"):
            mid = data["result"].get("message_id")
            _append_telegram_sent_log(
                data["result"].get("chat", {}).get("id"),
                mid,
            )
            return (str(mid) if mid is not None else ""), ""
    except Exception as e:
        print(f"  ⚠️  Telegram error: {e}", flush=True)
    return "", "request_failed"


def send_telegram_header(
    total,
    language_filtered_count,
    new_count,
    processed_count,
    failed_count,
    sent,
    *,
    score_run_cap=None,
    geo_filtered_count=0,
):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        return
    text = (
        f"<b>{html_escape(PIPELINE_DISPLAY_NAME, quote=False)}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━\n"
        f"📊 Found: <b>{total}</b> jobs\n"
        f"🌍 Not target geo (Barcelona / remote EU·UA): <b>{geo_filtered_count}</b> filtered\n"
        f"🚫 Filtered by language: <b>{language_filtered_count}</b> jobs\n"
        f"🆕 New in queue: <b>{new_count}</b> jobs\n"
        f"✅ Processed: <b>{processed_count}</b> jobs\n"
        f"⏸️ Failed/skipped: <b>{failed_count}</b> jobs\n"
        f"⭐ Score ≥{MIN_SCORE}: <b>{sent}</b> jobs\n"
        f"🕐 {datetime.now().strftime('%d.%m.%Y %H:%M')}"
    )
    if score_run_cap:
        text += f"\n🧪 <b>Test run:</b> scoring capped at <b>{score_run_cap}</b> new jobs"
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
            json={"chat_id": TG_CHAT_ID, "text": text, "parse_mode": "HTML"},
            timeout=10,
        )
        data = r.json()
        if not data.get("ok"):
            print(f"  ⚠️  Telegram (header) API: {data.get('description', data)}", flush=True)
            return
        if data.get("result"):
            _append_telegram_sent_log(
                data["result"].get("chat", {}).get("id"),
                data["result"].get("message_id"),
            )
    except Exception as e:
        print(f"  ⚠️  Telegram (header): {e}", flush=True)


# ──────────────────────────────────────────
# 6. GOOGLE SHEETS
# ──────────────────────────────────────────

def get_sheet():
    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
    creds = Credentials.from_service_account_file(CREDS_FILE, scopes=scopes)
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(SHEETS_ID)

    # Найти или создать лист "Jobs"
    try:
        ws = sh.worksheet("Jobs")
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title="Jobs", rows=1000, cols=len(SHEET_HEADERS))
        ws.append_row(SHEET_HEADERS)
        # Форматирование заголовка
        hdr_end = rowcol_to_a1(1, len(SHEET_HEADERS))
        ws.format(f"A1:{hdr_end}", {
            "backgroundColor": {"red": 0.2, "green": 0.2, "blue": 0.8},
            "textFormat": {"bold": True, "foregroundColor": {"red": 1, "green": 1, "blue": 1}},
        })
    headers = ensure_sheet_headers(ws)
    apply_jobs_sheet_layout(ws, headers)

    ws_desc, headers_desc = ensure_descriptions_worksheet(sh)
    ws_log, headers_log = ensure_pipeline_log_worksheet(sh)
    return ws, headers, ws_desc, headers_desc, ws_log, headers_log


def ensure_descriptions_worksheet(sh):
    """Лист с полными описаниями по ключу (главный Jobs без длинного текста)."""
    try:
        ws = sh.worksheet(JOB_DESCRIPTIONS_SHEET_NAME)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(
            title=JOB_DESCRIPTIONS_SHEET_NAME,
            rows=2000,
            cols=len(DESCRIPTION_SHEET_HEADERS),
        )
        ws.append_row(DESCRIPTION_SHEET_HEADERS)
        hdr_end = rowcol_to_a1(1, len(DESCRIPTION_SHEET_HEADERS))
        ws.format(f"A1:{hdr_end}", {
            "backgroundColor": {"red": 0.15, "green": 0.35, "blue": 0.45},
            "textFormat": {"bold": True, "foregroundColor": {"red": 1, "green": 1, "blue": 1}},
        })
    headers = ensure_description_sheet_headers(ws)
    apply_descriptions_sheet_layout(ws, headers)
    return ws, headers


def ensure_pipeline_log_sheet_headers(ws):
    headers = ws.row_values(1)
    if not headers:
        ws.resize(cols=max(ws.col_count, len(PIPELINE_LOG_HEADERS)))
        for index, header in enumerate(PIPELINE_LOG_HEADERS, 1):
            ws.update_cell(1, index, header)
        return list(PIPELINE_LOG_HEADERS)
    missing = [h for h in PIPELINE_LOG_HEADERS if h not in headers]
    need_cols = max(ws.col_count, len(headers) + len(missing), len(PIPELINE_LOG_HEADERS))
    ws.resize(cols=need_cols)
    for header in missing:
        headers.append(header)
        ws.update_cell(1, len(headers), header)
    return headers


def ensure_pipeline_log_worksheet(sh):
    """Лист журнала: статусы Telegram / Jobs / описаний по каждой обработанной вакансии."""
    try:
        ws = sh.worksheet(PIPELINE_LOG_SHEET_NAME)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(
            title=PIPELINE_LOG_SHEET_NAME,
            rows=3000,
            cols=len(PIPELINE_LOG_HEADERS),
        )
        ws.append_row(PIPELINE_LOG_HEADERS)
        hdr_end = rowcol_to_a1(1, len(PIPELINE_LOG_HEADERS))
        try:
            ws.format(
                f"A1:{hdr_end}",
                {
                    "backgroundColor": {"red": 0.12, "green": 0.35, "blue": 0.22},
                    "textFormat": {
                        "bold": True,
                        "foregroundColor": {"red": 1, "green": 1, "blue": 1},
                    },
                },
            )
        except Exception as e:
            print(f"  ⚠️  PipelineLog: не удалось оформить заголовок: {e}", flush=True)
    headers = ensure_pipeline_log_sheet_headers(ws)
    return ws, headers


def ensure_description_sheet_headers(ws):
    headers = ws.row_values(1)
    if not headers:
        ws.resize(cols=max(ws.col_count, len(DESCRIPTION_SHEET_HEADERS)))
        for index, header in enumerate(DESCRIPTION_SHEET_HEADERS, 1):
            ws.update_cell(1, index, header)
        return list(DESCRIPTION_SHEET_HEADERS)
    missing = [h for h in DESCRIPTION_SHEET_HEADERS if h not in headers]
    need_cols = max(ws.col_count, len(headers) + len(missing), len(DESCRIPTION_SHEET_HEADERS))
    ws.resize(cols=need_cols)
    for header in missing:
        headers.append(header)
        ws.update_cell(1, len(headers), header)
    return headers


def apply_descriptions_sheet_layout(ws, headers: list[str]) -> None:
    """CLIP / ширина колонки для длинного «Описание» на листе JobDescriptions."""
    try:
        if "Description" in headers and SHEET_DESCRIPTION_TEXT_CLIP:
            c = headers.index("Description") + 1
            last_row = max(2, SHEET_DESCRIPTION_CLIP_LAST_ROW)
            top = rowcol_to_a1(2, c)
            bottom = rowcol_to_a1(last_row, c)
            ws.format(
                f"{top}:{bottom}",
                {"verticalAlignment": "TOP", "wrapStrategy": "CLIP"},
            )
        requests = []
        if "Description" in headers and SHEET_DESCRIPTION_COLUMN_WIDTH_PX:
            ci = headers.index("Description")
            requests.append(
                {
                    "updateDimensionProperties": {
                        "range": {
                            "sheetId": ws.id,
                            "dimension": "COLUMNS",
                            "startIndex": ci,
                            "endIndex": ci + 1,
                        },
                        "properties": {"pixelSize": SHEET_DESCRIPTION_COLUMN_WIDTH_PX},
                        "fields": "pixelSize",
                    }
                }
            )
        if requests:
            ws.spreadsheet.batch_update({"requests": requests})
    except Exception as e:
        print(f"  ⚠️  Не удалось применить вёрстку листа {JOB_DESCRIPTIONS_SHEET_NAME}: {e}", flush=True)


def apply_jobs_sheet_layout(ws, headers: list[str]) -> None:
    """
    Вёрстка листа Jobs: опционально фикс. высота строк данных
    (на всю строку — обрежет и плюсы/минусы при малой высоте).
    """
    try:
        requests = []
        if SHEET_JOBS_BODY_ROW_HEIGHT_PX:
            end_row = max(2, SHEET_JOBS_BODY_ROW_HEIGHT_END_ROW)
            requests.append(
                {
                    "updateDimensionProperties": {
                        "range": {
                            "sheetId": ws.id,
                            "dimension": "ROWS",
                            "startIndex": 1,
                            "endIndex": end_row,
                        },
                        "properties": {"pixelSize": SHEET_JOBS_BODY_ROW_HEIGHT_PX},
                        "fields": "pixelSize",
                    }
                }
            )
        if requests:
            ws.spreadsheet.batch_update({"requests": requests})
    except Exception as e:
        print(f"  ⚠️  Не удалось применить вёрстку листа Jobs: {e}", flush=True)


def ensure_sheet_headers(ws):
    headers = ws.row_values(1)

    if not headers:
        ws.resize(cols=max(ws.col_count, len(SHEET_HEADERS)))
        for index, header in enumerate(SHEET_HEADERS, 1):
            ws.update_cell(1, index, header)
        return SHEET_HEADERS

    # Легаси: промпты не храним в таблице — только в prompt_snapshots/*.txt
    for legacy_col in ("Prompt file", "Prompt", "Файл промпта", "Промпт"):
        while legacy_col in headers:
            col_idx = headers.index(legacy_col) + 1
            ws.delete_columns(col_idx, col_idx)
            headers = ws.row_values(1)

    # Описания перенесены на лист JobDescriptions
    while "Description" in headers or "Описание" in headers:
        col_name = "Description" if "Description" in headers else "Описание"
        col_idx = headers.index(col_name) + 1
        ws.delete_columns(col_idx, col_idx)
        headers = ws.row_values(1)

    missing = [h for h in SHEET_HEADERS if h not in headers]
    need_cols = max(ws.col_count, len(headers) + len(missing), len(SHEET_HEADERS))
    ws.resize(cols=need_cols)

    for header in missing:
        headers.append(header)
        ws.update_cell(1, len(headers), header)

    return headers


def _header_index(headers: list[str], names: list[str]):
    for name in names:
        if name in headers:
            return headers.index(name)
    return None


def load_seen_job_keys(ws, headers):
    seen = set()
    values = ws.get_all_values()
    key_index = _header_index(headers, ["Key", "Ключ"])
    url_index = _header_index(headers, ["Link", "Ссылка"])

    for row in values[1:]:
        if key_index is not None and key_index < len(row) and row[key_index].strip():
            seen.add(row[key_index].strip())
        if url_index is not None and url_index < len(row) and row[url_index].strip():
            seen.add(normalize_url(row[url_index]))

    print(f"  📌 Already tracked in Sheets: {len(seen)} job keys/urls")
    return seen


def filter_new_jobs(jobs, seen_jobs):
    run_seen = set(seen_jobs)
    new_jobs = []
    for job in jobs:
        key = build_job_key(job)
        url = normalize_url(job.get("url", ""))
        if key in run_seen or (url and url in run_seen):
            continue

        run_seen.add(key)
        if url:
            run_seen.add(url)
        new_jobs.append(job)

    print(f"  🆕 New jobs to score: {len(new_jobs)}")
    return new_jobs


def _sheet_column_range_a1(ncols: int) -> str:
    """Диапазон колонок A…ZZ для append (без номера строки)."""
    end_cell = rowcol_to_a1(1, max(ncols, 1))
    col_letters = re.sub(r"\d+$", "", end_cell)
    return f"A:{col_letters}"


def append_sheet_row(ws, headers: list[str], row_values: list):
    """
    Append в конец данных. Явный table_range по колонкам A…N — чтобы не резало ширину
    строки; при этом НЕ вызываем get_all_values() (на JobDescriptions с длинным текстом
    это подвисало на минуты на каждую вакансию).
    """
    ncols = len(headers)
    if len(row_values) < ncols:
        row_values = list(row_values) + [""] * (ncols - len(row_values))
    elif len(row_values) > ncols:
        row_values = row_values[:ncols]

    table_range = _sheet_column_range_a1(ncols)
    ws.append_row(row_values, table_range=table_range)


def write_to_sheets(
    ws,
    headers,
    ws_desc,
    desc_headers,
    job,
    scoring,
    tg_message_id: str = "",
) -> tuple[str, str]:
    """
    Jobs + JobDescriptions. Ошибки на одном листе не отменяют запись на другом.
    Возвращает (ошибка_Jobs, ошибка_описаний) — пустые строки при успехе.
    """
    salary_min = int(job["salary_min"]) if job["salary_min"] else ""
    salary_max = int(job["salary_max"]) if job["salary_max"] else ""

    row_data = {
        "Key": build_job_key(job),
        "Date": datetime.now().strftime("%d.%m.%Y %H:%M"),
        "Score": scoring.get("score", 0),
        "Verdict": scoring.get("verdict", ""),
        "Role": job["title"],
        "Company": job["company"],
        "Location": job["location"],
        "Salary Min": salary_min,
        "Salary Max": salary_max,
        "Pros": " | ".join(scoring.get("pros", [])),
        "Cons": " | ".join(scoring.get("cons", [])),
        "Source": job["source"],
        "Link": job["url"],
        "TG msg id": tg_message_id or "",
    }

    jobs_err = ""
    desc_err = ""
    try:
        append_sheet_row(ws, headers, [row_data.get(header, "") for header in headers])
    except Exception as e:
        jobs_err = str(e)
        print(f"  ⚠️  Google Sheets (Jobs): {e}", flush=True)

    desc_row = {
        "Key": build_job_key(job),
        "Description": normalize_sheet_description_text(job.get("description") or ""),
    }
    try:
        append_sheet_row(
            ws_desc,
            desc_headers,
            [desc_row.get(header, "") for header in desc_headers],
        )
    except Exception as e:
        desc_err = str(e)
        print(f"  ⚠️  Google Sheets ({JOB_DESCRIPTIONS_SHEET_NAME}): {e}", flush=True)

    return jobs_err, desc_err


def append_pipeline_log_row(
    ws_log,
    log_headers,
    job,
    scoring,
    *,
    tg_message_id: str,
    telegram_status: str,
    sheets_jobs: str,
    sheets_desc: str,
    note: str,
) -> None:
    if ws_log is None or not log_headers:
        return
    row_data = {
        "Time": datetime.now().strftime("%d.%m.%Y %H:%M:%S"),
        "Key": build_job_key(job),
        "Source": job.get("source", ""),
        "Role": job.get("title", ""),
        "Company": job.get("company", ""),
        "Location": job.get("location", ""),
        "Score": scoring.get("score", ""),
        "Verdict": scoring.get("verdict", ""),
        "Link": job.get("url", ""),
        "TG msg id": tg_message_id or "",
        "Telegram": telegram_status,
        "Jobs sheet": sheets_jobs,
        "Descriptions sheet": sheets_desc,
        "Note": (note or "")[:2000],
    }
    try:
        append_sheet_row(
            ws_log,
            log_headers,
            [row_data.get(h, "") for h in log_headers],
        )
    except Exception as e:
        print(f"  ⚠️  PipelineLog: {e}", flush=True)


def _output_scored_job(
    ws,
    sheet_headers,
    ws_desc,
    desc_headers,
    ws_log,
    log_headers,
    job,
    scoring,
) -> str:
    """Telegram при скоре ≥ MIN_SCORE, Sheets, строка на листе PipelineLog."""
    score = int(scoring.get("score") or 0)
    tg_message_id = ""
    tg_status = ""
    tg_err = ""
    if score >= MIN_SCORE:
        tg_message_id, tg_err = send_telegram(job, scoring)
        tg_status = "OK" if tg_message_id else f"FAIL: {tg_err}"
        if tg_message_id:
            time.sleep(1)
    else:
        tg_status = f"SKIP (score <{MIN_SCORE})"

    jobs_e, desc_e = write_to_sheets(
        ws, sheet_headers, ws_desc, desc_headers, job, scoring, tg_message_id
    )
    notes = []
    if tg_err and not tg_message_id:
        notes.append(f"TG: {tg_err}")
    if jobs_e:
        notes.append(f"Jobs: {jobs_e}")
    if desc_e:
        notes.append(f"Descriptions: {desc_e}")
    append_pipeline_log_row(
        ws_log,
        log_headers,
        job,
        scoring,
        tg_message_id=tg_message_id,
        telegram_status=tg_status,
        sheets_jobs="OK" if not jobs_e else f"FAIL: {str(jobs_e)[:400]}",
        sheets_desc="OK" if not desc_e else f"FAIL: {str(desc_e)[:400]}",
        note="; ".join(notes)[:1900],
    )
    return tg_message_id


# ──────────────────────────────────────────
# MAIN
# ──────────────────────────────────────────


def _effective_pipeline_mode() -> str:
    if "--fetch" in sys.argv:
        return "fetch"
    if "--score" in sys.argv:
        return "score"
    raw = (os.getenv("PIPELINE_MODE") or "all").strip().lower()
    return raw if raw in ("fetch", "score", "all") else "all"


def _parse_job_published_dt(job: dict) -> datetime | None:
    raw = str(job.get("created") or "").strip()
    if not raw or raw.lower() in ("nan", "none"):
        return None

    # Частый случай: YYYY-MM-DD или ISO-строка от источника.
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", raw)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return datetime(y, mo, d)
        except ValueError:
            return None

    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        return None


def sort_jobs_by_published_desc(job_list: list[dict]) -> list[dict]:
    def _key(job: dict):
        dt = _parse_job_published_dt(job)
        return (dt is not None, dt or datetime.min, build_job_key(job))

    return sorted(job_list, key=_key, reverse=True)


def _upsert_fetched_jobs_store(job_list: list[dict]) -> None:
    """Локальная «база» фетчей: ключ вакансии -> последний снимок + first/last seen."""
    now = datetime.now().isoformat(timespec="seconds")
    store = {"updated_at": now, "jobs": {}}

    if FETCHED_JOBS_STORE_PATH.is_file():
        try:
            loaded = json.loads(FETCHED_JOBS_STORE_PATH.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and isinstance(loaded.get("jobs"), dict):
                store = loaded
                store["updated_at"] = now
        except (OSError, ValueError, TypeError):
            pass

    jobs_map = store.setdefault("jobs", {})
    added = 0
    touched = 0
    for job in job_list:
        key = build_job_key(job)
        prev = jobs_map.get(key) or {}
        if not prev:
            added += 1
        touched += 1

        record = {
            "key": key,
            "title": job.get("title", ""),
            "company": job.get("company", ""),
            "location": job.get("location", ""),
            "source": job.get("source", ""),
            "url": job.get("url", ""),
            "created": job.get("created", ""),
            "salary_min": job.get("salary_min"),
            "salary_max": job.get("salary_max"),
            "description_excerpt": str(job.get("description") or "")[:1200],
            "first_seen_at": prev.get("first_seen_at") or now,
            "last_seen_at": now,
        }
        jobs_map[key] = record

    FETCHED_JOBS_STORE_PATH.parent.mkdir(parents=True, exist_ok=True)
    FETCHED_JOBS_STORE_PATH.write_text(
        json.dumps(store, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    print(
        f"  🗄️  Fetch store updated: +{added} new, {touched} touched, "
        f"{len(jobs_map)} total → {FETCHED_JOBS_STORE_PATH.resolve()}",
        flush=True,
    )


def _save_pending_jobs(job_list: list) -> None:
    PENDING_JOBS_PATH.parent.mkdir(parents=True, exist_ok=True)
    sorted_jobs = sort_jobs_by_published_desc(list(job_list))
    payload = {
        "saved_at": datetime.now().isoformat(timespec="seconds"),
        "jobs": sorted_jobs,
    }
    PENDING_JOBS_PATH.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )


def _load_pending_jobs() -> tuple[list, str]:
    if not PENDING_JOBS_PATH.is_file():
        return [], ""
    data = json.loads(PENDING_JOBS_PATH.read_text(encoding="utf-8"))
    jobs = sort_jobs_by_published_desc(list(data.get("jobs") or []))
    return jobs, str(data.get("saved_at") or "")


def run_fetch_only():
    """Только сбор: источники → дедуп → язык → новые относительно Sheets → файл очереди (без Groq)."""
    print("\n🚀 Pipeline: FETCH only (no scoring)\n", flush=True)
    jobs = assemble_jobs()
    jobs = deduplicate(jobs)
    jobs = enrich_adzuna_jobs_from_public_pages(jobs)
    _upsert_fetched_jobs_store(jobs)
    jobs = sort_jobs_by_published_desc(jobs)
    jobs, _geo_removed = filter_geo_barcelona_or_remote(jobs)
    jobs, language_filtered_jobs = filter_language_mismatches(jobs)

    print("\n📊 Connecting to Google Sheets (dedup against existing keys)…", flush=True)
    ws, sheet_headers, _, _, _, _ = get_sheet()
    seen_jobs = load_seen_job_keys(ws, sheet_headers)
    new_jobs_full = filter_new_jobs(jobs, seen_jobs)
    _save_pending_jobs(new_jobs_full)

    print(
        f"\n✅ Fetch done. After geo + language filters: {len(jobs)} in pool, "
        f"new vs Sheets: {len(new_jobs_full)} → saved to\n   {PENDING_JOBS_PATH.resolve()}",
        flush=True,
    )
    print(
        "   Next: `python main.py --score` or PIPELINE_MODE=score",
        flush=True,
    )


def run_score_only():
    """Только скоринг: читает очередь из файла, пишет в Sheets/Telegram, обновляет очередь."""
    print("\n🚀 Pipeline: SCORE only (from queue file)\n", flush=True)
    pending, saved_at = _load_pending_jobs()
    if not pending:
        print(f"  ℹ️  Queue file missing or empty: {PENDING_JOBS_PATH.resolve()}", flush=True)
        print("     Run first: python main.py --fetch", flush=True)
        return
    print(f"  📂 Queue ({saved_at or '?'}): {len(pending)} jobs", flush=True)
    pending = sort_jobs_by_published_desc(pending)
    pending_before = len(pending)
    pending, _ = filter_geo_barcelona_or_remote(pending)
    geo_filtered_queue = pending_before - len(pending)
    _save_pending_jobs(pending)
    if not pending:
        print("  ℹ️  Queue empty after geo filter.", flush=True)
        return
    print(
        f"  🌍 After Barcelona / remote EU·UA filter: {len(pending)} jobs (removed {geo_filtered_queue})",
        flush=True,
    )

    print("\n📊 Connecting to Google Sheets...", flush=True)
    ws, sheet_headers, ws_desc, desc_headers, ws_log, log_headers = get_sheet()
    seen_jobs = load_seen_job_keys(ws, sheet_headers)
    new_jobs_full = filter_new_jobs(pending, seen_jobs)
    new_jobs = (
        new_jobs_full[:MAX_JOBS_TO_SCORE]
        if MAX_JOBS_TO_SCORE
        else new_jobs_full
    )
    if MAX_JOBS_TO_SCORE and len(new_jobs_full) > len(new_jobs):
        print(
            f"  🧪 MAX_JOBS_TO_SCORE={MAX_JOBS_TO_SCORE}: "
            f"scoring {len(new_jobs)} of {len(new_jobs_full)} in queue",
            flush=True,
        )

    print(f"\n🤖 Scoring {len(new_jobs)} jobs with Groq...\n", flush=True)
    sent_count = 0
    processed_count = 0
    failed_count = 0

    if not new_jobs:
        print("  ℹ️  No new jobs in queue (all already in sheet).", flush=True)

    for i, job in enumerate(new_jobs, 1):
        print(
            f"  [{i}/{len(new_jobs)}] {job['title']} @ {job['company']}",
            end=" ",
            flush=True,
        )
        try:
            scoring, _artifact_path = score_job(job)
        except GroqRateLimitError:
            failed_count += len(new_jobs) - i + 1
            print("→ stopped (Groq rate limit)", flush=True)
            break

        if scoring is None:
            failed_count += 1
            print("→ skip (scoring failed)", flush=True)
            time.sleep(GROQ_REQUEST_PAUSE_SECONDS)
            continue

        score = scoring.get("score", 0)
        print(f"→ {score}/10", flush=True)

        tg_message_id = _output_scored_job(
            ws, sheet_headers, ws_desc, desc_headers, ws_log, log_headers, job, scoring
        )
        if score >= MIN_SCORE and tg_message_id:
            sent_count += 1
        processed_count += 1
        time.sleep(GROQ_REQUEST_PAUSE_SECONDS)

    seen_after = load_seen_job_keys(ws, sheet_headers)
    remaining = filter_new_jobs(pending, seen_after)
    _save_pending_jobs(remaining)
    print(f"\n  💾 Queue updated: {len(remaining)} jobs left → {PENDING_JOBS_PATH.resolve()}", flush=True)

    send_telegram_header(
        pending_before,
        0,
        len(new_jobs_full),
        processed_count,
        failed_count,
        sent_count,
        score_run_cap=MAX_JOBS_TO_SCORE,
        geo_filtered_count=geo_filtered_queue,
    )
    print(
        f"\n✅ Score done. Processed: {processed_count}, failed/skipped: {failed_count}, Telegram: {sent_count}",
        flush=True,
    )
    print(
        f"  📋 Run log: sheet «{PIPELINE_LOG_SHEET_NAME}» — Telegram & Sheets status per job",
        flush=True,
    )
    print(
        f"📊 All results in Google Sheets: https://docs.google.com/spreadsheets/d/{SHEETS_ID}",
        flush=True,
    )


def main():
    mode = _effective_pipeline_mode()
    if mode == "fetch":
        run_fetch_only()
        return
    if mode == "score":
        run_score_only()
        return

    print(f"\n🚀 Starting {PIPELINE_DISPLAY_NAME}\n", flush=True)

    # Fetch
    jobs = assemble_jobs()
    jobs = deduplicate(jobs)
    jobs = enrich_adzuna_jobs_from_public_pages(jobs)
    _upsert_fetched_jobs_store(jobs)
    jobs = sort_jobs_by_published_desc(jobs)
    jobs, geo_removed_main = filter_geo_barcelona_or_remote(jobs)
    jobs, language_filtered_jobs = filter_language_mismatches(jobs)

    # Google Sheets
    print("\n📊 Connecting to Google Sheets...", flush=True)
    ws, sheet_headers, ws_desc, desc_headers, ws_log, log_headers = get_sheet()
    seen_jobs = load_seen_job_keys(ws, sheet_headers)
    new_jobs_full = filter_new_jobs(jobs, seen_jobs)
    new_jobs = (
        new_jobs_full[:MAX_JOBS_TO_SCORE]
        if MAX_JOBS_TO_SCORE
        else new_jobs_full
    )
    if MAX_JOBS_TO_SCORE and len(new_jobs_full) > len(new_jobs):
        print(
            f"  🧪 MAX_JOBS_TO_SCORE={MAX_JOBS_TO_SCORE}: "
            f"scoring {len(new_jobs)} of {len(new_jobs_full)} new jobs"
        )

    # Score & Output
    print(f"\n🤖 Scoring {len(new_jobs)} new jobs with Groq...\n", flush=True)
    sent_count = 0
    processed_count = 0
    failed_count = 0

    if not new_jobs:
        print(
            "  ℹ️  No new jobs to score (all already in sheet or list empty).",
            flush=True,
        )

    for i, job in enumerate(new_jobs, 1):
        print(
            f"  [{i}/{len(new_jobs)}] {job['title']} @ {job['company']}",
            end=" ",
            flush=True,
        )
        try:
            scoring, _artifact_path = score_job(job)
        except GroqRateLimitError:
            failed_count += len(new_jobs) - i + 1
            print("→ stopped (Groq rate limit)", flush=True)
            break

        if scoring is None:
            failed_count += 1
            print("→ skip (scoring failed)", flush=True)
            time.sleep(GROQ_REQUEST_PAUSE_SECONDS)
            continue

        score = scoring.get("score", 0)
        print(f"→ {score}/10", flush=True)

        tg_message_id = _output_scored_job(
            ws, sheet_headers, ws_desc, desc_headers, ws_log, log_headers, job, scoring
        )
        if score >= MIN_SCORE and tg_message_id:
            sent_count += 1
        processed_count += 1

        time.sleep(GROQ_REQUEST_PAUSE_SECONDS)

    # Итоговое сообщение в Telegram
    send_telegram_header(
        len(jobs) + len(language_filtered_jobs) + len(geo_removed_main),
        len(language_filtered_jobs),
        len(new_jobs_full),
        processed_count,
        failed_count,
        sent_count,
        score_run_cap=MAX_JOBS_TO_SCORE,
        geo_filtered_count=len(geo_removed_main),
    )

    print(
        f"\n✅ Done! Found: {len(jobs) + len(language_filtered_jobs) + len(geo_removed_main)}, "
        f"Geo-filtered: {len(geo_removed_main)}, "
        f"Language-filtered: {len(language_filtered_jobs)}, "
        f"New in queue: {len(new_jobs_full)}, Scored this run: {len(new_jobs)}, "
        f"Processed: {processed_count}, Failed/skipped: {failed_count}, Sent to Telegram: {sent_count}",
        flush=True,
    )
    print(
        f"  📋 Run log: sheet «{PIPELINE_LOG_SHEET_NAME}» — Telegram & Sheets status per job",
        flush=True,
    )
    print(
        f"📊 All results in Google Sheets: https://docs.google.com/spreadsheets/d/{SHEETS_ID}",
        flush=True,
    )


if __name__ == "__main__":
    main()
