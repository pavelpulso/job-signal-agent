# 🔍 Job Hunter для Яны

По умолчанию вакансии берутся из **JobSpy** (LinkedIn, Indeed и др. — см. [JobSpy](https://github.com/speedyapply/JobSpy)).  
**Adzuna** и **Remotive** выключены, пока явно не включишь их в `.env` (`FETCH_ADZUNA=true`, `FETCH_REMOTIVE=true`).  
Дальше: скоринг через Groq, Telegram и Google Sheets — листы **`Jobs`**, **`JobDescriptions`** (полные описания) и **`PipelineLog`** (одна строка на вакансию: статусы Telegram и записи в таблицу, удобно для отладки).

---

## Быстрый старт

### 1. Установить зависимости
```bash
pip install -r requirements.txt
```

### 2. Заполнить конфиг
```bash
cp .env.example .env
# Открой .env и вставь ключи
```

Создай **`yana_profile.txt`** (или путь из `YANA_PROFILE_FILE` в `.env`) — текст профиля кандидата для Groq.  
Файл в **`.gitignore`**: не коммить в публичный GitHub вместе с `.env` и `google_creds.json`.

### 3. Ключи — где взять

#### JobSpy (основной источник)
1. `pip install -r requirements.txt` (нужен **Python ≥ 3.10**)
2. В `.env`: `JOBSPY_SITES=linkedin,indeed`, при необходимости `JOBSPY_LINKEDIN_FETCH_DESCRIPTION=true` (полные описания с LinkedIn, больше запросов)
3. Ответы `scrape_jobs` кешируются в `.cache/jobspy/` (**3 часа** по умолчанию, `JOBSPY_CACHE_TTL_SECONDS`)
4. Раздельный запуск: `python main.py --fetch` затем `python main.py --score` — очередь в `.cache/pending_jobs.json`

#### Adzuna (опционально, бесплатно)
1. Зайди на https://developer.adzuna.com/
2. Register → Create App
3. Скопируй `App ID` и `API Key` → вставь в .env

#### Groq
1. Зайди на https://console.groq.com/keys
2. Create API Key
3. В `.env`: один ключ — `GROQ_API_KEY=gsk_...` или несколько — `GROQ_API_KEYS=key1,key2,...` (порядок важен; при жёстком 429 переключается на следующий).
> У Groq щедрый бесплатный tier для разработки

Если скоринг падает или «молчит»: проверь лимиты в [консоли Groq](https://console.groq.com/keys),
увеличь `GROQ_HTTP_TIMEOUT`, при необходимости `GROQ_MAX_TOKENS`. Режим `GROQ_USE_JSON_OBJECT=false`
отключает строгий JSON-формат, если модель его не принимает.

Сообщения в Telegram идут в **HTML** с экранированием текста вакансии (устойчиво к символам `_ * [ ]` в заголовках; раньше Markdown на таких строках ломался).

#### Telegram Bot
1. Напиши @BotFather в Telegram → `/newbot`
2. Дай имя боту → получи токен → вставь в `TG_BOT_TOKEN`
3. Напиши своему боту любое сообщение
4. Открой в браузере:
   `https://api.telegram.org/bot<ТВОЙtoken>/getUpdates`
5. Найди `"chat":{"id": 123456789}` → вставь в `TG_CHAT_ID`

#### Google Sheets — сервисный аккаунт
1. Открой https://console.cloud.google.com/
2. Создай проект (или выбери существующий)
3. Включи APIs:
   - Google Sheets API
   - Google Drive API
4. IAM & Admin → Service Accounts → Create Service Account
5. Дай роль: Editor
6. Keys → Add Key → JSON → скачай файл
7. Переименуй в `google_creds.json`, положи рядом с `main.py`
8. Создай новую Google Таблицу
9. Поделись таблицей с email сервисного аккаунта 
   (он в google_creds.json как `client_email`)
   — права: Редактор
10. Из URL таблицы скопируй ID:
    `docs.google.com/spreadsheets/d/`**`ВОТ_ЭТО`**`/edit`
    → вставь в `GOOGLE_SHEETS_ID`

### 4. Запуск
```bash
python main.py
```

Если в терминале «тишина» долгое время: идёт сеть или Groq (до `GROQ_HTTP_TIMEOUT` сек на вакансию).
Надёжнее: `python -u main.py` или смотри `log.txt` при запуске из cron.

---

## Автозапуск по расписанию (cron)

Чтобы скрипт запускался каждое утро в 9:00:

```bash
crontab -e
```

Добавь строку:
```
0 9 * * 1-5 cd /path/to/yana_jobs && python main.py >> log.txt 2>&1
```

---

## Что получается в итоге

**Telegram** — только вакансии со скором ≥6/10:
```
🏆 Скор: 8/10 ⭐⭐⭐⭐⭐⭐⭐⭐··
━━━━━━━━━━━━━━━━━━━
Customer Success Manager
🏢 Roche Diagnostics
📍 Barcelona, Spain
💰 €35,000–42,000/год
🔗 Открыть вакансию

💬 Отличное совпадение — медтех, Барселона, farming-роль

  ✅ Medtech industry
  ✅ Barcelona location
  ❌ Требует испанский C1
```

**Google Sheets** — все новые вакансии с полным скорингом для анализа.
Таблица также используется как трекер: следующий запуск пропускает вакансии,
которые уже есть в листе `Jobs`, чтобы не тратить Groq и не слать дубли в Telegram.  
Лист **`PipelineLog`** (имя задаётся в `PIPELINE_LOG_SHEET_NAME`) создаётся автоматически и фиксирует по каждой обработанной строке, дошли ли до Telegram и до обоих листов данные.

**Кеш** — ответы API (если включены Adzuna/Remotive) в `.cache/job_api/`; очередь fetch→score в `.cache/pending_jobs.json`
на время `JOBS_API_CACHE_TTL_SECONDS` (по умолчанию 28800 сек = 8 ч). Повторный запуск
в этом окне не ходит в их API повторно. Отключить: `JOBS_API_CACHE_ENABLED=false`.

**Лимит скоринга за запуск** — `MAX_JOBS_TO_SCORE=10` в `.env` или в командной строке:
обработает только первые N новых вакансий (после языкового фильтра и трекера Sheets), удобно для тестов.

---

## Настройки

В `main.py` можно изменить:
- `MIN_SCORE = 6` — минимальный скор для Telegram
- Поисковые запросы в `SEARCH_QUERIES`
- Профиль кандидата в `YANA_PROFILE`
