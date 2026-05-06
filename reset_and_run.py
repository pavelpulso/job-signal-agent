#!/usr/bin/env python3
"""
Сброс: очистка листов Jobs, JobDescriptions и PipelineLog в Google Sheets (новый «чистый» поток, напр. только JobSpy), удаление сообщений бота в Telegram
(из лога + из очереди getUpdates + опционально sweep по message_id), затем запуск main.

Примеры:
  python reset_and_run.py --max-jobs 10
  python reset_and_run.py --max-jobs 5 --tg-sweep-from 120 --tg-sweep-depth 150
  # если в канале только посты бота подряд: sweep с последнего видимого id вниз
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

# main.py — конфиг и доступ к таблице (подтянет .env при импорте)
from main import (
    CREDS_FILE,
    JOB_DESCRIPTIONS_SHEET_NAME,
    PIPELINE_LOG_SHEET_NAME,
    SHEETS_ID,
    TELEGRAM_SENT_IDS_PATH,
    TG_BOT_TOKEN,
    TG_CHAT_ID,
    get_sheet,
)


def _clear_worksheet_data_rows(ws, title: str) -> int:
    values = ws.get_all_values()
    if len(values) <= 1:
        print(f"  📊 {title}: только заголовок (или пусто), строки данных не удаляем.")
        return 0
    last = len(values)
    ws.delete_rows(2, last)
    print(f"  📊 {title}: удалены строки данных 2–{last} ({last - 1} строк).")
    return last - 1


def clear_jobs_sheet():
    ws, _h, ws_desc, _h2, ws_log, _h3 = get_sheet()
    n = _clear_worksheet_data_rows(ws, "Jobs")
    n += _clear_worksheet_data_rows(ws_desc, JOB_DESCRIPTIONS_SHEET_NAME)
    n += _clear_worksheet_data_rows(ws_log, PIPELINE_LOG_SHEET_NAME)
    return n


def _delete_telegram_message(token: str, chat_id, message_id: int) -> bool:
    r = requests.post(
        f"https://api.telegram.org/bot{token}/deleteMessage",
        json={"chat_id": chat_id, "message_id": message_id},
        timeout=15,
    )
    try:
        return bool(r.json().get("ok"))
    except Exception:
        return False


def delete_logged_telegram_messages(token: str, target_chat_id) -> int:
    path = TELEGRAM_SENT_IDS_PATH
    if not path.is_file():
        print("  📱 Telegram: нет файла лога исходящих сообщений.")
        return 0
    target = str(target_chat_id).strip()
    deleted = 0
    lines = path.read_text(encoding="utf-8").strip().splitlines()
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        cid = obj.get("chat_id")
        mid = obj.get("message_id")
        if cid is None or mid is None:
            continue
        if str(cid).strip() != target:
            continue
        if _delete_telegram_message(token, cid, int(mid)):
            deleted += 1
        time.sleep(0.04)
    path.unlink(missing_ok=True)
    print(f"  📱 Telegram: по логу удалено сообщений: {deleted}.")
    return deleted


def delete_from_pending_updates(token: str, target_chat_id) -> int:
    """Удаляет сообщения, которые ещё висят в getUpdates (редко помогает для старых постов)."""
    target = str(target_chat_id).strip()
    deleted = 0
    offset = 0
    for _ in range(500):
        r = requests.get(
            f"https://api.telegram.org/bot{token}/getUpdates",
            params={"offset": offset, "limit": 100, "timeout": 0},
            timeout=25,
        )
        try:
            j = r.json()
        except Exception:
            break
        if not j.get("ok"):
            break
        updates = j.get("result") or []
        if not updates:
            break
        for upd in updates:
            offset = upd["update_id"] + 1
            msg = None
            for key in (
                "message",
                "channel_post",
                "edited_message",
                "edited_channel_post",
            ):
                if key in upd:
                    msg = upd[key]
                    break
            if not msg:
                continue
            cid = msg.get("chat", {}).get("id")
            mid = msg.get("message_id")
            if cid is None or mid is None:
                continue
            if str(cid).strip() != target:
                continue
            if _delete_telegram_message(token, cid, int(mid)):
                deleted += 1
            time.sleep(0.04)
        if len(updates) < 100:
            break
    if deleted:
        print(f"  📱 Telegram: из очереди getUpdates удалено сообщений: {deleted}.")
    return deleted


def sweep_delete_messages(
    token: str,
    chat_id,
    sweep_from: int,
    sweep_depth: int,
) -> int:
    """Пробует deleteMessage от sweep_from вниз (канал только с постами бота)."""
    deleted = 0
    end_mid = sweep_from - sweep_depth
    mid = sweep_from
    while mid > end_mid:
        if _delete_telegram_message(token, chat_id, mid):
            deleted += 1
        mid -= 1
        time.sleep(0.035)
    print(f"  📱 Telegram: sweep {sweep_from}…{end_mid + 1} — удалено (ok): {deleted}.")
    return deleted


def main_cli():
    load_dotenv()
    parser = argparse.ArgumentParser(description="Сброс Sheets + Telegram, затем main.py")
    parser.add_argument("--max-jobs", type=int, default=10, help="MAX_JOBS_TO_SCORE для прогона")
    parser.add_argument(
        "--tg-sweep-from",
        type=int,
        default=None,
        help="Верхний message_id в канале (из ссылки t.me/c/.../ID или из клиента)",
    )
    parser.add_argument(
        "--tg-sweep-depth",
        type=int,
        default=400,
        help="Сколько id вниз от --tg-sweep-from пробовать удалить",
    )
    args = parser.parse_args()

    if not SHEETS_ID or not Path(CREDS_FILE).is_file():
        print("❌ Нет GOOGLE_SHEETS_ID или файла учётных данных Sheets.", file=sys.stderr)
        sys.exit(1)

    print("\n🧹 Сброс состояния\n")
    tg_deleted = 0
    if TG_BOT_TOKEN and TG_CHAT_ID:
        tg_deleted += delete_logged_telegram_messages(TG_BOT_TOKEN, TG_CHAT_ID)
        tg_deleted += delete_from_pending_updates(TG_BOT_TOKEN, TG_CHAT_ID)
        sweep_from = args.tg_sweep_from
        if sweep_from is None:
            env_from = os.getenv("TG_PURGE_SWEEP_FROM", "").strip()
            if env_from.isdigit():
                sweep_from = int(env_from)
        if sweep_from is not None:
            depth = args.tg_sweep_depth
            env_depth = os.getenv("TG_PURGE_SWEEP_DEPTH", "").strip()
            if env_depth.isdigit():
                depth = int(env_depth)
            tg_deleted += sweep_delete_messages(
                TG_BOT_TOKEN, TG_CHAT_ID, sweep_from, depth
            )
        else:
            print(
                "  ℹ️  Bot API не отдаёт историю канала; без --tg-sweep-from старые посты "
                "остаются (удалены только сообщения из лога и из очереди getUpdates, если были).\n"
                "     Полный снос старых: вручную в Telegram или "
                "`python reset_and_run.py --max-jobs 10 --tg-sweep-from <id> --tg-sweep-depth 500` "
                "(id — из ссылки на сообщение в канале).",
            )
    else:
        print("  ⚠️  TG_BOT_TOKEN / TG_CHAT_ID не заданы — пропуск очистки Telegram.")

    clear_jobs_sheet()

    env = os.environ.copy()
    env["MAX_JOBS_TO_SCORE"] = str(max(1, args.max_jobs))

    print(f"\n🚀 Запуск main.py (MAX_JOBS_TO_SCORE={env['MAX_JOBS_TO_SCORE']})…\n")
    subprocess.run(
        [sys.executable, "-u", str(Path(__file__).resolve().parent / "main.py")],
        env=env,
        check=False,
    )


if __name__ == "__main__":
    main_cli()
