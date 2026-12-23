import asyncio
import html
import json
import os
import re
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path

import requests
from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "leads.db"
load_dotenv(BASE_DIR / ".env")

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
REMINDER_MINUTES = int(os.getenv("REMINDER_MINUTES", "15"))
REMINDER_REPEAT_MINUTES = int(os.getenv("REMINDER_REPEAT_MINUTES", "60"))
STATUSES = {"Новая", "В работе", "Перезвонить", "Завершена", "Не подходит"}
STOP_BOT = threading.Event()
_HTTP_LOCAL = threading.local()
DELETE_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="telegram-delete")


def http_session():
    session = getattr(_HTTP_LOCAL, "session", None)
    if session is None:
        session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=8, pool_maxsize=8, max_retries=0)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        _HTTP_LOCAL.session = session
    return session
PENDING_STATUS = {}  # chat_id -> lead_id, awaiting a status text reply
PANEL_MESSAGE_IDS = {}  # chat_id -> current bot panel message_id
PANEL_IDS_PATH = BASE_DIR / "panel_message_ids.json"
CHAT_MESSAGES_PATH = BASE_DIR / "chat_message_ids.json"
CHAT_MESSAGE_IDS = {}


def load_chat_message_ids():
    try:
        data = json.loads(CHAT_MESSAGES_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return {
                str(chat_id): [int(message_id) for message_id in message_ids]
                for chat_id, message_ids in data.items()
                if isinstance(message_ids, list)
            }
    except (OSError, ValueError, TypeError):
        pass
    return {}


def save_chat_message_ids():
    try:
        CHAT_MESSAGES_PATH.write_text(
            json.dumps(CHAT_MESSAGE_IDS, ensure_ascii=False),
            encoding="utf-8",
        )
    except OSError as exc:
        print(f"Chat message ID save error: {exc}")


def remember_chat_message(chat_id, message_id):
    if message_id is None:
        return
    key = str(chat_id)
    ids = CHAT_MESSAGE_IDS.setdefault(key, [])
    message_id = int(message_id)
    if message_id not in ids:
        ids.append(message_id)
        save_chat_message_ids()


def clear_previous_chat_messages(chat_id, keep_message_id):
    """Delete previously tracked messages in the private manager chat."""
    key = str(chat_id)
    previous_ids = list(CHAT_MESSAGE_IDS.get(key, []))
    legacy_panel_id = PANEL_MESSAGE_IDS.get(key)
    if legacy_panel_id is not None and int(legacy_panel_id) not in previous_ids:
        previous_ids.append(int(legacy_panel_id))

    ids_to_delete = [
        int(message_id) for message_id in previous_ids
        if int(message_id) != int(keep_message_id)
    ]
    if ids_to_delete:
        list(DELETE_EXECUTOR.map(
            lambda message_id: delete_chat_message(chat_id, message_id),
            ids_to_delete,
        ))
    CHAT_MESSAGE_IDS[key] = [int(keep_message_id)]
    PANEL_MESSAGE_IDS[key] = int(keep_message_id)
    save_chat_message_ids()
    save_panel_message_ids()


CHAT_MESSAGE_IDS.update(load_chat_message_ids())


def load_panel_message_ids():
    try:
        data = json.loads(PANEL_IDS_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return {str(k): int(v) for k, v in data.items()}
    except (OSError, ValueError, TypeError):
        pass
    return {}


def save_panel_message_ids():
    try:
        PANEL_IDS_PATH.write_text(
            json.dumps(PANEL_MESSAGE_IDS, ensure_ascii=False),
            encoding="utf-8",
        )
    except OSError as exc:
        print(f"Panel ID save error: {exc}")


PANEL_MESSAGE_IDS.update(load_panel_message_ids())


def db_connect():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with db_connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS leads (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                personal_number TEXT,
                name TEXT NOT NULL, phone TEXT NOT NULL, service TEXT NOT NULL,
                comment TEXT DEFAULT '', source TEXT DEFAULT 'Демо-форма',
                status TEXT NOT NULL DEFAULT 'Новая', created_at TEXT NOT NULL,
                last_reminded_at TEXT
            )
        """)
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(leads)").fetchall()}
        if "personal_number" not in columns:
            conn.execute("ALTER TABLE leads ADD COLUMN personal_number TEXT")
        if "is_unread" not in columns:
            conn.execute(
                "ALTER TABLE leads ADD COLUMN is_unread INTEGER NOT NULL DEFAULT 0"
            )
        conn.commit()


def send_to_chat(chat_id, text, reply_markup=None):
    if not BOT_TOKEN:
        return False
    try:
        payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        r = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json=payload,
            timeout=15,
        )
        r.raise_for_status()
        result = r.json()
        if result.get("ok"):
            remember_chat_message(chat_id, result.get("result", {}).get("message_id"))
        return bool(result.get("ok"))
    except requests.RequestException as exc:
        print(f"Telegram send error: {exc}")
        return False



def delete_chat_message(chat_id, message_id):
    """Delete the user's temporary message after a reply-keyboard button tap."""
    if not BOT_TOKEN:
        return False
    try:
        response = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/deleteMessage",
            json={"chat_id": chat_id, "message_id": message_id},
            timeout=10,
        )
        response.raise_for_status()
        return bool(response.json().get("ok"))
    except requests.RequestException as exc:
        print(f"Telegram delete message error: {exc}")
        return False



def refresh_bottom_keyboard(chat_id):
    """Update Telegram's chat-level reply keyboard and immediately delete the carrier message."""
    if not BOT_TOKEN:
        return False
    try:
        response = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": "\u2063",
                "reply_markup": main_menu_keyboard(),
            },
            timeout=10,
        )
        response.raise_for_status()
        payload = response.json()
        if payload.get("ok"):
            carrier_id = payload.get("result", {}).get("message_id")
            if carrier_id:
                delete_chat_message(chat_id, carrier_id)
            return True
        print(f"Telegram keyboard refresh failed: {payload.get('description', payload)}")
    except requests.RequestException as exc:
        print(f"Telegram keyboard refresh error: {exc}")
    return False


def edit_chat_message(chat_id, message_id, text, reply_markup=None):
    if not BOT_TOKEN:
        return False
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
        "parse_mode": "HTML",
    }
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    try:
        response = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
            json=payload,
            timeout=15,
        )
        try:
            result = response.json()
        except ValueError:
            result = {}

        if result.get("ok"):
            return True

        description = str(result.get("description", ""))
        if "message is not modified" in description.lower():
            return True

        print(
            "Telegram edit message error "
            f"(HTTP {response.status_code}): {description or response.text}"
        )
        return False
    except requests.RequestException as exc:
        print(f"Telegram edit message error: {exc}")
        return False


def edit_message_markup(chat_id, message_id, reply_markup):
    try:
        response = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageReplyMarkup",
            json={
                "chat_id": chat_id,
                "message_id": message_id,
                "reply_markup": reply_markup,
            },
            timeout=15,
        )
        response.raise_for_status()
        return bool(response.json().get("ok"))
    except requests.RequestException as exc:
        print(f"Telegram edit markup error: {exc}")
        return False


def main_menu_keyboard():
    return {
        "keyboard": [[{"text": "📋 Заявки"}]],
        "resize_keyboard": True,
        "is_persistent": True,
        "input_field_placeholder": "Выберите действие",
    }


def manager_keyboard(mode="list", leads=None, lead_id=None):
    rows = []
    if mode == "list":
        for number, _lead in enumerate(leads or [], start=1):
            rows.append([{"text": f"Открыть №{number}"}])
        rows.append([{"text": "🔄 Обновить список"}])
    elif mode == "detail":
        rows.extend([
            [{"text": "📞 Связь"}, {"text": "✏️ Изменить статус"}],
            [{"text": "⬅️ Назад к заявкам"}],
        ])
    elif mode == "contact":
        rows.extend([
            [{"text": "⬅️ Назад к заявке"}],
            [{"text": "⬅️ Назад к заявкам"}],
        ])
    elif mode == "status":
        current_status = None
        if lead_id is not None:
            lead = get_lead(lead_id)
            current_status = lead["status"] if lead else None
        for status in ("В работе", "Перезвонить", "Завершена", "Не подходит"):
            if status != current_status:
                rows.append([{"text": status}])
        rows.append([{"text": "⬅️ Назад к заявке"}])

    return {
        "keyboard": rows or [[{"text": "📋 Заявки"}]],
        "resize_keyboard": True,
        "is_persistent": True,
        "input_field_placeholder": "Выберите действие",
    }


def lead_actions_keyboard(lead_id):
    return {
        "inline_keyboard": [[
            {"text": f"Заявка №{lead_id} — Открыть", "callback_data": f"open:{lead_id}"},
        ]]
    }


def lead_detail_keyboard(lead_id):
    return {
        "inline_keyboard": [
            [
                {"text": "📞 Связь", "callback_data": f"call:{lead_id}"},
                {"text": "✏️ Изменить статус", "callback_data": f"choose_status:{lead_id}"},
            ],
            [{"text": "⬅️ Назад к заявкам", "callback_data": "back:list"}],
        ]
    }


def send_contact_to_chat(chat_id, lead):
    if not BOT_TOKEN:
        return False
    phone = re.sub(r"[^0-9+]", "", lead["phone"])
    try:
        response = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendContact",
            json={
                "chat_id": chat_id,
                "phone_number": phone or lead["phone"],
                "first_name": lead["name"][:64] or "Клиент",
                "last_name": f"Заявка №{lead['id']}",
            },
            timeout=15,
        )
        response.raise_for_status()
        payload = response.json()
        if not payload.get("ok"):
            return False

        message_id = payload.get("result", {}).get("message_id")
        if message_id:
            edit_message_markup(
                chat_id,
                message_id,
                {
                    "inline_keyboard": [[
                        {
                            "text": "🗑 Удалить контакт",
                            "callback_data": f"delete_contact:{message_id}",
                        }
                    ]]
                },
            )
        return True
    except requests.RequestException as exc:
        print(f"Telegram contact error: {exc}")
        send_to_chat(
            chat_id,
            f"Не удалось отправить контакт. Телефон клиента: "
            f"<code>{html.escape(lead['phone'])}</code>",
        )
        return False


def get_lead(lead_id):
    with db_connect() as conn:
        return conn.execute("SELECT * FROM leads WHERE id=?", (int(lead_id),)).fetchone()


def get_active_leads():
    with db_connect() as conn:
        return conn.execute("""
            SELECT * FROM leads
            WHERE status NOT IN ('Завершена', 'Не подходит')
            ORDER BY id ASC
        """).fetchall()


def get_active_lead_by_number(number):
    """Resolve visible queue number to the permanent database ID."""
    rows = get_active_leads()
    return rows[number - 1] if 1 <= number <= len(rows) else None


def get_active_display_number(lead_id):
    """Compact 1-based number among active leads, calculated by SQLite."""
    with db_connect() as conn:
        row = conn.execute(
            """
            SELECT COUNT(*) AS position
            FROM leads
            WHERE status NOT IN ('Завершена', 'Не подходит') AND id <= ?
            """,
            (int(lead_id),),
        ).fetchone()
    return int(row["position"]) if row else int(lead_id)


def build_leads_list_view():
    rows = get_active_leads()

    if not rows:
        text = (
            "📋 <b>АКТИВНЫЕ ЗАЯВКИ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "✨ Пока нет активных заявок.\n"
            "Новые обращения появятся здесь автоматически."
        )
        return text, manager_keyboard("list", [])

    lines = [
        f"📋 <b>АКТИВНЫЕ ЗАЯВКИ</b>  <code>{len(rows)}</code>",
        "━━━━━━━━━━━━━━━━━━━━",
        "",
    ]
    for number, lead in enumerate(rows, start=1):
        is_new = bool(lead["is_unread"] and lead["status"] == "Новая")
        new_mark = "  <b>🆕 НОВАЯ!</b>" if is_new else ""
        lines.extend([
            f"<b>#{number} · {html.escape(lead['name'])}</b>{new_mark}",
            f"🛠 {html.escape(lead['service'])}",
            f"🕒 {format_created_at(lead['created_at'])}",
            f"📍 {html.escape(lead['status'])}",
            "",
        ])

    text = "\n".join(lines).rstrip()
    if len(text) > 3900:
        text = text[:3850] + "\n\n<i>Список сокращён.</i>"
    return text, manager_keyboard("list", rows)


def send_manager_view(chat_id, text, keyboard=None):
    """Send the new panel, then remove all previously tracked chat messages."""
    if not BOT_TOKEN:
        print("Telegram bot token is empty; manager panel was not sent.")
        return False

    key = str(chat_id)
    reply_markup = keyboard or main_menu_keyboard()
    try:
        response = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": text,
                "parse_mode": "HTML",
                "reply_markup": reply_markup,
            },
            timeout=15,
        )
        try:
            result = response.json()
        except ValueError:
            result = {}

        if not response.ok or not result.get("ok"):
            print(
                "Telegram manager panel send failed "
                f"(HTTP {response.status_code}): "
                f"{result.get('description', response.text)}"
            )
            return False

        new_message_id = int(result["result"]["message_id"])
        remember_chat_message(chat_id, new_message_id)
        clear_previous_chat_messages(chat_id, new_message_id)
        return True
    except requests.RequestException as exc:
        print(f"Telegram manager view error: {exc}")
        return False


def set_manager_keyboard(chat_id, keyboard):
    """Change the bottom keyboard without touching the previous bot panel."""
    if not BOT_TOKEN:
        return False
    try:
        response = http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": "\\u2063",
                "reply_markup": keyboard,
            },
            timeout=10,
        )
        response.raise_for_status()
        payload = response.json()
        if payload.get("ok"):
            carrier_id = payload.get("result", {}).get("message_id")
            if carrier_id:
                delete_chat_message(chat_id, carrier_id)
            return True
        print(f"Telegram keyboard update failed: {payload.get('description', payload)}")
    except requests.RequestException as exc:
        print(f"Telegram keyboard update error: {exc}")
    return False


def send_leads_list(chat_id, message_id=None):
    text, keyboard = build_leads_list_view()
    send_manager_view(chat_id, text, keyboard)


def send_telegram(text, reply_markup=None):
    if not BOT_TOKEN or not CHAT_ID:
        print("Telegram не настроен: проверь .env")
        return False
    return send_to_chat(CHAT_ID, text, reply_markup=reply_markup or main_menu_keyboard())


def normalize_phone(phone):
    digits = re.sub(r"\D", "", phone or "")
    # Convert the common Russian domestic prefix 8 to international 7.
    if len(digits) == 11 and digits.startswith("8"):
        digits = "7" + digits[1:]
    return digits


def format_lead(lead):
    phone_digits = normalize_phone(lead["phone"])
    personal_number = phone_digits[-6:] if len(phone_digits) >= 6 else "—"
    comment = html.escape(lead["comment"] or "—")
    phone_compact = normalize_phone(lead["phone"])
    return (
        f"📥 <b>ЗАЯВКА №{get_active_display_number(lead['id'])}</b>  <code>#{personal_number}</code>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🕒 <b>Создана:</b> {format_created_at(lead['created_at'])}\n"
        f"👤 <b>Клиент:</b> {html.escape(lead['name'])}\n"
        f"📞 <b>Телефон:</b> <code>+{phone_compact}</code>\n"
        f"🛠 <b>Услуга:</b> {html.escape(lead['service'])}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"💬 <b>Комментарий</b>\n{comment}\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"📌 <b>Статус:</b> {html.escape(lead['status'])}\n"
        f"🌐 <b>Источник:</b> {html.escape(lead['source'])}"
    )


def status_keyboard(lead_id):
    return manager_keyboard("status", lead_id=lead_id)


def update_lead_status(chat_id, lead_id, status, message_id=None):
    if status not in STATUSES:
        return False
    with db_connect() as conn:
        existing = conn.execute(
            "SELECT status FROM leads WHERE id=?",
            (int(lead_id),),
        ).fetchone()
        if not existing or existing["status"] == status:
            return False
        cur = conn.execute(
            "UPDATE leads SET status=? WHERE id=?",
            (status, int(lead_id)),
        )
        conn.commit()
    if cur.rowcount:
        PENDING_STATUS.pop(str(chat_id), None)
        if message_id is not None:
            lead = get_lead(lead_id)
            edit_chat_message(
                chat_id,
                message_id,
                format_lead(lead),
                lead_detail_keyboard(lead_id),
            )
        return True
    return False


SELECTED_LEADS = {}


def get_selected_lead_id(chat_id):
    return SELECTED_LEADS.get(str(chat_id))


def handle_status_text(chat_id, text):
    lead_id = PENDING_STATUS.get(str(chat_id))
    if lead_id is None:
        return False
    status = text.strip()
    if status not in STATUSES:
        send_to_chat(
            chat_id,
            "Не распознал статус. Отправь одно из значений: "
            + ", ".join(sorted(STATUSES))
            + ". Либо выбери кнопку выше.",
        )
        return True
    update_lead_status(chat_id, lead_id, status)
    return True


def answer_callback(callback_id, text="Готово"):
    if not callback_id:
        return
    try:
        http_session().post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": callback_id, "text": text},
            timeout=10,
        )
    except requests.RequestException as exc:
        print(f"Telegram callback error: {exc}")


def handle_callback_query(callback):
    callback_id = callback.get("id")
    data = callback.get("data", "")
    message = callback.get("message") or {}
    chat_id = (message.get("chat") or {}).get("id")

    if data.startswith("open:") and chat_id is not None:
        try:
            lead_id = int(data.split(":", 1)[1])
        except (ValueError, IndexError):
            answer_callback(callback_id, "Не удалось открыть заявку.")
            return
        lead = get_lead(lead_id)
        if lead and lead["status"] not in {"Завершена", "Не подходит"}:
            SELECTED_LEADS[str(chat_id)] = lead_id
            with db_connect() as conn:
                conn.execute("UPDATE leads SET is_unread=0 WHERE id=?", (lead_id,))
                conn.commit()
            answer_callback(callback_id)
            lead = get_lead(lead_id)
            send_manager_view(
                chat_id,
                format_lead(lead),
                manager_keyboard("detail", lead_id=lead_id),
            )
        else:
            answer_callback(callback_id, "Заявка уже закрыта.")
            send_leads_list(chat_id)
        return

    if data.startswith("back:lead:") and chat_id is not None:
        try:
            lead_id = int(data.rsplit(":", 1)[1])
        except ValueError:
            answer_callback(callback_id, "Не удалось открыть заявку.")
            return
        lead = get_lead(lead_id)
        if lead and lead["status"] not in {"Завершена", "Не подходит"}:
            SELECTED_LEADS[str(chat_id)] = lead_id
            answer_callback(callback_id)
            send_manager_view(
                chat_id,
                format_lead(lead),
                manager_keyboard("detail", lead_id=lead_id),
            )
        else:
            answer_callback(callback_id, "Заявка уже закрыта.")
            send_leads_list(chat_id)
        return

    answer_callback(callback_id, "Кнопка больше неактуальна.")


def handle_command(chat_id, text):
    # Разрешаем команды только чату, заданному в .env.
    if str(chat_id) != CHAT_ID:
        send_to_chat(chat_id, "⛔ Управление этим ботом не разрешено.")
        return

    # Поддерживаем слитные команды /lead2 и /status2.
    raw = text.strip()
    if not raw.startswith("/"):
        send_to_chat(chat_id, "Команда должна начинаться с /. Напиши /help.")
        return

    command_text = raw[1:].strip()
    if not command_text:
        send_to_chat(chat_id, "Пустая команда. Напиши /help.")
        return

    # Сначала разбираем команды, где аргумент приклеен к имени.
    compact_lead = re.fullmatch(r"lead(\d+)(?:@\w+)?", command_text, re.IGNORECASE)
    compact_status = re.fullmatch(r"status(\d+)(?:@\w+)?", command_text, re.IGNORECASE)

    if compact_lead:
        command = "/lead"
        args = compact_lead.group(1)
    elif compact_status:
        command = "/status"
        args = compact_status.group(1)
    else:
        parts = command_text.split(maxsplit=1)
        command = "/" + parts[0].split("@")[0].lower()
        args = parts[1].strip() if len(parts) > 1 else ""

    if command in ("/start", "/help"):
        send_leads_list(chat_id)
        return

    if command == "/leads":
        send_leads_list(chat_id)
        return

    if command == "/lead":
        if not args.isdigit():
            send_to_chat(chat_id, "Формат: <code>/lead2</code> или <code>/lead 2</code>")
            return
        with db_connect() as conn:
            row = conn.execute("SELECT * FROM leads WHERE id=?", (int(args),)).fetchone()
        if row:
            SELECTED_LEADS[str(chat_id)] = int(args)
            send_manager_view(
                chat_id,
                format_lead(row),
                manager_keyboard("detail", lead_id=args),
            )
        else:
            send_manager_view(
                chat_id, "Заявка не найдена.", manager_keyboard("list", []),
            )
        return

    if command == "/status":
        if not args.isdigit():
            send_to_chat(chat_id, "Формат: <code>/status2</code>")
            return
        lead_id = int(args)
        with db_connect() as conn:
            lead = conn.execute("SELECT id FROM leads WHERE id=?", (lead_id,)).fetchone()
        if not lead:
            send_to_chat(chat_id, "Заявка не найдена.")
            return
        SELECTED_LEADS[str(chat_id)] = lead_id
        lead = get_lead(lead_id)
        if lead:
            send_manager_view(chat_id, format_lead(lead), status_keyboard(lead_id))
        return

    send_to_chat(chat_id, "Неизвестная команда. Напиши /help.")


def telegram_polling():
    offset = None
    print("Telegram command polling started.")
    while not STOP_BOT.is_set():
        try:
            params = {"timeout": 25}
            if offset is not None:
                params["offset"] = offset
            response = http_session().get(
                f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
                params=params,
                timeout=35,
            )
            response.raise_for_status()

            for update in response.json().get("result", []):
                offset = update["update_id"] + 1
                callback = update.get("callback_query")
                if callback:
                    handle_callback_query(callback)
                    continue

                msg = update.get("message", {})
                message_text = (msg.get("text") or "").strip()
                if not message_text:
                    continue

                chat_id = msg["chat"]["id"]
                if str(chat_id) != CHAT_ID:
                    if message_text.startswith("/"):
                        handle_command(chat_id, message_text)
                    continue

                # Сохраняем ID входящего сообщения: после ответа бота оно
                # будет удалено вместе с предыдущими сообщениями панели.
                remember_chat_message(chat_id, msg.get("message_id"))
                is_open_button = bool(re.fullmatch(r"Открыть №\d+", message_text))

                if message_text in ("📋 Заявки", "Заявки"):
                    # Only show the list of lead buttons at the bottom.
                    # The previous bot message is intentionally left untouched.
                    send_leads_list(chat_id)

                elif is_open_button:
                    visible_number = int(re.search(r"(\d+)$", message_text).group(1))
                    lead = get_active_lead_by_number(visible_number)
                    if lead:
                        lead_id = int(lead["id"])
                        SELECTED_LEADS[str(chat_id)] = lead_id
                        with db_connect() as conn:
                            conn.execute(
                                "UPDATE leads SET is_unread=0 WHERE id=?",
                                (lead_id,),
                            )
                            conn.commit()
                        lead = get_lead(lead_id)
                        send_manager_view(
                            chat_id,
                            format_lead(lead),
                            manager_keyboard("detail", lead_id=lead_id),
                        )
                    else:
                        send_manager_view(
                            chat_id,
                            "Заявка не найдена.",
                            main_menu_keyboard(),
                        )

                elif message_text == "🔄 Обновить список":
                    send_leads_list(chat_id)

                elif message_text == "⬅️ Назад к заявкам":
                    send_leads_list(chat_id)

                elif message_text == "📞 Связь":
                    selected = get_selected_lead_id(chat_id)
                    if selected:
                        lead = get_lead(selected)
                        if lead:
                            phone_digits = normalize_phone(lead["phone"])
                            contact_text = (
                                f"📞 <b>СВЯЗЬ С КЛИЕНТОМ · ЗАЯВКА №{get_active_display_number(lead['id'])}</b>\n"
                                "━━━━━━━━━━━━━━━━━━━━\n"
                                f"👤 <b>{html.escape(lead['name'])}</b>\n"
                                f"📱 <code>+{phone_digits}</code>\n\n"
                                "Выбери, где открыть переписку:"
                            )
                            contact_keyboard = {
                                "inline_keyboard": [
                                    [{"text": "💬 Написать в WhatsApp", "url": f"https://wa.me/{phone_digits}"}],
                                    [{"text": "✈️ Написать в Telegram", "url": f"https://t.me/+{phone_digits}"}],
                                    [{"text": "⬅️ Назад к заявке", "callback_data": f"back:lead:{selected}"}],
                                ]
                            }
                            send_manager_view(chat_id, contact_text, contact_keyboard)

                elif message_text == "⬅️ Назад к заявке":
                    selected = get_selected_lead_id(chat_id)
                    if selected:
                        lead = get_lead(selected)
                        if lead:
                            send_manager_view(
                                chat_id,
                                format_lead(lead),
                                manager_keyboard("detail", lead_id=selected),
                            )

                elif message_text == "✏️ Изменить статус":
                    selected = get_selected_lead_id(chat_id)
                    if selected:
                        lead = get_lead(selected)
                        if lead:
                            send_manager_view(
                                chat_id,
                                format_lead(lead),
                                status_keyboard(selected),
                            )

                elif message_text in STATUSES:
                    selected = get_selected_lead_id(chat_id)
                    if selected:
                        if update_lead_status(chat_id, selected, message_text):
                            if message_text in {"Завершена", "Не подходит"}:
                                SELECTED_LEADS.pop(str(chat_id), None)
                                send_leads_list(chat_id)
                            else:
                                lead = get_lead(selected)
                                if lead:
                                    send_manager_view(
                                        chat_id,
                                        format_lead(lead),
                                        manager_keyboard("detail", lead_id=selected),
                                    )

                elif message_text.startswith("/"):
                    if message_text.split("@")[0].lower() in ("/start", "/help", "/leads"):
                        send_leads_list(chat_id)
                    else:
                        handle_command(chat_id, message_text)

        except requests.RequestException as exc:
            print(f"Telegram polling error: {exc}")
            time.sleep(5)
        except Exception as exc:
            print(f"Telegram command error: {exc}")
            time.sleep(2)


async def reminder_loop():
    while True:
        try:
            now = datetime.now()
            cutoff = (now - timedelta(minutes=REMINDER_MINUTES)).isoformat(timespec="seconds")
            repeat_cutoff = (now - timedelta(minutes=REMINDER_REPEAT_MINUTES)).isoformat(timespec="seconds")
            with db_connect() as conn:
                rows = conn.execute("""
                    SELECT * FROM leads
                    WHERE status IN ('Новая', 'В работе', 'Перезвонить')
                    AND created_at <= ?
                    AND (last_reminded_at IS NULL OR last_reminded_at <= ?)
                """, (cutoff, repeat_cutoff)).fetchall()
                for lead in rows:
                    msg = (
                        f"⏰ <b>Напоминание по заявке №{lead['id']}</b>\n"
                        f"Клиент: {html.escape(lead['name'])}\n"
                        f"Телефон: {html.escape(lead['phone'])}\n"
                        f"Статус: {html.escape(lead['status'])}"
                    )
                    if send_telegram(msg, reply_markup=lead_actions_keyboard(lead["id"])):
                        conn.execute("UPDATE leads SET last_reminded_at=? WHERE id=?",
                                     (now.isoformat(timespec="seconds"), lead["id"]))
                conn.commit()
        except Exception as exc:
            print(f"Reminder error: {exc}")
        await asyncio.sleep(60)


@asynccontextmanager
async def lifespan(app):
    init_db()
    STOP_BOT.clear()
    if BOT_TOKEN and CHAT_ID:
        threading.Thread(target=telegram_polling, daemon=True).start()
    task = asyncio.create_task(reminder_loop())
    yield
    task.cancel()
    STOP_BOT.set()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="Lead Manager Demo", version="0.2.0", lifespan=lifespan)


def normalize_russian_phone(value: str) -> str:
    digits = re.sub(r"\D", "", value)
    if len(digits) != 11 or digits[0] not in ("7", "8"):
        raise HTTPException(
            status_code=422,
            detail="Ошибка: Некорректный номер телефона: укажите 11 цифр, начиная с +7",
        )
    return digits


def format_created_at(value: str) -> str:
    try:
        return datetime.fromisoformat(value).strftime("%d.%m.%Y %H:%M")
    except (TypeError, ValueError):
        return value or "не указано"


class LeadCreate(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    phone: str = Field(min_length=5, max_length=40)
    service: str = Field(min_length=2, max_length=120)
    comment: str = Field(default="", max_length=1000)


class StatusUpdate(BaseModel):
    status: str


@app.get("/")
def index():
    return FileResponse(BASE_DIR / "static" / "index.html")


@app.get("/health")
def health():
    return {
        "status": "ok",
        "telegram_configured": bool(BOT_TOKEN and CHAT_ID),
        "telegram_commands_enabled": bool(BOT_TOKEN and CHAT_ID),
    }


def send_new_lead_alert(lead_id, name, phone_digits, service, created_at):
    active_number = get_active_display_number(lead_id)
    alert_text = (
        "🚨 <b>НОВАЯ ЗАЯВКА!</b>\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"📥 <b>Заявка №{active_number}</b>\n"
        f"👤 <b>Клиент:</b> {html.escape(name)}\n"
        f"📱 <b>Телефон:</b> <code>+{phone_digits}</code>\n"
        f"🛠 <b>Услуга:</b> {html.escape(service)}\n"
        f"🕒 <b>Время:</b> {format_created_at(created_at)}\n\n"
        "Открой заявку, чтобы посмотреть подробности."
    )
    alert_keyboard = {
        "inline_keyboard": [[
            {"text": f"📂 Открыть заявку №{active_number}", "callback_data": f"open:{lead_id}"}
        ]]
    }
    send_telegram(alert_text, reply_markup=alert_keyboard)


@app.post("/api/leads")
def create_lead(payload: LeadCreate, background_tasks: BackgroundTasks):
    created_at = datetime.now().isoformat(timespec="seconds")
    phone_digits = normalize_russian_phone(payload.phone)
    formatted_phone = f"+7 ({phone_digits[1:4]}) {phone_digits[4:7]}-{phone_digits[7:9]}-{phone_digits[9:11]}"
    personal_number = phone_digits[-6:]
    with db_connect() as conn:
        cur = conn.execute("""
            INSERT INTO leads (personal_number, is_unread, name, phone, service, comment, created_at)
            VALUES (?, 1, ?, ?, ?, ?, ?)
        """, (personal_number, payload.name.strip(), formatted_phone,
              payload.service.strip(), payload.comment.strip(), created_at))
        lead_id = cur.lastrowid
        conn.commit()

    if BOT_TOKEN and CHAT_ID:
        background_tasks.add_task(
            send_new_lead_alert,
            lead_id,
            payload.name.strip(),
            phone_digits,
            payload.service.strip(),
            created_at,
        )
    return {"ok": True, "id": lead_id}


@app.get("/api/leads")
def list_leads():
    # В основном API-списке также показываем только активные заявки.
    with db_connect() as conn:
        rows = conn.execute("""
            SELECT * FROM leads
            WHERE status NOT IN ('Завершена', 'Не подходит')
            ORDER BY id ASC
            LIMIT 500
        """).fetchall()
    # Permanent database ID stays unchanged; display_number is the compact
    # queue position shared with the Telegram panel.
    return [
        {**dict(row), "display_number": position}
        for position, row in enumerate(rows, start=1)
    ]


@app.patch("/api/leads/{lead_id}/status")
def update_status(lead_id: int, payload: StatusUpdate):
    if payload.status not in STATUSES:
        raise HTTPException(status_code=400, detail="Недопустимый статус")
    with db_connect() as conn:
        cur = conn.execute("UPDATE leads SET status=? WHERE id=?", (payload.status, lead_id))
        conn.commit()
    if cur.rowcount == 0:
        raise HTTPException(status_code=404, detail="Заявка не найдена")
    return {"ok": True, "id": lead_id, "status": payload.status}
