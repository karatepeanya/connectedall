# all_mention_repost_bot_final.py
import os, re, html, time, asyncio, logging, sqlite3, csv, io
import aiohttp
from datetime import datetime, timedelta
from collections import deque
from typing import Optional, List, Tuple
from telegram import (
    Update, InlineKeyboardMarkup, InlineKeyboardButton,
    constants, InputFile, ReplyKeyboardMarkup, KeyboardButton
)
from telegram.ext import (
    ApplicationBuilder, ContextTypes, CommandHandler,
    MessageHandler, ChatMemberHandler, CallbackQueryHandler, filters
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DB_PATH = os.getenv("DB_PATH", "members.db")
ADMIN_ONLY = True
CHUNK_SIZE = 50
SLOWMODE_PAUSE = 1.2
WRAP_USER_TEXT = True
PREFIX_TEMPLATE = "<b>⚡ Сообщение для всех:</b>\n"

# ========= Weeek config =========
WEEEK_TOKEN        = os.getenv("WEEEK_API_TOKEN", "")
WEEEK_PROJECT_ID   = os.getenv("WEEEK_PROJECT_ID", "")       # int ID проекта в Weeek
WEEEK_COLUMN_ID    = os.getenv("WEEEK_BOARD_COLUMN_ID", "")  # int ID колонки доски
WEEEK_SYNC_CRM     = os.getenv("WEEEK_SYNC_CRM", "1") == "1"  # синхронизировать контакты CRM
WEEEK_BASE         = "https://api.weeek.net/public/v1"


# ========= Weeek API client =========
class WeeekClient:
    def __init__(self, token: str):
        self._headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    async def _request(self, method: str, path: str, **kwargs):
        url = f"{WEEEK_BASE}{path}"
        try:
            async with aiohttp.ClientSession(headers=self._headers) as session:
                async with session.request(method, url, **kwargs) as resp:
                    data = await resp.json(content_type=None)
                    if resp.status >= 400:
                        logger.warning("Weeek %s %s → %s %s", method, path, resp.status, data)
                        return None
                    return data
        except Exception as exc:
            logger.warning("Weeek request error: %s", exc)
            return None

    async def create_task(self, title: str, description: str = "", day: str | None = None) -> int | None:
        if not WEEEK_PROJECT_ID or not WEEEK_COLUMN_ID:
            return None
        body: dict = {
            "title": title[:250],
            "description": description,
            "projectId": int(WEEEK_PROJECT_ID),
            "boardColumnId": int(WEEEK_COLUMN_ID),
            "locations": [{"projectId": int(WEEEK_PROJECT_ID), "boardColumnId": int(WEEEK_COLUMN_ID)}],
        }
        if day:
            body["day"] = day
        data = await self._request("POST", "/tm/tasks", json=body)
        if data and "task" in data:
            return data["task"].get("id")
        if data and "id" in data:
            return data["id"]
        return None

    async def update_task(self, task_id: int, title: str | None = None, description: str | None = None):
        body: dict = {}
        if title is not None:
            body["title"] = title[:250]
        if description is not None:
            body["description"] = description
        if not body:
            return
        await self._request("PUT", f"/tm/tasks/{task_id}", json=body)

    async def complete_task(self, task_id: int):
        await self._request("POST", f"/tm/tasks/{task_id}/complete", json={})

    async def delete_task(self, task_id: int):
        await self._request("DELETE", f"/tm/tasks/{task_id}")

    async def create_contact(self, name: str, username: str | None = None) -> int | None:
        body: dict = {"name": name}
        if username:
            body["description"] = f"Telegram: @{username}"
        data = await self._request("POST", "/crm/contacts", json=body)
        if data and "contact" in data:
            return data["contact"].get("id")
        if data and "id" in data:
            return data["id"]
        return None


def _weeek() -> WeeekClient | None:
    if not WEEEK_TOKEN:
        return None
    return WeeekClient(WEEEK_TOKEN)

MAIN_MENU = ReplyKeyboardMarkup(
    keyboard=[[KeyboardButton("🎟 Записаться"), KeyboardButton("🗒 Мои записи")],
              [KeyboardButton("👤 Мои данные")]],
    resize_keyboard=True
)

# ========= DB =========
def _ensure_schema(conn: sqlite3.Connection):
    conn.execute("""CREATE TABLE IF NOT EXISTS members(
        chat_id INTEGER NOT NULL,
        user_id INTEGER NOT NULL,
        first_name TEXT,
        last_name  TEXT,
        username   TEXT,
        is_member  INTEGER NOT NULL DEFAULT 1,
        last_seen  INTEGER,
        PRIMARY KEY(chat_id, user_id)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS users(
        user_id INTEGER PRIMARY KEY,
        full_name TEXT NOT NULL,
        username TEXT,
        phone TEXT,
        created_at INTEGER NOT NULL,
        weeek_contact_id INTEGER
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS events(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        chat_id INTEGER NOT NULL,
        title TEXT NOT NULL,
        when_text TEXT,
        capacity INTEGER,
        deadline_ts INTEGER,
        is_open INTEGER NOT NULL DEFAULT 1,
        message_id INTEGER,
        created_by INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        body_text TEXT,
        photo_file_id TEXT,
        weeek_task_id INTEGER
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS registrations(
        event_id INTEGER NOT NULL,
        user_id INTEGER NOT NULL,
        registered_at INTEGER NOT NULL,
        PRIMARY KEY(event_id, user_id)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS config(
        key TEXT PRIMARY KEY,
        value TEXT
    )""")
    # migrations for existing databases
    for col, ddl in [
        ("weeek_task_id",    "ALTER TABLE events ADD COLUMN weeek_task_id INTEGER"),
        ("weeek_contact_id", "ALTER TABLE users  ADD COLUMN weeek_contact_id INTEGER"),
    ]:
        try:
            conn.execute(ddl)
        except sqlite3.OperationalError:
            pass  # column already exists

def db_exec(sql, params=()):
    with sqlite3.connect(DB_PATH) as conn:
        _ensure_schema(conn)
        cur = conn.cursor()
        cur.execute(sql, params)
        conn.commit()
        return cur

def set_default_event_chat(chat_id: int):
    db_exec("""INSERT INTO config(key,value) VALUES('default_event_chat',?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (str(chat_id),))

def get_default_event_chat() -> Optional[int]:
    row = db_exec("SELECT value FROM config WHERE key='default_event_chat'").fetchone()
    return int(row[0]) if row and row[0] else None

def upsert_member(chat_id, user, is_member: bool):
    db_exec("""
    INSERT INTO members(chat_id,user_id,first_name,last_name,username,is_member,last_seen)
    VALUES(?,?,?,?,?,?,?)
    ON CONFLICT(chat_id,user_id) DO UPDATE SET
      first_name=excluded.first_name,
      last_name=excluded.last_name,
      username=excluded.username,
      is_member=excluded.is_member,
      last_seen=excluded.last_seen
    """, (chat_id, user.id, user.first_name,
          getattr(user, 'last_name', None),
          getattr(user, 'username', None),
          1 if is_member else 0, int(time.time())))
    if is_member:
        first = user.first_name or ""
        last = getattr(user, 'last_name', None) or ""
        full = f"{first} {last}".strip() or f"user_{user.id}"
        asyncio.ensure_future(weeek_sync_member_contact(user.id, full, getattr(user, 'username', None)))

def get_members(chat_id) -> List[Tuple[int,str,str,str]]:
    return db_exec("SELECT user_id, first_name, last_name, username FROM members WHERE chat_id=? AND is_member=1",
                   (chat_id,)).fetchall()

def ensure_user(u):
    db_exec("""
    INSERT INTO users(user_id, full_name, username, phone, created_at)
    VALUES(?,?,?,?,?)
    ON CONFLICT(user_id) DO NOTHING
    """, (u.id, (getattr(u, "full_name", None) or "NoName"), u.username, None, int(time.time())))

def set_user_fullname(user_id, full_name):
    db_exec("UPDATE users SET full_name=? WHERE user_id=?", (full_name, user_id))

def get_user_fullname(user_id) -> Optional[str]:
    row = db_exec("SELECT full_name FROM users WHERE user_id=?", (user_id,)).fetchone()
    return row[0] if row else None

# ========= Utils =========
def chunked(seq, size):
    for i in range(0, len(seq), size): yield seq[i:i+size]

def display_for_anchor(uid, first, last, username):
    if username: return f"@{username}"
    elif last: return f"{first} {last}"
    else: return first or "user"

def build_mentions_html(rows):
    anchors = []
    for uid, first, last, username in rows:
        visible = html.escape(display_for_anchor(uid, first, last, username))
        anchors.append(f'<a href="tg://user?id={uid}">{visible}</a>')
    return " ".join(anchors)

def cleanse_trigger(text: str) -> str:
    return re.sub(r"@all", "", text, flags=re.IGNORECASE).strip()

def compose_html_message(user_text: str) -> str:
    safe = html.escape(user_text)
    return f"{PREFIX_TEMPLATE}{safe}" if WRAP_USER_TEXT else safe

def split_to_safe_chunks(head_html: str, mention_html: str, limit=4096):
    msgs = []
    first_space = limit - len(head_html)
    if first_space <= 0:
        msgs.append(head_html[:limit]); remaining = mention_html
    else:
        if len(mention_html) <= first_space:
            msgs.append(head_html + mention_html); remaining = ""
        else:
            msgs.append(head_html + mention_html[:first_space]); remaining = mention_html[first_space:]
    while remaining:
        msgs.append(remaining[:limit]); remaining = remaining[limit:]
    return msgs

async def is_admin(context, chat_id: int, user_id: int) -> bool:
    try:
        cm = await context.bot.get_chat_member(chat_id, user_id)
        return str(cm.status) in ("administrator", "creator", "owner")
    except Exception:
        return False

_PROCESSED = deque(maxlen=5000)
def _seen(update: Update) -> bool:
    m = update.effective_message; c = update.effective_chat
    if not m or not c: return False
    key = (c.id, m.message_id)
    if key in _PROCESSED: return True
    _PROCESSED.append(key); return False

# ========= @all =========
async def _send_batched_messages(msg, parts):
    from telegram.error import RetryAfter
    for part in parts:
        try:
            await msg.reply_text(part, parse_mode=constants.ParseMode.HTML, disable_web_page_preview=True)
        except RetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
            await msg.reply_text(part, parse_mode=constants.ParseMode.HTML, disable_web_page_preview=True)

async def do_all_ping(update: Update, context: ContextTypes.DEFAULT_TYPE, source_text: str):
    chat = update.effective_chat; msg = update.effective_message; user = update.effective_user
    if chat.type not in ("group", "supergroup"): return
    if ADMIN_ONLY and not await is_admin(context, chat.id, user.id):
        return await msg.reply_text("Только администраторы могут вызывать @all.")
    user_text = cleanse_trigger(source_text or "")
    head_html = compose_html_message(user_text)
    rows = get_members(chat.id)
    bot_id = context.bot.id
    rows = [r for r in rows if r[0] != bot_id]
    if not rows: return await msg.reply_text("Пока не знаю участников. Дайте время накопить базу.")
    total = len(rows); sent = 0
    for chunk in chunked(rows, CHUNK_SIZE):
        mentions_html = build_mentions_html(chunk)
        parts = split_to_safe_chunks(head_html if sent == 0 else "", mentions_html)
        await _send_batched_messages(msg, parts)
        sent += len(chunk)
        if sent < total: await asyncio.sleep(SLOWMODE_PAUSE)

async def on_any_with_at_all(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _seen(update): return
    m = update.effective_message; u = update.effective_user
    txt = (m.text or m.caption or "") if m else ""
    if not m or (u and u.is_bot): return
    if "@all" in txt.lower():
        await do_all_ping(update, context, txt)

async def cmd_all(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if _seen(update): return
    m = update.effective_message
    if not m or (update.effective_user and update.effective_user.is_bot): return
    full = (m.text or "").strip()
    base = re.sub(r"^/all(?:@\w+)?\s*", "", full, flags=re.IGNORECASE)
    await do_all_ping(update, context, base if base else " @all")

# ========= Diagnostics & membership =========
async def ping(update, context): await update.effective_message.reply_text("pong")
async def chatid(update, context): await update.effective_message.reply_text(f"chat_id = {update.effective_chat.id}")
async def dbstats(update, context):
    path = DB_PATH; chat_id = update.effective_chat.id
    try:
        conn = sqlite3.connect(path); cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM members WHERE chat_id=?", (chat_id,)); n = cur.fetchone()[0]
        cur.execute("SELECT user_id,username,first_name FROM members WHERE chat_id=? ORDER BY user_id LIMIT 5",(chat_id,))
        sample = cur.fetchall(); conn.close()
        lines = [f"DB_PATH: {path}", f"chat_id: {chat_id}", f"rows for this chat: {n}", "sample:"]
        lines += [f"- {r[0]} @{r[1] or ''} {r[2] or ''}".strip() for r in sample]
        await update.effective_message.reply_text("\n".join(lines))
    except Exception as e:
        await update.effective_message.reply_text(f"DB error: {e}")

async def whoami(update, context):
    u = update.effective_user
    await update.effective_message.reply_text(f"id={u.id} username=@{u.username or ''}")

async def touch_activity(update, context):
    if update.effective_user and update.effective_user.is_bot: return
    if update.effective_chat and update.effective_user and update.effective_chat.type in ("group","supergroup"):
        upsert_member(update.effective_chat.id, update.effective_user, True)

async def on_chat_member(update, context):
    cm = update.chat_member
    chat_id = cm.chat.id
    new = cm.new_chat_member
    user = new.user
    cls = type(new).__name__.lower()
    is_member = any(k in cls for k in ["member","administrator","owner","restricted"])
    upsert_member(chat_id, user, is_member=is_member)

async def on_new_members(update, context):
    chat_id = update.effective_chat.id
    for user in update.effective_message.new_chat_members:
        upsert_member(chat_id, user, True)

# ========= Events =========
def create_event(chat_id, title, when_text, capacity, deadline_ts, created_by, message_id=None, body_text=None, photo_file_id=None):
    cur = db_exec("""
    INSERT INTO events(chat_id,title,when_text,capacity,deadline_ts,is_open,message_id,created_by,created_at,body_text,photo_file_id)
    VALUES(?,?,?,?,?,1,?,?,?, ?, ?)
    """, (chat_id, title, when_text, capacity, deadline_ts, message_id, created_by, int(time.time()), body_text, photo_file_id))
    return cur.lastrowid

def get_event(event_id):
    return db_exec("SELECT id,chat_id,title,when_text,capacity,deadline_ts,is_open,message_id,body_text,photo_file_id FROM events WHERE id=?",
                   (event_id,)).fetchone()

def set_event_message_id(event_id, msg_id):
    db_exec("UPDATE events SET message_id=? WHERE id=?", (msg_id, event_id))

def set_event_weeek_task_id(event_id: int, task_id: int):
    db_exec("UPDATE events SET weeek_task_id=? WHERE id=?", (task_id, event_id))

def get_event_weeek_task_id(event_id: int) -> int | None:
    row = db_exec("SELECT weeek_task_id FROM events WHERE id=?", (event_id,)).fetchone()
    return row[0] if row and row[0] else None

def set_user_weeek_contact_id(user_id: int, contact_id: int):
    db_exec("UPDATE users SET weeek_contact_id=? WHERE user_id=?", (contact_id, user_id))

def get_user_weeek_contact_id(user_id: int) -> int | None:
    row = db_exec("SELECT weeek_contact_id FROM users WHERE user_id=?", (user_id,)).fetchone()
    return row[0] if row and row[0] else None


async def weeek_sync_registrations(event_id: int):
    """Update Weeek task description with current registration list."""
    wk = _weeek()
    if not wk:
        return
    task_id = get_event_weeek_task_id(event_id)
    if not task_id:
        return
    rows = db_exec("""
        SELECT u.full_name, u.username, r.registered_at
        FROM registrations r
        JOIN users u ON u.user_id = r.user_id
        WHERE r.event_id=? ORDER BY r.registered_at
    """, (event_id,)).fetchall()
    if rows:
        lines = [f"{i+1}. {fn} {'@'+un if un else ''}".strip()
                 for i, (fn, un, _) in enumerate(rows)]
        desc = "Список участников:\n" + "\n".join(lines)
    else:
        desc = "Участников пока нет."
    await wk.update_task(task_id, description=desc)


async def weeek_sync_member_contact(user_id: int, full_name: str, username: str | None):
    """Create or note a Weeek CRM contact for a Telegram member."""
    if not WEEEK_SYNC_CRM:
        return
    wk = _weeek()
    if not wk:
        return
    if get_user_weeek_contact_id(user_id):
        return  # already synced
    contact_id = await wk.create_contact(full_name or "Unknown", username)
    if contact_id:
        set_user_weeek_contact_id(user_id, contact_id)

def count_regs(event_id):
    return db_exec("SELECT COUNT(*) FROM registrations WHERE event_id=?", (event_id,)).fetchone()[0]

def add_registration(event_id, user_id):
    db_exec("INSERT OR IGNORE INTO registrations(event_id,user_id,registered_at) VALUES(?,?,?)", (event_id, user_id, int(time.time())))

def remove_registration(event_id, user_id):
    db_exec("DELETE FROM registrations WHERE event_id=? AND user_id=?", (event_id, user_id))

def is_user_registered(event_id, user_id):
    return db_exec("SELECT 1 FROM registrations WHERE event_id=? AND user_id=?", (event_id, user_id)).fetchone() is not None

def is_registration_open(ev):
    if not ev: return False
    eid, chat_id, title, when_text, capacity, deadline_ts, is_open, msg_id, body_text, photo_file_id = ev
    now = int(time.time())
    if not is_open: return False
    if deadline_ts and now > deadline_ts: return False
    if capacity is not None and count_regs(eid) >= capacity: return False
    return True

def admin_only_kb(event_id, is_open):
    btns = []
    if is_open: btns.append(InlineKeyboardButton("⛔ Закрыть", callback_data=f"evclose_{event_id}"))
    else: btns.append(InlineKeyboardButton("✅ Открыть", callback_data=f"evopen_{event_id}"))
    btns.append(InlineKeyboardButton("📤 Экспорт (ЛС)", callback_data=f"evexport_{event_id}"))
    btns.append(InlineKeyboardButton("🗑 Удалить", callback_data=f"evdel_{event_id}"))
    return InlineKeyboardMarkup([btns])

def user_join_kb(bot_username):
    deep = f"https://t.me/{bot_username}?start=join"
    return InlineKeyboardMarkup([[InlineKeyboardButton("🟢 Хочу в списки", url=deep)]])

def list_open_events_for_chat(chat_id: int):
    now = int(time.time())
    cur = db_exec("""SELECT id,title,when_text,capacity,deadline_ts,is_open
                     FROM events WHERE chat_id=? ORDER BY id DESC""", (chat_id,))
    items = []
    for eid, title, when_text, cap, dl, is_open in cur.fetchall():
        if not is_open: continue
        if dl and now > dl: continue
        if cap is not None and count_regs(eid) >= cap: continue
        items.append((eid, title, when_text))
    return items

async def toggle_event(event_id, open_flag: bool):
    db_exec("UPDATE events SET is_open=? WHERE id=?", (1 if open_flag else 0, event_id))

async def export_event_list(event_id):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("""
    SELECT u.full_name, u.username, r.registered_at
    FROM registrations r
    JOIN users u ON u.user_id = r.user_id
    WHERE r.event_id=?
    ORDER BY r.registered_at
    """, (event_id,))
    rows = cur.fetchall(); conn.close()
    return rows

# ========= Keyboards =========
def kb_events(items: List[Tuple[int,str,str]], my_regs: Optional[List[int]]=None, mode="join"):
    rows = []; my_regs = set(my_regs or [])
    for eid, title, when_text in items:
        label = title or when_text or f"Событие #{eid}"
        if mode == "join":
            mark = " (уже в списке)" if eid in my_regs else ""
            rows.append([InlineKeyboardButton((f"{label}{mark}")[:64], callback_data=f"reg_{eid}")])
        elif mode == "leave" and eid in my_regs:
            rows.append([InlineKeyboardButton(f"❌ Выйти: {label}"[:64], callback_data=f"leave_{eid}")])
    if not rows: rows = [[InlineKeyboardButton("Нет подходящих событий", callback_data="noop")]]
    return InlineKeyboardMarkup(rows)

def profile_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✏️ Поменять ФИО", callback_data="profile_edit")],
        [InlineKeyboardButton("↩️ Назад", callback_data="profile_back")]
    ])

def fio_confirm_kb(eid: int):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Верно", callback_data=f"fio_yes_{eid}"),
         InlineKeyboardButton("✏️ Изменить ФИО", callback_data=f"fio_change_{eid}")]
    ])

def _kb_photo_skip():
    return InlineKeyboardMarkup([[InlineKeyboardButton("Пропустить фото", callback_data="wz_photo_skip"),
                                  InlineKeyboardButton("Отмена", callback_data="wz_cancel")]])

def _kb_cap():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("Без лимита", callback_data="wz_cap_none"),
         InlineKeyboardButton("+50", callback_data="wz_cap_50"),
         InlineKeyboardButton("+100", callback_data="wz_cap_100")],
        [InlineKeyboardButton("Ввести число…", callback_data="wz_cap_custom"),
         InlineKeyboardButton("Отмена", callback_data="wz_cancel")]
    ])

def _kb_deadline():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("Без дедлайна", callback_data="wz_dl_none"),
         InlineKeyboardButton("Сегодня 20:00", callback_data="wz_dl_today_20"),
         InlineKeyboardButton("Завтра 12:00", callback_data="wz_dl_tomorrow_12")],
        [InlineKeyboardButton("Ввести дату/время…", callback_data="wz_dl_custom"),
         InlineKeyboardButton("Отмена", callback_data="wz_cancel")]
    ])

# ========= Profile / Start / Admin callbacks =========
async def show_profile(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    fn = get_user_fullname(uid) or "—"
    text = f"Текущее ФИО: <b>{html.escape(fn)}</b>\n" \
           f"Нажми «✏️ Поменять ФИО», затем пришли новое ФИО."
    await context.bot.send_message(chat_id=uid, text=text, parse_mode=constants.ParseMode.HTML, reply_markup=profile_kb())

async def profile_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query; await q.answer()
    if q.data == "profile_edit":
        context.user_data["await_fio_edit"] = True
        await q.edit_message_text("Отправь новое ФИО.")
    elif q.data == "profile_back":
        try: await q.edit_message_text("Ок.")
        except Exception: pass
        await context.bot.send_message(chat_id=q.from_user.id, text="Меню:", reply_markup=MAIN_MENU)

async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    m = update.message; user = update.effective_user
    ensure_user(user)
    args = context.args
    if args and args[0] == "join":
        await m.reply_text("Выбрано: записаться на мероприятие.", reply_markup=MAIN_MENU)
        return await join_flow_show_list(update, context)
    await m.reply_text("Привет! Выбери действие в меню ниже.", reply_markup=MAIN_MENU)

async def handle_admin_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query; await q.answer()
    m = re.match(r"^ev(open|close|export|del)_(\d+)$", q.data or "")
    if not m: return
    action = m.group(1); event_id = int(m.group(2))
    ev = get_event(event_id)
    if not ev: return await q.edit_message_text("Событие не найдено.")
    eid, chat_id, title, when_text, capacity, deadline_ts, is_open, msg_id, body_text, photo_file_id = ev
    uid = q.from_user.id
    if not await is_admin(context, chat_id, uid):
        return await q.answer("Только админы могут это делать.", show_alert=True)
    if action == "open":
        await toggle_event(event_id, True)
        await q.edit_message_text(f"Событие «{title}» открыто ✅", reply_markup=admin_only_kb(event_id, True))
        wk = _weeek()
        if wk:
            task_id = get_event_weeek_task_id(event_id)
            if task_id:
                await wk.update_task(task_id, title=f"[ОТКРЫТО] {title}")
    elif action == "close":
        await toggle_event(event_id, False)
        await q.edit_message_text(f"Событие «{title}» закрыто ⛔", reply_markup=admin_only_kb(event_id, False))
        wk = _weeek()
        if wk:
            task_id = get_event_weeek_task_id(event_id)
            if task_id:
                await wk.complete_task(task_id)
    elif action == "export":
        rows = await export_event_list(event_id)
        if not rows: return await q.answer("Пока никто не зарегистрировался.", show_alert=True)
        text_list = "\n".join([f"{i+1}. {fn} @{un or ''}" for i,(fn,un,ts) in enumerate(rows)])
        output = io.StringIO(); w = csv.writer(output)
        w.writerow(["#", "ФИО", "Username", "Дата регистрации"])
        for i,(fn,un,ts) in enumerate(rows,1):
            w.writerow([i, fn, un or "", datetime.fromtimestamp(ts).strftime("%d.%m %H:%M")])
        output.seek(0)
        await context.bot.send_document(
            chat_id=uid,
            document=InputFile(io.BytesIO(output.getvalue().encode('utf-8')), filename=f"event_{event_id}_list.csv"),
            caption=f"📋 Список регистрации #{event_id}"
        )
        await context.bot.send_message(chat_id=uid, text=f"Текстовый список:\n{text_list}")
        await q.answer("Экспорт отправлен в ЛС.", show_alert=True)
    elif action == "del":
        try:
            wk = _weeek()
            if wk:
                task_id = get_event_weeek_task_id(event_id)
                if task_id:
                    await wk.delete_task(task_id)
            db_exec("DELETE FROM registrations WHERE event_id=?", (event_id,))
            db_exec("DELETE FROM events WHERE id=?", (event_id,))
            try:
                if msg_id: await context.bot.delete_message(chat_id, msg_id)
            except Exception: pass
            await q.edit_message_text(f"Событие «{title}» удалено.")
        except Exception as e:
            await q.answer(f"Ошибка удаления: {e}", show_alert=True)

async def events_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    rows = db_exec("SELECT id,title,is_open,capacity,deadline_ts FROM events WHERE chat_id=? ORDER BY id DESC", (chat.id,)).fetchall()
    if not rows: return await update.message.reply_text("Пока нет событий.")
    lines = []
    for eid, title, is_open, cap, dl in rows:
        s = f"#{eid} {title} | {'Открыто' if is_open else 'Закрыто'}"
        if cap: s += f" | cap={cap}"
        if dl: s += f" | до {datetime.fromtimestamp(dl).strftime('%d.%m %H:%M')}"
        lines.append(s)
    await update.message.reply_text("\n".join(lines))

async def seteventchat(update, context):
    chat = update.effective_chat; user = update.effective_user
    if chat.type not in ("group", "supergroup"):
        return await update.message.reply_text("Команду нужно вызывать в группе, где будут публиковаться события.")
    if not await is_admin(context, chat.id, user.id):
        return await update.message.reply_text("Только админ группы может привязать чат.")
    set_default_event_chat(chat.id)
    await update.message.reply_text(f"Ок, чат {chat.id} установлен как чат по умолчанию для мероприятий.")

# ========= User flows =========
def my_reg_event_ids(uid: int) -> List[int]:
    return [r[0] for r in db_exec("SELECT event_id FROM registrations WHERE user_id=?", (uid,)).fetchall()]

async def join_flow_show_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = get_default_event_chat()
    if not chat_id: return await update.message.reply_text("Не задан чат для событий. В группе выполните /seteventchat.")
    items = list_open_events_for_chat(chat_id)
    my_regs = my_reg_event_ids(update.effective_user.id)
    await update.message.reply_text("Выбери мероприятие:", reply_markup=kb_events(items, my_regs, "join"))

async def leave_flow_show_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    cur = db_exec("""SELECT e.id,e.title,e.when_text FROM registrations r 
                     JOIN events e ON e.id=r.event_id WHERE r.user_id=? ORDER BY r.registered_at DESC""", (uid,))
    items = cur.fetchall()
    if not items: return await update.message.reply_text("Ты ни на одно мероприятие не записан.")
    await update.message.reply_text("Из какого списка выйти?", reply_markup=kb_events(items, [e[0] for e in items], "leave"))

async def cb_register(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    m = re.match(r"^reg_(\d+)$", q.data or "")
    if not m:
        return
    event_id = int(m.group(1))
    await try_register_flow_q(q, context, event_id)

async def cb_leave(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    m = re.match(r"^leave_(\d+)$", q.data or "")
    if not m:
        return
    event_id = int(m.group(1))
    ev = get_event(event_id)
    if not ev:
        return await context.bot.send_message(q.from_user.id, "Событие не найдено.")
    if not is_registration_open(ev):
        return await context.bot.send_message(q.from_user.id, "Редактирование недоступно.")
    remove_registration(event_id, q.from_user.id)
    await context.bot.send_message(chat_id=q.from_user.id, text="Ты удалён из списка.")
    await weeek_sync_registrations(event_id)

async def try_register_flow(update: Update, context: ContextTypes.DEFAULT_TYPE, event_id: int):
    ev = get_event(event_id)
    if not ev: return await update.message.reply_text("Событие не найдено.")
    if not is_registration_open(ev): return await update.message.reply_text("Регистрация закрыта или лимит достигнут.")
    if is_user_registered(event_id, update.effective_user.id): return await update.message.reply_text("Ты уже записан.")
    uid = update.effective_user.id
    full_name = get_user_fullname(uid)
    if not full_name or not full_name.strip():
        context.user_data["await_fio_edit_for_event"] = True
        context.user_data["pending_event_id"] = event_id
        return await update.message.reply_text("Пришли ФИО. После сохранения добавлю тебя в список.")
    await update.message.reply_text(
        f"Твоё ФИО:\n<b>{html.escape(full_name)}</b>\n\nВерно?",
        parse_mode=constants.ParseMode.HTML,
        reply_markup=fio_confirm_kb(event_id)
    )

async def try_register_flow_q(q, context, event_id: int):
    ev = get_event(event_id)
    if not ev: return await context.bot.send_message(q.from_user.id, "Событие не найдено.")
    if not is_registration_open(ev): return await context.bot.send_message(q.from_user.id, "Регистрация закрыта или лимит достигнут.")
    if is_user_registered(event_id, q.from_user.id): return await context.bot.send_message(q.from_user.id, "Ты уже записан.")
    uid = q.from_user.id
    full_name = get_user_fullname(uid)
    if not full_name or not full_name.strip():
        context.user_data["await_fio_edit_for_event"] = True
        context.user_data["pending_event_id"] = event_id
        return await context.bot.send_message(uid, "Пришли ФИО. После сохранения добавлю тебя в список.")
    await context.bot.send_message(
        uid,
        f"Твоё ФИО:\n<b>{html.escape(full_name)}</b>\n\nВерно?",
        parse_mode=constants.ParseMode.HTML,
        reply_markup=fio_confirm_kb(event_id)
    )

async def fio_confirm_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    m = re.match(r"^fio_(yes|change)_(\d+)$", q.data or "")
    if not m:
        return
    action, event_id = m.group(1), int(m.group(2))
    ev = get_event(event_id)
    uid = q.from_user.id
    if not ev:
        return await context.bot.send_message(uid, "Событие не найдено.")
    if not is_registration_open(ev):
        return await context.bot.send_message(uid, "Регистрация закрыта или лимит достигнут.")
    if action == "change":
        context.user_data["await_fio_edit_for_event"] = True
        context.user_data["pending_event_id"] = event_id
        return await context.bot.send_message(uid, "Пришли ФИО.")
    if is_user_registered(event_id, uid):
        return await context.bot.send_message(uid, "Ты уже в списке.")
    add_registration(event_id, uid)
    n = count_regs(event_id)
    leave_btn = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Выйти из списка", callback_data=f"leave_{event_id}")]])
    await context.bot.send_message(uid, f"✅ Ты в списке на «{ev[2]}». №{n}.", reply_markup=leave_btn)
    await weeek_sync_registrations(event_id)

# ========= Create Wizard (DM) =========
async def create_start(update, context):
    if update.effective_chat.type != "private": return
    context.user_data.clear()
    context.user_data["wz"] = {"cap": None, "deadline_ts": None, "target_chat": get_default_event_chat(),
                               "body_text": None, "photo_file_id": None}
    context.user_data["wz_step"] = "body"
    await update.message.reply_text("Создание поста. Пришли полный текст поста.", reply_markup=MAIN_MENU)

async def dm_router(update, context):
    wz = context.user_data.get("wz"); step = context.user_data.get("wz_step")
    if not wz or not step: return False  # не обрабатывали
    if update.message.photo and step == "photo":
        wz["photo_file_id"] = update.message.photo[-1].file_id
        context.user_data["wz_step"] = "cap"
        await update.message.reply_text("Лимит мест:", reply_markup=_kb_cap())
        return True
    txt = (update.message.text or "").strip()
    if step == "body":
        if not txt:
            await update.message.reply_text("Текст пуст. Пришли текст поста.")
            return True
        wz["body_text"] = txt
        context.user_data["wz_step"] = "photo"
        await update.message.reply_text("Отправь фото или нажми «Пропустить фото».", reply_markup=_kb_photo_skip())
        return True
    if step == "cap" and context.user_data.get("await_cap_custom"):
        if not txt.isdigit():
            await update.message.reply_text("Нужно целое число, например 120.")
            return True
        wz["cap"] = int(txt)
        context.user_data.pop("await_cap_custom", None)
        context.user_data["wz_step"] = "deadline"
        await update.message.reply_text("Дедлайн регистрации.", reply_markup=_kb_deadline())
        return True
    if step == "deadline" and context.user_data.get("await_dl_custom"):
        try:
            dt = datetime.strptime(txt, "%Y-%m-%d %H:%M")
        except Exception:
            await update.message.reply_text("Формат: YYYY-MM-DD HH:MM")
            return True
        wz["deadline_ts"] = int(dt.timestamp())
        context.user_data.pop("await_dl_custom", None)
        context.user_data["wz_step"] = None
        await publish_event_from_wizard(update, context)
        return True
    return False  # не наш кейс

async def wz_callback(update, context):
    q = update.callback_query; await q.answer()
    wz = context.user_data.get("wz"); step = context.user_data.get("wz_step")
    if not wz: return
    if q.data == "wz_cancel":
        context.user_data.pop("wz", None); context.user_data.pop("wz_step", None)
        return await q.edit_message_text("Отменено.")
    if q.data == "wz_photo_skip" and step == "photo":
        context.user_data["wz_step"] = "cap"
        return await q.edit_message_text("Лимит мест:", reply_markup=_kb_cap())
    if q.data.startswith("wz_cap_") and step == "cap":
        if q.data == "wz_cap_none": wz["cap"] = None
        elif q.data == "wz_cap_50": wz["cap"] = 50
        elif q.data == "wz_cap_100": wz["cap"] = 100
        elif q.data == "wz_cap_custom":
            context.user_data["await_cap_custom"] = True
            return await q.edit_message_text("Введи число мест.")
        context.user_data["wz_step"] = "deadline"
        return await q.edit_message_text("Дедлайн регистрации.", reply_markup=_kb_deadline())
    if q.data.startswith("wz_dl_") and step == "deadline":
        if q.data == "wz_dl_none":
            wz["deadline_ts"] = None
        elif q.data == "wz_dl_today_20":
            now = datetime.now()
            dl = now.replace(hour=20, minute=0, second=0, microsecond=0)
            if dl < now: dl = dl + timedelta(days=1)
            wz["deadline_ts"] = int(dl.timestamp())
        elif q.data == "wz_dl_tomorrow_12":
            dl = (datetime.now() + timedelta(days=1)).replace(hour=12, minute=0, second=0, microsecond=0)
            wz["deadline_ts"] = int(dl.timestamp())
        elif q.data == "wz_dl_custom":
            context.user_data["await_dl_custom"] = True
            return await q.edit_message_text("Пришли дедлайн в формате YYYY-MM-DD HH:MM")
        context.user_data["wz_step"] = None
        return await publish_event_from_wizard(update, context)

async def publish_event_from_wizard(update, context):
    wz = context.user_data.get("wz")
    if not wz: return
    tchat = wz.get("target_chat") or get_default_event_chat()
    if not tchat: return await context.bot.send_message(update.effective_chat.id, "Не задан чат публикации. В группе выполните /seteventchat.")
    user = update.effective_user
    if not await is_admin(context, tchat, user.id):
        return await context.bot.send_message(update.effective_chat.id, "Ты не админ привязанного чата.")
    body = wz["body_text"]; cap = wz["cap"]; dl = wz["deadline_ts"]; photo_id = wz["photo_file_id"]
    title = (body.split("\n",1)[0] if body else "Мероприятие").strip()
    bot_username = (await context.bot.get_me()).username
    ev_id = create_event(tchat, title, None, cap, dl, user.id, body_text=body, photo_file_id=photo_id)
    user_kb = user_join_kb(bot_username)
    try:
        if photo_id:
            sent = await context.bot.send_photo(tchat, photo=photo_id, caption=body, reply_markup=user_kb)
        else:
            sent = await context.bot.send_message(tchat, body, reply_markup=user_kb, disable_web_page_preview=False)
        set_event_message_id(ev_id, sent.message_id)
    except Exception as e:
        return await context.bot.send_message(update.effective_chat.id, f"Не удалось опубликовать. {e}")
    admin_kb = admin_only_kb(ev_id, True)
    try: await context.bot.send_message(user.id, f"Управление событием #{ev_id}", reply_markup=admin_kb)
    except Exception: pass
    context.user_data.pop("wz", None); context.user_data.pop("wz_step", None)
    await context.bot.send_message(update.effective_chat.id, f"Событие создано. ID: {ev_id}")
    # Weeek: создать задачу
    wk = _weeek()
    if wk:
        day_str = None
        if dl:
            day_str = datetime.fromtimestamp(dl).strftime("%Y-%m-%d")
        task_id = await wk.create_task(title, body or title, day=day_str)
        if task_id:
            set_event_weeek_task_id(ev_id, task_id)
            logger.info("Weeek task %s created for event %s", task_id, ev_id)

# ========= Private router (фикс конфликтов) =========
async def private_router(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # 1) если ждём ФИО — сохраняем
    if context.user_data.get("await_fio_edit") or context.user_data.get("await_fio_edit_for_event"):
        text = (update.message.text or "").strip()
        if not text:
            return await update.message.reply_text("Пусто. Пришли ФИО.")
        set_user_fullname(update.effective_user.id, text)
        if context.user_data.get("await_fio_edit"):
            context.user_data.pop("await_fio_edit", None)
            await update.message.reply_text("ФИО сохранено ✅")
            return await show_profile(update, context)
        # было ожидание для записи на событие
        context.user_data.pop("await_fio_edit_for_event", None)
        eid = context.user_data.get("pending_event_id")
        await update.message.reply_text("ФИО сохранено ✅")
        if not eid:
            return await update.message.reply_text("Меню:", reply_markup=MAIN_MENU)
        ev = get_event(eid)
        if not ev or not is_registration_open(ev):
            context.user_data.pop("pending_event_id", None)
            return await update.message.reply_text("Регистрация недоступна.", reply_markup=MAIN_MENU)
        if is_user_registered(eid, update.effective_user.id):
            context.user_data.pop("pending_event_id", None)
            return await update.message.reply_text("Ты уже в списке.", reply_markup=MAIN_MENU)
        add_registration(eid, update.effective_user.id)
        n = count_regs(eid)
        context.user_data.pop("pending_event_id", None)
        leave_btn = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Выйти из списка", callback_data=f"leave_{eid}")]])
        await weeek_sync_registrations(eid)
        return await update.message.reply_text(f"✅ Ты в списке. №{n}.", reply_markup=leave_btn)

    # 2) мастер создания поста
    if context.user_data.get("wz_step"):
        handled = await dm_router(update, context)
        if handled: return

    # 3) пункты меню
    txt = (update.message.text or "").strip()
    if txt == "🎟 Записаться":
        return await join_flow_show_list(update, context)
    if txt == "🗒 Мои записи":
        return await leave_flow_show_list(update, context)
    if txt == "👤 Мои данные":
        return await show_profile(update, context)

    # 4) дефолт
    await update.message.reply_text("Меню:", reply_markup=MAIN_MENU)

# ========= Admin DM open panel =========
async def admin_open_panel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private": return
    if not context.args: return await update.message.reply_text("Использование: /admin <event_id>")
    try: event_id = int(context.args[0])
    except ValueError: return await update.message.reply_text("ID должен быть числом.")
    ev = get_event(event_id)
    if not ev: return await update.message.reply_text("Событие не найдено.")
    eid, chat_id, title, when_text, capacity, deadline_ts, is_open, msg_id, body_text, photo_file_id = ev
    if not await is_admin(context, chat_id, update.effective_user.id):
        return await update.message.reply_text("Ты не админ целевого чата.")
    kb_admin = admin_only_kb(event_id, bool(is_open))
    await update.message.reply_text(f"Управление событием #{event_id} — «{title}»", reply_markup=kb_admin)

# ========= Main =========
def main():
    token = os.environ.get("BOT_TOKEN")
    if not token: raise RuntimeError("Установите переменную окружения BOT_TOKEN=...")

    app = ApplicationBuilder().token(token).build()

    # Commands
    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("menu", lambda u,c: u.message.reply_text("Меню:", reply_markup=MAIN_MENU)))
    app.add_handler(CommandHandler("ping", ping))
    app.add_handler(CommandHandler("whoami", whoami))
    app.add_handler(CommandHandler("dbstats", dbstats))
    app.add_handler(CommandHandler("all", cmd_all))
    app.add_handler(CommandHandler("events", events_list))
    app.add_handler(CommandHandler("seteventchat", seteventchat))
    app.add_handler(CommandHandler("create", create_start))     # DM admin
    app.add_handler(CommandHandler("admin", admin_open_panel))  # DM admin

    # Callbacks
    app.add_handler(CallbackQueryHandler(handle_admin_callback, pattern=r"^ev(open|close|export|del)_\d+$"))
    app.add_handler(CallbackQueryHandler(wz_callback, pattern=r"^wz_(photo|cap|dl|cancel).*"))
    app.add_handler(CallbackQueryHandler(cb_register, pattern=r"^reg_\d+$"))
    app.add_handler(CallbackQueryHandler(cb_leave, pattern=r"^leave_\d+$"))
    app.add_handler(CallbackQueryHandler(profile_callback, pattern=r"^profile_(edit|back)$"))
    app.add_handler(CallbackQueryHandler(fio_confirm_cb, pattern=r"^fio_(yes|change)_\d+$"))

    # Group membership tracking
    app.add_handler(ChatMemberHandler(on_chat_member, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, on_new_members))

    # Private router (один — решает коллизии)
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & filters.TEXT & ~filters.COMMAND, private_router))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & filters.PHOTO, private_router))

    # @all and activity
    app.add_handler(MessageHandler(~filters.COMMAND & filters.ALL, on_any_with_at_all))
    app.add_handler(MessageHandler(filters.ALL, touch_activity))

    app.run_polling()

if __name__ == "__main__":
    main()
