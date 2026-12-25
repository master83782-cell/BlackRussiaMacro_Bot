import asyncio
import os
import csv
import datetime
import gzip
import hashlib
import io
import json
import logging
import signal
import sqlite3
import tempfile
from html import escape
from aiohttp import web  # ДОБАВЛЕНО для работы веб-сервера на Render

import aiosqlite
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command, StateFilter
from aiogram.exceptions import DataNotDictLikeError
from aiogram.fsm.storage.base import BaseStorage
from aiogram.types import FSInputFile
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton,
    ReplyKeyboardMarkup, KeyboardButton, BufferedInputFile,
)
from dotenv import load_dotenv

load_dotenv()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS_TEXT = os.getenv("ADMIN_IDS", "").strip()
if not ADMIN_IDS_TEXT:
    ADMIN_IDS_TEXT = os.getenv("ADMIN_ID", "").strip()
DB_PATH = os.getenv("DB_PATH", "bot.db")

# ---------- Доступ к SQLite ----------
# Раньше каждое обращение к базе открывало своё соединение с таймаутом 5 секунд и
# synchronous=FULL (NORMAL ставился только в init_db). Под нагрузкой десятки задач
# одновременно пытались писать, SQLite не выстраивает их в очередь, и часть из них
# получала "database is locked". Теперь все обращения идут по одной очереди (DB_LOCK),
# а каждое соединение настроено одинаково.
DB_BUSY_TIMEOUT_SEC = 30
DB_LOCK = asyncio.Lock()

class _TunedConnection(sqlite3.Connection):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.execute(f"PRAGMA busy_timeout={DB_BUSY_TIMEOUT_SEC * 1000}")
        self.execute("PRAGMA synchronous=NORMAL")

def raw_connect():
    """Соединение без очереди: только для кода, который уже внутри open_db()."""
    return aiosqlite.connect(DB_PATH, timeout=DB_BUSY_TIMEOUT_SEC, factory=_TunedConnection)

class open_db:
    """Замена aiosqlite.connect(DB_PATH): async with open_db() as db: ..."""
    async def __aenter__(self):
        await DB_LOCK.acquire()
        try:
            self._conn = raw_connect()
            return await self._conn
        except BaseException:
            DB_LOCK.release()
            raise

    async def __aexit__(self, exc_type, exc, tb):
        try:
            await self._conn.close()
        finally:
            DB_LOCK.release()

if not BOT_TOKEN:
    raise RuntimeError("Укажите BOT_TOKEN в файле .env")

try:
    ADMIN_IDS = {int(part.strip()) for part in ADMIN_IDS_TEXT.split(",") if part.strip()}
except ValueError as exc:
    raise RuntimeError("ADMIN_IDS должен содержать ID через запятую") from exc
if not ADMIN_IDS:
    raise RuntimeError("Укажите хотя бы один Telegram ID в ADMIN_IDS в файле .env")

# ---------- Хранилище состояний FSM в SQLite ----------
FSM_TTL_DAYS = 3

class SQLiteStorage(BaseStorage):
    """Замена MemoryStorage: после перезапуска бота диалоги продолжаются с того же шага."""

    @staticmethod
    def _key(key) -> str:
        parts = (key.bot_id, key.chat_id, key.user_id, key.thread_id or 0, key.destiny,
                 getattr(key, "business_connection_id", None) or "", int(getattr(key, "is_guest", False)))
        return ":".join(str(x) for x in parts)

    async def _cleanup(self, db, k):
        await db.execute("DELETE FROM fsm_storage WHERE key=? AND state IS NULL AND data='{}'", (k,))

    async def set_state(self, key, state=None) -> None:
        value = state.state if isinstance(state, State) else state
        k = self._key(key)
        async with open_db() as db:
            if value is None:
                await db.execute("UPDATE fsm_storage SET state=NULL, updated_at=CURRENT_TIMESTAMP WHERE key=?", (k,))
                await self._cleanup(db, k)
            else:
                await db.execute(
                    "INSERT INTO fsm_storage(key,state) VALUES(?,?) "
                    "ON CONFLICT(key) DO UPDATE SET state=excluded.state, updated_at=CURRENT_TIMESTAMP", (k, value))
            await db.commit()

    async def get_state(self, key):
        async with open_db() as db:
            async with db.execute("SELECT state FROM fsm_storage WHERE key=?", (self._key(key),)) as cur:
                row = await cur.fetchone()
        return row[0] if row else None

    async def set_data(self, key, data) -> None:
        if not isinstance(data, dict):
            raise DataNotDictLikeError(f"Data must be a dict or dict-like object, got {type(data).__name__}")
        k = self._key(key)
        payload = json.dumps(data, ensure_ascii=False, default=str)
        async with open_db() as db:
            await db.execute(
                "INSERT INTO fsm_storage(key,data) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET data=excluded.data, updated_at=CURRENT_TIMESTAMP", (k, payload))
            await self._cleanup(db, k)
            await db.commit()

    async def get_data(self, key) -> dict:
        async with open_db() as db:
            async with db.execute("SELECT data FROM fsm_storage WHERE key=?", (self._key(key),)) as cur:
                row = await cur.fetchone()
        try:
            return json.loads(row[0]) if row else {}
        except (TypeError, ValueError):
            logger.warning("Повреждены данные FSM для ключа %s", key)
            return {}

    async def close(self) -> None:
        pass

# ---------- Роли ----------
ADMIN_CACHE: dict[int, str] = {}

async def load_admins():
    ADMIN_CACHE.clear()
    for uid in ADMIN_IDS:
        ADMIN_CACHE[uid] = "superadmin"
    try:
        async with open_db() as db:
            db.row_factory = aiosqlite.Row
            async with db.execute("SELECT user_id, role FROM admins") as cur:
                for row in await cur.fetchall():
                    if row["user_id"] not in ADMIN_IDS:
                        ADMIN_CACHE[row["user_id"]] = row["role"] or "moderator"
    except Exception:
        logger.exception("Не удалось загрузить админов из базы")

def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_CACHE

def is_superadmin(user_id: int) -> bool:
    return ADMIN_CACHE.get(user_id) == "superadmin"

def get_admin_role(user_id: int):
    return ADMIN_CACHE.get(user_id)

router = Router()
logger = logging.getLogger(__name__)
CATEGORIES = {
    "bluestacks": "BlueStacks",
    "mumu": "MuMu Player",
    "phone": "Телефон",
}
KINDS = {
    "macro": {"emoji": "📝", "name": "Макрос", "plural": "Макросы", "reply": "📝 Макросы"},
    "app": {"emoji": "📱", "name": "Приложение", "plural": "Приложения", "reply": "📱 Приложения"},
    "tutorial": {"emoji": "🎥", "name": "Туториал", "plural": "Туториалы", "reply": "🎥 Туториалы"},
}

# ---------- Форматы файлов ----------
APP_EXTENSIONS = (".apk", ".zip", ".lua")

def allowed_extensions(kind):
    return APP_EXTENSIONS if kind == "app" else (".apk",)

def file_prompt(kind):
    return "файл APK, ZIP или LUA" if kind == "app" else "APK-файл"

def file_label(file_name):
    # У старых записей имя не сохранено: раньше принимались только APK
    ext = os.path.splitext(file_name or "")[1].lower()
    return ext[1:].upper() if ext in APP_EXTENSIONS else "APK"

class AddItem(StatesGroup):
    category = State()
    title = State()
    description = State()
    video = State()
    apk = State()
    content = State()
    guide = State()

class EditItem(StatesGroup):
    value = State()

class AddChannel(StatesGroup):
    title = State()
    chat_id = State()
    url = State()

class UserManagement(StatesGroup):
    search = State()
    ban_reason = State()
    ban_duration = State()
    ban_id = State()
    ban_username = State()
    unban_id = State()

class Broadcast(StatesGroup):
    message = State()

class Support(StatesGroup):
    text = State()

class SupportReply(StatesGroup):
    text = State()

class Idea(StatesGroup):
    text = State()

class ManageAdmins(StatesGroup):
    add_id = State()
    add_role = State()

class UserMessage(StatesGroup):
    text = State()

def kb_home():
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📝 Макросы"), KeyboardButton(text="📱 Приложения")],
            [KeyboardButton(text="🎥 Туториалы"), KeyboardButton(text="🆘 Поддержка")],
            [KeyboardButton(text="💡 Предложить идею")],
        ],
        resize_keyboard=True,
    )

def kb_admin(user_id: int):
    buttons = [
        [InlineKeyboardButton(text="📝 Управление макросами", callback_data="adm:kind:macro")],
        [InlineKeyboardButton(text="📱 Управление приложениями", callback_data="adm:kind:app")],
        [InlineKeyboardButton(text="🎥 Управление туториалами", callback_data="adm:kind:tutorial")],
        [InlineKeyboardButton(text="🎧 Поддержка", callback_data="tk:menu")],
        [InlineKeyboardButton(text="💡 Идеи", callback_data="idea:menu")],
    ]
    if is_superadmin(user_id):
        buttons.append([InlineKeyboardButton(text="📢 Рассылка пользователям", callback_data="adm:broadcast")])
        buttons.append([InlineKeyboardButton(text="📢 Каналы подписки", callback_data="adm:channels")])
        buttons.append([InlineKeyboardButton(text="👥 Пользователи", callback_data="adm:users")])
        buttons.append([InlineKeyboardButton(text="🔑 Администраторы", callback_data="adm:admins")])
        buttons.append([InlineKeyboardButton(text="🔄 Восстановить файлы макросов", callback_data="adm:restore_files")])
    buttons.append([InlineKeyboardButton(text="📊 Статистика", callback_data="adm:stats")])
    buttons.append([InlineKeyboardButton(text="🏠 Главное меню", callback_data="home")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)

def kb_admin_kind(kind: str):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить", callback_data=f"adm:add:{kind}")],
        [InlineKeyboardButton(text="📚 Список", callback_data=f"adm:list:{kind}"),
         InlineKeyboardButton(text="🗑 Удалить", callback_data=f"adm:del:{kind}")],
        [InlineKeyboardButton(text="✏️ Изменить", callback_data=f"adm:edit:{kind}")],
        [InlineKeyboardButton(text="⬅️ В админку", callback_data="adm:open")],
    ])

def kb_categories_for_add(kind: str):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=name, callback_data=f"addcat:{kind}:{key}")]
        for key, name in CATEGORIES.items()
    ] + [[InlineKeyboardButton(text="❌ Отмена", callback_data=f"adm:kind:{kind}")]])

def kb_tab_categories(kind: str):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=name, callback_data=f"tabcat:{kind}:{key}")]
        for key, name in CATEGORIES.items()
    ] + [[InlineKeyboardButton(text="🏠 Главное меню", callback_data="home")]])

async def init_db():
    async with open_db() as db:
        async with db.execute("PRAGMA journal_mode=WAL") as cur:
            mode = (await cur.fetchone())[0]
        if str(mode).lower() != "wal":
            logger.warning("SQLite не включил WAL (режим %s): запись будет медленнее", mode)
        await db.execute("PRAGMA synchronous=NORMAL")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                joined_at TEXT DEFAULT CURRENT_TIMESTAMP,
                last_seen TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                kind TEXT NOT NULL,
                category TEXT DEFAULT '',
                title TEXT NOT NULL,
                description TEXT DEFAULT '',
                content TEXT DEFAULT '',
                guide TEXT DEFAULT '',
                video_file_id TEXT,
                apk_file_id TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                url TEXT NOT NULL,
                active INTEGER NOT NULL DEFAULT 1
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS banned_users (
                user_id INTEGER PRIMARY KEY,
                reason TEXT DEFAULT '',
                banned_by INTEGER NOT NULL,
                banned_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS admins (
                user_id INTEGER PRIMARY KEY,
                role TEXT NOT NULL DEFAULT 'moderator',
                added_by INTEGER NOT NULL,
                added_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.execute("CREATE INDEX IF NOT EXISTS idx_items_kind ON items(kind)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_items_kind_cat ON items(kind, category)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_users_username ON users(username)")
        await db.execute("CREATE TABLE IF NOT EXISTS user_events (id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER NOT NULL,event_type TEXT NOT NULL,item_id INTEGER,details TEXT DEFAULT '',created_at TEXT DEFAULT CURRENT_TIMESTAMP)")
        await db.execute("CREATE TABLE IF NOT EXISTS admin_actions (id INTEGER PRIMARY KEY AUTOINCREMENT,admin_id INTEGER NOT NULL,action TEXT NOT NULL,target_user_id INTEGER,details TEXT DEFAULT '',created_at TEXT DEFAULT CURRENT_TIMESTAMP)")
        await db.execute("CREATE TABLE IF NOT EXISTS ban_history (id INTEGER PRIMARY KEY AUTOINCREMENT,user_id INTEGER NOT NULL,admin_id INTEGER NOT NULL,action TEXT NOT NULL,reason TEXT DEFAULT '',expires_at TEXT,created_at TEXT DEFAULT CURRENT_TIMESTAMP)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_events_user_time ON user_events(user_id,created_at)")
        async with db.execute("PRAGMA table_info(banned_users)") as cur:
            bc=[r[1] for r in await cur.fetchall()]
        if "expires_at" not in bc:
            await db.execute("ALTER TABLE banned_users ADD COLUMN expires_at TEXT")


        # Миграция колонок для старых БД
        async with db.execute("PRAGMA table_info(items)") as cur:
            item_cols = [row[1] for row in await cur.fetchall()]
        if "video_file_id" not in item_cols:
            await db.execute("ALTER TABLE items ADD COLUMN video_file_id TEXT")
        if "apk_file_id" not in item_cols:
            await db.execute("ALTER TABLE items ADD COLUMN apk_file_id TEXT")
        if "file_id" in item_cols:
            await db.execute("UPDATE items SET video_file_id = file_id WHERE video_file_id IS NULL AND (kind='macro' OR kind='tutorial')")
            await db.execute("UPDATE items SET apk_file_id = file_id WHERE apk_file_id IS NULL AND kind='app'")

        async with db.execute("PRAGMA table_info(users)") as cur:
            user_cols = [row[1] for row in await cur.fetchall()]
        
        # --- ИСПРАВЛЕНИЕ: Добавлена проверка колонки joined_at ---
        if "joined_at" not in user_cols:
            await db.execute("ALTER TABLE users ADD COLUMN joined_at TEXT")
            await db.execute("UPDATE users SET joined_at = CURRENT_TIMESTAMP WHERE joined_at IS NULL")
        # -----------------------------------------------------------

        if "last_seen" not in user_cols:
            await db.execute("ALTER TABLE users ADD COLUMN last_seen TEXT")
            await db.execute("UPDATE users SET last_seen = joined_at WHERE last_seen IS NULL")

        if "file_name" not in item_cols:
            await db.execute("ALTER TABLE items ADD COLUMN file_name TEXT")

        # ---------- Обращения в поддержку ----------
        await db.execute("""
            CREATE TABLE IF NOT EXISTS support_tickets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                user_name TEXT DEFAULT '',
                username TEXT,
                status TEXT NOT NULL DEFAULT 'new',
                unread INTEGER NOT NULL DEFAULT 0,
                last_direction TEXT NOT NULL DEFAULT 'in',
                admin_id INTEGER,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                last_message_at TEXT DEFAULT CURRENT_TIMESTAMP,
                closed_at TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS support_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ticket_id INTEGER NOT NULL,
                direction TEXT NOT NULL,
                sender_id INTEGER NOT NULL,
                text TEXT DEFAULT '',
                content_type TEXT NOT NULL DEFAULT 'text',
                file_id TEXT,
                chat_id INTEGER,
                message_id INTEGER,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # Не больше одного незакрытого обращения на пользователя
        await db.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_support_open ON support_tickets(user_id) WHERE status!='closed'")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_support_msg_ticket ON support_messages(ticket_id, id)")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS ideas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                user_name TEXT DEFAULT '',
                username TEXT,
                text TEXT DEFAULT '',
                content_type TEXT NOT NULL DEFAULT 'text',
                file_id TEXT,
                status TEXT NOT NULL DEFAULT 'new',
                admin_id INTEGER,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                decided_at TEXT
            )
        """)
        # Состояния диалогов (FSM): переживают перезапуск и деплой
        await db.execute("""
            CREATE TABLE IF NOT EXISTS fsm_storage (
                key TEXT PRIMARY KEY,
                state TEXT,
                data TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.execute("DELETE FROM fsm_storage WHERE updated_at < datetime('now', ?)", (f"-{FSM_TTL_DAYS} days",))

        async with db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='macros'") as cur:
            old_exists = await cur.fetchone()
        if old_exists:
            async with db.execute("SELECT COUNT(*) FROM items") as cur:
                items_count = (await cur.fetchone())[0]
            if items_count == 0:
                async with db.execute("PRAGMA table_info(macros)") as cur:
                    cols = [row[1] for row in await cur.fetchall()]
                old_db = await raw_connect()
                try:
                    old_db.row_factory = aiosqlite.Row
                    async with old_db.execute("SELECT * FROM macros") as cur:
                        old_macros = await cur.fetchall()
                    for m in old_macros:
                        content = m["content"] or ""
                        desc = m["description"] or ""
                        guide = m["guide"] if "guide" in cols else ""
                        vid = m["tutorial_file_id"] if "tutorial_file_id" in cols else None
                        apk = m["apk_file_id"] if "apk_file_id" in cols else None
                        await db.execute(
                            "INSERT INTO items(kind,category,title,description,content,guide,video_file_id,apk_file_id) "
                            "VALUES('macro',?,?,?,?,?,?,?)",
                            (m["category"], m["title"], desc, content, guide or "", vid, apk),
                        )
                finally:
                    await old_db.close()

        async with db.execute("SELECT COUNT(*) FROM channels") as cur:
            count = (await cur.fetchone())[0]
        if count == 0:
            await db.executemany(
                "INSERT INTO channels(title, chat_id, url, active) VALUES(?,?,?,1)",
                [
                    ("StarBlackRussia", "@StarBlackRussia", "https://t.me/StarBlackRussia"),
                    ("gradientufa", "@gradientufa", "https://t.me/gradientufa"),
                ],
            )
        await db.commit()

async def record_user(user):
    async with open_db() as db:
        await db.execute(
            """INSERT INTO users(user_id, username, first_name, last_seen)
               VALUES(?,?,?,CURRENT_TIMESTAMP)
               ON CONFLICT(user_id) DO UPDATE SET
               username=excluded.username,
               first_name=excluded.first_name,
               last_seen=CURRENT_TIMESTAMP""",
            (user.id, user.username, user.first_name),
        )
        await db.commit()

async def get_ban_info(user_id: int):
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM banned_users WHERE user_id=?", (user_id,)) as cur:
            return await cur.fetchone()

async def ban_user(user_id: int, admin_id: int, reason: str = ""):
    async with open_db() as db:
        await db.execute(
            "INSERT INTO banned_users(user_id, reason, banned_by) VALUES(?,?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET reason=excluded.reason, banned_by=excluded.banned_by, banned_at=CURRENT_TIMESTAMP",
            (user_id, reason, admin_id),
        )
        await db.commit()

async def unban_user(user_id: int) -> bool:
    async with open_db() as db:
        cur = await db.execute("DELETE FROM banned_users WHERE user_id=?", (user_id,))
        await db.commit()
        return cur.rowcount > 0

class BanMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        user = getattr(event, "from_user", None)
        if user:
            await record_user(user)
            action = None
            if isinstance(event, CallbackQuery):
                raw = (event.data or "").strip()
                if raw == "home": action = "Главное меню"
                elif raw == "checksub": action = "Проверка подписки"
                elif raw.startswith("tab:"):
                    k = raw.split(":", 1)[1]
                    action = f"Раздел: {KINDS.get(k, {}).get('plural', k)}"
                elif raw.startswith("tabcat:"):
                    p = raw.split(":")
                    if len(p) >= 3: action = f"Категория: {CATEGORIES.get(p[2], p[2])}"
                elif raw.startswith("viewitem:"): action = "Открыл карточку материала"
            elif isinstance(event, Message) and event.text:
                t = event.text.strip()
                if t == "/start": action = "Запуск бота"
                elif t in [k["reply"] for k in KINDS.values()]: action = f"Раздел: {t}"
            if action and not is_admin(user.id):
                async with open_db() as db:
                    await db.execute("INSERT INTO user_events(user_id,event_type,details) VALUES(?,?,?)",
                                     (user.id, "click", action[:500]))
                    await db.commit()
            if not is_admin(user.id):
                ban = await get_ban_info(user.id)
                if ban and ban["expires_at"]:
                    async with open_db() as db:
                        await db.execute("DELETE FROM banned_users WHERE user_id=? AND expires_at <= CURRENT_TIMESTAMP",(user.id,))
                        await db.commit()
                    ban = await get_ban_info(user.id)
                if ban:
                    reason = ban["reason"] or "Причина не указана"
                    notice = f"⛔ Доступ к боту ограничен администратором.\\nПричина: {escape(reason)}"
                    if isinstance(event, Message): await event.answer(notice)
                    elif isinstance(event, CallbackQuery): await event.answer("⛔ Доступ к боту ограничен.", show_alert=True)
                    return
        return await handler(event, data)

async def get_active_channels():
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM channels WHERE active=1 ORDER BY id") as cur:
            return await cur.fetchall()

async def subscription_kb():
    channels = await get_active_channels()
    rows = [[InlineKeyboardButton(text=f"📢 {c['title']}", url=c["url"])] for c in channels]
    rows.append([InlineKeyboardButton(text="✅ Проверить подписку", callback_data="checksub")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

async def is_subscribed(bot: Bot, user_id: int) -> bool:
    if is_admin(user_id):
        return True
    channels = await get_active_channels()
    if not channels:
        return True
    for ch in channels:
        chat_id = ch["chat_id"]
        try:
            member = await bot.get_chat_member(chat_id, user_id)
            if member.status in ("creator", "administrator", "member"):
                continue
            if member.status == "restricted" and getattr(member, "is_member", False):
                continue
            return False
        except Exception:
            logger.warning("Не удалось проверить подписку user=%s chat=%s", user_id, chat_id, exc_info=True)
            return False
    return True

async def prompt_subscription(target):
    markup = await subscription_kb()
    text = "Чтобы пользоваться ботом, подпишись на все каналы и нажми «Проверить подписку»."
    if isinstance(target, Message):
        await target.answer(text, reply_markup=markup)
    else:
        await target.message.answer(text, reply_markup=markup)

# ---------- items ----------
async def add_item(kind, category, title, description, content, guide, video_file_id, apk_file_id, file_name=None):
    async with open_db() as db:
        await db.execute(
            "INSERT INTO items(kind,category,title,description,content,guide,video_file_id,apk_file_id,file_name) VALUES(?,?,?,?,?,?,?,?,?)",
            (kind, category or "", title, description or "", content or "", guide or "", video_file_id, apk_file_id, file_name),
        )
        await db.commit()

async def get_item(item_id):
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM items WHERE id=?", (item_id,)) as cur:
            return await cur.fetchone()

async def list_items(kind, category=None):
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        if category:
            q = "SELECT * FROM items WHERE kind=? AND category=? ORDER BY id DESC"
            args = (kind, category)
        else:
            q = "SELECT * FROM items WHERE kind=? ORDER BY id DESC"
            args = (kind,)
        async with db.execute(q, args) as cur:
            return await cur.fetchall()

async def send_tab_flat(target, kind):
    items = await list_items(kind)
    rows = [[InlineKeyboardButton(text=it["title"][:60], callback_data=f"viewitem:{it['id']}")] for it in items]
    rows.append([InlineKeyboardButton(text="🏠 Главное меню", callback_data="home")])
    text = f"{KINDS[kind]['emoji']} {KINDS[kind]['plural']}"
    if not items:
        text += "\n\nПока пусто."
    markup = InlineKeyboardMarkup(inline_keyboard=rows)
    if isinstance(target, Message):
        await target.answer(text, reply_markup=markup)
    else:
        await target.message.answer(text, reply_markup=markup)

async def send_tab_category(target, kind, category):
    items = await list_items(kind, category)
    rows = [[InlineKeyboardButton(text=it["title"][:60], callback_data=f"viewitem:{it['id']}")] for it in items]
    rows.append([InlineKeyboardButton(text="⬅️ К категориям", callback_data=f"tab:{kind}")])
    rows.append([InlineKeyboardButton(text="🏠 Главное меню", callback_data="home")])
    text = f"{KINDS[kind]['emoji']} {KINDS[kind]['plural']}: {CATEGORIES.get(category, category)}"
    if not items:
        text += "\n\nПока пусто."
    markup = InlineKeyboardMarkup(inline_keyboard=rows)
    if isinstance(target, Message):
        await target.answer(text, reply_markup=markup)
    else:
        await target.message.answer(text, reply_markup=markup)

async def send_item_view(bot: Bot, chat_id: int, item_id: int):
    item = await get_item(item_id)
    if not item:
        await bot.send_message(chat_id, "Элемент не найден.")
        return
    kind = item["kind"]
    async with open_db() as db:
        await db.execute("INSERT INTO user_events(user_id,event_type,item_id,details) VALUES(?,?,?,?)",(chat_id,"download",item_id,item["title"]))
        await db.execute("INSERT INTO user_events(user_id,event_type,item_id,details) VALUES(?,?,?,?)",(chat_id,"open_item",item_id,f"Открыл материал: {item['title']}"))
        await db.commit()

    if item["video_file_id"]:
        try:
            await bot.send_video(chat_id, item["video_file_id"], caption=f"🎥 Видео: {escape(item['title'])}")
        except Exception:
            logger.exception("Не удалось отправить видео элемента %s", item_id)
            await bot.send_message(chat_id, "⚠️ Не удалось отправить видео. Сообщите в поддержку.")
    if item["apk_file_id"]:
        try:
            await bot.send_document(chat_id, item["apk_file_id"], caption=f"📦 {file_label(item['file_name'])}: {escape(item['title'])}")
        except Exception:
            logger.exception("Не удалось отправить файл элемента %s", item_id)
            await bot.send_message(chat_id, "⚠️ Не удалось отправить файл. Сообщите в поддержку.")

    text = f"<b>{escape(item['title'])}</b>"
    if item["description"]:
        text += f"\n\n{escape(item['description'])}"
    if item["apk_file_id"] and item["file_name"]:
        text += f"\n\n📎 Файл: <code>{escape(item['file_name'])}</code>"
    if item["guide"]:
        text += f"\n\n<b>📘 Инструкция:</b>\n{escape(item['guide'])}"
    if item["content"]:
        text += f"\n\n<b>⚙️ Содержимое:</b>\n<pre>{escape(item['content'])}</pre>"

    if len(text) > 3900:
        content = f"{item['title']}\n\n{item['description'] or ''}\n\nИнструкция:\n{item['guide'] or ''}\n\nСодержимое:\n{item['content'] or ''}"
        file = BufferedInputFile(content.encode("utf-8"), filename=f"item_{item_id}.txt")
        await bot.send_document(chat_id, file, caption=f"📄 {item['title']}")
        text = f"<b>{escape(item['title'])}</b>\n\nТекст отправлен файлом .txt."

    back_cb = f"tabcat:{kind}:{item['category']}" if kind == "macro" else f"tab:{kind}"

    await bot.send_message(
        chat_id, text, parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Назад", callback_data=back_cb)],
            [InlineKeyboardButton(text="🏠 Главное меню", callback_data="home")],
        ]),
    )

# ---------- Общие команды ----------
@router.message(Command("start"))
async def cmd_start(message: Message, bot: Bot, state: FSMContext):
    await state.clear()
    await record_user(message.from_user)
    if not await is_subscribed(bot, message.from_user.id):
        await prompt_subscription(message)
    else:
        await message.answer("Выбери раздел:", reply_markup=kb_home())

@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext):
    if is_admin(message.from_user.id):
        await state.clear()
        role = get_admin_role(message.from_user.id)
        role_name = "👑 Суперадмин" if role == "superadmin" else "🛡 Модератор"
        await message.answer(f"🔐 Панель администратора\nРоль: {role_name}", reply_markup=kb_admin(message.from_user.id))

@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("Действие отменено.", reply_markup=kb_home())

@router.callback_query(F.data == "checksub")
async def check_subscription(callback: CallbackQuery, bot: Bot):
    if await is_subscribed(bot, callback.from_user.id):
        await callback.message.answer("✅ Подписка подтверждена!", reply_markup=kb_home())
    else:
        await callback.answer("Не вижу подписку на все каналы. Подпишись и попробуй снова.", show_alert=True)

@router.callback_query(F.data == "home")
async def home(callback: CallbackQuery, bot: Bot, state: FSMContext):
    await state.clear()
    if not await is_subscribed(bot, callback.from_user.id):
        await prompt_subscription(callback)
    else:
        await callback.message.answer("Выбери раздел:", reply_markup=kb_home())
    await callback.answer()

# ---------- Поддержка ----------
@router.message(StateFilter(None), Command("support"))
async def support_start(message: Message, state: FSMContext):
    await state.set_state(Support.text)
    await message.answer("🆘 Опиши свою проблему одним сообщением.\nДля отмены: /cancel")

@router.message(StateFilter(None), F.text == "🆘 Поддержка")
async def support_button(message: Message, state: FSMContext):
    await support_start(message, state)

SUPPORT_STATUSES = {"new": "🆕 Новое", "in_progress": "🛠 В работе", "closed": "✅ Закрыто"}
SUPPORT_FILTERS = {
    "new": ("🆕 Новые", "status='new'"),
    "wait": ("⏳ Неотвеченные", "status!='closed' AND last_direction='in'"),
    "work": ("🛠 В работе", "status='in_progress'"),
    "closed": ("✅ Закрытые", "status='closed'"),
}
SUPPORT_LIST_SIZE = 8
SUPPORT_HISTORY_SIZE = 5
SUPPORT_PREVIEW = 350  # 5 таких сообщений помещаются в лимит Telegram
SUPPORT_MEDIA = {"photo", "video", "document", "voice", "audio", "animation", "video_note", "sticker"}

def message_parts(message: Message):
    ctype = getattr(message.content_type, "value", message.content_type)
    file_id = None
    if ctype == "photo":
        file_id = message.photo[-1].file_id
    elif ctype in SUPPORT_MEDIA:
        file_id = getattr(message, ctype).file_id
    text = message.text or message.caption or ""
    if ctype == "document" and message.document.file_name:
        text = f"[{message.document.file_name}] {text}".strip()
    return ctype, file_id, text

async def db_fetch(sql, args=()):
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(sql, args) as cur:
            return await cur.fetchall()

async def get_ticket(ticket_id: int):
    rows = await db_fetch("SELECT * FROM support_tickets WHERE id=?", (ticket_id,))
    return rows[0] if rows else None

async def find_user_ticket(user_id: int):
    """Незакрытое обращение пользователя, а если его нет — последнее закрытое."""
    rows = await db_fetch(
        "SELECT * FROM support_tickets WHERE user_id=? ORDER BY (status!='closed') DESC, id DESC LIMIT 1", (user_id,))
    return rows[0] if rows else None

async def insert_support_message(db, ticket_id, direction, sender_id, message, text=None):
    ctype, file_id, body = message_parts(message)
    await db.execute(
        "INSERT INTO support_messages(ticket_id,direction,sender_id,text,content_type,file_id,chat_id,message_id) "
        "VALUES(?,?,?,?,?,?,?,?)",
        (ticket_id, direction, sender_id, body if text is None else text, ctype, file_id,
         message.chat.id, message.message_id))

async def save_user_message(message: Message) -> int:
    user = message.from_user
    async with open_db() as db:
        # OR IGNORE: уникальный индекс не даст создать второе открытое обращение
        # WHERE NOT EXISTS: чтобы номера обращений не пропускались
        await db.execute(
            "INSERT OR IGNORE INTO support_tickets(user_id) SELECT ? WHERE NOT EXISTS "
            "(SELECT 1 FROM support_tickets WHERE user_id=? AND status!='closed')", (user.id, user.id))
        async with db.execute("SELECT id FROM support_tickets WHERE user_id=? AND status!='closed'", (user.id,)) as cur:
            ticket_id = (await cur.fetchone())[0]
        await insert_support_message(db, ticket_id, "in", user.id, message)
        await db.execute(
            "UPDATE support_tickets SET user_name=?, username=?, unread=unread+1, last_direction='in', "
            "last_message_at=CURRENT_TIMESTAMP WHERE id=?",
            (user.full_name, user.username, ticket_id))
        await db.commit()
    return ticket_id

async def save_admin_reply(ticket_id: int, admin_id: int, message: Message, text=None):
    async with open_db() as db:
        await insert_support_message(db, ticket_id, "out", admin_id, message, text)
        await db.execute(
            "UPDATE support_tickets SET status=CASE WHEN status='closed' THEN status ELSE 'in_progress' END, "
            "unread=0, last_direction='out', admin_id=?, last_message_at=CURRENT_TIMESTAMP WHERE id=?",
            (admin_id, ticket_id))
        await db.commit()

def kb_user_support_reply():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✍️ Ответить поддержке", callback_data="sup_user_reply")]
    ])

async def deliver_support_reply(bot: Bot, target_id: int, message: Message):
    header = "📩 <b>Ответ поддержки:</b>"
    if message.text and len(message.text) <= 3900:
        await bot.send_message(target_id, f"{header}\n\n{escape(message.text)}", reply_markup=kb_user_support_reply())
        return
    await bot.send_message(target_id, header)
    await bot.copy_message(target_id, message.chat.id, message.message_id, reply_markup=kb_user_support_reply())

@router.message(Support.text)
async def support_send(message: Message, state: FSMContext, bot: Bot):
    text = (message.text or "").strip()
    # Кнопки меню не должны превращаться в обращения
    if text in [k["reply"] for k in KINDS.values()]:
        await state.clear()
        return await tab_message(message, bot)
    if text == IDEA_BUTTON:
        await state.clear()
        return await idea_start(message, state)
    if text in ("🆘 Поддержка", "/support"):
        return await message.answer("🆘 Опиши свою проблему одним сообщением.\nДля отмены: /cancel")
    try:
        ticket_id = await save_user_message(message)
    except Exception:
        logger.exception("Не удалось сохранить обращение")
        return await message.answer("❌ Не удалось принять сообщение. Попробуйте ещё раз или /cancel.")
    await state.clear()
    await message.answer(
        f"✅ Сообщение принято (обращение #{ticket_id}). Служба поддержки ответит вам здесь.\n"
        "Чтобы что-то добавить, снова нажмите «🆘 Поддержка».")

@router.callback_query(F.data == "sup_user_reply")
async def sup_user_reply(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(Support.text)
    await callback.message.answer("✍️ Напишите сообщение для службы поддержки.\nДля отмены: /cancel")
    await callback.answer()

# Кнопка из старых уведомлений, уже лежащих в чатах админов
@router.callback_query(F.data.startswith("sup_reply:"))
async def sup_reply_start(callback: CallbackQuery, state: FSMContext):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    try: target_id = int(callback.data.split(":")[1])
    except (ValueError, IndexError): return await callback.answer("Ошибка.", show_alert=True)
    await state.clear()
    await state.update_data(sup_reply_target=target_id)
    await state.set_state(SupportReply.text)
    await callback.message.answer(f"✏️ Введи ответ для пользователя <code>{target_id}</code>:\nДля отмены: /cancel")
    await callback.answer()

@router.message(SupportReply.text)
async def sup_reply_send(message: Message, state: FSMContext, bot: Bot):
    if not is_admin(message.from_user.id): return await state.clear()
    data = await state.get_data()
    target_id = data.get("sup_reply_target")
    if not target_id: return await state.clear()
    text = message.text or ""
    if text.startswith("/") or text in ("🆘 Поддержка", IDEA_BUTTON) or text in [k["reply"] for k in KINDS.values()]:
        return await message.answer("Это команда или кнопка меню, пользователю она не отправлена. Введи ответ или /cancel.")
    ticket_id = data.get("sup_ticket_id")
    if ticket_id:
        ticket = await get_ticket(ticket_id)
        if not ticket or ticket["status"] == "closed":
            await state.clear()
            return await message.answer("Обращение уже закрыто, ответ не отправлен. Сначала откройте его заново.")
    else:
        ticket = await find_user_ticket(target_id)
    await state.clear()
    try:
        await deliver_support_reply(bot, target_id, message)
    except Exception as e:
        return await message.answer(f"❌ Не удалось отправить: {escape(str(e))}")
    markup = None
    if ticket:
        await save_admin_reply(ticket["id"], message.from_user.id, message)
        markup = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="📄 К обращению", callback_data=f"tk:view:{ticket['id']}:0")],
            [InlineKeyboardButton(text="🎧 Поддержка", callback_data="tk:menu")],
        ])
    await message.answer("✅ Ответ отправлен.", reply_markup=markup)

@router.message(Command("reply"))
async def cmd_reply(message: Message, bot: Bot):
    if not is_admin(message.from_user.id): return
    parts = (message.text or "").split(maxsplit=2)
    if len(parts) < 3: return await message.answer("Использование: /reply USER_ID текст")
    try: target_id = int(parts[1])
    except ValueError: return await message.answer("ID должен быть числом.")
    try:
        await bot.send_message(target_id, f"📩 <b>Ответ поддержки:</b>\n\n{escape(parts[2])}", reply_markup=kb_user_support_reply())
    except Exception as e:
        return await message.answer(f"❌ Не удалось: {escape(str(e))}")
    ticket = await find_user_ticket(target_id)
    if ticket:
        await save_admin_reply(ticket["id"], message.from_user.id, message, text=parts[2])
    await message.answer("✅ Отправлено.")

# ---------- Поддержка: админ-раздел ----------
async def show_screen(callback: CallbackQuery, text: str, rows):
    markup = InlineKeyboardMarkup(inline_keyboard=rows)
    try:
        await callback.message.edit_text(text, reply_markup=markup)
    except TelegramBadRequest as e:
        if "message is not modified" not in str(e):
            await callback.message.answer(text, reply_markup=markup)

def short(value, limit):
    value = value or ""
    return value if len(value) <= limit else value[:limit] + "…"

async def support_menu_screen(callback: CallbackQuery):
    counts = {}
    for key, (_, where) in SUPPORT_FILTERS.items():
        counts[key] = (await db_fetch(f"SELECT COUNT(*) FROM support_tickets WHERE {where}"))[0][0]
    unread = (await db_fetch("SELECT COUNT(*) FROM support_tickets WHERE unread>0"))[0][0]
    rows = [[InlineKeyboardButton(text=f"{title} ({counts[key]})", callback_data=f"tk:list:{key}:0")]
            for key, (title, _) in SUPPORT_FILTERS.items()]
    rows.append([InlineKeyboardButton(text="🔄 Обновить", callback_data="tk:menu")])
    rows.append([InlineKeyboardButton(text="⬅️ В админку", callback_data="adm:open")])
    await show_screen(callback, f"🎧 <b>Поддержка</b>\n\nНовых: {counts['new']}\nС непрочитанными: {unread}", rows)

async def support_list_screen(callback: CallbackQuery, key: str, page: int):
    title, where = SUPPORT_FILTERS[key]
    total = (await db_fetch(f"SELECT COUNT(*) FROM support_tickets WHERE {where}"))[0][0]
    page = max(0, min(page, (total - 1) // SUPPORT_LIST_SIZE if total else 0))
    tickets = await db_fetch(
        f"SELECT t.*, (SELECT CASE WHEN m.text!='' THEN m.text ELSE '[' || m.content_type || ']' END "
        f"FROM support_messages m WHERE m.ticket_id=t.id ORDER BY m.id DESC LIMIT 1) AS preview "
        f"FROM support_tickets t WHERE {where} ORDER BY t.last_message_at DESC, t.id DESC LIMIT ? OFFSET ?",
        (SUPPORT_LIST_SIZE, page * SUPPORT_LIST_SIZE))
    lines = [f"<b>{title}</b> · {total}"]
    rows = []
    for t in tickets:
        mark = f"🔴{t['unread']} " if t["unread"] else ""
        name = short(t["user_name"], 30)
        uname = f" @{t['username']}" if t["username"] else ""
        lines.append(
            f"\n{mark}<b>#{t['id']}</b> {escape(name)}{escape(uname)} · <code>{t['user_id']}</code>\n"
            f"{SUPPORT_STATUSES[t['status']]} · создано {t['created_at']} · посл. {t['last_message_at']} UTC\n"
            f"💬 {escape(short(t['preview'], 80))}")
        rows.append([InlineKeyboardButton(text=f"{mark}#{t['id']} {name}"[:60], callback_data=f"tk:view:{t['id']}:0")])
    if not tickets:
        lines.append("\nПусто.")
    nav = []
    if page: nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"tk:list:{key}:{page-1}"))
    if (page + 1) * SUPPORT_LIST_SIZE < total: nav.append(InlineKeyboardButton(text="➡️", callback_data=f"tk:list:{key}:{page+1}"))
    if nav: rows.append(nav)
    rows.append([InlineKeyboardButton(text="🎧 Поддержка", callback_data="tk:menu")])
    await show_screen(callback, "\n".join(lines), rows)

async def support_ticket_screen(callback: CallbackQuery, ticket_id: int, page: int = 0):
    t = await get_ticket(ticket_id)
    if not t:
        return await callback.message.answer("Обращение не найдено.")
    total = (await db_fetch("SELECT COUNT(*) FROM support_messages WHERE ticket_id=?", (ticket_id,)))[0][0]
    page = max(0, min(page, (total - 1) // SUPPORT_HISTORY_SIZE if total else 0))
    messages = await db_fetch(
        "SELECT * FROM support_messages WHERE ticket_id=? ORDER BY id DESC LIMIT ? OFFSET ?",
        (ticket_id, SUPPORT_HISTORY_SIZE, page * SUPPORT_HISTORY_SIZE))
    uname = f" @{t['username']}" if t["username"] else ""
    lines = [
        f"📄 <b>Обращение #{ticket_id}</b> · {SUPPORT_STATUSES[t['status']]}",
        f"{escape(short(t['user_name'], 60))}{escape(uname)} · <code>{t['user_id']}</code>",
        f"Создано: {t['created_at']} UTC",
    ]
    if t["closed_at"]: lines.append(f"Закрыто: {t['closed_at']} UTC")
    if t["unread"]: lines.append(f"🔴 Непрочитанных: {t['unread']}")
    full = []
    for number, m in enumerate(reversed(messages), 1):
        who = "👤 Пользователь" if m["direction"] == "in" else f"🎧 Админ <code>{m['sender_id']}</code>"
        kind = "" if m["content_type"] == "text" else f"📎 [{m['content_type']}] "
        lines.append(f"\n<b>{number}.</b> {who} · {m['created_at']}\n{kind}{escape(short(m['text'], SUPPORT_PREVIEW))}")
        if m["content_type"] != "text" or len(m["text"]) > SUPPORT_PREVIEW:
            full.append(InlineKeyboardButton(text=f"🔎 {number}", callback_data=f"tk:msg:{m['id']}"))
    rows = [full] if full else []
    nav = []
    if (page + 1) * SUPPORT_HISTORY_SIZE < total: nav.append(InlineKeyboardButton(text="⬅️ Раньше", callback_data=f"tk:view:{ticket_id}:{page+1}"))
    if page: nav.append(InlineKeyboardButton(text="Позже ➡️", callback_data=f"tk:view:{ticket_id}:{page-1}"))
    if nav: rows.append(nav)
    if t["status"] == "closed":
        rows.append([InlineKeyboardButton(text="♻️ Открыть заново", callback_data=f"tk:reopen:{ticket_id}")])
    else:
        rows.append([InlineKeyboardButton(text="↩️ Ответить", callback_data=f"tk:reply:{ticket_id}")])
        actions = []
        if t["status"] != "in_progress": actions.append(InlineKeyboardButton(text="🛠 В работу", callback_data=f"tk:work:{ticket_id}"))
        actions.append(InlineKeyboardButton(text="✅ Закрыть", callback_data=f"tk:close:{ticket_id}"))
        rows.append(actions)
    if t["unread"]: rows.append([InlineKeyboardButton(text="👁 Прочитано", callback_data=f"tk:read:{ticket_id}")])
    rows.append([InlineKeyboardButton(text="🔄 Обновить", callback_data=f"tk:view:{ticket_id}:0"),
                 InlineKeyboardButton(text="🎧 Поддержка", callback_data="tk:menu")])
    await show_screen(callback, "\n".join(lines), rows)

async def send_support_message_full(callback: CallbackQuery, bot: Bot, message_db_id: int):
    found = await db_fetch("SELECT * FROM support_messages WHERE id=?", (message_db_id,))
    if not found:
        return await callback.message.answer("Сообщение не найдено.")
    m = found[0]
    chat_id = callback.from_user.id
    try:
        if m["file_id"]:
            await getattr(bot, f"send_{m['content_type']}")(chat_id, m["file_id"])
            if m["text"]: await bot.send_message(chat_id, escape(m["text"][:4000]))
        elif m["content_type"] == "text":
            await bot.send_message(chat_id, escape(m["text"]))
        else:
            await bot.copy_message(chat_id, m["chat_id"], m["message_id"])
    except Exception:
        logger.exception("Не удалось показать сообщение поддержки %s", message_db_id)
        await callback.message.answer("❌ Не удалось показать сообщение: возможно, оно удалено.")

@router.callback_query(F.data.startswith("tk:"))
async def support_admin(callback: CallbackQuery, state: FSMContext, bot: Bot):
    # Единая проверка прав для всех действий раздела (любая админ-роль)
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    parts = callback.data.split(":")
    try:
        action = parts[1]
        if action == "list":
            key, page = parts[2], int(parts[3])
            if key not in SUPPORT_FILTERS: raise ValueError(key)
        elif action != "menu":
            if action not in ("view", "msg", "reply", "read", "work", "close", "reopen"): raise ValueError(action)
            target = int(parts[2])
            page = int(parts[3]) if action == "view" else 0
    except (ValueError, IndexError):
        return await callback.answer("Некорректный запрос.", show_alert=True)

    await state.clear()  # уход из режима ответа, чтобы следующий текст не улетел пользователю
    if action == "menu":
        await support_menu_screen(callback)
    elif action == "list":
        await support_list_screen(callback, key, page)
    elif action == "view":
        await support_ticket_screen(callback, target, page)
    elif action == "msg":
        await send_support_message_full(callback, bot, target)
    else:
        t = await get_ticket(target)
        if not t: return await callback.answer("Не найдено.", show_alert=True)
        if t["status"] == "closed" and action in ("reply", "work", "close"):
            await callback.answer("Обращение уже закрыто.", show_alert=True)
            return await support_ticket_screen(callback, target)
        if action == "reply":
            await state.update_data(sup_reply_target=t["user_id"], sup_ticket_id=target)
            await state.set_state(SupportReply.text)
            await callback.message.answer(f"✏️ Введи ответ по обращению #{target} (текст или файл).\nДля отмены: /cancel")
            return await callback.answer()
        sql = {
            "read": "UPDATE support_tickets SET unread=0 WHERE id=?",
            "work": "UPDATE support_tickets SET status='in_progress' WHERE id=?",
            "close": "UPDATE support_tickets SET status='closed', unread=0, closed_at=CURRENT_TIMESTAMP WHERE id=?",
            "reopen": "UPDATE support_tickets SET status='in_progress', closed_at=NULL WHERE id=? AND status='closed'",
        }[action]
        try:
            async with open_db() as db:
                await db.execute(sql, (target,))
                await db.commit()
        except aiosqlite.IntegrityError:
            return await callback.answer("У пользователя уже есть другое открытое обращение.", show_alert=True)
        await audit_admin(callback.from_user.id, f"support_{action}", t["user_id"], f"обращение #{target}")
        if action == "close":
            try:
                await bot.send_message(t["user_id"], f"✅ Обращение #{target} закрыто. Если вопрос остался, нажмите «🆘 Поддержка».")
            except Exception:
                logger.warning("Не удалось уведомить пользователя о закрытии #%s", target)
        await support_ticket_screen(callback, target)
    await callback.answer()

# ---------- Предложка идей ----------
IDEA_BUTTON = "💡 Предложить идею"
IDEA_STATUSES = {"new": "🆕 Новые", "accepted": "👍 Принятые", "done": "✅ Реализованные", "rejected": "❌ Отклонённые"}
IDEA_DAILY_LIMIT = 5
IDEA_PAGE_SIZE = 8
IDEA_NOTICES = {
    "accepted": "👍 Ваша идея #{} принята.",
    "done": "✅ Ваша идея #{} реализована. Спасибо!",
    "rejected": "Ваша идея #{} отклонена. Спасибо за предложение!",
}

async def ideas_today(user_id: int) -> int:
    return (await db_fetch(
        "SELECT COUNT(*) FROM ideas WHERE user_id=? AND created_at>=datetime('now','-1 day')", (user_id,)))[0][0]

@router.message(StateFilter(None), Command("idea"))
@router.message(StateFilter(None), F.text == IDEA_BUTTON)
async def idea_start(message: Message, state: FSMContext):
    if await ideas_today(message.from_user.id) >= IDEA_DAILY_LIMIT:
        return await message.answer(f"За сутки можно отправить не больше {IDEA_DAILY_LIMIT} идей. Попробуйте позже.")
    await state.set_state(Idea.text)
    await message.answer("💡 Опиши идею одним сообщением (можно с фото или файлом).\nДля отмены: /cancel")

@router.message(Idea.text)
async def idea_send(message: Message, state: FSMContext, bot: Bot):
    text = (message.text or "").strip()
    if text in [k["reply"] for k in KINDS.values()]:
        await state.clear()
        return await tab_message(message, bot)
    if text == "🆘 Поддержка":
        await state.clear()
        return await support_start(message, state)
    if text.startswith("/") or text == IDEA_BUTTON:
        return await message.answer("Опиши идею сообщением или нажми /cancel.")
    ctype, file_id, body = message_parts(message)
    if ctype != "text" and ctype not in SUPPORT_MEDIA:
        return await message.answer("Отправь идею текстом, фото, видео или файлом.")
    user = message.from_user
    async with open_db() as db:
        cur = await db.execute(
            "INSERT INTO ideas(user_id,user_name,username,text,content_type,file_id) VALUES(?,?,?,?,?,?)",
            (user.id, user.full_name, user.username, body, ctype, file_id))
        await db.commit()
        idea_id = cur.lastrowid
    await state.clear()
    await message.answer(f"✅ Идея #{idea_id} принята на рассмотрение. Спасибо!")

async def ideas_menu_screen(callback: CallbackQuery):
    counts = dict(await db_fetch("SELECT status, COUNT(*) FROM ideas GROUP BY status"))
    rows = [[InlineKeyboardButton(text=f"{title} ({counts.get(key, 0)})", callback_data=f"idea:list:{key}:0")]
            for key, title in IDEA_STATUSES.items()]
    rows.append([InlineKeyboardButton(text="⬅️ В админку", callback_data="adm:open")])
    await show_screen(callback, "💡 <b>Идеи пользователей</b>", rows)

async def ideas_list_screen(callback: CallbackQuery, status: str, page: int):
    total = (await db_fetch("SELECT COUNT(*) FROM ideas WHERE status=?", (status,)))[0][0]
    page = max(0, min(page, (total - 1) // IDEA_PAGE_SIZE if total else 0))
    ideas = await db_fetch("SELECT * FROM ideas WHERE status=? ORDER BY id DESC LIMIT ? OFFSET ?",
                           (status, IDEA_PAGE_SIZE, page * IDEA_PAGE_SIZE))
    rows = [[InlineKeyboardButton(text=f"#{i['id']} {i['text'] or '[' + i['content_type'] + ']'}"[:60],
                                  callback_data=f"idea:view:{i['id']}")] for i in ideas]
    nav = []
    if page: nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"idea:list:{status}:{page-1}"))
    if (page + 1) * IDEA_PAGE_SIZE < total: nav.append(InlineKeyboardButton(text="➡️", callback_data=f"idea:list:{status}:{page+1}"))
    if nav: rows.append(nav)
    rows.append([InlineKeyboardButton(text="💡 Идеи", callback_data="idea:menu")])
    await show_screen(callback, f"<b>{IDEA_STATUSES[status]}</b> · {total}" + ("" if ideas else "\n\nПусто."), rows)

async def idea_view_screen(callback: CallbackQuery, idea):
    uname = f" @{idea['username']}" if idea["username"] else ""
    body = idea["text"]
    if len(body) > 3000: body = body[:1500] + "…"
    text = (f"💡 <b>Идея #{idea['id']}</b> · {IDEA_STATUSES[idea['status']]}\n"
            f"{escape(idea['user_name'] or '')}{escape(uname)} · <code>{idea['user_id']}</code>\n"
            f"{idea['created_at']} UTC\n\n{escape(body)}")
    rows = []
    if idea["file_id"] or len(idea["text"]) > 3000:
        rows.append([InlineKeyboardButton(text="🔎 Показать полностью", callback_data=f"idea:full:{idea['id']}")])
    buttons = {"accepted": "👍 Принять", "done": "✅ Реализована", "rejected": "❌ Отклонить"}
    rows.extend([[InlineKeyboardButton(text=label, callback_data=f"idea:{key}:{idea['id']}")]
                 for key, label in buttons.items() if key != idea["status"]])
    rows.append([InlineKeyboardButton(text="⬅️ К списку", callback_data=f"idea:list:{idea['status']}:0")])
    await show_screen(callback, text, rows)

@router.callback_query(F.data.startswith("idea:"))
async def ideas_admin(callback: CallbackQuery, state: FSMContext, bot: Bot):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    parts = callback.data.split(":")
    await state.clear()
    try:
        action = parts[1]
        if action == "menu":
            await ideas_menu_screen(callback)
        elif action == "list":
            if parts[2] not in IDEA_STATUSES: raise ValueError(parts[2])
            await ideas_list_screen(callback, parts[2], int(parts[3]))
        else:
            if action not in ("view", "full", *IDEA_NOTICES): raise ValueError(action)
            idea_id = int(parts[2])
            found = await db_fetch("SELECT * FROM ideas WHERE id=?", (idea_id,))
            if not found: return await callback.answer("Не найдено.", show_alert=True)
            idea = found[0]
            if action == "view":
                await idea_view_screen(callback, idea)
            elif action == "full":
                if idea["file_id"]:
                    await getattr(bot, f"send_{idea['content_type']}")(callback.from_user.id, idea["file_id"])
                if idea["text"]:
                    await bot.send_message(callback.from_user.id, escape(idea["text"][:4000]))
            else:
                async with open_db() as db:
                    cur = await db.execute(
                        "UPDATE ideas SET status=?, admin_id=?, decided_at=CURRENT_TIMESTAMP WHERE id=? AND status!=?",
                        (action, callback.from_user.id, idea_id, action))
                    await db.commit()
                if cur.rowcount:  # повторное нажатие не шлёт уведомление дважды
                    await audit_admin(callback.from_user.id, f"idea_{action}", idea["user_id"], f"идея #{idea_id}")
                    try:
                        await bot.send_message(idea["user_id"], IDEA_NOTICES[action].format(idea_id))
                    except Exception:
                        logger.warning("Не удалось уведомить автора идеи #%s", idea_id)
                await idea_view_screen(callback, (await db_fetch("SELECT * FROM ideas WHERE id=?", (idea_id,)))[0])
    except (ValueError, IndexError):
        return await callback.answer("Некорректный запрос.", show_alert=True)
    await callback.answer()

# ---------- Пользовательские вкладки ----------
@router.message(StateFilter(None), F.text.in_([k["reply"] for k in KINDS.values()]))
async def tab_message(message: Message, bot: Bot):
    if not await is_subscribed(bot, message.from_user.id): return await prompt_subscription(message)
    kind = {k["reply"]: kind for kind, k in KINDS.items()}[message.text]
    if kind == "macro":
        await message.answer(f"{KINDS[kind]['emoji']} {KINDS[kind]['plural']} — выбери категорию:", reply_markup=kb_tab_categories(kind))
    else:
        await send_tab_flat(message, kind)

@router.callback_query(F.data.startswith("tab:"))
async def tab_cb(callback: CallbackQuery, bot: Bot):
    kind = callback.data.split(":", 1)[1]
    if kind not in KINDS: return await callback.answer("Ошибка.", show_alert=True)
    if not await is_subscribed(bot, callback.from_user.id):
        await prompt_subscription(callback)
    else:
        if kind == "macro":
            await callback.message.answer(f"{KINDS[kind]['emoji']} {KINDS[kind]['plural']} — выбери категорию:", reply_markup=kb_tab_categories(kind))
        else:
            await send_tab_flat(callback, kind)
    await callback.answer()

@router.callback_query(F.data.startswith("tabcat:"))
async def tabcat_cb(callback: CallbackQuery, bot: Bot):
    parts = callback.data.split(":")
    if len(parts) < 3: return await callback.answer("Ошибка.", show_alert=True)
    kind, category = parts[1], parts[2]
    if not await is_subscribed(bot, callback.from_user.id):
        await prompt_subscription(callback)
        await callback.answer()
        return
    if kind == "macro" and category in CATEGORIES: await send_tab_category(callback, kind, category)
    else: await send_tab_flat(callback, kind)
    await callback.answer()

@router.callback_query(F.data.startswith("viewitem:"))
async def viewitem_cb(callback: CallbackQuery, bot: Bot):
    try: item_id = int(callback.data.split(":")[1])
    except: return await callback.answer("Ошибка.", show_alert=True)
    if not await is_subscribed(bot, callback.from_user.id): await prompt_subscription(callback)
    else: await send_item_view(bot, callback.from_user.id, item_id)
    await callback.answer()

# ---------- Админка: общее ----------
@router.callback_query(F.data == "adm:open")
async def admin_open(callback: CallbackQuery, state: FSMContext):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    await state.clear()
    role = get_admin_role(callback.from_user.id)
    role_name = "👑 Суперадмин" if role == "superadmin" else "🛡 Модератор"
    await callback.message.answer(f"🔐 Панель администратора\nРоль: {role_name}", reply_markup=kb_admin(callback.from_user.id))
    await callback.answer()

# ---------- Восстановление файлов ----------
@router.callback_query(F.data == "adm:restore_files")
async def restore_files(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await callback.answer("⏳ Ищу файлы…")
    async with open_db() as db:
        async with db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='macros'") as cur:
            if not await cur.fetchone(): return await callback.message.answer("Старая таблица 'macros' не найдена.")
        async with db.execute("PRAGMA table_info(macros)") as cur:
            cols = [row[1] for row in await cur.fetchall()]
        has_apk = "apk_file_id" in cols
        has_tut = "tutorial_file_id" in cols
        if not has_apk and not has_tut: return await callback.message.answer("В старой таблице нет колонок для видео или APK.")
        
        old_db = await raw_connect()
        old_db.row_factory = aiosqlite.Row
        q = "SELECT title, "
        if has_tut: q += "tutorial_file_id, "
        if has_apk: q += "apk_file_id "
        q = q.rstrip(", ") + " FROM macros"
        async with old_db.execute(q) as cur: old_macros = await cur.fetchall()
            
        restored = 0
        for m in old_macros:
            vid = m["tutorial_file_id"] if has_tut else None
            apk = m["apk_file_id"] if has_apk else None
            if vid or apk:
                async with db.execute("UPDATE items SET video_file_id=COALESCE(video_file_id, ?), apk_file_id=COALESCE(apk_file_id, ?) WHERE kind='macro' AND title=?", (vid, apk, m["title"])) as update_cur:
                    if update_cur.rowcount > 0: restored += update_cur.rowcount
        await db.commit()
        await old_db.close()
    await callback.message.answer(f"✅ Восстановление завершено.\nОбновлено макросов: {restored}", reply_markup=kb_admin(callback.from_user.id))

@router.callback_query(F.data.startswith("adm:kind:"))
async def admin_kind(callback: CallbackQuery, state: FSMContext):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    kind = callback.data.split(":")[2]
    await state.clear()
    await callback.message.answer(f"{KINDS[kind]['emoji']} <b>{KINDS[kind]['plural']}</b>\n\nЧто сделать?", reply_markup=kb_admin_kind(kind))
    await callback.answer()

# ---------- Рассылка ----------
async def do_broadcast(bot: Bot, from_chat_id: int, message_id: int):
    async with open_db() as db:
        async with db.execute("SELECT user_id FROM users") as cur:
            user_ids = [row[0] for row in await cur.fetchall()]
    success = 0
    failed = 0
    for uid in user_ids:
        try:
            await bot.copy_message(chat_id=uid, from_chat_id=from_chat_id, message_id=message_id)
            success += 1
        except TelegramRetryAfter as exc:
            await asyncio.sleep(exc.retry_after)
            try:
                await bot.copy_message(chat_id=uid, from_chat_id=from_chat_id, message_id=message_id)
                success += 1
            except Exception:
                failed += 1
                logger.debug("Рассылка: не доставлено user=%s", uid, exc_info=True)
        except Exception:
            failed += 1
            logger.debug("Рассылка: не доставлено user=%s", uid, exc_info=True)
        await asyncio.sleep(0.05)
    logger.info("Рассылка завершена: доставлено %s, не доставлено %s", success, failed)
    return success, failed

@router.callback_query(F.data == "adm:broadcast")
async def broadcast_start(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Только для суперадминов.", show_alert=True)
    await state.clear()
    await state.set_state(Broadcast.message)
    await callback.message.answer("📢 <b>Рассылка</b>\n\nОтправь сообщение для всех пользователей.\nДля отмены: /cancel")
    await callback.answer()

@router.message(Broadcast.message)
async def broadcast_preview(message: Message, state: FSMContext):
    if not is_superadmin(message.from_user.id): return await state.clear()
    await state.update_data(broadcast_chat_id=message.chat.id, broadcast_message_id=message.message_id)
    async with open_db() as db:
        async with db.execute("SELECT COUNT(*) FROM users") as cur: total = (await cur.fetchone())[0]
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"✅ Отправить {total} пользователям", callback_data="broadcast:confirm")],
        [InlineKeyboardButton(text="❌ Отмена", callback_data="broadcast:cancel")],
    ])
    await message.answer(f"📢 Будет разослано <b>{total}</b> пользователям.\n\nОтправляем?", reply_markup=kb)

@router.callback_query(F.data == "broadcast:confirm")
async def broadcast_confirm(callback: CallbackQuery, state: FSMContext, bot: Bot):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    data = await state.get_data()
    await state.clear()
    await callback.message.answer("📤 Рассылка запущена…")
    success, failed = await do_broadcast(bot, data.get("broadcast_chat_id"), data.get("broadcast_message_id"))
    await callback.message.answer(f"✅ Рассылка завершена.\nОтправлено: {success}\nНе доставлено: {failed}", reply_markup=kb_admin(callback.from_user.id))
    await callback.answer()

@router.callback_query(F.data == "broadcast:cancel")
async def broadcast_cancel(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await state.clear()
    await callback.message.answer("❌ Рассылка отменена.", reply_markup=kb_admin(callback.from_user.id))
    await callback.answer()

# ---------- Добавление контента ----------
@router.callback_query(F.data.startswith("adm:add:"))
async def admin_add_start(callback: CallbackQuery, state: FSMContext):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    kind = callback.data.split(":")[2]
    await state.clear()
    await state.update_data(kind=kind)
    if kind == "macro":
        await state.set_state(AddItem.category)
        await callback.message.answer(f"Выбери категорию для «{KINDS[kind]['name']}»:", reply_markup=kb_categories_for_add(kind))
    else:
        await state.update_data(category="")
        await state.set_state(AddItem.title)
        await callback.message.answer(f"Введи название для «{KINDS[kind]['name']}»:")
    await callback.answer()

@router.callback_query(AddItem.category, F.data.startswith("addcat:"))
async def add_category(callback: CallbackQuery, state: FSMContext):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    parts = callback.data.split(":")
    kind, category = parts[1], parts[2]
    await state.update_data(category=category, kind=kind)
    await state.set_state(AddItem.title)
    await callback.message.answer(f"Введи название для «{KINDS[kind]['name']}»:")
    await callback.answer()

@router.message(AddItem.title)
async def add_title(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    if not message.text or not message.text.strip(): return await message.answer("Введи название текстом.")
    await state.update_data(title=message.text.strip())
    await state.set_state(AddItem.description)
    await message.answer("Введи описание или /skip:")

@router.message(AddItem.description)
async def add_description(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    await state.update_data(description="" if (message.text or "").strip() == "/skip" else (message.text or "").strip())
    data = await state.get_data()
    kind = data.get("kind")
    
    # И для макроса, и для приложения, и для туториала спрашиваем видео первым
    await state.set_state(AddItem.video)
    if kind == "tutorial":
        await message.answer("🎥 Отправь видео прямо в Telegram (обязательно):")
    else:
        await message.answer("🎥 Отправь видео (или /skip):")

# --- ВИДЕО (для всех типов) ---
@router.message(AddItem.video, F.video)
async def add_video(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    await state.update_data(video_file_id=message.video.file_id)
    await state.set_state(AddItem.apk)
    kind = (await state.get_data()).get("kind")
    await message.answer(f"✅ Видео принято! Теперь отправь {file_prompt(kind)} (или /skip).")

@router.message(AddItem.video, F.document)
async def add_video_doc(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    doc = message.document
    if (doc.mime_type or "").startswith("video/") or (doc.file_name or "").lower().endswith((".mp4", ".mov", ".m4v", ".webm")):
        await state.update_data(video_file_id=doc.file_id)
        await state.set_state(AddItem.apk)
        kind = (await state.get_data()).get("kind")
        await message.answer(f"✅ Видео-файл принят! Теперь отправь {file_prompt(kind)} (или /skip).")
    else:
        await message.answer("Это не видео. Отправь видео или /skip.")

@router.message(AddItem.video, F.text == "/skip")
async def add_video_skip(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    await state.update_data(video_file_id=None)
    await state.set_state(AddItem.apk)
    kind = (await state.get_data()).get("kind")
    await message.answer(f"Видео пропущено. Теперь отправь {file_prompt(kind)} (или /skip).")

@router.message(AddItem.video)
async def add_video_invalid(message: Message, state: FSMContext):
    await message.answer("Отправь видео или /skip.")

# --- APK (для всех типов) ---
@router.message(AddItem.apk, F.document)
async def add_apk(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    doc = message.document
    kind = (await state.get_data()).get("kind")
    extensions = allowed_extensions(kind)
    if not (doc.file_name or "").lower().endswith(extensions):
        return await message.answer(f"Нужен файл с расширением {', '.join(extensions)} или /skip.")
    await state.update_data(apk_file_id=doc.file_id, file_name=doc.file_name)
    
    data = await state.get_data()
    if data.get("kind") == "macro":
        await state.set_state(AddItem.content)
        await message.answer("✅ APK принят! Теперь отправь текст макроса.")
    else:
        await state.set_state(AddItem.guide)
        await message.answer(f"✅ {file_label(doc.file_name)} принят: <code>{escape(doc.file_name)}</code>\nВведи инструкцию или /skip.")

@router.message(AddItem.apk, F.text == "/skip")
async def add_apk_skip(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    await state.update_data(apk_file_id=None, file_name=None)
    data = await state.get_data()
    if data.get("kind") == "macro":
        await state.set_state(AddItem.content)
        await message.answer("APK пропущен. Теперь отправь текст макроса.")
    else:
        await state.set_state(AddItem.guide)
        await message.answer("Файл пропущен. Введи инструкцию или /skip.")

@router.message(AddItem.apk)
async def add_apk_invalid(message: Message, state: FSMContext):
    kind = (await state.get_data()).get("kind")
    await message.answer(f"Отправь {file_prompt(kind)} документом или /skip.")

# --- ТЕКСТ МАКРОСА ---
@router.message(AddItem.content, F.document)
async def add_content_document(message: Message, state: FSMContext, bot: Bot):
    if not is_admin(message.from_user.id): return await state.clear()
    doc = message.document
    if not (doc.file_name or "").lower().endswith(".txt"): return await message.answer("Нужен файл .txt.")
    tg_file = await bot.get_file(doc.file_id)
    buffer = io.BytesIO()
    await bot.download_file(tg_file.file_path, destination=buffer)
    await state.update_data(content=buffer.getvalue().decode("utf-8", errors="replace"))
    await state.set_state(AddItem.guide)
    await message.answer("Введи инструкцию по установке или /skip:")

@router.message(AddItem.content)
async def add_content(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    if not message.text: return await message.answer("Отправь текст макроса или файл .txt.")
    await state.update_data(content=message.text)
    await state.set_state(AddItem.guide)
    await message.answer("Введи инструкцию по установке или /skip:")

@router.message(AddItem.guide)
async def add_guide(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    data = await state.get_data()
    kind = data.get("kind")
    guide = "" if (message.text or "").strip() == "/skip" else (message.text or "").strip()
    await add_item(
        kind=kind, category=data.get("category", ""), title=data["title"], 
        description=data.get("description", ""), content=data.get("content", ""), guide=guide, 
        video_file_id=data.get("video_file_id"), apk_file_id=data.get("apk_file_id"),
        file_name=data.get("file_name")
    )
    await state.clear()
    await message.answer(f"✅ {KINDS[kind]['name']} сохранён!", reply_markup=kb_admin_kind(kind))

# ---------- Списки / Удаление / Редактирование ----------
@router.callback_query(F.data.startswith("adm:list:"))
async def admin_list(callback: CallbackQuery):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    kind = callback.data.split(":")[2]
    items = await list_items(kind)
    if not items: text = f"{KINDS[kind]['emoji']} {KINDS[kind]['plural']} — пока пусто."
    else:
        lines = [f"{KINDS[kind]['emoji']} <b>{KINDS[kind]['plural']} ({len(items)}):</b>"]
        for it in items:
            cat = CATEGORIES.get(it["category"], it["category"]) if kind == "macro" else ""
            prefix = f"{cat}: " if cat else ""
            lines.append(f"#{it['id']} — {prefix}{escape(it['title'])}")
        text = "\n".join(lines)
    await callback.message.answer(text, reply_markup=kb_admin_kind(kind))
    await callback.answer()

@router.callback_query(F.data.startswith("adm:del:"))
async def admin_delete_list(callback: CallbackQuery):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    kind = callback.data.split(":")[2]
    items = await list_items(kind)
    buttons = [[InlineKeyboardButton(text=f"🗑 #{it['id']} {it['title']}"[:60], callback_data=f"delitem:{it['id']}")] for it in items]
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=f"adm:kind:{kind}")])
    await callback.message.answer("Выбери для удаления:" if items else "Пусто.", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()

@router.callback_query(F.data.startswith("delitem:"))
async def delete_item(callback: CallbackQuery):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    item_id = int(callback.data.split(":")[1])
    item = await get_item(item_id)
    if not item: return await callback.answer("Не найдено.", show_alert=True)
    async with open_db() as db:
        await db.execute("DELETE FROM items WHERE id=?", (item_id,))
        await db.commit()
    await callback.message.answer(f"✅ Удалено #{item_id}.", reply_markup=kb_admin_kind(item["kind"]))
    await callback.answer()

@router.callback_query(F.data.startswith("adm:edit:"))
async def admin_edit_list(callback: CallbackQuery):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    kind = callback.data.split(":")[2]
    items = await list_items(kind)
    buttons = [[InlineKeyboardButton(text=f"✏️ #{it['id']} {it['title']}"[:60], callback_data=f"edititem:{it['id']}")] for it in items]
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=f"adm:kind:{kind}")])
    await callback.message.answer("Выбери для изменения:" if items else "Пусто.", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()

@router.callback_query(F.data.startswith("edititem:"))
async def edit_item_choose(callback: CallbackQuery, state: FSMContext):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    item_id = int(callback.data.split(":")[1])
    item = await get_item(item_id)
    if not item: return await callback.answer("Не найдено.", show_alert=True)
    kind = item["kind"]
    await state.update_data(edit_item_id=item_id, edit_kind=kind)
    
    # Теперь кнопки видео и APK есть У ВСЕХ типов
    buttons = [
        [InlineKeyboardButton(text="Название", callback_data=f"editfield:{item_id}:title"), 
         InlineKeyboardButton(text="Описание", callback_data=f"editfield:{item_id}:description")],
        [InlineKeyboardButton(text="Заменить видео", callback_data=f"editfield:{item_id}:video")],
        [InlineKeyboardButton(text="Заменить файл (APK/ZIP/LUA)" if kind == "app" else "Заменить APK", callback_data=f"editfield:{item_id}:apk")],
    ]
    # Текст есть только у макроса
    if kind == "macro": 
        buttons.insert(1, [InlineKeyboardButton(text="Текст макроса", callback_data=f"editfield:{item_id}:content")])
    
    buttons.append([InlineKeyboardButton(text="Инструкция", callback_data=f"editfield:{item_id}:guide")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=f"adm:kind:{kind}")])
    
    await callback.message.answer("Что изменить?", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()

@router.callback_query(F.data.startswith("editfield:"))
async def edit_field(callback: CallbackQuery, state: FSMContext):
    if not is_admin(callback.from_user.id): return await callback.answer("Нет доступа.", show_alert=True)
    parts = callback.data.split(":")
    item_id = int(parts[1])
    field = parts[2]
    item = await get_item(item_id)
    if not item: return await callback.answer("Не найдено.", show_alert=True)
    await state.update_data(edit_item_id=item_id, edit_field=field, edit_kind=item["kind"])
    await state.set_state(EditItem.value)
    if field == "video": await callback.message.answer("Отправь новое видео (или /skip).")
    elif field == "apk": await callback.message.answer(f"Отправь новый {file_prompt(item['kind'])} (или /skip).")
    else: await callback.message.answer("Отправь новое значение текстом.")
    await callback.answer()

@router.message(EditItem.value, F.video)
async def edit_value_video(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    data = await state.get_data()
    if data.get("edit_field") != "video": return await message.answer("Для выбранного поля отправь текст.")
    async with open_db() as db:
        await db.execute("UPDATE items SET video_file_id=? WHERE id=?", (message.video.file_id, data["edit_item_id"]))
        await db.commit()
    kind = data["edit_kind"]
    await state.clear()
    await message.answer("✅ Видео обновлено.", reply_markup=kb_admin_kind(kind))

@router.message(EditItem.value, F.document)
async def edit_value_document(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    data = await state.get_data()
    field = data.get("edit_field")
    item_id = data.get("edit_item_id")
    doc = message.document
    
    if field == "apk":
        extensions = allowed_extensions(data.get("edit_kind"))
        if not (doc.file_name or "").lower().endswith(extensions): return await message.answer(f"Нужен файл {', '.join(extensions)}.")
        async with open_db() as db:
            await db.execute("UPDATE items SET apk_file_id=?, file_name=? WHERE id=?", (doc.file_id, doc.file_name, item_id))
            await db.commit()
    elif field == "video":
        if not ((doc.mime_type or "").startswith("video/") or (doc.file_name or "").lower().endswith((".mp4", ".mov", ".m4v", ".webm"))): return await message.answer("Нужен видео-файл.")
        async with open_db() as db:
            await db.execute("UPDATE items SET video_file_id=? WHERE id=?", (doc.file_id, item_id))
            await db.commit()
    else:
        return await message.answer("Для выбранного поля отправь текст.")
        
    kind = data["edit_kind"]
    await state.clear()
    await message.answer("✅ Файл обновлён.", reply_markup=kb_admin_kind(kind))

@router.message(EditItem.value)
async def edit_value(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return await state.clear()
    data = await state.get_data()
    field = data.get("edit_field")
    item_id = data.get("edit_item_id")
    kind = data.get("edit_kind")
    value = (message.text or "").strip()
    
    if field in ("video", "apk"):
        if value == "/skip":
            col = "video_file_id" if field == "video" else "apk_file_id"
            async with open_db() as db:
                await db.execute(f"UPDATE items SET {col}=NULL WHERE id=?", (item_id,))
                if field == "apk":
                    await db.execute("UPDATE items SET file_name=NULL WHERE id=?", (item_id,))
                await db.commit()
            await state.clear()
            await message.answer("✅ Файл удалён.", reply_markup=kb_admin_kind(kind))
        else:
            await message.answer("Отправь файл (или /skip).")
        return
        
    if field not in {"title", "description", "content", "guide"} or not value:
        return await message.answer("Отправь непустой текст.")
    async with open_db() as db:
        await db.execute(f"UPDATE items SET {field}=? WHERE id=?", (value, item_id))
        await db.commit()
    await state.clear()
    await message.answer("✅ Изменено.", reply_markup=kb_admin_kind(kind))

# ---------- Каналы ----------
@router.callback_query(F.data == "adm:channels")
async def channels_menu(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Только для суперадминов.", show_alert=True)
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM channels ORDER BY id") as cur:
            channels = await cur.fetchall()
    buttons = []
    for ch in channels:
        status = "🟢" if ch["active"] else "⚪"
        buttons.append([InlineKeyboardButton(text=f"{status} #{ch['id']} {ch['title']}"[:60], callback_data=f"togglech:{ch['id']}")])
    buttons.extend([
        [InlineKeyboardButton(text="➕ Добавить канал", callback_data="ch:add")],
        [InlineKeyboardButton(text="🗑 Удалить канал", callback_data="ch:delete_list")],
        [InlineKeyboardButton(text="🩺 Проверить права бота", callback_data="ch:check_perms")],
        [InlineKeyboardButton(text="⬅️ В админку", callback_data="adm:open")],
    ])
    await callback.message.answer("Каналы подписки (нажми, чтобы включить/выключить):", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()

@router.callback_query(F.data == "ch:check_perms")
async def check_channel_perms(callback: CallbackQuery, bot: Bot):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    channels = await get_active_channels()
    if not channels: return await callback.message.answer("Нет активных каналов.")
    msg = "🩺 <b>Проверка прав бота в каналах:</b>\n\n"
    for ch in channels:
        try:
            bot_member = await bot.get_chat_member(ch["chat_id"], bot.id)
            if bot_member.status in ("administrator", "creator"): msg += f"✅ {ch['title']} (<code>{ch['chat_id']}</code>) — OK\n"
            else: msg += f"⚠️ {ch['title']} (<code>{ch['chat_id']}</code>) — Бот НЕ админ (статус: {bot_member.status})\n"
        except Exception as e:
            msg += f"❌ {ch['title']} (<code>{ch['chat_id']}</code>) — Ошибка: {escape(str(e))}\n"
    msg += "\n⚠️ <b>Внимание!</b> Бот обязан быть администратором для проверки подписки."
    await callback.message.answer(msg)
    await callback.answer()

@router.callback_query(F.data.startswith("togglech:"))
async def toggle_channel(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    channel_id = int(callback.data.split(":")[1])
    async with open_db() as db:
        await db.execute("UPDATE channels SET active=CASE WHEN active=1 THEN 0 ELSE 1 END WHERE id=?", (channel_id,))
        await db.commit()
    await callback.answer("Статус канала изменён.")
    await channels_menu(callback)

@router.callback_query(F.data == "ch:add")
async def channel_add_start(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await state.clear()
    await state.set_state(AddChannel.title)
    await callback.message.answer("Введи название канала:")
    await callback.answer()

@router.message(AddChannel.title)
async def channel_add_title(message: Message, state: FSMContext):
    if not is_superadmin(message.from_user.id): return await state.clear()
    await state.update_data(title=(message.text or "").strip())
    await state.set_state(AddChannel.chat_id)
    await message.answer("Введи @username канала или chat_id (например, @mychannel):")

@router.message(AddChannel.chat_id)
async def channel_add_chat_id(message: Message, state: FSMContext):
    if not is_superadmin(message.from_user.id): return await state.clear()
    await state.update_data(chat_id=(message.text or "").strip())
    await state.set_state(AddChannel.url)
    await message.answer("Введи ссылку подписки, например https://t.me/mychannel:")

@router.message(AddChannel.url)
async def channel_add_url(message: Message, state: FSMContext):
    if not is_superadmin(message.from_user.id): return await state.clear()
    url = (message.text or "").strip()
    if not url.startswith("https://t.me/"): return await message.answer("Нужна ссылка формата https://t.me/...")
    data = await state.get_data()
    async with open_db() as db:
        await db.execute("INSERT INTO channels(title,chat_id,url,active) VALUES(?,?,?,1)", (data["title"], data["chat_id"], url))
        await db.commit()
    await state.clear()
    await message.answer("✅ Канал добавлен.", reply_markup=kb_admin(message.from_user.id))

@router.callback_query(F.data == "ch:delete_list")
async def channel_delete_list(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT id,title FROM channels ORDER BY id") as cur: rows = await cur.fetchall()
    buttons = [[InlineKeyboardButton(text=f"🗑 #{r['id']} {r['title']}"[:60], callback_data=f"delch:{r['id']}")] for r in rows]
    buttons.append([InlineKeyboardButton(text="⬅️ К каналам", callback_data="adm:channels")])
    await callback.message.answer("Выбери канал для удаления:", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()

@router.callback_query(F.data.startswith("delch:"))
async def channel_delete(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    channel_id = int(callback.data.split(":")[1])
    async with open_db() as db:
        await db.execute("DELETE FROM channels WHERE id=?", (channel_id,))
        await db.commit()
    await callback.answer("Канал удалён.")
    await channels_menu(callback)

# ---------- Пользователи ----------
@router.callback_query(F.data == "adm:users")
async def users_menu(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Только для суперадминов.", show_alert=True)
    await state.clear()
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📊 Дашборд", callback_data="ux:dashboard")],
        [InlineKeyboardButton(text="🔎 Глобальный поиск", callback_data="ux:search")],
        [InlineKeyboardButton(text="👥 Все пользователи", callback_data="ux:list:0")],
        [InlineKeyboardButton(text="📥 Полная выписка CSV", callback_data="mass:export")],
        [InlineKeyboardButton(text="📜 История действий", callback_data="ux:logs")],
        [InlineKeyboardButton(text="📋 Последние пользователи", callback_data="users:list")],
        [InlineKeyboardButton(text="🚫 Забанить по ID", callback_data="users:ban"), InlineKeyboardButton(text="🚫 Забанить по @username", callback_data="users:ban_username")],
        [InlineKeyboardButton(text="✅ Разбанить по ID", callback_data="users:unban"), InlineKeyboardButton(text="⛔ Список забаненных", callback_data="users:banned")],
        [InlineKeyboardButton(text="⚙️ Массовые действия", callback_data="users:mass")],
        [InlineKeyboardButton(text="⬅️ В админку", callback_data="adm:open")],
    ])
    await callback.message.answer("👥 <b>Управление пользователями</b>", reply_markup=keyboard)
    await callback.answer()

async def build_user_profile(target_id: int):
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM users WHERE user_id=?", (target_id,)) as cur: user = await cur.fetchone()
        async with db.execute("SELECT * FROM banned_users WHERE user_id=?", (target_id,)) as cur: ban = await cur.fetchone()
    if not user: return None, None
    is_adm = is_admin(target_id)
    text = f"👤 <b>Профиль</b>\n\nИмя: {escape(user['first_name'] or 'Без имени')}\n"
    if user["username"]: text += f"Username: @{escape(user['username'])}\n"
    text += f"ID: <code>{user['user_id']}</code>\nЗашёл: {user['joined_at'] or '—'}\n"
    if "last_seen" in user.keys() and user["last_seen"]: text += f"Активен: {user['last_seen']}\n"
    if is_adm: text += f"\n👑 Администратор: {get_admin_role(target_id)}\n"
    text += f"\n⛔ <b>Забанен</b>\nПричина: {escape(ban['reason'] or 'не указана')}\n" if ban else "\n✅ Не забанен\n"
    buttons = []
    if not is_adm: buttons.append([InlineKeyboardButton(text="✅ Разбанить" if ban else "🚫 Забанить", callback_data=f"user_unban:{target_id}" if ban else f"user_ban:{target_id}")])
    buttons.append([InlineKeyboardButton(text="✉️ Написать", callback_data=f"user_msg:{target_id}")])
    buttons.append([InlineKeyboardButton(text="⬅️ К пользователям", callback_data="users:list")])
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)

@router.callback_query(F.data.startswith("user_profile:"))
async def user_profile(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    target_id = int(callback.data.split(":")[1])
    text, markup = await build_user_profile(target_id)
    if not text: return await callback.answer("Не найден.", show_alert=True)
    await callback.message.answer(text, reply_markup=markup)
    await callback.answer()

async def _refresh_profile(callback: CallbackQuery, target_id: int):
    text, markup = await build_user_profile(target_id)
    if text:
        try: await callback.message.edit_text(text, reply_markup=markup)
        except Exception: logger.debug("Не удалось выполнить второстепенное действие", exc_info=True)

@router.callback_query(F.data.startswith("user_ban:"))
async def user_ban_quick(callback: CallbackQuery, bot: Bot):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    target_id = int(callback.data.split(":")[1])
    if is_admin(target_id): return await callback.answer("Нельзя забанить админа.", show_alert=True)
    await ban_user(target_id, callback.from_user.id)
    try: await bot.send_message(target_id, "⛔ Ваш доступ ограничен.")
    except Exception: logger.debug("Не удалось выполнить второстепенное действие", exc_info=True)
    await callback.answer("Забанен.")
    await _refresh_profile(callback, target_id)

@router.callback_query(F.data.startswith("user_unban:"))
async def user_unban_quick(callback: CallbackQuery, bot: Bot):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    target_id = int(callback.data.split(":")[1])
    await unban_user(target_id)
    try: await bot.send_message(target_id, "✅ Доступ восстановлен.")
    except Exception: logger.debug("Не удалось выполнить второстепенное действие", exc_info=True)
    await callback.answer("Разбанен.")
    await _refresh_profile(callback, target_id)

@router.callback_query(F.data.startswith("user_msg:"))
async def user_msg_start(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    target_id = int(callback.data.split(":")[1])
    await state.clear()
    await state.update_data(msg_target=target_id)
    await state.set_state(UserMessage.text)
    await callback.message.answer(f"✉️ Введи сообщение для <code>{target_id}</code>.\nДля отмены: /cancel")
    await callback.answer()

@router.message(UserMessage.text)
async def user_msg_send(message: Message, state: FSMContext, bot: Bot):
    if not is_superadmin(message.from_user.id): return await state.clear()
    target_id = (await state.get_data()).get("msg_target")
    try:
        if message.text: await bot.send_message(target_id, f"📩 <b>Сообщение от админа:</b>\n\n{escape(message.text)}")
        else:
            await bot.send_message(target_id, "📩 <b>Сообщение от админа:</b>")
            await bot.copy_message(target_id, message.chat.id, message.message_id)
        await message.answer("✅ Отправлено.")
    except Exception as e: await message.answer(f"❌ Ошибка: {escape(str(e))}")
    await state.clear()

@router.callback_query(F.data == "users:list")
async def users_list(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT user_id, username, first_name FROM users ORDER BY joined_at DESC LIMIT 20") as cur: rows = await cur.fetchall()
    buttons = [[InlineKeyboardButton(text=f"👤 {r['first_name'] or '—'} (@{r['username'] or '—'})"[:60], callback_data=f"user_profile:{r['user_id']}")] for r in rows]
    buttons.append([InlineKeyboardButton(text="⬅️ К пользователям", callback_data="adm:users")])
    await callback.message.answer("📋 <b>Последние пользователи:</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()

@router.callback_query(F.data == "users:ban")
async def user_ban_start(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await state.clear()
    await state.set_state(UserManagement.ban_id)
    await callback.message.answer("Введи ID для бана.")
    await callback.answer()

@router.message(UserManagement.ban_id)
async def user_ban_finish(message: Message, state: FSMContext, bot: Bot):
    if not is_superadmin(message.from_user.id): return await state.clear()
    try: target_id = int((message.text or "").strip())
    except: return await message.answer("Нужен ID.")
    if is_admin(target_id): return await message.answer("Нельзя забанить админа.")
    await ban_user(target_id, message.from_user.id)
    async with open_db() as db:
        await db.execute("INSERT INTO ban_history(user_id,admin_id,action,reason) VALUES(?,?,'ban','')",(target_id,message.from_user.id)); await db.commit()
    await audit_admin(message.from_user.id,"ban",target_id,"permanent")
    try: await bot.send_message(target_id, "⛔ Доступ ограничен.")
    except Exception: logger.debug("Не удалось выполнить второстепенное действие", exc_info=True)
    await state.clear()
    await message.answer("🚫 Забанен.", reply_markup=kb_admin(message.from_user.id))

@router.callback_query(F.data == "users:ban_username")
async def user_ban_username_start(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await state.clear()
    await state.set_state(UserManagement.ban_username)
    await callback.message.answer("Введи @username для бана.")
    await callback.answer()

@router.message(UserManagement.ban_username)
async def user_ban_username_finish(message: Message, state: FSMContext, bot: Bot):
    if not is_superadmin(message.from_user.id): return await state.clear()
    username = (message.text or "").strip().lstrip("@")
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT user_id FROM users WHERE username=?", (username,)) as cur: row = await cur.fetchone()
    if not row: return await message.answer("Не найден.")
    target_id = row["user_id"]
    if is_admin(target_id): return await message.answer("Нельзя забанить админа.")
    await ban_user(target_id, message.from_user.id)
    async with open_db() as db:
        await db.execute("INSERT INTO ban_history(user_id,admin_id,action,reason) VALUES(?,?,'ban','')",(target_id,message.from_user.id)); await db.commit()
    await audit_admin(message.from_user.id,"ban",target_id,"permanent")
    try: await bot.send_message(target_id, "⛔ Доступ ограничен.")
    except Exception: logger.debug("Не удалось выполнить второстепенное действие", exc_info=True)
    await state.clear()
    await message.answer("🚫 Забанен.", reply_markup=kb_admin(message.from_user.id))

@router.callback_query(F.data == "users:unban")
async def user_unban_start(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await state.clear()
    await state.set_state(UserManagement.unban_id)
    await callback.message.answer("Введи ID для разбана.")
    await callback.answer()

@router.message(UserManagement.unban_id)
async def user_unban_finish(message: Message, state: FSMContext, bot: Bot):
    if not is_superadmin(message.from_user.id): return await state.clear()
    raw=(message.text or "").strip()
    if raw.lstrip("@").isdigit(): target_id=int(raw)
    else:
        async with open_db() as db:
            async with db.execute("SELECT user_id FROM users WHERE LOWER(username)=LOWER(?)",(raw.lstrip("@"),)) as cur: found=await cur.fetchone()
        if not found: return await message.answer("Пользователь не найден.")
        target_id=found[0]
    changed=await unban_user(target_id)
    if changed:
        async with open_db() as db:
            await db.execute("INSERT INTO ban_history(user_id,admin_id,action) VALUES(?,?,'unban')",(target_id,message.from_user.id)); await db.commit()
        await audit_admin(message.from_user.id,"unban",target_id)
        try: await bot.send_message(target_id,"✅ Доступ восстановлен.")
        except Exception: logger.debug("Не удалось выполнить второстепенное действие", exc_info=True)
    await state.clear()
    await message.answer("✅ Разбан выполнен." if changed else "Пользователь не был забанен.",reply_markup=kb_admin(message.from_user.id))

@router.callback_query(F.data == "users:banned")
async def banned_users_list(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT user_id, reason, banned_at FROM banned_users ORDER BY banned_at DESC LIMIT 50") as cur: rows = await cur.fetchall()
    if not rows: return await callback.message.answer("Пусто.")
    lines = ["⛔ <b>Забаненные:</b>"]
    for row in rows: lines.append(f"• <code>{row['user_id']}</code> — {escape(row['reason'] or 'без причины')}")
    await callback.message.answer("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⬅️ Назад", callback_data="adm:users")]]))
    await callback.answer()

@router.callback_query(F.data == "users:mass")
async def mass_menu(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    async with open_db() as db:
        async with db.execute("SELECT COUNT(*) FROM banned_users") as cur: banned_count = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE last_seen < datetime('now', '-30 days')") as cur: inactive_count = (await cur.fetchone())[0]
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"♻️ Разбанить всех ({banned_count})", callback_data="mass:unban_all")],
        [InlineKeyboardButton(text=f"🗑 Очистить неактивных 30д+ ({inactive_count})", callback_data="mass:cleanup")],
        [InlineKeyboardButton(text="📥 Экспорт users в CSV", callback_data="mass:export")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="adm:users")],
    ])
    await callback.message.answer(f"⚙️ <b>Массовые действия</b>\nЗабанено: {banned_count}\nНеактивных: {inactive_count}", reply_markup=keyboard)
    await callback.answer()

def kb_confirm(yes_data: str, yes_text: str):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=yes_text, callback_data=yes_data)],
        [InlineKeyboardButton(text="❌ Отмена", callback_data="users:mass")],
    ])

@router.callback_query(F.data == "mass:unban_all")
async def mass_unban_all_confirm(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    count = (await db_fetch("SELECT COUNT(*) FROM banned_users"))[0][0]
    await callback.message.answer(f"♻️ Разбанить всех ({count})?\nЭто действие нельзя отменить.",
                                  reply_markup=kb_confirm("mass:unban_all:yes", "✅ Да, разбанить всех"))
    await callback.answer()

@router.callback_query(F.data == "mass:unban_all:yes")
async def mass_unban_all(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    async with open_db() as db:
        await db.execute("DELETE FROM banned_users")
        await db.commit()
    await callback.message.answer("✅ Все разбанены.", reply_markup=kb_admin(callback.from_user.id))
    await callback.answer()

@router.callback_query(F.data == "mass:cleanup")
async def mass_cleanup_confirm(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    count = (await db_fetch("SELECT COUNT(*) FROM users WHERE last_seen < datetime('now', '-30 days')"))[0][0]
    await callback.message.answer(
        f"🗑 Удалить неактивных 30д+ ({count})?\nЭто действие нельзя отменить. Перед удалением бот отправит резервную копию базы.",
        reply_markup=kb_confirm("mass:cleanup:yes", "✅ Да, удалить"))
    await callback.answer()

@router.callback_query(F.data == "mass:cleanup:yes")
async def mass_cleanup(callback: CallbackQuery, bot: Bot):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await callback.answer("⏳ Делаю резервную копию…")
    try:
        saved = await send_backup(bot, force=True)
    except Exception:
        logger.exception("Резервная копия перед очисткой не создана")
        saved = False
    if not saved:
        return await callback.message.answer("❌ Не удалось сделать резервную копию, очистка отменена. Проверьте логи или попробуйте /backup.")
    admin_ids = list(ADMIN_CACHE.keys())
    async with open_db() as db:
        if admin_ids:
            ph = ",".join("?" for _ in admin_ids)
            await db.execute(f"DELETE FROM users WHERE last_seen < datetime('now', '-30 days') AND user_id NOT IN ({ph})", admin_ids)
        else:
            await db.execute("DELETE FROM users WHERE last_seen < datetime('now', '-30 days')")
        await db.commit()
    await callback.message.answer("✅ Неактивные удалены.", reply_markup=kb_admin(callback.from_user.id))

@router.callback_query(F.data == "mass:export")
async def mass_export(callback: CallbackQuery, bot: Bot):
    if not is_superadmin(callback.from_user.id):
        return await callback.answer("Только для суперадмина.", show_alert=True)
    await callback.answer("⏳ Формирую CSV…")
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("""
            SELECT u.user_id,u.username,u.first_name,u.joined_at,u.last_seen,
                   (SELECT COUNT(*) FROM user_events e WHERE e.user_id=u.user_id AND e.event_type='download') downloads,
                   (SELECT COUNT(*) FROM user_events e WHERE e.user_id=u.user_id) actions_count,
                   CASE WHEN b.user_id IS NULL THEN 'active' ELSE 'banned' END status,
                   b.reason ban_reason,b.banned_at,b.expires_at
            FROM users u LEFT JOIN banned_users b ON b.user_id=u.user_id
            ORDER BY u.joined_at DESC,u.user_id
        """) as cur:
            rows = await cur.fetchall()
    buf = io.StringIO(newline="")
    writer = csv.writer(buf, delimiter=";", quoting=csv.QUOTE_MINIMAL)
    writer.writerow(["telegram_id","username","first_name","registered_at","last_seen","downloads","actions_count","status","ban_reason","banned_at","ban_expires_at"])
    for r in rows:
        writer.writerow([r["user_id"],r["username"] or "",r["first_name"] or "",r["joined_at"] or "",
                         r["last_seen"] or "",r["downloads"],r["actions_count"],r["status"],
                         r["ban_reason"] or "",r["banned_at"] or "",r["expires_at"] or ""])
    document = BufferedInputFile(("\\ufeff"+buf.getvalue()).encode("utf-8"), filename="black_russia_users.csv")
    await callback.message.answer_document(document, caption=f"📥 Экспорт готов: {len(rows)} пользователей. CSV для Excel.")


async def audit_admin(admin_id, action, target_id=None, details=""):
    async with open_db() as db:
        await db.execute("INSERT INTO admin_actions(admin_id,action,target_user_id,details) VALUES(?,?,?,?)",(admin_id,action,target_id,details))
        await db.commit()

async def fetch_users(offset=0, search=None):
    async with open_db() as db:
        db.row_factory=aiosqlite.Row
        if search:
            q="%"+search.lstrip("@").lower()+"%"
            sql="SELECT * FROM users WHERE CAST(user_id AS TEXT) LIKE ? OR LOWER(COALESCE(username,'')) LIKE ? OR LOWER(COALESCE(first_name,'')) LIKE ? ORDER BY last_seen DESC LIMIT 12 OFFSET ?"
            args=(q,q,q,offset)
            count_sql="SELECT COUNT(*) FROM users WHERE CAST(user_id AS TEXT) LIKE ? OR LOWER(COALESCE(username,'')) LIKE ? OR LOWER(COALESCE(first_name,'')) LIKE ?"
            count_args=(q,q,q)
        else:
            sql="SELECT * FROM users ORDER BY last_seen DESC LIMIT 12 OFFSET ?"; args=(offset,)
            count_sql="SELECT COUNT(*) FROM users"; count_args=()
        async with db.execute(sql,args) as cur: rows=await cur.fetchall()
        async with db.execute(count_sql,count_args) as cur: total=(await cur.fetchone())[0]
    return rows,total

def users_markup(rows,offset,total):
    kb=[]
    for u in rows:
        nm=(u["first_name"] or "Без имени")[:22]
        un=(" @"+u["username"]) if u["username"] else ""
        kb.append([InlineKeyboardButton(text=f"👤 {nm}{un} · {u['user_id']}"[:60],callback_data=f"ux:profile:{u['user_id']}")])
    nav=[]
    if offset: nav.append(InlineKeyboardButton(text="⬅️",callback_data=f"ux:list:{max(0,offset-12)}"))
    if offset+12<total: nav.append(InlineKeyboardButton(text="➡️",callback_data=f"ux:list:{offset+12}"))
    if nav: kb.append(nav)
    kb += [[InlineKeyboardButton(text="🔎 Поиск",callback_data="ux:search")],[InlineKeyboardButton(text="⬅️ Назад",callback_data="adm:users")]]
    return InlineKeyboardMarkup(inline_keyboard=kb)

@router.callback_query(F.data=="ux:dashboard")
async def pro_dashboard(c:CallbackQuery):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    async with open_db() as db:
        async def n(sql):
            async with db.execute(sql) as cur: return (await cur.fetchone())[0]
        total=await n("SELECT COUNT(*) FROM users")
        active=await n("SELECT COUNT(*) FROM users WHERE last_seen>=datetime('now','-1 day')")
        new24=await n("SELECT COUNT(*) FROM users WHERE joined_at>=datetime('now','-1 day')")
        new7=await n("SELECT COUNT(*) FROM users WHERE joined_at>=datetime('now','-7 days')")
        new30=await n("SELECT COUNT(*) FROM users WHERE joined_at>=datetime('now','-30 days')")
        bans=await n("SELECT COUNT(*) FROM banned_users")
        all_dl=await n("SELECT COUNT(*) FROM user_events WHERE event_type='download'")
        d24=await n("SELECT COUNT(*) FROM user_events WHERE event_type='download' AND created_at>=datetime('now','-1 day')")
        d7=await n("SELECT COUNT(*) FROM user_events WHERE event_type='download' AND created_at>=datetime('now','-7 days')")
        d30=await n("SELECT COUNT(*) FROM user_events WHERE event_type='download' AND created_at>=datetime('now','-30 days')")
        async with db.execute("SELECT details,COUNT(*) n FROM user_events WHERE event_type='download' GROUP BY item_id ORDER BY n DESC LIMIT 5") as cur: top=await cur.fetchall()
    popular="\n".join(f"• {escape(r['details'] or 'Материал')}: {r['n']}" for r in top) or "Пока нет статистики"
    msg=(f"📊 <b>Дашборд</b>\n\n👥 Всего: <b>{total}</b>\n🟢 Активные 24ч: <b>{active}</b>\n"
         f"🆕 Новые: 24ч — {new24} · 7д — {new7} · 30д — {new30}\n"
         f"📥 Скачивания: всего {all_dl} · 24ч {d24} · 7д {d7} · 30д {d30}\n🚫 Баны: <b>{bans}</b>\n\n🔥 <b>Популярные материалы</b>\n{popular}")
    await c.message.answer(msg,reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📈 Подробная аналитика",callback_data="ux:analytics")],
        [InlineKeyboardButton(text="👥 Пользователи",callback_data="ux:list:0")],
        [InlineKeyboardButton(text="⬅️ Назад",callback_data="adm:users")]]))
    await c.answer()

@router.callback_query(F.data=="ux:analytics")
async def pro_analytics(c:CallbackQuery):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    async with open_db() as db:
        lines=[]
        for label,period in [("24ч","1 day"),("7д","7 days"),("30д","30 days")]:
            async with db.execute(f"SELECT COUNT(*) FROM users WHERE last_seen>=datetime('now','-{period}')") as cur: active=(await cur.fetchone())[0]
            async with db.execute(f"SELECT COUNT(*) FROM users WHERE joined_at>=datetime('now','-{period}')") as cur: new=(await cur.fetchone())[0]
            async with db.execute(f"SELECT COUNT(*) FROM user_events WHERE event_type='download' AND created_at>=datetime('now','-{period}')") as cur: dl=(await cur.fetchone())[0]
            lines.append(f"• <b>{label}</b>: активность {active}, прирост +{new}, скачивания {dl}")
        async with db.execute("SELECT details,COUNT(*) n FROM user_events WHERE event_type='download' GROUP BY item_id ORDER BY n DESC LIMIT 10") as cur: top=await cur.fetchall()
    msg="📈 <b>Аналитика</b>\n\n"+"\n".join(lines)+"\n\n🔥 <b>Топ материалов</b>\n"
    msg+="\n".join(f"{i+1}. {escape(r['details'] or 'Материал')} — {r['n']}" for i,r in enumerate(top)) or "Нет скачиваний"
    await c.message.answer(msg,reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⬅️ Дашборд",callback_data="ux:dashboard")]]))
    await c.answer()

@router.callback_query(F.data=="ux:search")
async def pro_search_start(c:CallbackQuery,state:FSMContext):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    await state.clear(); await state.set_state(UserManagement.search)
    await c.message.answer("🔎 Введи @username, Telegram ID или часть имени:")
    await c.answer()

@router.message(UserManagement.search)
async def pro_search_finish(m:Message,state:FSMContext):
    if not is_superadmin(m.from_user.id): return await state.clear()
    q=(m.text or "").strip()
    if not q: return await m.answer("Запрос пуст.")
    rows,total=await fetch_users(0,q); await state.clear()
    if not rows: return await m.answer("Ничего не найдено.")
    # Search results use profile buttons; search again for more results if needed.
    kb=[[InlineKeyboardButton(text=f"{(u['first_name'] or 'Без имени')[:20]} @{u['username'] or '—'} · {u['user_id']}"[:60],callback_data=f"ux:profile:{u['user_id']}")] for u in rows]
    kb.append([InlineKeyboardButton(text="🔎 Новый поиск",callback_data="ux:search")])
    await m.answer(f"Найдено: {total}. Показаны первые {len(rows)}.",reply_markup=InlineKeyboardMarkup(inline_keyboard=kb))

@router.callback_query(F.data.startswith("ux:list:"))
async def pro_user_list(c:CallbackQuery):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    off=int(c.data.rsplit(":",1)[1]); rows,total=await fetch_users(off)
    await c.message.answer(f"👥 <b>Пользователи</b> · всего {total} · страница {off//12+1}",reply_markup=users_markup(rows,off,total))
    await c.answer()

@router.callback_query(F.data.startswith("ux:profile:"))
async def pro_user_profile(c:CallbackQuery):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    uid=int(c.data.rsplit(":",1)[1])
    async with open_db() as db:
        db.row_factory=aiosqlite.Row
        async with db.execute("SELECT * FROM users WHERE user_id=?",(uid,)) as cur: u=await cur.fetchone()
        if not u: return await c.answer("Пользователь не найден",show_alert=True)
        async with db.execute("SELECT COUNT(*) FROM user_events WHERE user_id=? AND event_type='download'",(uid,)) as cur: dl=(await cur.fetchone())[0]
        async with db.execute("SELECT * FROM banned_users WHERE user_id=?",(uid,)) as cur: ban=await cur.fetchone()
        async with db.execute("SELECT event_type,details,created_at FROM user_events WHERE user_id=? ORDER BY id DESC LIMIT 7",(uid,)) as cur: ev=await cur.fetchall()
    hist="\n".join(f"• {r['created_at']} {r['event_type']}: {escape(r['details'] or '')}" for r in ev) or "Нет записей"
    msg=(f"👤 <b>Карточка пользователя</b>\nИмя: {escape(u['first_name'] or '—')}\nUsername: @{escape(u['username'] or '—')}\n"
         f"ID: <code>{uid}</code>\nРегистрация: {u['joined_at'] or '—'}\nАктивность: {u['last_seen'] or '—'}\n"
         f"Скачивания: <b>{dl}</b>\nСтатус: {'🚫 Бан' if ban else '🟢 Активен'}")
    if ban: msg+=f"\nПричина: {escape(ban['reason'] or '—')}\nДо: {ban['expires_at'] or 'навсегда'}"
    msg+="\n\n📜 <b>История действий</b>\n"+hist
    buttons=[[InlineKeyboardButton(text="✅ Разбанить" if ban else "🚫 Бан навсегда",callback_data=f"user_unban:{uid}" if ban else f"user_ban:{uid}")]]
    if not ban: buttons.append([InlineKeyboardButton(text="⏳ Бан на срок",callback_data=f"ux:tempban:{uid}")])
    buttons.append([InlineKeyboardButton(text="🕘 Полная история действий",callback_data=f"ux:history:{uid}:0")])
    buttons.append([InlineKeyboardButton(text="⬅️ К пользователям",callback_data="ux:list:0")])
    await c.message.answer(msg,reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)); await c.answer()

@router.callback_query(F.data.startswith("ux:history:"))
async def pro_user_history(c: CallbackQuery):
    if not is_superadmin(c.from_user.id):
        return await c.answer("Нет доступа", show_alert=True)
    try:
        _, _, uid_s, off_s = c.data.split(":")
        uid, off = int(uid_s), max(0, int(off_s))
    except (ValueError, TypeError):
        return await c.answer("Некорректный запрос", show_alert=True)
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT event_type,details,created_at FROM user_events WHERE user_id=? ORDER BY id DESC LIMIT 20 OFFSET ?", (uid, off)) as cur:
            events = await cur.fetchall()
        async with db.execute("SELECT COUNT(*) FROM user_events WHERE user_id=?", (uid,)) as cur:
            total = (await cur.fetchone())[0]
    lines = [f"🕘 <b>История действий · ID {uid}</b>", f"Всего записей: {total}"]
    lines.extend(f"• {escape(e['created_at'] or '')} — {escape(e['details'] or e['event_type'])}" for e in events)
    if not events: lines.append("История пока пуста. Новые действия будут записываться.")
    nav = []
    if off: nav.append(InlineKeyboardButton(text="⬅️", callback_data=f"ux:history:{uid}:{max(0,off-20)}"))
    if off + 20 < total: nav.append(InlineKeyboardButton(text="➡️", callback_data=f"ux:history:{uid}:{off+20}"))
    kb = ([nav] if nav else []) + [[InlineKeyboardButton(text="👤 К профилю", callback_data=f"ux:profile:{uid}")]]
    await c.message.answer("\\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=kb))
    await c.answer()


@router.callback_query(F.data.startswith("ux:banned:"))
async def pro_banned(c:CallbackQuery):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    off=int(c.data.rsplit(":",1)[1])
    async with open_db() as db:
        db.row_factory=aiosqlite.Row
        async with db.execute("SELECT b.*,u.username,u.first_name FROM banned_users b LEFT JOIN users u ON u.user_id=b.user_id ORDER BY b.banned_at DESC LIMIT 12 OFFSET ?",(off,)) as cur: rows=await cur.fetchall()
        async with db.execute("SELECT COUNT(*) FROM banned_users") as cur: total=(await cur.fetchone())[0]
    lines=["⛔ <b>Забаненные</b>"]; kb=[]
    for r in rows:
        lines.append(f"\n• {escape(r['first_name'] or '—')} @{escape(r['username'] or '—')} · <code>{r['user_id']}</code>\nПричина: {escape(r['reason'] or '—')}\nДата: {r['banned_at']} · срок: {r['expires_at'] or 'навсегда'}")
        kb.append([InlineKeyboardButton(text=f"🔓 Разбанить {r['user_id']}",callback_data=f"user_unban:{r['user_id']}")])
    nav=[]
    if off: nav.append(InlineKeyboardButton(text="⬅️",callback_data=f"ux:banned:{max(0,off-12)}"))
    if off+12<total: nav.append(InlineKeyboardButton(text="➡️",callback_data=f"ux:banned:{off+12}"))
    if nav: kb.append(nav)
    kb.append([InlineKeyboardButton(text="⬅️ Пользователи",callback_data="adm:users")])
    await c.message.answer("\n".join(lines),reply_markup=InlineKeyboardMarkup(inline_keyboard=kb)); await c.answer()

@router.callback_query(F.data=="ux:unban")
async def pro_unban_start(c:CallbackQuery,state:FSMContext):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    await state.clear(); await state.set_state(UserManagement.unban_id)
    await c.message.answer("Введи Telegram ID или @username для разблокировки:"); await c.answer()

@router.callback_query(F.data=="ux:logs")
async def pro_logs(c:CallbackQuery):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    async with open_db() as db:
        db.row_factory=aiosqlite.Row
        async with db.execute("SELECT * FROM admin_actions ORDER BY id DESC LIMIT 15") as cur: acts=await cur.fetchall()
        async with db.execute("SELECT * FROM ban_history ORDER BY id DESC LIMIT 15") as cur: bans=await cur.fetchall()
    msg="📜 <b>Действия администраторов</b>\n"+"\n".join(f"• {r['created_at']} · админ {r['admin_id']} · {r['action']} · ID {r['target_user_id'] or '—'} · {escape(r['details'] or '')}" for r in acts)
    msg+="\n\n🚫 <b>История банов</b>\n"+"\n".join(f"• {r['created_at']} · {r['action']} · ID {r['user_id']} · админ {r['admin_id']} · {escape(r['reason'] or '')}" for r in bans)
    await c.message.answer(msg,reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="⬅️ Пользователи",callback_data="adm:users")]])); await c.answer()


@router.callback_query(F.data.startswith("ux:tempban:"))
async def tempban_start(c:CallbackQuery,state:FSMContext):
    if not is_superadmin(c.from_user.id): return await c.answer("Нет доступа",show_alert=True)
    uid=int(c.data.rsplit(":",1)[1])
    if is_admin(uid): return await c.answer("Нельзя забанить администратора",show_alert=True)
    await state.clear(); await state.update_data(tempban_user=uid)
    await state.set_state(UserManagement.ban_reason)
    await c.message.answer("Укажи причину бана (или /skip):")
    await c.answer()

@router.message(UserManagement.ban_reason)
async def tempban_reason(m:Message,state:FSMContext):
    if not is_superadmin(m.from_user.id): return await state.clear()
    await state.update_data(tempban_reason="" if (m.text or "").strip()=="/skip" else (m.text or "").strip())
    await state.set_state(UserManagement.ban_duration)
    await m.answer("Срок бана: введи число дней (например, 7) или 0 для вечного бана.")

@router.message(UserManagement.ban_duration)
async def tempban_finish(m:Message,state:FSMContext,bot:Bot):
    if not is_superadmin(m.from_user.id): return await state.clear()
    try: days=int((m.text or "").strip())
    except: return await m.answer("Введи целое число дней или 0.")
    if days<0 or days>36500: return await m.answer("Срок должен быть от 0 до 36500 дней.")
    data=await state.get_data(); uid=data["tempban_user"]; reason=data.get("tempban_reason","")
    expires_expr=None if days==0 else f"+{days} days"
    async with open_db() as db:
        if days:
            await db.execute("INSERT INTO banned_users(user_id,reason,banned_by,expires_at) VALUES(?,?,?,datetime('now',?)) ON CONFLICT(user_id) DO UPDATE SET reason=excluded.reason,banned_by=excluded.banned_by,banned_at=CURRENT_TIMESTAMP,expires_at=excluded.expires_at",(uid,reason,m.from_user.id,expires_expr))
        else:
            await db.execute("INSERT INTO banned_users(user_id,reason,banned_by,expires_at) VALUES(?,?,?,NULL) ON CONFLICT(user_id) DO UPDATE SET reason=excluded.reason,banned_by=excluded.banned_by,banned_at=CURRENT_TIMESTAMP,expires_at=NULL",(uid,reason,m.from_user.id))
        await db.execute("INSERT INTO ban_history(user_id,admin_id,action,reason,expires_at) VALUES(?,?, 'ban',?,?)",(uid,m.from_user.id,reason,None if not days else f"{days} days"))
        await db.execute("INSERT INTO admin_actions(admin_id,action,target_user_id,details) VALUES(?,?,?,?)",(m.from_user.id,"ban",uid,"навсегда" if days==0 else f"{days} дней; {reason}"))
        await db.commit()
    try: await bot.send_message(uid,"⛔ Доступ к боту ограничен."+ (f" Причина: {escape(reason)}" if reason else "") + (f" Срок: {days} дн." if days else " Бан бессрочный."))
    except Exception: logger.debug("Не удалось выполнить второстепенное действие", exc_info=True)
    await state.clear()
    await m.answer("🚫 Бан применён: "+("навсегда." if days==0 else f"на {days} дн."),reply_markup=kb_admin(m.from_user.id))

# ---------- Администраторы ----------
@router.callback_query(F.data == "adm:admins")
async def admins_menu(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    lines = ["🔑 <b>Администраторы</b>\n\nИз .env:"]
    for uid in ADMIN_IDS: lines.append(f"👑 <code>{uid}</code> — superadmin")
    async with open_db() as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM admins") as cur: db_admins = await cur.fetchall()
    if db_admins:
        lines.append("\nДобавленные:")
        for a in db_admins: lines.append(f"{'👑' if a['role']=='superadmin' else '🛡'} <code>{a['user_id']}</code> — {a['role']}")
    buttons = [[InlineKeyboardButton(text="➕ Добавить", callback_data="adm:admin_add")]]
    for a in db_admins: buttons.append([InlineKeyboardButton(text=f"🗑 Удалить {a['user_id']}", callback_data=f"adm:admin_remove:{a['user_id']}")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="adm:open")])
    await callback.message.answer("\n".join(lines), reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    await callback.answer()

@router.callback_query(F.data == "adm:admin_add")
async def admin_add_id(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    await state.clear()
    await state.set_state(ManageAdmins.add_id)
    await callback.message.answer("Введи ID нового админа.")
    await callback.answer()

@router.message(ManageAdmins.add_id)
async def admin_add_role(message: Message, state: FSMContext):
    if not is_superadmin(message.from_user.id): return await state.clear()
    try: target_id = int((message.text or "").strip())
    except: return await message.answer("Нужен ID.")
    if target_id in ADMIN_CACHE: return await message.answer("Уже админ.")
    await state.update_data(new_admin_id=target_id)
    await state.set_state(ManageAdmins.add_role)
    await message.answer("Выбери роль:", reply_markup=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🛡 Модератор", callback_data="admin_role:moderator")],
        [InlineKeyboardButton(text="👑 Суперадмин", callback_data="admin_role:superadmin")],
    ]))

@router.callback_query(ManageAdmins.add_role, F.data.startswith("admin_role:"))
async def admin_add_role_finish(callback: CallbackQuery, state: FSMContext):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    role = callback.data.split(":")[1]
    target_id = (await state.get_data()).get("new_admin_id")
    async with open_db() as db:
        await db.execute("INSERT OR REPLACE INTO admins(user_id, role, added_by) VALUES(?,?,?)", (target_id, role, callback.from_user.id))
        await db.commit()
    await load_admins()
    await state.clear()
    await callback.message.answer(f"✅ <code>{target_id}</code> теперь {role}.", reply_markup=kb_admin(callback.from_user.id))
    await callback.answer()

@router.callback_query(F.data.startswith("adm:admin_remove:"))
async def admin_remove(callback: CallbackQuery):
    if not is_superadmin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    target_id = int(callback.data.split(":")[2])
    if target_id in ADMIN_IDS: return await callback.answer("Нельзя удалить из .env.", show_alert=True)
    async with open_db() as db:
        await db.execute("DELETE FROM admins WHERE user_id=?", (target_id,))
        await db.commit()
    await load_admins()
    await callback.answer("Удалён.")
    await admins_menu(callback)

# ---------- Статистика ----------
@router.callback_query(F.data == "adm:stats")
async def stats(callback: CallbackQuery):
    if not is_admin(callback.from_user.id): return await callback.answer("Ошибка.", show_alert=True)
    async with open_db() as db:
        async with db.execute("SELECT COUNT(*) FROM users") as cur: users = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM items WHERE kind='macro'") as cur: macros = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM items WHERE kind='app'") as cur: apps = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM items WHERE kind='tutorial'") as cur: tutorials = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM channels WHERE active=1") as cur: channels = (await cur.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM banned_users") as cur: banned = (await cur.fetchone())[0]
    await callback.message.answer(
        f"📊 Статистика\nПользователей: {users}\n📝 Макросов: {macros}\n📱 Приложений: {apps}\n🎥 Туториалов: {tutorials}\n⛔ Забанено: {banned}\nАктивных каналов: {channels}",
        reply_markup=kb_admin(callback.from_user.id),
    )
    await callback.answer()

# ---------- ЗАПУСК ----------
# ---------- Резервная копия базы в Telegram ----------
# На Render без постоянного диска файлы пропадают при каждом деплое.
# Бот шлёт сжатую копию базы в BACKUP_CHAT_ID (или в личку первому админу),
# закрепляет её и при старте берёт то, что новее: локальную базу или копию.
# У каждой копии есть номер seq (в подписи и в таблице backup_meta).
BACKUP_NAME = "bot_backup.db.gz"
BACKUP_NAMES = (BACKUP_NAME, "bot_backup.db")  # второе имя: копии старого формата
BACKUP_TAG = "#botbackup"
BACKUP_MAX_BYTES = 19 * 1024 * 1024  # бот может скачать обратно не больше 20 МБ
BACKUP_INTERVAL_SEC = max(1, int(os.getenv("BACKUP_INTERVAL_MIN", "5") or 5)) * 60
BACKUP_CHAT_ID = int(os.getenv("BACKUP_CHAT_ID", "").strip() or ADMIN_IDS_TEXT.split(",")[0].strip())
# Разрешает старт без копии: только для самого первого запуска
ALLOW_FRESH_DB = os.getenv("ALLOW_FRESH_DB", "").strip() == "1"
# При деплое Render гасит старый инстанс примерно через 60 с (плюс до 30 с на выход).
# Новый ждёт, чтобы забрать его последнюю копию. С постоянным диском поставьте 0.
HANDOVER_WAIT_SEC = int(os.getenv("HANDOVER_WAIT_SEC", "100" if os.getenv("RENDER") else "0") or 0)
BACKUP_LOCK = asyncio.Lock()
backup_state = {"hash": None, "msg_id": None, "sent_at": None, "alerted": False}

def _db_info(path: str):
    """(seq, время последней активности) или None, если это не база бота."""
    if not os.path.exists(path):
        return None
    try:
        con = sqlite3.connect(path)
        try:
            tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "items" not in tables or "users" not in tables:
                return None
            seq = 0
            if "backup_meta" in tables:
                row = con.execute("SELECT seq FROM backup_meta WHERE id=1").fetchone()
                seq = row[0] if row else 0
            stamps = [""]
            for table, column in (("users", "last_seen"), ("user_events", "created_at")):
                try:
                    stamps.append(con.execute(f"SELECT MAX({column}) FROM {table}").fetchone()[0] or "")
                except sqlite3.OperationalError:
                    pass  # в старой схеме нет таблицы или колонки
            return seq, max(stamps)
        finally:
            con.close()
    except sqlite3.Error:
        return None

def _write_seq(con, seq: int):
    con.execute("CREATE TABLE IF NOT EXISTS backup_meta (id INTEGER PRIMARY KEY CHECK (id=1), seq INTEGER NOT NULL)")
    con.execute("INSERT OR REPLACE INTO backup_meta(id, seq) VALUES(1, ?)", (seq,))
    con.commit()

def _copy_db(source: str, target: str):
    src = sqlite3.connect(source, timeout=DB_BUSY_TIMEOUT_SEC)
    dst = sqlite3.connect(target)
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()

def _content_hash(path: str) -> str:
    """Хеш данных без служебной таблицы backup_meta."""
    digest = hashlib.sha256()
    con = sqlite3.connect(path)
    try:
        for line in con.iterdump():
            if "backup_meta" not in line:
                digest.update(line.encode("utf-8", "replace"))
    finally:
        con.close()
    return digest.hexdigest()

def _pack_sync(path: str, seq: int) -> str:
    con = sqlite3.connect(path)
    try:
        _write_seq(con, seq)
    finally:
        con.close()
    packed = path + ".gz"
    with open(path, "rb") as src, gzip.open(packed, "wb") as dst:
        dst.write(src.read())
    return packed

def _local_seq() -> int:
    info = _db_info(DB_PATH)
    return info[0] if info else 0

async def pinned_backup(bot: Bot):
    """(сообщение, seq) закреплённой копии или (None, 0)."""
    pinned = (await bot.get_chat(BACKUP_CHAT_ID)).pinned_message
    doc = getattr(pinned, "document", None)
    caption = getattr(pinned, "caption", None) or ""
    if not doc or doc.file_name not in BACKUP_NAMES or not caption.startswith(BACKUP_TAG):
        return None, 0
    seq = 0
    for word in caption.split():
        if word.startswith("seq=") and word[4:].isdigit():
            seq = int(word[4:])
    return pinned, seq

async def alert_admin(bot: Bot, text: str):
    try:
        await bot.send_message(BACKUP_CHAT_ID, escape(text))
    except Exception:
        logger.exception("Не удалось отправить предупреждение админу")

async def send_backup(bot: Bot, force: bool = False) -> bool:
    """True, если копия отправлена и закреплена. Без изменений в базе повторно не шлёт."""
    async with BACKUP_LOCK:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "bot_backup.db")
            await asyncio.to_thread(_copy_db, DB_PATH, path)
            digest = await asyncio.to_thread(_content_hash, path)
            if not force and digest == backup_state["hash"]:
                return False
            local_seq = await asyncio.to_thread(_local_seq)
            _, remote_seq = await pinned_backup(bot)
            if remote_seq > local_seq:
                raise RuntimeError(f"в чате копия новее (seq={remote_seq}, у этого бота {local_seq}). "
                                   "Возможно, запущен второй экземпляр бота")
            seq = local_seq + 1
            packed = await asyncio.to_thread(_pack_sync, path, seq)
            size = os.path.getsize(packed)
            if size > BACKUP_MAX_BYTES:
                raise RuntimeError(f"сжатая база {size} байт, Telegram не даст боту скачать её обратно")
            stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            msg = await bot.send_document(BACKUP_CHAT_ID, FSInputFile(packed, filename=BACKUP_NAME),
                                          caption=f"{BACKUP_TAG} seq={seq} {stamp}", disable_notification=True)
        await bot.pin_chat_message(BACKUP_CHAT_ID, msg.message_id, disable_notification=True)
        async with DB_LOCK:
            con = sqlite3.connect(DB_PATH, timeout=DB_BUSY_TIMEOUT_SEC)
            try:
                _write_seq(con, seq)
            finally:
                con.close()
        old = backup_state["msg_id"]
        if old and old != msg.message_id:
            try: await bot.unpin_chat_message(BACKUP_CHAT_ID, old)
            except Exception: pass
        backup_state.update(hash=digest, msg_id=msg.message_id, sent_at=stamp, alerted=False)
        logger.info("Резервная копия seq=%s отправлена (%s байт)", seq, size)
        return True

async def safe_backup(bot: Bot):
    """Копия для фоновых задач: о сбое пишет админу один раз."""
    try:
        await send_backup(bot)
    except Exception as e:
        logger.exception("Не удалось отправить резервную копию")
        if not backup_state["alerted"]:
            backup_state["alerted"] = True
            await alert_admin(bot, f"⚠️ Резервная копия не создаётся: {e}")

async def restore_database(bot: Bot):
    """Выбирает самую свежую базу. При любой неясности бросает исключение:
    лучше не запуститься, чем работать на старой базе и затереть ею копию."""
    local = await asyncio.to_thread(_db_info, DB_PATH)
    pinned, remote_seq = await pinned_backup(bot)
    if pinned is None:
        if (local and local[0] > 0) or ALLOW_FRESH_DB:
            logger.warning("Закреплённой копии нет, работаем с локальной базой")
            return
        raise RuntimeError("не найдена закреплённая копия базы. Закрепите нужный файл bot_backup в чате копий "
                           "(для самого первого запуска: ALLOW_FRESH_DB=1)")
    backup_state["msg_id"] = pinned.message_id
    if local and (local[0] > remote_seq or local[0] == remote_seq > 0):
        logger.info("Локальная база не старее копии (seq=%s), восстановление не нужно", local[0])
        return

    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    tmp = DB_PATH + ".restore"
    await bot.download(pinned.document.file_id, destination=tmp)
    with open(tmp, "rb") as f:
        raw = f.read()
    if raw[:2] == b"\x1f\x8b":  # gzip
        with open(tmp, "wb") as f:
            f.write(gzip.decompress(raw))
    con = sqlite3.connect(tmp)
    try:
        ok = con.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        con.close()
    remote = await asyncio.to_thread(_db_info, tmp)
    if not ok or remote is None:
        raise RuntimeError("закреплённая копия повреждена или это не база бота")

    # Копии без номера (старый формат) сравниваем по последней активности
    if local and local[0] == remote_seq == 0 and local[1] >= remote[1]:
        os.remove(tmp)
        return
    if local:
        await asyncio.to_thread(_copy_db, DB_PATH, DB_PATH + ".before_restore")
    for suffix in ("-wal", "-shm"):
        if os.path.exists(DB_PATH + suffix):
            os.remove(DB_PATH + suffix)
    os.replace(tmp, DB_PATH)
    logger.info("База восстановлена из копии: %s", pinned.caption)
    await alert_admin(bot, f"♻️ База восстановлена из резервной копии ({pinned.caption}). "
                           f"Последняя активность в ней: {remote[1]} UTC")

async def backup_loop(bot: Bot):
    while True:
        await asyncio.sleep(BACKUP_INTERVAL_SEC)
        await safe_backup(bot)

@router.message(Command("dbstatus"))
async def cmd_dbstatus(message: Message):
    if not is_superadmin(message.from_user.id): return
    seq, activity = await asyncio.to_thread(_db_info, DB_PATH) or (0, "")
    async with open_db() as db:
        async with db.execute("SELECT (SELECT COUNT(*) FROM users), (SELECT COUNT(*) FROM items)") as cur:
            users, items = await cur.fetchone()
    await message.answer(
        f"Пользователей: {users}\nМатериалов: {items}\nНомер копии: {seq}\n"
        f"Последняя активность: {activity} UTC\n"
        f"Копия с запуска: {backup_state['sent_at'] or 'не отправлялась'}\n"
        f"Путь к базе: {escape(os.path.abspath(DB_PATH))}")

@router.message(Command("backup"))
async def cmd_backup(message: Message, bot: Bot):
    if not is_superadmin(message.from_user.id): return
    try:
        sent = await send_backup(bot, force=True)
    except Exception as e:
        return await message.answer(f"❌ Не удалось: {escape(str(e))}")
    await message.answer("✅ Копия отправлена и закреплена." if sent else "Копия не отправлена, подробности в логах.")

async def main():
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("aiogram.event").setLevel(logging.WARNING)  # без строки на каждый апдейт
    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=SQLiteStorage())
    router.message.outer_middleware(BanMiddleware())
    router.callback_query.outer_middleware(BanMiddleware())
    dp.include_router(router)
    
    # --- ДОБАВЛЕНО: Веб-сервер для Render ---
    async def handle(request):
        return web.Response(text="Bot is running!")
    
    app = web.Application()
    app.router.add_get("/", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", 8080))
    site = web.TCPSite(runner, '0.0.0.0', port)
    await site.start()
    print(f"Web server started on port {port}")
    # ---------------------------------------

    # Порт уже открыт, так что Render переключается и гасит старый инстанс
    if HANDOVER_WAIT_SEC:
        logger.info("Жду %s с, пока старый инстанс отправит последнюю копию", HANDOVER_WAIT_SEC)
        await asyncio.sleep(HANDOVER_WAIT_SEC)
    try:
        await restore_database(bot)
    except Exception as e:
        logger.exception("Запуск остановлен: база не восстановлена")
        await alert_admin(bot, f"⛔ Бот не запущен: {e}")
        await bot.session.close()
        await runner.cleanup()
        raise SystemExit(1)
    await init_db()
    await load_admins()
    logger.info("База готова, админов: %s", len(ADMIN_CACHE))

    # Render при деплое шлёт SIGTERM: корректно останавливаемся и успеваем отправить свежую копию
    try:
        asyncio.get_running_loop().add_signal_handler(
            signal.SIGTERM, lambda: asyncio.create_task(dp.stop_polling()))
    except (NotImplementedError, RuntimeError):
        pass
    await safe_backup(bot)
    backup_task = asyncio.create_task(backup_loop(bot))

    print("Bot started. Stop with Ctrl+C.")
    try:
        await dp.start_polling(bot, close_bot_session=False)
    finally:
        backup_task.cancel()
        try:
            await asyncio.wait_for(send_backup(bot), timeout=20)
        except Exception:
            logger.warning("Финальная резервная копия не отправлена")
        await bot.session.close()

if __name__ == "__main__":
    asyncio.run(main())
