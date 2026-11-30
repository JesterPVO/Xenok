from __future__ import annotations

import asyncio
import html
import os
import random
import re
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Optional
from urllib.parse import urlparse

import aiosqlite
from telethon import Button, TelegramClient, events, utils as tg_utils
from telethon.errors import (
    ChannelPrivateError,
    ChatWriteForbiddenError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    MessageNotModifiedError,
    PeerFloodError,
    SessionPasswordNeededError,
    UserAlreadyParticipantError,
    UserNotParticipantError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
from telethon.tl.types import ChatInviteAlready

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


# ═══════════════════════════════════════════════════════════════════════════
# 1. CONFIGURATION (Edit these directly or set them as Environment Variables)
# ═══════════════════════════════════════════════════════════════════════════

API_ID = int(os.getenv("API_ID", "0") or "0")          # From https://my.telegram.org/apps
API_HASH = os.getenv("API_HASH", "").strip()           # From https://my.telegram.org/apps
BOT_TOKEN = (
    os.getenv("BOT_TOKEN", "").strip()
    or "9270545890:AAHu1VAbNmMhwezrN7SWB-T4D0SUJDLYeIU"
)
OWNER_ID = int(os.getenv("OWNER_ID", "0") or "0")      # Your numeric Telegram User ID

# Optional Logger Bot config (can also be configured inside Telegram via 📡 Logger Bot)
ENV_LOGGER_BOT_TOKEN = os.getenv("LOGGER_BOT_TOKEN", "").strip()
ENV_LOG_CHAT_ID = os.getenv("LOG_CHAT_ID", "").strip()

DB_PATH = os.getenv("DB_PATH", "adbot.db")
DEFAULT_DAILY_LIMIT = int(os.getenv("DEFAULT_DAILY_LIMIT", "80") or "80")
PAGE_SIZE = 6


# ═══════════════════════════════════════════════════════════════════════════
# 2. DATABASE LAYER (SQLite via aiosqlite)
# ═══════════════════════════════════════════════════════════════════════════

@asynccontextmanager
async def get_db() -> AsyncIterator[aiosqlite.Connection]:
    db = await aiosqlite.connect(DB_PATH, timeout=15.0)
    try:
        db.row_factory = aiosqlite.Row
        await db.execute("PRAGMA foreign_keys = ON")
        yield db
    finally:
        await db.close()


async def _ensure_column(db: aiosqlite.Connection, table: str, column: str, ddl: str) -> None:
    async with db.execute(f"PRAGMA table_info({table})") as cur:
        cols = {row[1] for row in await cur.fetchall()}
    if column not in cols:
        await db.execute(f"ALTER TABLE {table} ADD COLUMN {ddl}")


async def init_db() -> None:
    async with get_db() as db:
        await db.execute("PRAGMA journal_mode = WAL")
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                label TEXT NOT NULL,
                phone TEXT UNIQUE NOT NULL,
                username TEXT DEFAULT '',
                telegram_id INTEGER DEFAULT 0,
                session_string TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active',
                cooldown_until INTEGER DEFAULT 0,
                daily_sent INTEGER NOT NULL DEFAULT 0,
                daily_limit INTEGER NOT NULL DEFAULT 80,
                total_sent INTEGER NOT NULL DEFAULT 0,
                last_reset_date TEXT NOT NULL DEFAULT '',
                last_error TEXT DEFAULT '',
                created_at INTEGER NOT NULL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS targets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id TEXT UNIQUE NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                group_link TEXT NOT NULL DEFAULT '',
                invite_hash TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 1,
                last_sent_at INTEGER DEFAULT 0,
                last_status TEXT DEFAULT '',
                created_at INTEGER NOT NULL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS campaigns (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                message_template TEXT NOT NULL,
                media_url TEXT DEFAULT '',
                sender_mode TEXT NOT NULL DEFAULT 'userbot',
                target_scope TEXT NOT NULL DEFAULT 'all',
                delay_min_sec INTEGER NOT NULL DEFAULT 20,
                delay_max_sec INTEGER NOT NULL DEFAULT 45,
                cycle_interval_min INTEGER NOT NULL DEFAULT 60,
                status TEXT NOT NULL DEFAULT 'paused',
                next_run_at INTEGER DEFAULT 0,
                last_run_at INTEGER DEFAULT 0,
                rotation_index INTEGER NOT NULL DEFAULT 0,
                total_sent INTEGER NOT NULL DEFAULT 0,
                total_failed INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS campaign_targets (
                campaign_id INTEGER NOT NULL,
                target_id INTEGER NOT NULL,
                PRIMARY KEY (campaign_id, target_id),
                FOREIGN KEY (campaign_id) REFERENCES campaigns(id) ON DELETE CASCADE,
                FOREIGN KEY (target_id) REFERENCES targets(id) ON DELETE CASCADE
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS dispatch_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                campaign_id INTEGER,
                account_id INTEGER,
                account_label TEXT NOT NULL,
                target_chat_id TEXT NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT DEFAULT '',
                created_at INTEGER NOT NULL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL DEFAULT ''
            )
            """
        )

        await _ensure_column(db, "accounts", "total_sent", "total_sent INTEGER NOT NULL DEFAULT 0")
        await _ensure_column(db, "targets", "group_link", "group_link TEXT NOT NULL DEFAULT ''")
        await _ensure_column(db, "targets", "invite_hash", "invite_hash TEXT NOT NULL DEFAULT ''")
        await _ensure_column(db, "campaigns", "target_scope", "target_scope TEXT NOT NULL DEFAULT 'all'")

        async with db.execute("PRAGMA table_info(campaign_targets)") as cur:
            ct_cols = {row[1] for row in await cur.fetchall()}
        if "chat_id" in ct_cols and "target_id" not in ct_cols:
            await db.execute(
                """
                CREATE TABLE campaign_targets_v2 (
                    campaign_id INTEGER NOT NULL,
                    target_id INTEGER NOT NULL,
                    PRIMARY KEY (campaign_id, target_id),
                    FOREIGN KEY (campaign_id) REFERENCES campaigns(id) ON DELETE CASCADE,
                    FOREIGN KEY (target_id) REFERENCES targets(id) ON DELETE CASCADE
                )
                """
            )
            await db.execute(
                """
                INSERT OR IGNORE INTO campaign_targets_v2 (campaign_id, target_id)
                SELECT ct.campaign_id, t.id
                FROM campaign_targets ct
                JOIN targets t ON t.chat_id = ct.chat_id
                """
            )
            await db.execute("DROP TABLE campaign_targets")
            await db.execute("ALTER TABLE campaign_targets_v2 RENAME TO campaign_targets")
            await db.execute(
                "UPDATE campaigns SET target_scope = 'selected' "
                "WHERE id IN (SELECT DISTINCT campaign_id FROM campaign_targets)"
            )

        await db.commit()


def _today_utc() -> str:
    return time.strftime("%Y-%m-%d", time.gmtime())


async def get_setting(key: str, default: str = "") -> str:
    async with get_db() as db:
        async with db.execute("SELECT value FROM settings WHERE key = ?", (key,)) as cur:
            row = await cur.fetchone()
            return str(row["value"]) if row else default


async def set_setting(key: str, value: str) -> None:
    async with get_db() as db:
        await db.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
        await db.commit()


async def get_all_settings() -> dict[str, str]:
    async with get_db() as db:
        async with db.execute("SELECT key, value FROM settings") as cur:
            return {str(r["key"]): str(r["value"]) for r in await cur.fetchall()}


async def upsert_account(
    label: str,
    phone: str,
    username: str,
    telegram_id: int,
    session_string: str,
    daily_limit: int = 80,
) -> int:
    now = int(time.time())
    today = _today_utc()
    async with get_db() as db:
        await db.execute(
            """
            INSERT INTO accounts (
                label, phone, username, telegram_id, session_string,
                status, cooldown_until, daily_sent, daily_limit, total_sent, last_reset_date, created_at
            ) VALUES (?, ?, ?, ?, ?, 'active', 0, 0, ?, 0, ?, ?)
            ON CONFLICT(phone) DO UPDATE SET
                label = excluded.label,
                username = excluded.username,
                telegram_id = excluded.telegram_id,
                session_string = excluded.session_string,
                daily_limit = excluded.daily_limit,
                status = 'active',
                cooldown_until = 0,
                last_error = ''
            """,
            (label, phone, username, telegram_id, session_string, daily_limit, today, now),
        )
        await db.commit()
        async with db.execute("SELECT id FROM accounts WHERE phone = ?", (phone,)) as cur:
            row = await cur.fetchone()
            return int(row["id"]) if row else 0


async def list_accounts() -> list[dict[str, Any]]:
    today = _today_utc()
    now = int(time.time())
    async with get_db() as db:
        await db.execute(
            "UPDATE accounts SET daily_sent = 0, last_reset_date = ? WHERE last_reset_date != ?",
            (today, today),
        )
        await db.execute(
            "UPDATE accounts SET status = 'active', cooldown_until = 0 WHERE status = 'cooldown' AND cooldown_until <= ?",
            (now,),
        )
        await db.commit()
        async with db.execute("SELECT * FROM accounts ORDER BY id ASC") as cur:
            return [dict(r) for r in await cur.fetchall()]


async def get_account(account_id: int) -> Optional[dict[str, Any]]:
    for acc in await list_accounts():
        if int(acc["id"]) == account_id:
            return acc
    return None


async def set_account_status(account_id: int, status: str) -> bool:
    async with get_db() as db:
        cur = await db.execute(
            "UPDATE accounts SET status = ?, cooldown_until = 0 WHERE id = ?",
            (status, account_id),
        )
        await db.commit()
        return cur.rowcount > 0


async def set_account_daily_limit(account_id: int, daily_limit: int) -> bool:
    async with get_db() as db:
        cur = await db.execute(
            "UPDATE accounts SET daily_limit = ? WHERE id = ?",
            (max(1, daily_limit), account_id),
        )
        await db.commit()
        return cur.rowcount > 0


async def delete_account(account_id: int) -> bool:
    async with get_db() as db:
        cur = await db.execute("DELETE FROM accounts WHERE id = ?", (account_id,))
        await db.commit()
        return cur.rowcount > 0


async def set_account_cooldown(account_id: int, seconds: int, reason: str) -> None:
    until = int(time.time()) + max(10, seconds)
    async with get_db() as db:
        await db.execute(
            "UPDATE accounts SET status = 'cooldown', cooldown_until = ?, last_error = ? WHERE id = ?",
            (until, reason[:300], account_id),
        )
        await db.commit()


async def mark_account_sent(account_id: int) -> None:
    async with get_db() as db:
        await db.execute(
            "UPDATE accounts SET daily_sent = daily_sent + 1, total_sent = total_sent + 1, last_error = '' WHERE id = ?",
            (account_id,),
        )
        await db.commit()


async def add_target(
    chat_id: str,
    title: str = "",
    group_link: str = "",
    invite_hash: str = "",
) -> int:
    now = int(time.time())
    clean_id = chat_id.strip()
    clean_title = title.strip()
    clean_link = group_link.strip()
    clean_hash = invite_hash.strip()

    async with get_db() as db:
        if clean_link:
            async with db.execute(
                "SELECT id FROM targets WHERE chat_id = ? OR group_link = ?",
                (clean_id, clean_link),
            ) as cur:
                existing = await cur.fetchone()
                if existing:
                    tid = int(existing["id"])
                    await db.execute(
                        """
                        UPDATE targets SET
                            title = CASE WHEN ? != '' THEN ? ELSE title END,
                            group_link = CASE WHEN ? != '' THEN ? ELSE group_link END,
                            invite_hash = CASE WHEN ? != '' THEN ? ELSE invite_hash END,
                            enabled = 1
                        WHERE id = ?
                        """,
                        (clean_title, clean_title, clean_link, clean_link, clean_hash, clean_hash, tid),
                    )
                    await db.commit()
                    return tid

        await db.execute(
            """
            INSERT INTO targets (chat_id, title, group_link, invite_hash, enabled, created_at)
            VALUES (?, ?, ?, ?, 1, ?)
            ON CONFLICT(chat_id) DO UPDATE SET
                title = CASE WHEN excluded.title != '' THEN excluded.title ELSE targets.title END,
                group_link = CASE WHEN excluded.group_link != '' THEN excluded.group_link ELSE targets.group_link END,
                invite_hash = CASE WHEN excluded.invite_hash != '' THEN excluded.invite_hash ELSE targets.invite_hash END,
                enabled = 1
            """,
            (clean_id, clean_title, clean_link, clean_hash, now),
        )
        await db.commit()
        async with db.execute("SELECT id FROM targets WHERE chat_id = ?", (clean_id,)) as cur:
            row = await cur.fetchone()
            return int(row["id"]) if row else 0


async def get_target(target_id: int) -> Optional[dict[str, Any]]:
    async with get_db() as db:
        async with db.execute("SELECT * FROM targets WHERE id = ?", (target_id,)) as cur:
            row = await cur.fetchone()
            return dict(row) if row else None


async def toggle_target_enabled(target_id: int) -> Optional[bool]:
    async with get_db() as db:
        async with db.execute("SELECT enabled FROM targets WHERE id = ?", (target_id,)) as cur:
            row = await cur.fetchone()
            if not row:
                return None
            new_val = 0 if int(row["enabled"]) else 1
        await db.execute("UPDATE targets SET enabled = ? WHERE id = ?", (new_val, target_id))
        await db.commit()
        return bool(new_val)


async def resolve_target_identity(target_id: int, new_chat_id: str, title: str = "") -> None:
    async with get_db() as db:
        async with db.execute(
            "SELECT id FROM targets WHERE chat_id = ? AND id != ?",
            (new_chat_id, target_id),
        ) as cur:
            duplicate = await cur.fetchone()

        if duplicate:
            dup_id = int(duplicate["id"])
            await db.execute(
                "INSERT OR IGNORE INTO campaign_targets (campaign_id, target_id) "
                "SELECT campaign_id, ? FROM campaign_targets WHERE target_id = ?",
                (dup_id, target_id),
            )
            if title:
                await db.execute("UPDATE targets SET title = ? WHERE id = ? AND title = ''", (title, dup_id))
            await db.execute("DELETE FROM targets WHERE id = ?", (target_id,))
        else:
            await db.execute(
                """
                UPDATE targets SET
                    chat_id = ?,
                    title = CASE WHEN ? != '' THEN ? ELSE title END
                WHERE id = ?
                """,
                (new_chat_id, title.strip(), title.strip(), target_id),
            )
        await db.commit()


async def remove_target(chat_id: str) -> bool:
    async with get_db() as db:
        cur = await db.execute("DELETE FROM targets WHERE chat_id = ?", (chat_id.strip(),))
        await db.commit()
        return cur.rowcount > 0


async def remove_target_by_id(target_id: int) -> bool:
    async with get_db() as db:
        cur = await db.execute("DELETE FROM targets WHERE id = ?", (target_id,))
        await db.commit()
        return cur.rowcount > 0


async def list_targets(only_enabled: bool = True) -> list[dict[str, Any]]:
    async with get_db() as db:
        query = (
            "SELECT * FROM targets WHERE enabled = 1 ORDER BY id ASC"
            if only_enabled
            else "SELECT * FROM targets ORDER BY id ASC"
        )
        async with db.execute(query) as cur:
            return [dict(r) for r in await cur.fetchall()]


async def update_target_status(target_id: int, status: str) -> None:
    now = int(time.time())
    async with get_db() as db:
        await db.execute(
            "UPDATE targets SET last_sent_at = ?, last_status = ? WHERE id = ?",
            (now, status, target_id),
        )
        await db.commit()


async def create_campaign(
    name: str,
    message_template: str,
    cycle_interval_min: int = 60,
    delay_min_sec: int = 20,
    delay_max_sec: int = 45,
    sender_mode: str = "userbot",
    media_url: str = "",
    target_scope: str = "all",
    target_ids: Optional[list[int]] = None,
) -> int:
    now = int(time.time())
    scope = "selected" if target_scope == "selected" else "all"
    async with get_db() as db:
        cur = await db.execute(
            """
            INSERT INTO campaigns (
                name, message_template, media_url, sender_mode, target_scope,
                delay_min_sec, delay_max_sec, cycle_interval_min, status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'paused', ?)
            """,
            (
                name.strip(),
                message_template,
                media_url.strip(),
                sender_mode,
                scope,
                max(5, delay_min_sec),
                max(delay_min_sec, delay_max_sec),
                max(0, cycle_interval_min),
                now,
            ),
        )
        campaign_id = int(cur.lastrowid or 0)
        for tid in target_ids or []:
            await db.execute(
                "INSERT OR IGNORE INTO campaign_targets (campaign_id, target_id) VALUES (?, ?)",
                (campaign_id, int(tid)),
            )
        await db.commit()
        return campaign_id


async def get_campaign(campaign_id: int) -> Optional[dict[str, Any]]:
    async with get_db() as db:
        async with db.execute("SELECT * FROM campaigns WHERE id = ?", (campaign_id,)) as cur:
            row = await cur.fetchone()
            return dict(row) if row else None


async def update_campaign_fields(campaign_id: int, **fields: Any) -> bool:
    allowed = {
        "name",
        "message_template",
        "media_url",
        "sender_mode",
        "target_scope",
        "delay_min_sec",
        "delay_max_sec",
        "cycle_interval_min",
    }
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return False
    set_clause = ", ".join(f"{k} = ?" for k in updates)
    values = list(updates.values()) + [campaign_id]
    async with get_db() as db:
        cur = await db.execute(f"UPDATE campaigns SET {set_clause} WHERE id = ?", values)
        await db.commit()
        return cur.rowcount > 0


async def delete_campaign(campaign_id: int) -> bool:
    async with get_db() as db:
        cur = await db.execute("DELETE FROM campaigns WHERE id = ?", (campaign_id,))
        await db.commit()
        return cur.rowcount > 0


async def get_campaign_target_ids(campaign_id: int) -> set[int]:
    async with get_db() as db:
        async with db.execute(
            "SELECT target_id FROM campaign_targets WHERE campaign_id = ?",
            (campaign_id,),
        ) as cur:
            rows = await cur.fetchall()
            return {int(r["target_id"]) for r in rows}


async def toggle_campaign_target(campaign_id: int, target_id: int) -> bool:
    async with get_db() as db:
        async with db.execute(
            "SELECT 1 FROM campaign_targets WHERE campaign_id = ? AND target_id = ?",
            (campaign_id, target_id),
        ) as cur:
            exists = await cur.fetchone() is not None

        if exists:
            await db.execute(
                "DELETE FROM campaign_targets WHERE campaign_id = ? AND target_id = ?",
                (campaign_id, target_id),
            )
            now_selected = False
        else:
            await db.execute(
                "INSERT OR IGNORE INTO campaign_targets (campaign_id, target_id) VALUES (?, ?)",
                (campaign_id, target_id),
            )
            now_selected = True

        await db.execute("UPDATE campaigns SET target_scope = 'selected' WHERE id = ?", (campaign_id,))
        await db.commit()
        return now_selected


async def add_campaign_target(campaign_id: int, target_id: int) -> None:
    async with get_db() as db:
        await db.execute(
            "INSERT OR IGNORE INTO campaign_targets (campaign_id, target_id) VALUES (?, ?)",
            (campaign_id, target_id),
        )
        await db.execute("UPDATE campaigns SET target_scope = 'selected' WHERE id = ?", (campaign_id,))
        await db.commit()


async def set_campaign_all_targets(campaign_id: int) -> None:
    async with get_db() as db:
        await db.execute("UPDATE campaigns SET target_scope = 'all' WHERE id = ?", (campaign_id,))
        await db.commit()


async def select_all_enabled_for_campaign(campaign_id: int) -> int:
    async with get_db() as db:
        await db.execute(
            "INSERT OR IGNORE INTO campaign_targets (campaign_id, target_id) "
            "SELECT ?, id FROM targets WHERE enabled = 1",
            (campaign_id,),
        )
        await db.execute("UPDATE campaigns SET target_scope = 'selected' WHERE id = ?", (campaign_id,))
        await db.commit()
        async with db.execute(
            "SELECT COUNT(*) AS cnt FROM campaign_targets WHERE campaign_id = ?",
            (campaign_id,),
        ) as cur:
            row = await cur.fetchone()
            return int(row["cnt"]) if row else 0


async def clear_campaign_targets(campaign_id: int) -> None:
    async with get_db() as db:
        await db.execute("DELETE FROM campaign_targets WHERE campaign_id = ?", (campaign_id,))
        await db.execute("UPDATE campaigns SET target_scope = 'selected' WHERE id = ?", (campaign_id,))
        await db.commit()


async def set_campaign_mode(campaign_id: int, sender_mode: str) -> bool:
    if sender_mode not in ("userbot", "bot", "hybrid"):
        return False
    return await update_campaign_fields(campaign_id, sender_mode=sender_mode)


async def list_campaigns() -> list[dict[str, Any]]:
    async with get_db() as db:
        async with db.execute("SELECT * FROM campaigns ORDER BY id ASC") as cur:
            return [dict(r) for r in await cur.fetchall()]


async def get_due_campaigns() -> list[dict[str, Any]]:
    now = int(time.time())
    async with get_db() as db:
        async with db.execute(
            "SELECT * FROM campaigns WHERE status = 'active' AND (next_run_at = 0 OR next_run_at <= ?)",
            (now,),
        ) as cur:
            return [dict(r) for r in await cur.fetchall()]


async def set_campaign_status(campaign_id: int, status: str, run_immediately: bool = False) -> bool:
    async with get_db() as db:
        if run_immediately:
            cur = await db.execute(
                "UPDATE campaigns SET status = ?, next_run_at = 0 WHERE id = ?",
                (status, campaign_id),
            )
        else:
            cur = await db.execute(
                "UPDATE campaigns SET status = ? WHERE id = ?",
                (status, campaign_id),
            )
        await db.commit()
        return cur.rowcount > 0


async def update_campaign_after_dispatch(
    campaign_id: int,
    sent_delta: int,
    failed_delta: int,
    rotation_index: int,
    next_run_at: int,
    completed: bool = False,
) -> None:
    now = int(time.time())
    async with get_db() as db:
        status_clause = ", status = 'completed'" if completed else ""
        await db.execute(
            f"""
            UPDATE campaigns SET
                total_sent = total_sent + ?,
                total_failed = total_failed + ?,
                rotation_index = ?,
                last_run_at = ?,
                next_run_at = ?
                {status_clause}
            WHERE id = ?
            """,
            (sent_delta, failed_delta, rotation_index, now, next_run_at, campaign_id),
        )
        await db.commit()


async def log_dispatch(
    campaign_id: Optional[int],
    account_id: Optional[int],
    account_label: str,
    target_chat_id: str,
    status: str,
    error_message: str = "",
) -> None:
    now = int(time.time())
    async with get_db() as db:
        await db.execute(
            """
            INSERT INTO dispatch_logs (
                campaign_id, account_id, account_label, target_chat_id, status, error_message, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (campaign_id, account_id, account_label, target_chat_id, status, error_message[:400], now),
        )
        await db.commit()


async def list_recent_logs(limit: int = 15, offset: int = 0, only_failed: bool = False) -> list[dict[str, Any]]:
    async with get_db() as db:
        where = "WHERE status != 'sent'" if only_failed else ""
        async with db.execute(
            f"SELECT * FROM dispatch_logs {where} ORDER BY id DESC LIMIT ? OFFSET ?",
            (max(1, min(limit, 50)), max(0, offset)),
        ) as cur:
            return [dict(r) for r in await cur.fetchall()]


# ═══════════════════════════════════════════════════════════════════════════
# 3. LOGGER BOT SERVICE
# ═══════════════════════════════════════════════════════════════════════════

def _parse_log_entity(raw_id: str) -> int | str:
    cleaned = raw_id.strip()
    if cleaned.lstrip("-").isdigit():
        return int(cleaned)
    if cleaned.startswith("https://t.me/"):
        cleaned = "@" + cleaned[len("https://t.me/") :].strip("/")
    elif cleaned.startswith("t.me/"):
        cleaned = "@" + cleaned[len("t.me/") :].strip("/")
    return cleaned


class LoggerService:
    """Dedicated Logger Bot service with live hot-reload & fallback to controller bot."""

    def __init__(self) -> None:
        self._fallback_bot: Optional[TelegramClient] = None
        self._logger_client: Optional[TelegramClient] = None
        self._active_token: str = ""
        self._lock = asyncio.Lock()
        self.last_error: str = ""

    def attach_fallback_bot(self, bot: TelegramClient) -> None:
        self._fallback_bot = bot

    async def get_config(self) -> dict[str, str]:
        db_cfg = await get_all_settings()
        custom_token = db_cfg.get("logger_bot_token", "").strip()
        effective_token = custom_token or ENV_LOGGER_BOT_TOKEN
        token_source = "custom" if custom_token else ("env" if ENV_LOGGER_BOT_TOKEN else "fallback")

        log_chat_id = db_cfg.get("log_chat_id", "").strip() or ENV_LOG_CHAT_ID
        enabled_default = "1" if log_chat_id else "0"
        enabled = db_cfg.get("logger_enabled", enabled_default) == "1"
        verbosity = db_cfg.get("logger_verbosity", "all")

        return {
            "enabled": "1" if enabled else "0",
            "custom_token": custom_token,
            "effective_token": effective_token,
            "token_source": token_source,
            "log_chat_id": log_chat_id,
            "verbosity": verbosity,
        }

    async def start_or_reload(self) -> tuple[bool, str]:
        async with self._lock:
            cfg = await self.get_config()
            token = cfg["effective_token"]

            if not token:
                await self._disconnect_dedicated()
                self.last_error = ""
                return True, "Using Controller Bot as logger fallback"

            if self._logger_client and self._logger_client.is_connected() and self._active_token == token:
                return True, "Logger Bot already connected"

            await self._disconnect_dedicated()
            try:
                client = TelegramClient(StringSession(), API_ID, API_HASH, connection_retries=2)
                await client.start(bot_token=token)
                self._logger_client = client
                self._active_token = token
                self.last_error = ""
                me = await client.get_me()
                uname = f"@{me.username}" if getattr(me, "username", None) else str(me.id)
                return True, f"Connected as {uname}"
            except Exception as exc:
                self._logger_client = None
                self._active_token = ""
                self.last_error = str(exc)
                return False, str(exc)

    async def _disconnect_dedicated(self) -> None:
        if self._logger_client is not None:
            try:
                if self._logger_client.is_connected():
                    await self._logger_client.disconnect()
            except Exception:
                pass
            self._logger_client = None
            self._active_token = ""

    async def shutdown(self) -> None:
        async with self._lock:
            await self._disconnect_dedicated()

    async def _get_sender_client(self) -> Optional[TelegramClient]:
        cfg = await self.get_config()
        if cfg["effective_token"]:
            if not self._logger_client or not self._logger_client.is_connected():
                await self.start_or_reload()
            if self._logger_client and self._logger_client.is_connected():
                return self._logger_client
        if self._fallback_bot and self._fallback_bot.is_connected():
            return self._fallback_bot
        return None

    async def send_raw(self, html_text: str, force: bool = False) -> tuple[bool, str]:
        cfg = await self.get_config()
        if not force and cfg["enabled"] != "1":
            return False, "Logger disabled"
        if not cfg["log_chat_id"]:
            return False, "Log Chat ID not configured"

        client = await self._get_sender_client()
        if client is None:
            return False, "No connected bot available for logging"

        entity = _parse_log_entity(cfg["log_chat_id"])
        try:
            await client.send_message(entity, html_text, parse_mode="html", link_preview=False)
            self.last_error = ""
            return True, "Sent"
        except Exception as exc:
            self.last_error = str(exc)
            return False, str(exc)

    async def send_test_log(self) -> tuple[bool, str]:
        cfg = await self.get_config()
        source = "Dedicated Logger Bot" if cfg["effective_token"] else "Controller Bot (Fallback)"
        msg = (
            "🧪 <b>RelayCast Logger Test</b>\n"
            f"• <b>Sender:</b> {html.escape(source)}\n"
            f"• <b>Log Chat:</b> <code>{html.escape(cfg['log_chat_id'] or 'unset')}</code>\n"
            f"• <b>Verbosity:</b> <code>{html.escape(cfg['verbosity'])}</code>\n"
            "✅ Logger integration is working properly."
        )
        return await self.send_raw(msg, force=True)

    async def log_event(self, title: str, details: str, icon: str = "📡") -> None:
        msg = f"{icon} <b>{html.escape(title)}</b>\n{details}"
        await self.send_raw(msg)

    async def log_dispatch(
        self,
        campaign_label: str,
        account_label: str,
        target_label: str,
        ok: bool,
        error: str = "",
    ) -> None:
        cfg = await self.get_config()
        if cfg["enabled"] != "1" or not cfg["log_chat_id"]:
            return
        if ok and cfg["verbosity"] == "summary_error":
            return

        status_line = "✅ <b>SENT</b>" if ok else "❌ <b>FAILED</b>"
        msg = (
            f"{status_line} | <b>{html.escape(campaign_label)}</b>\n"
            f"• <b>Sender:</b> {html.escape(account_label)}\n"
            f"• <b>Target:</b> <code>{html.escape(target_label)}</code>"
        )
        if error:
            msg += f"\n• <b>Error:</b> <code>{html.escape(error[:250])}</code>"
        await self.send_raw(msg)

    async def log_campaign_summary(
        self,
        campaign_name: str,
        sent: int,
        failed: int,
        duration_sec: int,
        next_run_min: int,
    ) -> None:
        schedule_txt = f"Next cycle in {next_run_min}m" if next_run_min > 0 else "One-shot completed"
        msg = (
            f"📊 <b>Campaign Cycle Finished: {html.escape(campaign_name)}</b>\n"
            f"• <b>Sent:</b> {sent}  |  <b>Failed:</b> {failed}\n"
            f"• <b>Duration:</b> {duration_sec}s\n"
            f"• <b>Schedule:</b> {html.escape(schedule_txt)}"
        )
        await self.send_raw(msg)

    async def set_token_and_reload(self, token: str) -> tuple[bool, str]:
        await set_setting("logger_bot_token", token.strip())
        return await self.start_or_reload()


# ═══════════════════════════════════════════════════════════════════════════
# 4. USERBOT POOL & CAMPAIGN ENGINE
# ═══════════════════════════════════════════════════════════════════════════

_SPINTAX_PATTERN = re.compile(r"\{([^{}]+)\}")
_TG_INVITE_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me)/(?:\+|joinchat/)([A-Za-z0-9_-]+)(?:[/?].*)?$",
    re.IGNORECASE,
)
_TG_PRIVATE_POST_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me)/c/(\d+)(?:/\d+)?(?:[/?].*)?$",
    re.IGNORECASE,
)
_TG_PUBLIC_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me)/([A-Za-z0-9_]{3,})(?:/\d+)?(?:[/?].*)?$",
    re.IGNORECASE,
)


def render_spintax(template: str) -> str:
    text = template
    while True:
        match = _SPINTAX_PATTERN.search(text)
        if not match:
            break
        choices = match.group(1).split("|")
        text = text[: match.start()] + random.choice(choices) + text[match.end() :]
    return text


def is_valid_media_url(url: str) -> bool:
    if not url:
        return False
    parsed = urlparse(url)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def parse_target_input(raw_entry: str) -> Optional[dict[str, str]]:
    line = raw_entry.strip()
    if not line:
        return None

    title = ""
    if "|" in line:
        addr, custom_title = line.split("|", 1)
        line = addr.strip()
        title = custom_title.strip()

    if not line:
        return None

    m_inv = _TG_INVITE_RE.match(line)
    if m_inv:
        inv_hash = m_inv.group(1)
        return {
            "chat_id": f"invite:{inv_hash}",
            "title": title or f"Invite ({inv_hash[:8]}...)",
            "group_link": f"https://t.me/+{inv_hash}",
            "invite_hash": inv_hash,
        }

    m_priv = _TG_PRIVATE_POST_RE.match(line)
    if m_priv:
        channel_num = m_priv.group(1)
        return {
            "chat_id": f"-100{channel_num}",
            "title": title,
            "group_link": f"https://t.me/c/{channel_num}",
            "invite_hash": "",
        }

    m_pub = _TG_PUBLIC_RE.match(line)
    if m_pub:
        username = m_pub.group(1)
        return {
            "chat_id": f"@{username}",
            "title": title or f"@{username}",
            "group_link": f"https://t.me/{username}",
            "invite_hash": "",
        }

    if line.startswith("@") and len(line) > 3:
        uname = line[1:].strip()
        return {
            "chat_id": f"@{uname}",
            "title": title or f"@{uname}",
            "group_link": f"https://t.me/{uname}",
            "invite_hash": "",
        }

    if line.lstrip("-").isdigit():
        return {"chat_id": line, "title": title, "group_link": "", "invite_hash": ""}

    return None


def parse_bulk_targets(raw_text: str) -> list[dict[str, str]]:
    results: list[dict[str, str]] = []
    for raw_line in raw_text.splitlines():
        stripped = raw_line.strip()
        if not stripped:
            continue
        if "|" in stripped:
            parsed = parse_target_input(stripped)
            if parsed:
                results.append(parsed)
        else:
            for token in re.split(r"[\s,]+", stripped):
                parsed = parse_target_input(token)
                if parsed:
                    results.append(parsed)
    return results


def parse_chat_entity(raw_id: str) -> int | str:
    cleaned = raw_id.strip()
    if cleaned.lstrip("-").isdigit():
        return int(cleaned)
    return cleaned


class UserbotPool:
    def __init__(self, logger_service: Optional[LoggerService] = None) -> None:
        self._clients: dict[int, TelegramClient] = {}
        self._bot_client: Optional[TelegramClient] = None
        self._running_campaigns: set[int] = set()
        self.logger = logger_service or LoggerService()

    def attach_bot_client(self, bot: TelegramClient) -> None:
        self._bot_client = bot
        self.logger.attach_fallback_bot(bot)

    def is_campaign_running(self, campaign_id: int) -> bool:
        return campaign_id in self._running_campaigns

    async def get_client(self, account: dict[str, Any]) -> TelegramClient:
        account_id = int(account["id"])
        client = self._clients.get(account_id)
        if client is None:
            client = TelegramClient(
                StringSession(account["session_string"]),
                API_ID,
                API_HASH,
                connection_retries=3,
            )
            self._clients[account_id] = client

        if not client.is_connected():
            await client.connect()
        return client

    async def drop_client(self, account_id: int) -> None:
        client = self._clients.pop(account_id, None)
        if client is not None:
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:
                pass

    async def disconnect_all(self) -> None:
        for client in self._clients.values():
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:
                pass
        self._clients.clear()

    async def sync_dialogs_to_targets(
        self,
        account: dict[str, Any],
        limit: int = 100,
    ) -> list[tuple[str, str, str]]:
        client = await self.get_client(account)
        dialogs = await client.get_dialogs(limit=limit)
        found: list[tuple[str, str, str]] = []
        for dialog in dialogs:
            if dialog.is_group or dialog.is_channel:
                chat_id = str(dialog.id)
                title = dialog.name or chat_id
                uname = getattr(dialog.entity, "username", None)
                group_link = f"https://t.me/{uname}" if uname else ""
                found.append((chat_id, title, group_link))
        return found

    async def resolve_target_with_userbot(
        self,
        account: dict[str, Any],
        target: dict[str, Any],
        allow_join: bool = True,
    ) -> tuple[Optional[int | str], str]:
        client = await self.get_client(account)
        raw_chat_id = str(target["chat_id"])
        invite_hash = str(target.get("invite_hash") or "").strip()
        target_id = int(target["id"])

        if not invite_hash and raw_chat_id.startswith("invite:"):
            invite_hash = raw_chat_id.split(":", 1)[1]

        if invite_hash:
            try:
                invite_info = await client(CheckChatInviteRequest(invite_hash))
                if isinstance(invite_info, ChatInviteAlready):
                    peer_id = tg_utils.get_peer_id(invite_info.chat)
                    chat_title = getattr(invite_info.chat, "title", "") or ""
                    await resolve_target_identity(target_id, str(peer_id), chat_title)
                    return peer_id, ""
                if not allow_join:
                    return None, "Not joined to invite link (Auto-Join disabled)"
                updates = await client(ImportChatInviteRequest(invite_hash))
                chats = getattr(updates, "chats", None) or []
                if chats:
                    peer_id = tg_utils.get_peer_id(chats[0])
                    chat_title = getattr(chats[0], "title", "") or ""
                    await resolve_target_identity(target_id, str(peer_id), chat_title)
                    return peer_id, ""
                return None, "Joined invite link, but chat entity was not returned"
            except UserAlreadyParticipantError:
                invite_info = await client(CheckChatInviteRequest(invite_hash))
                if isinstance(invite_info, ChatInviteAlready):
                    peer_id = tg_utils.get_peer_id(invite_info.chat)
                    chat_title = getattr(invite_info.chat, "title", "") or ""
                    await resolve_target_identity(target_id, str(peer_id), chat_title)
                    return peer_id, ""
                return None, "Already participant, failed to resolve peer ID"
            except (InviteHashExpiredError, InviteHashInvalidError):
                return None, "Invite link is invalid or expired"
            except FloodWaitError as exc:
                await set_account_cooldown(int(account["id"]), exc.seconds + 15, f"FloodWait {exc.seconds}s")
                return None, f"FloodWait ({exc.seconds}s) while resolving invite"
            except Exception as exc:
                return None, f"Invite resolution failed: {exc}"

        return parse_chat_entity(raw_chat_id), ""

    async def send_via_userbot(
        self,
        account: dict[str, Any],
        target: dict[str, Any],
        message_text: str,
        media_url: str = "",
        allow_join: bool = True,
    ) -> tuple[bool, str]:
        client = await self.get_client(account)
        entity, resolve_err = await self.resolve_target_with_userbot(account, target, allow_join=allow_join)
        if entity is None:
            return False, resolve_err

        async def _do_send(dest: int | str) -> None:
            if is_valid_media_url(media_url):
                await client.send_file(dest, media_url, caption=message_text, parse_mode="md")
            else:
                await client.send_message(dest, message_text, parse_mode="md")

        try:
            await _do_send(entity)
            return True, ""
        except (UserNotParticipantError, ChannelPrivateError) as exc:
            if allow_join and (str(target["chat_id"]).startswith("@") or target.get("group_link")):
                join_ref = target["chat_id"] if str(target["chat_id"]).startswith("@") else target.get("group_link", "")
                if join_ref and "t.me/+" not in join_ref and "joinchat/" not in join_ref:
                    try:
                        await client(JoinChannelRequest(parse_chat_entity(join_ref)))
                        await asyncio.sleep(1.5)
                        await _do_send(entity)
                        return True, ""
                    except Exception as join_exc:
                        return False, f"Auto-join failed: {join_exc}"
            return False, f"Not a participant / private chat ({exc})"
        except ValueError:
            group_link = str(target.get("group_link") or "")
            if group_link and "t.me/+" not in group_link and "joinchat/" not in group_link and "/c/" not in group_link:
                try:
                    resolved = await client.get_entity(group_link)
                    await _do_send(resolved)
                    return True, ""
                except Exception as exc:
                    return False, f"Entity lookup failed: {exc}"
            return False, "Chat entity not in session cache (sync dialogs or add group link)"
        except FloodWaitError as exc:
            await set_account_cooldown(int(account["id"]), exc.seconds + 15, f"FloodWait {exc.seconds}s")
            await self.logger.log_event(
                "Account FloodWait Cooldown",
                f"• <b>Account:</b> {html.escape(account['label'])}\n• <b>Cooldown:</b> {exc.seconds + 15}s",
                icon="⏳",
            )
            return False, f"FloodWait ({exc.seconds}s)"
        except PeerFloodError:
            await set_account_cooldown(int(account["id"]), 3600, "PeerFlood limit")
            await self.logger.log_event(
                "Account PeerFlood Alert",
                f"• <b>Account:</b> {html.escape(account['label'])}\n• <b>Action:</b> Cooled down for 1 hour",
                icon="🚨",
            )
            return False, "PeerFlood limit — cooled down 1h"
        except ChatWriteForbiddenError:
            return False, "Write forbidden in target chat"
        except Exception as exc:
            return False, str(exc)

    async def send_via_bot(
        self,
        target: dict[str, Any],
        message_text: str,
        media_url: str = "",
    ) -> tuple[bool, str]:
        if self._bot_client is None or not self._bot_client.is_connected():
            return False, "Bot client is not connected"
        raw_id = str(target["chat_id"])
        if raw_id.startswith("invite:"):
            return False, "Bot mode cannot join invite links; resolve with Userbot first"
        entity = parse_chat_entity(raw_id)
        try:
            if is_valid_media_url(media_url):
                await self._bot_client.send_file(entity, media_url, caption=message_text, parse_mode="md")
            else:
                await self._bot_client.send_message(entity, message_text, parse_mode="md")
            return True, ""
        except FloodWaitError as exc:
            await asyncio.sleep(min(exc.seconds, 60))
            return False, f"Bot FloodWait ({exc.seconds}s)"
        except Exception as exc:
            return False, str(exc)

    def _pick_account(
        self,
        eligible: list[dict[str, Any]],
        rotation_index: int,
    ) -> tuple[Optional[dict[str, Any]], int]:
        if not eligible:
            return None, rotation_index
        chosen = eligible[rotation_index % len(eligible)]
        return chosen, rotation_index + 1

    async def get_campaign_targets(self, campaign: dict[str, Any]) -> list[dict[str, Any]]:
        all_targets = await list_targets(only_enabled=True)
        if campaign.get("target_scope", "all") != "selected":
            return all_targets
        selected_ids = await get_campaign_target_ids(int(campaign["id"]))
        return [t for t in all_targets if int(t["id"]) in selected_ids]

    async def run_campaign_once(self, campaign: dict[str, Any]) -> tuple[int, int]:
        cid = int(campaign["id"])
        if cid in self._running_campaigns:
            return 0, 0
        self._running_campaigns.add(cid)

        started_at = time.time()
        sent_count = 0
        failed_count = 0
        rot_idx = int(campaign["rotation_index"])
        mode = campaign["sender_mode"]
        auto_join = (await get_setting("auto_join_links", "1")) == "1"

        try:
            fresh = await get_campaign(cid)
            if fresh:
                campaign = fresh
                mode = campaign["sender_mode"]

            targets = await self.get_campaign_targets(campaign)
            if not targets:
                await self.logger.log_event(
                    f"Campaign Skipped: {campaign['name']}",
                    "No enabled targets/group links matched this campaign.",
                    icon="⚠️",
                )
                interval_min = int(campaign["cycle_interval_min"])
                next_run = int(time.time()) + interval_min * 60 if interval_min > 0 else 0
                await update_campaign_after_dispatch(
                    cid, 0, 0, rot_idx, next_run, completed=(interval_min == 0)
                )
                return 0, 0

            await self.logger.log_event(
                f"Campaign Started: {campaign['name']}",
                f"• <b>Mode:</b> <code>{html.escape(mode)}</code>\n• <b>Targets:</b> {len(targets)}",
                icon="🚀",
            )

            for idx, target in enumerate(targets):
                target_label = target.get("title") or target.get("group_link") or target["chat_id"]
                rendered = render_spintax(campaign["message_template"]).replace(
                    "{{title}}", target.get("title") or target["chat_id"]
                )

                use_bot = mode == "bot"
                if mode == "hybrid" and rot_idx % 2 == 1 and self._bot_client is not None:
                    use_bot = True

                if use_bot:
                    ok, err = await self.send_via_bot(
                        target=target,
                        message_text=rendered,
                        media_url=campaign.get("media_url") or "",
                    )
                    rot_idx += 1
                    sender_name = "Controller Bot"
                    if ok:
                        sent_count += 1
                        await update_target_status(int(target["id"]), "sent")
                        await log_dispatch(cid, None, sender_name, target["chat_id"], "sent")
                    else:
                        failed_count += 1
                        await update_target_status(int(target["id"]), "failed")
                        await log_dispatch(cid, None, sender_name, target["chat_id"], "failed", err)
                    await self.logger.log_dispatch(campaign["name"], sender_name, target_label, ok, err)
                else:
                    accounts = await list_accounts()
                    eligible = [
                        acc
                        for acc in accounts
                        if acc["status"] == "active" and int(acc["daily_sent"]) < int(acc["daily_limit"])
                    ]
                    account, rot_idx = self._pick_account(eligible, rot_idx)
                    if account is None:
                        err_msg = "All userbot accounts are paused, in cooldown, or at daily limit"
                        await log_dispatch(cid, None, "No healthy account", target["chat_id"], "failed", err_msg)
                        await self.logger.log_dispatch(
                            campaign["name"], "Userbot Pool", target_label, False, err_msg
                        )
                        failed_count += 1
                        break

                    ok, err = await self.send_via_userbot(
                        account=account,
                        target=target,
                        message_text=rendered,
                        media_url=campaign.get("media_url") or "",
                        allow_join=auto_join,
                    )
                    if ok:
                        sent_count += 1
                        await mark_account_sent(int(account["id"]))
                        await update_target_status(int(target["id"]), "sent")
                        await log_dispatch(cid, int(account["id"]), account["label"], target["chat_id"], "sent")
                    else:
                        failed_count += 1
                        await update_target_status(int(target["id"]), "failed")
                        await log_dispatch(cid, int(account["id"]), account["label"], target["chat_id"], "failed", err)
                    await self.logger.log_dispatch(campaign["name"], account["label"], target_label, ok, err)

                if idx < len(targets) - 1:
                    delay = random.randint(int(campaign["delay_min_sec"]), int(campaign["delay_max_sec"]))
                    await asyncio.sleep(delay)

            interval_min = int(campaign["cycle_interval_min"])
            next_run = int(time.time()) + interval_min * 60 if interval_min > 0 else 0
            await update_campaign_after_dispatch(
                cid, sent_count, failed_count, rot_idx, next_run, completed=(interval_min == 0)
            )
            duration = int(time.time() - started_at)
            await self.logger.log_campaign_summary(campaign["name"], sent_count, failed_count, duration, interval_min)
        finally:
            self._running_campaigns.discard(cid)

        return sent_count, failed_count

    def trigger_campaign_now(self, campaign: dict[str, Any]) -> bool:
        cid = int(campaign["id"])
        if cid in self._running_campaigns:
            return False
        asyncio.create_task(self.run_campaign_once(campaign))
        return True

    async def broadcast_now(self, message_template: str) -> tuple[int, int]:
        targets = await list_targets(only_enabled=True)
        auto_join = (await get_setting("auto_join_links", "1")) == "1"
        sent = 0
        failed = 0
        rot = 0

        await self.logger.log_event(
            "Quick Broadcast Started",
            f"• <b>Targets:</b> {len(targets)}",
            icon="⚡",
        )

        for idx, target in enumerate(targets):
            accounts = await list_accounts()
            eligible = [
                a for a in accounts if a["status"] == "active" and int(a["daily_sent"]) < int(a["daily_limit"])
            ]
            account, rot = self._pick_account(eligible, rot)
            rendered = render_spintax(message_template).replace(
                "{{title}}", target.get("title") or target["chat_id"]
            )
            target_label = target.get("title") or target.get("group_link") or target["chat_id"]

            if account is not None:
                ok, err = await self.send_via_userbot(
                    account, target, rendered, allow_join=auto_join
                )
                if ok:
                    sent += 1
                    await mark_account_sent(int(account["id"]))
                    await update_target_status(int(target["id"]), "sent")
                    await log_dispatch(None, int(account["id"]), account["label"], target["chat_id"], "sent")
                else:
                    failed += 1
                    await update_target_status(int(target["id"]), "failed")
                    await log_dispatch(None, int(account["id"]), account["label"], target["chat_id"], "failed", err)
                await self.logger.log_dispatch("Quick Broadcast", account["label"], target_label, ok, err)
            elif self._bot_client is not None:
                ok, err = await self.send_via_bot(target, rendered)
                if ok:
                    sent += 1
                    await update_target_status(int(target["id"]), "sent")
                    await log_dispatch(None, None, "Controller Bot", target["chat_id"], "sent")
                else:
                    failed += 1
                    await update_target_status(int(target["id"]), "failed")
                    await log_dispatch(None, None, "Controller Bot", target["chat_id"], "failed", err)
                await self.logger.log_dispatch("Quick Broadcast", "Controller Bot", target_label, ok, err)
            else:
                failed += 1

            if idx < len(targets) - 1:
                await asyncio.sleep(random.randint(15, 30))

        await self.logger.log_campaign_summary("Quick Broadcast", sent, failed, 0, 0)
        return sent, failed

    async def scheduler_loop(self) -> None:
        while True:
            try:
                due = await get_due_campaigns()
                for campaign in due:
                    if int(campaign["id"]) not in self._running_campaigns:
                        asyncio.create_task(self.run_campaign_once(campaign))
            except Exception as exc:
                print(f"[scheduler] error: {exc}")
            await asyncio.sleep(5)


# ═══════════════════════════════════════════════════════════════════════════
# 5. INLINE BOT CONTROLLER (Dashboard, Wizards, Group Links, Userbot Login)
# ═══════════════════════════════════════════════════════════════════════════

def _esc(val: Any) -> str:
    return html.escape(str(val or ""))


def _fmt_ago(ts: int) -> str:
    if not ts:
        return "never"
    diff = max(0, int(time.time()) - ts)
    if diff < 60:
        return f"{diff}s ago"
    if diff < 3600:
        return f"{diff // 60}m ago"
    if diff < 86400:
        return f"{diff // 3600}h ago"
    return f"{diff // 86400}d ago"


def _fmt_eta(ts: int) -> str:
    if not ts:
        return "now"
    diff = ts - int(time.time())
    if diff <= 0:
        return "due now"
    if diff < 60:
        return f"in {diff}s"
    return f"in {diff // 60}m"


def _status_badge(status: str) -> str:
    return {
        "active": "🟢 Active",
        "paused": "⏸ Paused",
        "completed": "✅ Completed",
        "cooldown": "⏳ Cooldown",
    }.get(status, status)


def create_bot_controller(pool: UserbotPool) -> TelegramClient:
    bot = TelegramClient("controller_bot", API_ID, API_HASH)
    pool.attach_bot_client(bot)

    user_state: dict[int, dict[str, Any]] = {}
    login_clients: dict[int, TelegramClient] = {}

    async def cleanup_login_client(uid: int) -> None:
        client = login_clients.pop(uid, None)
        if client is not None:
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:
                pass

    def is_owner(event: events.NewMessage.Event | events.CallbackQuery.Event) -> bool:
        return OWNER_ID > 0 and int(event.sender_id or 0) == OWNER_ID

    async def render_view(
        event: events.NewMessage.Event | events.CallbackQuery.Event,
        text: str,
        buttons: list[list[Any]],
        toast: Optional[str] = None,
        edit: bool = True,
    ) -> None:
        if isinstance(event, events.CallbackQuery.Event):
            try:
                if edit:
                    await event.edit(text, buttons=buttons, parse_mode="html", link_preview=False)
                else:
                    await event.respond(text, buttons=buttons, parse_mode="html", link_preview=False)
            except MessageNotModifiedError:
                pass
            await event.answer(toast or "")
        else:
            await event.respond(text, buttons=buttons, parse_mode="html", link_preview=False)

    # ─────────────────────────── View Builders ───────────────────────────

    async def build_home_view() -> tuple[str, list[list[Any]]]:
        accounts = await list_accounts()
        targets = await list_targets(only_enabled=False)
        campaigns = await list_campaigns()
        logger_cfg = await pool.logger.get_config()

        active_accs = sum(1 for a in accounts if a["status"] == "active")
        enabled_tgts = sum(1 for t in targets if int(t["enabled"]) == 1)
        active_camps = sum(1 for c in campaigns if c["status"] == "active")
        logger_state = (
            f"🟢 ON ({_esc(logger_cfg['log_chat_id'])})"
            if logger_cfg["enabled"] == "1" and logger_cfg["log_chat_id"]
            else "🔴 OFF"
        )

        text = (
            "🚀 <b>RelayCast AdBot Control Panel</b>\n\n"
            f"• <b>Userbots:</b> {active_accs}/{len(accounts)} active\n"
            f"• <b>Group Links / Targets:</b> {enabled_tgts}/{len(targets)} enabled\n"
            f"• <b>Campaigns:</b> {active_camps} running ({len(campaigns)} total)\n"
            f"• <b>Logger Bot:</b> {logger_state}\n\n"
            "Select a section below:"
        )
        buttons = [
            [
                Button.inline("📢 Campaigns", b"m:camps:0"),
                Button.inline("🔗 Group Links", b"m:tgts:0"),
            ],
            [
                Button.inline("🤖 Userbots", b"m:accs"),
                Button.inline("⚡ Broadcast", b"m:bc"),
            ],
            [
                Button.inline("📡 Logger Bot", b"m:log"),
                Button.inline("📜 Logs", b"m:logs:all:0"),
            ],
            [
                Button.inline("❓ Help & Guide", b"m:help:overview"),
                Button.inline("🔄 Refresh", b"m:home"),
            ],
        ]
        return text, buttons

    def build_help_view(page: str = "overview") -> tuple[str, list[list[Any]]]:
        if page == "links":
            text = (
                "🔗 <b>Help: Group Links &amp; Targets</b>\n\n"
                "Add promotional destinations in any format:\n"
                "• Public group link: <code>https://t.me/mygroup</code>\n"
                "• Private invite link: <code>https://t.me/+AbCdEf123</code>\n"
                "• Username or ID: <code>@mygroup</code> or <code>-1001234567890</code>\n"
                "• Custom title: <code>https://t.me/mygroup | VIP Promo</code>\n\n"
                "💡 <b>Bulk Paste:</b> Send multiple links separated by new lines!\n"
                "💡 <b>Auto-Join:</b> Userbots automatically join invite/public links when enabled.\n"
                "💡 <b>Per-Campaign Selection:</b> Open any campaign → <b>Group Links</b>."
            )
        elif page == "spintax":
            text = (
                "✍️ <b>Help: Spintax, Variables &amp; Media</b>\n\n"
                "• <b>Spintax:</b> <code>{Hi|Hello|Hey}</code> randomizes wording per message.\n"
                "• <b>Group Title:</b> <code>{{title}}</code> inserts the group name.\n"
                "• <b>Markdown:</b> Supports <code>**bold**</code>, <code>__italic__</code>, "
                "<code>[link](https://example.com)</code>.\n"
                "• <b>Media URL:</b> Direct <code>https://...</code> image/video link.\n"
                "• <b>Modes:</b> <code>userbot</code>, <code>bot</code>, or <code>hybrid</code>."
            )
        elif page == "logger":
            text = (
                "📡 <b>Help: Logger Bot Setup</b>\n\n"
                "Receive real-time alerts &amp; dispatch logs in a private channel, group, or DM:\n"
                "1. (Optional) Create a 2nd bot in <code>@BotFather</code> for dedicated logging.\n"
                "2. Add it as Admin in your log channel/group (or start it in DM).\n"
                "3. Open <b>📡 Logger Bot</b> → set Token (optional) + Log Chat ID → tap <b>🧪 Test Log</b>."
            )
        elif page == "cmds":
            text = (
                "⌨️ <b>Help: Slash Command Shortcuts</b>\n\n"
                "• <code>/start</code> or <code>/menu</code> — Main dashboard\n"
                "• <code>/help</code> — Help Guide\n"
                "• <code>/addid &lt;link_or_id&gt;</code> — Quick-add group link\n"
                "• <code>/myids</code> — Group Links manager\n"
                "• <code>/syncids</code> — Sync groups from first active userbot\n"
                "• <code>/campaigns</code> — Campaigns manager\n"
                "• <code>/newcampaign Name | 60 | Ad text</code> — Quick-create\n"
                "• <code>/run &lt;id&gt;</code> / <code>/pause &lt;id&gt;</code> — Start or pause\n"
                "• <code>/broadcast &lt;ad_text&gt;</code> — Immediate blast\n"
                "• <code>/accounts</code> — Userbot pool\n"
                "• <code>/logger</code> — Logger Bot settings\n"
                "• <code>/logs</code> — Recent dispatch logs"
            )
        else:
            text = (
                "❓ <b>RelayCast AdBot — Help &amp; Quick Start</b>\n\n"
                "1️⃣ Open <b>🤖 Userbots</b> → <b>➕ Add Userbot</b> right here in Telegram!\n"
                "2️⃣ Open <b>🔗 Group Links</b> to paste target links or sync joined groups.\n"
                "3️⃣ Open <b>📡 Logger Bot</b> (optional) to receive live dispatch logs.\n"
                "4️⃣ Open <b>📢 Campaigns</b> → <b>➕ New Campaign</b> to launch!"
            )

        buttons = [
            [
                Button.inline("🔗 Group Links", b"m:help:links"),
                Button.inline("✍️ Spintax & Modes", b"m:help:spintax"),
            ],
            [
                Button.inline("📡 Logger Bot", b"m:help:logger"),
                Button.inline("⌨️ Commands", b"m:help:cmds"),
            ],
            [
                Button.inline("📖 Overview", b"m:help:overview"),
                Button.inline("🏠 Main Menu", b"m:home"),
            ],
        ]
        return text, buttons

    async def build_targets_view(page: int = 0) -> tuple[str, list[list[Any]]]:
        targets = await list_targets(only_enabled=False)
        total = len(targets)
        total_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
        page = max(0, min(page, total_pages - 1))
        chunk = targets[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]

        if not targets:
            text = (
                "🔗 <b>Group Links &amp; Targets</b>\n\n"
                "No targets added yet.\n"
                "Tap <b>➕ Add Group Link(s)</b> to paste <code>t.me/...</code> links, "
                "or <b>🔄 Sync Userbot</b> to import joined groups."
            )
        else:
            lines = [f"🔗 <b>Group Links &amp; Targets</b> ({total} total | Page {page + 1}/{total_pages})\n"]
            for t in chunk:
                icon = "✅" if int(t["enabled"]) else "⏸"
                title = _esc(t["title"] or t["group_link"] or t["chat_id"])
                status = _esc(t["last_status"] or "pending")
                lines.append(f"{icon} <b>#{t['id']}</b> {title} — <code>{status}</code>")
            text = "\n".join(lines)

        buttons: list[list[Any]] = []
        for t in chunk:
            icon = "✅" if int(t["enabled"]) else "⏸"
            label = (t["title"] or t["group_link"] or t["chat_id"])[:28]
            buttons.append([Button.inline(f"{icon} {label}", f"t:v:{t['id']}:{page}".encode())])

        nav: list[Any] = []
        if page > 0:
            nav.append(Button.inline("⬅️ Prev", f"m:tgts:{page - 1}".encode()))
        if page < total_pages - 1:
            nav.append(Button.inline("Next ➡️", f"m:tgts:{page + 1}".encode()))
        if nav:
            buttons.append(nav)

        buttons.append(
            [
                Button.inline("➕ Add Group Link(s)", b"t:add"),
                Button.inline("🔄 Sync Userbot", b"t:sync"),
            ]
        )
        buttons.append([Button.inline("🏠 Main Menu", b"m:home")])
        return text, buttons

    async def build_target_detail_view(target_id: int, back_page: int = 0) -> tuple[str, list[list[Any]]]:
        t = await get_target(target_id)
        if not t:
            return "Target not found.", [[Button.inline("⬅️ Back", f"m:tgts:{back_page}".encode())]]

        enabled = bool(int(t["enabled"]))
        link = t.get("group_link") or ""
        text = (
            f"🎯 <b>Target #{t['id']}</b>\n\n"
            f"• <b>Title:</b> {_esc(t['title'] or 'Untitled')}\n"
            f"• <b>Chat ID:</b> <code>{_esc(t['chat_id'])}</code>\n"
            f"• <b>Group Link:</b> {_esc(link or 'None')}\n"
            f"• <b>State:</b> {'✅ Enabled' if enabled else '⏸ Disabled'}\n"
            f"• <b>Last Dispatch:</b> {_esc(t['last_status'] or 'never')} ({_fmt_ago(int(t['last_sent_at'] or 0))})"
        )

        buttons: list[list[Any]] = []
        if link.startswith("https://"):
            buttons.append([Button.url("🌐 Open Group Link", link)])

        buttons.append(
            [
                Button.inline("⏸ Disable" if enabled else "✅ Enable", f"t:tog:{target_id}:{back_page}".encode()),
                Button.inline("🔗 Resolve / Join", f"t:join:{target_id}:{back_page}".encode()),
            ]
        )
        buttons.append(
            [
                Button.inline("🗑 Remove", f"t:del:{target_id}:{back_page}".encode()),
                Button.inline("⬅️ Back", f"m:tgts:{back_page}".encode()),
            ]
        )
        return text, buttons

    async def build_campaigns_view(page: int = 0) -> tuple[str, list[list[Any]]]:
        campaigns = await list_campaigns()
        total = len(campaigns)
        total_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
        page = max(0, min(page, total_pages - 1))
        chunk = campaigns[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]

        if not campaigns:
            text = (
                "📢 <b>Campaigns</b>\n\n"
                "No campaigns created yet.\n"
                "Tap <b>➕ New Campaign</b> to launch the step-by-step setup wizard!"
            )
        else:
            lines = [f"📢 <b>Campaigns</b> ({total} total | Page {page + 1}/{total_pages})\n"]
            for c in chunk:
                running_tag = " ⚡" if pool.is_campaign_running(int(c["id"])) else ""
                lines.append(
                    f"<b>#{c['id']} {_esc(c['name'])}</b>{running_tag}\n"
                    f"   {_status_badge(c['status'])} · <code>{c['sender_mode']}</code> · "
                    f"every {c['cycle_interval_min']}m · sent {c['total_sent']}"
                )
            text = "\n".join(lines)

        buttons: list[list[Any]] = []
        for c in chunk:
            icon = "🟢" if c["status"] == "active" else ("✅" if c["status"] == "completed" else "⏸")
            buttons.append([Button.inline(f"{icon} #{c['id']} {c['name'][:26]}", f"c:v:{c['id']}".encode())])

        nav: list[Any] = []
        if page > 0:
            nav.append(Button.inline("⬅️ Prev", f"m:camps:{page - 1}".encode()))
        if page < total_pages - 1:
            nav.append(Button.inline("Next ➡️", f"m:camps:{page + 1}".encode()))
        if nav:
            buttons.append(nav)

        buttons.append(
            [
                Button.inline("➕ New Campaign", b"c:new"),
                Button.inline("🏠 Main Menu", b"m:home"),
            ]
        )
        return text, buttons

    async def build_campaign_detail_view(cid: int) -> tuple[str, list[list[Any]]]:
        c = await get_campaign(cid)
        if not c:
            return "Campaign not found.", [[Button.inline("⬅️ Back", b"m:camps:0")]]

        all_targets = await list_targets(only_enabled=True)
        selected_ids = await get_campaign_target_ids(cid)
        scope = c.get("target_scope", "all")
        if scope == "selected":
            matched_count = sum(1 for t in all_targets if int(t["id"]) in selected_ids)
            target_desc = f"🎯 Selected ({matched_count} group links)"
        else:
            target_desc = f"🌐 All Enabled ({len(all_targets)} group links)"

        iv = int(c["cycle_interval_min"])
        iv_txt = "One-shot" if iv == 0 else f"Every {iv}m (next: {_fmt_eta(int(c['next_run_at'] or 0))})"
        running_txt = " ⚡ <i>Running now...</i>" if pool.is_campaign_running(cid) else ""
        preview = _esc(c["message_template"][:180]) + ("..." if len(c["message_template"]) > 180 else "")

        text = (
            f"📢 <b>Campaign #{cid}: {_esc(c['name'])}</b>{running_txt}\n\n"
            f"• <b>Status:</b> {_status_badge(c['status'])}\n"
            f"• <b>Sender Mode:</b> <code>{_esc(c['sender_mode'])}</code>\n"
            f"• <b>Group Links:</b> {target_desc}\n"
            f"• <b>Schedule:</b> {iv_txt}\n"
            f"• <b>Delay:</b> {c['delay_min_sec']}–{c['delay_max_sec']}s per chat\n"
            f"• <b>Stats:</b> {c['total_sent']} sent / {c['total_failed']} failed\n"
            f"• <b>Media URL:</b> {_esc(c['media_url'] or 'None')}\n\n"
            f"<b>Message Preview:</b>\n<pre>{preview}</pre>"
        )

        is_active = c["status"] == "active"
        top_row = (
            [
                Button.inline("⏸ Pause", f"c:pause:{cid}".encode()),
                Button.inline("⚡ Run Cycle Now", f"c:run:{cid}".encode()),
            ]
            if is_active
            else [
                Button.inline("▶️ Start & Run Now", f"c:run:{cid}".encode()),
            ]
        )

        buttons = [
            top_row,
            [
                Button.inline("🎯 Group Links (Targets)", f"c:tg:{cid}:0".encode()),
                Button.inline(f"🔀 Mode: {c['sender_mode']}", f"c:mode:{cid}".encode()),
            ],
            [
                Button.inline("✏️ Edit Message", f"c:edit:{cid}:msg".encode()),
                Button.inline("🖼 Edit Media", f"c:edit:{cid}:media".encode()),
            ],
            [
                Button.inline("⏱ Interval", f"c:edit:{cid}:iv".encode()),
                Button.inline("⏳ Delay", f"c:edit:{cid}:delay".encode()),
            ],
            [
                Button.inline("🗑 Delete", f"c:del:{cid}".encode()),
                Button.inline("⬅️ Campaigns", b"m:camps:0"),
            ],
        ]
        return text, buttons

    async def build_campaign_targets_view(cid: int, page: int = 0) -> tuple[str, list[list[Any]]]:
        c = await get_campaign(cid)
        if not c:
            return "Campaign not found.", [[Button.inline("⬅️ Back", b"m:camps:0")]]

        targets = await list_targets(only_enabled=False)
        selected_ids = await get_campaign_target_ids(cid)
        scope = c.get("target_scope", "all")

        total = len(targets)
        total_pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
        page = max(0, min(page, total_pages - 1))
        chunk = targets[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]

        scope_banner = (
            "🌐 <b>Current Mode: ALL Enabled Targets</b>\n<i>Tap any group below to switch to specific selection.</i>"
            if scope == "all"
            else f"🎯 <b>Current Mode: Selected Group Links ({len(selected_ids)} selected)</b>"
        )

        text = (
            f"🎯 <b>Group Links for Campaign #{cid}: {_esc(c['name'])}</b>\n\n"
            f"{scope_banner}\n"
            f"Page {page + 1}/{total_pages}:"
        )

        buttons: list[list[Any]] = []
        for t in chunk:
            tid = int(t["id"])
            is_sel = (scope == "all" and bool(int(t["enabled"]))) or (tid in selected_ids)
            sel_icon = "☑️" if is_sel else "⬜"
            disabled_tag = " [off]" if not int(t["enabled"]) else ""
            name = (t["title"] or t["group_link"] or t["chat_id"])[:28]
            buttons.append([Button.inline(f"{sel_icon} {name}{disabled_tag}", f"c:tgs:{cid}:{tid}:{page}".encode())])

        nav: list[Any] = []
        if page > 0:
            nav.append(Button.inline("⬅️ Prev", f"c:tg:{cid}:{page - 1}".encode()))
        if page < total_pages - 1:
            nav.append(Button.inline("Next ➡️", f"c:tg:{cid}:{page + 1}".encode()))
        if nav:
            buttons.append(nav)

        buttons.append(
            [
                Button.inline("🌐 Use All Targets", f"c:tgall:{cid}".encode()),
                Button.inline("➕ Add Group Link", f"c:tgadd:{cid}".encode()),
            ]
        )
        buttons.append(
            [
                Button.inline("☑️ Select All", f"c:tgsel:{cid}:{page}".encode()),
                Button.inline("⬜ Clear Selection", f"c:tgclr:{cid}:{page}".encode()),
            ]
        )
        buttons.append([Button.inline("⬅️ Back to Campaign", f"c:v:{cid}".encode())])
        return text, buttons

    async def build_accounts_view() -> tuple[str, list[list[Any]]]:
        accounts = await list_accounts()
        if not accounts:
            text = (
                "🤖 <b>Userbot Accounts</b>\n\n"
                "No userbot accounts added yet.\n"
                "Tap <b>➕ Add Userbot (Phone)</b> or <b>🔑 Import Session</b> below!"
            )
            buttons = [
                [
                    Button.inline("➕ Add Userbot (Phone)", b"a:add"),
                    Button.inline("🔑 Import Session", b"a:imp"),
                ],
                [Button.inline("🔄 Refresh", b"m:accs"), Button.inline("🏠 Main Menu", b"m:home")],
            ]
            return text, buttons

        lines = ["🤖 <b>Userbot Account Pool</b>\n"]
        buttons = []
        for a in accounts:
            badge = _status_badge(a["status"])
            uname = a["username"] or a["phone"]
            lines.append(
                f"<b>#{a['id']} {_esc(a['label'])}</b> ({_esc(uname)})\n"
                f"   {badge} · {a['daily_sent']}/{a['daily_limit']} today · {a.get('total_sent', 0)} lifetime"
            )
            icon = "🟢" if a["status"] == "active" else ("⏳" if a["status"] == "cooldown" else "⏸")
            buttons.append([Button.inline(f"{icon} #{a['id']} {a['label']} ({a['daily_sent']}/{a['daily_limit']})", f"a:v:{a['id']}".encode())])

        buttons.append(
            [
                Button.inline("➕ Add Userbot (Phone)", b"a:add"),
                Button.inline("🔑 Import Session", b"a:imp"),
            ]
        )
        buttons.append([Button.inline("🔄 Refresh", b"m:accs"), Button.inline("🏠 Main Menu", b"m:home")])
        return "\n".join(lines), buttons

    async def build_account_detail_view(aid: int) -> tuple[str, list[list[Any]]]:
        acc = await get_account(aid)
        if not acc:
            return "Account not found.", [[Button.inline("⬅️ Back", b"m:accs")]]

        cd_left = max(0, int(acc["cooldown_until"] or 0) - int(time.time()))
        cd_txt = f" ({cd_left}s remaining)" if acc["status"] == "cooldown" and cd_left > 0 else ""
        text = (
            f"🤖 <b>Userbot #{acc['id']}: {_esc(acc['label'])}</b>\n\n"
            f"• <b>Username:</b> {_esc(acc['username'] or 'N/A')}\n"
            f"• <b>Phone:</b> <code>{_esc(acc['phone'])}</code>\n"
            f"• <b>Status:</b> {_status_badge(acc['status'])}{cd_txt}\n"
            f"• <b>Daily Quota:</b> {acc['daily_sent']} / {acc['daily_limit']}\n"
            f"• <b>Lifetime Sent:</b> {acc.get('total_sent', 0)}\n"
            f"• <b>Last Error:</b> <code>{_esc(acc['last_error'] or 'None')}</code>"
        )

        tog_btn = (
            Button.inline("⏸ Pause Account", f"a:tog:{aid}".encode())
            if acc["status"] == "active"
            else Button.inline("▶️ Activate Account", f"a:tog:{aid}".encode())
        )
        buttons = [
            [tog_btn, Button.inline("📊 Set Daily Limit", f"a:lim:{aid}".encode())],
            [
                Button.inline("🔄 Sync Groups", f"t:syncrun:{aid}".encode()),
                Button.inline("🗑 Remove", f"a:del:{aid}".encode()),
            ],
            [Button.inline("⬅️ Userbots", b"m:accs")],
        ]
        return text, buttons

    async def build_logger_view() -> tuple[str, list[list[Any]]]:
        cfg = await pool.logger.get_config()
        auto_join = (await get_setting("auto_join_links", "1")) == "1"
        enabled = cfg["enabled"] == "1"

        src_map = {
            "custom": "Custom Token (DB)",
            "env": "LOGGER_BOT_TOKEN",
            "fallback": "Controller Bot (Fallback)",
        }
        verb_label = "All Dispatches + Summaries" if cfg["verbosity"] == "all" else "Summaries & Errors Only"
        err_line = f"\n• <b>Last Error:</b> <code>{_esc(pool.logger.last_error)}</code>" if pool.logger.last_error else ""

        text = (
            "📡 <b>Logger Bot &amp; Automation Settings</b>\n\n"
            f"• <b>Logger Status:</b> {'🟢 Enabled' if enabled else '🔴 Disabled'}\n"
            f"• <b>Logger Bot:</b> {_esc(src_map.get(cfg['token_source'], cfg['token_source']))}\n"
            f"• <b>Log Chat ID:</b> <code>{_esc(cfg['log_chat_id'] or 'Not Set')}</code>\n"
            f"• <b>Log Mode:</b> {_esc(verb_label)}\n"
            f"• <b>Auto-Join Group Links:</b> {'🟢 ON' if auto_join else '🔴 OFF'}"
            f"{err_line}"
        )

        buttons = [
            [
                Button.inline("🔴 Disable Logger" if enabled else "🟢 Enable Logger", b"l:tog"),
                Button.inline("🧪 Send Test Log", b"l:test"),
            ],
            [
                Button.inline("🤖 Set Logger Token", b"l:tok"),
                Button.inline("💬 Set Log Chat ID", b"l:chat"),
            ],
            [
                Button.inline("📍 Log to My DM", b"l:dm"),
                Button.inline("🧹 Clear Token", b"l:clrtok"),
            ],
            [
                Button.inline(
                    "🔔 Mode: All" if cfg["verbosity"] == "all" else "🔔 Mode: Summary/Err",
                    b"l:mode",
                ),
                Button.inline("🔗 Auto-Join: ON" if auto_join else "🔗 Auto-Join: OFF", b"l:aj"),
            ],
            [Button.inline("🏠 Main Menu", b"m:home")],
        ]
        return text, buttons

    async def build_logs_view(log_filter: str = "all", page: int = 0) -> tuple[str, list[list[Any]]]:
        only_failed = log_filter == "fail"
        limit = 10
        rows = await list_recent_logs(limit=limit, offset=page * limit, only_failed=only_failed)

        header = "📜 <b>Recent Dispatches</b>" + (" (Errors Only)" if only_failed else "")
        if not rows:
            text = f"{header}\n\nNo dispatch logs found."
        else:
            lines = [f"{header} — Page {page + 1}\n"]
            for r in rows:
                icon = "✅" if r["status"] == "sent" else "❌"
                err = f" — <code>{_esc(r['error_message'][:80])}</code>" if r["error_message"] else ""
                lines.append(
                    f"{icon} <b>{_esc(r['account_label'])}</b> → <code>{_esc(r['target_chat_id'])}</code> "
                    f"({_fmt_ago(int(r['created_at']))}){err}"
                )
            text = "\n".join(lines)

        nav: list[Any] = []
        if page > 0:
            nav.append(Button.inline("⬅️ Newer", f"m:logs:{log_filter}:{page - 1}".encode()))
        if len(rows) == limit:
            nav.append(Button.inline("Older ➡️", f"m:logs:{log_filter}:{page + 1}".encode()))

        buttons: list[list[Any]] = []
        if nav:
            buttons.append(nav)
        buttons.append(
            [
                Button.inline("📋 Show All" if only_failed else "❌ Failed Only", f"m:logs:{'all' if only_failed else 'fail'}:0".encode()),
                Button.inline("🔄 Refresh", f"m:logs:{log_filter}:{page}".encode()),
            ]
        )
        buttons.append([Button.inline("🏠 Main Menu", b"m:home")])
        return text, buttons

    # ─────────────────────────── Wizard Finalizer ───────────────────────────

    async def finalize_wizard_campaign(
        event: events.NewMessage.Event | events.CallbackQuery.Event,
        wiz: dict[str, Any],
        target_scope: str,
    ) -> None:
        cid = await create_campaign(
            name=wiz["name"],
            message_template=wiz["message"],
            media_url=wiz.get("media_url", ""),
            cycle_interval_min=int(wiz["interval"]),
            sender_mode=wiz["mode"],
            target_scope=target_scope,
        )
        user_state.pop(OWNER_ID, None)
        if target_scope == "selected":
            text, buttons = await build_campaign_targets_view(cid, 0)
            text = f"✅ <b>Campaign #{cid} created!</b> Now select the group links for it:\n\n" + text
            await render_view(event, text, buttons)
        else:
            text, buttons = await build_campaign_detail_view(cid)
            text = f"✅ <b>Campaign #{cid} created!</b>\n\n" + text
            await render_view(event, text, buttons)

    # ─────────────────────────── Slash Commands ───────────────────────────

    @bot.on(events.NewMessage(pattern=r"^/(start|menu)$"))
    async def cmd_start(event: events.NewMessage.Event) -> None:
        if OWNER_ID == 0:
            await event.respond(
                "⚠️ <b>OWNER_ID is not configured yet.</b>\n\n"
                f"Your numeric Telegram User ID is: <code>{event.sender_id}</code>\n"
                f"Set <code>OWNER_ID = {event.sender_id}</code> at the top of <code>main.py</code> "
                "(or in your hoster's environment variables) and restart.",
                parse_mode="html",
            )
            return
        if not is_owner(event):
            return
        user_state.pop(OWNER_ID, None)
        await cleanup_login_client(OWNER_ID)
        text, buttons = await build_home_view()
        await render_view(event, text, buttons)

    @bot.on(events.NewMessage(pattern=r"^/help$"))
    async def cmd_help(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        user_state.pop(OWNER_ID, None)
        await cleanup_login_client(OWNER_ID)
        text, buttons = build_help_view("overview")
        await render_view(event, text, buttons)

    @bot.on(events.NewMessage(pattern=r"^/addid\s+([\s\S]+)$"))
    async def cmd_addid(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        raw = event.pattern_match.group(1)
        parsed = parse_bulk_targets(raw)
        if not parsed:
            await event.respond(
                "❌ Could not parse a valid group link or ID.\n"
                "Examples: <code>https://t.me/mygroup</code>, <code>https://t.me/+Hash</code>, <code>-1001234567890</code>",
                parse_mode="html",
            )
            return
        for item in parsed:
            await add_target(item["chat_id"], item["title"], item["group_link"], item["invite_hash"])
        await event.respond(
            f"✅ Added <b>{len(parsed)}</b> target(s) to Group Links.",
            buttons=[[Button.inline("🔗 Open Group Links", b"m:tgts:0"), Button.inline("🏠 Menu", b"m:home")]],
            parse_mode="html",
        )

    @bot.on(events.NewMessage(pattern=r"^/delid\s+(\S+)$"))
    async def cmd_delid(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        chat_id = event.pattern_match.group(1)
        removed = await remove_target(chat_id)
        await event.respond(
            f"🗑 Removed <code>{_esc(chat_id)}</code>." if removed else f"Target <code>{_esc(chat_id)}</code> not found.",
            parse_mode="html",
        )

    @bot.on(events.NewMessage(pattern=r"^/myids$"))
    async def cmd_myids(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        text, buttons = await build_targets_view(0)
        await render_view(event, text, buttons)

    @bot.on(events.NewMessage(pattern=r"^/syncids$"))
    async def cmd_syncids(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        accounts = await list_accounts()
        active = [a for a in accounts if a["status"] == "active"]
        if not active:
            await event.respond(
                "No active userbot accounts found. Open <b>🤖 Userbots</b> to add one.",
                buttons=[[Button.inline("🤖 Open Userbots", b"m:accs")]],
                parse_mode="html",
            )
            return
        dialogs = await pool.sync_dialogs_to_targets(active[0])
        for chat_id, title, link in dialogs:
            await add_target(chat_id, title, link)
        await event.respond(
            f"✅ Synced <b>{len(dialogs)}</b> groups/channels from <b>{_esc(active[0]['label'])}</b>.",
            buttons=[[Button.inline("🔗 View Group Links", b"m:tgts:0")]],
            parse_mode="html",
        )

    @bot.on(events.NewMessage(pattern=r"^/accounts$"))
    async def cmd_accounts(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        text, buttons = await build_accounts_view()
        await render_view(event, text, buttons)

    @bot.on(events.NewMessage(pattern=r"^/acc_pause\s+(\d+)$"))
    async def cmd_acc_pause(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        aid = int(event.pattern_match.group(1))
        ok = await set_account_status(aid, "paused")
        await event.respond(f"Account #{aid} paused." if ok else f"Account #{aid} not found.")

    @bot.on(events.NewMessage(pattern=r"^/acc_enable\s+(\d+)$"))
    async def cmd_acc_enable(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        aid = int(event.pattern_match.group(1))
        ok = await set_account_status(aid, "active")
        await event.respond(f"Account #{aid} activated." if ok else f"Account #{aid} not found.")

    @bot.on(events.NewMessage(pattern=r"^/newcampaign\s+([\s\S]+)$"))
    async def cmd_newcampaign(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        raw = event.pattern_match.group(1)
        parts = [p.strip() for p in raw.split("|", 2)]
        if len(parts) < 3 or not parts[1].isdigit():
            await event.respond(
                "Format: <code>/newcampaign Name | 60 | Your {ad|promo} message</code>",
                buttons=[[Button.inline("➕ Open Campaign Wizard", b"c:new")]],
                parse_mode="html",
            )
            return
        cid = await create_campaign(name=parts[0], cycle_interval_min=int(parts[1]), message_template=parts[2])
        text, buttons = await build_campaign_detail_view(cid)
        await render_view(event, f"✅ Created Campaign #{cid}!\n\n" + text, buttons)

    @bot.on(events.NewMessage(pattern=r"^/mode\s+(\d+)\s+(userbot|bot|hybrid)$"))
    async def cmd_mode(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        cid = int(event.pattern_match.group(1))
        mode = event.pattern_match.group(2)
        ok = await set_campaign_mode(cid, mode)
        await event.respond(f"Campaign #{cid} mode set to <code>{mode}</code>." if ok else f"Campaign #{cid} not found.", parse_mode="html")

    @bot.on(events.NewMessage(pattern=r"^/campaigns$"))
    async def cmd_campaigns(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        text, buttons = await build_campaigns_view(0)
        await render_view(event, text, buttons)

    @bot.on(events.NewMessage(pattern=r"^/run\s+(\d+)$"))
    async def cmd_run(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        cid = int(event.pattern_match.group(1))
        c = await get_campaign(cid)
        if not c:
            await event.respond(f"Campaign #{cid} not found.")
            return
        if int(c["cycle_interval_min"]) > 0:
            await set_campaign_status(cid, "active", run_immediately=False)
        started = pool.trigger_campaign_now(c)
        await event.respond(
            f"🚀 Campaign #{cid} started!" if started else f"Campaign #{cid} is already running.",
            buttons=[[Button.inline("📢 Open Campaign", f"c:v:{cid}".encode())]],
        )

    @bot.on(events.NewMessage(pattern=r"^/pause\s+(\d+)$"))
    async def cmd_pause(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        cid = int(event.pattern_match.group(1))
        ok = await set_campaign_status(cid, "paused")
        await event.respond(f"⏸ Campaign #{cid} paused." if ok else f"Campaign #{cid} not found.")

    @bot.on(events.NewMessage(pattern=r"^/broadcast\s+([\s\S]+)$"))
    async def cmd_broadcast(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        text = event.pattern_match.group(1).strip()
        msg = await event.respond("⚡ Starting multi-account broadcast across enabled targets...")
        sent, failed = await pool.broadcast_now(text)
        await msg.edit(
            f"⚡ <b>Broadcast Finished</b>\n• <b>Sent:</b> {sent}\n• <b>Failed:</b> {failed}",
            buttons=[[Button.inline("📜 View Logs", b"m:logs:all:0"), Button.inline("🏠 Main Menu", b"m:home")]],
            parse_mode="html",
        )

    @bot.on(events.NewMessage(pattern=r"^/logger$"))
    async def cmd_logger(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        text, buttons = await build_logger_view()
        await render_view(event, text, buttons)

    @bot.on(events.NewMessage(pattern=r"^/logs$"))
    async def cmd_logs(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        text, buttons = await build_logs_view("all", 0)
        await render_view(event, text, buttons)

    # ─────────────────────────── Text Input Handler ───────────────────────────

    @bot.on(events.NewMessage())
    async def handle_pending_input(event: events.NewMessage.Event) -> None:
        if not is_owner(event):
            return
        raw = (event.raw_text or "").strip()
        if not raw or raw.startswith("/"):
            return

        state = user_state.get(OWNER_ID)
        if not state:
            return

        action = state["action"]

        # ── In-Bot Userbot Login Wizard ──
        if action == "acc_login_label":
            state["label"] = raw[:50]
            state["action"] = "acc_login_phone"
            await event.respond(
                "📱 <b>Step 2/3: Phone Number</b>\n\n"
                "Send the phone number with country code (e.g. <code>+15551234567</code>):",
                buttons=[[Button.inline("❌ Cancel", b"a:addcancel")]],
                parse_mode="html",
            )
            return

        if action == "acc_login_phone":
            phone = raw.replace(" ", "")
            state["phone"] = phone
            status_msg = await event.respond("🔄 Requesting login code from Telegram...")
            await cleanup_login_client(OWNER_ID)
            client = TelegramClient(StringSession(), API_ID, API_HASH)
            try:
                await client.connect()
                await client.send_code_request(phone)
                login_clients[OWNER_ID] = client
                state["action"] = "acc_login_code"
                await status_msg.edit(
                    "🔐 <b>Step 3/3: Enter Login Code</b>\n\n"
                    "Telegram sent you a 5-digit code.\n"
                    "⚠️ <b>IMPORTANT:</b> Put spaces between the digits when sending it here "
                    "(e.g. <code>1 2 3 4 5</code>) so Telegram does not expire the code!",
                    buttons=[[Button.inline("❌ Cancel", b"a:addcancel")]],
                    parse_mode="html",
                )
            except Exception as exc:
                try:
                    await client.disconnect()
                except Exception:
                    pass
                user_state.pop(OWNER_ID, None)
                await status_msg.edit(
                    f"❌ Failed to send code: <code>{_esc(exc)}</code>",
                    buttons=[[Button.inline("⬅️ Back to Userbots", b"m:accs")]],
                    parse_mode="html",
                )
            return

        if action == "acc_login_code":
            code = re.sub(r"\D", "", raw)
            client = login_clients.get(OWNER_ID)
            if not client or not code:
                await event.respond(
                    "❌ Send the numeric login code with spaces (e.g. <code>1 2 3 4 5</code>).",
                    buttons=[[Button.inline("❌ Cancel", b"a:addcancel")]],
                    parse_mode="html",
                )
                return
            try:
                await client.sign_in(phone=state["phone"], code=code)
                me = await client.get_me()
                session_str = client.session.save()
                username = f"@{me.username}" if getattr(me, "username", None) else ""
                aid = await upsert_account(
                    label=state["label"],
                    phone=state["phone"],
                    username=username,
                    telegram_id=int(me.id),
                    session_string=session_str,
                    daily_limit=DEFAULT_DAILY_LIMIT,
                )
                await cleanup_login_client(OWNER_ID)
                user_state.pop(OWNER_ID, None)
                text, buttons = await build_accounts_view()
                await render_view(event, f"✅ Added Userbot <b>#{aid}</b> ({_esc(username or me.id)})!\n\n" + text, buttons)
            except SessionPasswordNeededError:
                state["action"] = "acc_login_2fa"
                await event.respond(
                    "🔑 <b>Two-Step Verification Required</b>\n\n"
                    "Send your Telegram 2FA password (your message will be deleted immediately):",
                    buttons=[[Button.inline("❌ Cancel", b"a:addcancel")]],
                    parse_mode="html",
                )
            except Exception as exc:
                await cleanup_login_client(OWNER_ID)
                user_state.pop(OWNER_ID, None)
                await event.respond(
                    f"❌ Sign-in failed: <code>{_esc(exc)}</code>",
                    buttons=[[Button.inline("⬅️ Back to Userbots", b"m:accs")]],
                    parse_mode="html",
                )
            return

        if action == "acc_login_2fa":
            try:
                await event.delete()
            except Exception:
                pass
            client = login_clients.get(OWNER_ID)
            if not client:
                user_state.pop(OWNER_ID, None)
                await event.respond("Login session expired.", buttons=[[Button.inline("⬅️ Userbots", b"m:accs")]])
                return
            try:
                await client.sign_in(password=raw)
                me = await client.get_me()
                session_str = client.session.save()
                username = f"@{me.username}" if getattr(me, "username", None) else ""
                aid = await upsert_account(
                    label=state["label"],
                    phone=state["phone"],
                    username=username,
                    telegram_id=int(me.id),
                    session_string=session_str,
                    daily_limit=DEFAULT_DAILY_LIMIT,
                )
                await cleanup_login_client(OWNER_ID)
                user_state.pop(OWNER_ID, None)
                text, buttons = await build_accounts_view()
                await render_view(event, f"✅ Added Userbot <b>#{aid}</b> ({_esc(username or me.id)})!\n\n" + text, buttons)
            except Exception as exc:
                await cleanup_login_client(OWNER_ID)
                user_state.pop(OWNER_ID, None)
                await event.respond(
                    f"❌ 2FA sign-in failed: <code>{_esc(exc)}</code>",
                    buttons=[[Button.inline("⬅️ Back to Userbots", b"m:accs")]],
                    parse_mode="html",
                )
            return

        if action == "acc_import_label":
            state["label"] = raw[:50]
            state["action"] = "acc_import_session"
            await event.respond(
                "🔑 <b>Paste Telethon StringSession</b>\n\nSend the StringSession string (your message will be deleted):",
                buttons=[[Button.inline("❌ Cancel", b"m:accs")]],
                parse_mode="html",
            )
            return

        if action == "acc_import_session":
            try:
                await event.delete()
            except Exception:
                pass
            status_msg = await event.respond("🔄 Verifying StringSession...")
            client = TelegramClient(StringSession(raw), API_ID, API_HASH)
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    raise RuntimeError("StringSession is not authorized or expired")
                me = await client.get_me()
                username = f"@{me.username}" if getattr(me, "username", None) else ""
                phone = f"+{me.phone}" if getattr(me, "phone", None) else f"id:{me.id}"
                aid = await upsert_account(
                    label=state["label"],
                    phone=phone,
                    username=username,
                    telegram_id=int(me.id),
                    session_string=raw,
                    daily_limit=DEFAULT_DAILY_LIMIT,
                )
                user_state.pop(OWNER_ID, None)
                text, buttons = await build_accounts_view()
                await status_msg.edit(
                    f"✅ Imported Userbot <b>#{aid}</b> ({_esc(username or me.id)})!\n\n" + text,
                    buttons=buttons,
                    parse_mode="html",
                )
            except Exception as exc:
                user_state.pop(OWNER_ID, None)
                await status_msg.edit(
                    f"❌ Import failed: <code>{_esc(exc)}</code>",
                    buttons=[[Button.inline("⬅️ Back to Userbots", b"m:accs")]],
                    parse_mode="html",
                )
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass
            return

        # ── Add Group Links ──
        if action in ("add_targets", "add_campaign_targets"):
            parsed = parse_bulk_targets(raw)
            if not parsed:
                await event.respond(
                    "❌ No valid links or chat IDs recognized.\n"
                    "Try <code>https://t.me/groupname</code>, <code>https://t.me/+InviteHash</code>, "
                    "<code>@username</code>, or <code>-1001234567890</code>.",
                    buttons=[[Button.inline("❌ Cancel", b"m:home")]],
                    parse_mode="html",
                )
                return

            added_ids: list[int] = []
            for item in parsed:
                tid = await add_target(item["chat_id"], item["title"], item["group_link"], item["invite_hash"])
                if tid:
                    added_ids.append(tid)

            if action == "add_campaign_targets":
                cid = int(state["cid"])
                for tid in added_ids:
                    await add_campaign_target(cid, tid)
                user_state.pop(OWNER_ID, None)
                text, buttons = await build_campaign_targets_view(cid, 0)
                await render_view(event, f"✅ Added &amp; selected <b>{len(added_ids)}</b> group link(s)!\n\n" + text, buttons)
            else:
                user_state.pop(OWNER_ID, None)
                text, buttons = await build_targets_view(0)
                await render_view(event, f"✅ Added <b>{len(added_ids)}</b> group link(s)!\n\n" + text, buttons)
            return

        # ── Campaign Wizard ──
        if action == "wiz_name":
            state["wiz"]["name"] = raw[:80]
            state["action"] = "wiz_msg"
            await event.respond(
                "✍️ <b>Step 2/5: Ad Message</b>\n\n"
                "Send your promotional message.\n"
                "• Spintax supported: <code>{Hey|Hello} check out our offer!</code>\n"
                "• Group name placeholder: <code>{{title}}</code>",
                buttons=[[Button.inline("❌ Cancel", b"c:w:cancel")]],
                parse_mode="html",
            )
            return

        if action == "wiz_msg":
            state["wiz"]["message"] = raw
            state["action"] = "wiz_media"
            await event.respond(
                "🖼 <b>Step 3/5: Media URL (Optional)</b>\n\n"
                "Send a direct <code>https://...</code> image/video URL, or tap <b>Skip</b>.",
                buttons=[
                    [Button.inline("⏭ Skip Media", b"c:w:skipmedia")],
                    [Button.inline("❌ Cancel", b"c:w:cancel")],
                ],
                parse_mode="html",
            )
            return

        if action == "wiz_media":
            if not is_valid_media_url(raw):
                await event.respond(
                    "❌ Invalid URL. Send an <code>http://</code> or <code>https://</code> link, or tap Skip.",
                    buttons=[[Button.inline("⏭ Skip Media", b"c:w:skipmedia"), Button.inline("❌ Cancel", b"c:w:cancel")]],
                    parse_mode="html",
                )
                return
            state["wiz"]["media_url"] = raw
            state["action"] = "wiz_interval"
            await event.respond(
                "⏱ <b>Step 4/5: Repeat Interval</b>\n\nHow often should this campaign run?",
                buttons=[
                    [
                        Button.inline("1️⃣ One-shot", b"c:w:iv:0"),
                        Button.inline("15m", b"c:w:iv:15"),
                        Button.inline("30m", b"c:w:iv:30"),
                    ],
                    [
                        Button.inline("60m", b"c:w:iv:60"),
                        Button.inline("180m", b"c:w:iv:180"),
                        Button.inline("✏️ Custom", b"c:w:iv:custom"),
                    ],
                    [Button.inline("❌ Cancel", b"c:w:cancel")],
                ],
                parse_mode="html",
            )
            return

        if action == "wiz_interval_custom":
            if not raw.isdigit():
                await event.respond("Enter minutes as a number (e.g. <code>45</code>, or <code>0</code> for one-shot).", parse_mode="html")
                return
            state["wiz"]["interval"] = int(raw)
            state["action"] = "wiz_mode"
            await event.respond(
                "🔀 <b>Step 5/5: Choose Sender Mode</b>",
                buttons=[
                    [Button.inline("👤 Userbot Pool", b"c:w:md:userbot")],
                    [Button.inline("🤖 Controller Bot", b"c:w:md:bot")],
                    [Button.inline("🔀 Hybrid Rotation", b"c:w:md:hybrid")],
                    [Button.inline("❌ Cancel", b"c:w:cancel")],
                ],
                parse_mode="html",
            )
            return

        # ── Edit Campaign ──
        if action == "edit_campaign":
            cid = int(state["cid"])
            field = state["field"]
            if field == "msg":
                await update_campaign_fields(cid, message_template=raw)
            elif field == "media":
                val = "" if raw.lower() in ("none", "clear", "-") else raw
                if val and not is_valid_media_url(val):
                    await event.respond("❌ Invalid URL. Send an <code>https://...</code> URL or <code>clear</code>.", parse_mode="html")
                    return
                await update_campaign_fields(cid, media_url=val)
            elif field == "iv":
                if not raw.isdigit():
                    await event.respond("❌ Enter minutes as a number (e.g. <code>60</code> or <code>0</code>).", parse_mode="html")
                    return
                await update_campaign_fields(cid, cycle_interval_min=int(raw))
            elif field == "delay":
                parts = raw.replace("-", " ").split()
                if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
                    dmin = max(5, int(parts[0]))
                    dmax = max(dmin, int(parts[1]))
                    await update_campaign_fields(cid, delay_min_sec=dmin, delay_max_sec=dmax)
                else:
                    await event.respond("❌ Enter two numbers like <code>20 45</code>.", parse_mode="html")
                    return

            user_state.pop(OWNER_ID, None)
            text, buttons = await build_campaign_detail_view(cid)
            await render_view(event, "✅ Campaign updated!\n\n" + text, buttons)
            return

        if action == "set_acc_limit":
            aid = int(state["aid"])
            if not raw.isdigit() or int(raw) < 1:
                await event.respond("❌ Enter a positive number (e.g. <code>80</code>).", parse_mode="html")
                return
            await set_account_daily_limit(aid, int(raw))
            user_state.pop(OWNER_ID, None)
            text, buttons = await build_account_detail_view(aid)
            await render_view(event, "✅ Daily limit updated!\n\n" + text, buttons)
            return

        if action == "set_logger_token":
            user_state.pop(OWNER_ID, None)
            status_msg = await event.respond("🔄 Connecting Logger Bot token...")
            ok, info = await pool.logger.set_token_and_reload(raw)
            text, buttons = await build_logger_view()
            banner = f"✅ Logger Bot: {_esc(info)}" if ok else f"❌ Failed: {_esc(info)}"
            await status_msg.edit(f"{banner}\n\n{text}", buttons=buttons, parse_mode="html")
            return

        if action == "set_log_chat":
            await set_setting("log_chat_id", raw)
            await set_setting("logger_enabled", "1")
            user_state.pop(OWNER_ID, None)
            text, buttons = await build_logger_view()
            await render_view(event, f"✅ Log Chat ID set to <code>{_esc(raw)}</code>.\n\n" + text, buttons)
            return

        if action == "broadcast_prompt":
            state["action"] = "broadcast_confirm"
            state["text"] = raw
            targets = await list_targets(only_enabled=True)
            await event.respond(
                "⚡ <b>Confirm Quick Broadcast</b>\n\n"
                f"• <b>Targets:</b> {len(targets)} enabled group links/chats\n"
                f"• <b>Preview:</b>\n<pre>{_esc(raw[:300])}</pre>",
                buttons=[[Button.inline("🚀 Send Now", b"bc:send"), Button.inline("❌ Cancel", b"bc:cancel")]],
                parse_mode="html",
            )
            return

    # ─────────────────────────── Inline Callback Router ───────────────────────────

    @bot.on(events.CallbackQuery())
    async def on_callback(event: events.CallbackQuery.Event) -> None:
        if not is_owner(event):
            await event.answer("Unauthorized.", alert=True)
            return

        data = event.data.decode("utf-8", errors="ignore")
        parts = data.split(":")
        prefix = parts[0]

        if not data.startswith("c:w:") and not data.startswith("bc:") and data != "a:addcancel":
            user_state.pop(OWNER_ID, None)

        if data == "m:home":
            await cleanup_login_client(OWNER_ID)
            text, buttons = await build_home_view()
            await render_view(event, text, buttons)
            return

        if prefix == "m" and parts[1] == "help":
            page = parts[2] if len(parts) > 2 else "overview"
            text, buttons = build_help_view(page)
            await render_view(event, text, buttons)
            return

        # ── Targets / Group Links ──
        if prefix == "m" and parts[1] == "tgts":
            page = int(parts[2]) if len(parts) > 2 else 0
            text, buttons = await build_targets_view(page)
            await render_view(event, text, buttons)
            return

        if data == "t:add":
            user_state[OWNER_ID] = {"action": "add_targets"}
            await render_view(
                event,
                "🔗 <b>Add Group Links / Targets</b>\n\n"
                "Send one or multiple Telegram group links/IDs (separated by new lines):\n"
                "• <code>https://t.me/mygroup</code>\n"
                "• <code>https://t.me/+InviteHash</code>\n"
                "• <code>https://t.me/mygroup | Custom Title</code>\n"
                "• <code>@username</code> or <code>-1001234567890</code>",
                [[Button.inline("❌ Cancel", b"m:tgts:0")]],
            )
            return

        if data == "t:sync":
            accounts = await list_accounts()
            active = [a for a in accounts if a["status"] == "active"]
            if not active:
                await event.answer("No active userbots! Add one under Userbots first.", alert=True)
                return
            btns = [
                [Button.inline(f"🤖 {a['label']} ({a['username'] or a['phone']})", f"t:syncrun:{a['id']}".encode())]
                for a in active
            ]
            btns.append([Button.inline("⬅️ Back", b"m:tgts:0")])
            await render_view(event, "🔄 <b>Select Userbot to Sync Joined Groups From:</b>", btns)
            return

        if prefix == "t" and parts[1] == "syncrun":
            aid = int(parts[2])
            acc = await get_account(aid)
            if not acc:
                await event.answer("Account not found.", alert=True)
                return
            await event.answer("Syncing dialogs...")
            dialogs = await pool.sync_dialogs_to_targets(acc)
            for chat_id, title, link in dialogs:
                await add_target(chat_id, title, link)
            text, buttons = await build_targets_view(0)
            await render_view(
                event,
                f"✅ Synced <b>{len(dialogs)}</b> groups/channels from <b>{_esc(acc['label'])}</b>!\n\n" + text,
                buttons,
            )
            return

        if prefix == "t" and parts[1] == "v":
            tid, page = int(parts[2]), int(parts[3])
            text, buttons = await build_target_detail_view(tid, page)
            await render_view(event, text, buttons)
            return

        if prefix == "t" and parts[1] == "tog":
            tid, page = int(parts[2]), int(parts[3])
            new_state = await toggle_target_enabled(tid)
            text, buttons = await build_target_detail_view(tid, page)
            await render_view(event, text, buttons, toast=("Enabled" if new_state else "Disabled"))
            return

        if prefix == "t" and parts[1] == "join":
            tid, page = int(parts[2]), int(parts[3])
            t = await get_target(tid)
            accounts = [a for a in await list_accounts() if a["status"] == "active"]
            if not t or not accounts:
                await event.answer("Need an active userbot account to resolve/join.", alert=True)
                return
            await event.answer("Resolving group link...")
            entity, err = await pool.resolve_target_with_userbot(accounts[0], t, allow_join=True)
            text, buttons = await build_target_detail_view(tid, page)
            banner = f"✅ Resolved to <code>{entity}</code>" if entity is not None else f"⚠️ {_esc(err)}"
            await render_view(event, f"{banner}\n\n{text}", buttons)
            return

        if prefix == "t" and parts[1] == "del":
            tid, page = int(parts[2]), int(parts[3])
            await remove_target_by_id(tid)
            text, buttons = await build_targets_view(page)
            await render_view(event, text, buttons, toast="Target removed")
            return

        # ── Campaigns & Wizard ──
        if prefix == "m" and parts[1] == "camps":
            page = int(parts[2]) if len(parts) > 2 else 0
            text, buttons = await build_campaigns_view(page)
            await render_view(event, text, buttons)
            return

        if data == "c:new":
            user_state[OWNER_ID] = {"action": "wiz_name", "wiz": {}}
            await render_view(
                event,
                "➕ <b>New Campaign Wizard — Step 1/5</b>\n\nSend a short name for this campaign (e.g. <code>Launch Promo</code>):",
                [[Button.inline("❌ Cancel", b"c:w:cancel")]],
            )
            return

        if data == "c:w:cancel":
            user_state.pop(OWNER_ID, None)
            text, buttons = await build_campaigns_view(0)
            await render_view(event, text, buttons, toast="Wizard cancelled")
            return

        if data == "c:w:skipmedia":
            st = user_state.get(OWNER_ID)
            if not st or "wiz" not in st:
                await event.answer("Wizard expired.", alert=True)
                return
            st["wiz"]["media_url"] = ""
            st["action"] = "wiz_interval"
            await render_view(
                event,
                "⏱ <b>Step 4/5: Repeat Interval</b>\n\nHow often should this campaign run?",
                [
                    [
                        Button.inline("1️⃣ One-shot", b"c:w:iv:0"),
                        Button.inline("15m", b"c:w:iv:15"),
                        Button.inline("30m", b"c:w:iv:30"),
                    ],
                    [
                        Button.inline("60m", b"c:w:iv:60"),
                        Button.inline("180m", b"c:w:iv:180"),
                        Button.inline("✏️ Custom", b"c:w:iv:custom"),
                    ],
                    [Button.inline("❌ Cancel", b"c:w:cancel")],
                ],
            )
            return

        if data.startswith("c:w:iv:"):
            st = user_state.get(OWNER_ID)
            if not st or "wiz" not in st:
                await event.answer("Wizard expired.", alert=True)
                return
            val = parts[3]
            if val == "custom":
                st["action"] = "wiz_interval_custom"
                await render_view(
                    event,
                    "✏️ Enter repeat interval in <b>minutes</b> (e.g. <code>45</code>, or <code>0</code> for one-shot):",
                    [[Button.inline("❌ Cancel", b"c:w:cancel")]],
                )
                return
            st["wiz"]["interval"] = int(val)
            st["action"] = "wiz_mode"
            await render_view(
                event,
                "🔀 <b>Step 5/5: Choose Sender Mode</b>",
                [
                    [Button.inline("👤 Userbot Pool", b"c:w:md:userbot")],
                    [Button.inline("🤖 Controller Bot", b"c:w:md:bot")],
                    [Button.inline("🔀 Hybrid Rotation", b"c:w:md:hybrid")],
                    [Button.inline("❌ Cancel", b"c:w:cancel")],
                ],
            )
            return

        if data.startswith("c:w:md:"):
            st = user_state.get(OWNER_ID)
            if not st or "wiz" not in st:
                await event.answer("Wizard expired.", alert=True)
                return
            st["wiz"]["mode"] = parts[3]
            st["action"] = "wiz_targets"
            await render_view(
                event,
                "🎯 <b>Target Group Links</b>\n\nWhere should this campaign send ads?",
                [
                    [Button.inline("🌐 All Enabled Group Links", b"c:w:tg:all")],
                    [Button.inline("🎯 Pick Specific Group Links", b"c:w:tg:pick")],
                    [Button.inline("❌ Cancel", b"c:w:cancel")],
                ],
            )
            return

        if data.startswith("c:w:tg:"):
            st = user_state.get(OWNER_ID)
            if not st or "wiz" not in st:
                await event.answer("Wizard expired.", alert=True)
                return
            scope = "selected" if parts[3] == "pick" else "all"
            await finalize_wizard_campaign(event, st["wiz"], scope)
            return

        if prefix == "c" and parts[1] == "v":
            cid = int(parts[2])
            text, buttons = await build_campaign_detail_view(cid)
            await render_view(event, text, buttons)
            return

        if prefix == "c" and parts[1] == "run":
            cid = int(parts[2])
            c = await get_campaign(cid)
            if not c:
                await event.answer("Campaign not found.", alert=True)
                return
            if int(c["cycle_interval_min"]) > 0:
                await set_campaign_status(cid, "active", run_immediately=False)
            started = pool.trigger_campaign_now(c)
            text, buttons = await build_campaign_detail_view(cid)
            toast = "🚀 Campaign cycle triggered!" if started else "Already running!"
            await render_view(event, text, buttons, toast=toast)
            return

        if prefix == "c" and parts[1] == "pause":
            cid = int(parts[2])
            await set_campaign_status(cid, "paused")
            text, buttons = await build_campaign_detail_view(cid)
            await render_view(event, text, buttons, toast="Campaign paused")
            return

        if prefix == "c" and parts[1] == "mode":
            cid = int(parts[2])
            c = await get_campaign(cid)
            if not c:
                await event.answer("Campaign not found.", alert=True)
                return
            order = ["userbot", "bot", "hybrid"]
            nxt = order[(order.index(c["sender_mode"]) + 1) % len(order)] if c["sender_mode"] in order else "userbot"
            await set_campaign_mode(cid, nxt)
            text, buttons = await build_campaign_detail_view(cid)
            await render_view(event, text, buttons, toast=f"Mode: {nxt}")
            return

        if prefix == "c" and parts[1] == "tg":
            cid, page = int(parts[2]), int(parts[3])
            text, buttons = await build_campaign_targets_view(cid, page)
            await render_view(event, text, buttons)
            return

        if prefix == "c" and parts[1] == "tgs":
            cid, tid, page = int(parts[2]), int(parts[3]), int(parts[4])
            now_sel = await toggle_campaign_target(cid, tid)
            text, buttons = await build_campaign_targets_view(cid, page)
            await render_view(event, text, buttons, toast=("Selected" if now_sel else "Unselected"))
            return

        if prefix == "c" and parts[1] == "tgall":
            cid = int(parts[2])
            await set_campaign_all_targets(cid)
            text, buttons = await build_campaign_targets_view(cid, 0)
            await render_view(event, text, buttons, toast="Using ALL enabled targets")
            return

        if prefix == "c" and parts[1] == "tgsel":
            cid, page = int(parts[2]), int(parts[3])
            cnt = await select_all_enabled_for_campaign(cid)
            text, buttons = await build_campaign_targets_view(cid, page)
            await render_view(event, text, buttons, toast=f"Selected {cnt} targets")
            return

        if prefix == "c" and parts[1] == "tgclr":
            cid, page = int(parts[2]), int(parts[3])
            await clear_campaign_targets(cid)
            text, buttons = await build_campaign_targets_view(cid, page)
            await render_view(event, text, buttons, toast="Cleared selection")
            return

        if prefix == "c" and parts[1] == "tgadd":
            cid = int(parts[2])
            user_state[OWNER_ID] = {"action": "add_campaign_targets", "cid": cid}
            await render_view(
                event,
                f"➕ <b>Add Group Link(s) to Campaign #{cid}</b>\n\n"
                "Send one or multiple group links/IDs (separated by new lines):\n"
                "• <code>https://t.me/groupname</code>\n"
                "• <code>https://t.me/+InviteHash</code>\n"
                "• <code>@username</code> or <code>-1001234567890</code>",
                [[Button.inline("❌ Cancel", f"c:tg:{cid}:0".encode())]],
            )
            return

        if prefix == "c" and parts[1] == "edit":
            cid, field = int(parts[2]), parts[3]
            user_state[OWNER_ID] = {"action": "edit_campaign", "cid": cid, "field": field}
            prompts = {
                "msg": "✏️ Send the new <b>Ad Message</b> (supports <code>{spintax|text}</code> and <code>{{title}}</code>):",
                "media": "🖼 Send the new <b>Media URL</b> (<code>https://...</code>), or type <code>clear</code> to remove:",
                "iv": "⏱ Send new <b>Repeat Interval in minutes</b> (e.g. <code>60</code>, or <code>0</code> for one-shot):",
                "delay": "⏳ Send new <b>Min and Max Delay in seconds</b> separated by a space (e.g. <code>20 45</code>):",
            }
            await render_view(
                event,
                prompts.get(field, "Send new value:"),
                [[Button.inline("❌ Cancel", f"c:v:{cid}".encode())]],
            )
            return

        if prefix == "c" and parts[1] == "del":
            cid = int(parts[2])
            await render_view(
                event,
                f"⚠️ Are you sure you want to delete <b>Campaign #{cid}</b>?",
                [
                    [Button.inline("🗑 Yes, Delete", f"c:delok:{cid}".encode()), Button.inline("❌ Cancel", f"c:v:{cid}".encode())],
                ],
            )
            return

        if prefix == "c" and parts[1] == "delok":
            cid = int(parts[2])
            await delete_campaign(cid)
            text, buttons = await build_campaigns_view(0)
            await render_view(event, text, buttons, toast=f"Campaign #{cid} deleted")
            return

        # ── Userbot Accounts & In-Bot Login ──
        if data == "m:accs":
            text, buttons = await build_accounts_view()
            await render_view(event, text, buttons)
            return

        if data == "a:add":
            await cleanup_login_client(OWNER_ID)
            user_state[OWNER_ID] = {"action": "acc_login_label"}
            await render_view(
                event,
                "➕ <b>Add Userbot — Step 1/3</b>\n\nSend a short label for this account (e.g. <code>Promo 1</code>):",
                [[Button.inline("❌ Cancel", b"a:addcancel")]],
            )
            return

        if data == "a:imp":
            await cleanup_login_client(OWNER_ID)
            user_state[OWNER_ID] = {"action": "acc_import_label"}
            await render_view(
                event,
                "🔑 <b>Import StringSession</b>\n\nSend a short label for this account (e.g. <code>Promo 1</code>):",
                [[Button.inline("❌ Cancel", b"m:accs")]],
            )
            return

        if data == "a:addcancel":
            user_state.pop(OWNER_ID, None)
            await cleanup_login_client(OWNER_ID)
            text, buttons = await build_accounts_view()
            await render_view(event, text, buttons, toast="Cancelled")
            return

        if prefix == "a" and parts[1] == "v":
            aid = int(parts[2])
            text, buttons = await build_account_detail_view(aid)
            await render_view(event, text, buttons)
            return

        if prefix == "a" and parts[1] == "tog":
            aid = int(parts[2])
            acc = await get_account(aid)
            if not acc:
                await event.answer("Account not found.", alert=True)
                return
            nxt = "paused" if acc["status"] == "active" else "active"
            await set_account_status(aid, nxt)
            text, buttons = await build_account_detail_view(aid)
            await render_view(event, text, buttons, toast=f"Account {nxt}")
            return

        if prefix == "a" and parts[1] == "lim":
            aid = int(parts[2])
            user_state[OWNER_ID] = {"action": "set_acc_limit", "aid": aid}
            await render_view(
                event,
                f"📊 Send the new <b>Daily Message Limit</b> for Account #{aid} (e.g. <code>80</code>):",
                [[Button.inline("❌ Cancel", f"a:v:{aid}".encode())]],
            )
            return

        if prefix == "a" and parts[1] == "del":
            aid = int(parts[2])
            await render_view(
                event,
                f"⚠️ Remove <b>Userbot Account #{aid}</b> from the pool?",
                [
                    [Button.inline("🗑 Yes, Remove", f"a:delok:{aid}".encode()), Button.inline("❌ Cancel", f"a:v:{aid}".encode())],
                ],
            )
            return

        if prefix == "a" and parts[1] == "delok":
            aid = int(parts[2])
            await pool.drop_client(aid)
            await delete_account(aid)
            text, buttons = await build_accounts_view()
            await render_view(event, text, buttons, toast=f"Account #{aid} removed")
            return

        # ── Quick Broadcast ──
        if data == "m:bc":
            user_state[OWNER_ID] = {"action": "broadcast_prompt"}
            await render_view(
                event,
                "⚡ <b>Quick One-Shot Broadcast</b>\n\n"
                "Send the promo message to blast across all enabled targets right now.\n"
                "Supports <code>{spintax|options}</code> and <code>{{title}}</code>.",
                [[Button.inline("❌ Cancel", b"m:home")]],
            )
            return

        if data == "bc:cancel":
            user_state.pop(OWNER_ID, None)
            text, buttons = await build_home_view()
            await render_view(event, text, buttons, toast="Broadcast cancelled")
            return

        if data == "bc:send":
            st = user_state.pop(OWNER_ID, None)
            if not st or st.get("action") != "broadcast_confirm":
                await event.answer("Broadcast session expired.", alert=True)
                return
            ad_text = st["text"]
            await render_view(event, "⚡ <b>Broadcasting now...</b> Please wait.", [], toast="Started!")
            sent, failed = await pool.broadcast_now(ad_text)
            await event.respond(
                f"⚡ <b>Broadcast Complete</b>\n• <b>Sent:</b> {sent}\n• <b>Failed:</b> {failed}",
                buttons=[[Button.inline("📜 View Logs", b"m:logs:all:0"), Button.inline("🏠 Main Menu", b"m:home")]],
                parse_mode="html",
            )
            return

        # ── Logger Bot Settings ──
        if data == "m:log":
            text, buttons = await build_logger_view()
            await render_view(event, text, buttons)
            return

        if data == "l:tog":
            cfg = await pool.logger.get_config()
            nxt = "0" if cfg["enabled"] == "1" else "1"
            await set_setting("logger_enabled", nxt)
            text, buttons = await build_logger_view()
            await render_view(event, text, buttons, toast=("Logger enabled" if nxt == "1" else "Logger disabled"))
            return

        if data == "l:tok":
            user_state[OWNER_ID] = {"action": "set_logger_token"}
            await render_view(
                event,
                "🤖 <b>Set Dedicated Logger Bot Token</b>\n\n"
                "Send the bot token from <code>@BotFather</code>.\n"
                "<i>Tip: Remember to add that bot to your log channel/group or start it in DM first.</i>",
                [[Button.inline("❌ Cancel", b"m:log")]],
            )
            return

        if data == "l:clrtok":
            await pool.logger.set_token_and_reload("")
            text, buttons = await build_logger_view()
            await render_view(event, text, buttons, toast="Custom token cleared")
            return

        if data == "l:chat":
            user_state[OWNER_ID] = {"action": "set_log_chat"}
            await render_view(
                event,
                "💬 <b>Set Log Chat ID</b>\n\n"
                "Send the destination chat ID or username:\n"
                "• Channel/Group ID: <code>-1001234567890</code>\n"
                "• Public channel: <code>@mylogchannel</code>\n"
                "• Or tap <b>📍 Log to My DM</b> in the Logger menu.",
                [[Button.inline("❌ Cancel", b"m:log")]],
            )
            return

        if data == "l:dm":
            await set_setting("log_chat_id", str(OWNER_ID))
            await set_setting("logger_enabled", "1")
            text, buttons = await build_logger_view()
            await render_view(event, text, buttons, toast="Log Chat set to your DM")
            return

        if data == "l:mode":
            cfg = await pool.logger.get_config()
            nxt = "summary_error" if cfg["verbosity"] == "all" else "all"
            await set_setting("logger_verbosity", nxt)
            text, buttons = await build_logger_view()
            await render_view(event, text, buttons, toast=f"Log mode: {nxt}")
            return

        if data == "l:aj":
            cur = (await get_setting("auto_join_links", "1")) == "1"
            await set_setting("auto_join_links", "0" if cur else "1")
            text, buttons = await build_logger_view()
            await render_view(event, text, buttons, toast=("Auto-Join OFF" if cur else "Auto-Join ON"))
            return

        if data == "l:test":
            await event.answer("Sending test log...")
            ok, msg = await pool.logger.send_test_log()
            text, buttons = await build_logger_view()
            banner = "✅ Test log sent successfully!" if ok else f"❌ Test log failed: {_esc(msg)}"
            await render_view(event, f"{banner}\n\n{text}", buttons)
            return

        # ── Dispatch Logs ──
        if prefix == "m" and parts[1] == "logs":
            log_filter = parts[2] if len(parts) > 2 else "all"
            page = int(parts[3]) if len(parts) > 3 else 0
            text, buttons = await build_logs_view(log_filter, page)
            await render_view(event, text, buttons)
            return

        await event.answer()

    return bot


# ═══════════════════════════════════════════════════════════════════════════
# 6. ENTRYPOINT
# ═══════════════════════════════════════════════════════════════════════════

async def main() -> None:
    if not API_ID or not API_HASH:
        raise SystemExit("Missing API_ID or API_HASH. Set them at the top of main.py or in environment variables.")
    if not BOT_TOKEN:
        raise SystemExit("Missing BOT_TOKEN. Set it at the top of main.py or in environment variables.")

    await init_db()
    accounts = await list_accounts()
    print(f"[RelayCast] Loaded {len(accounts)} userbot account(s).")

    logger_service = LoggerService()
    pool = UserbotPool(logger_service=logger_service)
    bot = create_bot_controller(pool)

    await bot.start(bot_token=BOT_TOKEN)
    ok_log, log_status = await logger_service.start_or_reload()
    print(f"[RelayCast] Logger status: {log_status}" if ok_log else f"[RelayCast] Logger warning: {log_status}")
    print("[RelayCast] Bot controller online. Send /start or /help to your bot on Telegram.")

    await logger_service.log_event(
        "RelayCast AdBot Online",
        f"• <b>Userbots Loaded:</b> {len(accounts)}\n• <b>Logger:</b> {html.escape(log_status)}",
        icon="🟢",
    )

    scheduler_task = asyncio.create_task(pool.scheduler_loop())
    try:
        await bot.run_until_disconnected()
    finally:
        scheduler_task.cancel()
        await asyncio.gather(scheduler_task, return_exceptions=True)
        await logger_service.shutdown()
        await pool.disconnect_all()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[RelayCast] Stopped cleanly.")
