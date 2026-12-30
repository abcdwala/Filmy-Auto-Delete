
import os
import re
import html
import json
import time
import asyncio
import logging
from io import BytesIO
from aiohttp import web
from pymongo import AsyncMongoClient
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import (
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    FloodWaitError,
)
from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    MessageOriginChannel,
    MessageOriginChat,
)
from telegram.constants import ChatType, ParseMode
from telegram.request import HTTPXRequest
from telegram.error import (
    RetryAfter,
    TelegramError,
    BadRequest,
    TimedOut,
    NetworkError,
    Forbidden,
)
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ChatMemberHandler,
    ContextTypes,
    filters,
)

# ================= LOGGING =================
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("SyncForwardPro")

# ================= ENV VARIABLES =================
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
OWNER_ID = int(os.environ.get("OWNER_ID", "0").strip() or 0)
MONGO_URI = os.environ.get("MONGO_URI", "").strip()
SEED_DB_ID = int(os.environ.get("DB_CHANNEL_ID", "0").strip() or 0)

API_ID = int(os.environ.get("API_ID", "0").strip() or 0)
API_HASH = os.environ.get("API_HASH", "").strip()
STRING_SESSION = os.environ.get("STRING_SESSION", "").strip()

CONFIG_FILE = "config.json"
MAP_FILE = "post_map.json"
MAX_RAM_MAPS = 8000
START_TIME = time.time()

# ================= GLOBAL STATE =================
MONGO_DB = None
CONFIG_COLL = None
MAP_COLL = None

CONFIG: dict = {}
POST_MAP: dict[str, dict] = {}
REV_MAP: dict[str, str] = {}
ALBUM_MAP: dict[str, list[str]] = {}
DIRTY_MAP_KEYS: set[str] = set()
MAP_FILE_DIRTY = False

PENDING_INPUT: dict[int, dict] = {}
DISCOVERED_CHATS: dict[str, str] = {}
BATCH_TASKS: dict[int, dict] = {}
SEEN_FILES: dict[str, list[str]] = {}

TARGET_QUEUES: dict[str, asyncio.Queue] = {}
TARGET_WORKERS: dict[str, asyncio.Task] = {}

TG_USERBOT: TelegramClient | None = None
USERBOT_ACTIVE = False
LAST_ADMIN_LOG_ID: dict[int, int] = {}
DELETE_SEMAPHORE = asyncio.Semaphore(6)
BOT_APP_REF = None

QUALITY_PRESETS = [
    "all", "360p", "480p", "720p", "1080p",
    "2160p", "4k", "hevc", "hdrip", "web-dl", "cam"
]
MEDIA_PRESETS = ["all", "video", "document", "photo", "audio", "text"]


def default_config() -> dict:
    return {
        "_id": "bot_config",
        "paused": False,
        "db_channels": {},
        "targets": {},
        "settings": {
            "copy_mode": True,
            "same_to_same": True,
            "duplicate_filter": False,
            "sync_notify": True,
            "log_channel_id": 0,
            "global_footer": "",
            "global_blacklist": [],
            "api_id": 0,
            "api_hash": "",
            "string_session": "",
        },
        "admins": [],
        "stats": {
            "forwarded": 0,
            "deleted": 0,
            "skipped": 0,
            "errors": 0,
        },
    }


def make_target_dict(chat_id: int, title: str) -> dict:
    return {
        "id": chat_id,
        "title": title or str(chat_id),
        "enabled": True,
        "qualities": ["all"],
        "media_types": ["all"],
        "source_dbs": [],
        "min_size_mb": 0,
        "delay_sec": 0,
        "blacklist": [],
        "whitelist": [],
        "caption_mode": "same",
        "header": "",
        "footer": "",
        "replacements": {},
        "strip_links": False,
        "button_text": "",
        "button_url": "",
        "auto_delete_min": 0,
        "auto_pin": False,
        "copied_count": 0,
    }


# ================= PERSISTENCE =================

def merge_defaults(base: dict, loaded: dict) -> dict:
    for k, v in base.items():
        if k not in loaded:
            loaded[k] = v
        elif isinstance(v, dict) and isinstance(loaded[k], dict):
            for sk, sv in v.items():
                if sk not in loaded[k]:
                    loaded[k][sk] = sv

    for tid, tdata in loaded.get("targets", {}).items():
        tbase = make_target_dict(int(tid), tdata.get("title", tid))
        for tk, tv in tbase.items():
            if tk not in tdata:
                tdata[tk] = tv
        if tdata.get("caption_mode") == "keep":
            has_edits = bool(
                tdata.get("header")
                or tdata.get("footer")
                or tdata.get("strip_links")
                or tdata.get("replacements")
            )
            tdata["caption_mode"] = "custom" if has_edits else "same"
    return loaded


def index_mapping_in_ram(db_key: str, entry: dict):
    POST_MAP[db_key] = entry
    for tid_str, sent_mid in entry.get("targets", {}).items():
        REV_MAP[f"{tid_str}:{sent_mid}"] = db_key
    alb = entry.get("album_id", "")
    if alb:
        lst = ALBUM_MAP.setdefault(alb, [])
        if db_key not in lst:
            lst.append(db_key)

    if len(POST_MAP) > MAX_RAM_MAPS:
        oldest_key = next(iter(POST_MAP))
        old_entry = POST_MAP.pop(oldest_key, None)
        if old_entry:
            for tid_str, sent_mid in old_entry.get("targets", {}).items():
                REV_MAP.pop(f"{tid_str}:{sent_mid}", None)


async def init_db_and_load():
    global MONGO_DB, CONFIG_COLL, MAP_COLL, CONFIG
    base = default_config()

    if MONGO_URI:
        try:
            client = AsyncMongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
            MONGO_DB = client["adv_forward_bot"]
            CONFIG_COLL = MONGO_DB["config"]
            MAP_COLL = MONGO_DB["post_map"]

            doc = await CONFIG_COLL.find_one({"_id": "bot_config"})
            if doc:
                CONFIG = merge_defaults(base, doc)
            else:
                CONFIG = base
                await save_config()

            cursor = MAP_COLL.find().sort("ts", -1).limit(3000)
            async for mdoc in cursor:
                k = mdoc.pop("_id")
                index_mapping_in_ram(k, mdoc)
            logger.info(f"MongoDB ready! Targets: {len(CONFIG['targets'])}, Mapped: {len(POST_MAP)}")
        except Exception as e:
            logger.warning(f"MongoDB fallback to JSON: {e}")
            CONFIG_COLL = None
            MAP_COLL = None

    if not CONFIG:
        if os.path.exists(CONFIG_FILE):
            try:
                with open(CONFIG_FILE, "r", encoding="utf-8") as f:
                    CONFIG = merge_defaults(base, json.load(f))
            except Exception:
                CONFIG = base
        else:
            CONFIG = base

    if MAP_COLL is None and os.path.exists(MAP_FILE):
        try:
            with open(MAP_FILE, "r", encoding="utf-8") as f:
                for k, entry in json.load(f).items():
                    index_mapping_in_ram(k, entry)
        except Exception as e:
            logger.error(f"Failed loading post_map.json: {e}")

    if SEED_DB_ID and str(SEED_DB_ID) not in CONFIG["db_channels"]:
        CONFIG["db_channels"][str(SEED_DB_ID)] = {
            "id": SEED_DB_ID,
            "title": f"DB ({SEED_DB_ID})",
            "enabled": True,
        }
        await save_config()


async def save_config():
    if CONFIG_COLL is not None:
        try:
            await CONFIG_COLL.replace_one({"_id": "bot_config"}, CONFIG, upsert=True)
        except Exception as e:
            logger.error(f"Mongo config save error: {e}")
    try:
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump(CONFIG, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"JSON config save error: {e}")


async def map_persistence_loop():
    global MAP_FILE_DIRTY
    while True:
        await asyncio.sleep(2.5)
        if not DIRTY_MAP_KEYS and not MAP_FILE_DIRTY:
            continue

        keys_to_sync = list(DIRTY_MAP_KEYS)
        DIRTY_MAP_KEYS.clear()

        if MAP_COLL is not None and keys_to_sync:
            for k in keys_to_sync:
                entry = POST_MAP.get(k)
                try:
                    if entry is not None:
                        doc = dict(entry)
                        doc["_id"] = k
                        await MAP_COLL.replace_one({"_id": k}, doc, upsert=True)
                    else:
                        await MAP_COLL.delete_one({"_id": k})
                except Exception as e:
                    logger.error(f"Mongo map sync error ({k}): {e}")

        if MAP_FILE_DIRTY:
            MAP_FILE_DIRTY = False
            try:
                with open(MAP_FILE, "w", encoding="utf-8") as f:
                    json.dump(POST_MAP, f, ensure_ascii=False)
            except Exception as e:
                logger.error(f"Map JSON save error: {e}")


async def get_mapping_entry(chat_id: int, msg_id: int) -> tuple[str | None, dict | None]:
    raw_key = f"{chat_id}:{msg_id}"
    if raw_key in POST_MAP:
        return raw_key, POST_MAP[raw_key]
    if raw_key in REV_MAP:
        db_key = REV_MAP[raw_key]
        if db_key in POST_MAP:
            return db_key, POST_MAP[db_key]
    if MAP_COLL is not None:
        doc = await MAP_COLL.find_one({"_id": raw_key})
        if doc:
            doc.pop("_id", None)
            index_mapping_in_ram(raw_key, doc)
            return raw_key, doc
        doc2 = await MAP_COLL.find_one({f"targets.{chat_id}": msg_id})
        if doc2:
            db_k = doc2.pop("_id")
            index_mapping_in_ram(db_k, doc2)
            return db_k, doc2
    return None, None


# ================= HELPERS =================

def is_authorized(user_id: int | None) -> bool:
    if not user_id:
        return False
    return user_id == OWNER_ID or user_id in CONFIG.get("admins", [])


def total_queued_items() -> int:
    return sum(q.qsize() for q in TARGET_QUEUES.values())


def format_uptime() -> str:
    secs = int(time.time() - START_TIME)
    h, rem = divmod(secs, 3600)
    m, _ = divmod(rem, 60)
    return f"{h}h {m}m"


def format_size(size_bytes: int) -> str:
    if not size_bytes:
        return ""
    mb = size_bytes / (1024 * 1024)
    if mb >= 1024:
        return f"{mb / 1024:.2f} GB"
    return f"{mb:.1f} MB"


def extract_post_meta(msg) -> dict:
    media_type, file_uid, filename, size_bytes = "other", "", "", 0
    if msg.video:
        media_type = "video"
        file_uid = msg.video.file_unique_id
        filename = msg.video.file_name or ""
        size_bytes = msg.video.file_size or 0
    elif msg.document:
        media_type = "document"
        file_uid = msg.document.file_unique_id
        filename = msg.document.file_name or ""
        size_bytes = msg.document.file_size or 0
    elif msg.photo:
        media_type = "photo"
        file_uid = msg.photo[-1].file_unique_id
        size_bytes = msg.photo[-1].file_size or 0
    elif msg.audio:
        media_type = "audio"
        file_uid = msg.audio.file_unique_id
        filename = msg.audio.file_name or ""
        size_bytes = msg.audio.file_size or 0
    elif msg.animation:
        media_type = "document"
        file_uid = msg.animation.file_unique_id
        filename = msg.animation.file_name or ""
        size_bytes = msg.animation.file_size or 0
    elif msg.voice:
        media_type = "audio"
        file_uid = msg.voice.file_unique_id
        size_bytes = msg.voice.file_size or 0
    elif msg.text:
        media_type = "text"

    raw_txt = msg.text if media_type == "text" else (msg.caption or "")
    searchable = f"{raw_txt} {filename}".strip()
    q_match = re.search(r"\b(2160p|4k|1080p|720p|480p|360p|hevc|hdrip|web-dl)\b", searchable, re.IGNORECASE)
    detected_q = q_match.group(1).upper() if q_match else ""

    return {
        "media_type": media_type,
        "file_uid": file_uid,
        "filename": filename,
        "size_bytes": size_bytes,
        "size_str": format_size(size_bytes),
        "raw_text": raw_txt,
        "searchable": searchable,
        "quality": detected_q,
    }


def match_quality(text: str, qualities: list[str]) -> bool:
    if "all" in qualities:
        return True
    if not text:
        return False
    for q in qualities:
        pattern = rf"(?<!\d){re.escape(q)}(?!\d)" if q[0].isdigit() else rf"{re.escape(q)}"
        if re.search(pattern, text, re.IGNORECASE):
            return True
    return False


def contains_any_keyword(text: str, keywords: list[str]) -> bool:
    if not keywords or not text:
        return False
    low = text.lower()
    return any(kw.lower() in low for kw in keywords)


def apply_placeholders(template: str, meta: dict, body: str) -> str:
    out = template
    out = out.replace("{filename}", html.escape(meta.get("filename") or "Media File"))
    out = out.replace("{size}", html.escape(meta.get("size_str") or "Unknown"))
    out = out.replace("{quality}", html.escape(meta.get("quality") or "HD"))
    out = out.replace("{caption}", html.escape(body or ""))
    return out


def build_formatted_html(meta: dict, tcfg: dict, gcfg: dict) -> str:
    cap_mode = tcfg.get("caption_mode", "same")
    footer = tcfg.get("footer", "").strip() or gcfg.get("global_footer", "").strip()

    if cap_mode == "clean":
        raw_first = meta.get("raw_text", "").splitlines()[0] if meta.get("raw_text") else "Media File"
        fname = html.escape(meta.get("filename") or raw_first)
        lines = [f"🎬 <b>{fname}</b>"]
        if meta.get("size_str"):
            lines.append(f"📦 <b>Size:</b> <code>{meta['size_str']}</code>")
        if meta.get("quality"):
            lines.append(f"🎞️ <b>Quality:</b> <code>{meta['quality']}</code>")
        if footer:
            lines.append("")
            lines.append(apply_placeholders(footer, meta, ""))
        return "\n".join(lines)

    body = meta.get("raw_text", "") or ""
    if body and tcfg.get("strip_links"):
        body = re.sub(r"https?://\S+|t\.me/\S+|@\w+", "", body)
        body = re.sub(r"\n{3,}", "\n\n", body).strip()

    for old_w, new_w in tcfg.get("replacements", {}).items():
        if body and old_w:
            body = re.sub(re.escape(old_w), new_w, body, flags=re.IGNORECASE)

    header = tcfg.get("header", "").strip()
    if header:
        header = apply_placeholders(header, meta, body)
    if footer:
        footer = apply_placeholders(footer, meta, body)

    safe_body = html.escape(body) if body else ""
    parts = [p for p in (header, safe_body, footer) if p]
    return "\n\n".join(parts)


def parse_chat_or_link(text: str) -> tuple[int | str | None, int | None]:
    text = text.strip()
    m_priv = re.search(r"t\.me/c/(\d+)/(\d+)", text)
    if m_priv:
        return int(f"-100{m_priv.group(1)}"), int(m_priv.group(2))
    m_pub = re.search(r"t\.me/([A-Za-z0-9_]+)/(\d+)", text)
    if m_pub:
        return f"@{m_pub.group(1)}", int(m_pub.group(2))
    try:
        return int(text), None
    except ValueError:
        if text.startswith("@"):
            return text, None
    return None, None


def extract_forwarded_chat(msg) -> tuple[int | None, int | None]:
    origin = msg.forward_origin
    if not origin:
        return None, None
    if isinstance(origin, MessageOriginChannel):
        return origin.chat.id, origin.message_id
    if isinstance(origin, MessageOriginChat):
        return origin.sender_chat.id, None
    return None, None


async def clear_pending_state(uid: int):
    st = PENDING_INPUT.pop(uid, None)
    if st and st.get("client"):
        try:
            await st["client"].disconnect()
        except Exception:
            pass


async def safe_edit(query, text: str, markup=None):
    try:
        await query.edit_message_text(
            text=text,
            parse_mode=ParseMode.HTML,
            reply_markup=markup,
            disable_web_page_preview=True,
        )
    except BadRequest as e:
        if "message is not modified" in str(e).lower():
            return
        raise


def cancel_kb(back_cb: str = "m:main") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("✖️ Cancel & Back", callback_data=back_cb)]])


# ================= DELETE ENGINE =================

async def safe_delete_message(bot, chat_id: int, message_id: int) -> tuple[bool, str]:
    for _ in range(4):
        try:
            await bot.delete_message(chat_id=chat_id, message_id=message_id)
            return True, "ok"
        except RetryAfter as e:
            await asyncio.sleep(float(e.retry_after) + 1.0)
        except BadRequest as e:
            return False, str(e)
        except Forbidden:
            return False, "No Delete Permission"
        except (TimedOut, NetworkError):
            await asyncio.sleep(1.5)
        except TelegramError as e:
            return False, str(e)
    return False, "Timeout"


async def delete_by_db_key(bot, db_key: str, include_db: bool = False) -> tuple[int, int, int]:
    global MAP_FILE_DIRTY
    entry = POST_MAP.get(db_key)
    if not entry and MAP_COLL is not None:
        doc = await MAP_COLL.find_one({"_id": db_key})
        if doc:
            doc.pop("_id", None)
            entry = doc

    if not entry:
        return 0, 0, 0

    del_tasks = []
    targets_dict = entry.get("targets", {})
    for tid_str, sent_mid in targets_dict.items():
        del_tasks.append(safe_delete_message(bot, int(tid_str), int(sent_mid)))

    if include_db:
        del_tasks.append(safe_delete_message(bot, int(entry["db_chat_id"]), int(entry["db_msg_id"])))

    if not del_tasks:
        return 0, 0, 0

    async with DELETE_SEMAPHORE:
        results = await asyncio.gather(*del_tasks, return_exceptions=True)

    ok_cnt = sum(1 for r in results if isinstance(r, tuple) and r[0])
    fail_cnt = len(results) - ok_cnt
    CONFIG["stats"]["deleted"] = CONFIG["stats"].get("deleted", 0) + ok_cnt

    for tid_str, sent_mid in targets_dict.items():
        REV_MAP.pop(f"{tid_str}:{sent_mid}", None)
    POST_MAP.pop(db_key, None)
    DIRTY_MAP_KEYS.add(db_key)
    MAP_FILE_DIRTY = True

    return ok_cnt, fail_cnt, len(results)


async def sync_deleted_ids_from_db(bot, db_chat_id: int, deleted_ids: list[int]):
    if not deleted_ids:
        return
    total_ok = 0
    matched_posts = 0
    for mid in deleted_ids:
        ok, _, total = await delete_by_db_key(bot, f"{db_chat_id}:{mid}", include_db=False)
        if total > 0:
            matched_posts += 1
            total_ok += ok
            await asyncio.sleep(0.15)

    if total_ok > 0:
        logger.info(f"Auto Sync-Delete: Removed {total_ok} target copies for DB {db_chat_id}")
        if CONFIG["settings"].get("sync_notify", True):
            notify_chat = CONFIG["settings"].get("log_channel_id") or OWNER_ID
            if notify_chat:
                db_name = CONFIG["db_channels"].get(str(db_chat_id), {}).get("title", str(db_chat_id))
                try:
                    await bot.send_message(
                        chat_id=notify_chat,
                        text=(
                            f"🗑️ <b>Auto DB-Delete Sync</b>\n"
                            f"DB <b>{html.escape(db_name)}</b> se <b>{matched_posts}</b> post delete hui ➔ "
                            f"Targets se <b>{total_ok}</b> copies auto-delete kar di gayin!"
                        ),
                        parse_mode=ParseMode.HTML,
                    )
                except Exception:
                    pass


# ================= USERBOT NATIVE DELETE WATCHER =================

async def start_userbot_watcher(ptb_bot):
    global TG_USERBOT, USERBOT_ACTIVE
    if TG_USERBOT is not None:
        try:
            await TG_USERBOT.disconnect()
        except Exception:
            pass
        TG_USERBOT = None
        USERBOT_ACTIVE = False

    aid = API_ID or int(CONFIG["settings"].get("api_id", 0) or 0)
    ahash = API_HASH or CONFIG["settings"].get("api_hash", "")
    sess = STRING_SESSION or CONFIG["settings"].get("string_session", "")

    if not (aid and ahash and sess):
        return

    try:
        TG_USERBOT = TelegramClient(StringSession(sess), aid, ahash)
        await TG_USERBOT.connect()
        if not await TG_USERBOT.is_user_authorized():
            logger.error("StringSession expired or invalid!")
            return

        USERBOT_ACTIVE = True
        logger.info("Userbot Native Delete Watcher Connected!")

        @TG_USERBOT.on(events.MessageDeleted())
        async def on_native_delete(event):
            cid = event.chat_id
            if not cid or str(cid) not in CONFIG["db_channels"]:
                return
            if event.deleted_ids:
                await sync_deleted_ids_from_db(ptb_bot, cid, list(event.deleted_ids))

        asyncio.create_task(admin_log_watcher_loop(ptb_bot))
    except Exception as e:
        USERBOT_ACTIVE = False
        logger.error(f"Userbot Watcher error: {e}")


async def admin_log_watcher_loop(ptb_bot):
    while USERBOT_ACTIVE and TG_USERBOT is not None:
        try:
            for cid_str, db_info in list(CONFIG.get("db_channels", {}).items()):
                if not db_info.get("enabled", True):
                    continue
                db_id = int(cid_str)
                try:
                    last_ev_id = LAST_ADMIN_LOG_ID.get(db_id, 0)
                    newest_seen = last_ev_id
                    deleted_batch = []

                    async for ev in TG_USERBOT.iter_admin_log(db_id, delete=True, limit=30):
                        if ev.id > newest_seen:
                            newest_seen = ev.id
                        if last_ev_id == 0:
                            continue
                        if ev.id <= last_ev_id:
                            break
                        if ev.deleted_message and ev.old:
                            mid = ev.old.id
                            if f"{db_id}:{mid}" in POST_MAP or MAP_COLL is not None:
                                deleted_batch.append(mid)

                    if newest_seen > last_ev_id:
                        LAST_ADMIN_LOG_ID[db_id] = newest_seen
                    if deleted_batch:
                        await sync_deleted_ids_from_db(ptb_bot, db_id, deleted_batch)
                except Exception:
                    pass
        except Exception as e:
            logger.error(f"Admin log watcher error: {e}")
        await asyncio.sleep(15)


# ================= QUEUE & DELIVERY ENGINE =================

async def auto_delete_worker(bot, chat_id: int, message_id: int, delay_sec: int):
    await asyncio.sleep(delay_sec)
    await safe_delete_message(bot, chat_id, message_id)


async def send_single_item(bot, item: dict, tcfg: dict):
    tid = tcfg["id"]
    from_chat_id = item["from_chat_id"]
    message_id = item["message_id"]
    meta = item["meta"]
    media_type = meta["media_type"]

    copy_mode = CONFIG["settings"].get("copy_mode", True)
    global_same = CONFIG["settings"].get("same_to_same", True)
    t_cap_mode = tcfg.get("caption_mode", "same")

    btn_text = tcfg.get("button_text", "").strip()
    btn_url = tcfg.get("button_url", "").strip()
    reply_markup = (
        InlineKeyboardMarkup([[InlineKeyboardButton(btn_text, url=btn_url)]])
        if (btn_text and btn_url)
        else None
    )

    if not copy_mode:
        return await bot.forward_message(chat_id=tid, from_chat_id=from_chat_id, message_id=message_id)

    if global_same or t_cap_mode == "same":
        if reply_markup:
            return await bot.copy_message(
                chat_id=tid, from_chat_id=from_chat_id, message_id=message_id, reply_markup=reply_markup
            )
        return await bot.copy_message(chat_id=tid, from_chat_id=from_chat_id, message_id=message_id)

    if t_cap_mode == "remove":
        if media_type == "text":
            return await bot.copy_message(
                chat_id=tid, from_chat_id=from_chat_id, message_id=message_id, reply_markup=reply_markup
            )
        return await bot.copy_message(
            chat_id=tid, from_chat_id=from_chat_id, message_id=message_id, caption="", reply_markup=reply_markup
        )

    final_html = build_formatted_html(meta, tcfg, CONFIG["settings"])
    if media_type == "text":
        txt_send = final_html[:4096] or meta["raw_text"][:4096] or "‎"
        try:
            return await bot.send_message(
                chat_id=tid, text=txt_send, parse_mode=ParseMode.HTML,
                reply_markup=reply_markup, disable_web_page_preview=True,
            )
        except BadRequest:
            plain = re.sub(r"<[^>]+>", "", txt_send)
            return await bot.send_message(
                chat_id=tid, text=plain[:4096], reply_markup=reply_markup, disable_web_page_preview=True
            )
    else:
        cap_send = final_html[:1024]
        try:
            return await bot.copy_message(
                chat_id=tid, from_chat_id=from_chat_id, message_id=message_id,
                caption=cap_send, parse_mode=ParseMode.HTML if cap_send else None, reply_markup=reply_markup,
            )
        except BadRequest:
            plain_cap = re.sub(r"<[^>]+>", "", cap_send)
            return await bot.copy_message(
                chat_id=tid, from_chat_id=from_chat_id, message_id=message_id,
                caption=plain_cap[:1024], reply_markup=reply_markup,
            )


async def deliver_with_retries(bot, item: dict, tcfg: dict, tid_str: str):
    global MAP_FILE_DIRTY
    max_attempts = 6
    for attempt in range(1, max_attempts + 1):
        try:
            sent = await send_single_item(bot, item, tcfg)
            tcfg["copied_count"] = tcfg.get("copied_count", 0) + 1
            CONFIG["stats"]["forwarded"] += 1

            if sent and hasattr(sent, "message_id"):
                db_key = item["db_key"]
                entry = POST_MAP.get(db_key)
                if entry is None:
                    entry = {
                        "db_chat_id": item["from_chat_id"],
                        "db_msg_id": item["message_id"],
                        "targets": {},
                        "preview": item["preview"],
                        "album_id": item.get("album_id", ""),
                        "ts": time.time(),
                    }
                    index_mapping_in_ram(db_key, entry)
                entry["targets"][tid_str] = sent.message_id
                REV_MAP[f"{tid_str}:{sent.message_id}"] = db_key
                DIRTY_MAP_KEYS.add(db_key)
                MAP_FILE_DIRTY = True

                if tcfg.get("auto_pin"):
                    try:
                        await bot.pin_chat_message(chat_id=tcfg["id"], message_id=sent.message_id, disable_notification=True)
                    except Exception:
                        pass

                del_min = tcfg.get("auto_delete_min", 0)
                if del_min > 0:
                    asyncio.create_task(auto_delete_worker(bot, tcfg["id"], sent.message_id, del_min * 60))
            return
        except RetryAfter as e:
            await asyncio.sleep(float(e.retry_after) + 1.0)
        except (TimedOut, NetworkError):
            await asyncio.sleep(min(2.0 * attempt, 10.0))
        except (Forbidden, BadRequest, TelegramError) as e:
            CONFIG["stats"]["errors"] += 1
            logger.error(f"Delivery failed ({tcfg['title']}): {e}")
            return

    CONFIG["stats"]["errors"] += 1


async def target_worker_loop(bot, tid_str: str):
    queue = TARGET_QUEUES[tid_str]
    while True:
        item = await queue.get()
        try:
            tcfg = CONFIG["targets"].get(tid_str)
            if tcfg and tcfg.get("enabled", True):
                await deliver_with_retries(bot, item, tcfg, tid_str)
                delay = tcfg.get("delay_sec", 0)
                if delay > 0:
                    await asyncio.sleep(delay)
                elif not queue.empty():
                    await asyncio.sleep(0.35)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Worker error ({tid_str}): {e}")
        finally:
            queue.task_done()


def ensure_target_worker(bot, tid_str: str) -> asyncio.Queue:
    if tid_str not in TARGET_QUEUES:
        TARGET_QUEUES[tid_str] = asyncio.Queue()
    task = TARGET_WORKERS.get(tid_str)
    if task is None or task.done():
        TARGET_WORKERS[tid_str] = asyncio.create_task(target_worker_loop(bot, tid_str))
    return TARGET_QUEUES[tid_str]


def enqueue_matching_targets(bot, msg, override_db_chat_id: int | None = None, override_db_msg_id: int | None = None) -> int:
    meta = extract_post_meta(msg)
    searchable = meta["searchable"]
    if contains_any_keyword(searchable, CONFIG["settings"].get("global_blacklist", [])):
        CONFIG["stats"]["skipped"] += 1
        return 0

    src_chat_id = override_db_chat_id or msg.chat_id
    src_msg_id = override_db_msg_id or msg.message_id
    db_key = f"{src_chat_id}:{src_msg_id}"
    preview = (searchable.strip() or f"[{meta['media_type'].upper()}]")[:45]

    item = {
        "db_key": db_key,
        "from_chat_id": src_chat_id,
        "message_id": src_msg_id,
        "meta": meta,
        "preview": preview,
        "album_id": str(msg.media_group_id or ""),
    }

    dup_filter = CONFIG["settings"].get("duplicate_filter", False)
    queued = 0

    for tid_str, tcfg in list(CONFIG["targets"].items()):
        if not tcfg.get("enabled", True):
            continue

        src_dbs = tcfg.get("source_dbs", [])
        if src_dbs and src_chat_id not in src_dbs:
            continue

        if not match_quality(searchable, tcfg.get("qualities", ["all"])):
            continue

        mtypes = tcfg.get("media_types", ["all"])
        if "all" not in mtypes and meta["media_type"] not in mtypes:
            continue

        min_mb = tcfg.get("min_size_mb", 0)
        if min_mb > 0 and meta["size_bytes"] > 0 and meta["size_bytes"] < (min_mb * 1024 * 1024):
            continue

        if contains_any_keyword(searchable, tcfg.get("blacklist", [])):
            continue
        wl = tcfg.get("whitelist", [])
        if wl and not contains_any_keyword(searchable, wl):
            continue

        if dup_filter and meta["file_uid"]:
            seen_list = SEEN_FILES.setdefault(tid_str, [])
            if meta["file_uid"] in seen_list:
                continue
            seen_list.append(meta["file_uid"])
            if len(seen_list) > 5000:
                seen_list.pop(0)

        q = ensure_target_worker(bot, tid_str)
        q.put_nowait(item)
        queued += 1

    if queued == 0:
        CONFIG["stats"]["skipped"] += 1
    return queued


# ================= LIVE SOURCE & EDIT-DELETE HANDLERS =================

async def db_post_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if CONFIG.get("paused"):
        return
    msg = update.effective_message
    if not msg:
        return
    db_entry = CONFIG["db_channels"].get(str(msg.chat_id))
    if not db_entry or not db_entry.get("enabled", True):
        return
    if not CONFIG["targets"]:
        return

    txt = (msg.text or msg.caption or "").strip().lower()
    if txt in ("/del", "#del"):
        return

    enqueue_matching_targets(context.bot, msg)


async def edited_db_post_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.edited_channel_post or update.edited_message
    if not msg or str(msg.chat_id) not in CONFIG["db_channels"]:
        return
    txt = (msg.text or msg.caption or "").lower()
    if "#del" in txt or txt.strip() == "/del":
        await delete_by_db_key(context.bot, f"{msg.chat_id}:{msg.message_id}", include_db=True)


# ================= BULK DELETE & BATCH CLONE =================

async def run_bulk_delete_job(bot, user_id: int, status_mid: int, db_id: int, start_id: int, end_id: int, include_db: bool):
    if start_id > end_id:
        start_id, end_id = end_id, start_id
    total = end_id - start_id + 1
    total_ok, total_fail, scanned = 0, 0, 0

    for mid in range(start_id, end_id + 1):
        scanned += 1
        ok, fail, _ = await delete_by_db_key(bot, f"{db_id}:{mid}", include_db=include_db)
        total_ok += ok
        total_fail += fail
        if ok > 0:
            await asyncio.sleep(0.25)

        if scanned % 15 == 0 or scanned == total:
            try:
                await bot.edit_message_text(
                    chat_id=user_id,
                    message_id=status_mid,
                    text=f"🗑️ <b>Bulk Deleting:</b> {scanned}/{total}\nDeleted: <b>{total_ok}</b> | Skipped: <b>{total_fail}</b>",
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass

    await bot.edit_message_text(
        chat_id=user_id,
        message_id=status_mid,
        text=f"✅ <b>Bulk Delete Complete!</b>\nDeleted: <b>{total_ok}</b> | Skipped: <b>{total_fail}</b>",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
    )


async def run_batch_job(bot, user_id: int, status_mid: int, db_id: int, start_id: int, end_id: int, smart_mode: bool):
    job = BATCH_TASKS.get(user_id)
    if not job:
        return
    if start_id > end_id:
        start_id, end_id = end_id, start_id

    total = end_id - start_id + 1
    done, queued_ops, skipped = 0, 0, 0
    inspect_chat = CONFIG["settings"].get("log_channel_id") or user_id
    all_targets = [(tid_str, t) for tid_str, t in CONFIG["targets"].items() if t.get("enabled", True)]

    for mid in range(start_id, end_id + 1):
        if job.get("cancel"):
            break
        done += 1
        try:
            if smart_mode:
                tmp = await bot.forward_message(
                    chat_id=inspect_chat, from_chat_id=db_id, message_id=mid, disable_notification=True
                )
                matched = enqueue_matching_targets(bot, tmp, override_db_chat_id=db_id, override_db_msg_id=mid)
                queued_ops += matched
                if matched == 0:
                    skipped += 1
                try:
                    await bot.delete_message(chat_id=inspect_chat, message_id=tmp.message_id)
                except Exception:
                    pass
                await asyncio.sleep(0.35)
            else:
                db_key = f"{db_id}:{mid}"
                dummy_meta = {"media_type": "other", "raw_text": "", "filename": "", "size_bytes": 0, "size_str": "", "quality": ""}
                for tid_str, _ in all_targets:
                    q = ensure_target_worker(bot, tid_str)
                    q.put_nowait({
                        "db_key": db_key,
                        "from_chat_id": db_id,
                        "message_id": mid,
                        "meta": dummy_meta,
                        "preview": f"Batch #{mid}",
                        "album_id": "",
                    })
                    queued_ops += 1
        except RetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except Exception:
            skipped += 1

        if done % 15 == 0 or done == total:
            try:
                await bot.edit_message_text(
                    chat_id=user_id,
                    message_id=status_mid,
                    text=(
                        f"⚡ <b>Batch Processing...</b>\n"
                        f"• Scanned: <b>{done}/{total}</b>\n"
                        f"• Queued: <b>{queued_ops}</b> | Pending: <b>{total_queued_items()}</b> | Skip: <b>{skipped}</b>"
                    ),
                    parse_mode=ParseMode.HTML,
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Stop", callback_data=f"bat:stop:{user_id}")]]),
                )
            except Exception:
                pass

    BATCH_TASKS.pop(user_id, None)
    await bot.edit_message_text(
        chat_id=user_id,
        message_id=status_mid,
        text=f"✅ <b>Batch Queued ({done}/{total})!</b>\nPending in Queue: <b>{total_queued_items()}</b>",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
    )


# ================= PREMIUM 2-LAYER UI BUILDERS =================

def build_main_menu() -> tuple[str, InlineKeyboardMarkup]:
    paused = CONFIG.get("paused", False)
    dbs = CONFIG.get("db_channels", {})
    tgts = CONFIG.get("targets", {})
    st = CONFIG.get("stats", {})
    same_mode = CONFIG["settings"].get("same_to_same", True)

    sync_txt = "🟢 AUTO-SYNC ON" if USERBOT_ACTIVE else "🟡 MANUAL ONLY"
    cloud_txt = "☁️ Cloud" if MAP_COLL is not None else "💾 Local"
    q_len = total_queued_items()

    hint = ""
    if not dbs:
        hint = "\n\n👉 <i>Shuru karne ke liye <b>📥 DB Channels</b> me apna main channel jodein!</i>"
    elif not tgts:
        hint = "\n\n👉 <i>Ab <b>📤 Targets</b> me wo channels/groups jodein jahan post bhejni hai!</i>"

    text = (
        f"✦ <b>AUTO-FORWARD & SYNC-DELETE PRO</b> ✦\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"◈ <b>Status</b>        : {'🔴 PAUSED' if paused else '🟢 RUNNING'}\n"
        f"◈ <b>Auto-Forward</b>  : 📥 {len(dbs)} DB  ➔  📤 {len(tgts)} Targets\n"
        f"◈ <b>DB DeleteSync</b> : {sync_txt}\n"
        f"◈ <b>Caption Mode</b>  : {'🔒 Original (No Edit)' if same_mode else '✏️ Custom Mode'}\n"
        f"◈ <b>Live Queue</b>    : ⚡ {q_len} Pending  |  {cloud_txt}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 Sent: <code>{st.get('forwarded', 0)}</code>  •  "
        f"Deleted: <code>{st.get('deleted', 0)}</code>  •  "
        f"⏱️ {format_uptime()}"
        f"{hint}"
    )

    kb = [
        [
            InlineKeyboardButton("▶️ Resume" if paused else "⏸️ Pause", callback_data="m:pause"),
            InlineKeyboardButton("🔄 Refresh", callback_data="m:main"),
        ],
        [
            InlineKeyboardButton(f"📥 DB Channels ({len(dbs)})", callback_data="m:dbs"),
            InlineKeyboardButton(f"📤 Targets ({len(tgts)})", callback_data="m:tgts"),
        ],
        [
            InlineKeyboardButton("🗑️ DB Delete Sync", callback_data="m:delmenu"),
            InlineKeyboardButton(f"🔒 Original: {'ON' if same_mode else 'OFF'}", callback_data="g:same"),
        ],
        [
            InlineKeyboardButton("⚡ Old Posts Batch", callback_data="m:bat"),
            InlineKeyboardButton("🩺 Health Check", callback_data="m:health"),
        ],
        [
            InlineKeyboardButton("⚙️ Advanced & Help", callback_data="m:glob"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_delete_menu() -> tuple[str, InlineKeyboardMarkup]:
    notify_on = CONFIG["settings"].get("sync_notify", True)
    text = (
        "🗑️ <b>DB DELETE SYNC CENTER</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"◈ <b>Auto-Sync Status:</b> {'🟢 ON (DB me delete karte hi Targets se delete hoga)' if USERBOT_ACTIVE else '🟡 OFF (Niche button se 1 min me ON karein)'}\n\n"
        "<b>3 Aasan Tareeke Delete Karne Ke:</b>\n"
        "1️⃣ <b>Direct DB Delete:</b> Userbot ON hone par DB me delete dabate hi sabhi Targets se delete!\n"
        "2️⃣ <b>Forward-to-Delete:</b> Kisi bhi post ko seedha bot DM me Forward karein ➔ 1 tap delete!\n"
        "3️⃣ <b>#del Trick:</b> DB post edit karke <code>#del</code> likh dein."
    )
    kb = [
        [InlineKeyboardButton("🔑 Connect Userbot (Auto-Sync)" if not USERBOT_ACTIVE else "🔄 Re-Login Userbot", callback_data="del:login")],
        [InlineKeyboardButton(f"🔔 Delete Alert Notification: {'ON' if notify_on else 'OFF'}", callback_data="del:notify")],
        [
            InlineKeyboardButton("🕒 Recent Posts", callback_data="del:recent"),
            InlineKeyboardButton("💥 Bulk Delete", callback_data="del:bulk"),
        ],
        [InlineKeyboardButton("◀️ Back to Panel", callback_data="m:main")],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_recent_posts_menu() -> tuple[str, InlineKeyboardMarkup]:
    items = list(POST_MAP.items())[-8:]
    items.reverse()
    text = "🕒 <b>RECENT FORWARDED POSTS</b>\nDelete karne ke liye kisi post par tap karein:"
    kb = []
    if not items:
        text += "\n\n<i>Abhi tak koi recent post record nahi hai.</i>"
    for db_key, entry in items:
        cnt = len(entry.get("targets", {}))
        prev = entry.get("preview", "Post")[:24]
        kb.append([InlineKeyboardButton(f"🗑️ {prev} ({cnt} chats)", callback_data=f"del:ask:{db_key}")])
    kb.append([InlineKeyboardButton("◀️ Back", callback_data="m:delmenu")])
    return text, InlineKeyboardMarkup(kb)


def build_delete_confirm_card(db_key: str, entry: dict) -> tuple[str, InlineKeyboardMarkup]:
    t_dict = entry.get("targets", {})
    names = []
    for tid_str in list(t_dict.keys())[:10]:
        tinfo = CONFIG["targets"].get(tid_str)
        names.append(f"• {html.escape(tinfo['title']) if tinfo else tid_str}")
    if len(t_dict) > 10:
        names.append(f"• ...aur {len(t_dict) - 10} aur chats")

    alb_id = entry.get("album_id", "")
    alb_keys = ALBUM_MAP.get(alb_id, []) if alb_id else []

    text = (
        f"🗑️ <b>POST MIL GAYI!</b>\n"
        f"Preview: <code>{html.escape(entry.get('preview', 'Media'))}</code>\n"
        f"Forwarded in <b>{len(t_dict)}</b> Chats:\n" + ("\n".join(names) or "None")
    )
    kb = [
        [InlineKeyboardButton(f"💥 Delete From Targets ({len(t_dict)})", callback_data=f"del:t:{db_key}")],
        [InlineKeyboardButton("🔥 Delete Targets + DB Channel", callback_data=f"del:all:{db_key}")],
    ]
    if len(alb_keys) > 1:
        kb.append([InlineKeyboardButton(f"🖼️ Delete Full Album ({len(alb_keys)} items)", callback_data=f"del:alb:{db_key}")])
    kb.append([InlineKeyboardButton("✖️ Cancel", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_dbs_menu() -> tuple[str, InlineKeyboardMarkup]:
    dbs = CONFIG.get("db_channels", {})
    text = (
        "📥 <b>DATABASE CHANNELS</b>\n"
        "In channels me jo bhi post aayegi, bot turant sabhi Targets me bhej dega.\n"
        "Manage karne ke liye channel par tap karein:"
    )
    kb = [[InlineKeyboardButton(f"{'🟢' if i.get('enabled', True) else '🔴'} {i.get('title', c)[:28]}", callback_data=f"db:v:{c}")] for c, i in dbs.items()]
    kb.append([InlineKeyboardButton("➕ Add DB Channel", callback_data="db:add")])
    kb.append([InlineKeyboardButton("◀️ Back to Panel", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_targets_menu() -> tuple[str, InlineKeyboardMarkup]:
    tgts = CONFIG.get("targets", {})
    text = (
        "📤 <b>TARGET CHANNELS & GROUPS</b>\n"
        "Settings badalne ke liye kisi bhi target par tap karein:"
    )
    kb = []
    for tid_str, info in tgts.items():
        icon = "🟢" if info.get("enabled", True) else "🔴"
        quals = "/".join(info.get("qualities", ["all"])).upper()[:12]
        q_cnt = TARGET_QUEUES[tid_str].qsize() if tid_str in TARGET_QUEUES else 0
        q_tag = f" ⏳{q_cnt}" if q_cnt > 0 else ""
        kb.append([InlineKeyboardButton(f"{icon} {info.get('title', tid_str)[:18]} [{quals}]{q_tag}", callback_data=f"t:v:{tid_str}")])
    kb.append([InlineKeyboardButton("➕ Add Target Channel / Group", callback_data="t:add")])
    kb.append([InlineKeyboardButton("◀️ Back to Panel", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_target_detail_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    quals = ", ".join(q.upper() for q in t.get("qualities", ["all"]))
    cap_mode = t.get("caption_mode", "same")
    cap_map = {
        "same": "🔒 Original (Same)",
        "clean": "✨ Clean Info",
        "custom": "✏️ Custom Edit",
        "remove": "🚫 No Caption",
    }
    global_same = CONFIG["settings"].get("same_to_same", True)
    btn_txt = t.get("button_text") or "None"
    adv_notes = []
    if t.get("min_size_mb", 0) > 0:
        adv_notes.append(f">{t['min_size_mb']}MB")
    if t.get("delay_sec", 0) > 0:
        adv_notes.append(f"{t['delay_sec']}s gap")
    if t.get("blacklist"):
        adv_notes.append(f"BL:{len(t['blacklist'])}")
    if t.get("auto_delete_min", 0) > 0:
        adv_notes.append(f"Timer:{t['auto_delete_min']}m")
    adv_summary = " • ".join(adv_notes) if adv_notes else "Default (All Media, Instant)"

    text = (
        f"🎯 <b>{html.escape(t['title'])}</b>\n"
        f"ID: <code>{t['id']}</code>  •  Sent: <code>{t.get('copied_count', 0)}</code>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"◈ <b>Status</b>   : {'🟢 Active' if t.get('enabled', True) else '🔴 Muted'}\n"
        f"◈ <b>Quality</b>  : <code>{html.escape(quals)}</code>\n"
        f"◈ <b>Caption</b>  : <b>{cap_map.get(cap_mode, cap_mode)}</b>"
        f"{' <i>(Global Original ON)</i>' if global_same and cap_mode != 'same' else ''}\n"
        f"◈ <b>URL Btn</b>  : <code>{html.escape(btn_txt)}</code>\n"
        f"◈ <b>Advanced</b> : <code>{html.escape(adv_summary)}</code>"
    )

    kb = [
        [
            InlineKeyboardButton("🔴 Mute" if t.get("enabled", True) else "🟢 Unmute", callback_data=f"t:tog:{tid_str}"),
            InlineKeyboardButton("🧪 Test + Perm", callback_data=f"t:test:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🎞️ Quality Filter", callback_data=f"t:q:{tid_str}"),
            InlineKeyboardButton("📝 Caption & Button", callback_data=f"t:c:{tid_str}"),
        ],
        [
            InlineKeyboardButton("⚙️ Advanced Filters", callback_data=f"t:adv:{tid_str}"),
            InlineKeyboardButton("👁️ Preview Post", callback_data=f"t:prev:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🗑️ Remove Target", callback_data=f"t:del:{tid_str}"),
            InlineKeyboardButton("◀️ Back", callback_data="m:tgts"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_target_adv_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    mtypes = ", ".join(m.upper() for m in t.get("media_types", ["all"]))
    sz = f">{t['min_size_mb']} MB" if t.get("min_size_mb", 0) > 0 else "Any"
    sp = f"{t['delay_sec']}s" if t.get("delay_sec", 0) > 0 else "Instant"
    ad = f"{t['auto_delete_min']}m" if t.get("auto_delete_min", 0) > 0 else "Off"
    src = f"{len(t.get('source_dbs', []))} DBs" if t.get("source_dbs") else "All DBs"

    text = (
        f"⚙️ <b>ADVANCED FILTERS: {html.escape(t['title'])}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• Media: <code>{html.escape(mtypes)}</code> | Size: <code>{sz}</code>\n"
        f"• Speed: <code>{sp}</code> | Source: <code>{src}</code>\n"
        f"• Blacklist: <code>{len(t.get('blacklist', []))}</code> | Whitelist: <code>{len(t.get('whitelist', []))}</code>\n"
        f"• Replace Rules: <code>{len(t.get('replacements', {}))}</code>\n"
        f"• Self-Destruct Timer: <code>{ad}</code> | Pin: <code>{'ON' if t.get('auto_pin') else 'OFF'}</code>"
    )
    kb = [
        [
            InlineKeyboardButton("📁 Media Types", callback_data=f"t:m:{tid_str}"),
            InlineKeyboardButton("📦 Size Filter", callback_data=f"t:sz:{tid_str}"),
        ],
        [
            InlineKeyboardButton("⏱️ Speed / Delay", callback_data=f"t:sp:{tid_str}"),
            InlineKeyboardButton("🚫 Black/Whitelist", callback_data=f"t:k:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🔁 Find & Replace", callback_data=f"t:r:{tid_str}"),
            InlineKeyboardButton("📥 Source DBs", callback_data=f"t:db:{tid_str}"),
        ],
        [
            InlineKeyboardButton("⏳ Self-Destruct Timer", callback_data=f"t:ad:{tid_str}"),
            InlineKeyboardButton(f"📌 Auto-Pin: {'ON' if t.get('auto_pin') else 'OFF'}", callback_data=f"t:pin:{tid_str}"),
        ],
        [
            InlineKeyboardButton("📋 Copy From Target", callback_data=f"t:cp:{tid_str}"),
            InlineKeyboardButton("◀️ Back", callback_data=f"t:v:{tid_str}"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_quality_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    selected = t.get("qualities", ["all"])
    custom = [q for q in selected if q not in QUALITY_PRESETS]
    text = (
        f"🎞️ <b>QUALITY FILTER: {html.escape(t['title'])}</b>\n"
        f"Active: <code>{html.escape(', '.join(q.upper() for q in selected))}</code>\n\n"
        f"<i>Tap karke qualities chunein (File name & Caption dono check hoga):</i>"
    )
    kb, row = [], []
    for q in QUALITY_PRESETS:
        mark = "✅" if q in selected else "⬜"
        row.append(InlineKeyboardButton(f"{mark} {'ALL' if q == 'all' else q.upper()}", callback_data=f"tq:{tid_str}:{q}"))
        if len(row) == 3:
            kb.append(row)
            row = []
    if row:
        kb.append(row)
    if custom:
        kb.append([InlineKeyboardButton(f"✅ {cq}", callback_data=f"tqc:{tid_str}:{cq[:12]}") for cq in custom[:3]])
    kb.append([InlineKeyboardButton("➕ Add Custom Keyword", callback_data=f"tqadd:{tid_str}")])
    kb.append([InlineKeyboardButton("◀️ Back", callback_data=f"t:v:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


def build_media_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    selected = t.get("media_types", ["all"])
    labels = {"all": "ALL", "video": "🎬 Video", "document": "📁 File", "photo": "🖼️ Photo", "audio": "🎵 Audio", "text": "💬 Text"}
    text = f"📁 <b>MEDIA TYPE FILTER: {html.escape(t['title'])}</b>"
    kb, row = [], []
    for m in MEDIA_PRESETS:
        mark = "✅" if m in selected else "⬜"
        row.append(InlineKeyboardButton(f"{mark} {labels[m]}", callback_data=f"tm:{tid_str}:{m}"))
        if len(row) == 2:
            kb.append(row)
            row = []
    if row:
        kb.append(row)
    kb.append([InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


def build_caption_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    mode = t.get("caption_mode", "same")
    hdr = t.get("header") or "None"
    ftr = t.get("footer") or "None"
    btn = f"{t['button_text']} | {t['button_url']}" if t.get("button_text") else "None"
    global_same = CONFIG["settings"].get("same_to_same", True)

    warn = (
        "\n⚠️ <i>Abhi Global 'Original Mode' ON hai — kisi bhi Custom/Clean button ko dabate hi wo auto-OFF ho jayega.</i>\n"
        if (global_same and mode == "same")
        else ""
    )

    text = (
        f"📝 <b>CAPTION & URL BUTTON: {html.escape(t['title'])}</b>\n"
        f"{warn}\n"
        f"• <b>Header:</b> <code>{html.escape(hdr[:55])}</code>\n"
        f"• <b>Footer:</b> <code>{html.escape(ftr[:55])}</code>\n"
        f"• <b>URL Button:</b> <code>{html.escape(btn[:60])}</code>"
    )
    kb = [
        [
            InlineKeyboardButton(f"{'✅' if mode == 'same' else '⬜'} Original", callback_data=f"tc:set:{tid_str}:same"),
            InlineKeyboardButton(f"{'✅' if mode == 'clean' else '⬜'} Clean Info", callback_data=f"tc:set:{tid_str}:clean"),
        ],
        [
            InlineKeyboardButton(f"{'✅' if mode == 'custom' else '⬜'} Custom Edit", callback_data=f"tc:set:{tid_str}:custom"),
            InlineKeyboardButton(f"{'✅' if mode == 'remove' else '⬜'} No Caption", callback_data=f"tc:set:{tid_str}:remove"),
        ],
    ]
    if mode in ("custom", "clean"):
        kb.append([
            InlineKeyboardButton("⬆️ Set Header", callback_data=f"tc:hdr:{tid_str}"),
            InlineKeyboardButton("⬇️ Set Footer", callback_data=f"tc:ftr:{tid_str}"),
        ])
    if mode == "custom":
        kb.append([
            InlineKeyboardButton(f"🔗 Strip Links: {'ON' if t.get('strip_links') else 'OFF'}", callback_data=f"tc:lnk:{tid_str}"),
            InlineKeyboardButton("🧹 Clear H/F", callback_data=f"tc:clr:{tid_str}"),
        ])
    kb.append([
        InlineKeyboardButton("🔘 Set URL Button", callback_data=f"tb:set:{tid_str}"),
        InlineKeyboardButton("🗑️ Del Button", callback_data=f"tb:del:{tid_str}"),
    ])
    kb.append([
        InlineKeyboardButton("👁️ Preview Post", callback_data=f"t:prev:{tid_str}"),
        InlineKeyboardButton("◀️ Back", callback_data=f"t:v:{tid_str}"),
    ])
    return text, InlineKeyboardMarkup(kb)


def build_global_menu() -> tuple[str, InlineKeyboardMarkup]:
    s = CONFIG["settings"]
    text = (
        "⚙️ <b>ADVANCED SETTINGS, STATS & HELP</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"◈ <b>Transfer Mode:</b> {'🛡️ Copy (No Forward Tag)' if s.get('copy_mode', True) else '↪️ Forward (With Tag)'}\n"
        f"◈ <b>Duplicate Filter:</b> {'🟢 ON' if s.get('duplicate_filter') else '🔴 OFF'}\n"
        f"◈ <b>Log Channel:</b> <code>{s.get('log_channel_id') or 'None'}</code>\n"
        f"◈ <b>Global Footer:</b> <code>{html.escape((s.get('global_footer') or 'None')[:45])}</code>\n"
        f"◈ <b>Global Blacklist:</b> <code>{len(s.get('global_blacklist', []))} words</code>\n"
        f"◈ <b>Pending Queue:</b> <b>{total_queued_items()}</b> messages"
    )
    kb = [
        [
            InlineKeyboardButton(f"Copy Mode: {'ON' if s.get('copy_mode', True) else 'OFF'}", callback_data="g:mode"),
            InlineKeyboardButton(f"Dup Filter: {'ON' if s.get('duplicate_filter') else 'OFF'}", callback_data="g:dup"),
        ],
        [
            InlineKeyboardButton("📢 Log Channel", callback_data="g:log"),
            InlineKeyboardButton("⬇️ Global Footer", callback_data="g:ftr"),
        ],
        [
            InlineKeyboardButton("🚫 Global Blacklist", callback_data="g:bl"),
            InlineKeyboardButton("🧹 Clear Global BL", callback_data="g:cbl"),
        ],
        [
            InlineKeyboardButton("📊 Detailed Stats", callback_data="m:stats"),
            InlineKeyboardButton("🧹 Clear Queue", callback_data="m:clearq"),
        ],
        [
            InlineKeyboardButton("👥 Manage Admins", callback_data="m:adm"),
            InlineKeyboardButton("💾 Download Backup", callback_data="bak:dl"),
        ],
        [
            InlineKeyboardButton("📖 Hindi Guide / Help", callback_data="m:guide"),
            InlineKeyboardButton("◀️ Main Panel", callback_data="m:main"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_guide_menu(topic: str = "main") -> tuple[str, InlineKeyboardMarkup]:
    if topic == "add":
        text = (
            "📥 <b>CHANNEL / GROUP KAISE JODEIN?</b>\n\n"
            "<b>Tareeka 1 (Auto-Detect):</b>\n"
            "Bot ko kisi bhi Channel ya Group me <b>Admin</b> banayein (Post + Delete permission ON karein). Bot khud aapko DM me button bhejega — 1 tap me add ho jayega!\n\n"
            "<b>Tareeka 2 (Manual):</b>\n"
            "• <b>Channel:</b> '➕ Add' dabakar channel ki koi 1 post yahan Forward karein.\n"
            "• <b>Group:</b> Group me जाकर <code>/id</code> likhein, ID copy karein aur '➕ Add Target' me paste kar dein."
        )
    elif topic == "qual":
        text = (
            "🎞️ <b>QUALITY & FILTERS KAISE KAAM KARTE HAIN?</b>\n\n"
            "• Har Target Channel ke andar alag filter lagta hai.\n"
            "• <b>ALL:</b> Har quality ki post jayegi.\n"
            "• <b>480P / 720P / 1080P:</b> Bot file ka naam aur caption dono padhta hai — jisme ye word milega sirf wahi post jayegi!\n"
            "• <b>Advanced Filters:</b> Isme Size Filter, Speed/Delay, Media Types aur Blacklist milenge."
        )
    elif topic == "cap":
        text = (
            "📝 <b>CAPTION & SMART TAGS</b>\n\n"
            "• <b>🔒 Original:</b> Jo video aur caption DB me daloge, bilkul wahi jayega.\n"
            "• <b>✨ Clean Info:</b> Auto clean Filename + Size + Quality.\n"
            "• <b>✏️ Custom Edit:</b> Header, Footer, Strip Links aur Replace rules.\n\n"
            "<b>Smart Tags (Header/Footer me use karein):</b>\n"
            "<code>{filename}</code> • <code>{size}</code> • <code>{quality}</code> • <code>{caption}</code>"
        )
    elif topic == "del":
        text = (
            "🗑️ <b>DB DELETE SYNC KAISE KAAM KARTA HAI?</b>\n\n"
            "1️⃣ <b>Auto-Sync:</b> 'DB Delete Sync' me Userbot Connect karne par, jab bhi aap DB Channel me koi post normal delete karoge, wo sabhi Targets se khud delete ho jayegi!\n"
            "2️⃣ <b>Forward-to-Delete:</b> Kisi bhi post ko seedha bot DM me Forward karo ➔ 1 tap delete!\n"
            "3️⃣ <b>#del Trick:</b> DB Channel me post ko edit karke <code>#del</code> likho ➔ har jagah se delete!\n"
            "4️⃣ <b>Bulk Delete:</b> Start se End link dekar ek saath 100+ posts delete karein."
        )
    else:
        text = "📖 <b>BOT CHALANE KA ASAN HINDI GUIDE</b>\n\nNiche kisi bhi topic par tap karein:"

    kb = [
        [
            InlineKeyboardButton("📥 Add Channel/Group", callback_data="help:add"),
            InlineKeyboardButton("🎞️ Quality & Filters", callback_data="help:qual"),
        ],
        [
            InlineKeyboardButton("📝 Caption & Tags", callback_data="help:cap"),
            InlineKeyboardButton("🗑️ DB Delete Sync", callback_data="help:del"),
        ],
        [InlineKeyboardButton("◀️ Back", callback_data="m:glob"), InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")],
    ]
    return text, InlineKeyboardMarkup(kb)


# ================= IN-BOT USERBOT LOGIN HELPER =================

async def start_inbot_login(uid: int, reply_fn):
    await clear_pending_state(uid)
    aid = API_ID or int(CONFIG["settings"].get("api_id", 0) or 0)
    ahash = API_HASH or CONFIG["settings"].get("api_hash", "")
    if aid and ahash:
        PENDING_INPUT[uid] = {"action": "login_phone", "api_id": aid, "api_hash": ahash}
        await reply_fn(
            "🔑 <b>USERBOT LOGIN (Step 1/2)</b>\n\n"
            "Apna extra Telegram phone number country code ke saath bhejein\n"
            "(Example: <code>+919876543210</code>)",
            parse_mode=ParseMode.HTML,
            reply_markup=cancel_kb("m:delmenu"),
        )
    else:
        PENDING_INPUT[uid] = {"action": "login_api_id"}
        await reply_fn(
            "🔑 <b>USERBOT LOGIN</b>\n\nPehle apna <code>API_ID</code> number bhejein (my.telegram.org se):",
            parse_mode=ParseMode.HTML,
            reply_markup=cancel_kb("m:delmenu"),
        )


# ================= COMMANDS =================

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_authorized(update.effective_user.id):
        return
    await clear_pending_state(update.effective_user.id)
    text, mk = build_main_menu()
    await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)


async def cmd_login(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != OWNER_ID:
        return
    await start_inbot_login(update.effective_user.id, update.message.reply_text)


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat:
        await update.effective_message.reply_text(f"🆔 <b>Chat ID:</b> <code>{chat.id}</code>", parse_mode=ParseMode.HTML)


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user and is_authorized(update.effective_user.id):
        await clear_pending_state(update.effective_user.id)
        await update.message.reply_text("❌ Cancelled. /panel likhein.")


async def cmd_del(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg:
        return
    is_db_post = bool(update.channel_post and str(msg.chat_id) in CONFIG["db_channels"])
    is_auth = bool(update.effective_user and is_authorized(update.effective_user.id))
    if not (is_db_post or is_auth):
        return

    if msg.reply_to_message:
        db_key, entry = await get_mapping_entry(msg.chat_id, msg.reply_to_message.message_id)
        if db_key and entry:
            ok, fail, total = await delete_by_db_key(context.bot, db_key, include_db=True)
            await safe_delete_message(context.bot, msg.chat_id, msg.message_id)
            if msg.chat.type == ChatType.PRIVATE:
                await context.bot.send_message(msg.chat_id, f"✅ Deleted {ok}/{total} (Failed: {fail})")
        return

    if msg.chat.type == ChatType.PRIVATE:
        await msg.reply_text("🗑️ Delete karne ke liye post yahan **Forward** karein ya DB channel me delete button dabayein!")


async def cmd_restore(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id != OWNER_ID:
        return
    replied = update.message.reply_to_message
    if not replied or not replied.document:
        await update.message.reply_text("Backup JSON file par reply karke `/restore` bhejein.")
        return
    try:
        tg_file = await replied.document.get_file()
        raw = await tg_file.download_as_bytearray()
        global CONFIG
        CONFIG = merge_defaults(default_config(), json.loads(raw.decode("utf-8")))
        await save_config()
        await update.message.reply_text("✅ Backup restore ho gaya! /panel")
    except Exception as e:
        await update.message.reply_text(f"❌ Restore error: {e}")


# ================= AUTO DISCOVER CHATS =================

async def on_my_chat_member(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cmu = update.my_chat_member
    if not cmu or not OWNER_ID:
        return
    new_st = cmu.new_chat_member.status
    old_st = cmu.old_chat_member.status
    if new_st in ("administrator", "member") and old_st not in ("administrator", "member"):
        chat = cmu.chat
        if chat.type == ChatType.PRIVATE:
            return
        cid_str = str(chat.id)
        if cid_str in CONFIG["db_channels"] or cid_str in CONFIG["targets"]:
            return
        DISCOVERED_CHATS[cid_str] = chat.title or cid_str
        try:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=(
                    f"🔔 <b>Naya Chat Detect Hua!</b>\n"
                    f"• Name: <b>{html.escape(chat.title or 'Unnamed')}</b>\n"
                    f"• ID: <code>{chat.id}</code>\n"
                    f"<i>(Post + Delete Messages permission ON rakhein)</i>"
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("📥 Add DB Channel", callback_data=f"disc:db:{cid_str}"),
                        InlineKeyboardButton("📤 Add Target", callback_data=f"disc:t:{cid_str}"),
                    ],
                    [InlineKeyboardButton("✖️ Ignore", callback_data="disc:ign")],
                ]),
            )
        except Exception:
            pass


# ================= CALLBACK HANDLER =================

async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user or not is_authorized(query.from_user.id):
        if query:
            try:
                await query.answer("⛔ Unauthorized!", show_alert=True)
            except Exception:
                pass
        return

    answered = False

    async def ans(txt: str | None = None, alert: bool = False):
        nonlocal answered
        if not answered:
            answered = True
            try:
                await query.answer(txt, show_alert=alert)
            except Exception:
                pass

    data = query.data
    uid = query.from_user.id

    try:
        if data in ("m:main", "m:dbs", "m:tgts", "m:delmenu", "m:glob", "m:adm", "m:guide", "m:stats") or data.startswith(("t:v:", "t:adv:", "t:c:", "t:q:")):
            await clear_pending_state(uid)

        if data == "m:main":
            text, mk = build_main_menu()
            await safe_edit(query, text, mk)
            return

        if data == "m:pause":
            CONFIG["paused"] = not CONFIG.get("paused", False)
            await save_config()
            await ans("🔴 Bot Paused!" if CONFIG["paused"] else "🟢 Bot Resumed!")
            text, mk = build_main_menu()
            await safe_edit(query, text, mk)
            return

        if data == "g:same":
            CONFIG["settings"]["same_to_same"] = not CONFIG["settings"].get("same_to_same", True)
            await save_config()
            await ans("🔒 Original Mode ON (No Caption Edits)" if CONFIG["settings"]["same_to_same"] else "✏️ Custom Caption Mode Enabled")
            text, mk = build_main_menu()
            await safe_edit(query, text, mk)
            return

        if data == "m:dbs":
            text, mk = build_dbs_menu()
            await safe_edit(query, text, mk)
            return

        if data == "m:tgts":
            text, mk = build_targets_menu()
            await safe_edit(query, text, mk)
            return

        if data == "m:delmenu":
            text, mk = build_delete_menu()
            await safe_edit(query, text, mk)
            return

        if data == "m:glob":
            text, mk = build_global_menu()
            await safe_edit(query, text, mk)
            return

        if data == "m:guide":
            text, mk = build_guide_menu("main")
            await safe_edit(query, text, mk)
            return

        if data.startswith("help:"):
            topic = data.split(":", 1)[1]
            text, mk = build_guide_menu(topic)
            await safe_edit(query, text, mk)
            return

        if data == "m:stats":
            st = CONFIG.get("stats", {})
            lines = [
                "📊 <b>DETAILED BOT STATISTICS</b>",
                "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
                f"• Uptime: <code>{format_uptime()}</code>",
                f"• Total Forwarded: <code>{st.get('forwarded', 0)}</code>",
                f"• Total Deleted: <code>{st.get('deleted', 0)}</code>",
                f"• Total Skipped: <code>{st.get('skipped', 0)}</code>",
                f"• Errors: <code>{st.get('errors', 0)}</code>",
                f"• Tracked For Delete: <code>{len(POST_MAP)}</code>",
                "",
                "<b>Per-Target Breakdown:</b>",
            ]
            for tid_str, t in CONFIG.get("targets", {}).items():
                qsz = TARGET_QUEUES[tid_str].qsize() if tid_str in TARGET_QUEUES else 0
                lines.append(f"• {html.escape(t['title'][:22])}: <b>{t.get('copied_count', 0)}</b> sent (Q: {qsz})")
            await safe_edit(query, "\n".join(lines), InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data="m:glob")]]))
            return

        if data == "m:clearq":
            cleared = 0
            for q in TARGET_QUEUES.values():
                while not q.empty():
                    try:
                        q.get_nowait()
                        q.task_done()
                        cleared += 1
                    except Exception:
                        break
            await ans(f"🧹 Cleared {cleared} queued posts!", alert=True)
            text, mk = build_global_menu()
            await safe_edit(query, text, mk)
            return

        if data == "m:health":
            await ans("🩺 Checking permissions...")
            await safe_edit(query, "🩺 <b>System Health Check chal raha hai...</b>")
            lines = [
                "🩺 <b>SYSTEM HEALTH REPORT</b>",
                "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
                f"• Cloud DB (MongoDB): {'🟢 Connected' if MAP_COLL is not None else '🟡 Not Set (Local JSON)'}",
                f"• DB Delete Auto-Sync: {'🟢 Connected' if USERBOT_ACTIVE else '🟡 Inactive (/login karein)'}",
                "",
                "<b>Database Channels:</b>",
            ]
            bot_id = context.bot.id
            for cid_str, db in CONFIG.get("db_channels", {}).items():
                try:
                    cm = await context.bot.get_chat_member(int(cid_str), bot_id)
                    ok_admin = cm.status == "administrator"
                    del_p = getattr(cm, "can_delete_messages", None)
                    lines.append(f"• {html.escape(db['title'][:20])}: {'🟢 Admin' if ok_admin else '🔴 Not Admin'} | Del: {'✅' if del_p is not False else '❌'}")
                except Exception as e:
                    lines.append(f"• {html.escape(db['title'][:20])}: 🔴 Error ({str(e)[:25]})")

            lines.append("\n<b>Target Channels & Groups:</b>")
            for tid_str, t in CONFIG.get("targets", {}).items():
                try:
                    cm = await context.bot.get_chat_member(int(tid_str), bot_id)
                    ok_admin = cm.status == "administrator"
                    post_p = getattr(cm, "can_post_messages", None)
                    del_p = getattr(cm, "can_delete_messages", None)
                    lines.append(
                        f"• {html.escape(t['title'][:18])}: {'🟢' if ok_admin else '🔴'} "
                        f"Post {'✅' if post_p is not False else '❌'} | Del {'✅' if del_p is not False else '❌'}"
                    )
                except Exception as e:
                    lines.append(f"• {html.escape(t['title'][:18])}: 🔴 Error ({str(e)[:25]})")

            await safe_edit(
                query,
                "\n".join(lines),
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔄 Re-Check", callback_data="m:health"), InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]
                ]),
            )
            return

        if data == "bak:dl":
            raw = json.dumps(CONFIG, indent=2, ensure_ascii=False).encode("utf-8")
            bio = BytesIO(raw)
            bio.name = "bot_backup.json"
            await context.bot.send_document(chat_id=uid, document=bio, caption="💾 Backup JSON (Restore: reply with /restore)")
            await ans("💾 Backup sent to your DM!")
            return

        if data == "m:adm":
            if uid != OWNER_ID:
                await ans("Sirf Owner admins manage kar sakta hai!", alert=True)
                return
            adms = "\n".join(f"• <code>{a}</code>" for a in CONFIG.get("admins", [])) or "None"
            await safe_edit(
                query,
                f"👥 <b>BOT ADMINS</b>\n\nOwner: <code>{OWNER_ID}</code>\nExtra Admins:\n{adms}",
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("➕ Add Admin", callback_data="adm:add"), InlineKeyboardButton("➖ Remove Admin", callback_data="adm:rem")],
                    [InlineKeyboardButton("◀️ Back", callback_data="m:glob")],
                ]),
            )
            return

        if data in ("adm:add", "adm:rem"):
            PENDING_INPUT[uid] = {"action": data}
            await safe_edit(query, "👤 User ID bhejein:", cancel_kb("m:adm"))
            return

        # --- Delete Actions ---
        if data == "del:login":
            if uid != OWNER_ID:
                await ans("Sirf Owner login kar sakta hai!", alert=True)
                return
            await start_inbot_login(uid, lambda txt, **kw: safe_edit(query, txt, kw.get("reply_markup")))
            return

        if data == "del:notify":
            CONFIG["settings"]["sync_notify"] = not CONFIG["settings"].get("sync_notify", True)
            await save_config()
            await ans("🔔 Delete Alerts ON" if CONFIG["settings"]["sync_notify"] else "🔕 Delete Alerts OFF")
            text, mk = build_delete_menu()
            await safe_edit(query, text, mk)
            return

        if data == "del:recent":
            text, mk = build_recent_posts_menu()
            await safe_edit(query, text, mk)
            return

        if data == "del:bulk":
            PENDING_INPUT[uid] = {"action": "bulk_del_start"}
            await safe_edit(
                query,
                "💥 <b>BULK DELETE (Step 1/2)</b>\nDB Channel ki <b>Start Post</b> ka link bhejein ya Forward karein:",
                cancel_kb("m:delmenu"),
            )
            return

        if data.startswith("del:ask:"):
            db_key = data.split(":", 2)[2]
            entry = POST_MAP.get(db_key)
            if not entry:
                await safe_edit(query, "❌ Record nahi mila.", cancel_kb("m:delmenu"))
                return
            text, mk = build_delete_confirm_card(db_key, entry)
            await safe_edit(query, text, mk)
            return

        if data.startswith("del:t:") or data.startswith("del:all:"):
            parts = data.split(":", 2)
            include_db = (parts[1] == "all")
            db_key = parts[2]
            await ans("⏳ Deleting...")
            await safe_edit(query, "⏳ Sabhi channels/groups se delete ho raha hai...")
            ok, fail, total = await delete_by_db_key(context.bot, db_key, include_db=include_db)
            await safe_edit(
                query,
                f"✅ <b>Deleted {ok}/{total}!</b> (Failed/Old: {fail})",
                InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
            )
            return

        if data.startswith("del:alb:"):
            db_key = data.split(":", 2)[2]
            entry = POST_MAP.get(db_key)
            alb_id = entry.get("album_id", "") if entry else ""
            alb_keys = list(ALBUM_MAP.get(alb_id, [db_key]))
            await ans("⏳ Deleting album...")
            await safe_edit(query, f"⏳ Album ({len(alb_keys)} items) delete ho raha hai...")
            ok_tot, att_tot = 0, 0
            for ak in alb_keys:
                o, _, t = await delete_by_db_key(context.bot, ak, include_db=True)
                ok_tot += o
                att_tot += t
            await safe_edit(
                query,
                f"✅ <b>Album Deleted ({ok_tot}/{att_tot})!</b>",
                InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
            )
            return

        if data.startswith("bdel:"):
            _, mode, db_id_s, s_id_s, e_id_s = data.split(":")
            await ans("⏳ Bulk delete started...")
            await safe_edit(query, "⏳ Bulk delete shuru...")
            asyncio.create_task(run_bulk_delete_job(context.bot, uid, query.message.message_id, int(db_id_s), int(s_id_s), int(e_id_s), mode == "all"))
            return

        # --- Auto-Discovered ---
        if data.startswith("disc:"):
            parts = data.split(":")
            if parts[1] == "ign":
                await safe_edit(query, "✖️ Ignored.")
                return
            cid_str = parts[2]
            cid = int(cid_str)
            title = DISCOVERED_CHATS.get(cid_str, cid_str)
            if parts[1] == "db":
                CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
                await save_config()
                await ans("✅ Added as DB Channel!")
                await safe_edit(query, f"✅ <b>{html.escape(title)}</b> DB Channel add ho gaya!", InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]))
            elif parts[1] == "t":
                CONFIG["targets"][cid_str] = make_target_dict(cid, title)
                await save_config()
                await ans("✅ Added as Target!")
                text, mk = build_target_detail_menu(cid_str)
                await safe_edit(query, text, mk)
            return

        # --- DB Channels ---
        if data == "db:add":
            PENDING_INPUT[uid] = {"action": "add_db"}
            await safe_edit(query, "📥 Apne DB Channel ki koi 1 post yahan <b>Forward</b> karein (ya ID bhejein):", cancel_kb("m:dbs"))
            return

        if data.startswith("db:v:"):
            cid_str = data.split(":", 2)[2]
            db = CONFIG["db_channels"].get(cid_str)
            if db:
                await safe_edit(
                    query,
                    f"📥 <b>{html.escape(db['title'])}</b>\nID: <code>{db['id']}</code>\nStatus: <b>{'🟢 Active' if db.get('enabled', True) else '🔴 Muted'}</b>",
                    InlineKeyboardMarkup([
                        [InlineKeyboardButton("🔴 Mute" if db.get("enabled", True) else "🟢 Unmute", callback_data=f"db:tog:{cid_str}"),
                         InlineKeyboardButton("🗑️ Remove", callback_data=f"db:del:{cid_str}")],
                        [InlineKeyboardButton("◀️ Back", callback_data="m:dbs")],
                    ]),
                )
            return

        if data.startswith("db:tog:"):
            cid_str = data.split(":", 2)[2]
            if cid_str in CONFIG["db_channels"]:
                CONFIG["db_channels"][cid_str]["enabled"] = not CONFIG["db_channels"][cid_str].get("enabled", True)
                await save_config()
            text, mk = build_dbs_menu()
            await safe_edit(query, text, mk)
            return

        if data.startswith("db:del:"):
            cid_str = data.split(":", 2)[2]
            CONFIG["db_channels"].pop(cid_str, None)
            await save_config()
            await ans("🗑️ DB Channel removed!")
            text, mk = build_dbs_menu()
            await safe_edit(query, text, mk)
            return

        # --- Targets ---
        if data == "t:add":
            PENDING_INPUT[uid] = {"action": "add_target"}
            await safe_edit(
                query,
                "📤 <b>Add Target Channel / Group</b>\n\n"
                "• Channel ki koi 1 post yahan <b>Forward</b> karein.\n"
                "• Group ke liye group me <code>/id</code> likhkar ID copy karein aur yahan paste karein.",
                cancel_kb("m:tgts"),
            )
            return

        if data.startswith("t:v:"):
            tid_str = data.split(":", 2)[2]
            if tid_str in CONFIG["targets"]:
                text, mk = build_target_detail_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        if data.startswith("t:adv:"):
            tid_str = data.split(":", 2)[2]
            if tid_str in CONFIG["targets"]:
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        if data.startswith("t:tog:"):
            tid_str = data.split(":", 2)[2]
            if tid_str in CONFIG["targets"]:
                CONFIG["targets"][tid_str]["enabled"] = not CONFIG["targets"][tid_str].get("enabled", True)
                await save_config()
                await ans("🟢 Target Active" if CONFIG["targets"][tid_str]["enabled"] else "🔴 Target Muted")
                text, mk = build_target_detail_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        if data.startswith("t:pin:"):
            tid_str = data.split(":", 2)[2]
            if tid_str in CONFIG["targets"]:
                CONFIG["targets"][tid_str]["auto_pin"] = not CONFIG["targets"][tid_str].get("auto_pin", False)
                await save_config()
                await ans("📌 Auto-Pin ON" if CONFIG["targets"][tid_str]["auto_pin"] else "📌 Auto-Pin OFF")
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        if data.startswith("t:test:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if t:
                try:
                    m = await context.bot.send_message(chat_id=t["id"], text="✅ Test Post (Checking Post & Delete Permission)...")
                    await asyncio.sleep(1.0)
                    ok, reason = await safe_delete_message(context.bot, t["id"], m.message_id)
                    await ans(f"✅ Post Sent OK!\n🗑️ Delete Perm: {'✅ OK' if ok else '❌ ' + reason}", alert=True)
                except Exception as e:
                    await ans(f"❌ Failed: {e}", alert=True)
            return

        if data.startswith("t:prev:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            sample_meta = {
                "media_type": "video",
                "filename": "Sample_Movie_2026_720p_Hindi.mkv",
                "size_str": "850.5 MB",
                "quality": "720P",
                "raw_text": "Sample Movie 2026 720p Hindi\nOriginal caption from @OldChannel https://t.me/oldlink",
            }
            global_same = CONFIG["settings"].get("same_to_same", True)
            mode = t.get("caption_mode", "same")
            if global_same or mode == "same":
                prev_html = html.escape(sample_meta["raw_text"])
            elif mode == "remove":
                prev_html = "<i>(No Caption — Sirf video/file jayegi)</i>"
            else:
                prev_html = build_formatted_html(sample_meta, t, CONFIG["settings"])

            btn_t = t.get("button_text", "").strip()
            btn_u = t.get("button_url", "").strip()
            kb_rows = []
            if btn_t and btn_u:
                kb_rows.append([InlineKeyboardButton(btn_t, url=btn_u)])
            kb_rows.append([InlineKeyboardButton("◀️ Back to Target", callback_data=f"t:v:{tid_str}")])

            await safe_edit(
                query,
                f"👁️ <b>LIVE POST PREVIEW ({html.escape(t['title'])})</b>\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n{prev_html}",
                InlineKeyboardMarkup(kb_rows),
            )
            return

        if data.startswith("t:del:"):
            tid_str = data.split(":", 2)[2]
            CONFIG["targets"].pop(tid_str, None)
            await save_config()
            await ans("🗑️ Target removed!")
            text, mk = build_targets_menu()
            await safe_edit(query, text, mk)
            return

        # --- Quality ---
        if data.startswith("t:q:"):
            tid_str = data.split(":", 2)[2]
            text, mk = build_quality_menu(tid_str)
            await safe_edit(query, text, mk)
            return

        if data.startswith("tq:"):
            _, tid_str, q = data.split(":", 2)
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            quals = t.get("qualities", ["all"])
            if q == "all":
                quals = ["all"]
            else:
                if "all" in quals:
                    quals.remove("all")
                if q in quals:
                    quals.remove(q)
                else:
                    quals.append(q)
                if not quals:
                    quals = ["all"]
            t["qualities"] = quals
            await save_config()
            text, mk = build_quality_menu(tid_str)
            await safe_edit(query, text, mk)
            return

        if data.startswith("tqc:"):
            _, tid_str, cq_prefix = data.split(":", 2)
            t = CONFIG["targets"].get(tid_str)
            if t:
                t["qualities"] = [x for x in t.get("qualities", []) if not x.startswith(cq_prefix)] or ["all"]
                await save_config()
                text, mk = build_quality_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        if data.startswith("tqadd:"):
            tid_str = data.split(":", 1)[1]
            PENDING_INPUT[uid] = {"action": "add_quality_kw", "target_id": tid_str}
            await safe_edit(query, "🎞️ Custom keyword bhejein (jaise <code>Hindi</code> ya <code>Dual Audio</code>):", cancel_kb(f"t:q:{tid_str}"))
            return

        # --- Media Types ---
        if data.startswith("t:m:"):
            tid_str = data.split(":", 2)[2]
            text, mk = build_media_menu(tid_str)
            await safe_edit(query, text, mk)
            return

        if data.startswith("tm:"):
            _, tid_str, m = data.split(":", 2)
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            mtypes = t.get("media_types", ["all"])
            if m == "all":
                mtypes = ["all"]
            else:
                if "all" in mtypes:
                    mtypes.remove("all")
                if m in mtypes:
                    mtypes.remove(m)
                else:
                    mtypes.append(m)
                if not mtypes:
                    mtypes = ["all"]
            t["media_types"] = mtypes
            await save_config()
            text, mk = build_media_menu(tid_str)
            await safe_edit(query, text, mk)
            return

        # --- Caption & Button ---
        if data.startswith("t:c:"):
            tid_str = data.split(":", 2)[2]
            text, mk = build_caption_menu(tid_str)
            await safe_edit(query, text, mk)
            return

        if data.startswith("tc:set:"):
            _, _, tid_str, new_mode = data.split(":", 3)
            t = CONFIG["targets"].get(tid_str)
            if t:
                t["caption_mode"] = new_mode
                if new_mode != "same":
                    CONFIG["settings"]["same_to_same"] = False
                    await ans(f"✏️ Caption set to {new_mode.upper()} (Global Original turned OFF)")
                else:
                    await ans("🔒 Target set to Original Caption!")
                await save_config()
                text, mk = build_caption_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        if data.startswith("tc:"):
            _, sub, tid_str = data.split(":", 2)
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            if sub == "lnk":
                t["strip_links"] = not t.get("strip_links", False)
                await save_config()
                text, mk = build_caption_menu(tid_str)
                await safe_edit(query, text, mk)
            elif sub == "clr":
                t["header"], t["footer"] = "", ""
                await save_config()
                await ans("🧹 Header & Footer cleared!")
                text, mk = build_caption_menu(tid_str)
                await safe_edit(query, text, mk)
            elif sub in ("hdr", "ftr"):
                PENDING_INPUT[uid] = {"action": f"set_{sub}", "target_id": tid_str}
                await safe_edit(
                    query,
                    f"✏️ Apna {'Header' if sub == 'hdr' else 'Footer'} text bhejein:\n\n"
                    f"<i>Smart Tags: <code>{{filename}}</code>, <code>{{size}}</code>, <code>{{quality}}</code></i>",
                    cancel_kb(f"t:c:{tid_str}"),
                )
            return

        # --- Find & Replace ---
        if data.startswith("t:r:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            reps = t.get("replacements", {})
            rep_txt = "\n".join(f"• <code>{html.escape(k)}</code> ➔ <code>{html.escape(v)}</code>" for k, v in reps.items()) or "None"
            await safe_edit(
                query,
                f"🔁 <b>FIND & REPLACE: {html.escape(t['title'])}</b>\n\n{rep_txt}",
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("➕ Add Rule", callback_data=f"tr:add:{tid_str}"), InlineKeyboardButton("🧹 Clear", callback_data=f"tr:clr:{tid_str}")],
                    [InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")],
                ]),
            )
            return

        if data.startswith("tr:"):
            _, sub, tid_str = data.split(":", 2)
            if sub == "add":
                PENDING_INPUT[uid] = {"action": "add_rep", "target_id": tid_str}
                await safe_edit(query, "🔁 Format me bhejein: <code>old_word | new_word</code>\nExample: <code>@OldDB | @MyChannel</code>", cancel_kb(f"t:r:{tid_str}"))
            elif sub == "clr" and tid_str in CONFIG["targets"]:
                CONFIG["targets"][tid_str]["replacements"] = {}
                await save_config()
                await ans("🧹 Replace rules cleared!")
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        # --- Blacklist / Whitelist ---
        if data.startswith("t:k:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            bl = ", ".join(t.get("blacklist", [])) or "None"
            wl = ", ".join(t.get("whitelist", [])) or "None"
            await safe_edit(
                query,
                f"🚫 <b>BLACKLIST (Skip if found):</b>\n<code>{html.escape(bl)}</code>\n\n"
                f"✅ <b>WHITELIST (Only if found):</b>\n<code>{html.escape(wl)}</code>",
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("➕ Add BL", callback_data=f"tk:bl:{tid_str}"), InlineKeyboardButton("➕ Add WL", callback_data=f"tk:wl:{tid_str}")],
                    [InlineKeyboardButton("🧹 Clear BL", callback_data=f"tk:cbl:{tid_str}"), InlineKeyboardButton("🧹 Clear WL", callback_data=f"tk:cwl:{tid_str}")],
                    [InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")],
                ]),
            )
            return

        if data.startswith("tk:"):
            _, sub, tid_str = data.split(":", 2)
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            if sub in ("bl", "wl"):
                PENDING_INPUT[uid] = {"action": f"add_{sub}", "target_id": tid_str}
                await safe_edit(query, "Comma lagakar words bhejein (jaise <code>promo, sample, trailer</code>):", cancel_kb(f"t:k:{tid_str}"))
            elif sub == "cbl":
                t["blacklist"] = []
                await save_config()
                await ans("🧹 Blacklist cleared!")
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            elif sub == "cwl":
                t["whitelist"] = []
                await save_config()
                await ans("🧹 Whitelist cleared!")
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        # --- URL Button ---
        if data.startswith("tb:"):
            _, sub, tid_str = data.split(":", 2)
            if sub == "set":
                PENDING_INPUT[uid] = {"action": "set_btn", "target_id": tid_str}
                await safe_edit(query, "🔘 Format me bhejein: <code>Join Channel | https://t.me/yourlink</code>", cancel_kb(f"t:c:{tid_str}"))
            elif sub == "del" and tid_str in CONFIG["targets"]:
                CONFIG["targets"][tid_str]["button_text"] = ""
                CONFIG["targets"][tid_str]["button_url"] = ""
                await save_config()
                await ans("🗑️ URL Button removed!")
                text, mk = build_caption_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        # --- Size Filter ---
        if data.startswith("t:sz:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if t:
                cur = t.get("min_size_mb", 0)
                await safe_edit(
                    query,
                    f"📦 <b>MIN FILE SIZE FILTER: {html.escape(t['title'])}</b>\nCurrent: <b>{f'Skip < {cur} MB' if cur > 0 else 'Off (All Sizes)'}</b>",
                    InlineKeyboardMarkup([
                        [InlineKeyboardButton("Off", callback_data=f"tsz:{tid_str}:0"), InlineKeyboardButton("> 5 MB", callback_data=f"tsz:{tid_str}:5"),
                         InlineKeyboardButton("> 20 MB", callback_data=f"tsz:{tid_str}:20"), InlineKeyboardButton("> 50 MB", callback_data=f"tsz:{tid_str}:50")],
                        [InlineKeyboardButton("> 100 MB", callback_data=f"tsz:{tid_str}:100"), InlineKeyboardButton("> 300 MB", callback_data=f"tsz:{tid_str}:300")],
                        [InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")],
                    ]),
                )
            return

        if data.startswith("tsz:"):
            _, tid_str, mb_s = data.split(":", 2)
            if tid_str in CONFIG["targets"]:
                CONFIG["targets"][tid_str]["min_size_mb"] = int(mb_s)
                await save_config()
                await ans(f"📦 Size Filter: > {mb_s} MB" if int(mb_s) > 0 else "📦 Size Filter OFF")
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        # --- Speed / Delay ---
        if data.startswith("t:sp:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if t:
                cur = t.get("delay_sec", 0)
                await safe_edit(
                    query,
                    f"⏱️ <b>FORWARD SPEED / DELAY: {html.escape(t['title'])}</b>\nCurrent: <b>{f'{cur}s gap' if cur > 0 else '⚡ Instant (0s)'}</b>",
                    InlineKeyboardMarkup([
                        [InlineKeyboardButton("⚡ Instant", callback_data=f"tsp:{tid_str}:0"), InlineKeyboardButton("2s", callback_data=f"tsp:{tid_str}:2"),
                         InlineKeyboardButton("5s", callback_data=f"tsp:{tid_str}:5"), InlineKeyboardButton("10s", callback_data=f"tsp:{tid_str}:10")],
                        [InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")],
                    ]),
                )
            return

        if data.startswith("tsp:"):
            _, tid_str, sec_s = data.split(":", 2)
            if tid_str in CONFIG["targets"]:
                CONFIG["targets"][tid_str]["delay_sec"] = int(sec_s)
                await save_config()
                await ans(f"⏱️ Speed set: {sec_s}s gap" if int(sec_s) > 0 else "⚡ Speed set: Instant!")
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        # --- Self-Destruct Timer ---
        if data.startswith("t:ad:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if t:
                await safe_edit(
                    query,
                    f"⏳ <b>SELF-DESTRUCT TIMER (Per Target):</b> <code>{t.get('auto_delete_min', 0)} min</code>\n<i>(Is channel me post aane ke kitni der baad khud delete ho)</i>",
                    InlineKeyboardMarkup([
                        [InlineKeyboardButton("Off", callback_data=f"tad:{tid_str}:0"), InlineKeyboardButton("15m", callback_data=f"tad:{tid_str}:15"),
                         InlineKeyboardButton("1h", callback_data=f"tad:{tid_str}:60"), InlineKeyboardButton("24h", callback_data=f"tad:{tid_str}:1440")],
                        [InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")],
                    ]),
                )
            return

        if data.startswith("tad:"):
            _, tid_str, mins_str = data.split(":", 2)
            if tid_str in CONFIG["targets"]:
                CONFIG["targets"][tid_str]["auto_delete_min"] = int(mins_str)
                await save_config()
                await ans(f"⏳ Timer set: {mins_str}m" if int(mins_str) > 0 else "⏳ Timer OFF")
                text, mk = build_target_adv_menu(tid_str)
                await safe_edit(query, text, mk)
            return

        # --- Source DB Routing ---
        if data.startswith("t:db:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            src_dbs = t.get("source_dbs", [])
            kb = [[InlineKeyboardButton(f"{'✅' if not src_dbs else '⬜'} ALL DB Channels", callback_data=f"tdb:{tid_str}:all")]]
            for db_s, db_info in CONFIG.get("db_channels", {}).items():
                mark = "✅" if int(db_s) in src_dbs else "⬜"
                kb.append([InlineKeyboardButton(f"{mark} {db_info['title'][:25]}", callback_data=f"tdb:{tid_str}:{db_s}")])
            kb.append([InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")])
            await safe_edit(query, f"📥 <b>SOURCE DB ROUTING: {html.escape(t['title'])}</b>\nKis DB channel se posts is target me aayein:", InlineKeyboardMarkup(kb))
            return

        if data.startswith("tdb:"):
            _, tid_str, db_arg = data.split(":", 2)
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            if db_arg == "all":
                t["source_dbs"] = []
            else:
                db_id = int(db_arg)
                lst = t.get("source_dbs", [])
                if db_id in lst:
                    lst.remove(db_id)
                else:
                    lst.append(db_id)
                t["source_dbs"] = lst
            await save_config()
            src_dbs = t.get("source_dbs", [])
            kb = [[InlineKeyboardButton(f"{'✅' if not src_dbs else '⬜'} ALL DB Channels", callback_data=f"tdb:{tid_str}:all")]]
            for db_s, db_info in CONFIG.get("db_channels", {}).items():
                mark = "✅" if int(db_s) in src_dbs else "⬜"
                kb.append([InlineKeyboardButton(f"{mark} {db_info['title'][:25]}", callback_data=f"tdb:{tid_str}:{db_s}")])
            kb.append([InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")])
            await safe_edit(query, f"📥 <b>SOURCE DB ROUTING: {html.escape(t['title'])}</b>\nKis DB channel se posts is target me aayein:", InlineKeyboardMarkup(kb))
            return

        # --- Copy Settings ---
        if data.startswith("t:cp:"):
            tid_str = data.split(":", 2)[2]
            t = CONFIG["targets"].get(tid_str)
            if not t:
                return
            others = [(oid, oinfo) for oid, oinfo in CONFIG["targets"].items() if oid != tid_str]
            if not others:
                await ans("Copy karne ke liye koi dusra Target nahi hai!", alert=True)
                return
            kb = [[InlineKeyboardButton(f"📋 Copy from: {oi['title'][:24]}", callback_data=f"tcp:{oid}:{tid_str}")] for oid, oi in others]
            kb.append([InlineKeyboardButton("◀️ Back", callback_data=f"t:adv:{tid_str}")])
            await safe_edit(query, f"📋 <b>COPY SETTINGS INTO {html.escape(t['title'])}</b>\nKis channel ki settings copy karni hain?", InlineKeyboardMarkup(kb))
            return

        if data.startswith("tcp:"):
            _, from_id, to_id = data.split(":", 2)
            src = CONFIG["targets"].get(from_id)
            dst = CONFIG["targets"].get(to_id)
            if src and dst:
                for k in (
                    "qualities", "media_types", "source_dbs", "min_size_mb", "delay_sec",
                    "blacklist", "whitelist", "caption_mode", "header", "footer",
                    "replacements", "strip_links", "button_text", "button_url",
                    "auto_delete_min", "auto_pin"
                ):
                    val = src.get(k)
                    dst[k] = val.copy() if isinstance(val, (list, dict)) else val
                await save_config()
                await ans("✅ Saari Settings Copy ho gayin!", alert=True)
                text, mk = build_target_detail_menu(to_id)
                await safe_edit(query, text, mk)
            return

        # --- Global Settings ---
        if data == "g:mode":
            CONFIG["settings"]["copy_mode"] = not CONFIG["settings"].get("copy_mode", True)
            await save_config()
            await ans("🛡️ Copy Mode (No Tag) ON" if CONFIG["settings"]["copy_mode"] else "↪️ Forward Mode (With Tag) ON")
            text, mk = build_global_menu()
            await safe_edit(query, text, mk)
            return

        if data == "g:dup":
            CONFIG["settings"]["duplicate_filter"] = not CONFIG["settings"].get("duplicate_filter", False)
            await save_config()
            await ans("♻️ Duplicate Filter ON" if CONFIG["settings"]["duplicate_filter"] else "♻️ Duplicate Filter OFF")
            text, mk = build_global_menu()
            await safe_edit(query, text, mk)
            return

        if data == "g:log":
            PENDING_INPUT[uid] = {"action": "set_log"}
            await safe_edit(query, "📢 Log Channel ki koi post Forward karein ya ID bhejein (0 to off):", cancel_kb("m:glob"))
            return

        if data == "g:ftr":
            PENDING_INPUT[uid] = {"action": "set_global_ftr"}
            await safe_edit(query, "⬇️ Global Footer text bhejein (HTML tags & {filename}/{size} supported):", cancel_kb("m:glob"))
            return

        if data == "g:bl":
            PENDING_INPUT[uid] = {"action": "add_global_bl"}
            await safe_edit(query, "🚫 Comma lagakar Global Blacklist words bhejein:", cancel_kb("m:glob"))
            return

        if data == "g:cbl":
            CONFIG["settings"]["global_blacklist"] = []
            await save_config()
            await ans("🧹 Global Blacklist cleared!")
            text, mk = build_global_menu()
            await safe_edit(query, text, mk)
            return

        # --- Batch ---
        if data == "m:bat":
            if uid in BATCH_TASKS:
                await ans("Batch pehle se chal raha hai!", alert=True)
                return
            await safe_edit(
                query,
                "⚡ <b>BATCH OLD POSTS</b>\n\n"
                "• <b>Direct Fast:</b> Bina filter ke sabhi active targets me fast clone.\n"
                "• <b>Smart Filtered:</b> Quality, Size, Caption & Blacklist ke saath clone.",
                InlineKeyboardMarkup([
                    [InlineKeyboardButton("⚡ Direct Fast", callback_data="bat:go:fast"), InlineKeyboardButton("🧠 Smart Filtered", callback_data="bat:go:smart")],
                    [InlineKeyboardButton("◀️ Back", callback_data="m:main")],
                ]),
            )
            return

        if data.startswith("bat:go:"):
            mode = data.split(":")[2]
            PENDING_INPUT[uid] = {"action": "batch_start", "smart": (mode == "smart")}
            await safe_edit(query, "⚡ <b>Step 1/2:</b> DB Channel ki <b>Start Post</b> link bhejein ya Forward karein:", cancel_kb("m:bat"))
            return

        if data.startswith("bat:stop:"):
            target_uid = int(data.split(":")[2])
            if target_uid in BATCH_TASKS:
                BATCH_TASKS[target_uid]["cancel"] = True
                await ans("🛑 Stopping batch...")
            return
    finally:
        await ans()


# ================= PRIVATE INPUT HANDLER =================

async def private_input_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_authorized(update.effective_user.id):
        return
    uid = update.effective_user.id
    msg = update.message
    txt = (msg.text or "").strip()
    state = PENDING_INPUT.get(uid)

    if not state:
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        cid, mid = (fwd_cid or link_cid), (fwd_mid or link_mid)
        if cid and mid:
            if isinstance(cid, str):
                try:
                    cid = (await context.bot.get_chat(cid)).id
                except Exception:
                    pass
            if isinstance(cid, int):
                db_key, entry = await get_mapping_entry(cid, mid)
                if db_key and entry:
                    text, mk = build_delete_confirm_card(db_key, entry)
                    await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
                else:
                    await msg.reply_text("❌ Is post ka forward record nahi mila (shayad ye bot se forward nahi hui ya pehle delete ho chuki hai).")
        return

    action = state["action"]

    # --- In-Bot Userbot Login ---
    if action == "login_api_id":
        if not txt.isdigit():
            await msg.reply_text("❌ API_ID numbers me hota hai! Sahi API_ID bhejein:", reply_markup=cancel_kb("m:delmenu"))
            return
        PENDING_INPUT[uid] = {"action": "login_api_hash", "api_id": int(txt)}
        await msg.reply_text("🔑 Ab apna <code>API_HASH</code> bhejein:", parse_mode=ParseMode.HTML, reply_markup=cancel_kb("m:delmenu"))
        return

    if action == "login_api_hash":
        if len(txt) < 10:
            await msg.reply_text("❌ Sahi API_HASH bhejein:", reply_markup=cancel_kb("m:delmenu"))
            return
        PENDING_INPUT[uid] = {"action": "login_phone", "api_id": state["api_id"], "api_hash": txt}
        await msg.reply_text(
            "📱 Apna extra Telegram phone number country code ke saath bhejein\n(Example: <code>+919876543210</code>):",
            parse_mode=ParseMode.HTML,
            reply_markup=cancel_kb("m:delmenu"),
        )
        return

    if action == "login_phone":
        phone = txt.replace(" ", "")
        if not phone.startswith("+") or len(phone) < 10:
            await msg.reply_text("❌ Country code lagakar number bhejein (jaise <code>+919876543210</code>):", parse_mode=ParseMode.HTML, reply_markup=cancel_kb("m:delmenu"))
            return
        aid, ahash = state["api_id"], state["api_hash"]
        client = TelegramClient(StringSession(), aid, ahash)
        try:
            await client.connect()
            sent = await client.send_code_request(phone)
            PENDING_INPUT[uid] = {
                "action": "login_otp",
                "client": client,
                "api_id": aid,
                "api_hash": ahash,
                "phone": phone,
                "phone_code_hash": sent.phone_code_hash,
            }
            await msg.reply_text(
                "📩 <b>OTP Bhej Diya Gaya Hai!</b>\n\n"
                "⚠️ <b>IMPORTANT:</b> OTP ke numbers ke beech <b>SPACE</b> daal kar bhejein!\n"
                "👉 Example: <code>1 2 3 4 5</code>",
                parse_mode=ParseMode.HTML,
                reply_markup=cancel_kb("m:delmenu"),
            )
        except FloodWaitError as e:
            await client.disconnect()
            PENDING_INPUT.pop(uid, None)
            await msg.reply_text(f"⏳ Telegram limit: {e.seconds}s baad dobara try karein.")
        except Exception as e:
            await client.disconnect()
            PENDING_INPUT.pop(uid, None)
            await msg.reply_text(f"❌ OTP error: {e}")
        return

    if action == "login_otp":
        code = re.sub(r"\D", "", txt)
        if not code:
            await msg.reply_text("❌ OTP digits space lagakar bhejein (e.g. <code>1 2 3 4 5</code>):", parse_mode=ParseMode.HTML, reply_markup=cancel_kb("m:delmenu"))
            return
        client: TelegramClient = state["client"]
        try:
            await client.sign_in(phone=state["phone"], code=code, phone_code_hash=state["phone_code_hash"])
        except SessionPasswordNeededError:
            state["action"] = "login_2fa"
            await msg.reply_text("🔐 Two-Step Verification Password bhejein:", reply_markup=cancel_kb("m:delmenu"))
            return
        except PhoneCodeInvalidError:
            await msg.reply_text("❌ Galat OTP! Space lagakar sahi code bhejein:", reply_markup=cancel_kb("m:delmenu"))
            return
        except PhoneCodeExpiredError:
            await clear_pending_state(uid)
            await msg.reply_text("❌ OTP expire ho gaya! Dobara /login karein aur beech me SPACE zaroor dalna.")
            return
        except Exception as e:
            await clear_pending_state(uid)
            await msg.reply_text(f"❌ Login failed: {e}")
            return

        sess_str = client.session.save()
        aid, ahash = state["api_id"], state["api_hash"]
        await clear_pending_state(uid)
        CONFIG["settings"]["api_id"] = aid
        CONFIG["settings"]["api_hash"] = ahash
        CONFIG["settings"]["string_session"] = sess_str
        await save_config()
        await start_userbot_watcher(context.bot)
        await msg.reply_text(
            "🎉 <b>LOGIN SUCCESSFUL!</b>\n• Auto DB-Delete Sync: 🟢 ON!\n• Is account ko DB Channel me Admin bana dein.",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
        )
        return

    if action == "login_2fa":
        client: TelegramClient = state["client"]
        try:
            await client.sign_in(password=txt)
        except Exception as e:
            await msg.reply_text(f"❌ Galat Password ({e})! Dobara bhejein:", reply_markup=cancel_kb("m:delmenu"))
            return

        sess_str = client.session.save()
        aid, ahash = state["api_id"], state["api_hash"]
        await clear_pending_state(uid)
        CONFIG["settings"]["api_id"] = aid
        CONFIG["settings"]["api_hash"] = ahash
        CONFIG["settings"]["string_session"] = sess_str
        await save_config()
        await start_userbot_watcher(context.bot)
        await msg.reply_text(
            "🎉 <b>LOGIN SUCCESSFUL!</b>\n• Auto DB-Delete Sync: 🟢 ON!",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
        )
        return

    # --- Add Chats ---
    if action in ("add_db", "add_target", "set_log"):
        if action == "set_log" and txt == "0":
            CONFIG["settings"]["log_channel_id"] = 0
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_global_menu()
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        fwd_cid, _ = extract_forwarded_chat(msg)
        parsed_cid, _ = parse_chat_or_link(txt) if txt else (None, None)
        chat_ref = fwd_cid or parsed_cid
        if not chat_ref:
            await msg.reply_text("❌ Channel ki post Forward karein ya sahi ID (`-100...`) bhejein!", reply_markup=cancel_kb("m:main"))
            return
        try:
            chat = await context.bot.get_chat(chat_ref)
            cid, title = chat.id, chat.title or str(chat.id)
        except Exception as e:
            await msg.reply_text(f"❌ Bot ko pehle us channel/group me Admin banayein!\nError: {e}", reply_markup=cancel_kb("m:main"))
            return

        PENDING_INPUT.pop(uid, None)
        cid_str = str(cid)
        if action == "add_db":
            CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
            await save_config()
            text, mk = build_dbs_menu()
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif action == "add_target":
            CONFIG["targets"][cid_str] = make_target_dict(cid, title)
            await save_config()
            text, mk = build_target_detail_menu(cid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif action == "set_log":
            CONFIG["settings"]["log_channel_id"] = cid
            await save_config()
            text, mk = build_global_menu()
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if action in ("adm:add", "adm:rem"):
        try:
            target_uid = int(txt)
        except ValueError:
            await msg.reply_text("❌ Numeric User ID bhejein.", reply_markup=cancel_kb("m:adm"))
            return
        PENDING_INPUT.pop(uid, None)
        if action == "adm:add" and target_uid not in CONFIG["admins"] and target_uid != OWNER_ID:
            CONFIG["admins"].append(target_uid)
        elif action == "adm:rem" and target_uid in CONFIG["admins"]:
            CONFIG["admins"].remove(target_uid)
        await save_config()
        await msg.reply_text("✅ Admins updated!", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]))
        return

    # --- Target Inputs ---
    tid_str = state.get("target_id")
    if tid_str and tid_str in CONFIG["targets"]:
        t = CONFIG["targets"][tid_str]
        if action == "add_quality_kw":
            if txt:
                quals = t.get("qualities", ["all"])
                if "all" in quals:
                    quals.remove("all")
                if txt.lower() not in quals:
                    quals.append(txt.lower())
                t["qualities"] = quals
                await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_quality_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action in ("set_hdr", "set_ftr"):
            t["header" if action == "set_hdr" else "footer"] = txt
            if t.get("caption_mode", "same") == "same":
                t["caption_mode"] = "custom"
                CONFIG["settings"]["same_to_same"] = False
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_caption_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "add_rep":
            if "|" not in txt:
                await msg.reply_text("❌ Format: `old | new`", reply_markup=cancel_kb(f"t:r:{tid_str}"))
                return
            old_w, new_w = txt.split("|", 1)
            t["replacements"][old_w.strip()] = new_w.strip()
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_adv_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action in ("add_bl", "add_wl"):
            key = "blacklist" if action == "add_bl" else "whitelist"
            for w in [x.strip().lower() for x in txt.split(",") if x.strip()]:
                if w not in t[key]:
                    t[key].append(w)
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_adv_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "set_btn":
            if "|" not in txt:
                await msg.reply_text("❌ Format: `Button Text | https://...`", reply_markup=cancel_kb(f"t:c:{tid_str}"))
                return
            btxt, burl = txt.split("|", 1)
            burl = burl.strip()
            if not (burl.startswith("http://") or burl.startswith("https://") or burl.startswith("tg://")):
                await msg.reply_text("❌ URL `https://` se shuru hona chahiye!", reply_markup=cancel_kb(f"t:c:{tid_str}"))
                return
            t["button_text"], t["button_url"] = btxt.strip(), burl
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_caption_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

    if action == "set_global_ftr":
        CONFIG["settings"]["global_footer"] = txt
        await save_config()
        PENDING_INPUT.pop(uid, None)
        text, mk = build_global_menu()
        await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if action == "add_global_bl":
        for w in [x.strip().lower() for x in txt.split(",") if x.strip()]:
            if w not in CONFIG["settings"]["global_blacklist"]:
                CONFIG["settings"]["global_blacklist"].append(w)
        await save_config()
        PENDING_INPUT.pop(uid, None)
        text, mk = build_global_menu()
        await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if action in ("batch_start", "bulk_del_start"):
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        cid, mid = (fwd_cid or link_cid), (fwd_mid or link_mid)
        if not cid or not mid:
            await msg.reply_text("❌ Start Post link bhejein ya Forward karein!", reply_markup=cancel_kb("m:main"))
            return
        try:
            cid = (await context.bot.get_chat(cid)).id
        except Exception as e:
            await msg.reply_text(f"❌ Error: {e}", reply_markup=cancel_kb("m:main"))
            return
        PENDING_INPUT[uid] = {
            "action": "batch_end" if action == "batch_start" else "bulk_del_end",
            "smart": state.get("smart", False),
            "db_id": cid,
            "start_id": mid,
        }
        await msg.reply_text("🔗 <b>Step 2/2:</b> Ab <b>End Post</b> link bhejein ya Forward karein:", parse_mode=ParseMode.HTML, reply_markup=cancel_kb("m:main"))
        return

    if action in ("batch_end", "bulk_del_end"):
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        end_mid = fwd_mid or link_mid or (int(txt) if txt.isdigit() else None)
        if not end_mid:
            await msg.reply_text("❌ End post link ya message number bhejein!", reply_markup=cancel_kb("m:main"))
            return

        db_id, start_id, smart_mode = state["db_id"], state["start_id"], state.get("smart", False)
        PENDING_INPUT.pop(uid, None)

        if action == "batch_end":
            status = await msg.reply_text("⏳ Batch queue shuru...")
            BATCH_TASKS[uid] = {"cancel": False}
            asyncio.create_task(run_batch_job(context.bot, uid, status.message_id, db_id, start_id, end_mid, smart_mode))
        else:
            await msg.reply_text(
                f"💥 <b>Bulk Delete Confirm</b>\nRange: <code>{start_id}</code> to <code>{end_mid}</code>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("💥 Only Targets", callback_data=f"bdel:t:{db_id}:{start_id}:{end_mid}")],
                    [InlineKeyboardButton("🔥 Targets + DB Channel", callback_data=f"bdel:all:{db_id}:{start_id}:{end_mid}")],
                    [InlineKeyboardButton("✖️ Cancel", callback_data="m:main")],
                ]),
            )


# ================= WEB SERVER & MAIN =================

async def health_check(request):
    return web.Response(text="Sync-Forward Pro Bot Running 24/7!")


async def main():
    global BOT_APP_REF
    if not BOT_TOKEN or not OWNER_ID:
        raise ValueError("BOT_TOKEN aur OWNER_ID set karna zaroori hai!")

    await init_db_and_load()
    asyncio.create_task(map_persistence_loop())

    web_app = web.Application()
    web_app.router.add_get("/", health_check)
    runner = web.AppRunner(web_app)
    await runner.setup()
    port = int(os.environ.get("PORT", 10000))
    await web.TCPSite(runner, "0.0.0.0", port).start()

    req = HTTPXRequest(connection_pool_size=256, read_timeout=30.0, write_timeout=30.0, connect_timeout=20.0, pool_timeout=60.0)
    get_req = HTTPXRequest(connection_pool_size=8, read_timeout=30.0, connect_timeout=20.0, pool_timeout=30.0)

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .request(req)
        .get_updates_request(get_req)
        .concurrent_updates(True)
        .build()
    )
    BOT_APP_REF = app

    app.add_handler(CommandHandler(["start", "panel", "help"], cmd_start, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("login", cmd_login, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("cancel", cmd_cancel, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("restore", cmd_restore, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("del", cmd_del))
    app.add_handler(CommandHandler("id", cmd_id))

    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(ChatMemberHandler(on_my_chat_member, ChatMemberHandler.MY_CHAT_MEMBER))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & ~filters.COMMAND, private_input_handler))
    app.add_handler(MessageHandler(filters.UpdateType.EDITED_CHANNEL_POST | filters.UpdateType.EDITED_MESSAGE, edited_db_post_handler))

    source_filter = (
        (filters.ChatType.CHANNEL | filters.ChatType.GROUP | filters.ChatType.SUPERGROUP)
        & ~filters.UpdateType.EDITED_CHANNEL_POST
        & ~filters.UpdateType.EDITED_MESSAGE
    )
    app.add_handler(MessageHandler(source_filter, db_post_handler))

    await app.initialize()
    await app.start()
    await app.updater.start_polling(
        allowed_updates=["channel_post", "edited_channel_post", "message", "edited_message", "callback_query", "my_chat_member"]
    )

    await start_userbot_watcher(app.bot)
    logger.info("Sync-Forward Pro Bot Started!")

    try:
        await asyncio.Event().wait()
    finally:
        for t in TARGET_WORKERS.values():
            t.cancel()
        if TG_USERBOT is not None:
            await TG_USERBOT.disconnect()
        await app.updater.stop()
        await app.stop()
        await app.shutdown()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
