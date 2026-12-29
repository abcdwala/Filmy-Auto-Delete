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
logger = logging.getLogger("HybridSyncDeleteBot")

# ================= ENV VARIABLES =================
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
OWNER_ID = int(os.environ.get("OWNER_ID", "0").strip() or 0)
MONGO_URI = os.environ.get("MONGO_URI", "").strip()
SEED_DB_ID = int(os.environ.get("DB_CHANNEL_ID", "0").strip() or 0)

# Userbot Watcher Vars (For 100% Automatic Native DB Delete Sync)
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

TARGET_QUEUES: dict[str, asyncio.Queue] = {}
TARGET_WORKERS: dict[str, asyncio.Task] = {}

TG_USERBOT: TelegramClient | None = None
USERBOT_ACTIVE = False
LAST_ADMIN_LOG_ID: dict[int, int] = {}
DELETE_SEMAPHORE = asyncio.Semaphore(6)

QUALITY_PRESETS = [
    "all", "360p", "480p", "720p", "1080p",
    "2160p", "4k", "hevc", "hdrip", "web-dl"
]


def default_config() -> dict:
    return {
        "_id": "bot_config",
        "paused": False,
        "db_channels": {},
        "targets": {},
        "settings": {
            "copy_mode": True,
            "same_to_same": True,
            "global_blacklist": [],
        },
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
        "blacklist": [],
        "caption_mode": "same",
        "header": "",
        "footer": "",
        "replacements": {},
        "strip_links": False,
        "button_text": "",
        "button_url": "",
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
            MONGO_DB = client["sync_delete_forward_bot"]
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
            logger.info(f"MongoDB ready. Loaded {len(POST_MAP)} post mappings.")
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
                raw_map = json.load(f)
            for k, entry in raw_map.items():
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

def is_owner(user_id: int | None) -> bool:
    return bool(user_id and user_id == OWNER_ID)


def total_queued_items() -> int:
    return sum(q.qsize() for q in TARGET_QUEUES.values())


def get_media_type(msg) -> str:
    if msg.video:
        return "video"
    if msg.document:
        return "document"
    if msg.photo:
        return "photo"
    if msg.audio or msg.voice:
        return "audio"
    if msg.animation:
        return "document"
    if msg.text:
        return "text"
    return "other"


def get_searchable_text(msg) -> str:
    parts = []
    if msg.text:
        parts.append(msg.text)
    if msg.caption:
        parts.append(msg.caption)
    if msg.document and msg.document.file_name:
        parts.append(msg.document.file_name)
    if msg.video and msg.video.file_name:
        parts.append(msg.video.file_name)
    if msg.audio and msg.audio.file_name:
        parts.append(msg.audio.file_name)
    return " ".join(parts)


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


def build_custom_html(raw_text: str, tcfg: dict) -> str:
    body = raw_text or ""
    if body and tcfg.get("strip_links"):
        body = re.sub(r"https?://\S+|t\.me/\S+|@\w+", "", body)
        body = re.sub(r"\n{3,}", "\n\n", body).strip()

    for old_w, new_w in tcfg.get("replacements", {}).items():
        if body and old_w:
            body = re.sub(re.escape(old_w), new_w, body, flags=re.IGNORECASE)

    safe_body = html.escape(body) if body else ""
    parts = [p for p in (tcfg.get("header", "").strip(), safe_body, tcfg.get("footer", "").strip()) if p]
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
    """Called automatically by Userbot Watcher when 1 or multiple posts are deleted in DB Channel!"""
    if not deleted_ids:
        return
    total_ok = 0
    for mid in deleted_ids:
        db_key = f"{db_chat_id}:{mid}"
        ok, _, total = await delete_by_db_key(bot, db_key, include_db=False)
        total_ok += ok
        if total > 0:
            await asyncio.sleep(0.15)
    if total_ok > 0:
        logger.info(f"Auto Sync-Delete: Removed {total_ok} target copies for DB {db_chat_id} IDs {deleted_ids}")


# ================= USERBOT NATIVE DELETE WATCHER =================

async def start_userbot_watcher(ptb_bot):
    global TG_USERBOT, USERBOT_ACTIVE
    if not (API_ID and API_HASH and STRING_SESSION):
        logger.info("STRING_SESSION not set: Userbot native delete watcher disabled.")
        return

    try:
        TG_USERBOT = TelegramClient(StringSession(STRING_SESSION), API_ID, API_HASH)
        await TG_USERBOT.connect()
        if not await TG_USERBOT.is_user_authorized():
            logger.error("STRING_SESSION expired or invalid!")
            return

        USERBOT_ACTIVE = True
        logger.info("Userbot Native Delete Watcher Connected!")

        # 1. Real-time MessageDeleted Listener (Single & Multiple deletes!)
        @TG_USERBOT.on(events.MessageDeleted())
        async def on_native_delete(event):
            cid = event.chat_id
            if not cid or str(cid) not in CONFIG["db_channels"]:
                return
            if event.deleted_ids:
                await sync_deleted_ids_from_db(ptb_bot, cid, list(event.deleted_ids))

        # 2. Backup Admin-Log Poller (Catches anything missed during brief reconnects)
        asyncio.create_task(admin_log_watcher_loop(ptb_bot))

    except Exception as e:
        USERBOT_ACTIVE = False
        logger.error(f"Userbot Watcher failed to start: {e}")


async def admin_log_watcher_loop(ptb_bot):
    """Polls Channel Admin Log every 15s as a safety net for native deletions."""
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
                            # First startup pass: baseline set karein, purane logs skip karein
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
                    # Agar Userbot DB channel me Admin nahi hai to silent skip (events.MessageDeleted fir bhi chalega)
                    pass
        except Exception as e:
            logger.error(f"Admin log watcher error: {e}")

        await asyncio.sleep(15)


# ================= QUEUE & DELIVERY ENGINE =================

async def send_single_item(bot, item: dict, tcfg: dict):
    tid = tcfg["id"]
    from_chat_id = item["from_chat_id"]
    message_id = item["message_id"]
    media_type = item["media_type"]
    raw_text = item["raw_text"]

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

    final_html = build_custom_html(raw_text, tcfg)
    if media_type == "text":
        txt_send = final_html[:4096] or raw_text[:4096] or "‎"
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
                if not queue.empty():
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


def enqueue_matching_targets(bot, msg) -> int:
    searchable = get_searchable_text(msg)
    if contains_any_keyword(searchable, CONFIG["settings"].get("global_blacklist", [])):
        CONFIG["stats"]["skipped"] += 1
        return 0

    media_type = get_media_type(msg)
    raw_txt = msg.text if media_type == "text" else (msg.caption or "")
    preview = (searchable.strip() or f"[{media_type.upper()}]")[:45]
    db_key = f"{msg.chat_id}:{msg.message_id}"

    item = {
        "db_key": db_key,
        "from_chat_id": msg.chat_id,
        "message_id": msg.message_id,
        "media_type": media_type,
        "raw_text": raw_txt,
        "preview": preview,
        "album_id": str(msg.media_group_id or ""),
    }

    queued = 0
    for tid_str, tcfg in list(CONFIG["targets"].items()):
        if not tcfg.get("enabled", True):
            continue
        if not match_quality(searchable, tcfg.get("qualities", ["all"])):
            continue
        if contains_any_keyword(searchable, tcfg.get("blacklist", [])):
            continue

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
        text=f"✅ <b>Bulk Delete Done!</b>\nDeleted: <b>{total_ok}</b> | Skipped: <b>{total_fail}</b>",
        parse_mode=ParseMode.HTML,
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
    )


async def run_batch_job(bot, user_id: int, status_mid: int, db_id: int, start_id: int, end_id: int):
    job = BATCH_TASKS.get(user_id)
    if not job:
        return
    if start_id > end_id:
        start_id, end_id = end_id, start_id

    total = end_id - start_id + 1
    done = 0
    all_targets = [(tid_str, t) for tid_str, t in CONFIG["targets"].items() if t.get("enabled", True)]

    for mid in range(start_id, end_id + 1):
        if job.get("cancel"):
            break
        done += 1
        db_key = f"{db_id}:{mid}"
        for tid_str, _ in all_targets:
            q = ensure_target_worker(bot, tid_str)
            q.put_nowait({
                "db_key": db_key,
                "from_chat_id": db_id,
                "message_id": mid,
                "media_type": "other",
                "raw_text": "",
                "preview": f"Batch #{mid}",
                "album_id": "",
            })

        if done % 20 == 0 or done == total:
            try:
                await bot.edit_message_text(
                    chat_id=user_id,
                    message_id=status_mid,
                    text=f"⚡ <b>Batch Queued:</b> {done}/{total} | Pending: <b>{total_queued_items()}</b>",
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


# ================= UI BUILDERS =================

def build_main_menu() -> tuple[str, InlineKeyboardMarkup]:
    paused = CONFIG.get("paused", False)
    dbs = CONFIG.get("db_channels", {})
    tgts = CONFIG.get("targets", {})
    st = CONFIG.get("stats", {})
    same_mode = CONFIG["settings"].get("same_to_same", True)

    watcher_txt = "🟢 ON (Auto DB Sync)" if USERBOT_ACTIVE else "🟡 OFF (Add STRING_SESSION)"
    mongo_txt = "☁️ MongoDB" if MAP_COLL is not None else "💾 Local JSON"

    text = (
        f"🚀 <b>SYNC-DELETE AUTO-FORWARD BOT</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"• Bot Status: <b>{'🔴 PAUSED' if paused else '🟢 RUNNING'}</b>\n"
        f"• Native DB Delete Sync: <b>{watcher_txt}</b>\n"
        f"• Caption: <b>{'🔒 Same-to-Same' if same_mode else '✏️ Custom Edit'}</b> | {mongo_txt}\n"
        f"• DB Channels: <b>{len(dbs)}</b> | Targets: <b>{len(tgts)}</b>\n"
        f"• ⏳ Live Queue: <b>{total_queued_items()}</b> | Tracked: <b>{len(POST_MAP)}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 Sent: <code>{st.get('forwarded', 0)}</code> | "
        f"Deleted: <code>{st.get('deleted', 0)}</code> | "
        f"Err: <code>{st.get('errors', 0)}</code>"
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
            InlineKeyboardButton("🗑️ Delete Posts", callback_data="m:delmenu"),
            InlineKeyboardButton(f"🔒 Same-to-Same: {'ON' if same_mode else 'OFF'}", callback_data="g:same"),
        ],
        [
            InlineKeyboardButton("⚡ Batch Forward", callback_data="m:bat"),
            InlineKeyboardButton("💾 Backup", callback_data="bak:dl"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_delete_menu() -> tuple[str, InlineKeyboardMarkup]:
    text = (
        "🗑️ <b>DELETE FORWARDED POSTS</b>\n\n"
        f"• <b>Native DB Delete Sync:</b> {'🟢 Active! DB me direct delete karte hi Targets se delete hoga.' if USERBOT_ACTIVE else '🟡 STRING_SESSION lagane par DB se direct delete auto-sync hoga.'}\n"
        "• <b>Forward Post:</b> Kisi bhi post ko bot DM me Forward karein.\n"
        "• <b>Edit #del:</b> DB post ko edit karke <code>#del</code> likhein.\n"
        "• <b>Recent / Bulk:</b> Niche buttons use karein."
    )
    kb = [
        [InlineKeyboardButton("🕒 Recent Forwarded Posts", callback_data="del:recent")],
        [InlineKeyboardButton("💥 Bulk Delete (Range)", callback_data="del:bulk")],
        [InlineKeyboardButton("🔙 Back", callback_data="m:main")],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_recent_posts_menu() -> tuple[str, InlineKeyboardMarkup]:
    items = list(POST_MAP.items())[-8:]
    items.reverse()
    text = "🕒 <b>RECENT FORWARDED POSTS</b>\nDelete karne ke liye tap karein:"
    kb = []
    if not items:
        text += "\n\n<i>Koi recent record nahi hai.</i>"
    for db_key, entry in items:
        cnt = len(entry.get("targets", {}))
        prev = entry.get("preview", "Post")[:24]
        kb.append([InlineKeyboardButton(f"🗑️ {prev} ({cnt} chats)", callback_data=f"del:ask:{db_key}")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data="m:delmenu")])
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
    kb.append([InlineKeyboardButton("❌ Cancel", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_dbs_menu() -> tuple[str, InlineKeyboardMarkup]:
    dbs = CONFIG.get("db_channels", {})
    text = "📥 <b>DATABASE CHANNELS</b>"
    kb = [[InlineKeyboardButton(f"{'🟢' if i.get('enabled', True) else '🔴'} {i.get('title', c)[:28]}", callback_data=f"db:v:{c}")] for c, i in dbs.items()]
    kb.append([InlineKeyboardButton("➕ Add DB Channel", callback_data="db:add")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_targets_menu() -> tuple[str, InlineKeyboardMarkup]:
    tgts = CONFIG.get("targets", {})
    text = "📤 <b>TARGET CHANNELS & GROUPS</b>"
    kb = []
    for tid_str, info in tgts.items():
        icon = "🟢" if info.get("enabled", True) else "🔴"
        quals = "/".join(info.get("qualities", ["all"])).upper()[:12]
        kb.append([InlineKeyboardButton(f"{icon} {info.get('title', tid_str)[:20]} [{quals}]", callback_data=f"t:v:{tid_str}")])
    kb.append([InlineKeyboardButton("➕ Add Target Channel/Group", callback_data="t:add")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data="m:main")])
    return text, InlineKeyboardMarkup(kb)


def build_target_detail_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    quals = ", ".join(q.upper() for q in t.get("qualities", ["all"]))
    cap_mode = t.get("caption_mode", "same")
    text = (
        f"🎯 <b>{html.escape(t['title'])}</b>\n"
        f"ID: <code>{t['id']}</code>\n"
        f"• Status: <b>{'🟢 Active' if t.get('enabled', True) else '🔴 Muted'}</b>\n"
        f"• Quality: <code>{html.escape(quals)}</code> | Caption: <code>{cap_mode.upper()}</code>\n"
        f"• Sent Here: <code>{t.get('copied_count', 0)}</code>"
    )
    kb = [
        [
            InlineKeyboardButton("🔴 Mute" if t.get("enabled", True) else "🟢 Unmute", callback_data=f"t:tog:{tid_str}"),
            InlineKeyboardButton("🧪 Test + Del Perm", callback_data=f"t:test:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🎞️ Quality", callback_data=f"t:q:{tid_str}"),
            InlineKeyboardButton("📝 Caption", callback_data=f"t:c:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🔘 URL Button", callback_data=f"t:b:{tid_str}"),
            InlineKeyboardButton("🚫 Blacklist", callback_data=f"t:k:{tid_str}"),
        ],
        [
            InlineKeyboardButton("🗑️ Delete Target", callback_data=f"t:del:{tid_str}"),
            InlineKeyboardButton("🔙 Back", callback_data="m:tgts"),
        ],
    ]
    return text, InlineKeyboardMarkup(kb)


def build_quality_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    selected = t.get("qualities", ["all"])
    text = f"🎞️ <b>QUALITY: {html.escape(t['title'])}</b>\nActive: <code>{html.escape(', '.join(q.upper() for q in selected))}</code>"
    kb, row = [], []
    for q in QUALITY_PRESETS:
        mark = "✅" if q in selected else "⬜"
        row.append(InlineKeyboardButton(f"{mark} {'ALL' if q == 'all' else q.upper()}", callback_data=f"tq:{tid_str}:{q}"))
        if len(row) == 3:
            kb.append(row)
            row = []
    if row:
        kb.append(row)
    kb.append([InlineKeyboardButton("➕ Custom Keyword", callback_data=f"tqadd:{tid_str}")])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


def build_caption_menu(tid_str: str) -> tuple[str, InlineKeyboardMarkup]:
    t = CONFIG["targets"][tid_str]
    mode = t.get("caption_mode", "same")
    text = f"📝 <b>CAPTION: {html.escape(t['title'])}</b>\nCurrent: <b>{mode.upper()}</b>"
    kb = [
        [
            InlineKeyboardButton(f"{'✅' if mode == 'same' else '⬜'} Same-to-Same", callback_data=f"tc:set:{tid_str}:same"),
            InlineKeyboardButton(f"{'✅' if mode == 'custom' else '⬜'} Custom", callback_data=f"tc:set:{tid_str}:custom"),
            InlineKeyboardButton(f"{'✅' if mode == 'remove' else '⬜'} No Caption", callback_data=f"tc:set:{tid_str}:remove"),
        ]
    ]
    if mode == "custom":
        kb.append([
            InlineKeyboardButton("⬆️ Header", callback_data=f"tc:hdr:{tid_str}"),
            InlineKeyboardButton("⬇️ Footer", callback_data=f"tc:ftr:{tid_str}"),
        ])
        kb.append([
            InlineKeyboardButton(f"🔗 Strip Links: {'ON' if t.get('strip_links') else 'OFF'}", callback_data=f"tc:lnk:{tid_str}"),
            InlineKeyboardButton("🧹 Clear", callback_data=f"tc:clr:{tid_str}"),
        ])
    kb.append([InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")])
    return text, InlineKeyboardMarkup(kb)


# ================= COMMANDS =================

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_owner(update.effective_user.id):
        return
    PENDING_INPUT.pop(update.effective_user.id, None)
    text, mk = build_main_menu()
    await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat:
        await update.effective_message.reply_text(f"🆔 <b>Chat ID:</b> <code>{chat.id}</code>", parse_mode=ParseMode.HTML)


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user and is_owner(update.effective_user.id):
        PENDING_INPUT.pop(update.effective_user.id, None)
        await update.message.reply_text("❌ Cancelled. /panel likhein.")


async def cmd_del(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg:
        return
    is_db_post = bool(update.channel_post and str(msg.chat_id) in CONFIG["db_channels"])
    is_auth = bool(update.effective_user and is_owner(update.effective_user.id))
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
    if not update.effective_user or not is_owner(update.effective_user.id):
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
                    f"<i>(Delete Messages permission zaroor ON rakhein)</i>"
                ),
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("📥 Add DB Channel", callback_data=f"disc:db:{cid_str}"),
                        InlineKeyboardButton("📤 Add Target", callback_data=f"disc:t:{cid_str}"),
                    ],
                    [InlineKeyboardButton("❌ Ignore", callback_data="disc:ign")],
                ]),
            )
        except Exception:
            pass


# ================= CALLBACK HANDLER =================

async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user or not is_owner(query.from_user.id):
        if query:
            await query.answer("⛔ Owner Only!", show_alert=True)
        return

    await query.answer()
    data = query.data
    uid = query.from_user.id

    if data == "m:main":
        text, mk = build_main_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:pause":
        CONFIG["paused"] = not CONFIG.get("paused", False)
        await save_config()
        text, mk = build_main_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "g:same":
        CONFIG["settings"]["same_to_same"] = not CONFIG["settings"].get("same_to_same", True)
        await save_config()
        text, mk = build_main_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:dbs":
        text, mk = build_dbs_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:tgts":
        text, mk = build_targets_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:delmenu":
        text, mk = build_delete_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "bak:dl":
        raw = json.dumps(CONFIG, indent=2, ensure_ascii=False).encode("utf-8")
        bio = BytesIO(raw)
        bio.name = "bot_backup.json"
        await context.bot.send_document(chat_id=uid, document=bio, caption="💾 Backup JSON (Restore: /restore)")
        return

    if data == "del:recent":
        text, mk = build_recent_posts_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "del:bulk":
        PENDING_INPUT[uid] = {"action": "bulk_del_start"}
        await query.edit_message_text("💥 <b>BULK DELETE (Step 1/2):</b> DB Channel ki <b>Start Post</b> link bhejein ya Forward karein:", parse_mode=ParseMode.HTML)
        return

    if data.startswith("del:ask:"):
        db_key = data.split(":", 2)[2]
        entry = POST_MAP.get(db_key)
        if not entry:
            await query.edit_message_text("❌ Record nahi mila.")
            return
        text, mk = build_delete_confirm_card(db_key, entry)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("del:t:") or data.startswith("del:all:"):
        parts = data.split(":", 2)
        include_db = (parts[1] == "all")
        db_key = parts[2]
        await query.edit_message_text("⏳ Delete ho raha hai...")
        ok, fail, total = await delete_by_db_key(context.bot, db_key, include_db=include_db)
        await query.edit_message_text(
            f"✅ <b>Deleted {ok}/{total}!</b> (Failed/Old: {fail})",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
        )
        return

    if data.startswith("del:alb:"):
        db_key = data.split(":", 2)[2]
        entry = POST_MAP.get(db_key)
        alb_id = entry.get("album_id", "") if entry else ""
        alb_keys = list(ALBUM_MAP.get(alb_id, [db_key]))
        await query.edit_message_text(f"⏳ Album ({len(alb_keys)} items) delete ho raha hai...")
        ok_tot, fail_tot, att_tot = 0, 0, 0
        for ak in alb_keys:
            o, f, t = await delete_by_db_key(context.bot, ak, include_db=True)
            ok_tot += o
            fail_tot += f
            att_tot += t
        await query.edit_message_text(
            f"✅ <b>Album Deleted ({ok_tot}/{att_tot})!</b>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Panel", callback_data="m:main")]]),
        )
        return

    if data.startswith("bdel:"):
        _, mode, db_id_s, s_id_s, e_id_s = data.split(":")
        await query.edit_message_text("⏳ Bulk delete shuru...")
        asyncio.create_task(run_bulk_delete_job(context.bot, uid, query.message.message_id, int(db_id_s), int(s_id_s), int(e_id_s), mode == "all"))
        return

    if data.startswith("disc:"):
        parts = data.split(":")
        if parts[1] == "ign":
            await query.edit_message_text("❌ Ignored.")
            return
        cid_str = parts[2]
        cid = int(cid_str)
        title = DISCOVERED_CHATS.get(cid_str, cid_str)
        if parts[1] == "db":
            CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
            await save_config()
            await query.edit_message_text(f"✅ <b>{html.escape(title)}</b> DB Channel add ho gaya! /panel", parse_mode=ParseMode.HTML)
        elif parts[1] == "t":
            CONFIG["targets"][cid_str] = make_target_dict(cid, title)
            await save_config()
            text, mk = build_target_detail_menu(cid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "db:add":
        PENDING_INPUT[uid] = {"action": "add_db"}
        await query.edit_message_text("📥 DB Channel ki koi 1 post Forward karein (ya ID bhejein):")
        return

    if data.startswith("db:v:"):
        cid_str = data.split(":", 2)[2]
        db = CONFIG["db_channels"].get(cid_str)
        if not db:
            return
        await query.edit_message_text(
            f"📥 <b>{html.escape(db['title'])}</b>\nID: <code>{db['id']}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("🔴 Mute" if db.get("enabled", True) else "🟢 Unmute", callback_data=f"db:tog:{cid_str}"),
                    InlineKeyboardButton("🗑️ Remove", callback_data=f"db:del:{cid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data="m:dbs")],
            ]),
        )
        return

    if data.startswith("db:tog:"):
        cid_str = data.split(":", 2)[2]
        if cid_str in CONFIG["db_channels"]:
            CONFIG["db_channels"][cid_str]["enabled"] = not CONFIG["db_channels"][cid_str].get("enabled", True)
            await save_config()
        text, mk = build_dbs_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("db:del:"):
        cid_str = data.split(":", 2)[2]
        CONFIG["db_channels"].pop(cid_str, None)
        await save_config()
        text, mk = build_dbs_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "t:add":
        PENDING_INPUT[uid] = {"action": "add_target"}
        await query.edit_message_text("📤 Target Channel ki post Forward karein (ya Group me `/id` likhkar ID paste karein):")
        return

    if data.startswith("t:v:"):
        tid_str = data.split(":", 2)[2]
        if tid_str in CONFIG["targets"]:
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("t:tog:"):
        tid_str = data.split(":", 2)[2]
        if tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["enabled"] = not CONFIG["targets"][tid_str].get("enabled", True)
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("t:test:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if t:
            try:
                m = await context.bot.send_message(chat_id=t["id"], text="✅ Test Post (Checking Delete Permission)!")
                await asyncio.sleep(1.2)
                ok, reason = await safe_delete_message(context.bot, t["id"], m.message_id)
                await query.answer(f"✅ Send OK! Delete Perm: {'✅ OK' if ok else '❌ ' + reason}", show_alert=True)
            except Exception as e:
                await query.answer(f"❌ Failed: {e}", show_alert=True)
        return

    if data.startswith("t:del:"):
        tid_str = data.split(":", 2)[2]
        CONFIG["targets"].pop(tid_str, None)
        await save_config()
        text, mk = build_targets_menu()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("t:q:"):
        tid_str = data.split(":", 2)[2]
        text, mk = build_quality_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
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
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tqadd:"):
        tid_str = data.split(":", 1)[1]
        PENDING_INPUT[uid] = {"action": "add_quality_kw", "target_id": tid_str}
        await query.edit_message_text("🎞️ Custom keyword bhejein (jaise `Hindi`):")
        return

    if data.startswith("t:c:"):
        tid_str = data.split(":", 2)[2]
        text, mk = build_caption_menu(tid_str)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("tc:set:"):
        _, _, tid_str, new_mode = data.split(":", 3)
        t = CONFIG["targets"].get(tid_str)
        if t:
            t["caption_mode"] = new_mode
            if new_mode != "same":
                CONFIG["settings"]["same_to_same"] = False
            await save_config()
            text, mk = build_caption_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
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
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif sub == "clr":
            t["header"], t["footer"] = "", ""
            await save_config()
            text, mk = build_caption_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        elif sub in ("hdr", "ftr"):
            PENDING_INPUT[uid] = {"action": f"set_{sub}", "target_id": tid_str}
            await query.edit_message_text(f"✏️ {'Header' if sub == 'hdr' else 'Footer'} text bhejein:")
        return

    if data.startswith("t:k:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        bl = ", ".join(t.get("blacklist", [])) or "None"
        await query.edit_message_text(
            f"🚫 <b>BLACKLIST:</b> <code>{html.escape(bl)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Add Words", callback_data=f"tk:bl:{tid_str}"),
                    InlineKeyboardButton("🧹 Clear", callback_data=f"tk:cbl:{tid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tk:"):
        _, sub, tid_str = data.split(":", 2)
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        if sub == "bl":
            PENDING_INPUT[uid] = {"action": "add_bl", "target_id": tid_str}
            await query.edit_message_text("Comma lagakar words bhejein:")
        elif sub == "cbl":
            t["blacklist"] = []
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data.startswith("t:b:"):
        tid_str = data.split(":", 2)[2]
        t = CONFIG["targets"].get(tid_str)
        if not t:
            return
        cur = f"{t['button_text']} -> {t['button_url']}" if t.get("button_text") else "None"
        await query.edit_message_text(
            f"🔘 <b>URL BUTTON:</b> <code>{html.escape(cur)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [
                    InlineKeyboardButton("➕ Set Button", callback_data=f"tb:set:{tid_str}"),
                    InlineKeyboardButton("🗑️ Remove", callback_data=f"tb:del:{tid_str}"),
                ],
                [InlineKeyboardButton("🔙 Back", callback_data=f"t:v:{tid_str}")],
            ]),
        )
        return

    if data.startswith("tb:"):
        _, sub, tid_str = data.split(":", 2)
        if sub == "set":
            PENDING_INPUT[uid] = {"action": "set_btn", "target_id": tid_str}
            await query.edit_message_text("🔘 Format: `Join Channel | https://t.me/link`", parse_mode=ParseMode.MARKDOWN)
        elif sub == "del" and tid_str in CONFIG["targets"]:
            CONFIG["targets"][tid_str]["button_text"] = ""
            CONFIG["targets"][tid_str]["button_url"] = ""
            await save_config()
            text, mk = build_target_detail_menu(tid_str)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

    if data == "m:bat":
        if uid in BATCH_TASKS:
            await query.answer("Batch chal raha hai!", show_alert=True)
            return
        PENDING_INPUT[uid] = {"action": "batch_start"}
        await query.edit_message_text("⚡ <b>BATCH (Step 1/2):</b> DB Channel ki <b>Start Post</b> link bhejein ya Forward karein:", parse_mode=ParseMode.HTML)
        return

    if data.startswith("bat:stop:"):
        target_uid = int(data.split(":")[2])
        if target_uid in BATCH_TASKS:
            BATCH_TASKS[target_uid]["cancel"] = True
        return


# ================= PRIVATE INPUT HANDLER =================

async def private_input_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_owner(update.effective_user.id):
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
                    await msg.reply_text("❌ Is post ka record nahi mila (shayad ye bot se forward nahi hui ya pehle delete ho chuki hai).")
        return

    action = state["action"]

    if action in ("add_db", "add_target"):
        fwd_cid, _ = extract_forwarded_chat(msg)
        parsed_cid, _ = parse_chat_or_link(txt) if txt else (None, None)
        chat_ref = fwd_cid or parsed_cid
        if not chat_ref:
            await msg.reply_text("❌ Channel ki post Forward karein ya sahi ID (`-100...`) bhejein!")
            return
        try:
            chat = await context.bot.get_chat(chat_ref)
            cid, title = chat.id, chat.title or str(chat.id)
        except Exception as e:
            await msg.reply_text(f"❌ Bot ko pehle us channel/group me Admin banayein!\nError: {e}")
            return

        PENDING_INPUT.pop(uid, None)
        cid_str = str(cid)
        if action == "add_db":
            CONFIG["db_channels"][cid_str] = {"id": cid, "title": title, "enabled": True}
            await save_config()
            text, mk = build_dbs_menu()
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        else:
            CONFIG["targets"][cid_str] = make_target_dict(cid, title)
            await save_config()
            text, mk = build_target_detail_menu(cid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
        return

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
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_caption_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "add_bl":
            for w in [x.strip().lower() for x in txt.split(",") if x.strip()]:
                if w not in t["blacklist"]:
                    t["blacklist"].append(w)
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_detail_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

        if action == "set_btn":
            if "|" not in txt:
                await msg.reply_text("❌ Format: `Button Text | https://...`")
                return
            btxt, burl = txt.split("|", 1)
            burl = burl.strip()
            if not (burl.startswith("http://") or burl.startswith("https://") or burl.startswith("tg://")):
                await msg.reply_text("❌ URL `https://` se shuru hona chahiye!")
                return
            t["button_text"], t["button_url"] = btxt.strip(), burl
            await save_config()
            PENDING_INPUT.pop(uid, None)
            text, mk = build_target_detail_menu(tid_str)
            await msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=mk)
            return

    if action in ("batch_start", "bulk_del_start"):
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        cid, mid = (fwd_cid or link_cid), (fwd_mid or link_mid)
        if not cid or not mid:
            await msg.reply_text("❌ Start Post link bhejein ya Forward karein!")
            return
        try:
            cid = (await context.bot.get_chat(cid)).id
        except Exception as e:
            await msg.reply_text(f"❌ Error: {e}")
            return
        PENDING_INPUT[uid] = {
            "action": "batch_end" if action == "batch_start" else "bulk_del_end",
            "db_id": cid,
            "start_id": mid,
        }
        await msg.reply_text("🔗 <b>Step 2/2:</b> Ab <b>End Post</b> link bhejein ya Forward karein:", parse_mode=ParseMode.HTML)
        return

    if action in ("batch_end", "bulk_del_end"):
        fwd_cid, fwd_mid = extract_forwarded_chat(msg)
        link_cid, link_mid = parse_chat_or_link(txt) if txt else (None, None)
        end_mid = fwd_mid or link_mid or (int(txt) if txt.isdigit() else None)
        if not end_mid:
            await msg.reply_text("❌ End post link ya message number bhejein!")
            return

        db_id, start_id = state["db_id"], state["start_id"]
        PENDING_INPUT.pop(uid, None)

        if action == "batch_end":
            status = await msg.reply_text("⏳ Batch queue shuru...")
            BATCH_TASKS[uid] = {"cancel": False}
            asyncio.create_task(run_batch_job(context.bot, uid, status.message_id, db_id, start_id, end_mid))
        else:
            await msg.reply_text(
                f"💥 <b>Bulk Delete Confirm</b>\nRange: <code>{start_id}</code> to <code>{end_mid}</code>",
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("💥 Only Targets", callback_data=f"bdel:t:{db_id}:{start_id}:{end_mid}")],
                    [InlineKeyboardButton("🔥 Targets + DB Channel", callback_data=f"bdel:all:{db_id}:{start_id}:{end_mid}")],
                    [InlineKeyboardButton("❌ Cancel", callback_data="m:main")],
                ]),
            )


# ================= WEB SERVER & MAIN =================

async def health_check(request):
    return web.Response(text="Hybrid Sync-Delete Bot Running 24/7!")


async def main():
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

    app.add_handler(CommandHandler(["start", "panel", "help"], cmd_start, filters=filters.ChatType.PRIVATE))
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

    # Start Telethon Userbot Delete Watcher if STRING_SESSION provided
    await start_userbot_watcher(app.bot)
    logger.info("Hybrid Sync-Delete Bot Started!")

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
