import asyncio
import hashlib
import html
import json
import logging
import os
import re
import secrets
import shutil
import string
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import quote_plus, unquote

import httpx
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    CallbackQuery,
    ErrorEvent,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
)
from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase
from pymongo import ReturnDocument

from censor import censor_image_file

# ---------------------------------------------------------------------------
# Environment & Logging
# ---------------------------------------------------------------------------
load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_BASE_URL = os.getenv("API_BASE_URL", "").strip()
DB_CHANNEL_ID = int(os.getenv("DB_CHANNEL_ID", "0")) if os.getenv("DB_CHANNEL_ID") else 0
ADMIN_IDS = {
    int(x.strip())
    for x in os.getenv("ADMIN_IDS", "").split(",")
    if x.strip().lstrip("-").isdigit()
}

MONGO_URI = os.getenv("MONGO_URI", "").strip()
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "mo8022_bachelor2").strip()
VIDEOS_COLLECTION = "videosdb"

# Primary Local Bot API Server (falls back to official Telegram Cloud API)
BOT_API_URL = os.getenv("BOT_API_URL", "").strip().rstrip("/")
BOT_API_IS_LOCAL = os.getenv("BOT_API_IS_LOCAL", "false").lower() == "true"
BOT_API_TIMEOUT = int(os.getenv("BOT_API_TIMEOUT", "600"))

TRIM_LAST_SECONDS = float(os.getenv("TRIM_LAST_SECONDS", "4"))
MAX_SCAN_PAGES = int(os.getenv("MAX_SCAN_PAGES", "5"))
PAGE_CACHE_TTL = int(os.getenv("PAGE_CACHE_TTL", "3600"))  # 1 hour

# Store temp files inside container directory instead of small /tmp tmpfs
TEMP_BASE_DIR = Path(os.getenv("TEMP_BASE_DIR", "tmp")).resolve()
TEMP_BASE_DIR.mkdir(parents=True, exist_ok=True)

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("bot.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("video_approval_bot")

router = Router()

# Runtime handles
mongo_client: AsyncIOMotorClient | None = None
db: AsyncIOMotorDatabase | None = None
bot_api_mode: str = "cloud"

# In-memory caches & workflow state
token_to_id: dict[str, str] = {}
item_cache: dict[str, dict[str, Any]] = {}
page_hint_cache: dict[str, int] = {}
home_page_cache: dict[int, tuple[float, list[dict[str, Any]], int]] = {}
user_workflow: dict[int, dict[str, Any]] = {}
busy_users: set[int] = set()

# Background queue & stats
job_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
queued_slugs: set[str] = set()
queue_stats: dict[str, int] = {"done": 0, "failed": 0, "total": 0}


def make_temp_dir(prefix: str) -> Path:
    TEMP_BASE_DIR.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=prefix, dir=TEMP_BASE_DIR))


def cleanup_old_temp_dirs() -> None:
    for base in (TEMP_BASE_DIR, Path(tempfile.gettempdir())):
        try:
            for old in base.glob("tg_*"):
                shutil.rmtree(old, ignore_errors=True)
        except Exception as e:
            logger.warning("Temp cleanup skipped for %s: %s", base, e)


# ---------------------------------------------------------------------------
# Compatible Session (handles older Local Bot API getMe responses)
# ---------------------------------------------------------------------------
class CompatAiohttpSession(AiohttpSession):
    def check_response(self, bot, method, status_code, content):
        if getattr(method, "__api_method__", None) == "getMe":
            try:
                data = json.loads(content)
                result = data.get("result")
                if isinstance(result, dict):
                    result.setdefault("needs_inline_query_location", False)
                    result.setdefault("has_topic_sidebar", False)
                    content = json.dumps(data)
            except Exception:
                pass
        return super().check_response(bot, method, status_code, content)


# ---------------------------------------------------------------------------
# MongoDB Helpers
# ---------------------------------------------------------------------------
def normalize_mongo_uri(raw_uri: str) -> str:
    uri = raw_uri.strip().strip('"').strip("'").strip()
    if uri.upper().startswith("MONGO_URI="):
        uri = uri.split("=", 1)[1].strip().strip('"').strip("'").strip()

    if not uri.startswith(("mongodb://", "mongodb+srv://")):
        preview = uri[:20] if uri else "<empty>"
        raise ValueError(
            f"MONGO_URI must start with 'mongodb://' or 'mongodb+srv://'. Got prefix: {preview!r}"
        )

    scheme, rest = uri.split("://", 1)
    if "@" not in rest:
        return uri

    userinfo, host_part = rest.rsplit("@", 1)
    if ":" in userinfo:
        user, pwd = userinfo.split(":", 1)
        return f"{scheme}://{quote_plus(unquote(user))}:{quote_plus(unquote(pwd))}@{host_part}"
    return f"{scheme}://{quote_plus(unquote(userinfo))}@{host_part}"


async def init_mongo() -> None:
    global mongo_client, db
    if not MONGO_URI:
        raise ValueError("Missing MONGO_URI in environment/.env")
    safe_uri = normalize_mongo_uri(MONGO_URI)
    mongo_client = AsyncIOMotorClient(safe_uri, serverSelectionTimeoutMS=10000)
    await mongo_client.admin.command("ping")
    db = mongo_client[MONGO_DB_NAME]
    await db[VIDEOS_COLLECTION].create_index("id", unique=True)
    await db[VIDEOS_COLLECTION].create_index("unique_id", unique=True)
    await db[VIDEOS_COLLECTION].create_index("slug", unique=True)
    logger.info("Connected to MongoDB database: %s (collection=%s)", MONGO_DB_NAME, VIDEOS_COLLECTION)


async def next_seq_id() -> int:
    doc = await db["counters"].find_one_and_update(
        {"_id": "videosdb_seq"},
        {"$inc": {"seq": 1}},
        upsert=True,
        return_document=ReturnDocument.AFTER,
    )
    return int(doc["seq"])


async def generate_unique_id(length: int = 7) -> str:
    for _ in range(20):
        code = "".join(secrets.choice(string.ascii_lowercase) for _ in range(length))
        exists = await db[VIDEOS_COLLECTION].find_one({"unique_id": code}, {"_id": 1})
        if not exists:
            return code
    return secrets.token_hex(4)


async def get_state() -> dict[str, Any]:
    doc = await db["state"].find_one({"_id": "bot_state"})
    if not doc:
        return {"last_video_id": None, "last_page_hint": 1}
    return {
        "last_video_id": doc.get("last_video_id"),
        "last_page_hint": int(doc.get("last_page_hint", 1)),
    }


async def update_state(video_id: str | None = None, page_hint: int | None = None) -> None:
    updates: dict[str, Any] = {}
    if video_id is not None:
        updates["last_video_id"] = str(video_id)
    if page_hint is not None:
        updates["last_page_hint"] = max(1, int(page_hint))
    if updates:
        await db["state"].update_one({"_id": "bot_state"}, {"$set": updates}, upsert=True)


async def is_slug_saved(slug: str) -> bool:
    doc = await db[VIDEOS_COLLECTION].find_one({"slug": str(slug)}, {"_id": 1})
    return doc is not None


async def save_video_record(record: dict[str, Any]) -> None:
    await db[VIDEOS_COLLECTION].insert_one(record)


# ---------------------------------------------------------------------------
# General Helpers & Progress Bar
# ---------------------------------------------------------------------------
def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


def esc(value: Any) -> str:
    return html.escape(str(value if value is not None else ""))


def make_bar(percent: int, width: int = 10) -> str:
    percent = max(0, min(100, int(percent)))
    filled = round(width * percent / 100)
    return "█" * filled + "░" * (width - filled)


def format_queue_header() -> str:
    pending = len(queued_slugs)
    return (
        f"Queue: <b>{queue_stats['done']} done</b> • "
        f"<b>{pending} pending</b> • "
        f"<b>{queue_stats['failed']} failed</b>"
    )


def vid_token(video_id: str) -> str:
    tok = hashlib.md5(video_id.encode("utf-8")).hexdigest()[:10]
    token_to_id[tok] = video_id
    return tok


def item_key(item: dict[str, Any]) -> str:
    return str(item.get("id") or item.get("slug") or "")


def candidate_ids(item: dict[str, Any]) -> list[str]:
    candidates: list[str] = []

    def add(val: Any):
        if val is not None:
            s = str(val).strip()
            if s and s not in candidates:
                candidates.append(s)

    add(item.get("id"))
    add(item.get("slug"))
    for key in ("url", "link", "href"):
        val = item.get(key)
        if isinstance(val, str) and val.strip():
            add(val.rstrip("/").split("/")[-1].replace(".html", ""))
    title = str(item.get("title", "")).strip()
    if title:
        slug = re.sub(r"[^a-zA-Z0-9\s-]", "", title).strip().lower()
        slug = re.sub(r"[\s_-]+", "-", slug)
        add(slug)
    return candidates


async def delete_messages_safe(bot: Bot, chat_id: int, msg_ids: list[int]) -> None:
    for mid in msg_ids:
        if not mid:
            continue
        try:
            await bot.delete_message(chat_id=chat_id, message_id=mid)
        except TelegramAPIError:
            pass


# ---------------------------------------------------------------------------
# API & ID-Based Navigation (with 1-hour Page Cache)
# ---------------------------------------------------------------------------
async def fetch_api(params: dict[str, Any]) -> dict[str, Any]:
    if not API_BASE_URL:
        raise ValueError("Missing API_BASE_URL in environment/.env")

    logger.debug("API GET %s params=%s", API_BASE_URL, params)
    async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
        resp = await client.get(API_BASE_URL, params=params)
        resp.raise_for_status()
        try:
            data = resp.json()
        except ValueError as e:
            raise ValueError(f"API returned invalid JSON (status {resp.status_code})") from e

    if not isinstance(data, dict):
        raise ValueError("Unexpected API response format (expected JSON object)")
    return data


async def fetch_home_page(page: int, force_refresh: bool = False) -> tuple[list[dict[str, Any]], int]:
    now = time.monotonic()
    cached = home_page_cache.get(page)
    if not force_refresh and cached and now < cached[0]:
        _, videos, max_page = cached
        logger.debug("Cache HIT for page %s (%ss left)", page, int(cached[0] - now))
        return videos, max_page

    data = await fetch_api({"action": "home", "page": page})
    videos = data.get("videos", []) or []
    max_page = int(data.get("max_page", 1) or 1)
    for item in videos:
        key = item_key(item)
        if key:
            item_cache[key] = item
            page_hint_cache[key] = page
            vid_token(key)

    home_page_cache[page] = (now + PAGE_CACHE_TTL, videos, max_page)
    logger.info("Cache MISS for page %s — fetched & cached for %ss", page, PAGE_CACHE_TTL)
    return videos, max_page


async def find_video_position(
    target_id: str,
    page_hint: int | None = None,
) -> tuple[int, int, list[dict[str, Any]], int] | None:
    state = await get_state()
    hint = max(1, page_hint or page_hint_cache.get(target_id) or state.get("last_page_hint", 1))
    order: list[int] = [hint]
    for offset in range(1, MAX_SCAN_PAGES + 1):
        order.append(hint + offset)
        if hint - offset >= 1:
            order.append(hint - offset)
    if 1 not in order:
        order.append(1)

    seen: set[int] = set()
    for p in order:
        if p in seen or p < 1:
            continue
        seen.add(p)
        try:
            videos, max_page = await fetch_home_page(p)
        except Exception as e:
            logger.warning("Scan failed on page %s for %s: %s", p, target_id, e)
            continue
        for idx, item in enumerate(videos):
            if item_key(item) == target_id:
                return p, idx, videos, max_page
    return None


async def step_from_video_id(
    target_id: str,
    direction: str,
    page_hint: int | None = None,
) -> tuple[int, int, list[dict[str, Any]], int] | None:
    pos = await find_video_position(target_id, page_hint=page_hint)
    if not pos:
        return None
    page, idx, videos, max_page = pos

    if direction == "next":
        if idx + 1 < len(videos):
            return page, idx + 1, videos, max_page
        if page + 1 <= max_page:
            next_videos, next_max = await fetch_home_page(page + 1)
            if next_videos:
                return page + 1, 0, next_videos, next_max
        return page, idx, videos, max_page

    if idx > 0:
        return page, idx - 1, videos, max_page
    if page > 1:
        prev_videos, prev_max = await fetch_home_page(page - 1)
        if prev_videos:
            return page - 1, len(prev_videos) - 1, prev_videos, prev_max
    return page, 0, videos, max_page


# ---------------------------------------------------------------------------
# Media Download (with progress callback) & Trim
# ---------------------------------------------------------------------------
async def run_subprocess(*cmd: str) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    return (
        proc.returncode,
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


async def get_video_duration(file_path: Path) -> float:
    code, out, err = await run_subprocess(
        "ffprobe",
        "-v", "error",
        "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1",
        str(file_path),
    )
    if code != 0:
        raise RuntimeError(f"ffprobe failed: {err.strip()}")
    return float(out.strip())


async def download_file(
    url: str,
    dest: Path,
    timeout: float = 300.0,
    progress_cb: Callable[[int, int], Awaitable[None]] | None = None,
) -> None:
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
        async with client.stream("GET", url) as resp:
            resp.raise_for_status()
            total = int(resp.headers.get("content-length") or 0)
            downloaded = 0
            with dest.open("wb") as f:
                async for chunk in resp.aiter_bytes(chunk_size=1024 * 256):
                    f.write(chunk)
                    downloaded += len(chunk)
                    if progress_cb:
                        await progress_cb(downloaded, total)


async def download_and_trim(
    url: str,
    tmp_dir: Path,
    trim_seconds: float = TRIM_LAST_SECONDS,
    dl_progress: Callable[[int, int], Awaitable[None]] | None = None,
    stage_cb: Callable[[int, str], Awaitable[None]] | None = None,
) -> tuple[Path, bool]:
    input_path = tmp_dir / "input.mp4"
    output_path = tmp_dir / "trimmed.mp4"

    logger.info("Downloading video to %s: %s", input_path, url)
    await download_file(url, input_path, progress_cb=dl_progress)

    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        logger.warning("ffmpeg/ffprobe not found; sending untrimmed video.")
        return input_path, False

    if stage_cb:
        await stage_cb(70, "Trimming last 4s...")

    try:
        duration = await get_video_duration(input_path)
        target_duration = duration - trim_seconds
        logger.info("Duration=%.2fs, target=%.2fs (trim %.1fs)", duration, target_duration, trim_seconds)

        if target_duration <= 0.5:
            return input_path, False

        code, _, err = await run_subprocess(
            "ffmpeg", "-y",
            "-i", str(input_path),
            "-t", f"{target_duration:.3f}",
            "-c", "copy",
            "-avoid_negative_ts", "make_zero",
            "-movflags", "+faststart",
            str(output_path),
        )
        if code == 0 and output_path.exists() and output_path.stat().st_size > 10_000:
            input_path.unlink(missing_ok=True)
            return output_path, True

        logger.warning("Stream copy failed (%s); re-encoding.", err.strip()[:200])
        if stage_cb:
            await stage_cb(75, "Re-encoding trimmed video...")
        code, _, err = await run_subprocess(
            "ffmpeg", "-y",
            "-i", str(input_path),
            "-t", f"{target_duration:.3f}",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
            "-c:a", "aac", "-b:a", "128k",
            "-movflags", "+faststart",
            str(output_path),
        )
        if code == 0 and output_path.exists() and output_path.stat().st_size > 10_000:
            input_path.unlink(missing_ok=True)
            return output_path, True

        logger.warning("Re-encode failed (%s); sending original.", err.strip()[:200])
        output_path.unlink(missing_ok=True)
        return input_path, False
    except Exception as e:
        logger.warning("Trim failed (%s); sending original.", e)
        output_path.unlink(missing_ok=True)
        return input_path, False


# ---------------------------------------------------------------------------
# UI Keyboards & Preview (Single Message with preview_mp4)
# ---------------------------------------------------------------------------
def build_nav_keyboard(video_id: str, include_nav: bool = True) -> InlineKeyboardMarkup:
    tok = vid_token(video_id)
    rows: list[list[InlineKeyboardButton]] = []
    if include_nav:
        rows.append(
            [
                InlineKeyboardButton(text="⬅️ Previous", callback_data=f"nav:prev:{tok}"),
                InlineKeyboardButton(text="Next ➡️", callback_data=f"nav:next:{tok}"),
            ]
        )
    rows.append([InlineKeyboardButton(text="✅ Approve", callback_data=f"approve:{tok}")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_cancel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="❌ Cancel", callback_data="wf_cancel")]]
    )


def build_censor_review_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="✅ Use Censored", callback_data="censor:use"),
                InlineKeyboardButton(text="❌ No, Send Original", callback_data="censor:reject"),
            ],
            [
                InlineKeyboardButton(text="🚫 Cancel", callback_data="wf_cancel"),
            ],
        ]
    )


async def show_item_preview(
    target_msg: Message,
    item: dict[str, Any],
    page: int | None = None,
    idx: int | None = None,
    total: int | None = None,
    max_page: int | None = None,
    edit: bool = False,
    include_nav: bool = True,
) -> Message:
    vid = item_key(item)
    if page is not None:
        await update_state(video_id=vid, page_hint=page)

    status_badge = ""
    if vid in queued_slugs:
        status_badge = "\n⏳ <b>Currently in queue</b>"
    elif await is_slug_saved(vid):
        status_badge = "\n⚠️ <b>Already in videosdb</b>"

    pos_line = (
        f"\nPage {page}/{max_page} • Position {idx + 1}/{total}"
        if page is not None and idx is not None and total is not None and max_page is not None
        else ""
    )
    caption = (
        f"<b>{esc(item.get('title', 'Untitled'))}</b>{status_badge}\n"
        f"Slug: <code>{esc(vid)}</code>\n"
        f"Duration: {esc(item.get('duration', 'N/A'))}{pos_line}\n"
        f"{format_queue_header()}"
    )
    keyboard = build_nav_keyboard(vid, include_nav=include_nav)
    preview_url = item.get("preview_mp4", "")
    thumb_url = item.get("thumbnail", "")

    if preview_url:
        try:
            if edit:
                media = InputMediaVideo(
                    media=preview_url,
                    caption=caption,
                    parse_mode=ParseMode.HTML,
                    supports_streaming=True,
                )
                await target_msg.edit_media(media=media, reply_markup=keyboard)
                return target_msg
            return await target_msg.answer_video(
                video=preview_url,
                caption=caption,
                reply_markup=keyboard,
                supports_streaming=True,
            )
        except TelegramAPIError as e:
            logger.warning("preview_mp4 URL failed for %s (%s); trying thumbnail.", vid, e)

    tmp_dir = make_temp_dir("tg_prev_")
    try:
        if thumb_url:
            try:
                if edit:
                    media = InputMediaPhoto(media=thumb_url, caption=caption, parse_mode=ParseMode.HTML)
                    await target_msg.edit_media(media=media, reply_markup=keyboard)
                    return target_msg
                return await target_msg.answer_photo(photo=thumb_url, caption=caption, reply_markup=keyboard)
            except TelegramAPIError:
                thumb_path = tmp_dir / "thumb.jpg"
                await download_file(thumb_url, thumb_path, timeout=20.0)
                if edit:
                    media = InputMediaPhoto(
                        media=FSInputFile(thumb_path), caption=caption, parse_mode=ParseMode.HTML
                    )
                    await target_msg.edit_media(media=media, reply_markup=keyboard)
                    return target_msg
                return await target_msg.answer_photo(
                    photo=FSInputFile(thumb_path), caption=caption, reply_markup=keyboard
                )
    except Exception as e:
        logger.warning("Thumbnail preview fallback failed for %s: %s", vid, e)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    return await target_msg.answer(caption, reply_markup=keyboard)


# ---------------------------------------------------------------------------
# Commands & Direct Slug Fetch
# ---------------------------------------------------------------------------
@router.message(Command("start"))
async def cmd_start(message: Message):
    if not is_admin(message.from_user.id):
        await message.answer("Unauthorized.")
        return
    state = await get_state()
    api_label = f"Local Server ({BOT_API_URL})" if bot_api_mode == "local" else "Telegram Cloud (50 MB)"
    await message.answer(
        "<b>Commands</b>\n"
        "/page &lt;number&gt; — Open a page preview\n"
        "/resume — Continue from last saved slug\n"
        "/slug &lt;slug_id&gt; — Fetch a video directly by slug\n"
        "/queue — Show background queue progress\n"
        "/refresh — Clear 1-hour page cache\n"
        "<i>Or just send a slug ID directly as a message.</i>\n\n"
        f"{format_queue_header()}\n"
        f"Last slug: <code>{esc(state.get('last_video_id') or 'None')}</code>\n"
        f"Bot API: <code>{esc(api_label)}</code>"
    )


@router.message(Command("refresh"))
async def cmd_refresh(message: Message):
    if not is_admin(message.from_user.id):
        return
    count = len(home_page_cache)
    home_page_cache.clear()
    await message.answer(f"🔄 Cleared {count} cached page(s). Next request will fetch fresh data.")


@router.message(Command("queue"))
async def cmd_queue(message: Message):
    if not is_admin(message.from_user.id):
        return
    active = "\n".join(f"• <code>{esc(s)}</code>" for s in sorted(queued_slugs)) or "None"
    await message.answer(
        f"<b>Background Queue</b>\n{format_queue_header()}\n\n<b>Pending / Active:</b>\n{active}"
    )


@router.message(Command("resume"))
async def cmd_resume(message: Message):
    if not is_admin(message.from_user.id):
        return
    user_workflow.pop(message.from_user.id, None)
    state = await get_state()
    last_id = state.get("last_video_id")
    hint = int(state.get("last_page_hint", 1))

    if last_id:
        pos = await find_video_position(last_id, page_hint=hint)
        if pos:
            page, idx, videos, max_page = pos
            await show_item_preview(message, videos[idx], page, idx, len(videos), max_page, edit=False)
            return
        await message.answer(
            f"Last slug <code>{esc(last_id)}</code> not found within ±{MAX_SCAN_PAGES} pages of page {hint}. "
            f"Opening page {hint}."
        )

    try:
        videos, max_page = await fetch_home_page(hint)
    except Exception as e:
        await message.answer(f"Failed to load page {hint}: <code>{esc(e)}</code>")
        return
    if not videos:
        await message.answer(f"No items on page {hint}.")
        return
    await show_item_preview(message, videos[0], hint, 0, len(videos), max_page, edit=False)


@router.message(Command("page"))
async def cmd_page(message: Message, command: CommandObject):
    if not is_admin(message.from_user.id):
        return
    user_workflow.pop(message.from_user.id, None)
    arg = (command.args or "").strip()
    if arg and not arg.isdigit():
        await message.answer("Usage: /page &lt;number&gt; (e.g. <code>/page 1</code>)")
        return
    page = max(1, int(arg)) if arg else 1
    try:
        videos, max_page = await fetch_home_page(page)
    except Exception as e:
        await message.answer(f"Failed to load page {page}: <code>{esc(e)}</code>")
        return
    if not videos:
        await message.answer(f"No items found on page {page}.")
        return
    await show_item_preview(message, videos[0], page, 0, len(videos), max_page, edit=False)


async def handle_direct_slug(message: Message, slug: str) -> None:
    slug = slug.strip()
    if not slug:
        return
    try:
        data = await fetch_api({"action": "video", "id": slug})
    except Exception as e:
        await message.answer(f"Could not fetch slug <code>{esc(slug)}</code>: <code>{esc(e)}</code>")
        return

    if not data.get("ok"):
        await message.answer(f"Slug <code>{esc(slug)}</code> not found.")
        return

    item = {
        "id": data.get("id") or slug,
        "title": data.get("title", "Untitled"),
        "thumbnail": data.get("thumbnail", ""),
        "preview_mp4": data.get("preview_mp4", ""),
        "duration": data.get("duration", "N/A"),
    }
    key = item_key(item)
    item_cache[key] = item
    vid_token(key)
    await show_item_preview(message, item, edit=False, include_nav=False)


@router.message(Command("slug"))
async def cmd_slug(message: Message, command: CommandObject):
    if not is_admin(message.from_user.id):
        return
    user_workflow.pop(message.from_user.id, None)
    slug = (command.args or "").strip()
    if not slug:
        await message.answer("Usage: /slug &lt;slug_id&gt;")
        return
    await handle_direct_slug(message, slug)


# ---------------------------------------------------------------------------
# Callback Handlers
# ---------------------------------------------------------------------------
@router.callback_query(F.data.startswith("nav:"))
async def cb_nav(callback: CallbackQuery):
    if not is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    uid = callback.from_user.id
    if uid in busy_users:
        await callback.answer("Please wait, processing previous click...")
        return

    busy_users.add(uid)
    try:
        await callback.answer()
        _, direction, tok = callback.data.split(":", 2)
        state = await get_state()
        vid = token_to_id.get(tok) or state.get("last_video_id")
        if not vid:
            await callback.message.answer("Reference expired. Use /resume or /page.")
            return

        stepped = await step_from_video_id(vid, direction=direction, page_hint=page_hint_cache.get(vid))
        if not stepped:
            await callback.message.answer(f"Could not locate <code>{esc(vid)}</code> nearby. Use /page.")
            return

        page, idx, videos, max_page = stepped
        await show_item_preview(callback.message, videos[idx], page, idx, len(videos), max_page, edit=True)
    finally:
        busy_users.discard(uid)


@router.callback_query(F.data.startswith("approve:"))
async def cb_approve(callback: CallbackQuery):
    if not is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    uid = callback.from_user.id
    if uid in busy_users:
        await callback.answer("Already processing, please wait...")
        return

    tok = callback.data.split(":", 1)[1]
    vid = token_to_id.get(tok)
    if vid in queued_slugs:
        await callback.answer("Already in upload queue!", show_alert=True)
        return

    busy_users.add(uid)
    try:
        await callback.answer("Censoring thumbnail...")
        item = item_cache.get(vid) if vid else None
        if not item:
            await callback.message.answer("Item expired. Use /resume or /page.")
            return

        thumb_url = item.get("thumbnail", "")
        tmp_dir = make_temp_dir("tg_orig_")
        censored_msg: Message | None = None
        orig_path = tmp_dir / "orig.jpg"
        censored_path = tmp_dir / "censored.jpg"

        try:
            if thumb_url:
                await download_file(thumb_url, orig_path, timeout=20.0)
                was_masked, labels = await asyncio.to_thread(
                    censor_image_file, str(orig_path), str(censored_path)
                )
                status = (
                    f"🖌 Masked ({', '.join(labels)})" if was_masked else "✅ Clean (no mask needed)"
                )
                caption = (
                    f"<b>Censored Thumbnail Preview</b>\n"
                    f"{esc(status)}\n"
                    f"Title: {esc(item.get('title', 'Untitled'))}\n"
                    f"Slug: <code>{esc(vid)}</code>\n\n"
                    "Use this as your <b>custom thumbnail</b>?"
                )
                censored_msg = await callback.message.answer_photo(
                    photo=FSInputFile(censored_path),
                    caption=caption,
                    reply_markup=build_censor_review_keyboard(),
                )
        except Exception as e:
            logger.warning("Auto-censor failed for %s (%s); falling back to manual.", vid, e)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

        if censored_msg:
            user_workflow[uid] = {
                "stage": "awaiting_censor_confirm",
                "item": item,
                "home_id": vid,
                "page_hint": page_hint_cache.get(vid),
                "preview_msg_id": callback.message.message_id,
                "chat_id": callback.message.chat.id,
                "cleanup_msg_ids": [censored_msg.message_id],
                "custom_thumb_file_id": censored_msg.photo[-1].file_id,
                "title_custom": None,
            }
            return

        # Fallback if auto-censor fails
        prompt_msg = await callback.message.answer(
            f"<b>Could not auto-censor thumbnail.</b>\n"
            f"Slug: <code>{esc(vid)}</code>\n\n"
            "📸 <b>Please send the CUSTOM thumbnail photo now (required).</b>",
            reply_markup=build_cancel_keyboard(),
        )
        user_workflow[uid] = {
            "stage": "awaiting_custom_thumb",
            "item": item,
            "home_id": vid,
            "page_hint": page_hint_cache.get(vid),
            "preview_msg_id": callback.message.message_id,
            "chat_id": callback.message.chat.id,
            "cleanup_msg_ids": [prompt_msg.message_id],
            "custom_thumb_file_id": None,
            "title_custom": None,
        }
    finally:
        busy_users.discard(uid)


@router.callback_query(F.data == "censor:use")
async def cb_censor_use(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    if not is_admin(uid):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    wf = user_workflow.get(uid)
    if not wf or wf.get("stage") != "awaiting_censor_confirm":
        await callback.answer("No pending thumbnail.")
        return

    await callback.answer("Using censored thumbnail!")
    await delete_messages_safe(bot, wf["chat_id"], wf["cleanup_msg_ids"])

    title_prompt = await callback.message.answer(
        "✏️ <b>Now send the CUSTOM title text (required).</b>\n"
        f"<i>Original: {esc(wf['item'].get('title', 'Untitled'))}</i>",
        reply_markup=build_cancel_keyboard(),
    )
    wf["stage"] = "awaiting_custom_title"
    wf["cleanup_msg_ids"] = [title_prompt.message_id]


@router.callback_query(F.data == "censor:reject")
async def cb_censor_reject(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    if not is_admin(uid):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    wf = user_workflow.get(uid)
    if not wf or wf.get("stage") != "awaiting_censor_confirm":
        await callback.answer("No pending thumbnail.")
        return

    await callback.answer("Sending original thumbnail...")
    await delete_messages_safe(bot, wf["chat_id"], wf["cleanup_msg_ids"])

    item = wf["item"]
    thumb_url = item.get("thumbnail", "")
    prompt_text = (
        f"<b>Original Thumbnail</b>\n"
        f"Title: {esc(item.get('title', 'Untitled'))}\n"
        f"Slug: <code>{esc(wf['home_id'])}</code>\n\n"
        "📸 <b>Please send your own CUSTOM thumbnail photo now (required).</b>"
    )

    tmp_dir = make_temp_dir("tg_orig_")
    try:
        if thumb_url:
            orig_path = tmp_dir / "orig.jpg"
            await download_file(thumb_url, orig_path, timeout=20.0)
            prompt_msg = await callback.message.answer_photo(
                photo=FSInputFile(orig_path),
                caption=prompt_text,
                reply_markup=build_cancel_keyboard(),
            )
        else:
            prompt_msg = await callback.message.answer(
                prompt_text, reply_markup=build_cancel_keyboard()
            )
    except Exception:
        prompt_msg = await callback.message.answer(
            prompt_text, reply_markup=build_cancel_keyboard()
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    wf["stage"] = "awaiting_custom_thumb"
    wf["custom_thumb_file_id"] = None
    wf["cleanup_msg_ids"] = [prompt_msg.message_id]


@router.callback_query(F.data == "wf_cancel")
async def cb_wf_cancel(callback: CallbackQuery, bot: Bot):
    if not is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    await callback.answer("Cancelled.")

    uid = callback.from_user.id
    wf = user_workflow.pop(uid, None)
    if wf:
        await delete_messages_safe(bot, wf["chat_id"], wf["cleanup_msg_ids"])
        return
    try:
        await callback.message.edit_caption(caption="❌ Cancelled.")
    except TelegramAPIError:
        pass


# ---------------------------------------------------------------------------
# Workflow Inputs: Custom Thumbnail (required) & Custom Title (required)
# ---------------------------------------------------------------------------
@router.message(F.photo)
async def handle_photo_input(message: Message, bot: Bot):
    uid = message.from_user.id
    if not is_admin(uid):
        return
    wf = user_workflow.get(uid)
    if not wf or wf.get("stage") != "awaiting_custom_thumb":
        return

    wf["custom_thumb_file_id"] = message.photo[-1].file_id
    await delete_messages_safe(bot, wf["chat_id"], wf["cleanup_msg_ids"] + [message.message_id])

    title_prompt = await message.answer(
        "✏️ <b>Now send the CUSTOM title text (required).</b>\n"
        f"<i>Original: {esc(wf['item'].get('title', 'Untitled'))}</i>",
        reply_markup=build_cancel_keyboard(),
    )
    wf["stage"] = "awaiting_custom_title"
    wf["cleanup_msg_ids"] = [title_prompt.message_id]


@router.message(F.text & ~F.text.startswith("/"))
async def handle_text_input(message: Message, bot: Bot):
    uid = message.from_user.id
    if not is_admin(uid):
        return
    text = (message.text or "").strip()
    if not text:
        return

    wf = user_workflow.get(uid)
    if wf:
        if wf.get("stage") == "awaiting_censor_confirm":
            warn = await message.answer("Please tap <b>Use Censored</b> or <b>No, Send Original</b>.")
            wf["cleanup_msg_ids"].extend([message.message_id, warn.message_id])
            return

        if wf.get("stage") == "awaiting_custom_thumb":
            warn = await message.answer("📸 Please send a <b>photo</b> for the custom thumbnail (required).")
            wf["cleanup_msg_ids"].extend([message.message_id, warn.message_id])
            return

        if wf.get("stage") == "awaiting_custom_title":
            wf["title_custom"] = text
            user_workflow.pop(uid, None)
            chat_id = wf["chat_id"]
            home_id = wf["home_id"]
            page_hint = wf["page_hint"]

            await delete_messages_safe(
                bot,
                chat_id,
                wf["cleanup_msg_ids"] + [message.message_id, wf["preview_msg_id"]],
            )

            queued_slugs.add(home_id)
            queue_stats["total"] += 1
            pos_num = job_queue.qsize() + 1

            status_msg = await bot.send_message(
                chat_id=chat_id,
                text=(
                    f"📥 <b>Queued (#{pos_num}):</b> {esc(text)}\n"
                    f"<code>[{make_bar(0)}] 0%</code> — Waiting in queue...\n"
                    f"{format_queue_header()}"
                ),
            )
            wf["status_msg_id"] = status_msg.message_id
            await job_queue.put(wf)

            if page_hint is not None:
                await update_state(video_id=home_id, page_hint=page_hint)
                stepped = await step_from_video_id(home_id, direction="next", page_hint=page_hint)
                if stepped:
                    page, idx, videos, max_page = stepped
                    await show_item_preview(
                        message, videos[idx], page, idx, len(videos), max_page, edit=False
                    )
                    return

            await bot.send_message(
                chat_id=chat_id,
                text="Queued in background! Use /page, /resume, or send another slug.",
            )
            return

    await handle_direct_slug(message, text)


# ---------------------------------------------------------------------------
# Background Queue Worker with Live Progress Bar
# ---------------------------------------------------------------------------
async def process_job(bot: Bot, wf: dict[str, Any]) -> None:
    item = wf["item"]
    home_id = wf["home_id"]
    chat_id = wf["chat_id"]
    status_msg_id = wf["status_msg_id"]
    custom_thumb_file_id = wf["custom_thumb_file_id"]
    title_custom = wf["title_custom"]

    last_edit_time = 0.0

    async def set_progress(percent: int, step_text: str, force: bool = False) -> None:
        nonlocal last_edit_time
        now = time.monotonic()
        if not force and (now - last_edit_time) < 1.5:
            return
        last_edit_time = now
        text = (
            f"⚙️ <b>{esc(title_custom)}</b>\n"
            f"<code>[{make_bar(percent)}] {percent:3d}%</code> — {esc(step_text)}\n"
            f"{format_queue_header()}"
        )
        try:
            await bot.edit_message_text(chat_id=chat_id, message_id=status_msg_id, text=text)
        except TelegramAPIError:
            pass

    await set_progress(5, "Fetching video API...", force=True)

    detail: dict[str, Any] | None = None
    attempts: list[str] = []
    for cid in candidate_ids(item):
        try:
            data = await fetch_api({"action": "video", "id": cid})
            if data.get("ok"):
                detail = data
                break
            attempts.append(f"{cid} -> ok=false")
        except httpx.HTTPStatusError as e:
            attempts.append(f"{cid} -> HTTP {e.response.status_code}")
        except Exception as e:
            attempts.append(f"{cid} -> {type(e).__name__}")

    if not detail or not detail.get("mp4"):
        raise RuntimeError(f"Video API lookup failed: {', '.join(attempts) or 'no mp4'}")

    mp4_url = detail["mp4"]
    orig_thumb_url = detail.get("thumbnail") or item.get("thumbnail", "")
    slug = str(detail.get("id") or home_id)
    orig_title = detail.get("title") or item.get("title", "Untitled")
    duration = detail.get("duration") or item.get("duration", "N/A")

    tmp_dir = make_temp_dir("tg_pub_")
    try:
        orig_thumb_path: Path | None = None
        if orig_thumb_url:
            try:
                p = tmp_dir / "orig_thumb.jpg"
                await download_file(orig_thumb_url, p, timeout=30.0)
                orig_thumb_path = p
            except Exception as e:
                logger.warning("Original thumbnail download failed for %s: %s", slug, e)

        async def dl_progress(downloaded: int, total: int) -> None:
            if total > 0:
                pct = 15 + int(50 * (downloaded / total))
                await set_progress(
                    pct,
                    f"Downloading {downloaded / (1024 * 1024):.1f}/{total / (1024 * 1024):.1f} MB",
                )
            else:
                await set_progress(35, f"Downloading {downloaded / (1024 * 1024):.1f} MB")

        try:
            video_path, was_trimmed = await download_and_trim(
                mp4_url,
                tmp_dir,
                TRIM_LAST_SECONDS,
                dl_progress=dl_progress,
                stage_cb=lambda pct, txt: set_progress(pct, txt, force=True),
            )
            video_input: FSInputFile | str = FSInputFile(video_path)
            size_mb = video_path.stat().st_size / (1024 * 1024)
            logger.info("Final video ready: %.2f MB (trimmed=%s)", size_mb, was_trimmed)
        except Exception as e:
            logger.warning("Video download failed (%s); falling back to URL.", e)
            video_input = mp4_url

        if not DB_CHANNEL_ID:
            raise RuntimeError("No DB_CHANNEL_ID configured in environment/.env")

        await set_progress(82, "Uploading thumbnails to channel...", force=True)

        unique_id = await generate_unique_id(7)
        seq_id = await next_seq_id()

        channel_caption = (
            f"<b>{esc(title_custom)}</b>\n"
            f"ID: <code>{seq_id}</code> | Ref: <code>{unique_id}</code>\n"
            f"Duration: {esc(duration)}"
        )

        sent_main_thumb_id = None
        if orig_thumb_path:
            sent_main_thumb = await bot.send_photo(
                chat_id=DB_CHANNEL_ID,
                photo=FSInputFile(orig_thumb_path),
                caption=f"MAIN THUMB | {unique_id}",
            )
            sent_main_thumb_id = sent_main_thumb.message_id

        sent_custom_thumb = await bot.send_photo(
            chat_id=DB_CHANNEL_ID,
            photo=custom_thumb_file_id,
            caption=f"CUSTOM THUMB | {unique_id}",
        )

        await set_progress(90, "Uploading video to channel...", force=True)

        video_kwargs: dict[str, Any] = {
            "chat_id": DB_CHANNEL_ID,
            "video": video_input,
            "caption": channel_caption,
            "supports_streaming": True,
        }
        if orig_thumb_path:
            video_kwargs["thumbnail"] = FSInputFile(orig_thumb_path)

        sent_video = await bot.send_video(**video_kwargs)

        await save_video_record(
            {
                "id": seq_id,
                "unique_id": unique_id,
                "slug": slug,
                "channel_id": DB_CHANNEL_ID,
                "channel_main_thumb_msg_id": sent_main_thumb_id,
                "channel_custom_thumb_msg_id": sent_custom_thumb.message_id,
                "channel_video_msg_id": sent_video.message_id,
                "duration": duration,
                "title": orig_title,
                "title_custom": title_custom,
            }
        )

        queue_stats["done"] += 1
        queued_slugs.discard(home_id)
        try:
            await bot.edit_message_text(
                chat_id=chat_id,
                message_id=status_msg_id,
                text=(
                    f"✅ <b>Saved #{seq_id}</b> (<code>{unique_id}</code>) — {esc(title_custom)}\n"
                    f"<code>[{make_bar(100)}] 100%</code> — Done!\n"
                    f"{format_queue_header()}"
                ),
            )
        except TelegramAPIError:
            pass
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def queue_worker(bot: Bot) -> None:
    logger.info("Background queue worker started.")
    while True:
        wf = await job_queue.get()
        home_id = wf.get("home_id", "unknown")
        try:
            await process_job(bot, wf)
        except TelegramForbiddenError:
            queue_stats["failed"] += 1
            queued_slugs.discard(home_id)
            try:
                await bot.edit_message_text(
                    chat_id=wf["chat_id"],
                    message_id=wf["status_msg_id"],
                    text=f"❌ Failed ({esc(home_id)}): Bot lacks permission in channel <code>{DB_CHANNEL_ID}</code>.",
                )
            except TelegramAPIError:
                pass
        except Exception as e:
            logger.exception("Queue job failed for %s", home_id)
            queue_stats["failed"] += 1
            queued_slugs.discard(home_id)
            try:
                await bot.edit_message_text(
                    chat_id=wf["chat_id"],
                    message_id=wf["status_msg_id"],
                    text=(
                        f"❌ <b>Failed:</b> {esc(wf.get('title_custom') or home_id)}\n"
                        f"<code>{esc(e)}</code>\n"
                        f"{format_queue_header()}"
                    ),
                )
            except TelegramAPIError:
                pass
        finally:
            job_queue.task_done()


@router.error()
async def global_error_handler(event: ErrorEvent):
    logger.exception("Unhandled exception: %s", event.exception)
    if event.update.callback_query:
        try:
            await event.update.callback_query.answer("An internal error occurred.", show_alert=True)
        except TelegramAPIError:
            pass


# ---------------------------------------------------------------------------
# Bot Init (Primary Local Server -> Official Cloud Fallback)
# ---------------------------------------------------------------------------
async def create_bot_with_fallback() -> Bot:
    global bot_api_mode

    if BOT_API_URL:
        local_bot = None
        try:
            api_server = TelegramAPIServer.from_base(BOT_API_URL, is_local=BOT_API_IS_LOCAL)
            local_session = CompatAiohttpSession(api=api_server, timeout=BOT_API_TIMEOUT)
            local_bot = Bot(
                token=BOT_TOKEN,
                session=local_session,
                default=DefaultBotProperties(parse_mode=ParseMode.HTML),
            )
            me = await local_bot.get_me()
            bot_api_mode = "local"
            logger.info(
                "Using Local Bot API server: %s (@%s, is_local=%s, timeout=%ss)",
                BOT_API_URL,
                me.username,
                BOT_API_IS_LOCAL,
                BOT_API_TIMEOUT,
            )
            return local_bot
        except Exception as e:
            logger.warning(
                "Local Bot API server %s failed (%s). Falling back to official Telegram Cloud API.",
                BOT_API_URL,
                e,
            )
            if local_bot is not None:
                try:
                    await local_bot.session.close()
                except Exception:
                    pass

    bot_api_mode = "cloud"
    cloud_session = CompatAiohttpSession(timeout=BOT_API_TIMEOUT)
    cloud_bot = Bot(
        token=BOT_TOKEN,
        session=cloud_session,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    logger.info("Using official Telegram Cloud Bot API (50 MB upload limit).")
    return cloud_bot


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------
async def main():
    if not BOT_TOKEN:
        logger.error("Missing BOT_TOKEN in environment/.env")
        return
    if not API_BASE_URL:
        logger.error("Missing API_BASE_URL in environment/.env")
        return

    cleanup_old_temp_dirs()
    await init_mongo()
    bot = await create_bot_with_fallback()
    dp = Dispatcher()
    dp.include_router(router)
    worker_task = asyncio.create_task(queue_worker(bot))

    logger.info(
        "Bot starting (api=%s, admins=%s, channel=%s, cache_ttl=%ss, temp_dir=%s)...",
        bot_api_mode,
        sorted(ADMIN_IDS),
        DB_CHANNEL_ID,
        PAGE_CACHE_TTL,
        TEMP_BASE_DIR,
    )

    try:
        await dp.start_polling(bot)
    finally:
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass
        await bot.session.close()
        if mongo_client is not None:
            mongo_client.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot stopped by user.")
