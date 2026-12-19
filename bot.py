import asyncio
import hashlib
import html
import json
import logging
import os
import re
import secrets
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus, unquote

import httpx
from aiohttp import web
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
    Message,
)
from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase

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

# Primary Local Bot API Server (falls back to official Telegram Cloud API if unavailable)
BOT_API_URL = os.getenv("BOT_API_URL", "").strip().rstrip("/")
BOT_API_IS_LOCAL = os.getenv("BOT_API_IS_LOCAL", "false").lower() == "true"
BOT_API_TIMEOUT = int(os.getenv("BOT_API_TIMEOUT", "600"))

TRIM_LAST_SECONDS = float(os.getenv("TRIM_LAST_SECONDS", "4"))
MAX_SCAN_PAGES = int(os.getenv("MAX_SCAN_PAGES", "5"))
PORT = int(os.getenv("PORT", "10000"))

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("video_approval_bot")

router = Router()

# MongoDB handles (initialized in main)
mongo_client: AsyncIOMotorClient | None = None
db: AsyncIOMotorDatabase | None = None
bot_api_mode: str = "cloud"

# In-memory caches
token_to_id: dict[str, str] = {}
item_cache: dict[str, dict[str, Any]] = {}
page_hint_cache: dict[str, int] = {}
pending_cache: dict[str, dict[str, Any]] = {}

# Anti-double-click locks
busy_users: set[int] = set()
busy_approves: set[str] = set()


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
        safe_user = quote_plus(unquote(user))
        safe_pwd = quote_plus(unquote(pwd))
        return f"{scheme}://{safe_user}:{safe_pwd}@{host_part}"

    return f"{scheme}://{quote_plus(unquote(userinfo))}@{host_part}"


async def init_mongo() -> None:
    global mongo_client, db
    if not MONGO_URI:
        raise ValueError("Missing MONGO_URI in environment/.env")
    safe_uri = normalize_mongo_uri(MONGO_URI)
    mongo_client = AsyncIOMotorClient(safe_uri, serverSelectionTimeoutMS=10000)
    await mongo_client.admin.command("ping")
    db = mongo_client[MONGO_DB_NAME]
    await db["videos"].create_index("id", unique=True)
    logger.info("Connected to MongoDB database: %s", MONGO_DB_NAME)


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
        await db["state"].update_one(
            {"_id": "bot_state"},
            {"$set": updates},
            upsert=True,
        )


async def is_video_saved(video_id: str) -> bool:
    doc = await db["videos"].find_one({"id": str(video_id)}, {"_id": 1})
    return doc is not None


async def save_video_record(record: dict[str, Any]) -> None:
    await db["videos"].update_one(
        {"id": record["id"]},
        {"$set": record},
        upsert=True,
    )


# ---------------------------------------------------------------------------
# General Helpers
# ---------------------------------------------------------------------------
def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


def esc(value: Any) -> str:
    return html.escape(str(value if value is not None else ""))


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

    add(item.get("slug"))
    add(item.get("id"))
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


# ---------------------------------------------------------------------------
# API & ID-Based Navigation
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


async def fetch_home_page(page: int) -> tuple[list[dict[str, Any]], int]:
    data = await fetch_api({"action": "home", "page": page})
    videos = data.get("videos", []) or []
    max_page = int(data.get("max_page", 1) or 1)
    for item in videos:
        key = item_key(item)
        if key:
            item_cache[key] = item
            page_hint_cache[key] = page
            vid_token(key)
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
# Media Download & Trim (with fallback)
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


async def download_file(url: str, dest: Path, timeout: float = 300.0) -> None:
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
        async with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with dest.open("wb") as f:
                async for chunk in resp.aiter_bytes(chunk_size=1024 * 256):
                    f.write(chunk)


async def download_and_trim(
    url: str,
    tmp_dir: Path,
    trim_seconds: float = TRIM_LAST_SECONDS,
) -> tuple[Path, bool]:
    input_path = tmp_dir / "input.mp4"
    output_path = tmp_dir / "trimmed.mp4"

    logger.info("Downloading video: %s", url)
    await download_file(url, input_path)

    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        logger.warning("ffmpeg/ffprobe not found; sending untrimmed video.")
        return input_path, False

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
            return output_path, True

        logger.warning("Stream copy failed (%s); re-encoding.", err.strip()[:200])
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
            return output_path, True

        logger.warning("Re-encode failed (%s); sending original.", err.strip()[:200])
        return input_path, False
    except Exception as e:
        logger.warning("Trim failed (%s); sending original.", e)
        return input_path, False


# ---------------------------------------------------------------------------
# Telegram UI Helpers
# ---------------------------------------------------------------------------
async def safe_edit_caption(
    message: Message,
    caption: str,
    reply_markup: InlineKeyboardMarkup | None = None,
) -> None:
    try:
        await message.edit_caption(caption=caption, reply_markup=reply_markup)
    except TelegramBadRequest as e:
        if "message is not modified" in str(e).lower():
            return
        await message.answer(caption, reply_markup=reply_markup)


def build_nav_keyboard(video_id: str) -> InlineKeyboardMarkup:
    tok = vid_token(video_id)
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="⬅️ Previous", callback_data=f"nav:prev:{tok}"),
                InlineKeyboardButton(text="Next ➡️", callback_data=f"nav:next:{tok}"),
            ],
            [
                InlineKeyboardButton(text="✅ Confirm", callback_data=f"confirm:{tok}"),
            ],
        ]
    )


async def show_item_preview(
    message: Message,
    item: dict[str, Any],
    page: int,
    idx: int,
    total: int,
    max_page: int,
    edit: bool = False,
) -> None:
    vid = item_key(item)
    await update_state(video_id=vid, page_hint=page)

    already_sent = "\n⚠️ <b>Already saved in MongoDB</b>" if await is_video_saved(vid) else ""
    caption = (
        f"<b>{esc(item.get('title', 'Untitled'))}</b>{already_sent}\n"
        f"ID: <code>{esc(vid)}</code>\n"
        f"Duration: {esc(item.get('duration', 'N/A'))}\n"
        f"Page {page}/{max_page} • Position {idx + 1}/{total}"
    )
    keyboard = build_nav_keyboard(vid)
    thumb_url = item.get("thumbnail", "")

    try:
        if edit:
            media = InputMediaPhoto(media=thumb_url, caption=caption, parse_mode=ParseMode.HTML)
            await message.edit_media(media=media, reply_markup=keyboard)
        else:
            await message.answer_photo(photo=thumb_url, caption=caption, reply_markup=keyboard)
    except TelegramBadRequest as e:
        if "message is not modified" in str(e).lower():
            return
        tmp_dir = Path(tempfile.mkdtemp(prefix="tg_prev_"))
        try:
            thumb_path = tmp_dir / "thumb.jpg"
            await download_file(thumb_url, thumb_path, timeout=20.0)
            if edit:
                media = InputMediaPhoto(
                    media=FSInputFile(thumb_path), caption=caption, parse_mode=ParseMode.HTML
                )
                await message.edit_media(media=media, reply_markup=keyboard)
            else:
                await message.answer_photo(
                    photo=FSInputFile(thumb_path), caption=caption, reply_markup=keyboard
                )
        except Exception as dl_err:
            logger.warning("Local thumbnail fallback failed (%s).", dl_err)
            await message.answer(
                f"{caption}\n\n<i>(Thumbnail unavailable)</i>",
                reply_markup=keyboard,
            )
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# Bot Commands
# ---------------------------------------------------------------------------
@router.message(Command("start"))
async def cmd_start(message: Message):
    if not is_admin(message.from_user.id):
        await message.answer("Unauthorized.")
        return
    state = await get_state()
    api_label = f"Local Server ({BOT_API_URL})" if bot_api_mode == "local" else "Telegram Cloud (50 MB limit)"
    await message.answer(
        "<b>Commands</b>\n"
        "/page &lt;number&gt; — Open a specific page\n"
        "/resume — Resume from last saved video ID\n"
        f"Last video ID: <code>{esc(state.get('last_video_id') or 'None')}</code>\n"
        f"Page hint: {state.get('last_page_hint', 1)}\n"
        f"Bot API: <code>{esc(api_label)}</code>"
    )


@router.message(Command("resume"))
async def cmd_resume(message: Message):
    if not is_admin(message.from_user.id):
        return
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
            f"Last video ID <code>{esc(last_id)}</code> not found within ±{MAX_SCAN_PAGES} pages of page {hint}. "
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
            await callback.message.answer("Video reference expired. Use /resume or /page.")
            return

        stepped = await step_from_video_id(vid, direction=direction, page_hint=page_hint_cache.get(vid))
        if not stepped:
            await callback.message.answer(
                f"Could not find video ID <code>{esc(vid)}</code> nearby. Use /page to reload."
            )
            return

        page, idx, videos, max_page = stepped
        await show_item_preview(callback.message, videos[idx], page, idx, len(videos), max_page, edit=True)
    finally:
        busy_users.discard(uid)


@router.callback_query(F.data.startswith("confirm:"))
async def cb_confirm(callback: CallbackQuery):
    if not is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    uid = callback.from_user.id
    if uid in busy_users:
        await callback.answer("Already fetching a video, please wait...", show_alert=False)
        return

    busy_users.add(uid)
    try:
        await callback.answer("Fetching & preparing video...")
        tok = callback.data.split(":", 1)[1]
        vid = token_to_id.get(tok)
        item = item_cache.get(vid) if vid else None
        if not item:
            await callback.message.answer("Item expired. Use /resume or /page.")
            return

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

        if not detail:
            await callback.message.answer(
                "<b>Could not fetch video details.</b>\n"
                f"Attempts:\n<code>{esc(chr(10).join(attempts))}</code>"
            )
            return

        mp4_url = detail.get("mp4", "")
        thumb_url = detail.get("thumbnail", "") or item.get("thumbnail", "")
        if not mp4_url:
            await callback.message.answer("Video API returned no MP4 URL.")
            return

        tmp_dir = Path(tempfile.mkdtemp(prefix="tg_vid_"))
        thumb_msg = None
        video_msg = None
        token_key = secrets.token_hex(4)

        try:
            try:
                video_path, was_trimmed = await download_and_trim(mp4_url, tmp_dir, TRIM_LAST_SECONDS)
                size_mb = video_path.stat().st_size / (1024 * 1024)
                logger.info("Prepared video size: %.2f MB (trimmed=%s)", size_mb, was_trimmed)
                video_to_send: FSInputFile | str = FSInputFile(video_path)
                trim_note = (
                    f" (last {int(TRIM_LAST_SECONDS)}s trimmed, {size_mb:.1f} MB)"
                    if was_trimmed
                    else f" (untrimmed, {size_mb:.1f} MB)"
                )
            except Exception as e:
                logger.warning("Download failed for %s (%s); falling back to URL.", detail.get("id"), e)
                video_to_send = mp4_url
                trim_note = " (direct URL)"

            approve_kb = InlineKeyboardMarkup(
                inline_keyboard=[
                    [
                        InlineKeyboardButton(
                            text="🚀 Approve & Send to Channel",
                            callback_data=f"approve:{token_key}",
                        ),
                        InlineKeyboardButton(
                            text="❌ Cancel",
                            callback_data=f"cancel:{token_key}",
                        ),
                    ]
                ]
            )
            caption = (
                f"<b>{esc(detail.get('title', 'Untitled'))}</b>\n"
                f"Duration: {esc(detail.get('duration', 'N/A'))}{trim_note}"
            )

            if thumb_url:
                try:
                    thumb_path = tmp_dir / "thumb.jpg"
                    await download_file(thumb_url, thumb_path, timeout=20.0)
                    thumb_msg = await callback.message.answer_photo(
                        photo=FSInputFile(thumb_path), caption=caption
                    )
                except Exception as e:
                    logger.warning("Thumbnail upload failed for %s (%s); continuing.", detail.get("id"), e)

            try:
                video_msg = await callback.message.answer_video(
                    video=video_to_send,
                    caption=caption,
                    reply_markup=approve_kb,
                )
            except TelegramAPIError as e:
                logger.error("Telegram failed to send video for id=%s: %s", detail.get("id"), e)
                await callback.message.answer(f"Failed to send video:\n<code>{esc(e)}</code>")
                return
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

        state = await get_state()
        detail["_thumb_file_id"] = thumb_msg.photo[-1].file_id if thumb_msg else None
        detail["_video_file_id"] = video_msg.video.file_id
        detail["_home_id"] = vid
        detail["_page_hint"] = page_hint_cache.get(vid, state.get("last_page_hint", 1))
        pending_cache[token_key] = detail
    finally:
        busy_users.discard(uid)


@router.callback_query(F.data.startswith("approve:"))
async def cb_approve(callback: CallbackQuery, bot: Bot):
    if not is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return

    token_key = callback.data.split(":", 1)[1]
    if token_key in busy_approves:
        await callback.answer("Already posting this video...")
        return

    busy_approves.add(token_key)
    try:
        await callback.answer()
        detail = pending_cache.get(token_key)
        if not detail:
            await safe_edit_caption(callback.message, "Pending item not found or expired.")
            return

        if not DB_CHANNEL_ID:
            await callback.message.answer("No DB_CHANNEL_ID configured in environment/.env.")
            return

        caption = (
            f"<b>{esc(detail.get('title', 'Untitled'))}</b>\n"
            f"Duration: {esc(detail.get('duration', 'N/A'))}"
        )
        try:
            sent_thumb_id = None
            if detail.get("_thumb_file_id"):
                sent_thumb = await bot.send_photo(
                    chat_id=DB_CHANNEL_ID, photo=detail["_thumb_file_id"], caption=caption
                )
                sent_thumb_id = sent_thumb.message_id

            sent_video = await bot.send_video(
                chat_id=DB_CHANNEL_ID, video=detail["_video_file_id"], caption=caption
            )
        except TelegramForbiddenError:
            await callback.message.answer(
                f"Bot cannot post to channel <code>{DB_CHANNEL_ID}</code>. Add it as an admin with post permission."
            )
            return
        except TelegramAPIError as e:
            logger.exception("Failed posting to channel %s", DB_CHANNEL_ID)
            await callback.message.answer(f"Channel post error: <code>{esc(e)}</code>")
            return

        pending_cache.pop(token_key, None)

        await save_video_record(
            {
                "id": str(detail.get("id")),
                "title": detail.get("title"),
                "duration": detail.get("duration"),
                "channel_id": DB_CHANNEL_ID,
                "channel_thumb_msg_id": sent_thumb_id,
                "channel_video_msg_id": sent_video.message_id,
            }
        )

        home_id = detail.get("_home_id") or detail.get("id")
        page_hint = detail.get("_page_hint", 1)
        await update_state(video_id=home_id, page_hint=page_hint)

        await safe_edit_caption(
            callback.message,
            f"✅ Approved and posted to channel.\nSaved ID: <code>{esc(detail.get('id'))}</code>",
        )

        stepped = await step_from_video_id(home_id, direction="next", page_hint=page_hint)
        if stepped:
            page, idx, videos, max_page = stepped
            await show_item_preview(
                callback.message, videos[idx], page, idx, len(videos), max_page, edit=False
            )
        else:
            await callback.message.answer(
                f"Posted! Couldn't locate <code>{esc(home_id)}</code> to auto-advance. Use /resume or /page."
            )
    finally:
        busy_approves.discard(token_key)


@router.callback_query(F.data.startswith("cancel"))
async def cb_cancel(callback: CallbackQuery):
    if not is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    await callback.answer()

    detail = None
    if ":" in callback.data:
        token_key = callback.data.split(":", 1)[1]
        detail = pending_cache.pop(token_key, None)

    await safe_edit_caption(callback.message, "❌ Cancelled.")

    state = await get_state()
    home_id = (detail or {}).get("_home_id") or state.get("last_video_id")
    page_hint = (detail or {}).get("_page_hint") or state.get("last_page_hint", 1)

    if home_id:
        pos = await find_video_position(home_id, page_hint=page_hint)
        if pos:
            page, idx, videos, max_page = pos
            await show_item_preview(
                callback.message, videos[idx], page, idx, len(videos), max_page, edit=False
            )
            return

    await callback.message.answer("Use /resume or /page to continue.")


@router.error()
async def global_error_handler(event: ErrorEvent):
    logger.exception("Unhandled exception: %s", event.exception)
    if event.update.callback_query:
        try:
            await event.update.callback_query.answer("An internal error occurred.", show_alert=True)
        except TelegramAPIError:
            pass


# ---------------------------------------------------------------------------
# Health HTTP Server (for Render)
# ---------------------------------------------------------------------------
async def handle_health(_request: web.Request) -> web.Response:
    mongo_status = "disconnected"
    status_code = 503
    if mongo_client is not None:
        try:
            await mongo_client.admin.command("ping")
            mongo_status = "connected"
            status_code = 200
        except Exception as e:
            logger.warning("Health check MongoDB ping failed: %s", e)
            mongo_status = "error"

    return web.json_response(
        {
            "status": "ok" if status_code == 200 else "degraded",
            "mongo": mongo_status,
            "bot_api": bot_api_mode,
        },
        status=status_code,
    )


async def start_http_server() -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=PORT)
    await site.start()
    logger.info("Health server listening on 0.0.0.0:%s (/health)", PORT)
    return runner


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

    await init_mongo()
    http_runner = await start_http_server()

    bot = await create_bot_with_fallback()
    dp = Dispatcher()
    dp.include_router(router)
    logger.info(
        "Bot starting (api=%s, admins=%s, channel=%s)...",
        bot_api_mode,
        sorted(ADMIN_IDS),
        DB_CHANNEL_ID,
    )

    try:
        await dp.start_polling(bot)
    finally:
        await bot.session.close()
        await http_runner.cleanup()
        if mongo_client is not None:
            mongo_client.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot stopped by user.")
