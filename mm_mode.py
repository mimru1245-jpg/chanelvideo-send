"""MM environment: the current app.py work, isolated in its own file.

Activated from root app.py with /mm. Handlers here only run while the
admin's active environment is 'mm' (see state.py), so they never
conflict with custom_mode.py. This is the original app bot behavior.
"""
import asyncio
import hashlib
import logging
import secrets
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from aiogram import Bot, F, Router
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError, TelegramForbiddenError
from aiogram.filters import Command, CommandObject
from aiogram.types import (
    CallbackQuery,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
)

import config
import db
import state
from censor import censor_image_file
from watermark import is_enabled as watermark_enabled
from watermark import render_watermark
from utils import (
    candidate_ids,
    delete_messages_safe,
    download_and_trim,
    download_file,
    esc,
    make_bar,
    make_temp_dir,
)

logger = logging.getLogger("mm_mode")
router = Router(name="mm_mode")

token_to_id: dict[str, str] = {}
item_cache: dict[str, dict[str, Any]] = {}
page_hint_cache: dict[str, int] = {}
home_page_cache: dict[int, tuple[float, list[dict[str, Any]], int]] = {}
user_workflow: dict[int, dict[str, Any]] = {}
busy_users: set[int] = set()

job_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
queued_slugs: set[str] = set()
queue_stats: dict[str, int] = {"done": 0, "failed": 0, "total": 0}
# Preview approvals waiting in process_job: token -> (event, result)
pending_previews: dict[str, tuple[asyncio.Event, dict[str, Any]]] = {}


def clear_workflow(user_id: int) -> None:
    user_workflow.pop(user_id, None)


def queue_header() -> str:
    return (
        f"Queue: <b>{queue_stats['done']} done</b> • "
        f"<b>{len(queued_slugs)} pending</b> • "
        f"<b>{queue_stats['failed']} failed</b>"
    )


def vid_token(video_id: str) -> str:
    tok = hashlib.md5(video_id.encode()).hexdigest()[:10]
    token_to_id[tok] = video_id
    return tok


def item_key(item: dict[str, Any]) -> str:
    return str(item.get("id") or item.get("slug") or "")


async def activate(message: Message, user_id: int | None = None) -> None:
    """Called by root /mm command."""
    uid = user_id or message.from_user.id
    state.set_mode(uid, "mm")
    clear_workflow(uid)
    saved = await db.get_state()
    await message.answer(
        "🌐 <b>MM environment ON</b>\n"
        "/page &lt;number&gt; — page preview\n"
        "/resume — last slug theke continue\n"
        "/slug &lt;slug_id&gt; — direct fetch (or slug text pathao)\n"
        "/queue — background queue\n"
        "/refresh — page cache clear\n"
        "/custom — custom album environment\n\n"
        f"{queue_header()}\n"
        f"Last slug: <code>{esc(saved.get('last_video_id') or 'None')}</code>"
    )


def _guard(message: Message) -> bool:
    return state.is_admin(message.from_user.id) and state.get_mode(message.from_user.id) == "mm"


async def _need_mm(message: Message) -> None:
    if state.is_admin(message.from_user.id):
        await message.answer("Age <b>/mm</b> command diye MM environment ON koro.")


# ---------------------------------------------------------------------------
# API fetching + navigation
# ---------------------------------------------------------------------------
async def fetch_api(params: dict[str, Any]) -> dict[str, Any]:
    import httpx

    if not config.API_BASE_URL:
        raise ValueError("Missing API_BASE_URL in environment/.env")
    async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
        resp = await client.get(config.API_BASE_URL, params=params)
        resp.raise_for_status()
        data = resp.json()
    if not isinstance(data, dict):
        raise ValueError("Unexpected API response format (expected JSON object)")
    return data


async def fetch_home_page(page: int, force_refresh: bool = False):
    now = time.monotonic()
    cached = home_page_cache.get(page)
    if not force_refresh and cached and now < cached[0]:
        return cached[1], cached[2]
    data = await fetch_api({"action": "home", "page": page})
    videos = data.get("videos", []) or []
    max_page = int(data.get("max_page", 1) or 1)
    for item in videos:
        key = item_key(item)
        if key:
            item_cache[key] = item
            page_hint_cache[key] = page
            vid_token(key)
    home_page_cache[page] = (now + config.PAGE_CACHE_TTL, videos, max_page)
    return videos, max_page


async def find_video_position(target_id: str, page_hint: int | None = None):
    saved = await db.get_state()
    hint = max(1, page_hint or page_hint_cache.get(target_id) or saved.get("last_page_hint", 1))
    order = [hint]
    for offset in range(1, config.MAX_SCAN_PAGES + 1):
        order += [hint + offset, hint - offset]
    order.append(1)
    seen: set[int] = set()
    for page in order:
        if page in seen or page < 1:
            continue
        seen.add(page)
        try:
            videos, max_page = await fetch_home_page(page)
        except Exception as e:
            logger.warning("Scan failed page %s for %s: %s", page, target_id, e)
            continue
        for idx, item in enumerate(videos):
            if item_key(item) == target_id:
                return page, idx, videos, max_page
    return None


async def step_from_video_id(target_id: str, direction: str, page_hint: int | None = None):
    pos = await find_video_position(target_id, page_hint)
    if not pos:
        return None
    page, idx, videos, max_page = pos
    if direction == "next":
        if idx + 1 < len(videos):
            return page, idx + 1, videos, max_page
        if page + 1 <= max_page:
            nxt, nxt_max = await fetch_home_page(page + 1)
            if nxt:
                return page + 1, 0, nxt, nxt_max
        return page, idx, videos, max_page
    if idx > 0:
        return page, idx - 1, videos, max_page
    if page > 1:
        prev, prev_max = await fetch_home_page(page - 1)
        if prev:
            return page - 1, len(prev) - 1, prev, prev_max
    return page, 0, videos, max_page


# ---------------------------------------------------------------------------
# Preview UI
# ---------------------------------------------------------------------------
def nav_keyboard(video_id: str, include_nav: bool = True) -> InlineKeyboardMarkup:
    tok = vid_token(video_id)
    rows = []
    if include_nav:
        rows.append([
            InlineKeyboardButton(text="⬅️ Previous", callback_data=f"api_nav:prev:{tok}"),
            InlineKeyboardButton(text="Next ➡️", callback_data=f"api_nav:next:{tok}"),
        ])
    rows.append([InlineKeyboardButton(text="✅ Approve", callback_data=f"api_approve:{tok}")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def cancel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="❌ Cancel", callback_data="api_cancel")
    ]])


def censor_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Use Censored", callback_data="api_censor:use"),
            InlineKeyboardButton(text="📥 Send Original", callback_data="api_censor:reject"),
        ],
        [InlineKeyboardButton(text="🚫 Cancel", callback_data="api_cancel")],
    ])


async def show_preview(target: Message, item, page=None, idx=None, total=None,
                       max_page=None, edit=False, include_nav=True) -> Message:
    vid = item_key(item)
    if page is not None:
        await db.update_state(video_id=vid, page_hint=page)
    badge = ""
    if vid in queued_slugs:
        badge = "\n⏳ <b>Currently in queue</b>"
    elif await db.is_slug_saved(vid):
        badge = "\n⚠️ <b>Already in videosdb</b>"
    pos = (f"\nPage {page}/{max_page} • Position {idx + 1}/{total}"
           if None not in (page, idx, total, max_page) else "")
    caption = (
        f"<b>{esc(item.get('title', 'Untitled'))}</b>{badge}\n"
        f"Slug: <code>{esc(vid)}</code>\n"
        f"Duration: {esc(item.get('duration', 'N/A'))}{pos}\n{queue_header()}"
    )
    keyboard = nav_keyboard(vid, include_nav)
    preview_url, thumb_url = item.get("preview_mp4", ""), item.get("thumbnail", "")

    if preview_url:
        try:
            if edit:
                await target.edit_media(
                    media=InputMediaVideo(media=preview_url, caption=caption,
                                          parse_mode=ParseMode.HTML, supports_streaming=True),
                    reply_markup=keyboard,
                )
                return target
            return await target.answer_video(
                video=preview_url, caption=caption, reply_markup=keyboard,
                supports_streaming=True,
            )
        except TelegramAPIError as e:
            logger.warning("preview_mp4 failed for %s (%s); trying thumbnail.", vid, e)

    tmp_dir = make_temp_dir("tg_prev_")
    try:
        if thumb_url:
            try:
                if edit:
                    await target.edit_media(
                        media=InputMediaPhoto(media=thumb_url, caption=caption,
                                              parse_mode=ParseMode.HTML),
                        reply_markup=keyboard,
                    )
                    return target
                return await target.answer_photo(photo=thumb_url, caption=caption,
                                                 reply_markup=keyboard)
            except TelegramAPIError:
                thumb_path = tmp_dir / "thumb.jpg"
                await download_file(thumb_url, thumb_path, timeout=20.0)
                if edit:
                    await target.edit_media(
                        media=InputMediaPhoto(media=FSInputFile(thumb_path), caption=caption,
                                              parse_mode=ParseMode.HTML),
                        reply_markup=keyboard,
                    )
                    return target
                return await target.answer_photo(photo=FSInputFile(thumb_path),
                                                 caption=caption, reply_markup=keyboard)
    except Exception as e:
        logger.warning("Thumbnail preview failed for %s: %s", vid, e)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return await target.answer(caption, reply_markup=keyboard)


# ---------------------------------------------------------------------------
# Commands (MM environment only)
# ---------------------------------------------------------------------------
@router.message(Command("page"))
async def cmd_page(message: Message, command: CommandObject):
    if not _guard(message):
        return await _need_mm(message)
    clear_workflow(message.from_user.id)
    arg = (command.args or "").strip()
    if arg and not arg.isdigit():
        await message.answer("Usage: /page &lt;number&gt;")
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
    await show_preview(message, videos[0], page, 0, len(videos), max_page)


@router.message(Command("resume"))
async def cmd_resume(message: Message):
    if not _guard(message):
        return await _need_mm(message)
    clear_workflow(message.from_user.id)
    saved = await db.get_state()
    last_id, hint = saved.get("last_video_id"), int(saved.get("last_page_hint", 1))
    if last_id:
        pos = await find_video_position(last_id, hint)
        if pos:
            page, idx, videos, max_page = pos
            await show_preview(message, videos[idx], page, idx, len(videos), max_page)
            return
        await message.answer(f"Last slug not found near page {hint}. Opening page {hint}.")
    try:
        videos, max_page = await fetch_home_page(hint)
    except Exception as e:
        await message.answer(f"Failed to load page {hint}: <code>{esc(e)}</code>")
        return
    if videos:
        await show_preview(message, videos[0], hint, 0, len(videos), max_page)
    else:
        await message.answer(f"No items on page {hint}.")


@router.message(Command("refresh"))
async def cmd_refresh(message: Message):
    if not _guard(message):
        return await _need_mm(message)
    count = len(home_page_cache)
    home_page_cache.clear()
    await message.answer(f"🔄 Cleared {count} cached page(s).")


@router.message(Command("queue"))
async def cmd_queue(message: Message):
    if not _guard(message):
        return await _need_mm(message)
    active = "\n".join(f"• <code>{esc(s)}</code>" for s in sorted(queued_slugs)) or "None"
    await message.answer(f"<b>Background Queue</b>\n{queue_header()}\n\n{active}")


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
    item_cache[item_key(item)] = item
    vid_token(item_key(item))
    await show_preview(message, item, include_nav=False)


@router.message(Command("slug"))
async def cmd_slug(message: Message, command: CommandObject):
    if not _guard(message):
        return await _need_mm(message)
    clear_workflow(message.from_user.id)
    slug = (command.args or "").strip()
    if not slug:
        await message.answer("Usage: /slug &lt;slug_id&gt;")
        return
    await handle_direct_slug(message, slug)


# ---------------------------------------------------------------------------
# Callbacks: nav / approve / censor review
# ---------------------------------------------------------------------------
@router.callback_query(F.data.startswith("api_nav:"))
async def cb_nav(callback: CallbackQuery):
    uid = callback.from_user.id
    if not state.is_admin(uid) or state.get_mode(uid) != "mm":
        await callback.answer("Age /mm diye MM environment ON koro.", show_alert=True)
        return
    if uid in busy_users:
        await callback.answer("Please wait...")
        return
    busy_users.add(uid)
    try:
        await callback.answer()
        _, direction, tok = callback.data.split(":", 2)
        saved = await db.get_state()
        vid = token_to_id.get(tok) or saved.get("last_video_id")
        if not vid:
            await callback.message.answer("Reference expired. Use /resume or /page.")
            return
        stepped = await step_from_video_id(vid, direction, page_hint_cache.get(vid))
        if not stepped:
            await callback.message.answer(f"Could not locate <code>{esc(vid)}</code>. Use /page.")
            return
        page, idx, videos, max_page = stepped
        await show_preview(callback.message, videos[idx], page, idx, len(videos), max_page, edit=True)
    finally:
        busy_users.discard(uid)


@router.callback_query(F.data.startswith("api_approve:"))
async def cb_approve(callback: CallbackQuery):
    uid = callback.from_user.id
    if not state.is_admin(uid) or state.get_mode(uid) != "mm":
        await callback.answer("Age /mm diye MM environment ON koro.", show_alert=True)
        return
    if uid in busy_users:
        await callback.answer("Already processing, please wait...")
        return
    tok = callback.data.split(":", 1)[1]
    vid = token_to_id.get(tok)
    if vid in queued_slugs:
        await callback.answer("Already in upload queue!", show_alert=True)
        return
    if vid and await db.is_slug_saved(vid):
        await callback.answer("Already in videosdb — duplicate block kora holo.", show_alert=True)
        return

    busy_users.add(uid)
    try:
        await callback.answer("Censoring thumbnail...")
        censor_status = await callback.message.answer(
            "🖌 <b>Thumbnail censoring...</b> ▓▓░░░ wait koro.")
        item = item_cache.get(vid) if vid else None
        if not item:
            await callback.message.answer("Item expired. Use /resume or /page.")
            return
        thumb_url = item.get("thumbnail", "")
        tmp_dir = make_temp_dir("tg_orig_")
        censored_msg = None
        try:
            if thumb_url:
                orig_path, censored_path = tmp_dir / "orig.jpg", tmp_dir / "censored.jpg"
                await download_file(thumb_url, orig_path, timeout=20.0)
                was_masked, labels = await asyncio.to_thread(
                    censor_image_file, str(orig_path), str(censored_path)
                )
                status = f"🖌 Masked ({', '.join(labels)})" if was_masked else "✅ Clean"
                censored_msg = await callback.message.answer_photo(
                    photo=FSInputFile(censored_path),
                    caption=(
                        f"<b>Censored Thumbnail Preview</b>\n{esc(status)}\n"
                        f"Title: {esc(item.get('title', 'Untitled'))}\n"
                        f"Slug: <code>{esc(vid)}</code>\n\nUse this as custom thumbnail?"
                    ),
                    reply_markup=censor_keyboard(),
                )
        except Exception as e:
            logger.warning("Auto-censor failed for %s (%s); manual fallback.", vid, e)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            try:
                await censor_status.edit_text(
                    "✅ <b>Censor done</b>" if censored_msg
                    else "⚠️ Auto-censor hoy nai — manual thumbnail lagbe.")
            except Exception:
                pass

        base = {
            "item": item, "home_id": vid, "page_hint": page_hint_cache.get(vid),
            "preview_msg_id": callback.message.message_id,
            "chat_id": callback.message.chat.id, "title_custom": None,
        }
        if censored_msg:
            user_workflow[uid] = {
                **base, "stage": "awaiting_censor_confirm",
                "cleanup_msg_ids": [censored_msg.message_id],
                "custom_thumb_file_id": censored_msg.photo[-1].file_id,
            }
            return
        prompt = await callback.message.answer(
            "📸 <b>Custom thumbnail photo pathao (required).</b>",
            reply_markup=cancel_keyboard(),
        )
        user_workflow[uid] = {
            **base, "stage": "awaiting_custom_thumb",
            "cleanup_msg_ids": [prompt.message_id], "custom_thumb_file_id": None,
        }
    finally:
        busy_users.discard(uid)


async def _ask_title(callback_or_message, bot: Bot, wf: dict) -> None:
    await delete_messages_safe(bot, wf["chat_id"], wf["cleanup_msg_ids"])
    prompt = await bot.send_message(
        chat_id=wf["chat_id"],
        text=(
            "✏️ <b>Custom title text pathao (required).</b>\n"
            f"<i>Original: {esc(wf['item'].get('title', 'Untitled'))}</i>"
        ),
        reply_markup=cancel_keyboard(),
    )
    wf["stage"] = "awaiting_custom_title"
    wf["cleanup_msg_ids"] = [prompt.message_id]


@router.callback_query(F.data == "api_censor:use")
async def cb_censor_use(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    wf = user_workflow.get(uid)
    if not state.is_admin(uid) or not wf or wf.get("stage") != "awaiting_censor_confirm":
        await callback.answer("No pending thumbnail.")
        return
    await callback.answer("Using censored thumbnail!")
    await _ask_title(callback, bot, wf)


@router.callback_query(F.data == "api_censor:reject")
async def cb_censor_reject(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    wf = user_workflow.get(uid)
    if not state.is_admin(uid) or not wf or wf.get("stage") != "awaiting_censor_confirm":
        await callback.answer("No pending thumbnail.")
        return
    await callback.answer("Original thumbnail pathacchi...")
    await delete_messages_safe(bot, wf["chat_id"], wf["cleanup_msg_ids"])
    # Send the ORIGINAL thumbnail to the admin (document = full quality)
    # so they can edit it and send it back as the custom thumbnail.
    thumb_url = (wf.get("item") or {}).get("thumbnail", "")
    sent_original = False
    if thumb_url:
        tmp_dir = make_temp_dir("tg_orig_send_")
        try:
            orig_path = tmp_dir / "original_thumbnail.jpg"
            await download_file(thumb_url, orig_path, timeout=30.0)
            await callback.message.answer_document(
                document=FSInputFile(orig_path),
                caption="📥 <b>Original thumbnail</b> — edit kore abar photo hishebe pathao.",
            )
            sent_original = True
        except Exception as e:
            logger.warning("Send Original failed: %s", e)
            try:
                await callback.message.answer_photo(
                    photo=thumb_url,
                    caption="📥 <b>Original thumbnail</b> — edit kore abar photo hishebe pathao.",
                )
                sent_original = True
            except Exception as e2:
                logger.warning("Send Original photo fallback failed: %s", e2)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
    prompt = await callback.message.answer(
        ("✏️ Original upore pathano holo. Edit kore <b>edited photo</b> pathao (required)."
         if sent_original else
         "⚠️ Original thumbnail pathano gelo na. Nijer custom thumbnail photo pathao (required)."),
        reply_markup=cancel_keyboard(),
    )
    wf["stage"] = "awaiting_custom_thumb"
    wf["custom_thumb_file_id"] = None
    wf["cleanup_msg_ids"] = [prompt.message_id]


@router.callback_query(F.data == "api_cancel")
async def cb_cancel(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    if not state.is_admin(uid):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    await callback.answer("Cancelled.")
    wf = user_workflow.pop(uid, None)
    if wf:
        await delete_messages_safe(bot, wf["chat_id"], wf["cleanup_msg_ids"])


async def _enqueue_job(message_or_chat_id, bot: Bot, wf: dict, uid: int) -> None:
    user_workflow.pop(uid, None)
    await delete_messages_safe(
        bot, wf["chat_id"], wf["cleanup_msg_ids"] + [wf["preview_msg_id"]])
    queued_slugs.add(wf["home_id"])
    queue_stats["total"] += 1
    status_msg = await bot.send_message(
        chat_id=wf["chat_id"],
        text=(
            f"📥 <b>Queued (#{job_queue.qsize() + 1}):</b> {esc(wf['title_custom'])}\n"
            f"<code>[{make_bar(0)}] 0%</code> — Waiting...\n{queue_header()}"
        ),
    )
    wf["status_msg_id"] = status_msg.message_id
    await job_queue.put(wf)
    if wf.get("page_hint") is not None:
        await db.update_state(video_id=wf["home_id"], page_hint=wf["page_hint"])
        stepped = await step_from_video_id(wf["home_id"], "next", wf["page_hint"])
        if stepped:
            page, idx, videos, max_page = stepped
            await show_preview(message_or_chat_id, videos[idx], page, idx,
                               len(videos), max_page)
            return
    await bot.send_message(
        chat_id=wf["chat_id"],
        text="Queued! /page, /resume, or arekta slug pathao.")


@router.callback_query(F.data.startswith("mm_wm:"))
async def cb_mm_wm(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    wf = user_workflow.get(uid)
    if not state.is_admin(uid) or not wf or wf.get("stage") != "awaiting_wm_choice":
        await callback.answer("No pending video.")
        return
    wf["watermark"] = callback.data.split(":", 1)[1] == "yes"
    await callback.answer(
        "Watermark hobe!" if wf["watermark"] else "Watermark chara jabe.")
    await _enqueue_job(callback.message, bot, wf, uid)


# ---------------------------------------------------------------------------
# Workflow inputs (mode-filtered, so custom_mode never sees these)
# ---------------------------------------------------------------------------
@router.message(F.func(state.mode_is("mm")), F.photo)
async def handle_photo(message: Message, bot: Bot):
    uid = message.from_user.id
    if not state.is_admin(uid):
        return
    wf = user_workflow.get(uid)
    if not wf or wf.get("stage") != "awaiting_custom_thumb":
        return
    wf["custom_thumb_file_id"] = message.photo[-1].file_id
    wf["cleanup_msg_ids"] = wf["cleanup_msg_ids"] + [message.message_id]
    await _ask_title(message, bot, wf)


@router.message(F.func(state.mode_is("mm")), F.text, ~F.text.startswith("/"))
async def handle_text(message: Message, bot: Bot):
    uid = message.from_user.id
    if not state.is_admin(uid):
        return
    text = (message.text or "").strip()
    if not text:
        return
    wf = user_workflow.get(uid)
    if wf:
        stage = wf.get("stage")
        if stage == "awaiting_censor_confirm":
            warn = await message.answer("Tap <b>Use Censored</b> or <b>Send Original</b>.")
            wf["cleanup_msg_ids"] += [message.message_id, warn.message_id]
            return
        if stage == "awaiting_custom_thumb":
            warn = await message.answer("📸 Age <b>photo</b> pathao (custom thumbnail).")
            wf["cleanup_msg_ids"] += [message.message_id, warn.message_id]
            return
        if stage == "awaiting_wm_choice":
            warn = await message.answer("💧 Watermark button theke select koro.")
            wf["cleanup_msg_ids"] += [message.message_id, warn.message_id]
            return
        if stage == "awaiting_custom_title":
            wf["title_custom"] = text
            wf["stage"] = "awaiting_wm_choice"
            prompt = await message.answer(
                "💧 <b>Ei video-te watermark lagbe?</b>",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(text="💧 Ha, watermark dao",
                                         callback_data="mm_wm:yes"),
                    InlineKeyboardButton(text="❌ Na, watermark chara",
                                         callback_data="mm_wm:no"),
                ]]),
            )
            wf["cleanup_msg_ids"] += [message.message_id, prompt.message_id]
            return
    await handle_direct_slug(message, text)


@router.callback_query(F.data.startswith("mm_preview:"))
async def cb_mm_preview(callback: CallbackQuery, bot: Bot):
    if not state.is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    _, action, tok = callback.data.split(":", 2)
    pending = pending_previews.get(tok)
    if not pending:
        await callback.answer("Preview expired.")
        return
    event, result = pending
    result["approved"] = action == "approve"
    event.set()
    await callback.answer(
        "Channel-e pathacchi..." if result["approved"] else "Batil holo.")


# ---------------------------------------------------------------------------
# Background queue worker
# ---------------------------------------------------------------------------
async def process_job(bot: Bot, wf: dict[str, Any]) -> None:
    item, home_id = wf["item"], wf["home_id"]
    chat_id, status_msg_id = wf["chat_id"], wf["status_msg_id"]
    title_custom = wf["title_custom"]
    last_edit = 0.0

    async def progress(percent: int, step: str, force: bool = False) -> None:
        nonlocal last_edit
        now = time.monotonic()
        if not force and now - last_edit < 1.5:
            return
        last_edit = now
        try:
            await bot.edit_message_text(
                chat_id=chat_id, message_id=status_msg_id,
                text=(
                    f"⚙️ <b>{esc(title_custom)}</b>\n"
                    f"<code>[{make_bar(percent)}] {percent:3d}%</code> — {esc(step)}\n"
                    f"{queue_header()}"
                ),
            )
        except TelegramAPIError:
            pass

    await progress(5, "Fetching video API...", force=True)
    detail, attempts = None, []
    for cid in candidate_ids(item):
        try:
            data = await fetch_api({"action": "video", "id": cid})
            if data.get("ok"):
                detail = data
                break
            attempts.append(f"{cid} -> ok=false")
        except Exception as e:
            attempts.append(f"{cid} -> {type(e).__name__}")
    if not detail or not detail.get("mp4"):
        raise RuntimeError(f"Video API lookup failed: {', '.join(attempts) or 'no mp4'}")

    slug = str(detail.get("id") or home_id)
    if await db.is_slug_saved(slug):
        raise RuntimeError(f"Already in videosdb: {slug}")
    orig_title = detail.get("title") or item.get("title", "Untitled")
    duration = detail.get("duration") or item.get("duration", "N/A")
    orig_thumb_url = detail.get("thumbnail") or item.get("thumbnail", "")

    tmp_dir = make_temp_dir("tg_pub_")
    uploaded_ids: list[int] = []
    try:
        orig_thumb_path: Path | None = None
        if orig_thumb_url:
            try:
                p = tmp_dir / "orig_thumb.jpg"
                await download_file(orig_thumb_url, p, timeout=30.0)
                orig_thumb_path = p
            except Exception as e:
                logger.warning("Original thumbnail download failed for %s: %s", slug, e)

        async def dl_progress(done: int, total: int) -> None:
            pct = 15 + int(50 * done / total) if total else 35
            await progress(pct, f"Downloading {done / 1048576:.1f}/{total / 1048576:.1f} MB")

        try:
            video_path, _ = await download_and_trim(
                detail["mp4"], tmp_dir, config.TRIM_LAST_SECONDS,
                dl_progress=dl_progress,
                stage_cb=lambda pct, txt: progress(pct, txt, force=True),
            )
            if wf.get("watermark", True) and watermark_enabled():
                wm_path = tmp_dir / "watermarked.mp4"
                await render_watermark(
                    Path(video_path), wm_path,
                    progress_cb=lambda pct: progress(
                        65 + int(pct * 0.15),
                        f"Watermark rendering... {pct}%"))
                video_path = wm_path
            video_input: FSInputFile | str = FSInputFile(video_path)
        except Exception as e:
            logger.warning("Download failed (%s); falling back to URL.", e)
            video_input = detail["mp4"]

        # Preview to admin; channel upload only after approve.
        tok = secrets.token_hex(4)
        event = asyncio.Event()
        result: dict[str, Any] = {"approved": False}
        pending_previews[tok] = (event, result)
        try:
            await progress(84, "Preview pathano holo — approve koro...", force=True)
            preview_msg = await bot.send_video(
                chat_id=chat_id, video=video_input,
                caption=(
                    f"👀 <b>Preview</b> — {esc(title_custom)}\n"
                    f"Duration: {esc(duration)}\n\n"
                    "Thik thakle channel-e pathao:"),
                supports_streaming=True,
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                    InlineKeyboardButton(
                        text="✅ Channel-e pathao",
                        callback_data=f"mm_preview:approve:{tok}"),
                    InlineKeyboardButton(
                        text="🚫 Batil",
                        callback_data=f"mm_preview:cancel:{tok}"),
                ]]),
            )
            try:
                await asyncio.wait_for(event.wait(), timeout=3600)
            except asyncio.TimeoutError:
                await delete_messages_safe(bot, chat_id, [preview_msg.message_id])
                raise RuntimeError("Preview approve hoy nai (1 hour) — batil.")
            # Preview/confirmation message chat theke delete kore dao.
            await delete_messages_safe(bot, chat_id, [preview_msg.message_id])
            if not result["approved"]:
                raise RuntimeError("Preview theke batil kora hoyeche — channel-e jay nai.")
        finally:
            pending_previews.pop(tok, None)

        if not config.DB_CHANNEL_ID:
            raise RuntimeError("No DB_CHANNEL_ID configured")
        await progress(86, "Uploading thumbnails...", force=True)
        unique_id = await db.generate_unique_id(7)
        seq_id = await db.next_seq_id()

        main_thumb_id = None
        if orig_thumb_path:
            sent = await bot.send_photo(
                chat_id=config.DB_CHANNEL_ID, photo=FSInputFile(orig_thumb_path),
                caption=f"MAIN THUMB | {unique_id}",
            )
            main_thumb_id = sent.message_id
            uploaded_ids.append(sent.message_id)
        sent_custom = await bot.send_photo(
            chat_id=config.DB_CHANNEL_ID, photo=wf["custom_thumb_file_id"],
            caption=f"CUSTOM THUMB | {unique_id}",
        )
        uploaded_ids.append(sent_custom.message_id)

        if isinstance(video_input, FSInputFile):
            size_mb = Path(video_input.path).stat().st_size / 1048576
            if size_mb > 50 and config.BOT_API_MODE != "local":
                raise RuntimeError(
                    f"Video {size_mb:.0f} MB but bot is in CLOUD mode "
                    "(api.telegram.org 50 MB limit = Request Entity Too "
                    "Large). Local Bot API is not connected - check "
                    "BOT_API_URL and the telegram-bot-api service, "
                    "then restart the bot.")
            logger.info("Uploading video %.1f MB via %s Bot API",
                        size_mb, config.BOT_API_MODE)
        await progress(90, "Uploading video...", force=True)
        kwargs: dict[str, Any] = {
            "chat_id": config.DB_CHANNEL_ID, "video": video_input,
            "caption": (
                f"<b>{esc(title_custom)}</b>\n"
                f"ID: <code>{seq_id}</code> | Ref: <code>{unique_id}</code>\n"
                f"Duration: {esc(duration)}"
            ),
            "supports_streaming": True,
        }
        if orig_thumb_path:
            kwargs["thumbnail"] = FSInputFile(orig_thumb_path)
        sent_video = await bot.send_video(**kwargs)
        uploaded_ids.append(sent_video.message_id)

        await db.save_video_record({
            "id": seq_id,
            "unique_id": unique_id,
            "slug": slug,
            "source": "mm",
            "channel_id": config.DB_CHANNEL_ID,
            "channel_main_thumb_msg_id": main_thumb_id,
            "channel_custom_thumb_msg_id": sent_custom.message_id,
            "thumb_file_id": (sent_custom.photo[-1].file_id if sent_custom.photo else wf.get("custom_thumb_file_id")),
            "channel_video_msg_id": sent_video.message_id,
            "channel_video_msg_ids": [sent_video.message_id],
            "media_count": 1,
            "album_count": 1,
            "is_album": False,
            "media_types": {"video": 1},
            "duration": duration,
            "title": orig_title,
            "title_custom": title_custom,
            "created_at": datetime.now(timezone.utc),
        })
        uploaded_ids = []  # saved: keep channel posts
        queue_stats["done"] += 1
        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"✅ <b>Channel-e send hoyeche!</b>\n"
                f"<b>{esc(title_custom)}</b>\n"
                f"Saved #{seq_id} (<code>{unique_id}</code>)"))
        queued_slugs.discard(home_id)
        try:
            await bot.edit_message_text(
                chat_id=chat_id, message_id=status_msg_id,
                text=(
                    f"✅ <b>Saved #{seq_id}</b> (<code>{unique_id}</code>) — {esc(title_custom)}\n"
                    f"<code>[{make_bar(100)}] 100%</code> — Done!\n{queue_header()}"
                ),
            )
        except TelegramAPIError:
            pass
    except Exception:
        if uploaded_ids:  # no orphan channel posts on failure
            await delete_messages_safe(bot, config.DB_CHANNEL_ID, uploaded_ids)
        raise
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def queue_worker(bot: Bot) -> None:
    logger.info("API queue worker started.")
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
                    chat_id=wf["chat_id"], message_id=wf["status_msg_id"],
                    text=f"❌ Bot lacks permission in channel <code>{config.DB_CHANNEL_ID}</code>.",
                )
            except TelegramAPIError:
                pass
        except Exception as e:
            logger.exception("Queue job failed for %s", home_id)
            queue_stats["failed"] += 1
            queued_slugs.discard(home_id)
            try:
                await bot.edit_message_text(
                    chat_id=wf["chat_id"], message_id=wf["status_msg_id"],
                    text=f"❌ <b>Failed:</b> {esc(wf.get('title_custom') or home_id)}\n<code>{esc(e)}</code>",
                )
            except TelegramAPIError:
                pass
        finally:
            job_queue.task_done()
