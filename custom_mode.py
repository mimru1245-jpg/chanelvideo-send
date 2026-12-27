"""Custom environment: /custom.

Algorithm:
  1. Admin sends album(s) and/or single video / photo / audio /
     document items. NO trimming of any kind in custom.
  2. Admin writes "done" (or /done).
  3. Items are planned into Telegram albums (max 10 per album;
     photo+video mix, audio separate, document separate).
  4. Bot asks for a thumbnail -> auto-censor with censor.py -> review.
  5. Bot asks for a headline.
  6. Thumb + album(s) upload to DB channel, record saves in videosdb
     with the new structure (channel_video_msg_ids = every album item),
     and each album also saves into videohubdbbot_albums.
"""
import asyncio
import hashlib
import logging
import shutil
import time
import zipfile
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from aiogram import Bot, F, Router
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command
from aiogram.types import (
    CallbackQuery,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
)

import config
import db
import state
from censor import censor_image_file
from watermark import is_enabled as watermark_enabled
from watermark import probe_duration, render_photo_watermark, render_watermark
from utils import (
    build_custom_record,
    chunk_media_items,
    delete_messages_safe,
    download_telegram_file,
    make_official_bot,
    esc,
    format_duration,
    make_temp_dir,
    media_type_counts,
)

logger = logging.getLogger("custom_mode")
router = Router(name="custom_mode")

sessions: dict[int, dict[str, Any]] = {}


def clear_session(user_id: int) -> None:
    sessions.pop(user_id, None)


def _new_session() -> dict[str, Any]:
    return {
        "source": "custom",
        "stage": "collecting",      # collecting|thumbnail|censor_review|headline|saving
        "items": [],
        "seen": set(),
        "chunks": [],
        "thumb_file_id": None,
        "original_thumb_file_id": None,
        "thumb_use_official": False,
        "headline": None,
        "status_msg_id": None,
        "last_status_edit": 0.0,
        "cleanup_msg_ids": [],
        "temp_dirs": [],
    }


async def activate(message: Message, user_id: int | None = None) -> None:
    """Called by root /custom command."""
    uid = user_id or message.from_user.id
    state.set_mode(uid, "custom")
    sessions[uid] = _new_session()
    await message.answer(
        "🖼️ <b>CUSTOM environment ON</b>\n\n"
        "Ekhon <b>album</b> pathao, or <b>single video / photo / audio</b> pathao — jotogula iccha.\n"
        "Album thakle album-i thakbe, single thakle bot album baniye nibe. Kichu miss hobe na.\n"
        "Kono trim hobe na.\n\n"
        "Sob pathano sesh hole likho: <b>done</b> (or /done)\n"
        "Tarpor thumbnail chaibo → auto-censor → headline → DB save.\n"
        "/cancel — batil, /mm — MM environment"
    )


def _extract_item(message: Message) -> dict[str, Any] | None:
    if message.photo:
        photo = message.photo[-1]
        return {"type": "photo", "file_id": photo.file_id,
                "file_unique_id": photo.file_unique_id, "duration": 0}
    if message.video:
        v = message.video
        return {"type": "video", "file_id": v.file_id,
                "file_unique_id": v.file_unique_id, "duration": v.duration or 0}
    if message.audio:
        a = message.audio
        return {"type": "audio", "file_id": a.file_id,
                "file_unique_id": a.file_unique_id, "duration": a.duration or 0}
    if message.voice:
        v = message.voice
        return {"type": "audio", "file_id": v.file_id,
                "file_unique_id": v.file_unique_id, "duration": v.duration or 0}
    if message.animation:
        a = message.animation
        return {"type": "animation", "file_id": a.file_id,
                "file_unique_id": a.file_unique_id, "duration": a.duration or 0}
    if message.document:
        d = message.document
        return {"type": "document", "file_id": d.file_id,
                "file_unique_id": d.file_unique_id, "duration": 0}
    return None


def _summary(session: dict[str, Any]) -> str:
    items = session["items"]
    counts = media_type_counts(items)
    count_text = ", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none"
    chunks = chunk_media_items(items)
    chunk_text = " + ".join(str(len(c)) for c in chunks) or "0"
    total_duration = sum(int(i.get("duration") or 0) for i in items)
    return (
        f"📦 <b>{len(items)} item</b> ({esc(count_text)})\n"
        f"🖼️ Album plan: <b>{len(chunks)} album</b> ({chunk_text})\n"
        f"⏱ Duration: {esc(format_duration(total_duration))}"
    )


def _cancel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🚫 Cancel", callback_data="custom_cancel")
    ]])


def _bar(pct: int, width: int = 10) -> str:
    filled = max(0, min(width, round(pct / 100 * width)))
    return "▓" * filled + "░" * (width - filled)


async def _ticker(message: Message, text_fn, interval: float = 2.0):
    """Send one status message and keep editing it (elapsed + bar)
    until cancelled. Returns the status message."""
    start = time.monotonic()
    status = await message.answer(text_fn(0))
    async def _loop():
        while True:
            await asyncio.sleep(interval)
            elapsed = int(time.monotonic() - start)
            try:
                await status.edit_text(text_fn(elapsed))
            except TelegramAPIError:
                pass
    task = asyncio.create_task(_loop())
    return status, task


_ZIP_VIDEO = {".mp4", ".mkv", ".mov", ".webm", ".avi", ".m4v"}
_ZIP_PHOTO = {".jpg", ".jpeg", ".png", ".webp"}
_ZIP_AUDIO = {".mp3", ".m4a", ".ogg", ".wav", ".flac"}


async def _handle_zip(message: Message, bot: Bot, session: dict[str, Any]) -> None:
    """ZIP upload: unzip, take video/photo/audio inside (nested folders
    too, filename order) as custom items."""
    doc = message.document
    status, task = await _ticker(message, lambda s: (
        f"📥 <b>ZIP receiving...</b> {_bar(min(90, s * 10))} {s}s\n"
        f"<code>{esc(doc.file_name or 'archive.zip')}</code>"))
    tmp_dir = make_temp_dir("tg_zip_")
    session["temp_dirs"].append(str(tmp_dir))
    try:
        zip_path = tmp_dir / "upload.zip"
        await download_telegram_file(bot, doc.file_id, zip_path)
        extract_dir = tmp_dir / "files"
        extract_dir.mkdir()
        with zipfile.ZipFile(zip_path) as zf:
            for info in zf.infolist():
                name = info.filename.replace("\\", "/")
                if info.is_dir() or "__MACOSX" in name or name.startswith("."):
                    continue
                target = (extract_dir / name).resolve()
                if not str(target).startswith(str(extract_dir.resolve())):
                    continue  # zip-slip guard
                target.parent.mkdir(parents=True, exist_ok=True)
                with zf.open(info) as src, open(target, "wb") as dst:
                    shutil.copyfileobj(src, dst)
        files = sorted(p for p in extract_dir.rglob("*") if p.is_file())
        added, skipped = 0, 0
        for path in files:
            ext = path.suffix.lower()
            if ext in _ZIP_VIDEO:
                mtype = "video"
            elif ext in _ZIP_PHOTO:
                mtype = "photo"
            elif ext in _ZIP_AUDIO:
                mtype = "audio"
            else:
                skipped += 1
                continue
            if len(session["items"]) >= config.CUSTOM_MAX_ITEMS:
                skipped += 1
                continue
            unique = hashlib.sha1(
                f"{doc.file_unique_id}:{path.name}".encode()).hexdigest()
            if unique in session["seen"]:
                continue
            duration = int(await probe_duration(path)) if mtype != "photo" else 0
            session["seen"].add(unique)
            session["items"].append({
                "type": mtype, "file_id": None, "local_path": str(path),
                "file_unique_id": unique, "duration": duration,
            })
            added += 1
        task.cancel()
        await status.edit_text(
            f"✅ <b>ZIP done:</b> {added} item added"
            + (f", {skipped} file skipped" if skipped else "")
            + f"\n\n{_summary(session)}\n\nAro pathao, sesh hole <b>done</b> likho.")
        session["status_msg_id"] = status.message_id
        session["last_status_edit"] = time.monotonic()
    except Exception as e:
        task.cancel()
        logger.warning("ZIP handle failed: %s", e)
        try:
            await status.edit_text(
                f"❌ <b>ZIP fail:</b> <code>{esc(str(e)[:200])}</code>\n"
                "Boro ZIP hole Local Bot API lagbe. Abar try koro or /cancel.")
        except TelegramAPIError:
            pass


async def _finish_collecting(message: Message, session: dict[str, Any]) -> None:
    if not session["items"]:
        await message.answer("Age kichu video/photo/audio pathao, tarpor <b>done</b> likho.")
        return
    session["chunks"] = chunk_media_items(session["items"])
    session["stage"] = "thumbnail"
    prompt = await message.answer(
        f"{_summary(session)}\n\n"
        "📸 Ekhon <b>thumbnail photo</b> pathao.\n"
        "Ami censor.py diye check kore sada box diye censor kore preview dekhabo.",
        reply_markup=_cancel_keyboard(),
    )
    session["cleanup_msg_ids"] = [prompt.message_id]


# ---------------------------------------------------------------------------
# Collecting inputs (mode-filtered)
# ---------------------------------------------------------------------------
@router.message(Command("done"))
async def cmd_done(message: Message):
    uid = message.from_user.id
    if not state.is_admin(uid):
        return
    if state.get_mode(uid) != "custom" or uid not in sessions:
        await message.answer("Age <b>/custom</b> diye custom environment ON koro.")
        return
    session = sessions[uid]
    if session["stage"] == "collecting":
        await _finish_collecting(message, session)


@router.message(
    F.func(state.mode_is("custom")),
    F.photo | F.video | F.audio | F.voice | F.animation | F.document,
)
async def handle_media(message: Message, bot: Bot):
    uid = message.from_user.id
    if not state.is_admin(uid):
        return
    session = sessions.setdefault(uid, _new_session())

    if session["stage"] == "thumbnail":
        if message.photo:
            await _handle_thumbnail(message, bot, session)
        else:
            await message.answer("📸 Ekhon sudhu <b>thumbnail photo</b> pathao.")
        return
    if session["stage"] != "collecting":
        await message.answer("Ekhon media neya jabe na — current step sesh koro or /cancel.")
        return

    if (message.document and (message.document.file_name or "")
            .lower().endswith(".zip")):
        await _handle_zip(message, bot, session)
        return
    item = _extract_item(message)
    if not item:
        return
    if item["file_unique_id"] in session["seen"]:
        return  # duplicate forward, silently skip
    if len(session["items"]) >= config.CUSTOM_MAX_ITEMS:
        await message.answer(f"Max {config.CUSTOM_MAX_ITEMS} item. <b>done</b> likho.")
        return
    session["seen"].add(item["file_unique_id"])
    session["items"].append(item)

    # One editable status message instead of a reply per item.
    now = time.monotonic()
    text = (f"📥 <b>Received</b> — {esc(item['type'])}\n{_summary(session)}"
            "\n\nAro pathao, sesh hole <b>done</b> likho.")
    if session["status_msg_id"] is None:
        status = await message.answer(text)
        session["status_msg_id"] = status.message_id
        session["last_status_edit"] = now
    elif now - session["last_status_edit"] >= 1.0:
        session["last_status_edit"] = now
        try:
            await bot.edit_message_text(
                chat_id=message.chat.id, message_id=session["status_msg_id"], text=text
            )
        except TelegramAPIError:
            pass


@router.message(F.func(state.mode_is("custom")), F.text, ~F.text.startswith("/"))
async def handle_text(message: Message, bot: Bot):
    uid = message.from_user.id
    if not state.is_admin(uid):
        return
    session = sessions.setdefault(uid, _new_session())
    text = (message.text or "").strip()
    stage = session["stage"]

    if stage == "collecting":
        if text.lower() in ("done", "flush done", "finish", "ses", "shesh"):
            await _finish_collecting(message, session)
        else:
            await message.answer(
                "Media pathao, sob sesh hole <b>done</b> likho. /cancel diye batil."
            )
        return
    if stage == "thumbnail":
        await message.answer("📸 <b>Thumbnail photo</b> pathao.")
        return
    if stage == "censor_review":
        await message.answer("Button theke <b>Use Censored / Use Original / Another</b> select koro.")
        return
    if stage == "headline":
        if not text:
            await message.answer("✏️ Headline text pathao.")
            return
        session["headline"] = text
        # Always ask, even for a single video/photo.
        await _ask_watermark_selection(message, session)
        return
    if stage == "wm_select":
        await message.answer("Button theke select koro watermark kothay lagbe.")
        return
    if stage == "wm_count":
        media = [i for i in session["items"] if i["type"] in ("video", "photo")]
        try:
            count = int(text)
        except ValueError:
            await message.answer(f"Shudhu number likho (1-{len(media)}).")
            return
        if count < 1 or count > len(media):
            await message.answer(f"1 theke {len(media)}-er moddhe number dao.")
            return
        selected = {session["items"].index(i) for i in media[:count]}
        await _prepare_and_preview(message, bot, session, selected)
        return
    if stage == "preview":
        await message.answer("Preview dekhe <b>✅ Channel-e pathao</b> or <b>🚫 Batil</b> button chapao.")
        return
    if stage == "saving":
        await message.answer("⏳ Save hocche, wait koro...")


# ---------------------------------------------------------------------------
# Thumbnail + censor review
# ---------------------------------------------------------------------------
async def _handle_thumbnail(
    message: Message, bot: Bot, session: dict[str, Any], file_id: str | None = None
) -> None:
    file_id = file_id or message.photo[-1].file_id
    session["original_thumb_file_id"] = file_id
    tmp_dir = make_temp_dir("tg_thumb_")
    status_msg, ticker = await _ticker(message, lambda s: (
        f"🖌 <b>Thumbnail censoring...</b> {_bar(min(90, s * 8))} {s}s\n"
        "Download + censor model check hocche, wait koro."))
    try:
        orig_path, censored_path = tmp_dir / "thumb.jpg", tmp_dir / "thumb_censored.jpg"
        await download_telegram_file(bot, file_id, orig_path)
        was_masked, labels = await asyncio.to_thread(
            censor_image_file, str(orig_path), str(censored_path)
        )
        status = f"🖌 Censored ({', '.join(labels)})" if was_masked else "✅ Clean, censor lage nai"
        preview = await message.answer_photo(
            photo=FSInputFile(censored_path),
            caption=f"<b>Thumbnail Preview</b>\n{esc(status)}\n\nEta use korbo?",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(text="✅ Use Censored", callback_data="custom_censor:use"),
                    InlineKeyboardButton(text="🖼 Use Original", callback_data="custom_censor:original"),
                ],
                [
                    InlineKeyboardButton(text="🔁 Another Thumb", callback_data="custom_censor:another"),
                    InlineKeyboardButton(text="🚫 Cancel", callback_data="custom_cancel"),
                ],
            ]),
        )
        ticker.cancel()
        try:
            await status_msg.edit_text(f"✅ <b>Censor done</b> — {esc(status)}")
        except TelegramAPIError:
            pass
        session["thumb_file_id"] = preview.photo[-1].file_id
        session["thumb_use_official"] = False
        session["stage"] = "censor_review"
        session["cleanup_msg_ids"] = [preview.message_id]
        session["preview_msg_id"] = preview.message_id
    except Exception as e:
        ticker.cancel()
        logger.warning("Thumbnail censor failed after rechecks: %s", e)
        session["thumb_file_id"] = file_id
        session["stage"] = "censor_review"
        local_url = config.BOT_API_URL or "(not set — official API)"
        warning = await message.answer(
            "⚠️ <b>Thumbnail download/censor fail</b> (3 bar recheck + official API try koreo hoy nai).\n\n"
            f"Local API URL: <code>{esc(local_url)}</code>\n"
            f"Error: <code>{esc(str(e)[:200])}</code>\n\n"
            "Local API server-er <code>/file/</code> download route kaj kortese na "
            "(404 hole server-e file nai / replica alada / volume nai). "
            "<code>BOT_API_IS_LOCAL=false</code> ache kina check koro.\n\n"
            "🔁 <b>Recheck Censor</b> — abar try korbo\n"
            "🖼 <b>Use Original</b> — censor chara, Telegram <b>official API</b> diye channel-e upload hobe",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(text="🔁 Recheck Censor", callback_data="custom_censor:retry"),
                    InlineKeyboardButton(text="🖼 Use Original", callback_data="custom_censor:original"),
                ],
                [
                    InlineKeyboardButton(text="🔁 Another Thumb", callback_data="custom_censor:another"),
                    InlineKeyboardButton(text="🚫 Cancel", callback_data="custom_cancel"),
                ],
            ]),
        )
        session["cleanup_msg_ids"] = [warning.message_id]
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


@router.callback_query(F.data.startswith("custom_censor:"))
async def cb_censor(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    session = sessions.get(uid)
    if not state.is_admin(uid) or not session or session.get("stage") != "censor_review":
        await callback.answer("No pending thumbnail.")
        return
    action = callback.data.split(":", 1)[1]
    await delete_messages_safe(bot, callback.message.chat.id, session["cleanup_msg_ids"])
    if action == "retry":
        await callback.answer("Recheck kortesi...")
        await _handle_thumbnail(
            callback.message, bot, session,
            file_id=session["original_thumb_file_id"],
        )
        return
    if action == "another":
        await callback.answer("Notun thumbnail pathao")
        session["stage"] = "thumbnail"
        session["thumb_file_id"] = None
        prompt = await callback.message.answer(
            "📸 Notun <b>thumbnail photo</b> pathao.", reply_markup=_cancel_keyboard()
        )
        session["cleanup_msg_ids"] = [prompt.message_id]
        return
    if action == "original":
        session["thumb_file_id"] = session["original_thumb_file_id"]
        # Original thumbnail uploads via Telegram official cloud API.
        session["thumb_use_official"] = True
    else:
        session["thumb_use_official"] = False
    await callback.answer("Thumbnail set!")
    session["stage"] = "headline"
    prompt = await callback.message.answer(
        f"{_summary(session)}\n\n✏️ Ekhon <b>headline</b> text pathao.",
        reply_markup=_cancel_keyboard(),
    )
    session["cleanup_msg_ids"] = [prompt.message_id]


@router.callback_query(F.data == "custom_cancel")
async def cb_cancel(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    if not state.is_admin(uid):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    await callback.answer("Cancelled.")
    session = sessions.pop(uid, None)
    if session:
        await delete_messages_safe(bot, callback.message.chat.id, session["cleanup_msg_ids"])
    sessions[uid] = _new_session()
    await callback.message.answer("Batil holo. Notun album-er jonno media pathao, or /mm.")


# ---------------------------------------------------------------------------
# Upload album(s) + save new DB structure
# ---------------------------------------------------------------------------
def _media_ref(item: dict[str, Any]):
    return FSInputFile(item["local_path"]) if item.get("local_path") else item["file_id"]


def _input_media(item: dict[str, Any], caption: str | None):
    kwargs = {"media": _media_ref(item)}
    if caption:
        kwargs["caption"] = caption
        kwargs["parse_mode"] = ParseMode.HTML
    media_type = item["type"]
    if media_type == "photo":
        return InputMediaPhoto(**kwargs)
    if media_type == "video":
        return InputMediaVideo(**kwargs, supports_streaming=True)
    if media_type == "audio":
        return InputMediaAudio(**kwargs)
    return InputMediaDocument(**kwargs)


async def _send_chunk(bot: Bot, chunk: list[dict[str, Any]], caption: str):
    """Returns (sent_messages, media_group_id)."""
    if len(chunk) == 1:
        item = chunk[0]
        common = {"chat_id": config.DB_CHANNEL_ID, "caption": caption}
        ref = _media_ref(item)
        if item["type"] == "photo":
            sent = await bot.send_photo(photo=ref, **common)
        elif item["type"] == "video":
            sent = await bot.send_video(
                video=ref, supports_streaming=True, **common)
        elif item["type"] == "audio":
            sent = await bot.send_audio(audio=ref, **common)
        elif item["type"] == "animation":
            sent = await bot.send_animation(animation=ref, **common)
        else:
            sent = await bot.send_document(document=ref, **common)
        return [sent], sent.media_group_id
    media = [
        _input_media(item, caption if index == 0 else None)
        for index, item in enumerate(chunk)
    ]
    sent_list = await bot.send_media_group(chat_id=config.DB_CHANNEL_ID, media=media)
    group_id = sent_list[0].media_group_id if sent_list else None
    return list(sent_list), group_id


async def _ask_watermark_selection(message: Message, session: dict[str, Any]) -> None:
    session["stage"] = "wm_select"
    videos = sum(1 for i in session["items"] if i["type"] == "video")
    photos = sum(1 for i in session["items"] if i["type"] == "photo")
    rows = []
    if videos:
        rows.append([InlineKeyboardButton(
            text=f"🎬 Sob video-te ({videos}ta)", callback_data="wm_select:video")])
    if photos:
        rows.append([InlineKeyboardButton(
            text=f"🖼 Sob photo-te ({photos}ta)", callback_data="wm_select:photo")])
    if videos and photos:
        rows.append([InlineKeyboardButton(
            text=f"🎬🖼 Video + photo ({videos + photos}ta)",
            callback_data="wm_select:both")])
    rows.append([InlineKeyboardButton(
        text="🔢 Prothom koytate (number dibo)", callback_data="wm_select:first_n")])
    rows.append([InlineKeyboardButton(
        text="❌ Kono tai na", callback_data="wm_select:none")])
    warn = "" if watermark_enabled() else (
        "\n⚠️ <b>watermark.json-e text1/text2 ekhono placeholder</b> — "
        "text na bosale watermark lagbe na, preview asbe.")
    prompt = await message.answer(
        f"{_summary(session)}\n\n💧 <b>Watermark kothay lagbe?</b> Select koro:{warn}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
    session["cleanup_msg_ids"] = [prompt.message_id]


@router.callback_query(F.data.startswith("wm_select:"))
async def cb_wm_select(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    session = sessions.get(uid)
    if not state.is_admin(uid) or not session or session.get("stage") != "wm_select":
        await callback.answer("No pending selection.")
        return
    choice = callback.data.split(":", 1)[1]
    await delete_messages_safe(bot, callback.message.chat.id,
                               session["cleanup_msg_ids"])
    if choice == "first_n":
        media = [i for i in session["items"] if i["type"] in ("video", "photo")]
        session["stage"] = "wm_count"
        await callback.answer("Number likho")
        prompt = await callback.message.answer(
            f"🔢 Prothom koyta media-te watermark lagbe? "
            f"Number likho (1-{len(media)}):")
        session["cleanup_msg_ids"] = [prompt.message_id]
        return
    await callback.answer("Select holo!")
    if choice == "video":
        selected = {n for n, i in enumerate(session["items"]) if i["type"] == "video"}
    elif choice == "photo":
        selected = {n for n, i in enumerate(session["items"]) if i["type"] == "photo"}
    elif choice == "both":
        selected = {n for n, i in enumerate(session["items"])
                    if i["type"] in ("video", "photo")}
    else:
        selected = set()
    await _prepare_and_preview(callback.message, bot, session, selected)


async def _prepare_and_preview(message: Message, bot: Bot,
                               session: dict[str, Any],
                               selected: set[int]) -> None:
    """Render watermark on selected items, then send preview + approve."""
    if session["stage"] == "saving":
        return
    session["stage"] = "saving"
    session["chat_id"] = message.chat.id
    headline = session["headline"]
    progress = await message.answer(
        f"⏳ <b>{esc(headline)}</b>\nPrepare hocche...")
    session["progress_msg_id"] = progress.message_id
    try:
        if selected and not watermark_enabled():
            await progress.edit_text(
                f"⚠️ <b>{esc(headline)}</b>\n"
                "watermark.json-e text1/text2 placeholder, tai watermark "
                "laglo na. Text bosiye redeploy koro.")
            await asyncio.sleep(2)
            selected = set()
        todo = [(n, session["items"][n]) for n in sorted(selected)
                if not session["items"][n].get("watermarked")]
        if todo:
            wm_dir = make_temp_dir("tg_wm_")
            session["temp_dirs"].append(str(wm_dir))
            for vi, (n, item) in enumerate(todo, 1):
                ext = ".mp4" if item["type"] == "video" else ".jpg"
                src = Path(item["local_path"]) if item.get("local_path") \
                    else wm_dir / f"src_{n}{ext}"
                if not item.get("local_path"):
                    await progress.edit_text(
                        f"📥 <b>{esc(headline)}</b>\n"
                        f"{item['type']} {vi}/{len(todo)} download hocche watermark-er jonno...")
                    await download_telegram_file(bot, item["file_id"], src)
                out = wm_dir / f"wm_{n}{ext}"
                if item["type"] == "video":
                    last = [0.0]
                    async def _wm_progress(pct: int, vi=vi):
                        now = time.monotonic()
                        if pct < 100 and now - last[0] < 2.0:
                            return
                        last[0] = now
                        try:
                            await progress.edit_text(
                                f"🎬 <b>{esc(headline)}</b>\n"
                                f"Watermark rendering video {vi}/{len(todo)}... "
                                f"{_bar(pct)} {pct}%")
                        except TelegramAPIError:
                            pass
                    await render_watermark(src, out, progress_cb=_wm_progress)
                else:
                    await progress.edit_text(
                        f"🖼 <b>{esc(headline)}</b>\n"
                        f"Watermark photo {vi}/{len(todo)}...")
                    await asyncio.to_thread(render_photo_watermark, src, out)
                item["local_path"] = str(out)
                item["watermarked"] = True

        # Preview: first selected item, else first media item.
        preview_item = None
        for n in sorted(selected):
            preview_item = session["items"][n]
            break
        if preview_item is None:
            preview_item = next(
                (i for i in session["items"]
                 if i["type"] in ("video", "photo")), session["items"][0])
        caption = (
            f"👀 <b>Preview</b> — {esc(headline)}\n"
            f"{_summary(session)}\n"
            f"💧 Watermark: {len(selected)} item-e\n\n"
            "Thik thakle channel-e pathao:")
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Channel-e pathao",
                                 callback_data="custom_preview:approve"),
            InlineKeyboardButton(text="🚫 Batil",
                                 callback_data="custom_preview:cancel"),
        ]])
        ref = _media_ref(preview_item)
        if preview_item["type"] == "video":
            preview = await bot.send_video(
                chat_id=message.chat.id, video=ref, caption=caption,
                supports_streaming=True, reply_markup=keyboard)
        elif preview_item["type"] == "photo":
            preview = await bot.send_photo(
                chat_id=message.chat.id, photo=ref, caption=caption,
                reply_markup=keyboard)
        else:
            preview = await bot.send_message(
                chat_id=message.chat.id, text=caption, reply_markup=keyboard)
        session["stage"] = "preview"
        session["cleanup_msg_ids"] = [preview.message_id]
        try:
            await progress.edit_text(
                f"👀 <b>{esc(headline)}</b>\nPreview pathano holo — "
                "approve korle channel-e jabe.")
        except TelegramAPIError:
            pass
    except Exception as e:
        logger.exception("Custom prepare/preview failed")
        session["stage"] = "headline"
        try:
            await progress.edit_text(
                f"❌ <b>Prepare failed:</b> <code>{esc(str(e)[:300])}</code>\n"
                "Headline abar pathale retry hobe, or /cancel.")
        except TelegramAPIError:
            pass


@router.callback_query(F.data.startswith("custom_preview:"))
async def cb_custom_preview(callback: CallbackQuery, bot: Bot):
    uid = callback.from_user.id
    session = sessions.get(uid)
    if not state.is_admin(uid) or not session or session.get("stage") != "preview":
        await callback.answer("No pending preview.")
        return
    action = callback.data.split(":", 1)[1]
    if action == "cancel":
        await callback.answer("Batil holo.")
        await delete_messages_safe(bot, callback.message.chat.id,
                                   [callback.message.message_id])
        for d in session.get("temp_dirs", []):
            shutil.rmtree(d, ignore_errors=True)
        sessions[uid] = _new_session()
        await callback.message.answer(
            "🚫 Batil — channel-e kichu jay nai, DB-teo save hoy nai.\n"
            "Notun album-er jonno media pathao, or /mm.")
        return
    await callback.answer("Channel-e pathacchi...")
    # Preview/confirmation message chat theke delete kore dao.
    await delete_messages_safe(bot, callback.message.chat.id,
                               [callback.message.message_id])
    await _upload_album(bot, session, uid)


async def _upload_album(bot: Bot, session: dict[str, Any], uid: int) -> None:
    session["stage"] = "saving"
    headline = session["headline"]
    chunks = session["chunks"] or chunk_media_items(session["items"])
    chat_id = session.get("chat_id")
    progress_id = session.get("progress_msg_id")

    async def edit_progress(text: str) -> None:
        try:
            await bot.edit_message_text(
                chat_id=chat_id, message_id=progress_id, text=text)
        except TelegramAPIError:
            pass

    await edit_progress(f"📤 <b>{esc(headline)}</b>\nAlbum upload + DB save hocche...")
    uploaded_ids: list[int] = []
    try:
        if not config.DB_CHANNEL_ID:
            raise RuntimeError("No DB_CHANNEL_ID configured")
        unique_id = await db.generate_unique_id(7)
        seq_id = await db.next_seq_id()
        total_duration = sum(int(i.get("duration") or 0) for i in session["items"])
        caption = (
            f"<b>{esc(headline)}</b>\n"
            f"ID: <code>{seq_id}</code> | Ref: <code>{unique_id}</code>\n"
            f"Items: {len(session['items'])} | Albums: {len(chunks)}\n"
            f"Duration: {esc(format_duration(total_duration))}"
        )

        if session.get("thumb_use_official"):
            try:
                sent_thumb = await bot.send_photo(
                    chat_id=config.DB_CHANNEL_ID,
                    photo=session["thumb_file_id"],
                    caption=f"CUSTOM THUMB | {unique_id}")
            except Exception as e:
                logger.warning(
                    "Main API thumbnail upload failed (%s); official API fallback.", e)
                official = make_official_bot()
                try:
                    sent_thumb = await official.send_photo(
                        chat_id=config.DB_CHANNEL_ID,
                        photo=session["thumb_file_id"],
                        caption=f"CUSTOM THUMB | {unique_id}")
                finally:
                    await official.session.close()
        else:
            sent_thumb = await bot.send_photo(
                chat_id=config.DB_CHANNEL_ID,
                photo=session["thumb_file_id"],
                caption=f"CUSTOM THUMB | {unique_id}")
        uploaded_ids.append(sent_thumb.message_id)

        message_ids: list[int] = []
        album_maps: list[tuple[str | None, list[int]]] = []
        for index, chunk in enumerate(chunks):
            await edit_progress(
                f"📤 <b>{esc(headline)}</b>\n"
                f"Album {index + 1}/{len(chunks)} sending ({len(chunk)} item)...")
            sent_list, group_id = await _send_chunk(
                bot, chunk, caption if index == 0 else "")
            ids = [m.message_id for m in sent_list]
            uploaded_ids += ids
            message_ids += ids
            if len(ids) > 1:
                album_maps.append((group_id, ids))
            await edit_progress(
                f"⏳ <b>{esc(headline)}</b>\n"
                f"Album {index + 1}/{len(chunks)} uploaded ({len(message_ids)} item)...")

        for group_id, ids in album_maps:
            await db.save_album_map(config.DB_CHANNEL_ID, group_id, ids)

        record = build_custom_record(
            seq_id=seq_id,
            unique_id=unique_id,
            source=session["source"],
            channel_id=config.DB_CHANNEL_ID,
            custom_thumb_msg_id=sent_thumb.message_id,
            thumb_file_id=(sent_thumb.photo[-1].file_id if sent_thumb.photo else session.get("thumb_file_id")),
            message_ids=message_ids,
            album_count=len(chunks),
            items=session["items"],
            headline=headline,
            created_at=datetime.now(timezone.utc),
        )
        await db.save_video_record(record)
        uploaded_ids = []  # saved: keep channel posts

        for d in session.get("temp_dirs", []):
            shutil.rmtree(d, ignore_errors=True)
        sessions[uid] = _new_session()
        # Notun confirmation message (edit na, jate chokhe pore).
        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"✅ <b>Channel-e send hoyeche!</b>\n"
                f"<b>{esc(headline)}</b>\n"
                f"Saved #{seq_id} (<code>{unique_id}</code>) — "
                f"{len(message_ids)} item, {len(chunks)} album."))
        await edit_progress(
            f"✅ <b>Saved #{seq_id}</b> (<code>{unique_id}</code>)\n"
            f"<b>{esc(headline)}</b>\n"
            f"🖼️ {len(message_ids)} item, {len(chunks)} album\n"
            f"Msg IDs: <code>{','.join(str(i) for i in message_ids)}</code>\n\n"
            "Notun album-er jonno media pathao, or /mm.")
    except Exception as e:
        logger.exception("Custom album save failed")
        if uploaded_ids:  # no orphan channel posts
            await delete_messages_safe(bot, config.DB_CHANNEL_ID, uploaded_ids)
        session["stage"] = "preview"
        await edit_progress(
            f"❌ <b>Save failed:</b> <code>{esc(str(e)[:300])}</code>\n"
            "Preview button-e abar ✅ chaple retry hobe, or 🚫 batil.")
