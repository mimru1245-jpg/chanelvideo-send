"""Local Bot API server failure handling, in chat.

When the configured local Bot API server fails (at startup or during
upload/download), admins get a message with Retest / Continue on
cloud buttons and can paste a new server URL in chat. A working URL
is saved in MongoDB (settings collection), overrides env BOT_API_URL
at startup, and the process restarts so the bot reconnects in local
mode. After restart admins get a confirmation.

Supported URL forms: https://domain, http://host:8081,
http://service.railway.internal:8081
"""
import asyncio
import logging
import os
import re
import sys
import time
from urllib.parse import urlparse

from aiogram import Bot, F, Router
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

import config
import db
import state
from utils import esc

logger = logging.getLogger("local_api")
router = Router(name="local_api")

# Admins we are waiting on for a pasted URL.
_pending_admins: set[int] = set()
_last_notify_at = 0.0
_NOTIFY_COOLDOWN = 120.0  # seconds between failure broadcasts

_URL_RE = re.compile(r"^https?://[^\s/$.?#][^\s]*$", re.IGNORECASE)


def normalize_url(raw: str) -> str | None:
    """Return a clean base URL or None if the text is not a usable URL."""
    text = (raw or "").strip().strip("<>").rstrip("/")
    if not _URL_RE.match(text):
        return None
    parsed = urlparse(text)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return None
    # Base URL only: drop any path/query the admin pasted by mistake
    # (e.g. .../bot<token>/getMe) so the token never gets stored.
    netloc = parsed.hostname
    if parsed.port:
        netloc = f"{netloc}:{parsed.port}"
    return f"{parsed.scheme}://{netloc}"


def _safe_error(error: object) -> str:
    """Error text with the bot token removed, safe for chat/logs."""
    text = str(error)
    if config.BOT_TOKEN:
        text = text.replace(config.BOT_TOKEN, "<token>")
    return text[:300]


async def test_local_server(url: str, timeout: float = 15.0) -> dict:
    """Test a local Bot API server.

    Returns {api_ok, cache_ok, error}. api_ok = getMe answered ok.
    cache_ok = the /file/ download route answered with Telegram-style
    JSON (404 for the fake test file), meaning cached-file downloads
    are served by this server. The token is never returned/logged.
    """
    import httpx

    result = {"api_ok": False, "cache_ok": False, "error": ""}
    token = config.BOT_TOKEN
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.get(f"{url}/bot{token}/getMe")
            try:
                data = resp.json()
            except Exception:
                data = {}
            if resp.status_code == 200 and data.get("ok"):
                result["api_ok"] = True
            else:
                result["error"] = (
                    f"getMe HTTP {resp.status_code}: "
                    f"{data.get('description') or resp.text[:120]}")
                return result
            cache_resp = await client.get(
                f"{url}/file/bot{token}/__cache_test__")
            try:
                cache_data = cache_resp.json()
            except Exception:
                cache_data = {}
            # A real telegram-bot-api server answers JSON 404 for a
            # missing cached file. HTML / other = route not served.
            result["cache_ok"] = (
                cache_resp.status_code == 404
                and cache_data.get("ok") is False)
            if not result["cache_ok"]:
                result["error"] = (
                    f"file-cache route HTTP {cache_resp.status_code} "
                    "(expected Telegram JSON 404)")
    except Exception as e:
        result["error"] = _safe_error(e)
    return result


def _report(url: str, result: dict) -> str:
    api = "✅ API OK" if result["api_ok"] else "❌ API failed"
    cache = "✅ File cache OK" if result["cache_ok"] else "⚠️ File cache not OK"
    lines = [f"<code>{esc(url)}</code>", f"{api} · {cache}"]
    if result.get("error"):
        lines.append(f"<code>{esc(_safe_error(result['error']))}</code>")
    if result["api_ok"] and not result["cache_ok"]:
        lines.append("Downloads will use the official API fallback.")
    return "\n".join(lines)


def _failure_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🔄 Retest old URL",
                             callback_data="localapi:retest"),
        InlineKeyboardButton(text="☁️ Continue on cloud",
                             callback_data="localapi:cloud"),
    ]])


async def notify_failure(bot: Bot, error: object, force: bool = False) -> None:
    """Tell all admins the local server failed; ask for a new URL."""
    global _last_notify_at
    now = time.monotonic()
    if not force and now - _last_notify_at < _NOTIFY_COOLDOWN:
        return
    _last_notify_at = now
    old_url = config.BOT_API_URL or "(not set)"
    text = (
        "⚠️ <b>Local server failed:</b> "
        f"<code>{esc(_safe_error(error))}</code>\n"
        f"Old URL: <code>{esc(old_url)}</code>\n\n"
        "Or paste a new local server URL in this chat."
    )
    for admin_id in config.ADMIN_IDS:
        _pending_admins.add(admin_id)
        try:
            await bot.send_message(admin_id, text,
                                   reply_markup=_failure_keyboard())
        except Exception as e:
            logger.warning("Local-server failure notice to %s failed: %s",
                           admin_id, _safe_error(e))


def looks_like_local_failure(error: object) -> bool:
    """Heuristic: is this upload/download error a local-server problem?"""
    if not config.BOT_API_URL:
        return False
    text = str(error).lower()
    markers = (
        "request entity too large", "cannot connect", "connection",
        "name or service not known", "timed out", "timeout",
        "clientconnector", "server disconnected", "502", "503", "504",
        "404", "not found",
    )
    return any(m in text for m in markers)


async def maybe_notify_failure(bot: Bot, error: object) -> None:
    if looks_like_local_failure(error):
        await notify_failure(bot, error)


async def _apply_working_url(bot: Bot, url: str, result: dict) -> None:
    """Save URL, tell admins, restart so the bot reconnects locally."""
    await db.set_setting("bot_api_url", url)
    await db.set_setting("pending_local_confirm", True)
    config.BOT_API_URL = url
    _pending_admins.clear()
    text = (
        "✅ <b>Local server test passed.</b>\n"
        f"{_report(url, result)}\n\n"
        "Saved. Restarting the bot to reconnect in local mode..."
    )
    for admin_id in config.ADMIN_IDS:
        try:
            await bot.send_message(admin_id, text)
        except Exception:
            pass
    logger.info("Local server URL updated from chat; restarting process.")
    await asyncio.sleep(1)
    os.execv(sys.executable, [sys.executable] + sys.argv)


async def _test_and_apply(message: Message, bot: Bot, url: str) -> None:
    status = await message.answer(f"🔄 Testing local server...\n<code>{esc(url)}</code>")
    result = await test_local_server(url)
    if result["api_ok"]:
        try:
            await status.edit_text(
                "✅ <b>Local server test passed.</b>\n" + _report(url, result))
        except Exception:
            pass
        await _apply_working_url(bot, url, result)
        return
    _pending_admins.add(message.from_user.id)
    try:
        await status.edit_text(
            "❌ <b>That local server URL did not work.</b>\n"
            + _report(url, result)
            + "\n\nPaste another local server URL in this chat, "
              "or continue on cloud.",
            reply_markup=_failure_keyboard())
    except Exception:
        pass


@router.callback_query(F.data == "localapi:retest")
async def cb_retest(callback: CallbackQuery, bot: Bot):
    if not state.is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    old_url = config.BOT_API_URL
    if not old_url:
        await callback.answer("No old URL saved. Paste a new URL in chat.",
                              show_alert=True)
        _pending_admins.add(callback.from_user.id)
        return
    await callback.answer("Retesting old URL...")
    await _test_and_apply(callback.message, bot, old_url)


@router.callback_query(F.data == "localapi:cloud")
async def cb_cloud(callback: CallbackQuery, bot: Bot):
    if not state.is_admin(callback.from_user.id):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    _pending_admins.discard(callback.from_user.id)
    await callback.answer("Continuing on cloud.")
    try:
        await callback.message.edit_text(
            "☁️ Continuing on Telegram cloud API "
            "(50 MB upload limit). The bot will ask again if the "
            "local server is needed and fails.")
    except Exception:
        pass


@router.message(F.text, F.func(
    lambda m: bool(m.from_user) and m.from_user.id in _pending_admins
    and state.is_admin(m.from_user.id)
    and normalize_url(m.text or "") is not None))
async def handle_pasted_url(message: Message, bot: Bot):
    url = normalize_url(message.text or "")
    if url:
        await _test_and_apply(message, bot, url)
