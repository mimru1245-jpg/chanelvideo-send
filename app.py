"""Root file only: mode routing + startup. No feature logic lives here.

  /api     -> api_mode.py    (current app work: preview/approve/queue)
  /custom  -> custom_mode.py (send media -> done -> album -> thumb -> headline)
  /mmbaba  -> custom_mode.py (same album algorithm, source='mmbaba')
  /exit    -> mode off

Each mode file only handles updates while its mode is active for that
admin (state.py), so API and custom work never conflict.
bot.py from the old repo is ignored / not used.
"""
import asyncio
import logging
import sys

from aiohttp import web
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import (
    CallbackQuery,
    ErrorEvent,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

import api_mode
import config
import custom_mode
import db
import state
from utils import cleanup_old_temp_dirs, esc

logging.basicConfig(
    level=config.LOG_LEVEL,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("bot.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("root")
router = Router(name="root")
bot_api_mode = "cloud"


class CompatAiohttpSession(AiohttpSession):
    """Tolerate older Local Bot API getMe responses missing new fields."""

    def check_response(self, bot, method, status_code, content):
        if getattr(method, "__api_method__", None) == "getMe":
            try:
                import json

                data = json.loads(content)
                result = data.get("result")
                if isinstance(result, dict):
                    result.setdefault("needs_inline_query_location", False)
                    result.setdefault("has_topic_sidebar", False)
                    content = json.dumps(data)
            except Exception:
                pass
        return super().check_response(bot, method, status_code, content)


def mode_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🌐 API Mode", callback_data="mode:api"),
            InlineKeyboardButton(text="🖼️ Custom Album", callback_data="mode:custom"),
        ],
        [
            InlineKeyboardButton(text="🎬 MM Baba Album", callback_data="mode:mmbaba"),
            InlineKeyboardButton(text="⏹ Mode Off", callback_data="mode:exit"),
        ],
    ])


async def show_menu(message: Message) -> None:
    mode = state.get_mode(message.from_user.id) or "off"
    await message.answer(
        "<b>Channel Video Send Bot</b>\n"
        f"Current mode: <b>{esc(mode)}</b>\n\n"
        "🌐 <b>/api</b> — API preview / approve / queue\n"
        "🖼️ <b>/custom</b> — media pathao → done → album → thumbnail → headline\n"
        "🎬 <b>/mmbaba</b> — same album algorithm, new DB structure-e save\n"
        "⏹ <b>/exit</b> — mode off, <b>/cancel</b> — current kaj batil\n\n"
        f"Bot API: <code>{esc(bot_api_mode)}</code>",
        reply_markup=mode_keyboard(),
    )


@router.message(Command("start", "menu", "help"))
async def cmd_start(message: Message):
    if not state.is_admin(message.from_user.id):
        await message.answer("Unauthorized.")
        return
    await show_menu(message)


@router.message(Command("api"))
async def cmd_api(message: Message):
    if not state.is_admin(message.from_user.id):
        await message.answer("Unauthorized.")
        return
    custom_mode.clear_session(message.from_user.id)
    await api_mode.activate(message)


@router.message(Command("custom"))
async def cmd_custom(message: Message):
    if not state.is_admin(message.from_user.id):
        await message.answer("Unauthorized.")
        return
    api_mode.clear_workflow(message.from_user.id)
    await custom_mode.activate(message, source="custom")


@router.message(Command("mmbaba"))
async def cmd_mmbaba(message: Message):
    if not state.is_admin(message.from_user.id):
        await message.answer("Unauthorized.")
        return
    api_mode.clear_workflow(message.from_user.id)
    await custom_mode.activate(message, source="mmbaba")


@router.message(Command("exit", "stop"))
async def cmd_exit(message: Message):
    if not state.is_admin(message.from_user.id):
        return
    uid = message.from_user.id
    state.set_mode(uid, None)
    api_mode.clear_workflow(uid)
    custom_mode.clear_session(uid)
    await message.answer("⏹ Mode off. /api, /custom or /mmbaba diye abar ON koro.")


@router.message(Command("cancel"))
async def cmd_cancel(message: Message):
    if not state.is_admin(message.from_user.id):
        return
    uid = message.from_user.id
    mode = state.get_mode(uid)
    api_mode.clear_workflow(uid)
    custom_mode.clear_session(uid)
    if mode == "custom":
        # stay in custom mode with a fresh empty session
        custom_mode.sessions[uid] = custom_mode._new_session("custom")
        await message.answer("Batil holo. Notun album-er jonno media pathao, or /exit.")
    else:
        await message.answer("Batil holo.")


@router.callback_query(F.data.startswith("mode:"))
async def cb_mode(callback: CallbackQuery):
    uid = callback.from_user.id
    if not state.is_admin(uid):
        await callback.answer("Unauthorized.", show_alert=True)
        return
    choice = callback.data.split(":", 1)[1]
    await callback.answer(f"Mode: {choice}")
    if choice == "api":
        custom_mode.clear_session(uid)
        await api_mode.activate(callback.message)
    elif choice in ("custom", "mmbaba"):
        api_mode.clear_workflow(uid)
        await custom_mode.activate(callback.message, source=choice)
    else:
        state.set_mode(uid, None)
        api_mode.clear_workflow(uid)
        custom_mode.clear_session(uid)
        await callback.message.answer("⏹ Mode off.")


@router.error()
async def global_error(event: ErrorEvent):
    logger.exception("Unhandled exception: %s", event.exception)
    if event.update.callback_query:
        try:
            await event.update.callback_query.answer(
                "An internal error occurred.", show_alert=True
            )
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Health server (Render) + bot creation with Local API fallback
# ---------------------------------------------------------------------------
async def handle_health(_request: web.Request) -> web.Response:
    mongo_ok = await db.ping()
    return web.json_response(
        {
            "status": "ok" if mongo_ok else "degraded",
            "mongo": "connected" if mongo_ok else "error",
            "collection": config.VIDEOS_COLLECTION,
            "bot_api": bot_api_mode,
            "api_queue": {
                "done": api_mode.queue_stats["done"],
                "failed": api_mode.queue_stats["failed"],
                "pending": len(api_mode.queued_slugs),
            },
        },
        status=200 if mongo_ok else 503,
    )


async def start_http_server() -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, host="0.0.0.0", port=config.PORT).start()
    logger.info("Health server on 0.0.0.0:%s (/health)", config.PORT)
    return runner


async def create_bot() -> Bot:
    global bot_api_mode
    if config.BOT_API_URL:
        local_bot = None
        try:
            server = TelegramAPIServer.from_base(
                config.BOT_API_URL, is_local=config.BOT_API_IS_LOCAL
            )
            local_bot = Bot(
                token=config.BOT_TOKEN,
                session=CompatAiohttpSession(api=server, timeout=config.BOT_API_TIMEOUT),
                default=DefaultBotProperties(parse_mode=ParseMode.HTML),
            )
            me = await local_bot.get_me()
            bot_api_mode = "local"
            logger.info("Local Bot API: %s (@%s)", config.BOT_API_URL, me.username)
            return local_bot
        except Exception as e:
            logger.warning("Local Bot API failed (%s); using cloud API.", e)
            if local_bot is not None:
                try:
                    await local_bot.session.close()
                except Exception:
                    pass
    bot_api_mode = "cloud"
    logger.info("Using Telegram Cloud Bot API (50 MB upload limit).")
    return Bot(
        token=config.BOT_TOKEN,
        session=CompatAiohttpSession(timeout=config.BOT_API_TIMEOUT),
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )


async def main() -> None:
    if not config.BOT_TOKEN:
        logger.error("Missing BOT_TOKEN in environment/.env")
        return
    if not config.API_BASE_URL:
        logger.warning("API_BASE_URL not set: /api mode will fail, custom mode works.")
    cleanup_old_temp_dirs()
    await db.init_mongo()
    http_runner = await start_http_server()
    bot = await create_bot()

    dp = Dispatcher()
    dp.include_router(router)          # root mode commands first
    dp.include_router(custom_mode.router)
    dp.include_router(api_mode.router)
    worker = asyncio.create_task(api_mode.queue_worker(bot))

    logger.info(
        "Bot starting (api=%s, admins=%s, channel=%s)...",
        bot_api_mode, sorted(config.ADMIN_IDS), config.DB_CHANNEL_ID,
    )
    try:
        await dp.start_polling(bot)
    finally:
        worker.cancel()
        try:
            await worker
        except asyncio.CancelledError:
            pass
        await bot.session.close()
        await http_runner.cleanup()
        db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot stopped by user.")
