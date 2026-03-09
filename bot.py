"""
bot.py — Entry point for the Telegram SSH Gateway Bot.

Startup sequence
────────────────
1. Validate BOT_TOKEN (config.py raises RuntimeError if missing).
2. Create the Bot and Dispatcher with MemoryStorage (FSM state lives in RAM).
3. Register the handlers router.
4. Start the aiohttp web server (for the SSH Web Terminal Mini App) on
   config.WEB_PORT, bound to 0.0.0.0 so it accepts connections from all
   interfaces (put a reverse proxy / Cloudflare in front for HTTPS).
5. Start aiogram polling — aiogram drives the asyncio event loop; the aiohttp
   server runs on the same loop as an AppRunner background service.

Shutdown sequence
─────────────────
On SIGINT / SIGTERM (Ctrl-C or systemd stop):
• aiogram stops the polling loop.
• on_shutdown() fires:
  - Iterates all active sessions and gracefully closes their SSH connections.
  - Calls session_manager.destroy() for each, which wipes credentials.
  - Closes the aiohttp session used by aiogram's Bot.
• The finally block in main() cleans up the aiohttp AppRunner and site.

This guarantees no SSH connections, credentials, or HTTP listeners leak on
process exit.
"""

import asyncio
import logging
import sys

from aiohttp import web
from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.fsm.storage.memory import MemoryStorage

import config
from handlers import router
from session_manager import session_manager
from web_server import create_app

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout,
)
logging.getLogger("asyncssh").setLevel(logging.WARNING)
logging.getLogger("aiohttp").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)


# ── Lifecycle hooks ───────────────────────────────────────────────────────────

async def on_startup(bot: Bot) -> None:
    """Log bot identity on startup."""
    me = await bot.get_me()
    logger.info(
        "Bot started: @%s (id=%d) | sessions registry initialised",
        me.username,
        me.id,
    )
    logger.info(
        "Config: CMD_TIMEOUT=%ds | SESSION_TIMEOUT=%ds | "
        "CHUNK_SIZE=%d | MAX_OUTPUT=%d | WEB_PORT=%d",
        config.CMD_TIMEOUT,
        config.SESSION_TIMEOUT,
        config.CHUNK_SIZE,
        config.MAX_OUTPUT_CHARS,
        config.WEB_PORT,
    )
    if config.WEB_APP_URL:
        logger.info("Web terminal Mini App URL: %s", config.WEB_APP_URL)
    else:
        logger.warning(
            "WEB_APP_URL is not set — /term command will be unavailable."
        )


async def on_shutdown(bot: Bot) -> None:
    """
    Gracefully close all live SSH connections and wipe credentials on exit.

    We gather all close coroutines and await them concurrently so shutdown
    doesn't take O(n × timeout) time with many active users.
    """
    logger.info("Shutdown signal received — closing all SSH sessions…")

    active_ids = list(session_manager._sessions.keys())

    close_tasks = []
    for user_id in active_ids:
        session = session_manager.get(user_id)
        if session and session.ssh:
            close_tasks.append(session.ssh.close())

    if close_tasks:
        await asyncio.gather(*close_tasks, return_exceptions=True)

    for user_id in active_ids:
        session_manager.destroy(user_id)

    logger.info(
        "Shutdown complete — %d session(s) closed and wiped.", len(active_ids)
    )
    await bot.session.close()


# ── Main ──────────────────────────────────────────────────────────────────────

async def main() -> None:
    bot = Bot(
        token=config.BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )

    dp = Dispatcher(storage=MemoryStorage())
    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)
    dp.include_router(router)

    # ── Start the aiohttp web server ──────────────────────────────────────────
    # AppRunner integrates a standard aiohttp application into the *existing*
    # asyncio event loop, so it runs concurrently with aiogram polling without
    # the need for a separate process or thread.
    app = create_app()
    runner = web.AppRunner(app, access_log=None)   # suppress per-request noise
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=config.WEB_PORT)
    await site.start()
    logger.info("Web terminal server listening on http://0.0.0.0:%d", config.WEB_PORT)

    logger.info("Starting Telegram polling…")
    try:
        await dp.start_polling(bot, drop_pending_updates=True)
    finally:
        # Clean up the web server on exit regardless of how polling stopped
        logger.info("Stopping web server…")
        await runner.cleanup()
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Bot stopped by user.")
