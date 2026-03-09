"""
handlers.py — aiogram 3.x routers for all bot commands and messages.

How the conversation flow works
────────────────────────────────
We use aiogram's FSM (Finite State Machine) to collect SSH credentials one
field at a time through a Telegram conversation:

    /connect
        → Bot: "Enter host IP or hostname"     [state: AwaitingHost]
        → User types "192.168.1.10"
        → Bot: "Enter port (default 22)"       [state: AwaitingPort]
        → User types "22"
        → Bot: "Enter username"                [state: AwaitingUsername]
        → User types "root"
        → Bot: "Enter password"                [state: AwaitingPassword]
        → User types "s3cr3t"                  (message is deleted immediately)
        → Bot attempts SSH; on success:        [state: Connected]
        → User types any text → executed as SSH command

Session isolation
─────────────────
Every handler extracts `user_id = message.from_user.id`.  The SessionManager
singleton stores all state keyed by user_id.  There is zero cross-user sharing.

Security
────────
• Only users listed in config.ALLOWED_USER_IDS may interact with the bot.
  If the list is empty, ALL users are allowed (open mode).
• Password messages are deleted from the Telegram chat immediately after
  reading so they don't linger in the user's chat history.
• No credentials are written to logs — we only log user_id.
• User input (commands) is forwarded wholesale to the remote SSH shell; it is
  never evaluated locally.

Handler ordering — IMPORTANT
─────────────────────────────
In aiogram 3.x, handler registration order determines priority when multiple
handlers could match the same message.  Command handlers (Command("term"))
MUST be registered BEFORE the F.text catch-all to avoid the catch-all
intercepting slash commands that arrive in the CONNECTED state.

Web terminal
────────────
On successful SSH connection, a persistent ReplyKeyboardMarkup with a WebApp
button is sent.  The button opens the xterm.js terminal at WEB_APP_URL with
no token — authentication is handled by Telegram's native initData HMAC flow.
"""

from __future__ import annotations

import asyncio
import html
import logging
import time

import asyncssh
from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramRetryAfter
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
    WebAppInfo,
)

import config
from session_manager import State as SessState
from session_manager import session_manager
from ssh_client import SSHSession
from utils import send_output

logger = logging.getLogger(__name__)

router = Router()

# ── Streaming / display constants ─────────────────────────────────────────────
_CMD_RUN_TIMEOUT: int = 3600    # 1-hour hard timeout for live-streamed commands
_EDIT_INTERVAL: float = 2.0     # minimum seconds between Telegram message edits
_LIVE_TAIL_CHARS: int = 3000    # max chars shown in the live view

# ── Inline keyboard: Ctrl+C button ───────────────────────────────────────────
_CTRL_C_KEYBOARD = InlineKeyboardMarkup(
    inline_keyboard=[
        [InlineKeyboardButton(text="🛑 Ctrl+C  (Stop)", callback_data="send_ctrl_c")]
    ]
)


def _make_term_keyboard() -> ReplyKeyboardMarkup | None:
    """
    Build the persistent bottom-bar keyboard with the Web Terminal button.

    Returns None when WEB_APP_URL is not configured so callers can skip
    sending the keyboard without conditional imports.
    """
    if not config.WEB_APP_URL:
        return None
    return ReplyKeyboardMarkup(
        keyboard=[[
            KeyboardButton(
                text="🖥  Open Terminal",
                web_app=WebAppInfo(url=config.WEB_APP_URL),
            )
        ]],
        resize_keyboard=True,
        input_field_placeholder="Type a shell command…",
    )


# ── FSM States ────────────────────────────────────────────────────────────────
class ConnectFSM(StatesGroup):
    awaiting_host = State()
    awaiting_port = State()
    awaiting_username = State()
    awaiting_password = State()


# ── Access control ────────────────────────────────────────────────────────────

def _is_allowed(user_id: int) -> bool:
    if not config.ALLOWED_USER_IDS:
        return True
    return user_id in config.ALLOWED_USER_IDS


# ── Live-display helpers ──────────────────────────────────────────────────────

def _build_live_message(command: str, output: str) -> str:
    """
    Build the HTML body for the live-updating "running" Telegram message.
    Shows a tail of *output* (at most _LIVE_TAIL_CHARS characters).
    """
    truncated = len(output) > _LIVE_TAIL_CHARS
    tail = output[-_LIVE_TAIL_CHARS:] if truncated else output

    header = f"⏳ <b>Running:</b> <code>{html.escape(command)}</code>"
    if truncated:
        header += f"\n<i>[ … showing last {_LIVE_TAIL_CHARS} chars … ]</i>"

    if tail.strip():
        return f"{header}\n\n<pre>{html.escape(tail)}</pre>"
    return f"{header}\n\n<i>Starting…</i>"


async def _safe_edit(
    msg: Message,
    text: str,
    *,
    markup: InlineKeyboardMarkup | None,
) -> float:
    """
    Edit *msg* with *text* (HTML parse mode).  Returns the monotonic time to
    use as the new last_edit_time; backs off after a FloodWait.
    """
    try:
        await msg.edit_text(text, parse_mode="HTML", reply_markup=markup)
    except TelegramRetryAfter as exc:
        logger.warning("FloodWait — backing off edits for %ds", exc.retry_after)
        return time.monotonic() + exc.retry_after
    except Exception:
        pass
    return time.monotonic()


# ── Auto-disconnect helper ────────────────────────────────────────────────────

async def _auto_disconnect(user_id: int, bot: Bot) -> None:
    """Called by the inactivity timer; gracefully closes SSH and notifies user."""
    logger.info("Auto-disconnecting user %d due to inactivity", user_id)
    session = session_manager.get(user_id)
    if session and session.ssh:
        asyncio.create_task(session.ssh.close())
    session_manager.destroy(user_id)

    try:
        await bot.send_message(
            user_id,
            "⏱ You have been automatically disconnected due to inactivity "
            f"({config.SESSION_TIMEOUT // 60} minutes).\n"
            "Use /connect to start a new session.",
            reply_markup=ReplyKeyboardRemove(),
        )
    except Exception as exc:
        logger.warning("Could not notify user %d of auto-disconnect: %s", user_id, exc)


# ── /start ────────────────────────────────────────────────────────────────────

@router.message(Command("start"))
async def cmd_start(message: Message) -> None:
    """Welcome message and quick-start guide."""
    if not _is_allowed(message.from_user.id):
        return

    await message.reply(
        "👋 <b>SSH Gateway Bot</b>\n\n"
        "This bot lets you connect to your remote SSH server through Telegram.\n\n"
        "<b>Commands:</b>\n"
        "  /connect — Start a new SSH session\n"
        "  /disconnect — Close the current SSH session\n"
        "  /status — Show your current session status\n"
        "  /term — Open the web terminal (Mini App)\n\n"
        "Once connected, send any text and it will be executed as a shell command "
        "on your remote server.\n\n"
        "⚠️ Your credentials are kept only in RAM and wiped when you disconnect.",
        parse_mode="HTML",
    )


# ── /status ───────────────────────────────────────────────────────────────────

@router.message(Command("status"))
async def cmd_status(message: Message) -> None:
    """Report the current session state for this user."""
    if not _is_allowed(message.from_user.id):
        return

    user_id = message.from_user.id
    session = session_manager.get(user_id)

    if session is None or session.state == SessState.IDLE:
        await message.reply("📭 No active session.  Use /connect to start one.")
    elif session.state == SessState.CONNECTED:
        alive = session.ssh and session.ssh.is_alive
        icon = "🟢" if alive else "🔴"
        await message.reply(
            f"{icon} <b>Connected</b>\n"
            f"Host: <code>{html.escape(session.host)}:{session.port}</code>\n"
            f"User: <code>{html.escape(session.username)}</code>",
            parse_mode="HTML",
        )
    else:
        await message.reply("🔄 Waiting for connection credentials…")


# ── /connect — FSM entry point ────────────────────────────────────────────────

@router.message(Command("connect"))
async def cmd_connect(message: Message, state: FSMContext) -> None:
    """Begin the credential-collection FSM."""
    if not _is_allowed(message.from_user.id):
        return

    user_id = message.from_user.id
    session = session_manager.get(user_id)

    if session and session.state == SessState.CONNECTED:
        await message.reply(
            "⚠️ You already have an active SSH session.\n"
            "Use /disconnect first, then /connect again."
        )
        return

    await state.clear()
    sess = session_manager.get_or_create(user_id)
    sess.state = SessState.AWAITING_HOST

    await state.set_state(ConnectFSM.awaiting_host)
    await message.reply(
        "🔌 <b>New SSH Session</b>\n\n"
        "Step 1/4 — Enter the <b>hostname or IP address</b> of your remote server:",
        parse_mode="HTML",
    )


# ── FSM Step 1: Host ──────────────────────────────────────────────────────────

@router.message(ConnectFSM.awaiting_host)
async def fsm_host(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id
    host = message.text.strip() if message.text else ""

    if not host:
        await message.reply("❌ Host cannot be empty.  Please enter a hostname or IP:")
        return

    session = session_manager.get_or_create(user_id)
    session.host = host
    session.state = SessState.AWAITING_PORT

    await state.set_state(ConnectFSM.awaiting_port)
    await message.reply(
        "Step 2/4 — Enter the <b>SSH port</b> (send <code>22</code> for default):",
        parse_mode="HTML",
    )


# ── FSM Step 2: Port ──────────────────────────────────────────────────────────

@router.message(ConnectFSM.awaiting_port)
async def fsm_port(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id
    raw = (message.text or "").strip()

    try:
        port = int(raw) if raw else 22
        if not (1 <= port <= 65535):
            raise ValueError
    except ValueError:
        await message.reply("❌ Invalid port.  Enter a number between 1 and 65535:")
        return

    session = session_manager.get_or_create(user_id)
    session.port = port
    session.state = SessState.AWAITING_USERNAME

    await state.set_state(ConnectFSM.awaiting_username)
    await message.reply("Step 3/4 — Enter your <b>SSH username</b>:", parse_mode="HTML")


# ── FSM Step 3: Username ──────────────────────────────────────────────────────

@router.message(ConnectFSM.awaiting_username)
async def fsm_username(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id
    username = (message.text or "").strip()

    if not username:
        await message.reply("❌ Username cannot be empty:")
        return

    session = session_manager.get_or_create(user_id)
    session.username = username
    session.state = SessState.AWAITING_PASSWORD

    await state.set_state(ConnectFSM.awaiting_password)
    await message.reply(
        "Step 4/4 — Enter your <b>SSH password</b>:\n"
        "<i>(Your message will be deleted immediately for security.)</i>",
        parse_mode="HTML",
    )


# ── FSM Step 4: Password + Connect ───────────────────────────────────────────

@router.message(ConnectFSM.awaiting_password)
async def fsm_password(message: Message, state: FSMContext, bot: Bot) -> None:
    """
    Receive the password, attempt SSH connection, then wipe the FSM state.

    On success, a ReplyKeyboardMarkup with the WebApp terminal button is sent
    so the user always has one-tap access to the interactive terminal.
    """
    user_id = message.from_user.id
    session = session_manager.get_or_create(user_id)

    # Delete the password message from the chat immediately
    try:
        await bot.delete_message(message.chat.id, message.message_id)
    except Exception:
        pass

    password = (message.text or "").strip()
    if not password:
        await message.answer("❌ Password cannot be empty.  Please try /connect again.")
        await state.clear()
        session_manager.destroy(user_id)
        return

    session.password = password
    await state.clear()

    connecting_msg = await message.answer(
        f"🔄 Connecting to <code>{html.escape(session.host)}:{session.port}</code>"
        f" as <code>{html.escape(session.username)}</code>…",
        parse_mode="HTML",
    )

    try:
        ssh = await SSHSession.create(
            host=session.host,
            port=session.port,
            username=session.username,
            password=session.password,
        )
        session.ssh = ssh
        session.state = SessState.CONNECTED

        session.reset_timer(
            lambda uid: asyncio.create_task(_auto_disconnect(uid, bot))
        )

        await connecting_msg.edit_text(
            f"✅ <b>Connected!</b>\n"
            f"Host: <code>{html.escape(session.host)}:{session.port}</code>\n"
            f"User: <code>{html.escape(session.username)}</code>\n\n"
            f"Send any command to execute it on the remote server.\n"
            f"Type /disconnect to close the session.\n"
            f"<i>Inactivity timeout: {config.SESSION_TIMEOUT // 60} min</i>",
            parse_mode="HTML",
        )

        # ── Send the persistent terminal keyboard ─────────────────────────
        # The ReplyKeyboardMarkup appears as a permanent bottom bar in the
        # chat.  The WebApp button opens the xterm.js terminal directly —
        # no token required; Telegram handles authentication via initData.
        term_keyboard = _make_term_keyboard()
        if term_keyboard:
            await message.answer(
                "🖥 Tap <b>Open Terminal</b> below for a full interactive shell\n"
                "<i>(nano, htop, sudo, and all TUI programs supported)</i>",
                parse_mode="HTML",
                reply_markup=term_keyboard,
            )

    except asyncssh.PermissionDenied:
        session_manager.destroy(user_id)
        await connecting_msg.edit_text(
            "❌ <b>Authentication failed.</b>\n"
            "Check your username and password, then try /connect again.",
            parse_mode="HTML",
        )

    except (asyncssh.ConnectionLost, asyncssh.DisconnectError, OSError) as exc:
        session_manager.destroy(user_id)
        await connecting_msg.edit_text(
            f"❌ <b>Could not reach the server.</b>\n"
            f"<code>{html.escape(type(exc).__name__)}: {html.escape(str(exc))}</code>\n\n"
            f"Check the host/port and try /connect again.",
            parse_mode="HTML",
        )

    except asyncio.TimeoutError:
        session_manager.destroy(user_id)
        await connecting_msg.edit_text(
            "❌ <b>Connection timed out.</b>\n"
            "The server did not respond within 15 seconds.\n"
            "Try /connect again.",
            parse_mode="HTML",
        )

    except Exception as exc:
        logger.exception("Unexpected error during SSH connect for user %d", user_id)
        session_manager.destroy(user_id)
        await connecting_msg.edit_text(
            f"❌ <b>Unexpected error:</b> <code>{html.escape(str(exc))}</code>\n"
            "Please try /connect again.",
            parse_mode="HTML",
        )


# ── /disconnect ───────────────────────────────────────────────────────────────

@router.message(Command("disconnect"))
async def cmd_disconnect(message: Message, state: FSMContext) -> None:
    """Gracefully close the SSH connection and wipe all credentials."""
    if not _is_allowed(message.from_user.id):
        return

    user_id = message.from_user.id
    session = session_manager.get(user_id)

    await state.clear()

    if session is None or session.state == SessState.IDLE:
        await message.reply("📭 You don't have an active session.")
        return

    host = session.host

    if session.ssh:
        asyncio.create_task(session.ssh.close())

    session_manager.destroy(user_id)

    await message.reply(
        f"✅ Disconnected from <code>{html.escape(host)}</code>.\n"
        "All credentials have been wiped from memory.\n"
        "Use /connect to start a new session.",
        parse_mode="HTML",
        reply_markup=ReplyKeyboardRemove(),   # hide the terminal keyboard
    )
    logger.info("User %d disconnected", user_id)


# ── /term — Web Terminal (Telegram Mini App) ──────────────────────────────────
#
# IMPORTANT: this handler is registered BEFORE @router.message(F.text).
# In aiogram 3.x, registration order determines priority for overlapping
# filters.  If /term were registered after F.text, the catch-all would
# intercept /term when the FSM has no active state (i.e. when CONNECTED).
#
@router.message(Command("term"))
async def cmd_term(message: Message) -> None:
    """
    Send the WebApp terminal button.

    With the persistent ReplyKeyboardMarkup shown after /connect, users
    already have the button at all times.  This command is a fallback for
    users who dismissed the keyboard or want to refresh it.
    """
    if not _is_allowed(message.from_user.id):
        return

    user_id = message.from_user.id
    session = session_manager.get(user_id)

    if session is None or session.state != SessState.CONNECTED:
        await message.reply("📭 No active SSH session.  Use /connect first.")
        return

    if not session.ssh or not session.ssh.is_alive:
        session_manager.destroy(user_id)
        await message.reply("❌ SSH connection was lost.\nUse /connect to reconnect.")
        return

    if not config.WEB_APP_URL:
        await message.reply(
            "❌ <b>WEB_APP_URL is not configured.</b>\n\n"
            "Add it to your <code>.env</code>:\n"
            "<pre>WEB_APP_URL=https://your-domain.example.com</pre>",
            parse_mode="HTML",
        )
        return

    term_keyboard = _make_term_keyboard()
    await message.reply(
        "🖥 <b>Web Terminal</b>\n\n"
        f"Host: <code>{html.escape(session.host)}:{session.port}</code>\n"
        f"User: <code>{html.escape(session.username)}</code>\n\n"
        "Tap <b>Open Terminal</b> to launch the interactive shell.",
        parse_mode="HTML",
        reply_markup=term_keyboard,
    )


# ── Text message → SSH command (with live streaming) ─────────────────────────
#
# This handler is the catch-all for plain text.  It MUST be registered AFTER
# all Command handlers to avoid swallowing slash commands.
#
@router.message(F.text)
async def handle_command(message: Message, bot: Bot) -> None:
    """
    Forward any non-command text to the user's live SSH shell and stream
    the output back in real time.
    """
    if not _is_allowed(message.from_user.id):
        return

    user_id = message.from_user.id
    session = session_manager.get(user_id)

    if session is None or session.state != SessState.CONNECTED:
        await message.reply(
            "📭 You are not connected to any SSH server.\n"
            "Use /connect to start a session."
        )
        return

    if not session.ssh or not session.ssh.is_alive:
        session_manager.destroy(user_id)
        await message.reply(
            "❌ Your SSH connection was lost.\n"
            "Use /connect to reconnect."
        )
        return

    command = message.text.strip()
    if not command:
        return

    await bot.send_chat_action(message.chat.id, "typing")

    running_msg = await message.reply(
        _build_live_message(command, ""),
        parse_mode="HTML",
        reply_markup=_CTRL_C_KEYBOARD,
    )

    output_parts: list[str] = []
    display_parts: list[str] = []
    last_edit_time: float = 0.0
    final_exit_code: int = 0

    try:
        async for new_chunk, is_done, exit_code in session.ssh.stream_command(
            command, timeout=_CMD_RUN_TIMEOUT
        ):
            if new_chunk:
                output_parts.append(new_chunk)
                display_parts.append(new_chunk)

            final_exit_code = exit_code
            now = time.monotonic()
            should_edit = is_done or (
                now - last_edit_time >= _EDIT_INTERVAL and output_parts
            )

            if should_edit:
                live_text = _build_live_message(command, "".join(display_parts))
                markup = None if is_done else _CTRL_C_KEYBOARD
                last_edit_time = await _safe_edit(running_msg, live_text, markup=markup)

            if is_done:
                break

    except asyncssh.ConnectionLost:
        session_manager.destroy(user_id)
        try:
            await running_msg.delete()
        except Exception:
            pass
        await message.reply(
            "❌ The SSH connection was lost.\n"
            "Use /connect to reconnect."
        )
        return

    except Exception as exc:
        logger.exception("Error streaming command for user %d", user_id)
        try:
            await running_msg.delete()
        except Exception:
            pass
        await message.reply(
            f"❌ Error executing command:\n"
            f"<code>{html.escape(str(exc))}</code>",
            parse_mode="HTML",
        )
        return

    session.reset_timer(
        lambda uid: asyncio.create_task(_auto_disconnect(uid, bot))
    )

    try:
        await running_msg.delete()
    except Exception:
        pass

    full_output = "".join(output_parts)
    await send_output(message, full_output, final_exit_code, bot)


# ── Ctrl+C callback query handler ─────────────────────────────────────────────

@router.callback_query(F.data == "send_ctrl_c")
async def cb_send_ctrl_c(query: CallbackQuery, bot: Bot) -> None:
    """
    Handle the [🛑 Ctrl+C] inline button press.

    Calls send_interrupt() which sends SIGINT directly to the remote shell's
    stdin, bypassing the command lock so the interrupt lands immediately even
    while stream_command() is blocked reading stdout.
    """
    user_id = query.from_user.id

    if not _is_allowed(user_id):
        await query.answer("⛔ Not authorised.", show_alert=True)
        return

    session = session_manager.get(user_id)

    if session is None or session.state != SessState.CONNECTED:
        await query.answer("📭 No active SSH session.", show_alert=True)
        return

    if not session.ssh or not session.ssh.is_alive:
        await query.answer("❌ SSH connection is not alive.", show_alert=True)
        return

    await session.ssh.send_interrupt()
    logger.info("User %d sent manual SIGINT via Ctrl+C button", user_id)

    await query.answer("🛑 Ctrl+C sent — stopping command…")
