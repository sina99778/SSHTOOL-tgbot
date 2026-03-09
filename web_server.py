"""
web_server.py — aiohttp web application for the SSH Web Terminal (Telegram Mini App).

Authentication
──────────────
The token-based system has been replaced with Telegram's native WebApp
authentication.  When the xterm.js page loads, it sends the Telegram-provided
`window.Telegram.WebApp.initData` string as the very first WebSocket message:

    {"type": "auth", "initData": "<url-encoded string>"}

The server validates this string using the HMAC-SHA256 algorithm specified in
Telegram's official Web App documentation:

    1. Parse initData as a URL query string.
    2. Extract and remove the `hash` field.
    3. Sort the remaining key=value pairs alphabetically.
    4. Join them with newline characters to form data_check_string.
    5. Derive a secret key:
           secret_key = HMAC-SHA256(key=b"WebAppData", msg=BOT_TOKEN)
    6. Compute the expected hash:
           expected = HMAC-SHA256(key=secret_key, msg=data_check_string)
    7. Compare expected == received hash (constant-time).
    8. Reject initData older than 1 hour (auth_date check).

On success, the validated `user.id` is used to look up the active SSHSession.
A fresh PTY process is opened on the existing connection and bridged.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
import urllib.parse
from pathlib import Path

import aiohttp
from aiohttp import web

import config
from session_manager import session_manager

logger = logging.getLogger(__name__)

# ── Static files ──────────────────────────────────────────────────────────────
_STATIC_DIR = Path(__file__).parent / "static"


# ── Telegram initData validation ──────────────────────────────────────────────

def _validate_init_data(init_data: str) -> int | None:
    """
    Validate Telegram WebApp initData and return the user_id on success.

    Returns None if the signature is invalid, the data is malformed, or the
    auth_date is more than 1 hour old (replay-attack defence).
    """
    try:
        # Parse as URL-encoded query string
        params = dict(urllib.parse.parse_qsl(init_data, keep_blank_values=True))

        received_hash = params.pop("hash", None)
        if not received_hash:
            logger.warning("initData missing 'hash' field")
            return None

        # Build the data-check string (sorted key=value pairs joined by \n)
        data_check_string = "\n".join(
            f"{k}={v}" for k, v in sorted(params.items())
        )

        # Derive the secret key: HMAC-SHA256("WebAppData", BOT_TOKEN)
        secret_key = hmac.new(
            b"WebAppData",
            config.BOT_TOKEN.encode(),
            hashlib.sha256,
        ).digest()

        # Compute the expected hash: HMAC-SHA256(secret_key, data_check_string)
        expected_hash = hmac.new(
            secret_key,
            data_check_string.encode(),
            hashlib.sha256,
        ).hexdigest()

        # Constant-time comparison (prevents timing-based oracle attacks)
        if not hmac.compare_digest(expected_hash, received_hash):
            logger.warning("initData HMAC mismatch — invalid or tampered")
            return None

        # Reject stale auth data (> 1 hour old)
        auth_date = int(params.get("auth_date", 0))
        age = time.time() - auth_date
        if age > 3600:
            logger.warning("initData is %ds old — rejecting (max 3600s)", age)
            return None

        # Extract user_id from the JSON-encoded 'user' field
        user = json.loads(params.get("user", "{}"))
        user_id = int(user["id"])
        logger.info("initData validated for user_id=%d (age=%ds)", user_id, age)
        return user_id

    except Exception as exc:
        logger.warning("initData validation error: %s", exc)
        return None


# ── Route handlers ────────────────────────────────────────────────────────────

async def handle_index(request: web.Request) -> web.Response:
    """Serve the xterm.js terminal page."""
    index_path = _STATIC_DIR / "index.html"
    if not index_path.exists():
        return web.Response(status=404, text="Terminal UI not found (static/index.html missing).")
    return web.FileResponse(index_path)


async def handle_websocket(request: web.Request) -> web.WebSocketResponse:
    """
    WebSocket handler: authenticate via Telegram initData, then bridge
    the browser xterm.js to a fresh interactive PTY on the user's SSH session.

    Wire protocol (browser → server, text frames):
        First frame (REQUIRED):
            {"type":"auth","initData":"<telegram initData string>"}
        Subsequent frames:
            • Raw keystroke / escape sequences (xterm.js onData output)
            • Resize events: {"type":"resize","cols":<int>,"rows":<int>}

    Wire protocol (server → browser, text frames):
        • Raw terminal output (stdout/stderr merged via PTY)
    """
    ws = web.WebSocketResponse(heartbeat=30.0)
    await ws.prepare(request)

    # ── Step 1: Wait for the auth frame ──────────────────────────────────────
    try:
        auth_msg = await asyncio.wait_for(ws.receive(), timeout=15.0)
    except asyncio.TimeoutError:
        logger.warning("WebSocket auth timed out — closing")
        await ws.close(code=4008, message=b"Auth timeout.")
        return ws

    if auth_msg.type != aiohttp.WSMsgType.TEXT:
        await ws.close(code=4003, message=b"Expected text auth frame.")
        return ws

    try:
        auth_payload = json.loads(auth_msg.data)
        if auth_payload.get("type") != "auth":
            raise ValueError("first message must have type='auth'")
        init_data: str = auth_payload["initData"]
    except Exception as exc:
        logger.warning("Malformed auth frame: %s", exc)
        await ws.close(code=4003, message=b"Malformed auth frame.")
        return ws

    # ── Step 2: Validate the Telegram initData ────────────────────────────────
    user_id = _validate_init_data(init_data)
    if user_id is None:
        await ws.close(code=4001, message=b"Unauthorized.")
        return ws

    # ── Step 3: Look up the active SSH session ────────────────────────────────
    session = session_manager.get(user_id)
    if session is None or session.ssh is None or not session.ssh.is_alive:
        await ws.close(code=4004, message=b"No active SSH session.")
        return ws

    logger.info("Web terminal authenticated for user %d", user_id)

    # ── Step 4: Open a dedicated PTY on the existing SSH connection ───────────
    # Completely separate from the bot's command-running shell — the user gets
    # a full interactive shell without interfering with pending bot commands.
    try:
        term_process = await session.ssh.open_terminal_pty()
    except Exception as exc:
        logger.error("Failed to open terminal PTY for user %d: %s", user_id, exc)
        await ws.close(code=1011, message=b"Failed to open remote terminal.")
        return ws

    # ── Bridge task 1: browser → SSH stdin ───────────────────────────────────

    async def ws_to_ssh() -> None:
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                data: str = msg.data
                # Detect JSON resize/control events
                if data.startswith("{"):
                    try:
                        obj = json.loads(data)
                        if obj.get("type") == "resize":
                            cols = max(1, int(obj["cols"]))
                            rows = max(1, int(obj["rows"]))
                            term_process.change_terminal_size(cols, rows)
                            continue
                    except (json.JSONDecodeError, KeyError, ValueError, TypeError):
                        pass  # not a control event — treat as keystrokes
                term_process.stdin.write(data)

            elif msg.type == aiohttp.WSMsgType.BINARY:
                term_process.stdin.write(msg.data.decode("utf-8", errors="replace"))

            elif msg.type == aiohttp.WSMsgType.ERROR:
                logger.warning("WebSocket error for user %d: %s", user_id, ws.exception())
                break

    # ── Bridge task 2: SSH stdout → browser ──────────────────────────────────

    async def ssh_to_ws() -> None:
        while not ws.closed:
            try:
                chunk = await asyncio.wait_for(
                    term_process.stdout.read(4096),
                    timeout=30.0,
                )
                if not chunk:
                    logger.info("SSH PTY stdout EOF for user %d", user_id)
                    break
                text = chunk if isinstance(chunk, str) else chunk.decode("utf-8", errors="replace")
                await ws.send_str(text)
            except asyncio.TimeoutError:
                continue  # idle session — keep looping
            except Exception as exc:
                logger.warning("ssh_to_ws error for user %d: %s", user_id, exc)
                break

    # ── Run both tasks; cancel the survivor when either finishes ─────────────
    ws_task  = asyncio.create_task(ws_to_ssh(),  name=f"ws_to_ssh_{user_id}")
    ssh_task = asyncio.create_task(ssh_to_ws(), name=f"ssh_to_ws_{user_id}")
    try:
        _done, pending = await asyncio.wait(
            {ws_task, ssh_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
    finally:
        try:
            term_process.stdin.write("exit\n")
            await asyncio.wait_for(term_process.wait_closed(), timeout=3)
        except Exception:
            pass
        if not ws.closed:
            await ws.close()
        logger.info("Web terminal disconnected for user %d", user_id)

    return ws


# ── App factory ───────────────────────────────────────────────────────────────

def create_app() -> web.Application:
    """Create and return the configured aiohttp application."""
    app = web.Application()
    app.router.add_get("/", handle_index)
    app.router.add_get("/ws/terminal", handle_websocket)   # static route
    return app
