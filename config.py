"""
config.py — Centralised settings for the SSH Gateway Bot.

All tuneable values are read from environment variables so the bot can be
deployed via a plain .env file without touching source code.
"""

import os
from dotenv import load_dotenv

# Load .env file if present (no-op in production where env vars are set externally)
load_dotenv()


def _require(name: str) -> str:
    """Raise a clear error if a mandatory environment variable is missing."""
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"❌  Required environment variable '{name}' is not set.\n"
            f"    Copy .env.example → .env and fill in the value."
        )
    return value


def _int(name: str, default: int) -> int:
    """Read an optional integer env variable, falling back to *default*."""
    try:
        return int(os.getenv(name, default))
    except (TypeError, ValueError):
        return default


# ── Telegram ──────────────────────────────────────────────────────────────────
BOT_TOKEN: str = _require("BOT_TOKEN")

# ── Web terminal (Mini App) ────────────────────────────────────────────────────
# Public HTTPS URL where the aiohttp server is reachable by Telegram's servers.
# Must be HTTPS for Telegram Mini Apps (use nginx, Caddy, or Cloudflare Tunnel).
# Example: https://my-bot.trycloudflare.com
WEB_APP_URL: str = os.getenv("WEB_APP_URL", "")

# Local port the aiohttp web server listens on.
WEB_PORT: int = _int("WEB_PORT", 8080)

# ── SSH execution ─────────────────────────────────────────────────────────────
# How long (seconds) we wait for one shell command to finish before sending
# SIGINT to the remote shell and returning a timeout message.
CMD_TIMEOUT: int = _int("CMD_TIMEOUT", 30)

# ── Session lifecycle ─────────────────────────────────────────────────────────
# Seconds of inactivity before we auto-close the SSH connection and wipe creds.
SESSION_TIMEOUT: int = _int("SESSION_TIMEOUT", 1800)

# ── Access control ────────────────────────────────────────────────────────────
# Comma-separated list of Telegram user IDs allowed to use the bot.
# Leave empty (or do not set) to allow ALL users.
# Example:  ALLOWED_USER_IDS=123456789,987654321
def _parse_user_ids(name: str) -> list[int]:
    raw = os.getenv(name, "").strip()
    if not raw:
        return []
    ids = []
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit():
            ids.append(int(part))
    return ids

ALLOWED_USER_IDS: list[int] = _parse_user_ids("ALLOWED_USER_IDS")

# ── Output handling ───────────────────────────────────────────────────────────
# Outputs longer than this are sent as a .txt file attachment instead of being
# chunked into many messages (improves UX for huge outputs).
MAX_OUTPUT_CHARS: int = _int("MAX_OUTPUT_CHARS", 100_000)

# Maximum characters per individual Telegram message (API hard limit is 4096;
# we use a slightly smaller value to allow Markdown formatting overhead).
CHUNK_SIZE: int = _int("CHUNK_SIZE", 4000)
