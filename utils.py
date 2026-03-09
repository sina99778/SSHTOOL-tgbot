"""
utils.py — Telegram output formatting helpers.

Telegram enforces a hard 4 096-character limit on text messages.  SSH commands
can easily produce megabytes of output (think `find / -name "*.log"`), so we
apply a three-tier strategy:

    1. Output ≤ CHUNK_SIZE chars   → send as a single Markdown code block.
    2. CHUNK_SIZE < output ≤ MAX_OUTPUT_CHARS
                                   → split into sequential code-block messages,
                                     each ≤ CHUNK_SIZE chars.
    3. Output > MAX_OUTPUT_CHARS   → send as a "output.txt" file attachment.
       (Chunking thousands of messages is bad UX and may hit rate limits.)

All functions accept an aiogram Message object so they can reply inline.
"""

from __future__ import annotations

import io
import logging
from typing import Optional

from aiogram import Bot
from aiogram.types import BufferedInputFile, Message

import config

logger = logging.getLogger(__name__)

# Maximum bytes for a file attachment (Telegram's limit is 50 MB; we stay low)
_MAX_FILE_BYTES = 48 * 1024 * 1024   # 48 MB


async def send_output(
    message: Message,
    stdout: str,
    exit_code: Optional[int],
    bot: Bot,
) -> None:
    """
    Intelligently deliver SSH command output back to the Telegram user.

    Parameters
    ──────────
    message   : the incoming Telegram message we are replying to
    stdout    : combined command output (stdout + stderr via PTY)
    exit_code : shell exit status (None on timeout, -1 on interrupt)
    """
    # Prefix a non-zero exit code hint so users know the command failed
    prefix = ""
    if exit_code is not None and exit_code != 0 and exit_code != -1:
        prefix = f"⚠️ Exit code: {exit_code}\n\n"

    # If there is no output at all, say so explicitly
    if not stdout.strip():
        await message.reply(f"{prefix}✅ Command completed with no output.")
        return

    full_text = prefix + stdout

    # ── Tier 3: file attachment ────────────────────────────────────────────
    if len(full_text) > config.MAX_OUTPUT_CHARS:
        logger.info(
            "Output too large (%d chars) — sending as file attachment", len(full_text)
        )
        await _send_as_file(message, full_text, bot)
        return

    # ── Tier 1 & 2: message(s) ────────────────────────────────────────────
    chunks = _chunk_text(full_text, config.CHUNK_SIZE)
    total = len(chunks)
    for i, chunk in enumerate(chunks, start=1):
        page_label = f"[{i}/{total}]\n" if total > 1 else ""
        # Wrap in a Markdown code block for monospace rendering
        formatted = f"{page_label}```\n{chunk}\n```"
        await message.reply(formatted, parse_mode="Markdown")


async def _send_as_file(message: Message, text: str, bot: Bot) -> None:
    """Encode *text* as UTF-8 and send it as a .txt file attachment."""
    raw_bytes = text.encode("utf-8")
    if len(raw_bytes) > _MAX_FILE_BYTES:
        # Truncate with a notice rather than silently dropping data
        truncation_notice = "\n\n[... output truncated — exceeded 48 MB limit ...]"
        raw_bytes = (
            text[: _MAX_FILE_BYTES - len(truncation_notice)].encode("utf-8")
            + truncation_notice.encode("utf-8")
        )

    file_obj = BufferedInputFile(raw_bytes, filename="output.txt")
    await message.reply_document(
        document=file_obj,
        caption="📄 Output too large for a message — sent as file.",
    )


def _chunk_text(text: str, chunk_size: int) -> list[str]:
    """
    Split *text* into a list of strings each at most *chunk_size* characters.

    We split on newline boundaries where possible to avoid cutting a line in
    half, which would make the output harder to read.
    """
    if len(text) <= chunk_size:
        return [text]

    chunks: list[str] = []
    current_chunk: list[str] = []
    current_len = 0

    for line in text.splitlines(keepends=True):
        # If a single line is longer than chunk_size, hard-split it
        if len(line) > chunk_size:
            # Flush current chunk first
            if current_chunk:
                chunks.append("".join(current_chunk))
                current_chunk = []
                current_len = 0
            # Hard-split the long line
            for i in range(0, len(line), chunk_size):
                chunks.append(line[i : i + chunk_size])
            continue

        if current_len + len(line) > chunk_size:
            # Flush and start a new chunk
            chunks.append("".join(current_chunk))
            current_chunk = [line]
            current_len = len(line)
        else:
            current_chunk.append(line)
            current_len += len(line)

    if current_chunk:
        chunks.append("".join(current_chunk))

    return chunks


async def safe_reply(message: Message, text: str) -> None:
    """
    Convenience wrapper: reply with plain text, chunking if necessary.

    Used for short status / error messages that should never need chunking,
    but we guard against edge cases anyway.
    """
    for chunk in _chunk_text(text, config.CHUNK_SIZE):
        await message.reply(chunk)
