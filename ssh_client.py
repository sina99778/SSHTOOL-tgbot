"""
ssh_client.py — asyncssh wrapper with a persistent interactive shell channel.

Why a persistent shell instead of exec_command()?
──────────────────────────────────────────────────
asyncssh's exec_command() spawns a new process for every call.  That means
shell state — working directory, exported variables, shell functions — is lost
between messages.  A user typing "cd /var/log" followed by "ls" would always
see the home directory after the second message.

Instead, we open a single interactive shell process ('$SHELL') and keep it
alive for the lifetime of the session.  We send commands to its stdin and read
responses from its stdout, exactly as a human would in a terminal.

The Sentinel Trick
──────────────────
Reading from an interactive shell is tricky: we don't know when the previous
command has finished.  We solve this by appending a *sentinel* command after
each user command:

    echo "§EXIT§:$?:§END§"

When we see "§END§" in stdout we know the real command has finished, and we
can parse the exit code out of the same line.  The section signs (§) are
chosen to be extremely unlikely to appear in normal command output.

Live Streaming
──────────────
stream_command() is an async generator that yields output chunks as they
arrive from the remote shell, rather than buffering everything until the
command finishes.  This enables real-time display in Telegram while still
using the sentinel to detect command completion.  The generator yields:

    (new_chunk: str, is_done: bool, exit_code: int)

where new_chunk is the cleaned text produced since the last yield, is_done
signals the final yield, and exit_code is meaningful only when is_done=True.

ANSI / Prompt Stripping
───────────────────────
Interactive shells emit ANSI colour codes and a PS1 prompt before each line.
To suppress all of that noise we send two setup commands immediately after
spawning the shell:

    export TERM=dumb      # disables colour output in most programs
    export PS1=""         # removes the shell prompt prefix entirely

We consume a brief burst of startup output (login messages, MOTD, etc.) before
issuing any user command.

Security note
─────────────
No user input is ever executed locally.  All text is forwarded to the remote
shell over the SSH channel with process.stdin.write().  There is no subprocess,
os.system, eval, or exec anywhere in this file.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import AsyncGenerator, Optional, Tuple

import asyncssh

import config

logger = logging.getLogger(__name__)

# ── Sentinel markers used to delimit command output ───────────────────────────
# These are chosen to be astronomically unlikely to appear in real output.
_SENTINEL_FMT = 'echo "§EXIT§:$?:§END§"'
_SENTINEL_END = "§END§"
_SENTINEL_RE = re.compile(r"§EXIT§:(\d+):§END§")

# ── ANSI escape code stripper ─────────────────────────────────────────────────
# Even with TERM=dumb some programs still emit escape sequences; strip them.
_ANSI_RE = re.compile(r"\x1b(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")

# Carriage-return sequences produced by some remote terminals
_CR_RE = re.compile(r"\r")


def _clean(text: str) -> str:
    """Remove ANSI escapes and carriage returns from a captured output string."""
    text = _ANSI_RE.sub("", text)
    text = _CR_RE.sub("", text)
    return text


class SSHSession:
    """
    Represents one user's live SSH connection with a persistent shell channel.

    Lifecycle:
        session = await SSHSession.create(host, port, username, password)
        async for chunk, done, code in session.stream_command("ping -c 5 8.8.8.8"):
            display(chunk)
        await session.close()
    """

    def __init__(
        self,
        conn: asyncssh.SSHClientConnection,
        process: asyncssh.SSHClientProcess,
    ) -> None:
        self._conn = conn
        self._process = process
        # asyncio lock: serialises concurrent command calls on the same session.
        self._lock = asyncio.Lock()

    # ── Factory ───────────────────────────────────────────────────────────────

    @classmethod
    async def create(
        cls,
        host: str,
        port: int,
        username: str,
        password: str,
    ) -> "SSHSession":
        """
        Establish an SSH connection and open a persistent interactive shell.

        Raises asyncssh exceptions on auth failure / unreachable host so that
        the caller (handler) can translate them into user-friendly messages.

        known_hosts=None enables Trust-On-First-Use (TOFU): the host key is
        accepted automatically on first connection and held in memory only.
        To enforce strict host key checking, replace None with a path to a
        known_hosts file.
        """
        conn = await asyncssh.connect(
            host=host,
            port=port,
            username=username,
            password=password,
            known_hosts=None,           # TOFU — host key stays in RAM
            connect_timeout=15,         # fail fast for unreachable hosts
            login_timeout=15,
        )

        # Open an interactive shell process (not exec_command).
        # request_pty=True gives us a PTY; we immediately set TERM=dumb so the
        # remote shell doesn't try to do cursor positioning.
        process = await conn.create_process(
            "$SHELL",
            term_type="xterm",          # needed to get a PTY; we override TERM next
            request_pty=True,
        )

        session = cls(conn, process)
        await session._initialise_shell()
        return session

    # ── Shell initialisation ──────────────────────────────────────────────────

    async def _initialise_shell(self) -> None:
        """
        Strip prompts and colours immediately after the shell opens.

        We send setup commands and then drain startup noise (MOTD, login
        banners, etc.) by waiting for our own sentinel to appear.
        """
        setup = (
            "export TERM=dumb\n"       # disable colour in most CLI programs
            "export PS1=''\n"          # remove the shell prompt (e.g. "user@host:~$ ")
            "export PS2=''\n"          # remove continuation prompt ("> ")
            "export PS4=''\n"          # remove xtrace prompt ("+ ")
            "stty -echo 2>/dev/null\n" # suppress local echo if TTY supports it
        )
        self._process.stdin.write(setup)

        # Drain all startup chatter (MOTD, etc.) by waiting for sentinel.
        self._process.stdin.write(_SENTINEL_FMT + "\n")
        try:
            await asyncio.wait_for(
                self._read_until_sentinel(),
                timeout=10,
            )
        except asyncio.TimeoutError:
            # Startup drain timed out — this is non-fatal; the shell is still
            # usable, we just might have some noise in the first real response.
            logger.warning("Shell initialisation sentinel timed out (non-fatal)")

    # ── Live streaming command execution ──────────────────────────────────────

    async def stream_command(
        self,
        command: str,
        timeout: int = config.CMD_TIMEOUT,
    ) -> AsyncGenerator[Tuple[str, bool, int], None]:
        """
        Async generator: stream remote shell output chunk-by-chunk in real time.

        Yields (new_chunk, is_done, exit_code):
        ─────────────────────────────────────────
        • new_chunk  — new cleaned text since the previous yield. May be empty
                       (heartbeat yield when no output arrived in 0.5 s) — the
                       caller should ignore empty chunks for display purposes.
        • is_done    — True on the very last yield; the generator then returns.
        • exit_code  — valid only when is_done=True:
                            0   = clean exit
                           >0   = process-level error
                          130   = SIGINT (Ctrl+C, manual or auto-timeout)
                           -1   = hard sentinel timeout

        Design notes
        ────────────
        The generator holds self._lock for its entire lifetime, serialising
        concurrent command calls on the same session.  send_interrupt() is
        deliberately lock-free so interrupts land in stdin immediately even
        while this generator is blocked in stdout.read().

        ANSI escape sequences can span chunk boundaries, so we always apply
        _clean() to the *entire* accumulated buffer and yield only the
        incremental diff (cleaned_so_far tracking).

        After writing SIGINT we also re-send the sentinel.  This guarantees
        _read_until_sentinel() unblocks even on shells whose TTY line-discipline
        discards buffered stdin during SIGINT processing.
        """
        async with self._lock:
            payload = f"{command}\n{_SENTINEL_FMT}\n"
            self._process.stdin.write(payload)

            loop = asyncio.get_running_loop()
            deadline = loop.time() + timeout

            buf: list[str] = []
            cleaned_so_far = ""      # tracks how many chars we've already yielded

            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    # ── Hard timeout ─────────────────────────────────────────
                    logger.warning(
                        "stream_command hard timeout (%ds) for: %r", timeout, command
                    )
                    await self._interrupt_and_drain()
                    yield (
                        f"\n⏱ Command timed out after {timeout}s and was interrupted.",
                        True,
                        -1,
                    )
                    return

                # ── Read next chunk (short inner timeout for responsiveness) ─
                try:
                    chunk = await asyncio.wait_for(
                        self._process.stdout.read(1024),
                        timeout=min(remaining, 0.5),
                    )
                except asyncio.TimeoutError:
                    # No new data for 0.5 s — heartbeat yield so the event loop
                    # stays alive (allows Ctrl+C writes to reach the shell).
                    yield ("", False, 0)
                    continue

                if not chunk:
                    raise asyncssh.ConnectionLost("Remote closed the connection")

                text = (
                    chunk if isinstance(chunk, str)
                    else chunk.decode(errors="replace")
                )
                buf.append(text)
                accumulated = "".join(buf)

                # ── Sentinel detected → command finished ──────────────────────
                if _SENTINEL_END in accumulated:
                    output, exit_code = self._parse_output(accumulated)
                    full_cleaned = _clean(output)
                    new_part = full_cleaned[len(cleaned_so_far):]
                    yield (new_part, True, exit_code)
                    return

                # ── Yield the incremental diff of cleaned output ───────────────
                # We apply _clean() to the whole buffer each time so that ANSI
                # sequences spanning chunk boundaries are stripped correctly.
                full_cleaned = _clean(accumulated)
                new_part = full_cleaned[len(cleaned_so_far):]
                if new_part:
                    cleaned_so_far = full_cleaned
                    yield (new_part, False, 0)

    # ── Manual interrupt ──────────────────────────────────────────────────────

    async def send_interrupt(self) -> None:
        """
        Send SIGINT (Ctrl+C) to the remote shell on demand.

        Called by the inline-keyboard handler so users can stop long-running
        commands (ping, tail -f, apt update …) without waiting for the timeout.

        The lock is intentionally NOT acquired here — we must write to stdin
        immediately even while stream_command() is blocked inside stdout.read().

        We also re-send the sentinel after a brief pause to guarantee that
        _read_until_sentinel() unblocks even if the TTY line-discipline
        discarded the originally queued sentinel during SIGINT processing.
        """
        logger.info("Manual SIGINT sent to remote shell")
        self._process.stdin.write("\x03\n")
        # Brief sleep so the shell has time to process the interrupt before
        # we write the sentinel — avoids the sentinel being swallowed too.
        await asyncio.sleep(0.2)
        self._process.stdin.write(_SENTINEL_FMT + "\n")

    # ── Internal helpers ──────────────────────────────────────────────────────

    async def _interrupt_and_drain(self) -> None:
        """Send SIGINT and drain remaining output until the shell is clean."""
        self._process.stdin.write("\x03\n")
        await asyncio.sleep(0.1)
        self._process.stdin.write(_SENTINEL_FMT + "\n")
        try:
            await asyncio.wait_for(self._read_until_sentinel(), timeout=5)
        except asyncio.TimeoutError:
            pass

    async def _read_until_sentinel(self) -> str:
        """
        Accumulate stdout until the sentinel marker §END§ appears.

        Used for shell initialisation and post-interrupt draining.
        For live streaming use stream_command() instead.
        """
        buf: list[str] = []
        while True:
            chunk = await self._process.stdout.read(1024)
            if not chunk:
                raise asyncssh.ConnectionLost("Remote closed the connection")
            buf.append(
                chunk if isinstance(chunk, str) else chunk.decode(errors="replace")
            )
            accumulated = "".join(buf)
            if _SENTINEL_END in accumulated:
                return accumulated

    @staticmethod
    def _parse_output(raw: str) -> Tuple[str, int]:
        """
        Split *raw* accumulated output into (command_output, exit_code).

        The raw string looks like:
            <command stdout/stderr lines>
            §EXIT§:0:§END§
            <possible trailing noise>

        We find the sentinel line, extract the exit code, and return everything
        before that line as the command output.
        """
        sentinel_match = _SENTINEL_RE.search(raw)
        if sentinel_match:
            exit_code = int(sentinel_match.group(1))
            output = raw[: sentinel_match.start()]
        else:
            exit_code = 0
            output = raw

        # Strip echoed sentinel lines the PTY bounces back.
        lines = output.splitlines()
        filtered = [
            line for line in lines
            if "§EXIT§" not in line and _SENTINEL_FMT.split('"')[1] not in line
        ]
        return "\n".join(filtered).strip(), exit_code

    # ── Web terminal PTY ──────────────────────────────────────────────────────

    async def open_terminal_pty(
        self,
        cols: int = 80,
        rows: int = 24,
    ) -> asyncssh.SSHClientProcess:
        """
        Open a fresh interactive PTY process on the existing SSH connection.

        Called by the WebSocket bridge in web_server.py to give the browser
        a full interactive terminal (nano, htop, sudo, etc.) without touching
        the bot's command-running shell or its sentinel/lock machinery.

        The returned process is owned by the WebSocket handler, which reads
        stdout and writes stdin directly.  No sentinel logic is applied.
        """
        return await self._conn.create_process(
            "$SHELL",
            term_type="xterm-256color",
            term_size=(cols, rows),
            request_pty=True,
        )

    # ── Teardown ──────────────────────────────────────────────────────────────

    async def close(self) -> None:
        """
        Gracefully shut down the shell process and SSH connection.

        We try to exit the shell cleanly first; if that fails (e.g. the
        connection is already broken) we force-close.
        """
        try:
            self._process.stdin.write("exit\n")
            await asyncio.wait_for(self._process.wait_closed(), timeout=3)
        except Exception:
            pass
        finally:
            try:
                self._conn.close()
                await self._conn.wait_closed()
            except Exception:
                pass
        logger.info("SSH session closed")

    @property
    def is_alive(self) -> bool:
        """Return True if the underlying SSH connection is still open."""
        return not self._conn.is_closed()
