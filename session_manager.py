"""
session_manager.py — Per-user session state machine and credential lifecycle.

Design principles
─────────────────
• Each Telegram user_id owns exactly one UserSession object.
• Credentials (host, port, username, password) live only in RAM — they are
  never written to disk, logged, or passed to external databases.
• The session progresses through a linear FSM while credentials are collected:
    IDLE → AWAITING_HOST → AWAITING_PORT → AWAITING_USER
         → AWAITING_PASSWORD → CONNECTED
• On /disconnect or error the wipe() method zeros every credential string and
  deletes the entry from the in-memory registry.
• An asyncio TimerHandle fires SESSION_TIMEOUT seconds after the last command
  to auto-wipe idle sessions.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import TYPE_CHECKING, Optional

import config

if TYPE_CHECKING:
    # Avoid circular import — SSHSession is only used for type hints here.
    from ssh_client import SSHSession

logger = logging.getLogger(__name__)


class State(Enum):
    """Finite-state-machine states for the credential-collection dialogue."""
    IDLE = auto()
    AWAITING_HOST = auto()
    AWAITING_PORT = auto()
    AWAITING_USERNAME = auto()
    AWAITING_PASSWORD = auto()
    CONNECTED = auto()


@dataclass
class UserSession:
    """
    All mutable per-user state.  One instance per active Telegram user_id.

    Credential fields are plain strings kept in heap memory.  wipe() replaces
    each with an empty string before del-ing the entry from the registry so
    that CPython's garbage collector can reclaim the memory promptly.
    """
    user_id: int
    state: State = State.IDLE

    # SSH credentials — populated one field at a time during FSM dialogue
    host: str = ""
    port: int = 22
    username: str = ""
    password: str = ""          # ← lives only in RAM, wiped on disconnect

    # The live asyncssh session object (set after successful connect)
    ssh: Optional["SSHSession"] = field(default=None, repr=False)

    # asyncio handle for the inactivity auto-disconnect timer
    _timer: Optional[asyncio.TimerHandle] = field(default=None, repr=False)

    def reset_timer(self, callback) -> None:
        """(Re)start the inactivity timer.  Call after every successful command."""
        if self._timer is not None:
            self._timer.cancel()
        loop = asyncio.get_running_loop()
        self._timer = loop.call_later(config.SESSION_TIMEOUT, callback, self.user_id)

    def cancel_timer(self) -> None:
        """Cancel the inactivity timer (called during explicit /disconnect)."""
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def wipe(self) -> None:
        """
        Zero out every credential string so they can be garbage-collected.

        We overwrite the string references first (so the old string objects
        have no surviving references) before clearing state, giving CPython
        the best chance to free the memory immediately.
        """
        self.host = ""
        self.port = 22
        self.username = ""
        self.password = ""       # overwrite reference — old string now unreachable
        self.ssh = None
        self.state = State.IDLE
        self.cancel_timer()


class SessionManager:
    """
    Thread-safe (single-event-loop) registry of all active UserSessions.

    Usage
    ─────
        mgr = SessionManager()
        session = mgr.get_or_create(user_id)   # idempotent
        mgr.destroy(user_id)                   # wipes creds and removes entry
    """

    def __init__(self) -> None:
        # user_id (int) → UserSession
        self._sessions: dict[int, UserSession] = {}

    # ── Public API ────────────────────────────────────────────────────────────

    def get_or_create(self, user_id: int) -> UserSession:
        """Return the existing session or create a fresh IDLE one."""
        if user_id not in self._sessions:
            self._sessions[user_id] = UserSession(user_id=user_id)
            logger.debug("Session created for user %d", user_id)
        return self._sessions[user_id]

    def get(self, user_id: int) -> Optional[UserSession]:
        """Return the session if it exists, otherwise None."""
        return self._sessions.get(user_id)

    def destroy(self, user_id: int) -> None:
        """Wipe credentials and remove the session entry from memory."""
        session = self._sessions.pop(user_id, None)
        if session is not None:
            session.wipe()
            logger.info("Session destroyed for user %d — credentials wiped", user_id)

    def active_count(self) -> int:
        """Return the number of currently tracked sessions (any state)."""
        return len(self._sessions)


# ── Module-level singleton ────────────────────────────────────────────────────
# All handlers import this one object so every part of the bot shares the
# same in-memory registry.
session_manager = SessionManager()
