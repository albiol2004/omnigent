"""Report each session's background-work flag to the server, newest value last.

The flag reaches the server as an ``external_background_work`` session event.
One request runs per session at a time and always sends the newest value. Each
report carries when it was decided, strictly increasing, so the server keeps the
newest even if an abandoned request lands late. Transient failures, including a
request with no answer by its deadline, retry with backoff. A server that predates
the event rejects it as an unknown type, and the reporter stops sending until the
runner reconnects, possibly to an upgraded server.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable
from urllib.parse import quote

import httpx

from omnigent.native._native_post_delivery import (
    capped_jittered_backoff,
    confirm_session_terminal,
    is_session_gone_candidate_status,
    response_indicates_session_moved,
)

_logger = logging.getLogger(__name__)

EVENT_TYPE = "external_background_work"
_RETRY_INITIAL_S = 1.0
_RETRY_MAX_S = 30.0
# The runner's client has no read timeout, so an unanswered request would hold
# back every later value for its session.
_REQUEST_TIMEOUT_S = 10.0

Post = Callable[..., Awaitable[httpx.Response]]
Get = Callable[..., Awaitable[httpx.Response]]


class BackgroundWorkReporter:
    """Send each session's newest background-work flag, one request per session at a time."""

    def __init__(
        self,
        post: Post,
        *,
        get: Get | None = None,
        get_session: Callable[[str], Awaitable[httpx.Response]] | None = None,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: random.Random | None = None,
        on_session_terminal: Callable[[str, int], object] | None = None,
    ) -> None:
        """
        :param post: The runner's authenticated server client's ``post``.
        :param get: Optional server client's ``get`` used to confirm 404/409
            against ``GET /v1/sessions/{id}`` before evicting.
        :param get_session: Optional session snapshot fetcher ``(session_id) -> Response``.
        :param clock: Optional monotonic clock for retry scheduling.
        :param sleep: Optional async sleep callable for retry waits.
        :param rng: Optional random generator for deterministic backoff jitter.
        :param on_session_terminal: Optional callback ``(session_id, status_code)``
            invoked once after authoritative confirmation that a session is gone/moved.
        """
        self._post = post
        self._get = get
        self._get_session = get_session
        self._clock = clock
        self._sleep = sleep
        self._rng = rng
        self._on_session_terminal = on_session_terminal
        # Newest value per session, with when it was decided in epoch nanoseconds.
        self._wanted: dict[str, tuple[bool, int]] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._evicted_sessions: set[str] = set()
        self._retrying_sessions: set[str] = set()
        self._disabled = False
        # Bumped on reconnect: an answer to a request sent before it is stale.
        self._generation = 0
        self._last_reported_at = 0

    def _now(self) -> float:
        return self._clock() if self._clock is not None else time.monotonic()

    def is_session_evicted(self, session_id: str) -> bool:
        """Return whether *session_id* was evicted after a terminal 404/409."""
        return session_id in self._evicted_sessions

    def resume(self) -> None:
        """Send again after a reconnect, which may reach an upgraded server."""
        self._generation += 1
        self._disabled = False

    def report(self, session_id: str, running: bool) -> None:
        """
        Send *running* for *session_id*; call on the runner's event loop.

        :param session_id: Session/conversation identifier, e.g. ``"conv_abc123"``.
        :param running: Whether the session's work outlives its ended turn.
        """
        if self._disabled or session_id in self._evicted_sessions:
            return
        self._last_reported_at = max(time.time_ns(), self._last_reported_at + 1)
        self._wanted[session_id] = (running, self._last_reported_at)
        if session_id not in self._tasks:
            self._tasks[session_id] = asyncio.get_running_loop().create_task(
                self._send_newest(session_id)
            )

    async def _send_newest(self, session_id: str) -> None:
        # The acknowledged value, with the connection generation it was sent on.
        sent: tuple[bool, int] | None = None
        attempts = 0
        try:
            while not self._disabled and session_id not in self._evicted_sessions:
                wanted = self._wanted.get(session_id)
                if wanted is None:
                    return
                running, reported_at = wanted
                # A reconnect's resync must reach the new connection's server.
                if sent == (running, self._generation):
                    return
                generation = self._generation
                outcome = await self._send(session_id, running, reported_at)
                if outcome == "rejected":
                    return
                if outcome == "acknowledged":
                    sent = (running, generation)
                    attempts = 0
                    if session_id in self._retrying_sessions:
                        self._retrying_sessions.discard(session_id)
                        _logger.info(
                            "Background-work reporting recovered for session %s",
                            session_id,
                            extra={"session_id": session_id},
                        )
                    continue
                # A failed request may still have reached the server, so its value is unknown.
                sent = None
                attempts += 1
                delay = capped_jittered_backoff(
                    attempts,
                    base_seconds=_RETRY_INITIAL_S,
                    max_seconds=_RETRY_MAX_S,
                    rng=self._rng,
                )
                if session_id not in self._retrying_sessions:
                    self._retrying_sessions.add(session_id)
                    _logger.warning(
                        "Background-work report failed for session %s; retrying with backoff",
                        session_id,
                        extra={"session_id": session_id},
                    )
                if delay <= 0.0:
                    await self._sleep(0.0)
                else:
                    deadline = self._now() + delay
                    while True:
                        remaining = deadline - self._now()
                        if remaining <= 0.0:
                            break
                        await self._sleep(remaining)
        finally:
            self._tasks.pop(session_id, None)
            self._wanted.pop(session_id, None)

    async def _send(self, session_id: str, running: bool, reported_at: int) -> str:
        """Send one event; ``"acknowledged"``, ``"retry"`` or ``"rejected"``."""
        generation = self._generation
        try:
            response = await asyncio.wait_for(
                self._post(
                    f"/v1/sessions/{quote(session_id, safe='')}/events",
                    json={
                        "type": EVENT_TYPE,
                        "data": {"running": running, "reported_at": reported_at},
                    },
                ),
                timeout=_REQUEST_TIMEOUT_S,
            )
        except (httpx.HTTPError, OSError):  # OSError includes the deadline's TimeoutError.
            return "retry"
        if response.is_success:
            return "acknowledged"
        if is_session_gone_candidate_status(
            response.status_code
        ) or response_indicates_session_moved(response):
            evidence = await confirm_session_terminal(
                session_id,
                response=response,
                get=self._get,
                get_session=self._get_session,
            )
            if not evidence.confirmed:
                return "retry"
            evict_status = evidence.status_code or response.status_code
            if session_id not in self._evicted_sessions:
                self._evicted_sessions.add(session_id)
                self._retrying_sessions.discard(session_id)
                _logger.warning(
                    "The server rejected a background-work report (%s, HTTP %s); "
                    "evicting session poller",
                    evidence.reason,
                    evict_status,
                    extra={"session_id": session_id},
                )
                if self._on_session_terminal is not None:
                    self._on_session_terminal(session_id, evict_status)
            return "rejected"
        if response.status_code in (408, 429) or response.status_code >= 500:
            return "retry"
        if "Unknown event type" in response.text:
            if generation != self._generation:
                # The server that refused it was replaced by a reconnect; try the new one.
                return "retry"
            # The server predates the flag, so nothing sent to it can succeed.
            _logger.info("The server does not accept background-work reports")
            self._disabled = True
        else:
            _logger.warning(
                "The server rejected a background-work report (HTTP %s)",
                response.status_code,
                extra={"session_id": session_id},
            )
        return "rejected"
