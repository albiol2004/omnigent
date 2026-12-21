"""Report each session's pull request discoveries to the server until it acknowledges them.

The server owns which PRs belong to a session. The runner records what it
discovers in :class:`~omnigent.runner.session_prs.SessionPrRegistry`, which keeps
the entries the server has not acknowledged, and sends them as an
``external_pull_requests`` session event. Entries are cleared only after a 2xx
response, and failures retry with backoff, so a PR opened during a turn reaches
the server even if nobody has the session open.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable, Sequence
from typing import Any
from urllib.parse import quote

import httpx
from filelock import Timeout as FileLockTimeout

from omnigent.native._native_post_delivery import (
    capped_jittered_backoff,
    confirm_session_terminal,
    is_session_gone_candidate_status,
    response_indicates_session_moved,
)
from omnigent.runner.session_prs import SessionPrRegistry, SessionPullRequest

_logger = logging.getLogger(__name__)

EVENT_TYPE = "external_pull_requests"
# The server keeps at most this many PRs per session.
_MAX_PER_EVENT = 50
_RETRY_INITIAL_S = 1.0
_RETRY_MAX_S = 30.0

Post = Callable[..., Awaitable[httpx.Response]]
Get = Callable[..., Awaitable[httpx.Response]]


def report_payload(entry: SessionPullRequest) -> dict[str, Any]:
    """Return one association as the server's ``external_pull_requests`` event carries it."""
    return entry.model_dump(
        include={
            "url",
            "provider",
            "host",
            "repository",
            "number",
            "relationship",
            "first_seen_at",
            "last_seen_at",
            "title",
        }
    )


class PullRequestReporter:
    """Send each session's unacknowledged associations, one session at a time."""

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
        self._loop = asyncio.get_running_loop()
        self._tasks: dict[str, asyncio.Task[None]] = {}
        # Sessions notified while their report was running.
        self._again: set[str] = set()
        self._evicted_sessions: set[str] = set()
        self._retrying_sessions: set[str] = set()
        self._disabled = False

    def _now(self) -> float:
        return self._clock() if self._clock is not None else time.monotonic()

    def is_session_evicted(self, session_id: str) -> bool:
        """Return whether *session_id* was evicted after a terminal 404/409."""
        return session_id in self._evicted_sessions

    def notify(self, session_id: str) -> None:
        """Report the session's unacknowledged associations; safe to call from any thread."""
        if self._disabled or not session_id or session_id in self._evicted_sessions:
            return
        try:
            self._loop.call_soon_threadsafe(self._start, session_id)
        except RuntimeError:  # The runner is shutting down.
            return

    def _start(self, session_id: str) -> None:
        if self._disabled or session_id in self._evicted_sessions:
            return
        if session_id in self._tasks:
            self._again.add(session_id)
            return
        self._tasks[session_id] = self._loop.create_task(self._report(session_id))

    async def _report(self, session_id: str) -> None:
        registry = SessionPrRegistry(session_id)
        attempts = 0
        try:
            while not self._disabled and session_id not in self._evicted_sessions:
                self._again.discard(session_id)
                try:
                    revision, entries = await asyncio.to_thread(registry.pending_reports)
                except (OSError, ValueError, FileLockTimeout):
                    _logger.debug("Could not read unreported pull requests", exc_info=True)
                    entries, revision = None, 0
                if entries is not None and not entries:
                    if session_id in self._again:
                        continue
                    return
                outcome = "retry" if entries is None else await self._send(session_id, entries)
                if outcome == "acknowledged":
                    assert entries is not None
                    sent = [entry.url for entry in entries[:_MAX_PER_EVENT]]
                    try:
                        await asyncio.to_thread(registry.mark_reported, revision, sent)
                    except (OSError, ValueError, FileLockTimeout):
                        _logger.debug("Could not mark pull requests reported", exc_info=True)
                    attempts = 0
                    if session_id in self._retrying_sessions:
                        self._retrying_sessions.discard(session_id)
                        _logger.info(
                            "Pull request reporting recovered for session %s",
                            session_id,
                            extra={"session_id": session_id},
                        )
                    continue
                if outcome == "rejected":
                    return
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
                        "Pull request report failed for session %s; retrying with backoff",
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

    async def _send(self, session_id: str, entries: Sequence[SessionPullRequest]) -> str:
        """Send one event; ``"acknowledged"``, ``"retry"`` or ``"rejected"``."""
        event = {
            "type": EVENT_TYPE,
            "data": {"prs": [report_payload(entry) for entry in entries[:_MAX_PER_EVENT]]},
        }
        try:
            response = await self._post(
                f"/v1/sessions/{quote(session_id, safe='')}/events", json=event
            )
        except (httpx.HTTPError, OSError):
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
                    "The server rejected a pull request report (%s, HTTP %s); "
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
            # The server predates server-side PR tracking; nothing here can succeed.
            _logger.info("The server does not accept pull request reports")
            self._disabled = True
        else:
            _logger.warning(
                "The server rejected a pull request report (HTTP %s)",
                response.status_code,
                extra={"session_id": session_id},
            )
        return "rejected"

    async def aclose(self) -> None:
        """Stop reporting; unacknowledged entries stay in the registry for the next runner."""
        self._disabled = True
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


_reporter: PullRequestReporter | None = None


def install(reporter: PullRequestReporter | None) -> None:
    """Make ``reporter`` the one :func:`notify` uses; ``None`` uninstalls it."""
    global _reporter
    _reporter = reporter


def notify(session_id: str) -> None:
    """Report the session's discoveries; a no-op in processes without a server client."""
    reporter = _reporter
    if reporter is not None:
        reporter.notify(session_id)
