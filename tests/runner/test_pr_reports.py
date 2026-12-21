"""Tests for reporting session PR discoveries to the server until it acknowledges them."""

from __future__ import annotations

import asyncio
import logging
import random
from pathlib import Path
from typing import Any

import httpx
import pytest

from omnigent.runner import pr_reports
from omnigent.runner.session_prs import PullRequestRef, SessionPrRegistry

A = "https://github.com/example/one/pull/42"


class _Server:
    """Answers event posts with the given statuses, then 202."""

    def __init__(self, *responses: tuple[int, str]) -> None:
        self.responses = list(responses)
        self.events: list[tuple[str, dict[str, Any]]] = []

    async def post(self, url: str, *, json: dict[str, Any]) -> httpx.Response:
        self.events.append((url, json))
        status, text = self.responses.pop(0) if self.responses else (202, "")
        return httpx.Response(status, text=text, request=httpx.Request("POST", url))


@pytest.fixture
def registry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SessionPrRegistry:
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(pr_reports, "_RETRY_INITIAL_S", 0)
    registry = SessionPrRegistry("session")
    registry.record([PullRequestRef.from_url(A)], relationship="created", source="test")
    return registry


async def _drain(reporter: pr_reports.PullRequestReporter) -> None:
    await asyncio.sleep(0)
    while reporter._tasks:
        await asyncio.gather(*reporter._tasks.values())


async def test_reports_until_the_server_acknowledges(registry: SessionPrRegistry) -> None:
    server = _Server((503, ""))
    reporter = pr_reports.PullRequestReporter(server.post)
    reporter.notify("session")
    await _drain(reporter)

    assert [url for url, _ in server.events] == ["/v1/sessions/session/events"] * 2
    event = server.events[-1][1]
    assert event["type"] == "external_pull_requests"
    [entry] = event["data"]["prs"]
    assert (entry["url"], entry["relationship"], entry["number"]) == (A, "created", 42)
    assert registry.pending_reports()[1] == []
    reporter.notify("session")
    await _drain(reporter)
    assert len(server.events) == 2


async def test_older_servers_stop_reports_and_keep_them_for_a_newer_one(
    registry: SessionPrRegistry,
) -> None:
    server = _Server((400, "Unknown event type: 'external_pull_requests'"))
    reporter = pr_reports.PullRequestReporter(server.post)
    reporter.notify("session")
    await _drain(reporter)
    reporter.notify("session")
    await _drain(reporter)

    assert len(server.events) == 1
    assert [entry.url for entry in registry.pending_reports()[1]] == [A]


def test_notify_is_a_noop_without_a_reporter(registry: SessionPrRegistry) -> None:
    pr_reports.notify("session")
    assert [entry.url for entry in registry.pending_reports()[1]] == [A]


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [404, 409])
async def test_pr_report_confirms_404_and_409_before_evicting_and_retries_if_live(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Live 404/409 backs off and recovers; confirmed deletion evicts once."""
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(tmp_path))
    registry = SessionPrRegistry("session")
    registry.record([PullRequestRef.from_url(A)], relationship="created", source="test")
    now = 10.0
    delays: list[float] = []

    def fake_clock() -> float:
        return now

    async def fake_sleep(seconds: float) -> None:
        nonlocal now
        delays.append(seconds)
        now += seconds

    async def get_live(_url: str, **_kwargs: Any) -> httpx.Response:
        return httpx.Response(200, json={"id": "session", "status": "running", "archived": False})

    live_server = _Server((status_code, ""), (202, ""))
    live_evicted: list[tuple[str, int]] = []
    live_reporter = pr_reports.PullRequestReporter(
        live_server.post,
        get=get_live,
        clock=fake_clock,
        sleep=fake_sleep,
        rng=random.Random(5),
        on_session_terminal=lambda sid, code: live_evicted.append((sid, code)),
    )
    live_reporter.notify("session")
    await _drain(live_reporter)
    assert len(live_server.events) == 2
    assert len(delays) == 1 and 1.0 <= delays[0] <= 30.0
    assert not live_reporter.is_session_evicted("session")
    assert live_evicted == []

    # Re-record an unacknowledged PR to verify confirmed deletion evicts once.
    registry.record(
        [PullRequestRef.from_url("https://github.com/example/one/pull/43")],
        relationship="created",
        source="test",
    )

    async def get_deleted(_url: str, **_kwargs: Any) -> httpx.Response:
        return httpx.Response(404)

    server = _Server((status_code, ""))
    evicted: list[tuple[str, int]] = []
    reporter = pr_reports.PullRequestReporter(
        server.post,
        get=get_deleted,
        on_session_terminal=lambda sid, code: evicted.append((sid, code)),
    )

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=pr_reports._logger.name):
        reporter.notify("session")
        await _drain(reporter)
        reporter.notify("session")
        await _drain(reporter)

    assert len(server.events) == 1
    assert reporter.is_session_evicted("session")
    assert evicted == [("session", 404)]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1


@pytest.mark.asyncio
async def test_pr_report_retryable_errors_use_capped_jittered_backoff_and_log_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Bug: PR reporter retried with unjittered sleeps instead of 1s-30s jittered backoff."""
    monkeypatch.setenv("OMNIGENT_DATA_DIR", str(tmp_path))
    reg = SessionPrRegistry("session")
    reg.record([PullRequestRef.from_url(A)], relationship="created", source="test")

    now = 50.0
    delays: list[float] = []

    def fake_clock() -> float:
        return now

    async def fake_sleep(seconds: float) -> None:
        nonlocal now
        delays.append(seconds)
        now += seconds

    server = _Server(*([(503, "")] * 6), (202, ""))
    reporter = pr_reports.PullRequestReporter(
        server.post,
        clock=fake_clock,
        sleep=fake_sleep,
        rng=random.Random(11),
    )

    with caplog.at_level(logging.INFO, logger=pr_reports._logger.name):
        reporter.notify("session")
        await _drain(reporter)

    assert len(server.events) == 7
    assert len(delays) == 6
    assert delays[0] == 1.0
    assert all(1.0 <= d <= 30.0 for d in delays)
    assert delays[-1] >= 24.0
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    recoveries = [
        r for r in caplog.records if r.levelno == logging.INFO and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert len(recoveries) == 1
