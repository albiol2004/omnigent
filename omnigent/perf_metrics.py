"""Bounded, process-local performance observations without request payloads."""

from __future__ import annotations

import asyncio
import contextvars
import logging
import math
import os
import time
from collections import deque
from collections.abc import Awaitable, Callable
from threading import Lock
from typing import Any
from weakref import WeakKeyDictionary

from sqlalchemy import event
from sqlalchemy.engine import Engine


class PerformanceMetrics:
    """Collect recent samples and lifetime totals for named observations."""

    def __init__(self, *, enabled: bool | None = None, reservoir_size: int = 512) -> None:
        if reservoir_size < 1:
            raise ValueError("reservoir_size must be at least 1")
        self.enabled = (
            os.getenv("OMNIGENT_PERF_METRICS", "1") != "0" if enabled is None else enabled
        )
        self._size = reservoir_size
        self._lock = Lock()
        self._category_sizes: dict[str, int] = {}
        self._observations: dict[tuple[str, str], tuple[int, float, float, deque[float]]] = {}

    def record(self, category: str, name: str, value: float) -> None:
        """Record one numeric observation under a stable, payload-free name."""
        if not self.enabled:
            return
        with self._lock:
            key = (category, name)
            observation = self._observations.get(key)
            if observation is None and name != "<other>":
                if self._category_sizes.get(category, 0) >= 256:
                    key = (category, "<other>")
                    observation = self._observations.get(key)
                else:
                    self._category_sizes[category] = self._category_sizes.get(category, 0) + 1
            if observation is None:
                observation = (0, 0.0, 0.0, deque(maxlen=self._size))
            count, total, maximum, samples = observation
            samples.append(value)
            self._observations[key] = (count + 1, total + value, max(maximum, value), samples)

    def snapshot(self) -> dict[str, dict[str, dict[str, float | int]]]:
        """Return lifetime aggregates and percentiles of the latest bounded samples."""
        result: dict[str, dict[str, dict[str, float | int]]] = {}
        with self._lock:
            for (category, name), (count, total, maximum, samples) in self._observations.items():
                ordered = sorted(samples)
                result.setdefault(category, {})[name] = {
                    "count": count,
                    "sum": total,
                    "max": maximum,
                    "p50": ordered[math.ceil(len(ordered) * 0.50) - 1],
                    "p95": ordered[math.ceil(len(ordered) * 0.95) - 1],
                }
        return result


clock = time.monotonic
metrics = PerformanceMetrics()
request_route: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "perf_request_route", default=None
)


_recorder_errors: dict[str, int] = {}
_RECORDER_ERROR_TYPE_LIMIT = 16
_recorder_errors_lock = Lock()
_commit_started: WeakKeyDictionary[Any, float] = WeakKeyDictionary()
_commit_started_lock = Lock()


def safely_record(recorder: Callable[..., None], *args: object) -> None:
    """Keep instrumentation failures out of application control flow."""
    try:
        recorder(*args)
    except BaseException as exc:  # noqa: BLE001
        try:
            with _recorder_errors_lock:
                name = type(exc).__name__
                if (
                    name not in _recorder_errors
                    and len(_recorder_errors) >= _RECORDER_ERROR_TYPE_LIMIT
                ):
                    name = "<other>"
                _recorder_errors[name] = _recorder_errors.get(name, 0) + 1
        except BaseException:  # noqa: BLE001
            pass


def record_database(category: str, value: float) -> None:
    """Record only fixed categories and the matched request route."""
    route = request_route.get()
    metrics.record(category, route if route is not None else "<background>", value)


def install_engine_listeners(engine: Engine) -> None:
    """Observe database events without changing the transaction flow."""
    if not metrics.enabled:
        return

    def checkout(*_args: object) -> None:
        safely_record(record_database, "db_checkout", 0.0)

    def before_cursor(
        _conn: Any,
        _cursor: Any,
        _statement: str,
        _parameters: Any,
        context: Any,
        _executemany: bool,
    ) -> None:
        def start() -> None:
            context._perf_started = clock()

        safely_record(start)

    def finish(context: Any) -> None:
        started = getattr(context, "_perf_started", None)
        if started is not None:
            category = (
                "db_lock_wait"
                if (
                    engine.dialect.name == "sqlite"
                    and context.statement.strip().upper() in {"BEGIN", "BEGIN IMMEDIATE"}
                )
                else "db_statement"
            )
            record_database(category, clock() - started)

    def after_cursor(
        _conn: Any,
        _cursor: Any,
        _statement: str,
        _parameters: Any,
        context: Any,
        _executemany: bool,
    ) -> None:
        safely_record(finish, context)

    def handle_error(exception_context: Any) -> None:
        safely_record(lambda: finish(exception_context.execution_context))

    event.listen(engine, "checkout", checkout)
    event.listen(engine, "before_cursor_execute", before_cursor)
    event.listen(engine, "after_cursor_execute", after_cursor)
    event.listen(engine, "handle_error", handle_error)


def install_session_listeners(factory: Any) -> None:
    """Measure ORM commits, including commits owned by shared read scopes."""
    if not metrics.enabled:
        return

    def before_commit(session: Any) -> None:
        def start() -> None:
            started = clock()
            with _commit_started_lock:
                _commit_started[session] = started

        safely_record(start)

    def after_commit(session: Any) -> None:
        def finish() -> None:
            with _commit_started_lock:
                started = _commit_started.pop(session, None)
            if started is not None:
                record_database("db_commit", clock() - started)

        safely_record(finish)

    event.listen(factory, "before_commit", before_commit)
    event.listen(factory, "after_commit", after_commit)


async def sample_event_loop_lag(
    tracker: PerformanceMetrics,
    *,
    interval: float = 0.1,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Sample wake-up lateness until cancelled."""
    while True:
        deadline = clock() + interval
        await sleep(interval)
        tracker.record("loop_lag", "event_loop", max(0.0, clock() - deadline))


async def log_performance_summary(
    tracker: PerformanceMetrics,
    *,
    interval: float = 60.0,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Periodically log numeric aggregates; callers supply only stable names."""
    while True:
        await sleep(interval)
        snapshot = tracker.snapshot()
        top = {
            category: dict(
                sorted(
                    values.items(),
                    key=lambda item: (item[1]["sum"], item[1]["count"]),
                    reverse=True,
                )[:10]
            )
            for category, values in snapshot.items()
        }
        with _recorder_errors_lock:
            errors = dict(_recorder_errors)
        logging.getLogger(__name__).info(
            "Performance summary: %s recorder_errors=%d types=%s",
            top,
            sum(errors.values()),
            errors,
        )
