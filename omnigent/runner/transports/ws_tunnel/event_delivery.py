"""Bounded delivery of native-forwarder events on the runner's existing tunnel."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import math
import random
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, cast
from urllib.parse import unquote, urlsplit

import httpx
from websockets.exceptions import ConnectionClosed

from omnigent.errors import ErrorCode
from omnigent.runner.transports.ws_tunnel.frames import (
    EventAckFrame,
    EventBatchFrame,
    encode_frame,
)

_logger = logging.getLogger(__name__)
_EVENTS_PATH = re.compile(r"/v1/sessions/([^/]+)/events$")
_MAX_EVENTS = 32
_MAX_BATCH_BYTES = 256 * 1024
_MAX_PENDING_BATCHES = 34  # Two active workers plus 32 queued batches.

RETRY_BACKOFF_BASE_S = 1.0
RETRY_BACKOFF_CAP_S = 30.0
RETRY_BACKOFF_JITTER_FRACTION = 0.25

_ADMITTED_DATA_EVENT_TYPES: frozenset[str] = frozenset(
    {"external_session_status", "external_session_usage"}
)

AckAppliedCallback = Callable[
    [str, str, list[dict[str, Any]], EventAckFrame],
    Awaitable[None] | None,
]


def compute_retry_backoff_s(
    attempt: int,
    *,
    base_s: float = RETRY_BACKOFF_BASE_S,
    cap_s: float = RETRY_BACKOFF_CAP_S,
    jitter_fraction: float = RETRY_BACKOFF_JITTER_FRACTION,
    rng: Callable[[float, float], float] = random.uniform,
) -> float:
    """Return capped exponential backoff with symmetric multiplicative jitter.

    Attempt 0 yields ``base_s`` (1.0s), doubling per consecutive failure up to
    ``cap_s`` (30.0s), multiplied by ``rng(1 - jitter_fraction, 1 + jitter_fraction)``
    and clamped to ``[0.0, cap_s]``.
    """
    if base_s <= 0.0 or cap_s <= 0.0:
        return 0.0
    clamped_attempt = max(0, attempt)
    if base_s >= cap_s:
        exp_delay = cap_s
    else:
        max_exp = math.ceil(math.log2(cap_s / base_s))
        if clamped_attempt >= max_exp:
            exp_delay = cap_s
        else:
            exp_delay = min(base_s * (2**clamped_attempt), cap_s)
    factor = rng(1.0 - jitter_fraction, 1.0 + jitter_fraction)
    return min(cap_s, max(0.0, exp_delay * factor))


def _is_terminal_moved(ack: EventAckFrame) -> bool:
    return ack.outcome == "moved" or ack.status == 409


def _is_terminal_not_found(ack: EventAckFrame) -> bool:
    return ack.outcome == "not_found" or ack.status == 404


def _is_applied_ack(ack: EventAckFrame, expected_count: int) -> bool:
    """Return whether *ack* completes the batch for HTTP/producer bookkeeping."""
    if _is_terminal_moved(ack) or _is_terminal_not_found(ack):
        return False
    if ack.outcome is not None:
        return ack.outcome == "applied" and ack.error is None and ack.applied == expected_count
    return ack.error is None and not ack.retryable and ack.applied == expected_count


def _is_broker_committed_applied(ack: EventAckFrame) -> bool:
    """Return whether *ack* proves an explicit v2 broker commit for ``ackFloor``.

    Legacy brokers (``outcome is None``) acknowledge moved sessions as success,
    so only explicit ``outcome == "applied"`` ACKs may advance ``ackFloor``.
    """
    return (
        not _is_terminal_moved(ack)
        and not _is_terminal_not_found(ack)
        and ack.outcome == "applied"
        and ack.error is None
        and ack.applied > 0
    )


def _is_admitted_tunnel_event(event: dict[str, Any]) -> bool:
    event_type = event.get("type")
    if event_type == "external_output_text_delta":
        return True
    data = event.get("data")
    if event_type == "external_conversation_item":
        return (
            isinstance(data, dict)
            and isinstance(data.get("source_id"), str)
            and bool(data["source_id"])
        )
    if event_type in _ADMITTED_DATA_EVENT_TYPES:
        return isinstance(data, dict)
    return False


class TunnelIngestUnsupported(Exception):
    """The connected server does not support event ingestion on this tunnel."""


@dataclass
class _QueuedEvents:
    """An admitted source batch retaining its lock, generation, and acknowledged prefix."""

    session_id: str
    events: list[dict[str, Any]]
    result: asyncio.Future[EventAckFrame]
    lock: asyncio.Lock
    generation: int = 0
    applied: int = 0


class RunnerEventDispatcher:
    """Queue source-replayable events; retain them until a server acknowledgement.

    Each forwarder awaits delivery before advancing its on-disk source cursor.
    A disconnected socket cancels only the current attempt: the worker waits
    for the next ready tunnel generation and retransmits source-keyed items.
    """

    def __init__(
        self,
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] | None = None,
        rng: Callable[[float, float], float] = random.uniform,
        on_ack_applied: AckAppliedCallback | None = None,
    ) -> None:
        self._state = "disconnected"
        self._state_changed = asyncio.Event()
        self._ever_ready = False
        self._send: Callable[[str], Awaitable[None]] | None = None
        self._pending: dict[str, asyncio.Future[EventAckFrame]] = {}
        self._queue: asyncio.Queue[_QueuedEvents] = asyncio.Queue(maxsize=_MAX_PENDING_BATCHES)
        # Retries retain their admission slot, leaving room to requeue without
        # both workers blocking behind producers that filled the queue.
        self._capacity = asyncio.BoundedSemaphore(_MAX_PENDING_BATCHES)
        self._locks: dict[str, asyncio.Lock] = {}
        self._workers: list[asyncio.Task[None]] = []
        self._retry_tasks: set[asyncio.Task[None]] = set()
        self._outstanding = 0
        self._last_dispatch_at: float | None = None
        self._sleep = sleep
        self._clock = clock
        self._rng = rng
        self._applied_listeners: list[AckAppliedCallback] = (
            [on_ack_applied] if on_ack_applied is not None else []
        )
        self._halted_sessions: dict[str, EventAckFrame] = {}
        self._retry_attempts: dict[str, int] = {}
        self._session_generations: dict[str, int] = {}

    def register_applied_listener(self, listener: AckAppliedCallback) -> Callable[[], None]:
        """Register a callback invoked only after broker-committed ``applied`` acks.

        Returns a zero-argument callable that unregisters *listener*.
        """
        self._applied_listeners.append(listener)

        def _unregister() -> None:
            with contextlib.suppress(ValueError):
                self._applied_listeners.remove(listener)

        return _unregister

    def is_session_halted(self, session_id: str) -> bool:
        """Return whether *session_id* received a terminal ``moved``/``not_found`` ack."""
        return session_id in self._halted_sessions

    def halted_ack(self, session_id: str) -> EventAckFrame | None:
        """Return the stored terminal ack for a halted session, if any."""
        return self._halted_sessions.get(session_id)

    def rebind_session(self, session_id: str) -> int:
        """Advance *session_id*'s binding generation and clear any terminal halt.

        Stale terminal ACKs from older in-flight deliveries cannot halt the
        rebound generation. Returns the new monotonic binding generation.
        """
        generation = self._session_generations.get(session_id, 0) + 1
        self._session_generations[session_id] = generation
        self._halted_sessions.pop(session_id, None)
        self._retry_attempts.pop(session_id, None)
        return generation

    def clear_session_halt(self, session_id: str) -> None:
        """Clear terminal halt state and advance *session_id*'s binding generation."""
        self.rebind_session(session_id)

    def _now(self) -> float:
        if self._clock is not None:
            return self._clock()
        return asyncio.get_running_loop().time()

    def _next_retry_delay(self, session_id: str) -> float:
        attempt = self._retry_attempts.get(session_id, 0)
        self._retry_attempts[session_id] = attempt + 1
        return compute_retry_backoff_s(attempt, rng=self._rng)

    def _reset_retry_backoff(self, session_id: str) -> None:
        self._retry_attempts.pop(session_id, None)

    def _mark_session_halted(self, session_id: str, ack: EventAckFrame) -> None:
        self._halted_sessions[session_id] = EventAckFrame(
            id=ack.id,
            applied=0,
            error=ack.error,
            retryable=False,
            status=ack.status,
            outcome=ack.outcome,
        )

    async def _notify_ack_applied(
        self,
        session_id: str,
        batch_id: str,
        events: list[dict[str, Any]],
        ack: EventAckFrame,
        generation: int,
    ) -> None:
        for listener in list(self._applied_listeners):
            if self._session_generations.get(session_id, 0) != generation:
                break
            try:
                maybe_awaitable = listener(session_id, batch_id, events, ack)
                if inspect.isawaitable(maybe_awaitable):
                    await maybe_awaitable
            except Exception:
                _logger.exception(
                    "on_ack_applied listener failed for session %s batch %s",
                    session_id,
                    batch_id,
                )

    def _schedule_retry(self, batch: _QueuedEvents, delay_s: float) -> None:
        """Sleep off-worker so backing-off sessions never starve healthy workers."""
        result = batch.result

        async def _requeue_after_backoff() -> None:
            requeued = False
            try:
                await self._sleep(delay_s)
                if result.done():
                    return
                self._queue.put_nowait(batch)
                requeued = True
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - surface unexpected sleep errors
                if not result.done():
                    result.set_exception(exc)
            finally:
                if not requeued:
                    batch.lock.release()
                    self._capacity.release()

        task = asyncio.create_task(
            _requeue_after_backoff(),
            name=f"runner-event-retry-{batch.session_id}",
        )
        self._retry_tasks.add(task)

        def _cancel_on_abandon(
            future: asyncio.Future[EventAckFrame],
            retry_task: asyncio.Task[None] = task,
        ) -> None:
            if future.cancelled():
                retry_task.cancel()

        result.add_done_callback(_cancel_on_abandon)

        def _cleanup(
            done_task: asyncio.Task[None],
            future: asyncio.Future[EventAckFrame] = result,
            cb: Callable[[asyncio.Future[EventAckFrame]], None] = _cancel_on_abandon,
        ) -> None:
            self._retry_tasks.discard(done_task)
            future.remove_done_callback(cb)

        task.add_done_callback(_cleanup)

    @property
    def is_ready(self) -> bool:
        """Return whether the tunnel transport is currently ready to send batches."""
        return self._state == "ready"

    @property
    def has_pending(self) -> bool:
        """Keep the runner alive while durable source events await an ACK."""
        return self._outstanding > 0

    @property
    def last_dispatch_at(self) -> float | None:
        """Loop time of the last server-acknowledged batch, if any.

        The runner idle watchdog reads this so an actively forwarding native
        sub-agent counts as runner work while its parent session is idle.
        """
        return self._last_dispatch_at

    def _set_state(self, state: str) -> None:
        self._state = state
        changed = self._state_changed
        self._state_changed = asyncio.Event()
        changed.set()

    def connected(self, send: Callable[[str], Awaitable[None]]) -> None:
        """Start capability negotiation for this connection generation."""
        self._send = send
        self._set_state("negotiating")

    async def _mode(self, *, initial_fallback: bool, preview: bool = False) -> bool:
        """Return tunnel support for this connection, waiting through outages."""
        while True:
            state = self._state
            changed = self._state_changed
            if state == "ready":
                return True
            if state == "unsupported":
                return False
            if state == "negotiating":
                try:
                    await asyncio.wait_for(changed.wait(), timeout=0.5)
                except TimeoutError:
                    if self._state == "negotiating":
                        self._set_state("unsupported")
                continue
            if initial_fallback and not self._ever_ready:
                try:
                    await asyncio.wait_for(changed.wait(), timeout=0.5)
                except TimeoutError:
                    return False
            elif preview:
                await asyncio.wait_for(changed.wait(), timeout=1.0)
            else:
                await changed.wait()

    async def wait_for_first_ready(self) -> bool:
        """Use HTTP on an old server, but retain work through a real outage."""
        if self._ever_ready and self._state == "disconnected":
            return True
        return await self._mode(initial_fallback=True)

    def ready(self, send: Callable[[str], Awaitable[None]]) -> None:
        """Enable delivery only after the current tunnel receives event.ready."""
        self._send = send
        self._ever_ready = True
        self._set_state("ready")

    def disconnected(self) -> None:
        """Wake pending attempts; source events remain queued for replay."""
        self._send = None
        self._set_state("disconnected")
        for future in self._pending.values():
            if not future.done():
                future.set_exception(ConnectionError("runner tunnel disconnected"))
        self._pending.clear()

    def acknowledge(self, ack: EventAckFrame) -> None:
        """Resolve only an acknowledgement from the current tunnel generation."""
        future = self._pending.pop(ack.id, None)
        if future is not None and not future.done():
            future.set_result(ack)

    async def submit(self, session_id: str, events: list[dict[str, Any]]) -> EventAckFrame:
        """Backpressure the producer until its ordered batch is acknowledged."""
        halted = self._halted_sessions.get(session_id)
        if halted is not None:
            return halted
        if not self._workers:
            self._workers = [
                asyncio.create_task(self._worker(), name=f"runner-event-worker-{i}")
                for i in range(2)
            ]
        # Capture generation before waiting on the session lock so a queued
        # batch cannot inherit a later rebind_session() generation.
        generation = self._session_generations.get(session_id, 0)
        result: asyncio.Future[EventAckFrame] = asyncio.get_running_loop().create_future()
        self._outstanding += 1
        lock = self._locks.setdefault(session_id, asyncio.Lock())
        owns_lock = False
        owns_capacity = False
        try:
            # Wait before taking a worker so one stalled session cannot occupy
            # both workers. The queued item owns the lock through delivery cleanup.
            await lock.acquire()
            owns_lock = True
            halted = self._halted_sessions.get(session_id)
            if halted is not None:
                return halted
            await self._capacity.acquire()
            owns_capacity = True
            self._queue.put_nowait(_QueuedEvents(session_id, events, result, lock, generation))
            owns_lock = False
            owns_capacity = False
            return await result
        finally:
            self._outstanding -= 1
            if not result.done():
                result.cancel()
            if owns_lock:
                lock.release()
            if owns_capacity:
                self._capacity.release()

    async def _worker(self) -> None:
        while True:
            batch = await self._queue.get()
            result = batch.result
            requeued = False
            try:
                if result.cancelled():
                    continue
                halted = self._halted_sessions.get(batch.session_id)
                if halted is not None:
                    result.set_result(
                        EventAckFrame(
                            id=halted.id,
                            applied=batch.applied,
                            error=halted.error,
                            retryable=False,
                            status=halted.status,
                            outcome=halted.outcome,
                        )
                    )
                    continue
                remaining = batch.events[batch.applied :]
                remaining_count = len(remaining)
                delivery = asyncio.create_task(self._deliver(batch.session_id, remaining))

                def stop_abandoned(
                    future: asyncio.Future[EventAckFrame],
                    delivery_task: asyncio.Task[EventAckFrame] = delivery,
                ) -> None:
                    if future.cancelled():
                        delivery_task.cancel()

                result.add_done_callback(stop_abandoned)
                try:
                    ack = await delivery
                finally:
                    result.remove_done_callback(stop_abandoned)
                if result.done():
                    continue
                stale_generation = batch.generation != self._session_generations.get(
                    batch.session_id, 0
                )
                if _is_terminal_moved(ack):
                    batch.applied += ack.applied
                    final_ack = EventAckFrame(
                        id=ack.id,
                        applied=batch.applied,
                        error=ack.error or "session_moved",
                        retryable=False,
                        status=409,
                        outcome="moved",
                    )
                    if not stale_generation:
                        self._mark_session_halted(batch.session_id, final_ack)
                        self._reset_retry_backoff(batch.session_id)
                    result.set_result(final_ack)
                elif _is_terminal_not_found(ack):
                    batch.applied += ack.applied
                    final_ack = EventAckFrame(
                        id=ack.id,
                        applied=batch.applied,
                        error=ack.error or "not_found",
                        retryable=False,
                        status=404,
                        outcome="not_found",
                    )
                    if not stale_generation:
                        self._mark_session_halted(batch.session_id, final_ack)
                        self._reset_retry_backoff(batch.session_id)
                    result.set_result(final_ack)
                elif _is_applied_ack(ack, remaining_count):
                    batch.applied += ack.applied
                    final_ack = EventAckFrame(
                        id=ack.id,
                        applied=batch.applied,
                        error=None,
                        retryable=False,
                        status=ack.status,
                        outcome=ack.outcome,
                    )
                    if not stale_generation:
                        self._reset_retry_backoff(batch.session_id)
                        if _is_broker_committed_applied(ack):
                            committed_events = list(remaining[: ack.applied])
                            await self._notify_ack_applied(
                                batch.session_id,
                                ack.id,
                                committed_events,
                                ack,
                                generation=batch.generation,
                            )
                    if not result.done():
                        result.set_result(final_ack)
                elif ack.outcome == "retry" or ack.retryable:
                    batch.applied += ack.applied
                    if all(
                        event["type"] == "external_output_text_delta" for event in batch.events
                    ):
                        raise ConnectionError("preview backpressure")
                    if stale_generation:
                        result.set_result(
                            EventAckFrame(
                                id=ack.id,
                                applied=batch.applied,
                                error=ack.error,
                                retryable=True,
                                status=ack.status,
                                outcome=ack.outcome,
                            )
                        )
                        continue
                    delay_s = self._next_retry_delay(batch.session_id)
                    self._schedule_retry(batch, delay_s)
                    requeued = True
                else:
                    batch.applied += ack.applied
                    if not stale_generation:
                        self._reset_retry_backoff(batch.session_id)
                        if _is_broker_committed_applied(ack):
                            committed_events = list(remaining[: ack.applied])
                            await self._notify_ack_applied(
                                batch.session_id,
                                ack.id,
                                committed_events,
                                ack,
                                generation=batch.generation,
                            )
                    if not result.done():
                        result.set_result(
                            EventAckFrame(
                                id=ack.id,
                                applied=batch.applied,
                                error=ack.error,
                                retryable=False,
                                status=ack.status,
                                outcome=ack.outcome,
                            )
                        )
            except asyncio.CancelledError:
                worker = asyncio.current_task()
                if not result.cancelled() or (worker is not None and worker.cancelling()):
                    for retry_task in list(self._retry_tasks):
                        retry_task.cancel()
                    raise
            except Exception as exc:  # noqa: BLE001 - propagate to the waiting producer.
                if not result.done():
                    result.set_exception(exc)
            finally:
                if not requeued:
                    batch.lock.release()
                    self._capacity.release()
                self._queue.task_done()

    async def _deliver(self, session_id: str, events: list[dict[str, Any]]) -> EventAckFrame:
        preview = all(event["type"] == "external_output_text_delta" for event in events)
        while True:
            if not await self._mode(initial_fallback=False, preview=preview):
                raise TunnelIngestUnsupported
            send = self._send
            if send is None:
                continue
            batch_id = uuid.uuid4().hex
            future: asyncio.Future[EventAckFrame] = asyncio.get_running_loop().create_future()
            self._pending[batch_id] = future
            try:
                await send(encode_frame(EventBatchFrame(batch_id, session_id, events)))
                ack = await asyncio.wait_for(future, timeout=30.0)
            except (ConnectionError, ConnectionClosed, OSError, TimeoutError):
                # An ACK can disappear after the server committed the item.
                # All durable events admitted here carry a stable source_id.
                if preview:
                    raise
                return EventAckFrame(batch_id, 0, retryable=True)
            finally:
                self._pending.pop(batch_id, None)
                # A disconnect may fail the future after its waiter stopped; mark it retrieved.
                if future.done() and not future.cancelled():
                    future.exception()
            # Only an acknowledged batch counts: a send that never reached the
            # server must not look like forwarder progress to the watchdog.
            self._last_dispatch_at = self._now()
            if ack.applied < 0 or ack.applied > len(events):
                raise ValueError("invalid event acknowledgement")
            return ack


class TunnelEventClient(httpx.AsyncClient):
    """Use the tunnel for supported native events; keep every other HTTP RPC."""

    def __init__(self, *, event_dispatcher: RunnerEventDispatcher, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._event_dispatcher = event_dispatcher

    async def post(self, *args: Any, **kwargs: Any) -> httpx.Response:
        url = args[0] if args else kwargs.get("url")
        if not isinstance(url, (str, httpx.URL)):
            return await super().post(*args, **kwargs)
        match = _EVENTS_PATH.search(urlsplit(str(url)).path)
        if match is None:
            return await super().post(*args, **kwargs)
        value: object = kwargs.get("json")
        if value is None and isinstance(kwargs.get("content"), bytes):
            try:
                value = json.loads(kwargs["content"])
            except ValueError:
                return await super().post(*args, **kwargs)
        if isinstance(value, dict):
            events = [value]
        elif isinstance(value, list) and value and all(isinstance(e, dict) for e in value):
            events = cast("list[dict[str, Any]]", value)
        else:
            return await super().post(*args, **kwargs)
        if not all(_is_admitted_tunnel_event(event) for event in events):
            return await super().post(*args, **kwargs)
        # Child-history callers inspect each item_id in the HTTP batch
        # acknowledgement; even a one-entry array needs a list response.
        session_id = unquote(match.group(1))
        if (
            (
                isinstance(value, list)
                and any(event.get("type") == "external_conversation_item" for event in events)
            )
            or len(events) > _MAX_EVENTS
            # The dispatcher assigns a 32-character UUID; both IDs count toward
            # the server's wire limit, even when the event payload alone fits.
            or len(encode_frame(EventBatchFrame("0" * 32, session_id, events)).encode("utf-8"))
            > _MAX_BATCH_BYTES
        ):
            return await super().post(*args, **kwargs)
        request = self.build_request("POST", url)
        halted = self._event_dispatcher.halted_ack(session_id)
        if halted is not None:
            return await self._ack_to_response(halted, event_count=len(events), request=request)
        if not await self._event_dispatcher.wait_for_first_ready():
            return await super().post(*args, **kwargs)
        try:
            submit = self._event_dispatcher.submit(session_id, events)
            if all(event["type"] == "external_output_text_delta" for event in events):
                ack = await asyncio.wait_for(submit, timeout=2.0)
            else:
                ack = await submit
        except TunnelIngestUnsupported:
            return await super().post(*args, **kwargs)
        except (ConnectionClosed, OSError):
            # Preview is best-effort. Final transcript items retain their
            # source cursor and will be retried after the tunnel returns.
            _logger.debug("Native event preview could not reach the server")
            return await self._synthetic_response(503, request=request)
        return await self._ack_to_response(ack, event_count=len(events), request=request)

    async def _ack_to_response(
        self,
        ack: EventAckFrame,
        *,
        event_count: int,
        request: httpx.Request,
    ) -> httpx.Response:
        if _is_terminal_moved(ack):
            return await self._synthetic_response(
                409,
                json={"detail": ack.error or "session_moved"},
                request=request,
            )
        if _is_terminal_not_found(ack):
            return await self._synthetic_response(
                404,
                json={"detail": ack.error or "not_found"},
                request=request,
            )
        if _is_applied_ack(ack, event_count):
            return await self._synthetic_response(202, request=request, json={"queued": False})
        if ack.outcome == "retry" or ack.retryable:
            status = 503
        elif ack.outcome == "rejected":
            if ack.status is not None:
                status = ack.status
            elif ack.error == ErrorCode.FORBIDDEN:
                status = 403
            else:
                status = 422
        elif ack.status is not None:
            status = ack.status
        elif ack.error == ErrorCode.FORBIDDEN:
            # Wrong-runner refusal (session moved to another host), not a malformed event.
            status = 403
        else:
            status = 422
        return await self._synthetic_response(
            status,
            json={"detail": ack.error or "event batch was not accepted"},
            request=request,
        )

    async def _synthetic_response(
        self, status: int, *, request: httpx.Request, json: object | None = None
    ) -> httpx.Response:
        """Run HTTP-compatible response hooks for successful tunnel progress."""
        response = httpx.Response(status, request=request, json=json)
        for hook in self.event_hooks.get("response", []):
            await hook(response)
        return response
