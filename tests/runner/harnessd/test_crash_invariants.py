"""Fast in-process 4x5 crash/recovery matrix and seeded property invariants (ZERO sleeps).

Replaces redundant real-subprocess crash matrix cells with in-process fakes wired
through the real ``HarnessdClient``, ``HarnessdSessionBridge``, and
``RunnerEventDispatcher``:
- ``_DurableFakeDaemon``: durable per-session journal, ``ack_floor``,
  ``process_loss_count`` (``MAX_PROCESS_LOSS = 3``), 3-way usage reconciliation,
  open approval/policy tracking, and simulated crash/restart.
- ``_FakeBroker``: simulated ``omg-store`` commit with ``source_id``,
  ``turn_edge_id``, and ``(elicitation_id, request_digest)`` deduplication,
  ``event-ack-v2`` outcome injection, monotonic usage/daily-cost tracking, and
  early-resolved approval caching.

Includes deterministic seeded property-based tests (no third-party dependencies)
for dedup, ``ackFloor`` monotonicity, and usage/budget monotonicity.
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from omnigent.runner.harnessd.bridge import (
    HARNESSD_FAIL_CLOSED_PHASES,
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    AckFloorTracker,
    ApprovalVerdict,
    HarnessdSessionBridge,
    PolicyVerdict,
)
from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.errors import RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED
from omnigent.runner.harnessd.protocol import (
    MAX_PROCESS_LOSS,
    UsageSnapshot,
    monotonic_merge_usage,
)
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import (
    EventAckFrame,
    EventBatchFrame,
    decode_frame,
)
from tests.runner.harnessd._fake_daemon import (
    FakeClock,
    FakeHarnessdServer,
    _RpcErrorSignal,
)

PROPERTY_SEED = 20261221


# =============================================================================
# Durable in-process fakes (journal + broker commit + crash/restart)
# =============================================================================


@dataclass
class _JournalEntry:
    seq: int
    kind: str
    event: dict[str, Any]
    streamed: bool = True
    ts_ms: int = 1_700_000_000_000


@dataclass
class _DurableSessionState:
    session_id: str
    journal: list[_JournalEntry] = field(default_factory=list)
    ack_floor: int = 0
    next_seq: int = 1
    process_loss_count: int = 0
    vendor_usage: UsageSnapshot | None = None
    reconciled_usage: UsageSnapshot | None = None
    open_approvals: dict[str, dict[str, Any]] = field(default_factory=dict)
    open_policies: dict[str, dict[str, Any]] = field(default_factory=dict)
    applied_verdicts: set[str] = field(default_factory=set)
    cancelled_turns: set[str] = field(default_factory=set)
    active_turn_id: str | None = None
    external_session_id: str | None = None
    harness: str = "fake"
    codex_home: str | None = None
    claude_config_dir: str | None = None


class _DurableFakeDaemon(FakeHarnessdServer):
    """Fake ``omg-harnessd`` whose durable log survives stop()/restart() cycles."""

    def __init__(
        self,
        *,
        shared_sessions: dict[str, _DurableSessionState] | None = None,
        runtime_dir: Any = None,
    ) -> None:
        super().__init__(runtime_dir=runtime_dir)
        self.sessions: dict[str, _DurableSessionState] = (
            shared_sessions if shared_sessions is not None else {}
        )
        self.custom_handlers["session.open"] = self._handle_open
        self.custom_handlers["session.attach"] = self._handle_attach
        self.custom_handlers["session.ack"] = self._handle_ack
        self.custom_handlers["daemon.reconcile"] = self._handle_reconcile
        self.custom_handlers["turn.start"] = self._handle_turn_start
        self.custom_handlers["turn.cancel"] = self._handle_turn_cancel
        self.custom_handlers["approval.verdict"] = self._handle_approval_verdict
        self.custom_handlers["policy.verdict"] = self._handle_policy_verdict

    def ensure_session(self, session_id: str) -> _DurableSessionState:
        state = self.sessions.get(session_id)
        if state is None:
            state = _DurableSessionState(
                session_id=session_id,
                external_session_id=f"ext-{session_id}",
            )
            self.sessions[session_id] = state
        return state

    def append_record(
        self,
        session_id: str,
        event: dict[str, Any],
        *,
        streamed: bool = True,
    ) -> _JournalEntry:
        state = self.ensure_session(session_id)
        entry = _JournalEntry(
            seq=state.next_seq,
            kind=str(event["type"]),
            event=dict(event),
            streamed=streamed,
        )
        state.next_seq += 1
        state.journal.append(entry)
        return entry

    async def append_and_emit(
        self,
        session_id: str,
        event: dict[str, Any],
        *,
        streamed: bool = True,
        emit: bool = True,
        writer: asyncio.StreamWriter | None = None,
    ) -> _JournalEntry:
        entry = self.append_record(session_id, event, streamed=streamed)
        state = self.ensure_session(session_id)
        etype = entry.kind
        if etype == "approval.request":
            eid = str(event["elicitation_id"])
            if eid not in state.applied_verdicts:
                state.open_approvals[eid] = dict(event)
        elif etype == "policy.evaluate":
            eval_id = str(event["evaluation_id"])
            if eval_id not in state.applied_verdicts:
                state.open_policies[eval_id] = dict(event)
        elif etype == "usage.report":
            snap = UsageSnapshot(
                model=str(event.get("model", "fake-model")),
                input_tokens=int(event.get("input_tokens", 0)),
                output_tokens=int(event.get("output_tokens", 0)),
                cost_usd=float(event.get("cost_usd", 0.0)),
                usage_seq=int(event.get("usage_seq", 0)),
            )
            state.reconciled_usage = _merge_opt_usage(state.reconciled_usage, snap)
        elif etype in ("turn.done", "turn.cancelled"):
            if etype == "turn.cancelled":
                state.cancelled_turns.add(str(event.get("turn_id", "")))
            if state.active_turn_id == event.get("turn_id"):
                state.active_turn_id = None

        if streamed and emit:
            await self.emit_session_event(
                session_id,
                entry.seq,
                entry.event,
                ts_ms=entry.ts_ms,
                writer=writer,
            )
        return entry

    def reconcile_usage(
        self,
        session_id: str,
        baseline: UsageSnapshot | None = None,
    ) -> UsageSnapshot | None:
        state = self.ensure_session(session_id)
        merged = state.reconciled_usage
        if state.vendor_usage is not None:
            merged = _merge_opt_usage(merged, state.vendor_usage)
        for rec in state.journal:
            if rec.kind == "usage.report":
                snap = UsageSnapshot(
                    model=str(rec.event.get("model", "fake-model")),
                    input_tokens=int(rec.event.get("input_tokens", 0)),
                    output_tokens=int(rec.event.get("output_tokens", 0)),
                    cost_usd=float(rec.event.get("cost_usd", 0.0)),
                    usage_seq=int(rec.event.get("usage_seq", 0)),
                )
                merged = _merge_opt_usage(merged, snap)
        if baseline is not None:
            merged = _merge_opt_usage(merged, baseline)
        state.reconciled_usage = merged
        return merged

    def simulate_daemon_crash_reconcile(self, session_id: str) -> dict[str, Any]:
        """Simulate K2 daemon crash + restart reconciliation (OrphanReaper semantics)."""
        state = self.ensure_session(session_id)
        state.process_loss_count += 1
        cancelled_elicits = sorted(state.open_approvals.keys())
        for eid in cancelled_elicits:
            state.open_approvals.pop(eid, None)
            self.append_record(
                session_id,
                {"type": "approval.cancel", "elicitation_id": eid, "reason": "daemon_lost"},
                streamed=False,
            )
        for eval_id, pol in list(state.open_policies.items()):
            state.open_policies.pop(eval_id, None)
            phase = str(pol.get("phase", ""))
            if phase in HARNESSD_FAIL_CLOSED_PHASES or phase not in (
                "PHASE_LLM_REQUEST",
                "PHASE_LLM_RESPONSE",
            ):
                self.append_record(
                    session_id,
                    {
                        "type": "policy.verdict_applied",
                        "evaluation_id": eval_id,
                        "phase": phase,
                        "action": POLICY_ACTION_DENY,
                        "fail_closed": True,
                    },
                    streamed=True,
                )
                state.applied_verdicts.add(eval_id)
        state.active_turn_id = None
        return {
            "session_id": session_id,
            "reason": "daemon_killed",
            "process_loss_count": state.process_loss_count,
            "cancelled_elicitation_ids": cancelled_elicits,
        }

    def fail_closed_on_python_loss(self, session_id: str) -> list[_JournalEntry]:
        """Simulate daemon failing closed open policies when Python runner disconnects."""
        state = self.ensure_session(session_id)
        emitted: list[_JournalEntry] = []
        for eval_id, pol in list(state.open_policies.items()):
            phase = str(pol.get("phase", ""))
            if phase in HARNESSD_FAIL_CLOSED_PHASES:
                state.open_policies.pop(eval_id, None)
                state.applied_verdicts.add(eval_id)
                emitted.append(
                    self.append_record(
                        session_id,
                        {
                            "type": "policy.verdict_applied",
                            "evaluation_id": eval_id,
                            "phase": phase,
                            "action": POLICY_ACTION_DENY,
                            "fail_closed": True,
                        },
                        streamed=True,
                    )
                )
                emitted.append(
                    self.append_record(
                        session_id,
                        {
                            "type": "turn.done",
                            "turn_id": pol.get("turn_id", "t1"),
                            "status": "failed",
                            "turn_edge_id": f"fail-closed:{eval_id}",
                        },
                        streamed=True,
                    )
                )
                state.active_turn_id = None
        return emitted

    async def restart(self) -> _DurableFakeDaemon:
        """Stop this daemon and spawn a fresh one sharing only the durable log."""
        runtime_dir = self.runtime_dir
        await self.stop()
        fresh = _DurableFakeDaemon(shared_sessions=self.sessions, runtime_dir=runtime_dir)
        await fresh.start()
        return fresh

    async def _handle_open(
        self,
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        state = self.ensure_session(sid)
        state.harness = str(params.get("harness", state.harness))
        env = params.get("env")
        if isinstance(env, dict) and isinstance(env.get("CODEX_HOME"), str):
            codex_home = Path(env["CODEX_HOME"]).expanduser().resolve(strict=False)
            real_codex = (Path.home() / ".codex").expanduser().resolve(strict=False)
            assert not codex_home.is_relative_to(real_codex)
            state.codex_home = str(codex_home)
        if isinstance(env, dict):
            raw_claude_dir = env.get("CLAUDE_CONFIG_DIR") or env.get(
                "OMNIGENT_CLAUDE_ACCOUNT_HOME"
            )
            if isinstance(raw_claude_dir, str):
                claude_dir = Path(raw_claude_dir).expanduser().resolve(strict=False)
                real_claude = (Path.home() / ".claude").expanduser().resolve(strict=False)
                assert not claude_dir.is_relative_to(real_claude)
                state.claude_config_dir = str(claude_dir)
        reattached = len(state.journal) > 0
        baseline = _parse_usage_param(params.get("native_usage_baseline"))
        self.reconcile_usage(sid, baseline)
        latest_seq = state.journal[-1].seq if state.journal else 0
        return {
            "session_id": sid,
            "external_session_id": state.external_session_id,
            "reattached": reattached,
            "fresh_owed": False,
            "ack_floor": state.ack_floor,
            "latest_seq": latest_seq,
            "process_loss_count": state.process_loss_count,
            "child_pid": 5150,
        }

    async def _handle_attach(
        self,
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        state = self.ensure_session(sid)
        req_floor = int(params.get("ack_floor", state.ack_floor))
        baseline = _parse_usage_param(params.get("native_usage_baseline"))
        reconciled = self.reconcile_usage(sid, baseline)
        # Replay strictly seq > req_floor.
        for rec in state.journal:
            if rec.streamed and rec.seq > req_floor:
                await self.emit_session_event(
                    sid,
                    rec.seq,
                    rec.event,
                    ts_ms=rec.ts_ms,
                    writer=writer,
                )
        latest_seq = state.journal[-1].seq if state.journal else 0
        return {
            "session_id": sid,
            "reattached": True,
            "fresh_owed": False,
            "ack_floor": req_floor,
            "latest_seq": latest_seq,
            "exited": False,
            "child_start_time": 123456,
            "open_approvals": [
                {
                    "elicitation_id": a["elicitation_id"],
                    "request_digest": a["request_digest"],
                    "params": a.get("params", {}),
                    "turn_id": a.get("turn_id"),
                }
                for a in state.open_approvals.values()
            ],
            "open_policies": [
                {
                    "evaluation_id": p["evaluation_id"],
                    "phase": p["phase"],
                    "data": p.get("data", {}),
                }
                for p in state.open_policies.values()
            ],
            "reconciled_usage": (
                {
                    "model": reconciled.model,
                    "input_tokens": reconciled.input_tokens,
                    "output_tokens": reconciled.output_tokens,
                    "cost_usd": reconciled.cost_usd,
                    "usage_seq": reconciled.usage_seq,
                }
                if reconciled is not None
                else None
            ),
        }

    async def _handle_ack(
        self,
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        state = self.ensure_session(sid)
        requested = int(params["ack_floor"])
        state.ack_floor = max(state.ack_floor, requested)
        self.ack_floors[sid] = state.ack_floor
        return {"session_id": sid, "ack_floor": state.ack_floor}

    async def _handle_reconcile(
        self,
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        orphans: list[dict[str, Any]] = []
        for known in params.get("known_sessions", []):
            sid = str(known["session_id"])
            if known.get("status") == "running":
                orphans.append(self.simulate_daemon_crash_reconcile(sid))
        return {"live_sessions": [], "orphaned_sessions": orphans}

    async def _handle_turn_start(
        self,
        _method: str,
        params: dict[str, Any],
        _writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        state = self.ensure_session(sid)
        if state.process_loss_count >= MAX_PROCESS_LOSS:
            raise _RpcErrorSignal(
                RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED,
                f"process loss limit exceeded ({state.process_loss_count})",
            )
        state.active_turn_id = str(params["turn_id"])
        return {
            "session_id": sid,
            "turn_id": state.active_turn_id,
            "accepted": True,
            "resend_count": 0,
        }

    async def _handle_turn_cancel(
        self,
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        tid = str(params.get("turn_id", ""))
        state = self.ensure_session(sid)
        # Emit turn.cancelled at most once per (session_id, turn_id).
        if tid not in state.cancelled_turns:
            turn_edge_id = (
                f"turn:{tid}:cancelled"
                if state.harness in ("codex", "claude")
                else f"cancel:{sid}:{tid}"
            )
            await self.append_and_emit(
                sid,
                {
                    "type": "turn.cancelled",
                    "turn_id": tid,
                    "turn_edge_id": turn_edge_id,
                    "reason": params.get("reason", "cancelled"),
                },
                writer=writer,
            )
        return {"session_id": sid, "cancelled": True}

    async def _handle_approval_verdict(
        self,
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        eid = str(params["elicitation_id"])
        state = self.ensure_session(sid)
        if eid not in state.applied_verdicts:
            state.open_approvals.pop(eid, None)
            state.applied_verdicts.add(eid)
            self.append_record(
                sid,
                {"type": "approval.verdict", "elicitation_id": eid, "action": params["action"]},
                streamed=False,
            )
            await self.append_and_emit(
                sid,
                {
                    "type": "approval.verdict_applied",
                    "elicitation_id": eid,
                    "request_digest": params["request_digest"],
                    "action": params["action"],
                    "verdict_seq": params.get("verdict_seq", 1),
                },
                writer=writer,
            )
        return {"session_id": sid, "elicitation_id": eid, "accepted": True}

    async def _handle_policy_verdict(
        self,
        _method: str,
        params: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> dict[str, Any]:
        sid = str(params["session_id"])
        eval_id = str(params["evaluation_id"])
        state = self.ensure_session(sid)
        if eval_id not in state.applied_verdicts:
            state.open_policies.pop(eval_id, None)
            state.applied_verdicts.add(eval_id)
            self.append_record(
                sid,
                {"type": "policy.verdict", "evaluation_id": eval_id, "action": params["action"]},
                streamed=False,
            )
            await self.append_and_emit(
                sid,
                {
                    "type": "policy.verdict_applied",
                    "evaluation_id": eval_id,
                    "phase": params["phase"],
                    "action": params["action"],
                },
                writer=writer,
            )
        return {"session_id": sid, "evaluation_id": eval_id, "accepted": True}


def _merge_opt_usage(a: UsageSnapshot | None, b: UsageSnapshot) -> UsageSnapshot:
    if a is None:
        return b
    return monotonic_merge_usage(a, b)


def _parse_usage_param(raw: Any) -> UsageSnapshot | None:
    if not isinstance(raw, dict):
        return None
    return UsageSnapshot(
        model=str(raw.get("model", "fake-model")),
        input_tokens=int(raw.get("input_tokens", 0)),
        output_tokens=int(raw.get("output_tokens", 0)),
        cost_usd=float(raw.get("cost_usd", 0.0)),
        usage_seq=int(raw.get("usage_seq", 0)),
    )


class _FakeBroker:
    """In-process ``omg-store`` simulator with dedup, monotonic usage, and Ack injection."""

    def __init__(self, *, budget_usd: float | None = None) -> None:
        self.items_by_source: dict[tuple[str, str], dict[str, Any]] = {}
        self.terminal_edges: dict[tuple[str, str], dict[str, Any]] = {}
        self.terminal_events: list[tuple[str, dict[str, Any]]] = []
        self.usage_by_session: dict[str, UsageSnapshot] = {}
        self.daily_cost_usd: float = 0.0
        self.live_status: dict[str, str] = {}
        self.budget_usd = budget_usd
        self.approval_cards: dict[tuple[str, str], dict[str, Any]] = {}
        self.approval_verdicts: dict[tuple[str, str], ApprovalVerdict] = {}
        self.hold_sends = False
        self.next_ack_override: EventAckFrame | None = None
        self.batches_seen: list[EventBatchFrame] = []
        self.committed_usage_seqs: set[tuple[str, int]] = set()
        self.usage_event_count: dict[str, int] = {}

    def apply_batch(self, session_id: str, events: tuple[dict[str, Any], ...]) -> None:
        for ev in events:
            etype = ev.get("type")
            data = ev.get("data") or {}
            if etype == "external_conversation_item":
                sid = str(data.get("source_id", ""))
                if sid:
                    self.items_by_source.setdefault((session_id, sid), dict(data))
            elif etype == "external_session_status":
                status = str(data.get("status", "idle"))
                edge = str(data.get("turn_edge_id", ""))
                if edge:
                    key = (session_id, edge)
                    if key in self.terminal_edges:
                        continue
                    self.terminal_edges[key] = dict(data)
                if data.get("cancelled") or data.get("turn_completed") or status == "failed":
                    self.terminal_events.append((session_id, dict(data)))
                self.live_status[session_id] = status
            elif etype == "external_session_usage":
                usage_seq = int(data.get("usage_seq", 0))
                if usage_seq and (session_id, usage_seq) in self.committed_usage_seqs:
                    continue
                if usage_seq:
                    self.committed_usage_seqs.add((session_id, usage_seq))
                self.usage_event_count[session_id] = self.usage_event_count.get(session_id, 0) + 1
                incoming = UsageSnapshot(
                    model=str(data.get("model", "fake-model")),
                    input_tokens=int(data.get("input_tokens", 0)),
                    output_tokens=int(data.get("output_tokens", 0)),
                    cost_usd=float(data.get("cost_usd", 0.0)),
                    usage_seq=usage_seq,
                )
                prev = self.usage_by_session.get(session_id)
                prev_cost = prev.cost_usd if prev is not None else 0.0
                merged = monotonic_merge_usage(prev, incoming) if prev is not None else incoming
                self.usage_by_session[session_id] = merged
                # Only the strictly positive delta increments daily cost.
                if merged.cost_usd > prev_cost:
                    self.daily_cost_usd += merged.cost_usd - prev_cost

    def make_sender(self, dispatcher: RunnerEventDispatcher) -> Any:
        async def _send(text: str) -> None:
            frame = decode_frame(text)
            assert isinstance(frame, EventBatchFrame)
            self.batches_seen.append(frame)
            if self.hold_sends:
                return
            if self.next_ack_override is not None:
                override = self.next_ack_override
                self.next_ack_override = None
                dispatcher.acknowledge(
                    EventAckFrame(
                        id=frame.id,
                        applied=override.applied,
                        error=override.error,
                        retryable=override.retryable,
                        status=override.status,
                        outcome=override.outcome,
                    )
                )
                return
            self.apply_batch(frame.session_id, frame.events)
            dispatcher.acknowledge(
                EventAckFrame(frame.id, len(frame.events), status=202, outcome="applied")
            )

        return _send

    def items_for(self, session_id: str) -> list[dict[str, Any]]:
        return [v for (sid, _), v in self.items_by_source.items() if sid == session_id]

    def cards_for(self, session_id: str, elicitation_id: str) -> list[dict[str, Any]]:
        key = (session_id, elicitation_id)
        return [self.approval_cards[key]] if key in self.approval_cards else []

    def evaluate_budget_policy(self, session_id: str, phase: str) -> PolicyVerdict:
        if (
            self.budget_usd is not None
            and phase in HARNESSD_FAIL_CLOSED_PHASES
            and session_id in self.usage_by_session
            and self.usage_by_session[session_id].cost_usd >= self.budget_usd
        ):
            return PolicyVerdict(action=POLICY_ACTION_DENY, reason="session_cost_budget_exceeded")
        return PolicyVerdict(action=POLICY_ACTION_ALLOW)


class _BrokerApprovalProxy:
    """In-process approval proxy backed by ``_FakeBroker`` with (id, digest) dedup."""

    def __init__(
        self,
        broker: _FakeBroker,
        *,
        gate: asyncio.Event | None = None,
        auto_verdict: ApprovalVerdict | None = None,
    ) -> None:
        self.broker = broker
        self.gate = gate
        self.auto_verdict = auto_verdict or ApprovalVerdict(action="accept", verdict_seq=1)
        self.card_created = asyncio.Event()
        self.cancellations: list[tuple[str, str, str]] = []
        self.requests_seen: list[tuple[str, str, str]] = []

    async def request_approval(
        self,
        session_id: str,
        elicitation_id: str,
        request_digest: str,
        params: dict[str, Any],
        *,
        turn_id: str | None = None,
    ) -> ApprovalVerdict:
        self.requests_seen.append((session_id, elicitation_id, request_digest))
        key = (session_id, elicitation_id)
        existing = self.broker.approval_cards.get(key)
        if existing is None:
            self.broker.approval_cards[key] = {
                "elicitation_id": elicitation_id,
                "request_digest": request_digest,
                "params": dict(params),
                "status": "pending",
            }
        else:
            assert existing["request_digest"] == request_digest
        self.card_created.set()
        if key in self.broker.approval_verdicts:
            return self.broker.approval_verdicts[key]
        if self.gate is not None:
            await self.gate.wait()
        verdict = self.broker.approval_verdicts.get(key, self.auto_verdict)
        self.broker.approval_cards[key]["status"] = "resolved"
        return verdict

    async def cancel_approval(
        self,
        session_id: str,
        elicitation_id: str,
        *,
        reason: str = "daemon_lost",
    ) -> None:
        self.cancellations.append((session_id, elicitation_id, reason))
        key = (session_id, elicitation_id)
        if key in self.broker.approval_cards:
            self.broker.approval_cards[key]["status"] = "cancelled"


async def _shutdown_dispatcher(dispatcher: RunnerEventDispatcher) -> None:
    for worker in list(dispatcher._workers):
        worker.cancel()
    if dispatcher._workers:
        await asyncio.gather(*dispatcher._workers, return_exceptions=True)


async def _open_bridge(
    daemon: _DurableFakeDaemon,
    broker: _FakeBroker,
    *,
    approval_proxy: _BrokerApprovalProxy | None = None,
    policy_evaluator: Any = None,
) -> tuple[HarnessdClient, HarnessdSessionBridge, RunnerEventDispatcher, FakeClock]:
    clock = FakeClock()
    dispatcher = RunnerEventDispatcher(sleep=clock.sleep, clock=clock)
    dispatcher.ready(broker.make_sender(dispatcher))
    client = HarnessdClient(socket_path=daemon.socket_path, token_path=daemon.token_path)
    await client.connect()
    bridge = HarnessdSessionBridge(
        client,
        dispatcher,
        approval_proxy=approval_proxy,
        policy_evaluator=policy_evaluator,
        clock=clock,
        sleep=clock.sleep,
    )
    return client, bridge, dispatcher, clock


async def _close_bridge(
    client: HarnessdClient,
    bridge: HarnessdSessionBridge,
    dispatcher: RunnerEventDispatcher,
) -> None:
    await bridge.close()
    await client.close()
    await _shutdown_dispatcher(dispatcher)


def _msg_event(source_id: str, text: str, turn_id: str = "t1") -> dict[str, Any]:
    return {
        "type": "turn.item",
        "turn_id": turn_id,
        "source_id": source_id,
        "item": {
            "item_type": "message",
            "item_data": {
                "role": "assistant",
                "content": [{"type": "output_text", "text": text}],
            },
        },
    }


def _usage_event(
    usage_seq: int,
    input_tokens: int,
    output_tokens: int,
    cost_usd: float,
    *,
    model: str = "fake-model",
    turn_edge_id: str | None = None,
) -> dict[str, Any]:
    ev: dict[str, Any] = {
        "type": "usage.report",
        "usage_seq": usage_seq,
        "model": model,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cost_usd": cost_usd,
        "cumulative": True,
    }
    if turn_edge_id is not None:
        ev["turn_edge_id"] = turn_edge_id
    return ev


# =============================================================================
# K1: Python runner crash (daemon + journal survive)
# =============================================================================


async def test_inproc_k1_c1_stream_replays_strictly_above_ack_floor() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit("s", _msg_event("src-1", "one"))
        await daemon.append_and_emit(
            "s", {"type": "turn.done", "turn_id": "t1", "turn_edge_id": "e1"}
        )
        await c1.ping()
        await b1.flush()
        floor_t1 = daemon.ensure_session("s").ack_floor
        assert floor_t1 == 2

        # Hold broker sends so turn 2 fsyncs to journal without committing to broker.
        broker.hold_sends = True
        await daemon.append_and_emit("s", _msg_event("src-2", "two", turn_id="t2"))
        await daemon.append_and_emit(
            "s", {"type": "turn.done", "turn_id": "t2", "turn_edge_id": "e2"}
        )
        await c1.ping()
        await c1.flush_events()
        assert len(broker.items_for("s")) == 1
        assert daemon.ensure_session("s").ack_floor == floor_t1
        await _close_bridge(c1, b1, d1)

        # Fresh Python worker attaches at floor_t1 and replays strictly seq > floor_t1.
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=floor_t1)
            await c2.ping()
            await b2.flush()
            assert [it["source_id"] for it in broker.items_for("s")] == ["src-1", "src-2"]
            assert daemon.ensure_session("s").ack_floor == 4
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k1_c2_usage_budget_monotonic_and_enforced() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit("s", _usage_event(1, 100, 50, 0.60, turn_edge_id="u1"))
        await c1.ping()
        await b1.flush()
        assert broker.daily_cost_usd == pytest.approx(0.60)

        broker.hold_sends = True
        await daemon.append_and_emit("s", _usage_event(2, 250, 120, 1.25, turn_edge_id="u2"))
        await c1.ping()
        await c1.flush_events()
        assert broker.daily_cost_usd == pytest.approx(0.60)
        await _close_bridge(c1, b1, d1)

        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(
            daemon,
            broker,
            policy_evaluator=lambda sid, _eid, phase, _d: _async_val(
                broker.evaluate_budget_policy(sid, phase)
            ),
        )
        try:
            await b2.attach_session(
                "s",
                ack_floor=1,
                native_usage_baseline=UsageSnapshot(
                    model="fake-model",
                    input_tokens=100,
                    output_tokens=50,
                    cost_usd=0.60,
                    usage_seq=1,
                ),
            )
            await c2.ping()
            await b2.flush()
            assert broker.usage_by_session["s"].cost_usd == pytest.approx(1.25)
            assert broker.daily_cost_usd == pytest.approx(1.25)

            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": "eval_k1_budget",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool": "expensive"},
                },
            )
            await c2.ping()
            await b2.flush()
            verdicts = [p for m, p in daemon.received_calls if m == "policy.verdict"]
            assert verdicts[-1]["action"] == POLICY_ACTION_DENY
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k1_c3_approval_recovers_cached_verdict_with_one_card() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = "elicit_inproc_k1_c3"
    digest = "sha256:k1c3"
    try:
        gate = asyncio.Event()
        proxy1 = _BrokerApprovalProxy(broker, gate=gate)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy1)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": digest,
                "params": {"tool": "deploy"},
            },
        )
        await proxy1.card_created.wait()
        await _close_bridge(c1, b1, d1)
        gate.set()

        # Human resolves while Python is down; cached in broker verdict map.
        broker.approval_verdicts[("s", elicit_id)] = ApprovalVerdict(
            action="accept", verdict_seq=1
        )

        proxy2 = _BrokerApprovalProxy(broker)
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy2)
        try:
            await b2.attach_session("s", ack_floor=0)
            await daemon.append_and_emit("s", _msg_event("src-post-app", "deployed"))
            await c2.ping()
            await b2.flush()
            assert len(broker.cards_for("s", elicit_id)) == 1
            applied = [
                r
                for r in daemon.ensure_session("s").journal
                if r.kind == "approval.verdict_applied"
            ]
            assert len(applied) == 1
            assert applied[0].event["action"] == "accept"
            assert [it["source_id"] for it in broker.items_for("s")] == ["src-post-app"]
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k1_c4_fail_closed_policy_on_python_loss() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        never = asyncio.Event()

        async def _hang(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            await never.wait()
            return PolicyVerdict(action=POLICY_ACTION_ALLOW)

        c1, b1, d1, _ = await _open_bridge(daemon, broker, policy_evaluator=_hang)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": "eval_k1_c4",
                "phase": "PHASE_TOOL_CALL",
                "data": {"tool": "rm_rf"},
            },
        )
        await c1.ping()
        await _close_bridge(c1, b1, d1)
        never.set()

        daemon.fail_closed_on_python_loss("s")

        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            verdicts = [
                r.event
                for r in daemon.ensure_session("s").journal
                if r.kind == "policy.verdict_applied"
            ]
            assert len(verdicts) == 1
            assert verdicts[0]["action"] == POLICY_ACTION_DENY
            assert verdicts[0]["fail_closed"] is True
            assert broker.live_status["s"] == "failed"
            assert broker.items_for("s") == []
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k1_c5_cancel_replays_terminal_status_once() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {"type": "turn.status", "turn_id": "t1", "status": "running", "turn_edge_id": "run1"},
        )
        await c1.ping()
        await b1.flush()
        assert broker.live_status["s"] == "running"

        broker.hold_sends = True
        await daemon.append_and_emit(
            "s",
            {
                "type": "turn.cancelled",
                "turn_id": "t1",
                "turn_edge_id": "cancel:s:t1",
                "reason": "user",
            },
        )
        await c1.ping()
        await c1.flush_events()
        assert broker.live_status["s"] == "running"
        await _close_bridge(c1, b1, d1)

        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=1)
            await c2.ping()
            await b2.flush()
            assert broker.live_status["s"] == "idle"
            assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


# =============================================================================
# K2: Daemon crash + restart + OrphanReaper + MAX_PROCESS_LOSS = 3
# =============================================================================


async def test_inproc_k2_c1_stream_enforces_max_process_loss() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit("s", _msg_event("src-1", "before-kill"))
        await c1.ping()
        await b1.flush()
        await _close_bridge(c1, b1, d1)

        for loss_idx in range(1, MAX_PROCESS_LOSS + 1):
            daemon = await daemon.restart()
            c, b, d, _ = await _open_bridge(daemon, broker)
            rec = await b.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert rec.orphaned_sessions[0].process_loss_count == loss_idx
            await _close_bridge(c, b, d)

        c_last, b_last, d_last, _ = await _open_bridge(daemon, broker)
        try:
            await b_last.open_session("s", "fake", "/tmp/w")
            with pytest.raises(Exception) as exc_info:
                await c_last.turn_start("s", "t-over-limit", "nope")
            assert getattr(exc_info.value, "code", None) == RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED
            assert [it["source_id"] for it in broker.items_for("s")] == ["src-1"]
        finally:
            await _close_bridge(c_last, b_last, d_last)
    finally:
        await daemon.stop()


async def test_inproc_k2_c2_reconciles_vendor_usage_and_enforces_budget() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit("s", _usage_event(1, 100, 40, 0.40))
        await c1.ping()
        await b1.flush()
        # Vendor wrote higher unreported usage right before daemon crash.
        daemon.ensure_session("s").vendor_usage = UsageSnapshot(
            model="fake-model",
            input_tokens=300,
            output_tokens=150,
            cost_usd=1.50,
            usage_seq=2,
        )
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(
            daemon,
            broker,
            policy_evaluator=lambda sid, _e, phase, _d: _async_val(
                broker.evaluate_budget_policy(sid, phase)
            ),
        )
        try:
            await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            await b2.open_session(
                "s",
                "fake",
                "/tmp/w",
                native_usage_baseline=UsageSnapshot(
                    model="fake-model",
                    input_tokens=100,
                    output_tokens=40,
                    cost_usd=0.40,
                    usage_seq=1,
                ),
            )
            # Reconciled vendor usage (1.50) beats journal (0.40) and baseline (0.40).
            assert daemon.ensure_session("s").reconciled_usage is not None
            assert daemon.ensure_session("s").reconciled_usage.cost_usd == pytest.approx(1.50)
            await daemon.append_and_emit(
                "s", _usage_event(2, 300, 150, 1.50, turn_edge_id="reconciled-u2")
            )
            await c2.ping()
            await b2.flush()
            assert broker.daily_cost_usd == pytest.approx(1.50)
            assert broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == (
                POLICY_ACTION_DENY
            )
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k2_c3_orphaned_approval_cancelled_on_reconcile() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = "elicit_inproc_k2_c3"
    try:
        gate = asyncio.Event()
        proxy = _BrokerApprovalProxy(broker, gate=gate)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": "sha256:k2c3",
                "params": {"tool": "delete_table"},
            },
        )
        await proxy.card_created.wait()
        await _close_bridge(c1, b1, d1)
        gate.set()

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            rec = await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert elicit_id in rec.orphaned_sessions[0].cancelled_elicitation_ids
            assert broker.approval_cards[("s", elicit_id)]["status"] == "cancelled"
            assert broker.live_status["s"] == "failed"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k2_c4_policy_fails_closed_on_daemon_reconcile() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": "eval_k2_c4",
                "phase": "PHASE_TOOL_CALL",
                "data": {"tool": "drop_db"},
            },
        )
        await c1.ping()
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            verdicts = [
                r.event
                for r in daemon.ensure_session("s").journal
                if r.kind == "policy.verdict_applied"
            ]
            assert len(verdicts) == 1
            assert verdicts[0]["action"] == POLICY_ACTION_DENY
            assert broker.live_status["s"] == "failed"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k2_c5_orphan_failed_then_cold_resume_idle() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {"type": "turn.status", "turn_id": "t1", "status": "running", "turn_edge_id": "r1"},
        )
        await c1.ping()
        await b1.flush()
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert broker.live_status["s"] == "failed"
            await b2.open_session("s", "fake", "/tmp/w")
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.done",
                    "turn_id": "t2",
                    "status": "completed",
                    "turn_edge_id": "d2",
                },
            )
            await c2.ping()
            await b2.flush()
            assert broker.live_status["s"] == "idle"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


# =============================================================================
# K3: Both killed post-fsync / pre-broker-Ack
# =============================================================================


async def test_inproc_k3_c1_stream_replays_from_durable_journal() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        broker.hold_sends = True
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit("s", _msg_event("src-1", "durable-1"))
        await daemon.append_and_emit("s", _msg_event("src-2", "durable-2"))
        await daemon.append_and_emit(
            "s", {"type": "turn.done", "turn_id": "t1", "turn_edge_id": "e1"}
        )
        await c1.ping()
        await c1.flush_events()
        assert broker.items_for("s") == []
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert [it["source_id"] for it in broker.items_for("s")] == ["src-1", "src-2"]
            assert daemon.ensure_session("s").ack_floor == 3
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k3_c2_baseline_dominant_three_way_usage_merge() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        broker.hold_sends = True
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        daemon.ensure_session("s").vendor_usage = UsageSnapshot(
            model="fake-model",
            input_tokens=100,
            output_tokens=40,
            cost_usd=0.40,
            usage_seq=1,
        )
        await daemon.append_and_emit("s", _usage_event(1, 150, 60, 0.60, turn_edge_id="k3u1"))
        await c1.ping()
        await c1.flush_events()
        assert broker.daily_cost_usd == pytest.approx(0.0)
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            # Baseline ($1.50) dominates vendor ($0.40) and journal ($0.60).
            attach = await b2.attach_session(
                "s",
                ack_floor=0,
                native_usage_baseline=UsageSnapshot(
                    model="fake-model",
                    input_tokens=350,
                    output_tokens=140,
                    cost_usd=1.50,
                    usage_seq=2,
                ),
            )
            assert attach.reconciled_usage is not None
            assert attach.reconciled_usage.cost_usd == pytest.approx(1.50)
            await c2.ping()
            await b2.flush()
            state = b2.get_session("s")
            assert state is not None and state.last_usage is not None
            assert state.last_usage.cost_usd == pytest.approx(1.50)
            assert state.last_usage.input_tokens == 350
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k3_c3_approval_verdict_post_fsync_replays_cleanly() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = "elicit_inproc_k3_c3"
    try:
        broker.hold_sends = True
        proxy = _BrokerApprovalProxy(broker)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": "sha256:k3c3",
                "params": {"tool": "migrate"},
            },
        )
        await c1.ping()
        await b1.flush()
        await daemon.append_and_emit("s", _msg_event("src-migrated", "ok"))
        await c1.ping()
        await c1.flush_events()
        assert broker.items_for("s") == []
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            attach = await b2.attach_session("s", ack_floor=0)
            assert attach.open_approvals == ()
            await c2.ping()
            await b2.flush()
            assert len(broker.cards_for("s", elicit_id)) == 1
            assert [it["source_id"] for it in broker.items_for("s")] == ["src-migrated"]
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("phase", ["PHASE_REQUEST", "PHASE_TOOL_CALL", "PHASE_TOOL_RESULT"])
async def test_inproc_k3_c4_fail_closed_policy_all_enforcement_phases(phase: str) -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        broker.hold_sends = True

        async def _boom(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            raise RuntimeError("policy sidecar down")

        c1, b1, d1, _ = await _open_bridge(daemon, broker, policy_evaluator=_boom)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": f"eval_k3_{phase}",
                "phase": phase,
                "data": {"tool": "danger"},
            },
        )
        await daemon.append_and_emit(
            "s",
            {
                "type": "turn.done",
                "turn_id": "t1",
                "status": "failed",
                "turn_edge_id": f"f:{phase}",
            },
        )
        await c1.ping()
        await c1.flush_events()
        assert broker.live_status.get("s") != "failed"
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            verdicts = [
                r.event
                for r in daemon.ensure_session("s").journal
                if r.kind == "policy.verdict_applied"
            ]
            assert len(verdicts) == 1
            assert verdicts[0]["action"] == POLICY_ACTION_DENY
            assert broker.live_status["s"] == "failed"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k3_c5_cancel_post_fsync_replays_once() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        broker.hold_sends = True
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "turn.cancelled",
                "turn_id": "t1",
                "turn_edge_id": "cancel:s:t1",
                "reason": "k3_cancel",
            },
        )
        await c1.ping()
        await c1.flush_events()
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert broker.live_status["s"] == "idle"
            assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


# =============================================================================
# K4: Both killed post-broker-commit / pre-ackFloor
# =============================================================================


async def test_inproc_k4_c1_stream_dedups_replayed_items() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        ev = _msg_event("c1-k4-item-1", "deduped")
        await daemon.append_and_emit("s", ev)
        # Simulate broker commit succeeded while session.ack was lost before reaching daemon.
        broker.apply_batch(
            "s",
            (
                {
                    "type": "external_conversation_item",
                    "data": {**ev["item"], "source_id": "c1-k4-item-1"},
                },
            ),
        )
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert len(broker.items_for("s")) == 1
            assert daemon.ensure_session("s").ack_floor == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k4_c2_usage_dedups_daily_cost() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit("s", _usage_event(1, 200, 80, 1.20, turn_edge_id="u1"))
        await c1.ping()
        await b1.flush()
        # Simulate lost ackFloor on daemon after broker commit.
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert broker.daily_cost_usd == pytest.approx(1.20)
            assert broker.usage_event_count["s"] == 1
            assert broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == (
                POLICY_ACTION_DENY
            )
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k4_c3_approval_dedups_cards_and_items() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    elicit_id = "elicit_inproc_k4_c3"
    try:
        proxy = _BrokerApprovalProxy(broker)
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "approval.request",
                "elicitation_id": elicit_id,
                "request_digest": "sha256:k4c3",
                "params": {"tool": "canary"},
            },
        )
        await daemon.append_and_emit("s", _msg_event("c3-k4-item", "deployed-once"))
        await c1.ping()
        await b1.flush()
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert len(broker.cards_for("s", elicit_id)) == 1
            assert len(broker.items_for("s")) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k4_c4_policy_replay_keeps_single_failed_status() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:

        async def _boom(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            raise RuntimeError("boom")

        c1, b1, d1, _ = await _open_bridge(daemon, broker, policy_evaluator=_boom)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {
                "type": "policy.evaluate",
                "evaluation_id": "eval_k4_c4",
                "phase": "PHASE_TOOL_CALL",
                "data": {"tool": "forbidden"},
            },
        )
        await daemon.append_and_emit(
            "s", {"type": "turn.done", "turn_id": "t1", "status": "failed", "turn_edge_id": "f4"}
        )
        await c1.ping()
        await b1.flush()
        daemon.ensure_session("s").ack_floor = 0
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=0)
            await c2.ping()
            await b2.flush()
            assert broker.live_status["s"] == "failed"
            assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_k4_c5_cancel_done_zero_duplicate_turn_cancelled() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit(
            "s",
            {"type": "turn.status", "turn_id": "t1", "status": "running", "turn_edge_id": "r1"},
        )
        await c1.ping()
        await b1.flush()
        await c1.turn_cancel("s", turn_id="t1", reason="k4_cancel")
        # Duplicate turn.cancel must NOT append a second turn.cancelled record.
        await c1.turn_cancel("s", turn_id="t1", reason="k4_cancel_dup")
        await c1.ping()
        await b1.flush()
        daemon.ensure_session("s").ack_floor = 1
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            await b2.attach_session("s", ack_floor=1)
            await c2.ping()
            await b2.flush()
            cancel_records = [
                r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
            ]
            assert len(cancel_records) == 1
            assert broker.live_status["s"] == "idle"
            assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def test_inproc_reopen_with_uncommitted_tail_replays_without_loss() -> None:
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        broker.hold_sends = True
        c1, b1, d1, _ = await _open_bridge(daemon, broker)
        await b1.open_session("s", "fake", "/tmp/w")
        await daemon.append_and_emit("s", _msg_event("reopen-t1", "t1-item"))
        await daemon.append_and_emit(
            "s", {"type": "turn.done", "turn_id": "t1", "turn_edge_id": "d1"}
        )
        await c1.ping()
        await c1.flush_events()
        assert broker.items_for("s") == []
        await _close_bridge(c1, b1, d1)

        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker)
        try:
            reopened = await b2.open_session("s", "fake", "/tmp/w")
            assert reopened.reattached is True
            assert reopened.latest_seq == 2
            await daemon.append_and_emit("s", _msg_event("reopen-t2", "t2-item", turn_id="t2"))
            await daemon.append_and_emit(
                "s", {"type": "turn.done", "turn_id": "t2", "turn_edge_id": "d2"}
            )
            await c2.ping()
            await b2.flush()
            assert sorted(it["source_id"] for it in broker.items_for("s")) == [
                "reopen-t1",
                "reopen-t2",
            ]
            assert daemon.ensure_session("s").ack_floor == 4
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


async def _async_val(val: Any) -> Any:
    return val


# =============================================================================
# Deterministic seeded property-based invariants (no external deps)
# =============================================================================


def test_property_dedup_invariant() -> None:
    """Randomized replayed batches yield zero duplicate items, cards, or terminal events."""
    rng = random.Random(PROPERTY_SEED)
    for trial in range(180):
        broker = _FakeBroker()
        sid = f"s-{trial}"
        n_items = rng.randint(1, 6)
        n_approvals = rng.randint(0, 3)
        expected_sources = {f"src-{trial}-{i}" for i in range(n_items)}
        expected_terminals = {f"done:{trial}", f"cancel:{trial}"}

        events: list[dict[str, Any]] = []
        for src in expected_sources:
            events.append({"type": "external_conversation_item", "data": {"source_id": src}})
        events.append(
            {
                "type": "external_session_status",
                "data": {
                    "status": "idle",
                    "turn_completed": True,
                    "turn_edge_id": f"done:{trial}",
                },
            }
        )
        events.append(
            {
                "type": "external_session_status",
                "data": {"status": "idle", "cancelled": True, "turn_edge_id": f"cancel:{trial}"},
            }
        )
        # Duplicate and shuffle aggressively (simulating K1/K3/K4 overlapping replays).
        replayed = list(events) + [rng.choice(events) for _ in range(rng.randint(3, 18))]
        rng.shuffle(replayed)

        offset = 0
        while offset < len(replayed):
            step = rng.randint(1, 4)
            broker.apply_batch(sid, tuple(replayed[offset : offset + step]))
            offset += step

        # Also replay duplicate approval requests with identical (elicitation_id, digest).
        expected_cards = {f"elicit-{trial}-{i}": f"digest-{trial}-{i}" for i in range(n_approvals)}
        approval_ops = list(expected_cards.items()) * rng.randint(2, 4)
        rng.shuffle(approval_ops)
        for eid, digest in approval_ops:
            key = (sid, eid)
            existing = broker.approval_cards.get(key)
            if existing is None:
                broker.approval_cards[key] = {"elicitation_id": eid, "request_digest": digest}
            else:
                assert existing["request_digest"] == digest, (
                    f"seed={PROPERTY_SEED} trial={trial}: digest mismatch"
                )

        got_sources = {it["source_id"] for it in broker.items_for(sid)}
        assert got_sources == expected_sources, (
            f"seed={PROPERTY_SEED} trial={trial}: sources drift"
        )
        assert len(broker.items_for(sid)) == len(expected_sources), (
            f"seed={PROPERTY_SEED} trial={trial}: duplicate items committed"
        )
        got_terminals = [ev["turn_edge_id"] for s, ev in broker.terminal_events if s == sid]
        assert len(got_terminals) == len(expected_terminals), (
            f"seed={PROPERTY_SEED} trial={trial}: duplicate terminal events: {got_terminals}"
        )
        assert set(got_terminals) == expected_terminals
        assert len(broker.approval_cards) == len(expected_cards), (
            f"seed={PROPERTY_SEED} trial={trial}: duplicate approval cards"
        )


def test_property_ack_floor_monotonicity_invariant() -> None:
    """AckFloor ONLY advances on outcome=applied, never decreases, never skips gaps."""
    rng = random.Random(PROPERTY_SEED)
    outcomes = ("applied", "partial", "retry", "moved", "not_found", "rejected", "legacy_none")
    for trial in range(180):
        tracker = AckFloorTracker()
        durable_floor = 0
        next_seq = 1
        pending_seqs: list[int] = []
        committed_seqs: set[int] = set()

        for step in range(rng.randint(15, 40)):
            op = rng.choice(("emit", "ack", "internal_gap", "crash_reattach"))
            if op == "emit":
                seq = next_seq
                next_seq += 1
                if tracker.register(seq):
                    pending_seqs.append(seq)
            elif op == "internal_gap" and pending_seqs:
                target = rng.choice(pending_seqs)
                blocked_until = pending_seqs[0] if rng.random() < 0.5 else 0
                prev_floor = tracker.floor
                new_floor = tracker.mark_internal_gap(1, target, blocked_until=blocked_until)
                assert new_floor >= prev_floor, f"seed={PROPERTY_SEED} trial={trial}: floor fell"
                # Must never mark an explicitly tracked uncommitted seq as committed.
                for p in pending_seqs:
                    if p not in committed_seqs:
                        assert new_floor < p, (
                            f"seed={PROPERTY_SEED} trial={trial} step={step}: skipped seq {p}"
                        )
            elif op == "crash_reattach":
                prev_floor = tracker.floor
                tracker = AckFloorTracker(initial_floor=durable_floor)
                assert tracker.floor == durable_floor <= prev_floor
                pending_seqs = [
                    s for s in range(durable_floor + 1, next_seq) if s not in committed_seqs
                ]
                for s in pending_seqs:
                    tracker.register(s)
            elif op == "ack" and pending_seqs:
                batch = pending_seqs[: rng.randint(1, min(4, len(pending_seqs)))]
                outcome = rng.choice(outcomes)
                prev_floor = tracker.floor
                if outcome == "applied":
                    for s in batch:
                        committed_seqs.add(s)
                        tracker.mark_committed(s)
                    pending_seqs = [s for s in pending_seqs if s not in committed_seqs]
                    durable_floor = max(durable_floor, tracker.floor)
                elif outcome == "partial":
                    prefix = batch[: max(1, len(batch) - 1)]
                    for s in prefix:
                        committed_seqs.add(s)
                        tracker.mark_committed(s)
                    pending_seqs = [s for s in pending_seqs if s not in committed_seqs]
                    durable_floor = max(durable_floor, tracker.floor)
                else:
                    # Non-applied / legacy outcomes MUST NOT advance floor or durable_floor.
                    assert tracker.floor == prev_floor
                assert tracker.floor >= prev_floor, (
                    f"seed={PROPERTY_SEED} trial={trial} step={step}: ackFloor decreased"
                )
                for s in range(1, tracker.floor + 1):
                    if s in pending_seqs:
                        raise AssertionError(
                            f"seed={PROPERTY_SEED} trial={trial} step={step}: skipped {s}"
                        )
                assert durable_floor <= tracker.floor


def test_property_usage_budget_monotonicity_invariant() -> None:
    """Out-of-order/replayed usage + vendor baselines stay monotonic with zero double-count."""
    rng = random.Random(PROPERTY_SEED)
    for trial in range(180):
        budget = round(rng.uniform(0.5, 2.5), 2)
        broker = _FakeBroker(budget_usd=budget)
        sid = f"u-{trial}"
        max_in = 0
        max_out = 0
        max_cost = 0.0
        prev_daily = 0.0
        prev_total = 0.0

        # Generate distinct usage reports, then replay & shuffle them out of order.
        reports: list[dict[str, Any]] = []
        cum_in = 0
        cum_out = 0
        cum_cost = 0.0
        for seq in range(1, rng.randint(4, 10)):
            cum_in += rng.randint(10, 100)
            cum_out += rng.randint(5, 60)
            cum_cost = round(cum_cost + rng.uniform(0.05, 0.55), 4)
            reports.append(
                {
                    "type": "external_session_usage",
                    "data": {
                        "usage_seq": seq,
                        "model": "fake-model",
                        "input_tokens": cum_in,
                        "output_tokens": cum_out,
                        "cost_usd": cum_cost,
                    },
                }
            )
            max_in = max(max_in, cum_in)
            max_out = max(max_out, cum_out)
            max_cost = max(max_cost, cum_cost)

        stream = list(reports) + [rng.choice(reports) for _ in range(rng.randint(2, 10))]
        rng.shuffle(stream)

        for ev in stream:
            broker.apply_batch(sid, (ev,))
            snap = broker.usage_by_session[sid]
            assert snap.input_tokens >= 0
            assert snap.cost_usd >= prev_total - 1e-9, (
                f"seed={PROPERTY_SEED} trial={trial}: cumulative cost regressed"
            )
            assert broker.daily_cost_usd >= prev_daily - 1e-9, (
                f"seed={PROPERTY_SEED} trial={trial}: daily cost regressed"
            )
            assert broker.daily_cost_usd == pytest.approx(snap.cost_usd, abs=1e-9), (
                f"seed={PROPERTY_SEED} trial={trial}: double-counted daily cost"
            )
            prev_total = snap.cost_usd
            prev_daily = broker.daily_cost_usd
            expected_action = (
                POLICY_ACTION_DENY if snap.cost_usd >= budget else POLICY_ACTION_ALLOW
            )
            assert broker.evaluate_budget_policy(sid, "PHASE_TOOL_CALL").action == expected_action

        final = broker.usage_by_session[sid]
        assert final.input_tokens == max_in
        assert final.output_tokens == max_out
        assert final.cost_usd == pytest.approx(max_cost, abs=1e-9)
        assert broker.daily_cost_usd == pytest.approx(max_cost, abs=1e-9)


async def test_inproc_ack_floor_never_advances_during_retry_and_advances_on_applied() -> None:
    """Confirm real bridge+dispatcher integration holds ackFloor until outcome=applied."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker()
    await daemon.start()
    try:
        clock = FakeClock()
        dispatcher = RunnerEventDispatcher(
            sleep=clock.sleep,
            clock=clock,
            rng=lambda _lo, _hi: 1.0,
        )
        dispatcher.ready(broker.make_sender(dispatcher))
        c = HarnessdClient(socket_path=daemon.socket_path, token_path=daemon.token_path)
        await c.connect()
        b = HarnessdSessionBridge(c, dispatcher, clock=clock, sleep=clock.sleep)
        try:
            await b.open_session("s", "fake", "/tmp/w")
            broker.next_ack_override = EventAckFrame(
                "x", applied=0, error="busy", retryable=True, status=503, outcome="retry"
            )
            await daemon.append_and_emit("s", _msg_event("src-retry", "hello"))
            await c.ping()
            await clock.wait_until_sleeping()
            assert daemon.ensure_session("s").ack_floor == 0
            await clock.advance(1.0)
            await b.flush()
            assert daemon.ensure_session("s").ack_floor == 1
        finally:
            await _close_bridge(c, b, dispatcher)
    finally:
        await daemon.stop()


# =============================================================================
# Fast in-process Codex 4x5 crash/recovery matrix (isolated CODEX_HOME)
# =============================================================================


def _codex_env(tmp_path: Path) -> dict[str, str]:
    codex_home = tmp_path / "isolated-codex-home"
    codex_home.mkdir(parents=True, exist_ok=True)
    return {
        "CODEX_HOME": str(codex_home),
        "OMNIGENT_CODEX_ACCOUNT_HOME": str(codex_home),
    }


def _codex_elicit_id(tag: str) -> str:
    return f"elicit_codex_{tag}"


@pytest.mark.parametrize("concern", ["C1", "C2", "C3", "C4", "C5"])
async def test_inproc_codex_k1_matrix(tmp_path: Path, concern: str) -> None:
    """Codex K1 (Python loss, daemon survives) across C1-C5 with isolated CODEX_HOME."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    codex_env = _codex_env(tmp_path)
    await daemon.start()
    try:
        gate = asyncio.Event()
        never = asyncio.Event()
        proxy1 = _BrokerApprovalProxy(broker, gate=gate) if concern == "C3" else None

        async def _hang(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            await never.wait()
            return PolicyVerdict(action=POLICY_ACTION_ALLOW)

        c1, b1, d1, _ = await _open_bridge(
            daemon,
            broker,
            approval_proxy=proxy1,
            policy_evaluator=_hang if concern == "C4" else None,
        )
        await b1.open_session("s", "codex", str(tmp_path), env=codex_env, model="gpt-fake-codex")
        assert daemon.ensure_session("s").codex_home == str(
            (tmp_path / "isolated-codex-home").resolve()
        )

        if concern == "C1":
            await daemon.append_and_emit("s", _msg_event("cx-k1-1", "delta-1"))
            await daemon.append_and_emit(
                "s", {"type": "turn.done", "turn_id": "t1", "turn_edge_id": "turn:t1:done"}
            )
            await c1.ping()
            await b1.flush()
            floor_t1 = daemon.ensure_session("s").ack_floor
            broker.hold_sends = True
            await daemon.append_and_emit("s", _msg_event("cx-k1-2", "delta-2", turn_id="t2"))
            await daemon.append_and_emit(
                "s", {"type": "turn.done", "turn_id": "t2", "turn_edge_id": "turn:t2:done"}
            )
            await c1.ping()
            await c1.flush_events()
        elif concern == "C2":
            await daemon.append_and_emit(
                "s", _usage_event(1, 100, 40, 0.40, model="gpt-fake-codex", turn_edge_id="cu1")
            )
            await c1.ping()
            await b1.flush()
            broker.hold_sends = True
            await daemon.append_and_emit(
                "s", _usage_event(2, 260, 110, 1.30, model="gpt-fake-codex", turn_edge_id="cu2")
            )
            await c1.ping()
            await c1.flush_events()
            floor_t1 = 1
        elif concern == "C3":
            elicit_id = _codex_elicit_id("k1c3")
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": elicit_id,
                    "request_digest": "sha256:cxk1c3",
                    "params": {"kind": "commandExecution", "command": "ls"},
                },
            )
            assert proxy1 is not None
            await proxy1.card_created.wait()
            floor_t1 = 0
        elif concern == "C4":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": "eval_codex_k1_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool_name": "exec_command"},
                },
            )
            await c1.ping()
            floor_t1 = 0
        else:
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.status",
                    "turn_id": "t1",
                    "status": "running",
                    "turn_edge_id": "r1",
                },
            )
            await c1.ping()
            await b1.flush()
            floor_t1 = daemon.ensure_session("s").ack_floor
            broker.hold_sends = True
            await c1.turn_cancel("s", turn_id="t1", reason="codex_k1_cancel")
            await c1.ping()
            await c1.flush_events()

        await _close_bridge(c1, b1, d1)
        gate.set()
        never.set()
        broker.hold_sends = False

        if concern == "C3":
            broker.approval_verdicts[("s", _codex_elicit_id("k1c3"))] = ApprovalVerdict(
                action="accept", verdict_seq=1
            )
        elif concern == "C4":
            daemon.fail_closed_on_python_loss("s")

        proxy2 = _BrokerApprovalProxy(broker) if concern == "C3" else None
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy2)
        try:
            await b2.attach_session("s", ack_floor=floor_t1)
            await c2.ping()
            await b2.flush()
            if concern == "C1":
                assert [it["source_id"] for it in broker.items_for("s")] == ["cx-k1-1", "cx-k1-2"]
                assert daemon.ensure_session("s").ack_floor == 4
            elif concern == "C2":
                assert broker.usage_by_session["s"].cost_usd == pytest.approx(1.30)
                assert broker.daily_cost_usd == pytest.approx(1.30)
                assert broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == (
                    POLICY_ACTION_DENY
                )
            elif concern == "C3":
                assert len(broker.cards_for("s", _codex_elicit_id("k1c3"))) == 1
                applied = [
                    r
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "approval.verdict_applied"
                ]
                assert len(applied) == 1 and applied[0].event["action"] == "accept"
            elif concern == "C4":
                verdicts = [
                    r.event
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "policy.verdict_applied"
                ]
                assert len(verdicts) == 1 and verdicts[0]["action"] == POLICY_ACTION_DENY
                assert broker.live_status["s"] == "failed"
            else:
                cancel_recs = [
                    r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
                ]
                assert len(cancel_recs) == 1
                assert cancel_recs[0].event["turn_edge_id"] == "turn:t1:cancelled"
                assert broker.live_status["s"] == "idle"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("concern", ["C1", "C2", "C3", "C4", "C5"])
async def test_inproc_codex_k2_matrix(tmp_path: Path, concern: str) -> None:
    """Codex K2 (daemon crash + reconcile) across C1-C5 incl. rollout usage baseline merge."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    codex_env = _codex_env(tmp_path)
    await daemon.start()
    try:
        gate = asyncio.Event()
        proxy = _BrokerApprovalProxy(broker, gate=gate) if concern == "C3" else None
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session("s", "codex", str(tmp_path), env=codex_env, model="gpt-fake-codex")

        if concern == "C1":
            await daemon.append_and_emit("s", _msg_event("cx-k2-1", "before-restart"))
        elif concern == "C2":
            await daemon.append_and_emit(
                "s", _usage_event(1, 100, 30, 0.30, model="gpt-fake-codex")
            )
            # Simulate rollout JSONL having higher unreported tokens than journal/baseline.
            daemon.ensure_session("s").vendor_usage = UsageSnapshot(
                model="gpt-fake-codex",
                input_tokens=420,
                output_tokens=150,
                cost_usd=1.40,
                usage_seq=2,
            )
        elif concern == "C3":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": _codex_elicit_id("k2c3"),
                    "request_digest": "sha256:cxk2c3",
                    "params": {"kind": "fileChange"},
                },
            )
            assert proxy is not None
            await proxy.card_created.wait()
        elif concern == "C4":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": "eval_codex_k2_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool_name": "exec_command"},
                },
            )
        else:
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.status",
                    "turn_id": "t1",
                    "status": "running",
                    "turn_edge_id": "r1",
                },
            )

        await c1.ping()
        if concern != "C3":
            await b1.flush()
        await _close_bridge(c1, b1, d1)
        gate.set()

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            rec = await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert rec.orphaned_sessions[0].process_loss_count == 1
            if concern == "C1":
                assert [it["source_id"] for it in broker.items_for("s")] == ["cx-k2-1"]
            elif concern == "C2":
                await b2.open_session(
                    "s",
                    "codex",
                    str(tmp_path),
                    env=codex_env,
                    model="gpt-fake-codex",
                    native_usage_baseline=UsageSnapshot(
                        model="gpt-fake-codex",
                        input_tokens=150,
                        output_tokens=50,
                        cost_usd=0.60,
                        usage_seq=1,
                    ),
                )
                reconciled = daemon.ensure_session("s").reconciled_usage
                assert reconciled is not None
                assert reconciled.input_tokens == 420
                assert reconciled.output_tokens == 150
                assert reconciled.cost_usd == pytest.approx(1.40)
                await daemon.append_and_emit(
                    "s",
                    _usage_event(2, 420, 150, 1.40, model="gpt-fake-codex", turn_edge_id="cu-rec"),
                )
                await c2.ping()
                await b2.flush()
                assert broker.daily_cost_usd == pytest.approx(1.40)
                assert broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == (
                    POLICY_ACTION_DENY
                )
            elif concern == "C3":
                elicit_id = _codex_elicit_id("k2c3")
                assert elicit_id in rec.orphaned_sessions[0].cancelled_elicitation_ids
                assert broker.approval_cards[("s", elicit_id)]["status"] == "cancelled"
                assert broker.live_status["s"] == "failed"
            elif concern == "C4":
                verdicts = [
                    r.event
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "policy.verdict_applied"
                ]
                assert len(verdicts) == 1 and verdicts[0]["action"] == POLICY_ACTION_DENY
                assert broker.live_status["s"] == "failed"
            else:
                assert broker.live_status["s"] == "failed"
                await b2.open_session("s", "codex", str(tmp_path), env=codex_env)
                await daemon.append_and_emit(
                    "s",
                    {"type": "turn.done", "turn_id": "t2", "turn_edge_id": "turn:t2:done"},
                )
                await c2.ping()
                await b2.flush()
                assert broker.live_status["s"] == "idle"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize(
    "concern",
    [
        "C1",
        "C2",
        "C3",
        "C4:PHASE_REQUEST",
        "C4:PHASE_TOOL_CALL",
        "C4:PHASE_TOOL_RESULT",
        "C5",
    ],
)
async def test_inproc_codex_k3_matrix(tmp_path: Path, concern: str) -> None:
    """Codex K3 (both killed post-fsync / pre-broker-Ack) across C1-C5 and all 3 policy phases."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    codex_env = _codex_env(tmp_path)
    await daemon.start()
    try:
        broker.hold_sends = True
        proxy = _BrokerApprovalProxy(broker) if concern == "C3" else None

        async def _boom(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            raise RuntimeError("codex policy sidecar error")

        c1, b1, d1, _ = await _open_bridge(
            daemon,
            broker,
            approval_proxy=proxy,
            policy_evaluator=_boom if concern.startswith("C4:") else None,
        )
        await b1.open_session("s", "codex", str(tmp_path), env=codex_env, model="gpt-fake-codex")

        if concern == "C1":
            await daemon.append_and_emit("s", _msg_event("cx-k3-1", "durable-codex"))
            await daemon.append_and_emit(
                "s", {"type": "turn.done", "turn_id": "t1", "turn_edge_id": "turn:t1:done"}
            )
        elif concern == "C2":
            daemon.ensure_session("s").vendor_usage = UsageSnapshot(
                model="gpt-fake-codex",
                input_tokens=110,
                output_tokens=40,
                cost_usd=0.45,
                usage_seq=1,
            )
            await daemon.append_and_emit(
                "s", _usage_event(1, 150, 60, 0.65, model="gpt-fake-codex", turn_edge_id="ck3u")
            )
        elif concern == "C3":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": _codex_elicit_id("k3c3"),
                    "request_digest": "sha256:cxk3c3",
                    "params": {"kind": "commandExecution"},
                },
            )
            await c1.ping()
            await b1.flush()
            await daemon.append_and_emit("s", _msg_event("cx-k3-app", "approved-once"))
        elif concern.startswith("C4:"):
            phase = concern.split(":", 1)[1]
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": f"eval_codex_k3_{phase}",
                    "phase": phase,
                    "data": {"tool_name": "exec_command"},
                },
            )
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.done",
                    "turn_id": "t1",
                    "status": "failed",
                    "turn_edge_id": f"turn:t1:{phase}:failed",
                },
            )
        else:
            await c1.turn_cancel("s", turn_id="t1", reason="codex_k3_cancel")

        await c1.ping()
        await c1.flush_events()
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            baseline = (
                UsageSnapshot(
                    model="gpt-fake-codex",
                    input_tokens=500,
                    output_tokens=200,
                    cost_usd=1.80,
                    usage_seq=3,
                )
                if concern == "C2"
                else None
            )
            attach = await b2.attach_session("s", ack_floor=0, native_usage_baseline=baseline)
            await c2.ping()
            await b2.flush()
            if concern == "C1":
                assert [it["source_id"] for it in broker.items_for("s")] == ["cx-k3-1"]
                assert daemon.ensure_session("s").ack_floor == 2
            elif concern == "C2":
                assert attach.reconciled_usage is not None
                assert attach.reconciled_usage.cost_usd == pytest.approx(1.80)
                assert attach.reconciled_usage.input_tokens == 500
            elif concern == "C3":
                assert attach.open_approvals == ()
                assert len(broker.cards_for("s", _codex_elicit_id("k3c3"))) == 1
                assert [it["source_id"] for it in broker.items_for("s")] == ["cx-k3-app"]
            elif concern.startswith("C4:"):
                verdicts = [
                    r.event
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "policy.verdict_applied"
                ]
                assert len(verdicts) == 1 and verdicts[0]["action"] == POLICY_ACTION_DENY
                assert broker.live_status["s"] == "failed"
            else:
                cancel_recs = [
                    r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
                ]
                assert len(cancel_recs) == 1
                assert cancel_recs[0].event["turn_edge_id"] == "turn:t1:cancelled"
                assert broker.live_status["s"] == "idle"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("concern", ["C1", "C2", "C3", "C4", "C5"])
async def test_inproc_codex_k4_matrix(tmp_path: Path, concern: str) -> None:
    """Codex K4 (both killed post-commit / pre-ackFloor) dedups items, cost, cards, cancels."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    codex_env = _codex_env(tmp_path)
    await daemon.start()
    try:
        proxy = _BrokerApprovalProxy(broker) if concern == "C3" else None

        async def _boom(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            raise RuntimeError("boom")

        c1, b1, d1, _ = await _open_bridge(
            daemon,
            broker,
            approval_proxy=proxy,
            policy_evaluator=_boom if concern == "C4" else None,
        )
        await b1.open_session("s", "codex", str(tmp_path), env=codex_env, model="gpt-fake-codex")
        stale_floor = 0

        if concern == "C1":
            ev = _msg_event("cx-k4-item", "deduped-codex")
            await daemon.append_and_emit("s", ev)
            broker.apply_batch(
                "s",
                (
                    {
                        "type": "external_conversation_item",
                        "data": {**ev["item"], "source_id": "cx-k4-item"},
                    },
                ),
            )
            daemon.ensure_session("s").ack_floor = 0
        elif concern == "C2":
            await daemon.append_and_emit(
                "s", _usage_event(1, 220, 90, 1.25, model="gpt-fake-codex", turn_edge_id="ck4u")
            )
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = 0
        elif concern == "C3":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": _codex_elicit_id("k4c3"),
                    "request_digest": "sha256:cxk4c3",
                    "params": {"kind": "commandExecution"},
                },
            )
            await daemon.append_and_emit("s", _msg_event("cx-k4-app", "once"))
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = 0
        elif concern == "C4":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": "eval_codex_k4_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"tool_name": "exec_command"},
                },
            )
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.done",
                    "turn_id": "t1",
                    "status": "failed",
                    "turn_edge_id": "turn:t1:failed",
                },
            )
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = 0
        else:
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.status",
                    "turn_id": "t1",
                    "status": "running",
                    "turn_edge_id": "r1",
                },
            )
            await c1.ping()
            await b1.flush()
            stale_floor = 1
            await c1.turn_cancel("s", turn_id="t1", reason="codex_k4_cancel")
            await c1.turn_cancel("s", turn_id="t1", reason="codex_k4_cancel_dup")
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = stale_floor

        await _close_bridge(c1, b1, d1)
        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            await b2.attach_session("s", ack_floor=stale_floor)
            await c2.ping()
            await b2.flush()
            if concern == "C1":
                assert len(broker.items_for("s")) == 1
                assert daemon.ensure_session("s").ack_floor == 1
            elif concern == "C2":
                assert broker.daily_cost_usd == pytest.approx(1.25)
                assert broker.usage_event_count["s"] == 1
            elif concern == "C3":
                assert len(broker.cards_for("s", _codex_elicit_id("k4c3"))) == 1
                assert len(broker.items_for("s")) == 1
            elif concern == "C4":
                assert broker.live_status["s"] == "failed"
                assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
            else:
                cancel_recs = [
                    r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
                ]
                assert len(cancel_recs) == 1
                assert cancel_recs[0].event["turn_edge_id"] == "turn:t1:cancelled"
                assert broker.live_status["s"] == "idle"
                assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


# =============================================================================
# Fast in-process Claude 4x5 crash/recovery matrix (isolated CLAUDE_CONFIG_DIR)
# =============================================================================


def _claude_env(tmp_path: Path) -> dict[str, str]:
    claude_dir = tmp_path / "isolated-claude-config"
    claude_dir.mkdir(parents=True, exist_ok=True)
    return {
        "CLAUDE_CONFIG_DIR": str(claude_dir),
        "OMNIGENT_CLAUDE_ACCOUNT_HOME": str(claude_dir),
    }


def _claude_elicit_id(tag: str) -> str:
    return f"elicit_claude_{tag}"


def _claude_text_event(source_id: str, text: str, turn_id: str = "t1") -> dict[str, Any]:
    """Emit a ``turn.item`` matching real ``ts/harnessd`` Claude ``event-mapper.ts``."""
    return {
        "type": "turn.item",
        "turn_id": turn_id,
        "source_id": source_id,
        "item": {
            "type": "text",
            "role": "assistant",
            "text": text,
            "item_id": source_id,
            "message_id": f"msg_{source_id}",
        },
    }


@pytest.mark.parametrize("concern", ["C1", "C2", "C3", "C4", "C5"])
async def test_inproc_claude_k1_matrix(tmp_path: Path, concern: str) -> None:
    """Claude K1 (Python loss, daemon survives) across C1-C5 with isolated CLAUDE_CONFIG_DIR."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    claude_env = _claude_env(tmp_path)
    await daemon.start()
    try:
        gate = asyncio.Event()
        never = asyncio.Event()
        proxy1 = _BrokerApprovalProxy(broker, gate=gate) if concern == "C3" else None

        async def _hang(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            await never.wait()
            return PolicyVerdict(action=POLICY_ACTION_ALLOW)

        c1, b1, d1, _ = await _open_bridge(
            daemon,
            broker,
            approval_proxy=proxy1,
            policy_evaluator=_hang if concern == "C4" else None,
        )
        await b1.open_session(
            "s",
            "claude",
            str(tmp_path),
            env=claude_env,
            model="claude-sonnet-4-20250514",
        )
        assert daemon.ensure_session("s").claude_config_dir == str(
            (tmp_path / "isolated-claude-config").resolve()
        )

        if concern == "C1":
            await daemon.append_and_emit("s", _claude_text_event("claude:t1:cl-k1-1", "delta-1"))
            await daemon.append_and_emit(
                "s", {"type": "turn.done", "turn_id": "t1", "turn_edge_id": "turn:t1:done"}
            )
            await c1.ping()
            await b1.flush()
            floor_t1 = daemon.ensure_session("s").ack_floor
            broker.hold_sends = True
            await daemon.append_and_emit(
                "s", _claude_text_event("claude:t2:cl-k1-2", "delta-2", turn_id="t2")
            )
            await daemon.append_and_emit(
                "s", {"type": "turn.done", "turn_id": "t2", "turn_edge_id": "turn:t2:done"}
            )
            await c1.ping()
            await c1.flush_events()
        elif concern == "C2":
            await daemon.append_and_emit(
                "s",
                _usage_event(
                    1, 100, 40, 0.40, model="claude-sonnet-4-20250514", turn_edge_id="clu1"
                ),
            )
            await c1.ping()
            await b1.flush()
            broker.hold_sends = True
            await daemon.append_and_emit(
                "s",
                _usage_event(
                    2, 260, 110, 1.30, model="claude-sonnet-4-20250514", turn_edge_id="clu2"
                ),
            )
            await c1.ping()
            await c1.flush_events()
            floor_t1 = 1
        elif concern == "C3":
            elicit_id = _claude_elicit_id("k1c3")
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": elicit_id,
                    "request_digest": "sha256:clk1c3",
                    "params": {
                        "kind": "Bash",
                        "tool_name": "Bash",
                        "tool_input": {"command": "ls"},
                    },
                },
            )
            assert proxy1 is not None
            await proxy1.card_created.wait()
            floor_t1 = 0
        elif concern == "C4":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": "eval_claude_k1_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"hook_event_name": "PreToolUse", "tool_name": "Bash"},
                },
            )
            await c1.ping()
            floor_t1 = 0
        else:
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.status",
                    "turn_id": "t1",
                    "status": "running",
                    "turn_edge_id": "r1",
                },
            )
            await c1.ping()
            await b1.flush()
            floor_t1 = daemon.ensure_session("s").ack_floor
            broker.hold_sends = True
            await c1.turn_cancel("s", turn_id="t1", reason="claude_k1_cancel")
            await c1.ping()
            await c1.flush_events()

        await _close_bridge(c1, b1, d1)
        gate.set()
        never.set()
        broker.hold_sends = False

        if concern == "C3":
            broker.approval_verdicts[("s", _claude_elicit_id("k1c3"))] = ApprovalVerdict(
                action="accept", verdict_seq=1
            )
        elif concern == "C4":
            daemon.fail_closed_on_python_loss("s")

        proxy2 = _BrokerApprovalProxy(broker) if concern == "C3" else None
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy2)
        try:
            await b2.attach_session("s", ack_floor=floor_t1)
            await c2.ping()
            await b2.flush()
            if concern == "C1":
                items = broker.items_for("s")
                assert [it["source_id"] for it in items] == [
                    "claude:t1:cl-k1-1",
                    "claude:t2:cl-k1-2",
                ]
                assert all(it["item_type"] == "message" for it in items)
                assert [it["item_data"]["content"][0]["text"] for it in items] == [
                    "delta-1",
                    "delta-2",
                ]
                assert all(it["item_data"]["agent"] == "claude" for it in items)
                assert daemon.ensure_session("s").ack_floor == 4
            elif concern == "C2":
                assert broker.usage_by_session["s"].cost_usd == pytest.approx(1.30)
                assert broker.daily_cost_usd == pytest.approx(1.30)
                assert broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == (
                    POLICY_ACTION_DENY
                )
            elif concern == "C3":
                assert len(broker.cards_for("s", _claude_elicit_id("k1c3"))) == 1
                applied = [
                    r
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "approval.verdict_applied"
                ]
                assert len(applied) == 1 and applied[0].event["action"] == "accept"
            elif concern == "C4":
                verdicts = [
                    r.event
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "policy.verdict_applied"
                ]
                assert len(verdicts) == 1 and verdicts[0]["action"] == POLICY_ACTION_DENY
                assert broker.live_status["s"] == "failed"
            else:
                cancel_recs = [
                    r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
                ]
                assert len(cancel_recs) == 1
                assert cancel_recs[0].event["turn_edge_id"] == "turn:t1:cancelled"
                assert broker.live_status["s"] == "idle"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("concern", ["C1", "C2", "C3", "C4", "C5"])
async def test_inproc_claude_k2_matrix(tmp_path: Path, concern: str) -> None:
    """Claude K2 (daemon crash + reconcile) across C1-C5 incl. JSONL usage reconciliation."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    claude_env = _claude_env(tmp_path)
    await daemon.start()
    try:
        gate = asyncio.Event()
        proxy = _BrokerApprovalProxy(broker, gate=gate) if concern == "C3" else None
        c1, b1, d1, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        await b1.open_session(
            "s",
            "claude",
            str(tmp_path),
            env=claude_env,
            model="claude-sonnet-4-20250514",
        )

        if concern == "C1":
            await daemon.append_and_emit("s", _claude_text_event("cl-k2-1", "before-restart"))
        elif concern == "C2":
            await daemon.append_and_emit(
                "s", _usage_event(1, 100, 30, 0.30, model="claude-sonnet-4-20250514")
            )
            # Simulate Claude transcript JSONL having higher unreported usage.
            daemon.ensure_session("s").vendor_usage = UsageSnapshot(
                model="claude-sonnet-4-20250514",
                input_tokens=420,
                output_tokens=150,
                cost_usd=1.40,
                usage_seq=2,
            )
        elif concern == "C3":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": _claude_elicit_id("k2c3"),
                    "request_digest": "sha256:clk2c3",
                    "params": {"kind": "Read", "tool_name": "Read"},
                },
            )
            assert proxy is not None
            await proxy.card_created.wait()
        elif concern == "C4":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": "eval_claude_k2_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"hook_event_name": "PreToolUse", "tool_name": "Bash"},
                },
            )
        else:
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.status",
                    "turn_id": "t1",
                    "status": "running",
                    "turn_edge_id": "r1",
                },
            )

        await c1.ping()
        if concern != "C3":
            await b1.flush()
        await _close_bridge(c1, b1, d1)
        gate.set()

        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            rec = await b2.reconcile_on_startup(
                known_sessions=[{"session_id": "s", "status": "running"}]
            )
            assert rec.orphaned_sessions[0].process_loss_count == 1
            if concern == "C1":
                assert [it["source_id"] for it in broker.items_for("s")] == ["cl-k2-1"]
            elif concern == "C2":
                await b2.open_session(
                    "s",
                    "claude",
                    str(tmp_path),
                    env=claude_env,
                    model="claude-sonnet-4-20250514",
                    native_usage_baseline=UsageSnapshot(
                        model="claude-sonnet-4-20250514",
                        input_tokens=150,
                        output_tokens=50,
                        cost_usd=0.60,
                        usage_seq=1,
                    ),
                )
                reconciled = daemon.ensure_session("s").reconciled_usage
                assert reconciled is not None
                assert reconciled.input_tokens == 420
                assert reconciled.output_tokens == 150
                assert reconciled.cost_usd == pytest.approx(1.40)
                await daemon.append_and_emit(
                    "s",
                    _usage_event(
                        2,
                        420,
                        150,
                        1.40,
                        model="claude-sonnet-4-20250514",
                        turn_edge_id="clu-rec",
                    ),
                )
                await c2.ping()
                await b2.flush()
                assert broker.daily_cost_usd == pytest.approx(1.40)
                assert broker.evaluate_budget_policy("s", "PHASE_TOOL_CALL").action == (
                    POLICY_ACTION_DENY
                )
            elif concern == "C3":
                elicit_id = _claude_elicit_id("k2c3")
                assert elicit_id in rec.orphaned_sessions[0].cancelled_elicitation_ids
                assert broker.approval_cards[("s", elicit_id)]["status"] == "cancelled"
                assert broker.live_status["s"] == "failed"
            elif concern == "C4":
                verdicts = [
                    r.event
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "policy.verdict_applied"
                ]
                assert len(verdicts) == 1 and verdicts[0]["action"] == POLICY_ACTION_DENY
                assert broker.live_status["s"] == "failed"
            else:
                assert broker.live_status["s"] == "failed"
                await b2.open_session("s", "claude", str(tmp_path), env=claude_env)
                await daemon.append_and_emit(
                    "s",
                    {"type": "turn.done", "turn_id": "t2", "turn_edge_id": "turn:t2:done"},
                )
                await c2.ping()
                await b2.flush()
                assert broker.live_status["s"] == "idle"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize(
    "concern",
    [
        "C1",
        "C2",
        "C3",
        "C4:PHASE_REQUEST",
        "C4:PHASE_TOOL_CALL",
        "C4:PHASE_TOOL_RESULT",
        "C5",
    ],
)
async def test_inproc_claude_k3_matrix(tmp_path: Path, concern: str) -> None:
    """Claude K3 (both killed post-fsync / pre-broker-Ack) across C1-C5 & all 3 policy phases."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    claude_env = _claude_env(tmp_path)
    await daemon.start()
    try:
        broker.hold_sends = True
        proxy = _BrokerApprovalProxy(broker) if concern == "C3" else None

        async def _boom(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            raise RuntimeError("claude policy sidecar error")

        c1, b1, d1, _ = await _open_bridge(
            daemon,
            broker,
            approval_proxy=proxy,
            policy_evaluator=_boom if concern.startswith("C4:") else None,
        )
        await b1.open_session(
            "s",
            "claude",
            str(tmp_path),
            env=claude_env,
            model="claude-sonnet-4-20250514",
        )

        if concern == "C1":
            await daemon.append_and_emit("s", _claude_text_event("cl-k3-1", "durable-claude"))
            await daemon.append_and_emit(
                "s", {"type": "turn.done", "turn_id": "t1", "turn_edge_id": "turn:t1:done"}
            )
        elif concern == "C2":
            daemon.ensure_session("s").vendor_usage = UsageSnapshot(
                model="claude-sonnet-4-20250514",
                input_tokens=110,
                output_tokens=40,
                cost_usd=0.45,
                usage_seq=1,
            )
            await daemon.append_and_emit(
                "s",
                _usage_event(
                    1, 150, 60, 0.65, model="claude-sonnet-4-20250514", turn_edge_id="clk3u"
                ),
            )
        elif concern == "C3":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": _claude_elicit_id("k3c3"),
                    "request_digest": "sha256:clk3c3",
                    "params": {"kind": "Bash", "tool_name": "Bash"},
                },
            )
            await c1.ping()
            await b1.flush()
            await daemon.append_and_emit("s", _claude_text_event("cl-k3-app", "approved-once"))
        elif concern.startswith("C4:"):
            phase = concern.split(":", 1)[1]
            hook_name = (
                "PreToolUse"
                if phase == "PHASE_TOOL_CALL"
                else "PostToolUse"
                if phase == "PHASE_TOOL_RESULT"
                else "query"
            )
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": f"eval_claude_k3_{phase}",
                    "phase": phase,
                    "data": {"hook_event_name": hook_name, "tool_name": "Bash"},
                },
            )
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.done",
                    "turn_id": "t1",
                    "status": "failed",
                    "turn_edge_id": f"turn:t1:{phase}:failed",
                },
            )
        else:
            await c1.turn_cancel("s", turn_id="t1", reason="claude_k3_cancel")

        await c1.ping()
        await c1.flush_events()
        await _close_bridge(c1, b1, d1)

        daemon = await daemon.restart()
        broker.hold_sends = False
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            baseline = (
                UsageSnapshot(
                    model="claude-sonnet-4-20250514",
                    input_tokens=500,
                    output_tokens=200,
                    cost_usd=1.80,
                    usage_seq=3,
                )
                if concern == "C2"
                else None
            )
            attach = await b2.attach_session("s", ack_floor=0, native_usage_baseline=baseline)
            await c2.ping()
            await b2.flush()
            if concern == "C1":
                assert [it["source_id"] for it in broker.items_for("s")] == ["cl-k3-1"]
                assert daemon.ensure_session("s").ack_floor == 2
            elif concern == "C2":
                assert attach.reconciled_usage is not None
                assert attach.reconciled_usage.cost_usd == pytest.approx(1.80)
                assert attach.reconciled_usage.input_tokens == 500
            elif concern == "C3":
                assert attach.open_approvals == ()
                assert len(broker.cards_for("s", _claude_elicit_id("k3c3"))) == 1
                assert [it["source_id"] for it in broker.items_for("s")] == ["cl-k3-app"]
            elif concern.startswith("C4:"):
                verdicts = [
                    r.event
                    for r in daemon.ensure_session("s").journal
                    if r.kind == "policy.verdict_applied"
                ]
                assert len(verdicts) == 1 and verdicts[0]["action"] == POLICY_ACTION_DENY
                assert broker.live_status["s"] == "failed"
            else:
                cancel_recs = [
                    r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
                ]
                assert len(cancel_recs) == 1
                assert cancel_recs[0].event["turn_edge_id"] == "turn:t1:cancelled"
                assert broker.live_status["s"] == "idle"
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()


@pytest.mark.parametrize("concern", ["C1", "C2", "C3", "C4", "C5"])
async def test_inproc_claude_k4_matrix(tmp_path: Path, concern: str) -> None:
    """Claude K4 (both killed post-commit / pre-ackFloor) dedups items, cost, cards, cancels."""
    daemon = _DurableFakeDaemon()
    broker = _FakeBroker(budget_usd=1.00)
    claude_env = _claude_env(tmp_path)
    await daemon.start()
    try:
        proxy = _BrokerApprovalProxy(broker) if concern == "C3" else None

        async def _boom(_s: str, _e: str, _p: str, _d: dict[str, Any]) -> PolicyVerdict:
            raise RuntimeError("boom")

        c1, b1, d1, _ = await _open_bridge(
            daemon,
            broker,
            approval_proxy=proxy,
            policy_evaluator=_boom if concern == "C4" else None,
        )
        await b1.open_session(
            "s",
            "claude",
            str(tmp_path),
            env=claude_env,
            model="claude-sonnet-4-20250514",
        )
        stale_floor = 0

        if concern == "C1":
            ev = _claude_text_event("cl-k4-item", "deduped-claude")
            await daemon.append_and_emit("s", ev)
            broker.apply_batch(
                "s",
                (
                    {
                        "type": "external_conversation_item",
                        "data": {
                            "item_type": "message",
                            "item_data": {
                                "role": "assistant",
                                "agent": "claude",
                                "content": [{"type": "output_text", "text": "deduped-claude"}],
                            },
                            "source_id": "cl-k4-item",
                        },
                    },
                ),
            )
            daemon.ensure_session("s").ack_floor = 0
        elif concern == "C2":
            await daemon.append_and_emit(
                "s",
                _usage_event(
                    1, 220, 90, 1.25, model="claude-sonnet-4-20250514", turn_edge_id="clk4u"
                ),
            )
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = 0
        elif concern == "C3":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "approval.request",
                    "elicitation_id": _claude_elicit_id("k4c3"),
                    "request_digest": "sha256:clk4c3",
                    "params": {"kind": "Bash", "tool_name": "Bash"},
                },
            )
            await daemon.append_and_emit("s", _claude_text_event("cl-k4-app", "once"))
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = 0
        elif concern == "C4":
            await daemon.append_and_emit(
                "s",
                {
                    "type": "policy.evaluate",
                    "evaluation_id": "eval_claude_k4_c4",
                    "phase": "PHASE_TOOL_CALL",
                    "data": {"hook_event_name": "PreToolUse", "tool_name": "Bash"},
                },
            )
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.done",
                    "turn_id": "t1",
                    "status": "failed",
                    "turn_edge_id": "turn:t1:failed",
                },
            )
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = 0
        else:
            await daemon.append_and_emit(
                "s",
                {
                    "type": "turn.status",
                    "turn_id": "t1",
                    "status": "running",
                    "turn_edge_id": "r1",
                },
            )
            await c1.ping()
            await b1.flush()
            stale_floor = 1
            await c1.turn_cancel("s", turn_id="t1", reason="claude_k4_cancel")
            await c1.turn_cancel("s", turn_id="t1", reason="claude_k4_cancel_dup")
            await c1.ping()
            await b1.flush()
            daemon.ensure_session("s").ack_floor = stale_floor

        await _close_bridge(c1, b1, d1)
        daemon = await daemon.restart()
        c2, b2, d2, _ = await _open_bridge(daemon, broker, approval_proxy=proxy)
        try:
            await b2.attach_session("s", ack_floor=stale_floor)
            await c2.ping()
            await b2.flush()
            if concern == "C1":
                assert len(broker.items_for("s")) == 1
                assert daemon.ensure_session("s").ack_floor == 1
            elif concern == "C2":
                assert broker.daily_cost_usd == pytest.approx(1.25)
                assert broker.usage_event_count["s"] == 1
            elif concern == "C3":
                assert len(broker.cards_for("s", _claude_elicit_id("k4c3"))) == 1
                assert len(broker.items_for("s")) == 1
            elif concern == "C4":
                assert broker.live_status["s"] == "failed"
                assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
            else:
                cancel_recs = [
                    r for r in daemon.ensure_session("s").journal if r.kind == "turn.cancelled"
                ]
                assert len(cancel_recs) == 1
                assert cancel_recs[0].event["turn_edge_id"] == "turn:t1:cancelled"
                assert broker.live_status["s"] == "idle"
                assert len([e for s, e in broker.terminal_events if s == "s"]) == 1
        finally:
            await _close_bridge(c2, b2, d2)
    finally:
        await daemon.stop()
