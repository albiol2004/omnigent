"""Real Python runner worker subprocess for the M1 4x5 crash matrix (ZERO sleeps).

Runs the real M1 Python runner components inside an independent OS process so tests
can deliver real ``SIGKILL`` signals to Python while ``omg-harnessd`` and ``omnigentd``
continue running:
- :class:`omnigent.runner.harnessd.client.HarnessdClient` (real UDS JSON-RPC + NDJSON)
- :class:`omnigent.runner.harnessd.bridge.HarnessdSessionBridge`
- :class:`omnigent.runner.transports.ws_tunnel.event_delivery.RunnerEventDispatcher`
  negotiating ``event-ack-v2`` over a real WebSocket tunnel to ``omnigentd``
- Real broker-backed approval proxy (``POST /v1/sessions/{id}/hooks/native-permission-request``)
- Real ``omnigent.policies.builtins.cost.cost_budget`` policy evaluator for C2
- Real ``POST /v1/sessions/{id}/recovery/admit`` admitter for K2 recovery checks
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import httpx
import websockets

from omnigent.policies.builtins.cost import cost_budget
from omnigent.runner.harnessd.bridge import (
    POLICY_ACTION_ALLOW,
    POLICY_ACTION_DENY,
    ApprovalVerdict,
    HarnessdSessionBridge,
    PolicyVerdict,
    RecoveryAdmissionResult,
)
from omnigent.runner.harnessd.client import HarnessdClient
from omnigent.runner.harnessd.errors import HarnessdRpcError
from omnigent.runner.harnessd.protocol import (
    SessionAckResult,
    SessionEventEnvelope,
    UsageSnapshot,
)
from omnigent.runner.identity import token_bound_runner_id
from omnigent.runner.transports.ws_tunnel.event_delivery import RunnerEventDispatcher
from omnigent.runner.transports.ws_tunnel.frames import (
    EVENT_ACK_V2_CAPABILITY,
    EVENT_INGEST_CAPABILITY,
    STRUCTURED_HARNESS_V1_CAPABILITY,
    EventAckFrame,
    EventReadyFrame,
    HelloFrame,
    PingFrame,
    PongFrame,
    RequestFrame,
    ResponseBodyFrame,
    ResponseEndFrame,
    ResponseHeadFrame,
    decode_frame,
    encode_frame,
)


def _emit(payload: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(payload, separators=(",", ":")) + "\n")
    sys.stdout.flush()


class _InterceptingHarnessdClient(HarnessdClient):
    """Real ``HarnessdClient`` with deterministic pre/post-``session.ack`` hooks."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.before_session_ack_hook: Callable[[str, int], Awaitable[None]] | None = None
        self.after_session_ack_hook: Callable[[str, int], Awaitable[None]] | None = None

    async def session_ack(self, session_id: str, ack_floor: int) -> SessionAckResult:
        if self.before_session_ack_hook is not None:
            await self.before_session_ack_hook(session_id, ack_floor)
        result = await super().session_ack(session_id, ack_floor)
        if self.after_session_ack_hook is not None:
            await self.after_session_ack_hook(session_id, result.ack_floor)
        return result


class _BrokerApprovalProxy:
    """Real broker-backed approval proxy calling ``omnigentd`` native permission hook."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        *,
        on_verdict_received: Callable[[str, str, ApprovalVerdict], None] | None = None,
    ) -> None:
        self._http = http
        self._on_verdict_received = on_verdict_received
        self.request_count = 0
        self.cancelled_ids: list[str] = []

    async def request_approval(
        self,
        session_id: str,
        elicitation_id: str,
        request_digest: str,
        params: dict[str, Any],
        *,
        turn_id: str | None = None,
    ) -> ApprovalVerdict:
        del turn_id
        self.request_count += 1
        # Deterministic request body so re-POST after K1 crash computes the exact same
        # broker RequestDigest and hits omnigentd's early-verdict cache without a duplicate card.
        tool = str(params.get("tool_name") or params.get("tool") or "tool")
        body = {
            "elicitation_id": elicitation_id,
            "agent": "Harness",
            "message": f"Harness wants approval to run {tool}",
            "policy_name": "native_permission",
            "content_preview": json.dumps(
                {"request_digest": request_digest, "params": params},
                sort_keys=True,
                separators=(",", ":"),
            ),
        }
        resp = await self._http.post(
            f"/v1/sessions/{session_id}/hooks/native-permission-request",
            json=body,
            timeout=None,
        )
        if resp.status_code != 200:
            raise RuntimeError(f"Broker approval hook returned {resp.status_code}: {resp.text}")
        if not resp.content:
            verdict = ApprovalVerdict(action="cancel")
        else:
            parsed = resp.json()
            action = str(parsed.get("action", "decline"))
            if action not in ("accept", "decline", "cancel"):
                action = "decline"
            raw_content = parsed.get("content")
            verdict = ApprovalVerdict(
                action=action,  # type: ignore[arg-type]
                content=dict(raw_content) if isinstance(raw_content, dict) else None,
            )
        if self._on_verdict_received is not None:
            self._on_verdict_received(session_id, elicitation_id, verdict)
        return verdict

    async def cancel_approval(
        self,
        session_id: str,
        elicitation_id: str,
        *,
        reason: str = "daemon_lost",
    ) -> None:
        del reason
        self.cancelled_ids.append(elicitation_id)
        await self._http.post(
            f"/v1/sessions/{session_id}/elicitations/{elicitation_id}/resolve",
            json={"action": "cancel"},
        )


class CrashWorkerApp:
    """Drives real ``HarnessdClient`` + ``HarnessdSessionBridge`` + WS tunnel."""

    def __init__(
        self,
        *,
        broker_base_url: str,
        broker_ws_url: str,
        runner_token: str,
    ) -> None:
        self.broker_base_url = broker_base_url
        self.broker_ws_url = broker_ws_url
        self.runner_token = runner_token
        self.runner_id = token_bound_runner_id(runner_token)

        self._http = httpx.AsyncClient(base_url=broker_base_url, timeout=30.0)
        self._dispatcher = RunnerEventDispatcher()
        self._client: _InterceptingHarnessdClient | None = None
        self._bridge: HarnessdSessionBridge | None = None
        self._approval_proxy = _BrokerApprovalProxy(
            self._http,
            on_verdict_received=self._record_approval_verdict,
        )

        self._ws: Any = None
        self._ws_task: asyncio.Task[None] | None = None
        self._tunnel_ready = asyncio.Event()
        self._stream_open_ids: set[str] = set()

        # Observability for deterministic test assertions & event-driven waits.
        self._state_changed = asyncio.Condition()
        self._seen_events: list[dict[str, Any]] = []
        self._broker_acks: list[dict[str, Any]] = []
        self._policy_verdicts: list[dict[str, Any]] = []
        self._approval_verdicts: list[dict[str, Any]] = []
        self._cold_resume_calls: list[tuple[str, str | None]] = []
        self._daemon_acked_floors: dict[str, int] = {}

        # Policy evaluator configuration (changed via `configure_policy`).
        self._policy_mode = "allow"
        self._policy_phase_modes: dict[str, str] = {}
        self._budget_policy_fn: Callable[[dict[str, Any]], Mapping[str, Any]] | None = None
        self._policy_hang_gate = asyncio.Event()

        # Deterministic crash breakpoints (all event-driven, ZERO sleeps).
        self._hold_broker_sends = False
        self._broker_send_release = asyncio.Event()
        self._broker_send_release.set()
        self._breakpoint_release = asyncio.Event()
        self._breakpoint_release.set()

        self._before_ack_armed = False
        self._before_ack_min_floor = 1
        self._before_ack_event_type: str | None = None
        self._before_ack_triggered = False

        self._before_send_armed = False
        self._before_send_event_type: str | None = None
        self._before_send_triggered = False

        self._after_event_armed = False
        self._after_event_type: str | None = None
        self._after_event_types: set[str] | None = None
        self._after_event_pause = False
        self._after_event_triggered = False

        self._dispatcher.register_applied_listener(self._on_broker_ack_applied)

    def _record_approval_verdict(
        self,
        session_id: str,
        elicitation_id: str,
        verdict: ApprovalVerdict,
    ) -> None:
        self._approval_verdicts.append(
            {
                "session_id": session_id,
                "elicitation_id": elicitation_id,
                "action": verdict.action,
            }
        )

    async def _on_broker_ack_applied(
        self,
        session_id: str,
        batch_id: str,
        events: list[dict[str, Any]],
        ack: EventAckFrame,
    ) -> None:
        self._broker_acks.append(
            {
                "session_id": session_id,
                "batch_id": batch_id,
                "applied": ack.applied,
                "status": ack.status,
                "outcome": ack.outcome,
                "event_types": [str(ev.get("type", "")) for ev in events],
            }
        )
        async with self._state_changed:
            self._state_changed.notify_all()

    async def _on_before_session_ack(self, session_id: str, ack_floor: int) -> None:
        event_type_ok = self._before_ack_event_type is None or any(
            self._before_ack_event_type in ack["event_types"]
            for ack in self._broker_acks
            if ack["session_id"] == session_id and ack["outcome"] == "applied"
        )
        if (
            self._before_ack_armed
            and not self._before_ack_triggered
            and ack_floor >= self._before_ack_min_floor
            and event_type_ok
        ):
            self._before_ack_triggered = True
            self._breakpoint_release.clear()
            _emit(
                {
                    "event": "milestone",
                    "kind": "post_commit_pre_ack_floor",
                    "session_id": session_id,
                    "target_ack_floor": ack_floor,
                }
            )
            await self._breakpoint_release.wait()

    async def _on_after_session_ack(self, session_id: str, ack_floor: int) -> None:
        self._daemon_acked_floors[session_id] = max(
            self._daemon_acked_floors.get(session_id, 0),
            ack_floor,
        )
        async with self._state_changed:
            self._state_changed.notify_all()

    async def _on_event_observed(self, envelope: SessionEventEnvelope) -> None:
        record = {
            "session_id": envelope.session_id,
            "seq": envelope.seq,
            "type": envelope.event_type,
            "event": dict(envelope.event),
        }
        self._seen_events.append(record)
        async with self._state_changed:
            self._state_changed.notify_all()

        event_type_matches = (
            (envelope.event_type in self._after_event_types)
            if self._after_event_types is not None
            else (self._after_event_type is None or envelope.event_type == self._after_event_type)
        )
        if self._after_event_armed and not self._after_event_triggered and event_type_matches:
            self._after_event_triggered = True
            milestone_kind = (
                "after_event:any"
                if self._after_event_types is not None
                else f"after_event:{envelope.event_type}"
            )
            _emit(
                {
                    "event": "milestone",
                    "kind": milestone_kind,
                    "session_id": envelope.session_id,
                    "seq": envelope.seq,
                    "event_type": envelope.event_type,
                    "payload": dict(envelope.event),
                }
            )
            if self._after_event_pause:
                self._breakpoint_release.clear()
                await self._breakpoint_release.wait()

    async def _evaluate_policy(
        self,
        session_id: str,
        evaluation_id: str,
        phase: str,
        data: dict[str, Any],
    ) -> PolicyVerdict:
        mode = self._policy_phase_modes.get(phase, self._policy_mode)
        if mode == "hang":
            _emit(
                {
                    "event": "milestone",
                    "kind": "policy_evaluator_parked",
                    "session_id": session_id,
                    "evaluation_id": evaluation_id,
                    "phase": phase,
                }
            )
            await self._policy_hang_gate.wait()
            return PolicyVerdict(action=POLICY_ACTION_DENY, reason="unblocked_after_hang")

        if mode == "raise":
            raise RuntimeError(f"Simulated policy proxy disconnect/error for {phase}")

        if mode == "ask":
            verdict = PolicyVerdict(action="POLICY_ACTION_ASK", reason="Approval required")
            self._policy_verdicts.append(
                {
                    "session_id": session_id,
                    "evaluation_id": evaluation_id,
                    "phase": phase,
                    "action": verdict.action,
                    "data": dict(data),
                }
            )
            return verdict

        if mode == "deny":
            verdict = PolicyVerdict(action=POLICY_ACTION_DENY, reason="Configured deny")
            self._policy_verdicts.append(
                {
                    "session_id": session_id,
                    "evaluation_id": evaluation_id,
                    "phase": phase,
                    "action": verdict.action,
                    "data": dict(data),
                }
            )
            return verdict

        if mode == "cost_budget" and self._budget_policy_fn is not None:
            # Query authoritative cumulative usage from broker + bridge state.
            total_cost = 0.0
            input_tokens = 0
            output_tokens = 0
            model: str | None = None
            resp = await self._http.get(f"/v1/sessions/{session_id}")
            if resp.status_code == 200:
                session_payload = resp.json()
                usage_obj = session_payload.get("usage")
                if isinstance(usage_obj, dict):
                    if isinstance(usage_obj.get("total_cost_usd"), int | float):
                        total_cost = float(usage_obj["total_cost_usd"])
                    if isinstance(usage_obj.get("input_tokens"), int):
                        input_tokens = int(usage_obj["input_tokens"])
                    if isinstance(usage_obj.get("output_tokens"), int):
                        output_tokens = int(usage_obj["output_tokens"])
            if self._bridge is not None:
                state = self._bridge.get_session(session_id)
                if state is not None and state.last_usage is not None:
                    total_cost = max(total_cost, state.last_usage.cost_usd)
                    input_tokens = max(input_tokens, state.last_usage.input_tokens)
                    output_tokens = max(output_tokens, state.last_usage.output_tokens)
                    model = state.last_usage.model
            if isinstance(data.get("model"), str) and data["model"]:
                model = str(data["model"])
            phase_name = "tool_call" if phase == "PHASE_TOOL_CALL" else "request"
            policy_event = {
                "type": phase_name,
                "data": data,
                "context": {
                    "model": model or "fake-model",
                    "usage": {
                        "total_cost_usd": total_cost,
                        "input_tokens": input_tokens,
                        "output_tokens": output_tokens,
                    },
                },
                "session_state": {},
            }
            raw_res = self._budget_policy_fn(policy_event)
            result_str = str(raw_res.get("result", "ALLOW")).upper()
            action = POLICY_ACTION_DENY if result_str == "DENY" else POLICY_ACTION_ALLOW
            reason = raw_res.get("reason")
            verdict = PolicyVerdict(
                action=action,
                reason=str(reason) if isinstance(reason, str) else None,
            )
            self._policy_verdicts.append(
                {
                    "session_id": session_id,
                    "evaluation_id": evaluation_id,
                    "phase": phase,
                    "action": verdict.action,
                    "total_cost_usd": total_cost,
                    "reason": verdict.reason,
                }
            )
            return verdict

        verdict = PolicyVerdict(action=POLICY_ACTION_ALLOW)
        self._policy_verdicts.append(
            {
                "session_id": session_id,
                "evaluation_id": evaluation_id,
                "phase": phase,
                "action": verdict.action,
            }
        )
        return verdict

    async def _admit_recovery(
        self,
        session_id: str,
        external_session_id: str | None,
        process_loss_count: int,
    ) -> RecoveryAdmissionResult:
        del external_session_id
        recovery_id = f"rec-{session_id[:8]}-{process_loss_count}"
        resp = await self._http.post(
            f"/v1/sessions/{session_id}/recovery/admit",
            params={"recovery_id": recovery_id},
            headers={"x-omnigent-runner-tunnel-token": self.runner_token},
        )
        if resp.status_code != 200:
            return RecoveryAdmissionResult(admitted=False, reason=f"http_{resp.status_code}")
        data = resp.json()
        return RecoveryAdmissionResult(
            admitted=bool(data.get("admitted")),
            recovery_id=recovery_id,
        )

    async def _on_cold_resume(self, session_id: str, external_session_id: str | None) -> None:
        self._cold_resume_calls.append((session_id, external_session_id))

    # ── WebSocket tunnel to real omnigentd ─────────────────────────────

    async def connect_tunnel(self) -> dict[str, Any]:
        """Connect the real runner WebSocket tunnel to ``omnigentd`` and await ``event.ready``."""
        ws = await websockets.connect(
            self.broker_ws_url,
            additional_headers={"x-omnigent-runner-tunnel-token": self.runner_token},
            max_size=32 * 1024 * 1024,
        )
        self._ws = ws

        async def _send_frame(text: str) -> None:
            if self._hold_broker_sends:
                await self._broker_send_release.wait()
            if self._before_send_armed and not self._before_send_triggered:
                parsed = json.loads(text)
                if parsed.get("kind") == "event.batch":
                    ev_types = [str(ev.get("type", "")) for ev in parsed.get("events", [])]
                    if (
                        self._before_send_event_type is None
                        or self._before_send_event_type in ev_types
                    ):
                        self._before_send_triggered = True
                        self._breakpoint_release.clear()
                        _emit(
                            {
                                "event": "milestone",
                                "kind": "post_fsync_pre_ack",
                                "session_id": parsed.get("session_id"),
                                "event_types": ev_types,
                            }
                        )
                        await self._breakpoint_release.wait()
            await ws.send(text)

        self._dispatcher.connected(_send_frame)
        hello = HelloFrame(
            runner_version="0.25.0",
            frame_protocol_version=1,
            capabilities=[
                EVENT_INGEST_CAPABILITY,
                EVENT_ACK_V2_CAPABILITY,
                STRUCTURED_HARNESS_V1_CAPABILITY,
            ],
        )
        await ws.send(encode_frame(hello))

        async def _ws_read_loop() -> None:
            try:
                async for raw in ws:
                    if not isinstance(raw, str):
                        continue
                    frame = decode_frame(raw)
                    if isinstance(frame, PingFrame):
                        await ws.send(encode_frame(PongFrame(ts=frame.ts)))
                    elif isinstance(frame, EventReadyFrame):
                        self._dispatcher.ready(_send_frame)
                        self._tunnel_ready.set()
                    elif isinstance(frame, EventAckFrame):
                        self._dispatcher.acknowledge(frame)
                    elif isinstance(frame, RequestFrame):
                        await self._handle_tunneled_request(ws, frame)
            except asyncio.CancelledError:
                raise
            except Exception:
                self._dispatcher.disconnected()

        self._ws_task = asyncio.create_task(_ws_read_loop(), name="worker-ws-tunnel")
        await asyncio.wait_for(self._tunnel_ready.wait(), timeout=10.0)
        return {"runner_id": self.runner_id}

    async def _handle_tunneled_request(self, ws: Any, frame: RequestFrame) -> None:
        if frame.method == "GET" and frame.path.endswith("/stream"):
            self._stream_open_ids.add(frame.id)
            await ws.send(
                encode_frame(
                    ResponseHeadFrame(
                        id=frame.id,
                        status=200,
                        headers=[["content-type", "text/event-stream; charset=utf-8"]],
                    )
                )
            )
            await ws.send(
                encode_frame(
                    ResponseBodyFrame(
                        id=frame.id,
                        body='data: {"type":"session.heartbeat"}\n\n',
                    )
                )
            )
            return

        if frame.method == "GET" and frame.path.endswith("/resources/terminals"):
            await ws.send(
                encode_frame(
                    ResponseHeadFrame(
                        id=frame.id,
                        status=200,
                        headers=[["content-type", "application/json"]],
                    )
                )
            )
            await ws.send(encode_frame(ResponseBodyFrame(id=frame.id, body='{"data":[]}')))
            await ws.send(encode_frame(ResponseEndFrame(id=frame.id)))
            return

        await ws.send(
            encode_frame(
                ResponseHeadFrame(
                    id=frame.id,
                    status=200,
                    headers=[["content-type", "application/json"]],
                )
            )
        )
        await ws.send(encode_frame(ResponseBodyFrame(id=frame.id, body="{}")))
        await ws.send(encode_frame(ResponseEndFrame(id=frame.id)))

    # ── omg-harnessd connection & bridge wiring ────────────────────────

    async def connect_daemon(self, socket_path: str, token_path: str) -> dict[str, Any]:
        """Connect real ``HarnessdClient`` and initialize ``HarnessdSessionBridge``."""
        if self._bridge is not None:
            await self._bridge.close()
            self._bridge = None
        if self._client is not None:
            await self._client.close()
            self._client = None

        client = _InterceptingHarnessdClient(
            socket_path=socket_path,
            token_path=token_path,
        )
        client.before_session_ack_hook = self._on_before_session_ack
        client.after_session_ack_hook = self._on_after_session_ack
        hello = await client.connect()
        bridge = HarnessdSessionBridge(
            client,
            self._dispatcher,
            approval_proxy=self._approval_proxy,
            policy_evaluator=self._evaluate_policy,
            admit_recovery=self._admit_recovery,
            cold_resume_handler=self._on_cold_resume,
        )
        client.register_event_listener(self._on_event_observed)
        self._client = client
        self._bridge = bridge
        return {
            "daemon_pid": hello.daemon_pid,
            "protocol_version": hello.protocol_version,
            "capabilities": list(hello.capabilities),
        }

    # ── Command dispatch ───────────────────────────────────────────────

    async def handle_command(self, msg: dict[str, Any]) -> dict[str, Any]:
        cmd = str(msg.get("cmd", ""))
        if cmd == "connect_tunnel":
            return await self.connect_tunnel()

        if cmd == "connect_daemon":
            return await self.connect_daemon(str(msg["socket_path"]), str(msg["token_path"]))

        if cmd == "configure_policy":
            self._policy_mode = str(msg.get("mode", "allow"))
            raw_phase_modes = msg.get("phase_modes")
            if isinstance(raw_phase_modes, dict):
                self._policy_phase_modes = {str(k): str(v) for k, v in raw_phase_modes.items()}
            else:
                self._policy_phase_modes = {}
            if self._policy_mode == "cost_budget" or "cost_budget" in (
                self._policy_phase_modes.values()
            ):
                max_cost = float(msg["max_cost_usd"])
                expensive = msg.get("expensive_models")
                self._budget_policy_fn = cost_budget(
                    max_cost_usd=max_cost,
                    expensive_models=list(expensive) if isinstance(expensive, list) else None,
                )
            else:
                self._budget_policy_fn = None
            return {
                "mode": self._policy_mode,
                "phase_modes": dict(self._policy_phase_modes),
            }

        if cmd == "arm_breakpoint":
            kind = str(msg["kind"])
            if kind == "before_session_ack":
                self._before_ack_armed = True
                self._before_ack_triggered = False
                self._before_ack_min_floor = int(msg.get("min_floor", 1))
                raw_ev_type = msg.get("event_type")
                self._before_ack_event_type = str(raw_ev_type) if raw_ev_type is not None else None
            elif kind == "before_broker_send":
                self._before_send_armed = True
                self._before_send_triggered = False
                raw_type = msg.get("event_type")
                self._before_send_event_type = str(raw_type) if raw_type is not None else None
            elif kind == "hold_broker_sends":
                self._hold_broker_sends = True
                self._broker_send_release.clear()
            elif kind == "after_event":
                self._after_event_armed = True
                self._after_event_triggered = False
                raw_type = msg.get("event_type")
                raw_types = msg.get("event_types")
                self._after_event_type = str(raw_type) if raw_type is not None else None
                self._after_event_types = (
                    {str(t) for t in raw_types} if isinstance(raw_types, list) else None
                )
                self._after_event_pause = bool(msg.get("pause", False))
            else:
                raise ValueError(f"Unknown breakpoint kind: {kind!r}")
            return {"armed": kind}

        if cmd == "release_breakpoint":
            self._hold_broker_sends = False
            self._broker_send_release.set()
            self._breakpoint_release.set()
            return {"released": True}

        if cmd == "open_session":
            assert self._bridge is not None
            baseline = msg.get("native_usage_baseline")
            raw_env = msg.get("env")
            env_map = (
                {str(k): str(v) for k, v in raw_env.items()} if isinstance(raw_env, dict) else None
            )
            res = await self._bridge.open_session(
                str(msg["session_id"]),
                str(msg.get("harness", "fake")),
                str(msg["cwd"]),
                env=env_map,
                model=msg.get("model"),
                native_usage_baseline=UsageSnapshot.from_dict(baseline) if baseline else None,
                external_session_id=msg.get("external_session_id"),
            )
            return {
                "session_id": res.session_id,
                "external_session_id": res.external_session_id,
                "reattached": res.reattached,
                "fresh_owed": res.fresh_owed,
                "ack_floor": res.ack_floor,
                "latest_seq": res.latest_seq,
                "process_loss_count": res.process_loss_count,
                "child_pid": res.child_pid,
            }

        if cmd == "attach_session":
            assert self._bridge is not None
            baseline = msg.get("native_usage_baseline")
            ack_floor = msg.get("ack_floor")
            res = await self._bridge.attach_session(
                str(msg["session_id"]),
                ack_floor=int(ack_floor) if ack_floor is not None else None,
                native_usage_baseline=UsageSnapshot.from_dict(baseline) if baseline else None,
            )
            return {
                "session_id": res.session_id,
                "reattached": res.reattached,
                "fresh_owed": res.fresh_owed,
                "ack_floor": res.ack_floor,
                "latest_seq": res.latest_seq,
                "exited": res.exited,
                "child_start_time": res.child_start_time,
                "open_approvals": [
                    {
                        "elicitation_id": a.elicitation_id,
                        "request_digest": a.request_digest,
                    }
                    for a in res.open_approvals
                ],
                "open_policies": [
                    {
                        "evaluation_id": p.evaluation_id,
                        "phase": p.phase,
                    }
                    for p in res.open_policies
                ],
                "reconciled_usage": (
                    res.reconciled_usage.to_dict() if res.reconciled_usage is not None else None
                ),
            }

        if cmd == "reconcile":
            assert self._bridge is not None
            known = msg.get("known_sessions")
            res = await self._bridge.reconcile_on_startup(known_sessions=known)
            return {
                "live_sessions": list(res.live_sessions),
                "orphaned_sessions": [
                    {
                        "session_id": o.session_id,
                        "reason": o.reason,
                        "process_loss_count": o.process_loss_count,
                        "cancelled_elicitation_ids": list(o.cancelled_elicitation_ids),
                    }
                    for o in res.orphaned_sessions
                ],
            }

        if cmd == "handle_daemon_lost":
            assert self._bridge is not None
            outcomes = await self._bridge.handle_daemon_lost(
                reason=str(msg.get("reason", "daemon_sigkill"))
            )
            return {
                "outcomes": [
                    {
                        "session_id": o.session_id,
                        "cancelled_elicitation_ids": list(o.cancelled_elicitation_ids),
                        "emitted_failed_turn_id": o.emitted_failed_turn_id,
                        "process_loss_count": o.process_loss_count,
                        "limit_exceeded": o.limit_exceeded,
                        "recovery_admitted": o.recovery_admitted,
                        "cold_resume_external_session_id": o.cold_resume_external_session_id,
                    }
                    for o in outcomes
                ],
                "cold_resume_calls": list(self._cold_resume_calls),
            }

        if cmd == "start_turn":
            assert self._bridge is not None
            res = await self._bridge.start_turn(
                str(msg["session_id"]),
                str(msg["turn_id"]),
                str(msg["prompt"]),
                input_items=msg.get("input_items"),
                idempotency_key=msg.get("idempotency_key"),
                resend=msg.get("resend"),
            )
            return dict(res)

        if cmd == "steer_turn":
            assert self._client is not None
            res = await self._client.turn_steer(
                str(msg["session_id"]),
                str(msg["prompt"]),
                turn_id=msg.get("turn_id"),
                input_items=msg.get("input_items"),
            )
            return dict(res)

        if cmd == "cancel_turn":
            assert self._client is not None
            res = await self._client.turn_cancel(
                str(msg["session_id"]),
                turn_id=msg.get("turn_id"),
                reason=msg.get("reason"),
            )
            return dict(res)

        if cmd == "wait_settled":
            assert self._bridge is not None
            session_id = str(msg["session_id"])
            min_ack_floor = int(msg.get("min_ack_floor", 0))
            required_types = list(msg.get("expect_event_types", []))
            any_types = list(msg.get("expect_any_event_types", []))
            raw_type_counts = msg.get("expect_event_type_counts")
            required_type_counts = (
                {str(k): int(v) for k, v in raw_type_counts.items()}
                if isinstance(raw_type_counts, dict)
                else {}
            )
            min_event_count = int(msg.get("min_event_count", 0))
            min_approval_count = int(msg.get("min_approval_count", 0))
            min_policy_verdict_count = int(msg.get("min_policy_verdict_count", 0))
            turn_id_filter = msg.get("turn_id")
            timeout = float(msg.get("timeout", 10.0))

            async def _wait_conditions() -> None:
                async with self._state_changed:
                    while True:
                        sess_events = [
                            e for e in self._seen_events if e["session_id"] == session_id
                        ]
                        filtered_events = (
                            [
                                e
                                for e in sess_events
                                if (
                                    e["event"].get("turn_id") == turn_id_filter
                                    or "turn_id" not in e["event"]
                                )
                            ]
                            if isinstance(turn_id_filter, str) and turn_id_filter
                            else sess_events
                        )
                        seen_types = {e["type"] for e in filtered_events}
                        state = self._bridge.get_session(session_id) if self._bridge else None
                        acked_floor = max(
                            state.ack_tracker.acked_floor if state is not None else 0,
                            self._daemon_acked_floors.get(session_id, 0),
                        )
                        types_ok = (
                            all(t in seen_types for t in required_types)
                            and (not any_types or any(t in seen_types for t in any_types))
                            and all(
                                sum(1 for e in filtered_events if e["type"] == t) >= cnt
                                for t, cnt in required_type_counts.items()
                            )
                        )
                        count_ok = len(filtered_events) >= min_event_count
                        floor_ok = acked_floor >= min_ack_floor
                        approval_ok = self._approval_proxy.request_count >= min_approval_count
                        policy_ok = (
                            sum(1 for v in self._policy_verdicts if v["session_id"] == session_id)
                            >= min_policy_verdict_count
                        )
                        if types_ok and count_ok and floor_ok and approval_ok and policy_ok:
                            return
                        await self._state_changed.wait()

            await asyncio.wait_for(_wait_conditions(), timeout=timeout)
            await self._bridge.flush()
            state = self._bridge.get_session(session_id)
            return {
                "session_id": session_id,
                "acked_floor": max(
                    state.ack_tracker.acked_floor if state else 0,
                    self._daemon_acked_floors.get(session_id, 0),
                ),
                "tracked_floor": state.ack_tracker.floor if state else 0,
                "latest_seq": state.latest_seq if state else 0,
                "status": state.status if state else None,
                "last_usage": (state.last_usage.to_dict() if state and state.last_usage else None),
                "seen_events": [
                    {"seq": e["seq"], "type": e["type"], "event": e["event"]}
                    for e in self._seen_events
                    if e["session_id"] == session_id
                ],
                "broker_acks": [a for a in self._broker_acks if a["session_id"] == session_id],
                "policy_verdicts": [
                    v for v in self._policy_verdicts if v["session_id"] == session_id
                ],
                "approval_request_count": self._approval_proxy.request_count,
                "approval_verdicts": [
                    v for v in self._approval_verdicts if v["session_id"] == session_id
                ],
            }

        if cmd == "close_session":
            assert self._client is not None
            return await self._client.session_close(
                str(msg["session_id"]),
                reason=msg.get("reason"),
            )

        if cmd == "shutdown":
            return {"shutting_down": True}

        raise ValueError(f"Unknown worker command: {cmd!r}")

    async def shutdown(self) -> None:
        self._policy_hang_gate.set()
        self._hold_broker_sends = False
        self._broker_send_release.set()
        self._breakpoint_release.set()
        if self._bridge is not None:
            await self._bridge.close()
            self._bridge = None
        if self._client is not None:
            await self._client.close()
            self._client = None
        if self._ws_task is not None and not self._ws_task.done():
            self._ws_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._ws_task
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
        await self._http.aclose()


async def _run_worker(args: argparse.Namespace) -> None:
    app = CrashWorkerApp(
        broker_base_url=args.broker_base_url,
        broker_ws_url=args.broker_ws_url,
        runner_token=args.runner_token,
    )
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin)

    _emit({"event": "worker_ready", "runner_id": app.runner_id})

    # Track concurrent command tasks so `release_breakpoint` or `shutdown` can run
    # while another command (like `wait_settled`) is blocked.
    in_flight: set[asyncio.Task[None]] = set()
    shutdown_requested = asyncio.Event()

    async def _dispatch(raw_msg: dict[str, Any]) -> None:
        cmd_id = raw_msg.get("cmd_id")
        try:
            result = await app.handle_command(raw_msg)
            _emit({"cmd_id": cmd_id, "ok": True, **result})
            if raw_msg.get("cmd") == "shutdown":
                shutdown_requested.set()
        except HarnessdRpcError as exc:
            _emit(
                {
                    "cmd_id": cmd_id,
                    "ok": False,
                    "error": str(exc),
                    "error_code": exc.code,
                }
            )
        except Exception as exc:
            _emit(
                {
                    "cmd_id": cmd_id,
                    "ok": False,
                    "error": f"{type(exc).__name__}: {exc}",
                    "error_code": None,
                }
            )

    try:
        while not shutdown_requested.is_set():
            read_task = asyncio.create_task(reader.readline())
            stop_task = asyncio.create_task(shutdown_requested.wait())
            done, pending = await asyncio.wait(
                {read_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            if stop_task in done:
                break
            raw_line = read_task.result()
            if not raw_line:
                break
            line = raw_line.decode("utf-8", "replace").strip()
            if not line:
                continue
            msg = json.loads(line)
            task = asyncio.create_task(_dispatch(msg))
            in_flight.add(task)
            task.add_done_callback(in_flight.discard)
    finally:
        for task in list(in_flight):
            if not task.done():
                task.cancel()
        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)
        await app.shutdown()


def main() -> None:
    parser = argparse.ArgumentParser(description="M1 crash-matrix Python runner worker")
    parser.add_argument("--broker-base-url", required=True)
    parser.add_argument("--broker-ws-url", required=True)
    parser.add_argument("--runner-token", required=True)
    args = parser.parse_args()
    asyncio.run(_run_worker(args))


if __name__ == "__main__":
    main()
