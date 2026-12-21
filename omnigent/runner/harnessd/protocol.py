"""Binding wire protocol types and constants for ``Python runner <-> omg-harnessd``."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

PROTOCOL_VERSION = 1
MAX_NDJSON_LINE_BYTES = 4 * 1024 * 1024  # 4 MiB
MAX_PROCESS_LOSS = 3
MAX_RESENDS = 3
CANCEL_INTERRUPT_WINDOW_S = 3.0
CANCEL_HARD_DEADLINE_S = 5.0

ApprovalAction = Literal["accept", "decline", "cancel"]


@dataclass(frozen=True)
class UsageSnapshot:
    """Cumulative session usage snapshot exchanged on open/attach/usage reconciliation."""

    model: str
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    cost_usd: float = 0.0
    usage_seq: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize to the wire JSON object shape."""
        return {
            "model": self.model,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "cache_write_tokens": self.cache_write_tokens,
            "cost_usd": self.cost_usd,
            "usage_seq": self.usage_seq,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> UsageSnapshot:
        """Deserialize a ``UsageSnapshot`` wire object."""
        return cls(
            model=str(raw.get("model", "")),
            input_tokens=int(raw.get("input_tokens", 0)),
            output_tokens=int(raw.get("output_tokens", 0)),
            cache_read_tokens=int(raw.get("cache_read_tokens", 0)),
            cache_write_tokens=int(raw.get("cache_write_tokens", 0)),
            cost_usd=float(raw.get("cost_usd", 0.0)),
            usage_seq=int(raw.get("usage_seq", 0)),
        )


def monotonic_merge_usage(*snapshots: UsageSnapshot | None) -> UsageSnapshot | None:
    """Merge cumulative usage snapshots monotonically via per-field ``max()``."""
    present = [snap for snap in snapshots if snap is not None]
    if not present:
        return None
    latest_model = next((snap.model for snap in reversed(present) if snap.model), "")
    return UsageSnapshot(
        model=latest_model,
        input_tokens=max(snap.input_tokens for snap in present),
        output_tokens=max(snap.output_tokens for snap in present),
        cache_read_tokens=max(snap.cache_read_tokens for snap in present),
        cache_write_tokens=max(snap.cache_write_tokens for snap in present),
        cost_usd=max(snap.cost_usd for snap in present),
        usage_seq=max(snap.usage_seq for snap in present),
    )


@dataclass(frozen=True)
class SessionEventEnvelope:
    """One multiplexed ``session.event`` notification emitted by ``omg-harnessd``."""

    session_id: str
    seq: int
    ts_ms: int
    event: dict[str, Any]

    @property
    def event_type(self) -> str:
        """Return the inner event's ``type`` discriminator."""
        raw_type = self.event.get("type")
        return raw_type if isinstance(raw_type, str) else ""

    @classmethod
    def from_params(cls, params: dict[str, Any]) -> SessionEventEnvelope:
        """Parse a ``session.event`` notification's ``params`` object."""
        session_id = params.get("session_id")
        seq = params.get("seq")
        ts_ms = params.get("ts_ms")
        event = params.get("event")
        if not isinstance(session_id, str) or not session_id:
            raise ValueError("session.event missing non-empty string session_id")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
            raise ValueError("session.event missing non-negative integer seq")
        if not isinstance(ts_ms, int) or isinstance(ts_ms, bool):
            raise ValueError("session.event missing integer ts_ms")
        if not isinstance(event, dict) or not isinstance(event.get("type"), str):
            raise ValueError("session.event missing event object with string type")
        return cls(session_id=session_id, seq=seq, ts_ms=ts_ms, event=dict(event))


@dataclass(frozen=True)
class HelloResult:
    """Result payload of ``daemon.hello``."""

    protocol_version: int
    daemon_pid: int
    daemon_version: str
    capabilities: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> HelloResult:
        caps = raw.get("capabilities") or []
        return cls(
            protocol_version=int(raw["protocol_version"]),
            daemon_pid=int(raw["daemon_pid"]),
            daemon_version=str(raw.get("daemon_version", "")),
            capabilities=tuple(str(item) for item in caps),
        )


@dataclass(frozen=True)
class PingResult:
    """Result payload of ``daemon.ping``."""

    ok: bool
    daemon_pid: int
    now_ms: int

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> PingResult:
        return cls(
            ok=bool(raw.get("ok", False)),
            daemon_pid=int(raw["daemon_pid"]),
            now_ms=int(raw["now_ms"]),
        )


@dataclass(frozen=True)
class OrphanedSession:
    """One orphaned session entry returned by ``daemon.reconcile``."""

    session_id: str
    reason: str
    process_loss_count: int
    cancelled_elicitation_ids: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> OrphanedSession:
        elicitations = raw.get("cancelled_elicitation_ids") or []
        return cls(
            session_id=str(raw["session_id"]),
            reason=str(raw.get("reason", "")),
            process_loss_count=int(raw.get("process_loss_count", 0)),
            cancelled_elicitation_ids=tuple(str(item) for item in elicitations),
        )


@dataclass(frozen=True)
class ReconcileResult:
    """Result payload of ``daemon.reconcile``."""

    live_sessions: tuple[str, ...] = ()
    orphaned_sessions: tuple[OrphanedSession, ...] = ()

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ReconcileResult:
        live = raw.get("live_sessions") or []
        orphaned = raw.get("orphaned_sessions") or []
        return cls(
            live_sessions=tuple(str(item) for item in live),
            orphaned_sessions=tuple(
                OrphanedSession.from_dict(item) for item in orphaned if isinstance(item, dict)
            ),
        )


@dataclass(frozen=True)
class ApprovalRequestPayload:
    """Open approval entry returned in ``session.attach`` or ``approval.request`` events."""

    elicitation_id: str
    request_digest: str
    params: dict[str, Any] = field(default_factory=dict)
    turn_id: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ApprovalRequestPayload:
        params = raw.get("params")
        turn_id = raw.get("turn_id")
        return cls(
            elicitation_id=str(raw["elicitation_id"]),
            request_digest=str(raw["request_digest"]),
            params=dict(params) if isinstance(params, dict) else {},
            turn_id=str(turn_id) if isinstance(turn_id, str) else None,
        )


@dataclass(frozen=True)
class PolicyEvaluatePayload:
    """Open policy evaluation entry in ``session.attach`` or ``policy.evaluate`` events."""

    evaluation_id: str
    phase: str
    data: dict[str, Any] = field(default_factory=dict)
    turn_id: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> PolicyEvaluatePayload:
        data = raw.get("data")
        turn_id = raw.get("turn_id")
        return cls(
            evaluation_id=str(raw["evaluation_id"]),
            phase=str(raw["phase"]),
            data=dict(data) if isinstance(data, dict) else {},
            turn_id=str(turn_id) if isinstance(turn_id, str) else None,
        )


@dataclass(frozen=True)
class SessionOpenResult:
    """Result payload of ``session.open``."""

    session_id: str
    external_session_id: str | None
    reattached: bool
    fresh_owed: bool
    ack_floor: int
    latest_seq: int
    process_loss_count: int
    child_pid: int | None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SessionOpenResult:
        ext_id = raw.get("external_session_id")
        child_pid = raw.get("child_pid")
        return cls(
            session_id=str(raw["session_id"]),
            external_session_id=str(ext_id) if isinstance(ext_id, str) else None,
            reattached=bool(raw.get("reattached", False)),
            fresh_owed=bool(raw.get("fresh_owed", False)),
            ack_floor=int(raw.get("ack_floor", 0)),
            latest_seq=int(raw.get("latest_seq", 0)),
            process_loss_count=int(raw.get("process_loss_count", 0)),
            child_pid=int(child_pid) if isinstance(child_pid, int) else None,
        )


@dataclass(frozen=True)
class SessionAttachResult:
    """Result payload of ``session.attach``."""

    session_id: str
    reattached: bool
    fresh_owed: bool
    ack_floor: int
    latest_seq: int
    exited: bool
    child_start_time: int
    open_approvals: tuple[ApprovalRequestPayload, ...] = ()
    open_policies: tuple[PolicyEvaluatePayload, ...] = ()
    reconciled_usage: UsageSnapshot | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SessionAttachResult:
        approvals = raw.get("open_approvals") or []
        policies = raw.get("open_policies") or []
        usage = raw.get("reconciled_usage")
        return cls(
            session_id=str(raw["session_id"]),
            reattached=bool(raw.get("reattached", False)),
            fresh_owed=bool(raw.get("fresh_owed", False)),
            ack_floor=int(raw.get("ack_floor", 0)),
            latest_seq=int(raw.get("latest_seq", 0)),
            exited=bool(raw.get("exited", False)),
            child_start_time=int(raw.get("child_start_time", 0)),
            open_approvals=tuple(
                ApprovalRequestPayload.from_dict(item)
                for item in approvals
                if isinstance(item, dict)
            ),
            open_policies=tuple(
                PolicyEvaluatePayload.from_dict(item)
                for item in policies
                if isinstance(item, dict)
            ),
            reconciled_usage=UsageSnapshot.from_dict(usage) if isinstance(usage, dict) else None,
        )


@dataclass(frozen=True)
class SessionAckResult:
    """Result payload of ``session.ack``."""

    session_id: str
    ack_floor: int

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SessionAckResult:
        return cls(
            session_id=str(raw["session_id"]),
            ack_floor=int(raw["ack_floor"]),
        )


@dataclass(frozen=True)
class SessionSwitchAccountResult:
    """Result payload of ``session.switch_account``."""

    session_id: str
    switched: bool
    rolled_back: bool
    external_session_id: str | None
    previous_external_session_id: str | None
    target_account_uuid: str | None = None
    reason: str | None = None
    validator_summary: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SessionSwitchAccountResult:
        ext_id = raw.get("external_session_id")
        prev_ext_id = raw.get("previous_external_session_id")
        target_uuid = raw.get("target_account_uuid")
        reason = raw.get("reason")
        summary = raw.get("validator_summary")
        return cls(
            session_id=str(raw["session_id"]),
            switched=bool(raw.get("switched", False)),
            rolled_back=bool(raw.get("rolled_back", False)),
            external_session_id=str(ext_id) if isinstance(ext_id, str) else None,
            previous_external_session_id=(
                str(prev_ext_id) if isinstance(prev_ext_id, str) else None
            ),
            target_account_uuid=str(target_uuid) if isinstance(target_uuid, str) else None,
            reason=str(reason) if isinstance(reason, str) else None,
            validator_summary=dict(summary) if isinstance(summary, dict) else None,
        )


@dataclass(frozen=True)
class PtyOpenResult:
    """Result payload of ``pty.open``."""

    session_id: str
    pty_id: str
    pid: int

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> PtyOpenResult:
        return cls(
            session_id=str(raw["session_id"]),
            pty_id=str(raw["pty_id"]),
            pid=int(raw["pid"]),
        )


__all__ = [
    "CANCEL_HARD_DEADLINE_S",
    "CANCEL_INTERRUPT_WINDOW_S",
    "MAX_NDJSON_LINE_BYTES",
    "MAX_PROCESS_LOSS",
    "MAX_RESENDS",
    "PROTOCOL_VERSION",
    "ApprovalAction",
    "ApprovalRequestPayload",
    "HelloResult",
    "OrphanedSession",
    "PingResult",
    "PolicyEvaluatePayload",
    "PtyOpenResult",
    "ReconcileResult",
    "SessionAckResult",
    "SessionAttachResult",
    "SessionEventEnvelope",
    "SessionOpenResult",
    "SessionSwitchAccountResult",
    "UsageSnapshot",
    "monotonic_merge_usage",
]
