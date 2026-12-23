"""Binding wire protocol types and constants for ``Python runner <-> omg-harnessd``."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

PROTOCOL_VERSION = 1
MAX_NDJSON_LINE_BYTES = 4 * 1024 * 1024  # 4 MiB
MAX_PROCESS_LOSS = 3
MAX_RESENDS = 3
CANCEL_INTERRUPT_WINDOW_S = 3.0
CANCEL_HARD_DEADLINE_S = 5.0

ApprovalAction = Literal["accept", "decline", "cancel"]
SettingSource = Literal["user", "project", "local"]


@dataclass(frozen=True)
class SkillSpec:
    """Typed skill entry forwarded on ``session.open``."""

    name: str
    description: str | None = None
    path: str | None = None
    content: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to the wire JSON object shape, omitting ``None`` fields."""
        payload: dict[str, Any] = {"name": self.name}
        if self.description is not None:
            payload["description"] = self.description
        if self.path is not None:
            payload["path"] = self.path
        if self.content is not None:
            payload["content"] = self.content
        return payload


@dataclass(frozen=True)
class PluginSpec:
    """Typed plugin entry forwarded on ``session.open``."""

    path: str
    type: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to the wire JSON object shape, omitting ``None`` fields."""
        payload: dict[str, Any] = {"path": self.path}
        if self.type is not None:
            payload["type"] = self.type
        return payload


def _non_neg_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool) or value is None:
        return default
    if isinstance(value, int):
        return value if value >= 0 else default
    if isinstance(value, float) and value.is_integer() and value >= 0:
        return int(value)
    return default


def _non_neg_float(value: Any, default: float = 0.0) -> float:
    if isinstance(value, bool) or value is None:
        return default
    if isinstance(value, (int, float)):
        result = float(value)
        if result == result and result not in (float("inf"), float("-inf")) and result >= 0.0:
            return result
    return default


@dataclass(frozen=True)
class UsageSnapshot:
    """Cumulative session usage snapshot exchanged on open/attach/usage reconciliation."""

    model: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    cost_usd: float = 0.0
    usage_seq: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize to the wire JSON object shape, omitting empty ``model``."""
        payload: dict[str, Any] = {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "cache_write_tokens": self.cache_write_tokens,
            "cost_usd": self.cost_usd,
            "usage_seq": self.usage_seq,
        }
        if self.model:
            payload["model"] = self.model
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> UsageSnapshot:
        """Deserialize either a wire ``UsageSnapshot`` or a broker ``native_usage_baseline``."""
        raw_model = raw.get("model")
        model = raw_model if isinstance(raw_model, str) and raw_model else ""
        input_tokens = _non_neg_int(raw.get("input_tokens", raw.get("cumulative_input_tokens")))
        output_tokens = _non_neg_int(raw.get("output_tokens", raw.get("cumulative_output_tokens")))
        cache_read_tokens = _non_neg_int(
            raw.get("cache_read_tokens", raw.get("cumulative_cache_read_input_tokens"))
        )
        cache_write_raw = raw.get("cache_write_tokens")
        if cache_write_raw is None:
            cache_write_raw = raw.get("cumulative_cache_creation_input_tokens")
        if cache_write_raw is None:
            cache_write_raw = raw.get("cumulative_cache_write_tokens")
        cache_write_tokens = _non_neg_int(cache_write_raw)
        cost_usd = _non_neg_float(raw.get("cost_usd", raw.get("cumulative_cost_usd")))
        usage_seq = _non_neg_int(raw.get("usage_seq"))
        return cls(
            model=model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_read_tokens=cache_read_tokens,
            cache_write_tokens=cache_write_tokens,
            cost_usd=cost_usd,
            usage_seq=usage_seq,
        )


def parse_usage_baseline(
    raw: UsageSnapshot | Mapping[str, Any] | None,
) -> UsageSnapshot | None:
    """Safely parse a usage baseline without inventing a model or raising on bad data."""
    if raw is None:
        return None
    if isinstance(raw, UsageSnapshot):
        return raw
    if not isinstance(raw, Mapping):
        return None
    try:
        return UsageSnapshot.from_dict(raw)
    except (TypeError, ValueError, OverflowError):
        return None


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


@dataclass(frozen=True)
class SessionLaunchConfig:
    """Typed ``session.open`` configuration matching ``omg-harnessd``."""

    session_id: str
    harness: str
    cwd: str
    env: Mapping[str, str] | None = None
    model: str | None = None
    reasoning_effort: str | None = None
    account_key: str | None = None
    tools_key: str | None = None
    mcp_config: Mapping[str, Any] | None = None
    native_usage_baseline: UsageSnapshot | Mapping[str, Any] | None = None
    cost_control_mode: str | None = None
    external_session_id: str | None = None
    system_prompt: str | None = None
    append_system_prompt: str | None = None
    instructions: tuple[str, ...] | None = None
    skills: tuple[SkillSpec, ...] | None = None
    plugins: tuple[PluginSpec, ...] | None = None
    setting_sources: tuple[SettingSource, ...] | None = None
    permission_mode: str | None = None
    sandbox_mode: str | None = None
    approval_policy: str | None = None
    additional_dirs: tuple[str, ...] | None = None
    prewarm: bool = False

    def to_wire_params(self) -> dict[str, Any]:
        """Serialize to snake_case ``session.open`` params, omitting ``None`` fields."""
        params: dict[str, Any] = {
            "session_id": self.session_id,
            "harness": self.harness,
            "cwd": self.cwd,
        }
        if self.env is not None:
            params["env"] = dict(self.env)
        if self.model is not None:
            params["model"] = self.model
        if self.reasoning_effort is not None:
            params["reasoning_effort"] = self.reasoning_effort
        if self.account_key is not None:
            params["account_key"] = self.account_key
        if self.tools_key is not None:
            params["tools_key"] = self.tools_key
        if self.mcp_config is not None:
            params["mcp_config"] = dict(self.mcp_config)
        if self.native_usage_baseline is not None:
            if isinstance(self.native_usage_baseline, UsageSnapshot):
                params["native_usage_baseline"] = self.native_usage_baseline.to_dict()
            elif isinstance(self.native_usage_baseline, Mapping):
                raw_baseline = dict(self.native_usage_baseline)
                if any(
                    key in raw_baseline
                    for key in (
                        "cumulative_input_tokens",
                        "cumulative_output_tokens",
                        "cumulative_cache_read_input_tokens",
                        "cumulative_cache_creation_input_tokens",
                        "cumulative_cache_write_tokens",
                        "cumulative_cost_usd",
                    )
                ):
                    parsed_baseline = parse_usage_baseline(raw_baseline)
                    if parsed_baseline is not None:
                        params["native_usage_baseline"] = parsed_baseline.to_dict()
                else:
                    raw_model = raw_baseline.get("model")
                    if not isinstance(raw_model, str) or not raw_model:
                        raw_baseline.pop("model", None)
                    params["native_usage_baseline"] = raw_baseline
        if self.cost_control_mode is not None:
            params["cost_control_mode"] = self.cost_control_mode
        if self.external_session_id is not None:
            params["external_session_id"] = self.external_session_id
        if self.system_prompt is not None:
            params["system_prompt"] = self.system_prompt
        if self.append_system_prompt is not None:
            params["append_system_prompt"] = self.append_system_prompt
        if self.instructions is not None:
            params["instructions"] = list(self.instructions)
        if self.skills is not None:
            params["skills"] = [skill.to_dict() for skill in self.skills]
        if self.plugins is not None:
            params["plugins"] = [plugin.to_dict() for plugin in self.plugins]
        if self.setting_sources is not None:
            params["setting_sources"] = list(self.setting_sources)
        if self.permission_mode is not None:
            params["permission_mode"] = self.permission_mode
        if self.sandbox_mode is not None:
            params["sandbox_mode"] = self.sandbox_mode
        if self.approval_policy is not None:
            params["approval_policy"] = self.approval_policy
        if self.additional_dirs is not None:
            params["additional_dirs"] = list(self.additional_dirs)
        if self.prewarm:
            params["prewarm"] = True
        return params


@dataclass(frozen=True)
class TurnRequestConfig:
    """Typed ``turn.start`` configuration matching ``omg-harnessd``."""

    session_id: str
    turn_id: str
    prompt: str
    input_items: tuple[Any, ...] | None = None
    model: str | None = None
    reasoning_effort: str | None = None
    permission_mode: str | None = None
    idempotency_key: str | None = None
    resend: bool | None = None
    # Runner-only validated input id for failure events; omitted from daemon wire params.
    input_stable_id: str | None = None

    def to_wire_params(self) -> dict[str, Any]:
        """Serialize to snake_case ``turn.start`` params, omitting ``None`` fields."""
        params: dict[str, Any] = {
            "session_id": self.session_id,
            "turn_id": self.turn_id,
            "prompt": self.prompt,
        }
        if self.input_items is not None:
            params["input_items"] = list(self.input_items)
        if self.model is not None:
            params["model"] = self.model
        if self.reasoning_effort is not None:
            params["reasoning_effort"] = self.reasoning_effort
        if self.permission_mode is not None:
            params["permission_mode"] = self.permission_mode
        if self.idempotency_key is not None:
            params["idempotency_key"] = self.idempotency_key
        if self.resend is not None:
            params["resend"] = self.resend
        return params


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
    "PluginSpec",
    "PolicyEvaluatePayload",
    "PtyOpenResult",
    "ReconcileResult",
    "SessionAckResult",
    "SessionAttachResult",
    "SessionEventEnvelope",
    "SessionLaunchConfig",
    "SessionOpenResult",
    "SessionSwitchAccountResult",
    "SettingSource",
    "SkillSpec",
    "TurnRequestConfig",
    "UsageSnapshot",
    "monotonic_merge_usage",
    "parse_usage_baseline",
]
