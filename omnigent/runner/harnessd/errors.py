"""Typed error hierarchy for the ``omg-harnessd`` UDS IPC client and bridge."""

from __future__ import annotations

import re
import unicodedata
from pathlib import PurePosixPath
from typing import Any

# Standard JSON-RPC error codes from the M1 binding IPC wire contract.
RPC_ERR_INVALID_PARAMS = -32602
RPC_ERR_UNAUTHORIZED = -32001
RPC_ERR_ENDPOINT_LOST = -32002
RPC_ERR_SESSION_NOT_FOUND = -32003
RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED = -32004
RPC_ERR_RESEND_LIMIT_EXCEEDED = -32005
RPC_ERR_ELICITATION = -32006
RPC_ERR_POLICY_EVALUATION_NOT_FOUND = -32007
RPC_ERR_TURN_STATE = -32008
RPC_ERR_UNSUPPORTED_PLATFORM = -32009

DAEMON_RESTARTED_MESSAGE = (
    "The runner service restarted. The last step may be incomplete; send a message to continue."
)
DAEMON_UNAVAILABLE_MESSAGE = (
    "The runner service restarted and is still unavailable. Please try sending your message again."
)


class HarnessdError(Exception):
    """Base error for all ``omg-harnessd`` client, transport, and bridge failures."""


class HarnessdUnsupportedPlatformError(HarnessdError):
    """Raised when ``omg-harnessd`` UDS IPC is invoked on an unsupported platform (e.g. win32)."""


class HarnessdSocketSecurityError(HarnessdError):
    """Raised when the UDS directory or token file fails private ownership/mode checks."""


class HarnessdProtocolError(HarnessdError):
    """Raised on malformed NDJSON/JSON-RPC frames or line-size limit violations."""


class HarnessdDisconnectedError(HarnessdError):
    """Raised when the UDS connection closes, hits EOF, or is not connected."""


class HarnessdRpcError(HarnessdError):
    """JSON-RPC 2.0 error returned by ``omg-harnessd``."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        self.code = code
        self.message = message
        self.data = data
        super().__init__(f"omg-harnessd RPC error {code}: {message}")


class HarnessdUnauthorizedError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32001`` (bad/missing bearer token or call before ``daemon.hello``)."""


class HarnessdEndpointLostError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32002`` (daemon no longer owns its socket endpoint)."""


class HarnessdSessionNotFoundError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32003`` (unknown session id)."""


class HarnessdProcessLossLimitError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32004`` (``processLossCount >= 3``)."""


class HarnessdResendLimitError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32005`` (``resends >= 3``)."""


class HarnessdElicitationError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32006`` (elicitation not found or request digest mismatch)."""


class HarnessdPolicyEvaluationNotFoundError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32007`` (unknown policy evaluation id)."""


class HarnessdTurnStateError(HarnessdRpcError):
    """Raised on JSON-RPC ``-32008`` (turn not active or already active)."""


class ClaudeAccountSwitchDisabledError(HarnessdError):
    """Raised when Claude account switching is invoked while its default-off flag is off."""


class ClaudeAccountSwitchForbiddenError(HarnessdError):
    """Raised when Claude account switching is requested by a non-user caller."""


_RPC_ERROR_CLASSES: dict[int, type[HarnessdRpcError]] = {
    RPC_ERR_UNAUTHORIZED: HarnessdUnauthorizedError,
    RPC_ERR_ENDPOINT_LOST: HarnessdEndpointLostError,
    RPC_ERR_SESSION_NOT_FOUND: HarnessdSessionNotFoundError,
    RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED: HarnessdProcessLossLimitError,
    RPC_ERR_RESEND_LIMIT_EXCEEDED: HarnessdResendLimitError,
    RPC_ERR_ELICITATION: HarnessdElicitationError,
    RPC_ERR_POLICY_EVALUATION_NOT_FOUND: HarnessdPolicyEvaluationNotFoundError,
    RPC_ERR_TURN_STATE: HarnessdTurnStateError,
}


def rpc_error_from_payload(code: int, message: str, data: Any = None) -> HarnessdRpcError:
    """Instantiate the most specific :class:`HarnessdRpcError` subclass for *code*."""
    if code == RPC_ERR_UNSUPPORTED_PLATFORM:
        return HarnessdRpcError(code, message, data)
    error_cls = _RPC_ERROR_CLASSES.get(code, HarnessdRpcError)
    return error_cls(code, message, data)


def is_session_not_open_refusal(exc: BaseException) -> bool:
    """Return whether the daemon refused a request because the session is not open.

    Unlike :class:`HarnessdDisconnectedError`, an RPC refusal guarantees the request
    was rejected before admission, so reopening once and resending is safe.
    """
    if isinstance(exc, HarnessdSessionNotFoundError):
        return True
    if isinstance(exc, HarnessdTurnStateError):
        msg = exc.message.casefold()
        return (
            "not reattached" in msg
            or "session not found" in msg
            or "child process has exited" in msg
        )
    return False


def is_dead_session_or_turn_error(exc: BaseException) -> bool:
    """Return whether *exc* means the daemon session or connection is gone."""
    return isinstance(exc, HarnessdDisconnectedError) or is_session_not_open_refusal(exc)


_MAX_DISPLAY_LABEL_LEN = 80
_SAFE_OFFERED_RE = re.compile(r"\(available: ([A-Za-z0-9._+,\s-]{1,128})\)\.")
_CURSOR_SETTINGS_UNREADABLE_RE = re.compile(
    r"Cursor's settings file ([^\r\n]{1,512}?) can't be read"
)
_CURSOR_CONFIG_UNREADABLE_RE = re.compile(
    r'Cannot (?:read|parse) Cursor config file "([^"]{1,512})"'
)


def _sanitize_basename(raw_path: str) -> str | None:
    """Return a sanitized filename with any directory path and control chars removed."""
    cleaned = raw_path.strip().strip("\"'")
    name = PurePosixPath(cleaned.replace("\\", "/")).name
    return _sanitize_display_value(name, max_len=64)


def _sanitize_display_value(
    value: str | None, *, max_len: int = _MAX_DISPLAY_LABEL_LEN
) -> str | None:
    """Strip control characters, collapse whitespace, and cap length for display."""
    if not isinstance(value, str):
        return None
    stripped = "".join(ch for ch in value if unicodedata.category(ch)[0] != "C")
    collapsed = " ".join(stripped.split())
    if not collapsed:
        return None
    if len(collapsed) > max_len:
        return f"{collapsed[: max_len - 1]}…"
    return collapsed


def classify_v2_settings_refusal(
    exc: BaseException,
    *,
    requested_model: str | None = None,
    requested_effort: str | None = None,
) -> tuple[str, str] | None:
    """Return ``(code, message)`` for a model/effort refusal using our own request values.

    Matches on the JSON-RPC code (``-32602``) and fixed sentence phrases rather than
    parsing free-form names out of daemon error text, so spaces, quotes, brackets,
    unicode, or long names are handled safely without leaking internal details.
    """
    if not isinstance(exc, HarnessdRpcError):
        return None
    msg = exc.message
    model_label = _sanitize_display_value(requested_model)
    effort_label = _sanitize_display_value(requested_effort)

    if exc.code == RPC_ERR_INVALID_PARAMS:
        if "doesn't offer the model " in msg:
            if " (stayed on " in msg:
                detail = (
                    f'Could not switch to model "{model_label}"; '
                    "the harness stayed on the previous model."
                    if model_label
                    else "Could not switch to the requested model; "
                    "the harness stayed on the previous model."
                )
                return ("model_switch_refused", detail)
            detail = (
                f'Model "{model_label}" is not available for this harness.'
                if model_label
                else "The requested model is not available for this harness."
            )
            return ("unsupported_model", detail)
        if "doesn't have a reasoning effort setting." in msg:
            detail = (
                f'Model "{model_label}" does not support a reasoning effort setting.'
                if model_label
                else "This model does not support a reasoning effort setting."
            )
            return ("unsupported_reasoning_effort", detail)
        if "doesn't support reasoning effort " in msg and "(available: " in msg:
            offered_match = _SAFE_OFFERED_RE.search(msg)
            offered_clean = offered_match.group(1).strip() if offered_match else None
            target = f'model "{model_label}"' if model_label else "this model"
            effort_part = f'"{effort_label}"' if effort_label else "that level"
            if offered_clean and offered_clean != "none":
                return (
                    "unsupported_reasoning_effort",
                    f"Reasoning effort {effort_part} is not supported for {target}. "
                    f"Offered levels: {offered_clean}.",
                )
            return (
                "unsupported_reasoning_effort",
                f"Reasoning effort {effort_part} is not supported for {target}.",
            )
        if "kept reasoning effort " in msg and " instead of " in msg:
            detail = (
                f'Could not set reasoning effort to "{effort_label}"; '
                "the harness kept the previous setting."
                if effort_label
                else "Could not set reasoning effort; the harness kept the previous setting."
            )
            return ("unsupported_reasoning_effort", detail)
        settings_match = _CURSOR_SETTINGS_UNREADABLE_RE.search(
            msg
        ) or _CURSOR_CONFIG_UNREADABLE_RE.search(msg)
        if settings_match:
            filename = _sanitize_basename(settings_match.group(1))
            detail = (
                f"Cursor's settings file {filename} can't be read."
                if filename
                else "Cursor's settings file can't be read."
            )
            return ("cursor_config_unreadable", detail)

    if "does not advertise a reasoning/effort config option" in msg:
        detail = (
            f'Model "{model_label}" does not support a reasoning effort setting.'
            if model_label
            else "This model does not support a reasoning effort setting."
        )
        return ("unsupported_reasoning_effort", detail)
    if "Unsupported reasoning_effort " in msg:
        target = f'model "{model_label}"' if model_label else "this model"
        effort_part = f'"{effort_label}"' if effort_label else "that level"
        return (
            "unsupported_reasoning_effort",
            f"Reasoning effort {effort_part} is not supported for {target}.",
        )
    if "is not available in " in msg and "model catalog" in msg:
        detail = (
            f'Model "{model_label}" is not available for this harness.'
            if model_label
            else "The requested model is not available for this harness."
        )
        return ("unsupported_model", detail)
    if "could not be applied;" in msg and "remained on " in msg:
        detail = (
            f'Could not switch to model "{model_label}"; '
            "the harness stayed on the previous model."
            if model_label
            else "Could not switch to the requested model; "
            "the harness stayed on the previous model."
        )
        return ("model_switch_refused", detail)
    return None


__all__ = [
    "DAEMON_RESTARTED_MESSAGE",
    "DAEMON_UNAVAILABLE_MESSAGE",
    "RPC_ERR_ELICITATION",
    "RPC_ERR_ENDPOINT_LOST",
    "RPC_ERR_INVALID_PARAMS",
    "RPC_ERR_POLICY_EVALUATION_NOT_FOUND",
    "RPC_ERR_PROCESS_LOSS_LIMIT_EXCEEDED",
    "RPC_ERR_RESEND_LIMIT_EXCEEDED",
    "RPC_ERR_SESSION_NOT_FOUND",
    "RPC_ERR_TURN_STATE",
    "RPC_ERR_UNAUTHORIZED",
    "RPC_ERR_UNSUPPORTED_PLATFORM",
    "ClaudeAccountSwitchDisabledError",
    "ClaudeAccountSwitchForbiddenError",
    "HarnessdDisconnectedError",
    "HarnessdElicitationError",
    "HarnessdEndpointLostError",
    "HarnessdError",
    "HarnessdPolicyEvaluationNotFoundError",
    "HarnessdProcessLossLimitError",
    "HarnessdProtocolError",
    "HarnessdResendLimitError",
    "HarnessdRpcError",
    "HarnessdSessionNotFoundError",
    "HarnessdSocketSecurityError",
    "HarnessdTurnStateError",
    "HarnessdUnauthorizedError",
    "HarnessdUnsupportedPlatformError",
    "classify_v2_settings_refusal",
    "is_dead_session_or_turn_error",
    "is_session_not_open_refusal",
    "rpc_error_from_payload",
]
