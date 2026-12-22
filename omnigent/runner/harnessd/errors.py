"""Typed error hierarchy for the ``omg-harnessd`` UDS IPC client and bridge."""

from __future__ import annotations

import re
from typing import Any

# Standard JSON-RPC error codes from the M1 binding IPC wire contract.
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


def is_dead_session_or_turn_error(exc: BaseException) -> bool:
    """Return whether *exc* means the daemon session or connection is gone."""
    if isinstance(exc, (HarnessdDisconnectedError, HarnessdSessionNotFoundError)):
        return True
    if isinstance(exc, HarnessdTurnStateError):
        msg = exc.message.casefold()
        return (
            "not reattached" in msg
            or "session not found" in msg
            or "child process has exited" in msg
        )
    return False


_EFFORT_REFUSAL_RE = re.compile(
    r'Unsupported reasoning_effort "([A-Za-z0-9._+-]{1,64})"'
    r'(?: for model "([A-Za-z0-9._:/@+-]{1,128})")?'
    r"(?: \(offered: ([A-Za-z0-9._+,\s-]{1,128})\))?"
)
_MODEL_UNAVAILABLE_RE = re.compile(r'Model "([A-Za-z0-9._:/@+-]{1,128})" is not available')
_MODEL_REMAINED_RE = re.compile(
    r'Requested model "([A-Za-z0-9._:/@+-]{1,128})" could not be applied; '
    r'[^"]{0,64}remained on "([A-Za-z0-9._:/@+-]{1,128})"'
)


def classify_v2_settings_refusal(exc: BaseException) -> tuple[str, str] | None:
    """Return ``(code, message)`` for a recognized model/effort refusal without internals."""
    if not isinstance(exc, HarnessdRpcError):
        return None
    msg = exc.message
    if "does not advertise a reasoning/effort config option" in msg:
        return (
            "unsupported_reasoning_effort",
            "This model does not support a reasoning effort setting.",
        )
    effort_match = _EFFORT_REFUSAL_RE.search(msg)
    if effort_match:
        effort, model, offered = effort_match.groups()
        target = f'model "{model}"' if model else "this model"
        if offered:
            return (
                "unsupported_reasoning_effort",
                f'Reasoning effort "{effort}" is not supported for {target}. '
                f"Offered levels: {offered.strip()}.",
            )
        return (
            "unsupported_reasoning_effort",
            f'Reasoning effort "{effort}" is not supported for {target}.',
        )
    catalog_match = _MODEL_UNAVAILABLE_RE.search(msg)
    if catalog_match:
        return (
            "unsupported_model",
            f'Model "{catalog_match.group(1)}" is not available for this harness.',
        )
    remained_match = _MODEL_REMAINED_RE.search(msg)
    if remained_match:
        requested, current = remained_match.groups()
        return (
            "model_switch_refused",
            f'Could not switch to model "{requested}"; the harness stayed on "{current}".',
        )
    return None


__all__ = [
    "DAEMON_RESTARTED_MESSAGE",
    "DAEMON_UNAVAILABLE_MESSAGE",
    "RPC_ERR_ELICITATION",
    "RPC_ERR_ENDPOINT_LOST",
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
    "rpc_error_from_payload",
]
