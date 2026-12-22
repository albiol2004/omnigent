"""Typed error hierarchy for the ``omg-harnessd`` UDS IPC client and bridge."""

from __future__ import annotations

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
    "is_dead_session_or_turn_error",
    "rpc_error_from_payload",
]
