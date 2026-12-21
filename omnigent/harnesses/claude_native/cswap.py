"""Per-session Claude Code account pinning and rotation via ``cswap``.

When ``OMNIGENT_CLAUDE_CSWAP_ROTATION`` is enabled, Omnigent replaces global
out-of-band ``cswap auto`` credential mutation with per-session
``CLAUDE_CONFIG_DIR`` pinning:

- Each ``claude-native`` launch picks a healthy ``cswap`` slot and pins the
  session to its ``(slot, email, org)`` identity with fail-closed startup
  verification against ``.claude.json``.
- The currently active ``cswap`` slot launches on the default profile (the live
  login, labeled ``omnigent.claude_profile=default``) so a second copy of a
  live refresh token is never created; guarded global switches refuse while
  default-profile sessions are live unless forced (flagging them to refuse on
  next resume).
- Every non-active slot uses its own isolated config directory via ``cswap``'s
  ``SessionManager.setup_session(..., share_history=False)`` (labeled
  ``omnigent.claude_profile=isolated``) so ``projects/`` transcripts stay
  isolated per account and global switches never affect them.
- On explicit manual rotation, the runner waits for an idle turn boundary (no
  active turn, no background subagents), mints a fresh ``external_session_id``
  UUID, synthesizes a clean verbatim transcript without ``thinking`` blocks or
  signatures into the target slot's ``CLAUDE_CONFIG_DIR``, and relaunches
  Claude Code seamlessly inside the same Omnigent conversation.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

_logger = logging.getLogger(__name__)

# Session labels mirrored onto the Omnigent conversation so UI clients
# (suite-native, web UI) can display which Claude account owns a session.
CLAUDE_ACCOUNT_SLOT_LABEL_KEY: str = "omnigent.claude_account_slot"
CLAUDE_ACCOUNT_EMAIL_LABEL_KEY: str = "omnigent.claude_account_email"
CLAUDE_ACCOUNT_ORG_LABEL_KEY: str = "omnigent.claude_account_org"
CLAUDE_ACCOUNT_ROTATED_AT_LABEL_KEY: str = "omnigent.claude_account_rotated_at"
CLAUDE_ACCOUNT_OVER_THRESHOLD_LABEL_KEY: str = "omnigent.claude_account_over_threshold"
CLAUDE_ACCOUNT_EXTERNAL_SESSION_ID_LABEL_KEY: str = "omnigent.claude_account_external_session_id"
CLAUDE_PROFILE_LABEL_KEY: str = "omnigent.claude_profile"
CLAUDE_PROFILE_DEFAULT_VALUE: str = "default"
CLAUDE_PROFILE_ISOLATED_VALUE: str = "isolated"
CLAUDE_PROFILE_INVALIDATED_LABEL_KEY: str = "omnigent.claude_profile_invalidated"
# Every account-pin label shares this prefix (plus the claude_profile labels);
# a fork drops all of them so it starts unpinned (see ``fork_session``).
CLAUDE_ACCOUNT_LABEL_PREFIX: str = "omnigent.claude_account_"


def is_claude_account_label_key(key: str) -> bool:
    """Return whether *key* is a session-scoped Claude account/profile pin label."""
    return key.startswith(CLAUDE_ACCOUNT_LABEL_PREFIX) or key in (
        CLAUDE_PROFILE_LABEL_KEY,
        CLAUDE_PROFILE_INVALIDATED_LABEL_KEY,
    )


# Environment variables configuring Omnigent-managed cswap rotation.
CSWAP_ROTATION_ENV_VAR: str = "OMNIGENT_CLAUDE_CSWAP_ROTATION"
CSWAP_THRESHOLD_PCT_ENV_VAR: str = "OMNIGENT_CLAUDE_CSWAP_THRESHOLD_PCT"
CSWAP_WEEKLY_THRESHOLD_PCT_ENV_VAR: str = "OMNIGENT_CLAUDE_CSWAP_WEEKLY_THRESHOLD_PCT"
CSWAP_HYSTERESIS_PCT_ENV_VAR: str = "OMNIGENT_CLAUDE_CSWAP_HYSTERESIS_PCT"
CSWAP_POLL_INTERVAL_S_ENV_VAR: str = "OMNIGENT_CLAUDE_CSWAP_POLL_INTERVAL_S"

_TRUTHY_VALUES = frozenset({"1", "true", "yes", "on"})
_UNUSABLE_STATUS_TOKENS = (
    "re-login",
    "relogin",
    "expired",
    "revoked",
    "invalid",
    "signed out",
    "logged out",
)
_EXHAUSTED_STATUS_TOKENS = (
    "rate_limit",
    "rate-limit",
    "rate limit",
    "exhausted",
    "quota",
    "429",
)

# Output sentinel separating any human-readable cswap warnings on stdout from
# the structured JSON result returned by the setup_session helper subprocess.
_SETUP_RESULT_PREFIX = "__OMNIGENT_CSWAP_SESSION__:"

_SETUP_SESSION_SCRIPT = """
import json, sys
from claude_swap.session import SessionManager
from claude_swap.switcher import ClaudeAccountSwitcher

slot_id = sys.argv[1]
switcher = ClaudeAccountSwitcher()
mgr = SessionManager(switcher)
session_dir, account_num, email = mgr.setup_session(
    slot_id, share=True, share_history=False
)
print(
    sys.argv[2]
    + json.dumps(
        {
            "session_dir": str(session_dir),
            "account_num": str(account_num),
            "email": str(email),
        },
        separators=(",", ":"),
    ),
    flush=True,
)
""".strip()


@dataclass(frozen=True)
class CswapRotationConfig:
    """Resolved settings for Omnigent-managed Claude account rotation.

    :param enabled: Whether per-session cswap pinning and rotation is active.
    :param threshold_5h_pct: 5-hour utilization percentage triggering rotation.
    :param threshold_7d_pct: 7-day utilization percentage triggering rotation.
    :param hysteresis_pct: Minimum headroom advantage required when rotating
        between two accounts that are both near/above threshold.
    :param poll_interval_s: Seconds between periodic ``cswap list --json`` polls.
    """

    enabled: bool = False
    threshold_5h_pct: float = 90.0
    threshold_7d_pct: float = 95.0
    hysteresis_pct: float = 10.0
    poll_interval_s: float = 60.0


@dataclass(frozen=True)
class CswapAccountSlot:
    """One Claude account slot reported by ``cswap list --json``.

    :param number: 1-based cswap slot number, e.g. ``1``.
    :param email: Account email, e.g. ``"alice@example.com"``; ``None`` when the
        inventory entry carries none (such a slot is identified by number only).
    :param organization_uuid: Anthropic organization UUID when known.
    :param active: Whether this slot is currently cswap's default active login.
    :param plan: Subscription tier string when known, e.g. ``"max"``.
    :param usage_status: cswap usage status string, e.g. ``"ok"``.
    :param five_hour_pct: 5-hour window utilization percentage (0..100).
    :param seven_day_pct: 7-day window utilization percentage (0..100).
    :param is_api_key: Whether this slot stores a Console API key (unsupported
        by ``cswap run`` session profiles).
    """

    number: int
    email: str | None
    organization_uuid: str | None = None
    active: bool = False
    plan: str | None = None
    usage_status: str | None = None
    five_hour_pct: float | None = None
    seven_day_pct: float | None = None
    is_api_key: bool = False

    @property
    def display_name(self) -> str:
        """Return the email, or ``account-<slot>`` for human-readable text only."""
        return self.email or f"account-{self.number}"

    def is_usable(self) -> bool:
        """Return whether this slot can run an isolated Claude Code session.

        :returns: ``True`` when the slot holds a usable OAuth login.
        """
        if self.is_api_key:
            return False
        status = (self.usage_status or "").strip().lower()
        return not any(token in status for token in _UNUSABLE_STATUS_TOKENS)

    def is_exhausted_status(self) -> bool:
        """Return whether ``usage_status`` indicates active rate-limiting.

        :returns: ``True`` when cswap marks this slot rate-limited/exhausted.
        """
        status = (self.usage_status or "").strip().lower()
        return any(token in status for token in _EXHAUSTED_STATUS_TOKENS)

    def effective_utilization_pct(self) -> float:
        """Return the highest known window utilization percentage.

        :returns: Percentage in ``[0.0, 100.0+]``, defaulting to ``0.0`` when
            no window reading is present yet.
        """
        values = [v for v in (self.five_hour_pct, self.seven_day_pct) if v is not None]
        if self.is_exhausted_status():
            values.append(100.0)
        return max(values) if values else 0.0

    def needs_rotation(
        self,
        *,
        threshold_5h_pct: float = 90.0,
        threshold_7d_pct: float = 95.0,
    ) -> bool:
        """Return whether this slot has crossed the rotation threshold.

        :param threshold_5h_pct: 5-hour utilization threshold.
        :param threshold_7d_pct: 7-day utilization threshold.
        :returns: ``True`` when rotation away from this slot is warranted.
        """
        if not self.is_usable() or self.is_exhausted_status():
            return True
        if self.five_hour_pct is not None and self.five_hour_pct >= threshold_5h_pct:
            return True
        if self.seven_day_pct is not None and self.seven_day_pct >= threshold_7d_pct:
            return True
        return False


@dataclass(frozen=True)
class CswapInventory:
    """Snapshot parsed from ``cswap list --json``.

    :param active_account_number: Currently active default slot number, if any.
    :param accounts: All reported account slots in slot order.
    """

    active_account_number: int | None
    accounts: tuple[CswapAccountSlot, ...]

    def slot_by_number(self, number: int) -> CswapAccountSlot | None:
        """Look up a slot by its 1-based cswap slot number.

        :param number: Slot number, e.g. ``2``.
        :returns: Matching :class:`CswapAccountSlot`, or ``None``.
        """
        for account in self.accounts:
            if account.number == number:
                return account
        return None


@dataclass(frozen=True)
class PreparedCswapProfile:
    """Prepared ``CLAUDE_CONFIG_DIR`` for a specific cswap slot.

    :param slot: Account slot bound to this config directory.
    :param config_dir: Resolved directory to pass as ``CLAUDE_CONFIG_DIR``.
    :param is_default_profile: ``True`` when using the shared default Claude
        config directory (cswap's active live login), ``False`` when using an
        isolated per-slot session directory.
    """

    slot: CswapAccountSlot
    config_dir: Path
    is_default_profile: bool = False


class CswapError(RuntimeError):
    """Raised when cswap inventory or session profile preparation fails."""


class CswapPinnedAccountError(CswapError):
    """Raised when a session's pinned slot now holds a different account."""


class CswapSwitchBlockedError(CswapError):
    """Raised when a global cswap switch is refused because default-profile sessions are live."""

    def __init__(self, message: str, *, blocking_sessions: Sequence[str] = ()) -> None:
        super().__init__(message)
        self.blocking_sessions: tuple[str, ...] = tuple(blocking_sessions)


@dataclass(frozen=True)
class DefaultProfileSession:
    """One live Claude session currently bound to the shared default profile.

    :param session_id: Omnigent session identifier.
    :param slot_number: Pinned cswap slot number when known.
    :param email: Pinned account email when known.
    """

    session_id: str
    slot_number: int | None = None
    email: str | None = None


@dataclass(frozen=True)
class GlobalSwitchResult:
    """Outcome of a guarded global ``cswap switch``.

    :param slot: Target slot after the switch.
    :param switched: ``True`` when ``cswap switch`` executed; ``False`` when
        *slot* was already the active slot.
    :param flagged_sessions: Default-profile session IDs flagged on ``force=True``.
    """

    slot: CswapAccountSlot
    switched: bool
    flagged_sessions: tuple[str, ...] = ()


def _parse_float_env(
    env: Mapping[str, str],
    name: str,
    default: float,
    *,
    minimum: float,
    maximum: float,
) -> float:
    raw = env.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        parsed = float(raw.strip())
    except ValueError:
        _logger.warning("Ignoring invalid %s=%r; using default %s", name, raw, default)
        return default
    return max(minimum, min(maximum, parsed))


def cswap_rotation_config(env: Mapping[str, str] | None = None) -> CswapRotationConfig:
    """Read Omnigent's cswap rotation configuration from *env*.

    :param env: Environment mapping to inspect (defaults to ``os.environ``).
    :returns: Parsed :class:`CswapRotationConfig`.
    """
    source = os.environ if env is None else env
    raw_enabled = (source.get(CSWAP_ROTATION_ENV_VAR) or "").strip().lower()
    enabled = raw_enabled in _TRUTHY_VALUES
    return CswapRotationConfig(
        enabled=enabled,
        threshold_5h_pct=_parse_float_env(
            source, CSWAP_THRESHOLD_PCT_ENV_VAR, 90.0, minimum=1.0, maximum=100.0
        ),
        threshold_7d_pct=_parse_float_env(
            source, CSWAP_WEEKLY_THRESHOLD_PCT_ENV_VAR, 95.0, minimum=1.0, maximum=100.0
        ),
        hysteresis_pct=_parse_float_env(
            source, CSWAP_HYSTERESIS_PCT_ENV_VAR, 10.0, minimum=0.0, maximum=100.0
        ),
        poll_interval_s=_parse_float_env(
            source, CSWAP_POLL_INTERVAL_S_ENV_VAR, 60.0, minimum=5.0, maximum=3600.0
        ),
    )


def cswap_rotation_enabled(
    env: Mapping[str, str] | None = None,
    *,
    cswap_bin: str | None = None,
) -> bool:
    """Return whether cswap rotation is enabled and the ``cswap`` CLI exists.

    :param env: Optional environment mapping (defaults to ``os.environ``).
    :param cswap_bin: Explicit path to ``cswap`` executable (tests).
    :returns: ``True`` when enabled and ``cswap`` is available.
    """
    if not cswap_rotation_config(env).enabled:
        return False
    return resolve_cswap_binary(cswap_bin) is not None


def resolve_cswap_binary(cswap_bin: str | None = None) -> str | None:
    """Locate the ``cswap`` executable on ``PATH``.

    :param cswap_bin: Explicit binary path override.
    :returns: Absolute path to ``cswap``, or ``None`` if unavailable.
    """
    if cswap_bin:
        return cswap_bin if Path(cswap_bin).is_file() else None
    return shutil.which("cswap")


def resolve_default_claude_config_dir(env: Mapping[str, str] | None = None) -> Path:
    """Return the default Claude Code config directory for the active login.

    :param env: Environment mapping (defaults to ``os.environ``).
    :returns: Resolved ``CLAUDE_CONFIG_DIR`` or ``~/.claude``.
    """
    source = os.environ if env is None else env
    configured = source.get("CLAUDE_CONFIG_DIR")
    if configured and configured.strip():
        return Path(configured).expanduser()
    return Path.home() / ".claude"


def _extract_window_pct(window: object) -> float | None:
    if not isinstance(window, dict):
        return None
    for key in ("pct", "utilization"):
        raw = window.get(key)
        if isinstance(raw, (int, float)) and not isinstance(raw, bool):
            return float(raw)
    return None


def parse_cswap_list_json(raw_json: str) -> CswapInventory:
    """Parse stdout of ``cswap list --json`` into a :class:`CswapInventory`.

    :param raw_json: JSON string emitted by ``cswap list --json``.
    :returns: Parsed :class:`CswapInventory`.
    :raises CswapError: If the payload is not valid cswap JSON.
    """
    try:
        payload = json.loads(raw_json)
    except ValueError as exc:
        raise CswapError(f"Invalid JSON from cswap list: {exc}") from exc
    if not isinstance(payload, dict):
        raise CswapError("cswap list returned a non-object JSON payload")
    if "error" in payload and not payload.get("accounts"):
        err = payload.get("error")
        detail = err.get("message") if isinstance(err, dict) else str(err)
        raise CswapError(f"cswap list reported error: {detail}")

    active_raw = payload.get("activeAccountNumber")
    active_num: int | None = None
    if isinstance(active_raw, int) and not isinstance(active_raw, bool):
        active_num = active_raw
    elif isinstance(active_raw, str) and active_raw.isdigit():
        active_num = int(active_raw)

    raw_accounts = payload.get("accounts")
    if not isinstance(raw_accounts, list):
        raw_accounts = []

    slots: list[CswapAccountSlot] = []
    for entry in raw_accounts:
        if not isinstance(entry, dict):
            continue
        raw_num = entry.get("number")
        if isinstance(raw_num, int) and not isinstance(raw_num, bool):
            num = raw_num
        elif isinstance(raw_num, str) and raw_num.isdigit():
            num = int(raw_num)
        else:
            continue
        # No synthetic placeholder: an entry without an email is identified by slot only.
        email = entry.get("email")
        email = email.strip() if isinstance(email, str) and email.strip() else None
        org_uuid = entry.get("organizationUuid")
        if not isinstance(org_uuid, str) or not org_uuid.strip():
            org_uuid = None
        raw_plan = entry.get("plan")
        if isinstance(raw_plan, str) and raw_plan.strip():
            plan: str | None = raw_plan
        elif isinstance(raw_plan, dict):
            plan = next(
                (
                    val.strip()
                    for key in ("label", "planDisplayName", "tier")
                    if isinstance((val := raw_plan.get(key)), str) and val.strip()
                ),
                None,
            )
        else:
            plan = None
        usage_status = entry.get("usageStatus")
        if not isinstance(usage_status, str) or not usage_status.strip():
            usage_status = None
        usage = entry.get("usage") if isinstance(entry.get("usage"), dict) else {}
        five_hour_pct = _extract_window_pct(usage.get("fiveHour"))
        seven_day_pct = _extract_window_pct(usage.get("sevenDay"))
        active = bool(entry.get("active")) or (active_num is not None and num == active_num)
        account_type = str(entry.get("accountType") or "").strip().lower()
        is_api_key = (
            account_type == "api_key"
            or (plan is not None and plan.strip().lower() == "api_key")
            or (email or "").startswith("api-key-")
        )
        slots.append(
            CswapAccountSlot(
                number=num,
                email=email,
                organization_uuid=org_uuid,
                active=active,
                plan=plan,
                usage_status=usage_status,
                five_hour_pct=five_hour_pct,
                seven_day_pct=seven_day_pct,
                is_api_key=is_api_key,
            )
        )
    slots.sort(key=lambda slot: slot.number)
    if active_num is None:
        for slot in slots:
            if slot.active:
                active_num = slot.number
                break
    return CswapInventory(active_account_number=active_num, accounts=tuple(slots))


def load_cswap_inventory(
    *,
    timeout_s: float = 10.0,
    cswap_bin: str | None = None,
) -> CswapInventory | None:
    """Query ``cswap list --json`` and return the current account inventory.

    :param timeout_s: Subprocess timeout in seconds.
    :param cswap_bin: Optional explicit path to the ``cswap`` executable.
    :returns: :class:`CswapInventory`, or ``None`` if ``cswap`` is unavailable
        or returns an error.
    """
    binary = resolve_cswap_binary(cswap_bin)
    if binary is None:
        return None
    try:
        proc = subprocess.run(
            [binary, "list", "--json"],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        _logger.warning("cswap list --json failed: %s", exc)
        return None
    if proc.returncode != 0:
        _logger.warning(
            "cswap list --json exited with code %s: %s",
            proc.returncode,
            (proc.stderr or proc.stdout or "").strip()[:300],
        )
        return None
    try:
        return parse_cswap_list_json(proc.stdout)
    except CswapError as exc:
        _logger.warning("Could not parse cswap list --json: %s", exc)
        return None


async def load_cswap_inventory_async(
    *,
    timeout_s: float = 10.0,
    cswap_bin: str | None = None,
) -> CswapInventory | None:
    """Async wrapper around :func:`load_cswap_inventory`.

    :param timeout_s: Subprocess timeout in seconds.
    :param cswap_bin: Optional explicit path to the ``cswap`` executable.
    :returns: :class:`CswapInventory`, or ``None`` on failure.
    """
    return await asyncio.to_thread(
        load_cswap_inventory,
        timeout_s=timeout_s,
        cswap_bin=cswap_bin,
    )


def select_launch_slot(
    inventory: CswapInventory,
    *,
    explicit_slot: int | None = None,
    preferred_slot: int | None = None,
    exclude_slot: int | None = None,
    exclude_email: str | None = None,
    threshold_5h_pct: float = 90.0,
    threshold_7d_pct: float = 95.0,
    hysteresis_pct: float = 10.0,
    force_rotate: bool = False,
) -> CswapAccountSlot | None:
    """Choose the best Claude account slot for launching or rotating a session.

    - If *explicit_slot* is requested (manual user rotation), returns that slot
      when it is usable, else ``None``.
    - If *preferred_slot* is already pinned to this session and *force_rotate*
      is ``False``, keeps *preferred_slot* as long as it is usable and below
      the rotation threshold (preserving session affinity).
    - Otherwise selects the usable candidate (excluding *exclude_slot*) with
      the lowest effective utilization. When automatically rotating away from
      *preferred_slot*, requires the target to either be below threshold or
      have at least *hysteresis_pct* more headroom so sessions never ping-pong
      between two exhausted accounts.

    :param inventory: Current cswap inventory.
    :param explicit_slot: Explicit slot number chosen by the user.
    :param preferred_slot: Currently pinned slot number for the session.
    :param exclude_slot: Slot number to exclude from candidate selection.
    :param exclude_email: Account email to exclude (case-insensitive); identifies the
        account when slot numbers may have been reassigned.
    :param threshold_5h_pct: 5-hour utilization threshold.
    :param threshold_7d_pct: 7-day utilization threshold.
    :param hysteresis_pct: Minimum headroom gain when both accounts are hot.
    :param force_rotate: When ``True``, bypasses affinity and hysteresis.
    :returns: Selected :class:`CswapAccountSlot`, or ``None`` when no usable
        target slot exists.
    """
    if explicit_slot is not None:
        target = inventory.slot_by_number(explicit_slot)
        if target is not None and target.is_usable():
            return target
        return None

    current = inventory.slot_by_number(preferred_slot) if preferred_slot is not None else None
    if (
        current is not None
        and not force_rotate
        and exclude_slot != current.number
        and current.is_usable()
        and not current.needs_rotation(
            threshold_5h_pct=threshold_5h_pct,
            threshold_7d_pct=threshold_7d_pct,
        )
    ):
        return current

    excluded_email = (exclude_email or "").strip().lower() or None
    candidates = [
        slot
        for slot in inventory.accounts
        if slot.is_usable()
        and (exclude_slot is None or slot.number != exclude_slot)
        and (excluded_email is None or (slot.email or "").strip().lower() != excluded_email)
    ]
    if not candidates:
        return None

    candidates.sort(
        key=lambda slot: (
            slot.needs_rotation(
                threshold_5h_pct=threshold_5h_pct,
                threshold_7d_pct=threshold_7d_pct,
            ),
            slot.effective_utilization_pct(),
            slot.seven_day_pct if slot.seven_day_pct is not None else 0.0,
            not slot.active,
            slot.number,
        )
    )
    best = candidates[0]

    if current is not None and not force_rotate and best.number != current.number:
        best_needs = best.needs_rotation(
            threshold_5h_pct=threshold_5h_pct,
            threshold_7d_pct=threshold_7d_pct,
        )
        if best_needs:
            headroom_gain = current.effective_utilization_pct() - best.effective_utilization_pct()
            if headroom_gain < hysteresis_pct:
                return None
    return best


def resolve_pinned_launch_slot(
    inventory: CswapInventory | None,
    *,
    pinned_slot: int | None,
    pinned_email: str | None = None,
    pinned_org: str | None = None,
    explicit_slot: int | None = None,
    explicit_email: str | None = None,
    verify_explicit_identity: bool = False,
    threshold_5h_pct: float = 90.0,
    threshold_7d_pct: float = 95.0,
    hysteresis_pct: float = 10.0,
    force_rotate: bool = False,
    session_id: str | None = None,
) -> CswapAccountSlot:
    """Resolve the cswap slot for a launch without implicitly switching a pinned session.

    Only an explicit, user-requested rotation (*explicit_slot* or *force_rotate*)
    may move a pinned session to another account; the caller then re-pins the
    session to the returned slot. Resume and other implicit launches stay on the pin.

    - When *explicit_slot* is requested (manual rotation), requires that exact
      slot to exist and be usable, even on a pinned session.
    - When a session is pinned (via *pinned_slot* and/or *(pinned_email,
      pinned_org)*) and *force_rotate* is ``False``, requires the matching
      account identity to exist and be usable; raises :class:`CswapError` if
      the slot now holds a different account, is missing, or is logged out.
    - Otherwise picks the best usable slot via :func:`select_launch_slot`.

    :param inventory: Current cswap inventory, or ``None`` if unavailable.
    :param pinned_slot: Slot number already pinned to this session, if any.
    :param pinned_email: Persisted account email pinned to this session, if any.
    :param pinned_org: Persisted organization UUID pinned to this session, if any.
    :param explicit_slot: Explicit target slot for manual rotation.
    :param explicit_email: Email of the account the rotation resolved to, when it had one.
    :param verify_explicit_identity: Require *explicit_slot* to still hold the account the
        rotation resolved (*explicit_email*, or an email-less slot when ``None``).
    :param threshold_5h_pct: 5-hour utilization threshold for new/rotated launches.
    :param threshold_7d_pct: 7-day utilization threshold for new/rotated launches.
    :param hysteresis_pct: Minimum headroom gain when both accounts are hot.
    :param force_rotate: When ``True``, explicitly rotates away from *pinned_slot*
        to the best other usable slot.
    :param session_id: Optional Omnigent session ID for error context.
    :returns: Resolved :class:`CswapAccountSlot`.
    :raises CswapError: If inventory is unavailable or the required slot cannot be used.
    """
    sid = session_id or "?"
    norm_pinned_email = (pinned_email or "").strip().lower() or None
    norm_pinned_org = (pinned_org or "").strip() or None
    has_pin = (
        pinned_slot is not None or norm_pinned_email is not None or norm_pinned_org is not None
    )

    if inventory is None:
        if explicit_slot is not None:
            raise CswapError(
                f"Cannot switch session {sid} to cswap slot #{explicit_slot}: "
                "cswap inventory is unavailable."
            )
        if has_pin:
            pin_desc = (
                f"slot #{pinned_slot}"
                if pinned_slot is not None
                else (norm_pinned_email or "pinned account")
            )
            raise CswapError(
                f"Cannot resume session {sid}: pinned cswap {pin_desc} "
                "cannot be verified because cswap inventory is unavailable."
            )
        raise CswapError(f"Cannot pin Claude session {sid}: cswap inventory is unavailable.")

    if explicit_slot is not None:
        # An explicit slot is a user-requested rotation: allowed on a pinned
        # session too (the caller re-pins the session to the returned slot).
        target = inventory.slot_by_number(explicit_slot)
        if target is None:
            # A verified handoff resolved this slot earlier; its vanishing is an identity change.
            error_type = CswapPinnedAccountError if verify_explicit_identity else CswapError
            raise error_type(
                f"Cannot switch session {sid}: cswap slot #{explicit_slot} does not exist."
            )
        if verify_explicit_identity:
            # The slot was resolved from an earlier inventory read and may have been reassigned.
            if explicit_email is not None:
                held = (target.email or "").strip().lower()
                if held != explicit_email.strip().lower():
                    raise CswapPinnedAccountError(
                        f"Cannot switch session {sid}: cswap slot #{explicit_slot} now holds "
                        f"{target.display_name} instead of {explicit_email}."
                    )
            elif target.email is not None:
                raise CswapPinnedAccountError(
                    f"Cannot switch session {sid}: cswap slot #{explicit_slot} now holds "
                    f"{target.email}, a different account than requested."
                )
        if not target.is_usable():
            raise CswapError(
                f"Cannot switch session {sid}: cswap slot #{explicit_slot} "
                f"({target.display_name}) is unavailable "
                f"(status={target.usage_status or 'unusable'})."
            )
        return target

    if has_pin and not force_rotate:
        if pinned_slot is not None:
            target = inventory.slot_by_number(pinned_slot)
            if target is None:
                raise CswapPinnedAccountError(
                    f"Cannot resume session {sid}: pinned cswap slot #{pinned_slot} "
                    "does not exist in cswap inventory."
                )
            if (
                norm_pinned_email is not None
                and (target.email or "").strip().lower() != norm_pinned_email
            ):
                raise CswapPinnedAccountError(
                    f"Cannot resume session {sid}: pinned cswap slot #{pinned_slot} now holds "
                    f"{target.display_name} instead of pinned account {pinned_email}."
                )
            if norm_pinned_org is not None and (target.organization_uuid or "") != norm_pinned_org:
                raise CswapPinnedAccountError(
                    f"Cannot resume session {sid}: pinned cswap slot #{pinned_slot} now holds "
                    f"organization {target.organization_uuid or '<none>'} instead of "
                    f"pinned organization {norm_pinned_org}."
                )
        else:
            target = next(
                (
                    acct
                    for acct in inventory.accounts
                    if (
                        norm_pinned_email is None
                        or (acct.email or "").strip().lower() == norm_pinned_email
                    )
                    and (
                        norm_pinned_org is None
                        or (acct.organization_uuid or "") == norm_pinned_org
                    )
                ),
                None,
            )
            if target is None:
                raise CswapPinnedAccountError(
                    f"Cannot resume session {sid}: pinned account "
                    f"({pinned_email or '?'}, org={norm_pinned_org or '?'}) "
                    "does not exist in cswap inventory."
                )
        if not target.is_usable():
            raise CswapError(
                f"Cannot resume session {sid}: pinned cswap slot #{target.number} "
                f"({target.display_name}) is logged out or unavailable "
                f"(status={target.usage_status or 'unusable'})."
            )
        return target

    selected = select_launch_slot(
        inventory,
        preferred_slot=pinned_slot,
        # A forced rotation of a pinned session must land on another account. The
        # email identifies it; a slot number may now hold someone else.
        exclude_slot=(
            pinned_slot if (has_pin and force_rotate and norm_pinned_email is None) else None
        ),
        exclude_email=norm_pinned_email if force_rotate else None,
        threshold_5h_pct=threshold_5h_pct,
        threshold_7d_pct=threshold_7d_pct,
        hysteresis_pct=hysteresis_pct,
        force_rotate=force_rotate,
    )
    if selected is None:
        raise CswapError(
            f"Cannot launch Claude session {sid}: no usable cswap account slot is available."
        )
    return selected


def _cswap_python_executable(cswap_binary: str) -> str:
    """Resolve the Python interpreter hosting the ``claude_swap`` package.

    Reads the ``#!`` shebang of the resolved ``cswap`` script (e.g. uv tool's
    dedicated venv interpreter), falling back to ``sys.executable``.

    :param cswap_binary: Path to the ``cswap`` console script.
    :returns: Path to the Python executable to run ``setup_session`` with.
    """
    try:
        resolved = Path(cswap_binary).resolve()
        with resolved.open("r", encoding="utf-8", errors="ignore") as handle:
            first_line = handle.readline().strip()
        if first_line.startswith("#!"):
            shebang = first_line[2:].strip().split()
            if shebang:
                candidate = shebang[0]
                if Path(candidate).name == "env" and len(shebang) > 1:
                    found = shutil.which(shebang[1])
                    if found:
                        return found
                elif Path(candidate).is_file():
                    return candidate
    except OSError:
        pass
    return sys.executable


def prepare_slot_config_dir(
    slot: CswapAccountSlot,
    inventory: CswapInventory,
    *,
    default_config_dir: Path | None = None,
    cswap_bin: str | None = None,
    timeout_s: float = 30.0,
    require_default_profile: bool = False,
) -> PreparedCswapProfile:
    """Prepare a ``CLAUDE_CONFIG_DIR`` for *slot*.

    - When *slot* is currently ``cswap``'s active live login (or
      *require_default_profile* is ``True`` on resume of a default-profile
      session), returns the default Claude config directory directly so a
      second copy of the live refresh token is never created and startup
      identity verification checks the default profile fail-closed.
    - For every non-active slot, invokes ``cswap``'s
      ``SessionManager.setup_session(slot, share=True, share_history=False)``
      so the session uses the slot's canonical isolated directory
      (``~/.local/share/claude-swap/sessions/<n>-<email>/``).

    :param slot: Target account slot.
    :param inventory: Inventory from which *slot* was selected.
    :param default_config_dir: Optional override for the default Claude config
        directory (tests).
    :param cswap_bin: Optional explicit path to ``cswap`` (tests).
    :param timeout_s: Subprocess timeout in seconds.
    :param require_default_profile: When ``True``, keep a session bound to the
        default profile on that directory so startup verification refuses if
        its identity drifted after a global switch.
    :returns: :class:`PreparedCswapProfile` pointing at the slot's config dir.
    :raises CswapError: If ``cswap`` is missing or profile setup fails.
    """
    is_active_slot = slot.active or (
        inventory.active_account_number is not None
        and slot.number == inventory.active_account_number
    )
    if is_active_slot or require_default_profile:
        return PreparedCswapProfile(
            slot=slot,
            config_dir=(default_config_dir or resolve_default_claude_config_dir()).expanduser(),
            is_default_profile=True,
        )

    binary = resolve_cswap_binary(cswap_bin)
    if binary is None:
        raise CswapError("cswap executable was not found on PATH")
    python_exe = _cswap_python_executable(binary)

    try:
        proc = subprocess.run(
            [python_exe, "-c", _SETUP_SESSION_SCRIPT, str(slot.number), _SETUP_RESULT_PREFIX],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise CswapError(f"Failed to prepare cswap profile for slot {slot.number}: {exc}") from exc

    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()[:400]
        if "stored login is the live login right now" in detail.lower():
            # Slot became cswap's live login between inventory read and setup_session;
            # use the default profile directly and let startup verification check identity.
            default_dir = (default_config_dir or resolve_default_claude_config_dir()).expanduser()
            return PreparedCswapProfile(
                slot=slot,
                config_dir=default_dir,
                is_default_profile=True,
            )
        raise CswapError(
            f"cswap setup_session failed for slot {slot.number} (rc={proc.returncode}): {detail}"
        )

    parsed: dict[str, object] | None = None
    for line in reversed(proc.stdout.splitlines()):
        stripped = line.strip()
        if stripped.startswith(_SETUP_RESULT_PREFIX):
            raw_payload = stripped[len(_SETUP_RESULT_PREFIX) :]
            try:
                candidate = json.loads(raw_payload)
            except ValueError as exc:
                raise CswapError(f"Malformed cswap setup_session output: {exc}") from exc
            if isinstance(candidate, dict):
                parsed = candidate
                break

    if parsed is None or not isinstance(parsed.get("session_dir"), str):
        raise CswapError(f"cswap setup_session returned no session_dir for slot {slot.number}")

    session_dir = Path(parsed["session_dir"]).expanduser()
    if not session_dir.is_dir():
        raise CswapError(
            f"Prepared cswap session dir for slot {slot.number} does not exist: {session_dir}"
        )
    return PreparedCswapProfile(
        slot=slot,
        config_dir=session_dir,
        is_default_profile=False,
    )


async def prepare_slot_config_dir_async(
    slot: CswapAccountSlot,
    inventory: CswapInventory,
    *,
    default_config_dir: Path | None = None,
    cswap_bin: str | None = None,
    timeout_s: float = 30.0,
    require_default_profile: bool = False,
) -> PreparedCswapProfile:
    """Async wrapper around :func:`prepare_slot_config_dir`.

    :param slot: Target account slot.
    :param inventory: Inventory from which *slot* was selected.
    :param default_config_dir: Optional override for default Claude config dir.
    :param cswap_bin: Optional explicit path to ``cswap``.
    :param timeout_s: Subprocess timeout in seconds.
    :param require_default_profile: Keep a default-profile session on the
        default config dir so identity verification catches global switches.
    :returns: Prepared :class:`PreparedCswapProfile`.
    """
    return await asyncio.to_thread(
        prepare_slot_config_dir,
        slot,
        inventory,
        default_config_dir=default_config_dir,
        cswap_bin=cswap_bin,
        timeout_s=timeout_s,
        require_default_profile=require_default_profile,
    )


def parse_profile_label(labels: Mapping[str, str] | None) -> str | None:
    """Parse ``omnigent.claude_profile`` from session labels.

    :param labels: Session label mapping, or ``None``.
    :returns: Lowercased profile string (e.g. ``"default"`` / ``"isolated"``),
        or ``None`` if absent.
    """
    if not labels:
        return None
    raw = labels.get(CLAUDE_PROFILE_LABEL_KEY)
    if not isinstance(raw, str) or not raw.strip():
        return None
    return raw.strip().lower()


def is_profile_invalidated_label(labels: Mapping[str, str] | None) -> bool:
    """Return whether ``omnigent.claude_profile_invalidated`` marks the session invalidated."""
    if not labels:
        return False
    raw = labels.get(CLAUDE_PROFILE_INVALIDATED_LABEL_KEY)
    return isinstance(raw, str) and raw.strip().lower() in _TRUTHY_VALUES


def parse_rotated_external_session_id(labels: Mapping[str, str] | None) -> str | None:
    """Parse ``omnigent.claude_account_external_session_id`` from session labels.

    When a session rotates accounts, the server's write-once ``external_session_id``
    column cannot be overwritten, so the freshly minted Claude UUID is stored on
    this label and preferred on subsequent resumes.
    """
    if not labels:
        return None
    raw = labels.get(CLAUDE_ACCOUNT_EXTERNAL_SESSION_ID_LABEL_KEY)
    if not isinstance(raw, str) or not raw.strip():
        return None
    return raw.strip()


def parse_slot_label(labels: Mapping[str, str] | None) -> int | None:
    """Parse ``omnigent.claude_account_slot`` from session labels.

    :param labels: Session label mapping, or ``None``.
    :returns: Positive integer slot number, or ``None`` if absent/invalid.
    """
    if not labels:
        return None
    raw = labels.get(CLAUDE_ACCOUNT_SLOT_LABEL_KEY)
    if not isinstance(raw, str) or not raw.strip().isdigit():
        return None
    slot = int(raw.strip())
    return slot if slot > 0 else None


def parse_pinned_account_identity(
    labels: Mapping[str, str] | None,
) -> tuple[str | None, str | None]:
    """Parse ``(email, organization_uuid)`` from persisted session labels.

    :param labels: Session label mapping, or ``None``.
    :returns: Tuple of ``(email, organization_uuid)``, each ``None`` if absent.
    """
    if not labels:
        return None, None
    raw_email = labels.get(CLAUDE_ACCOUNT_EMAIL_LABEL_KEY)
    raw_org = labels.get(CLAUDE_ACCOUNT_ORG_LABEL_KEY)
    email = raw_email.strip() if isinstance(raw_email, str) and raw_email.strip() else None
    org = raw_org.strip() if isinstance(raw_org, str) and raw_org.strip() else None
    return email, org


def _resolve_config_json_path(
    config_dir: Path,
    *,
    is_default_profile: bool = False,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Resolve the ``.claude.json`` file holding ``oauthAccount`` for *config_dir*.

    When *is_default_profile* is ``True`` and ``CLAUDE_CONFIG_DIR`` is unset,
    Claude stores ``.claude.json`` in ``$HOME`` rather than inside ``~/.claude``.
    """
    direct = config_dir / ".claude.json"
    if not is_default_profile or direct.exists():
        return direct
    source = os.environ if env is None else env
    configured = (source.get("CLAUDE_CONFIG_DIR") or "").strip()
    if not configured and config_dir.expanduser() == (Path.home() / ".claude"):
        from omnigent.harnesses.claude_native.bridge import claude_global_config_path

        return claude_global_config_path(env=source)
    return direct


def read_config_dir_account_identity(
    config_dir: Path,
    *,
    is_default_profile: bool = False,
) -> tuple[str | None, str | None]:
    """Read ``(email, organization_uuid)`` from *config_dir*'s ``.claude.json``.

    :param config_dir: Claude Code ``CLAUDE_CONFIG_DIR`` path.
    :param is_default_profile: Whether *config_dir* is the default profile.
    :returns: Tuple of ``(emailAddress, organizationUuid)``, each ``None`` if
        absent or unreadable.
    """
    claude_json = _resolve_config_json_path(config_dir, is_default_profile=is_default_profile)
    try:
        raw = claude_json.read_text(encoding="utf-8")
        data = json.loads(raw)
    except (OSError, ValueError):
        return None, None
    if not isinstance(data, dict):
        return None, None
    oauth = data.get("oauthAccount")
    if not isinstance(oauth, dict):
        return None, None
    raw_email = oauth.get("emailAddress")
    raw_org = oauth.get("organizationUuid")
    email = raw_email.strip() if isinstance(raw_email, str) and raw_email.strip() else None
    org = raw_org.strip() if isinstance(raw_org, str) and raw_org.strip() else None
    return email, org


def read_config_dir_account_email(
    config_dir: Path,
    *,
    is_default_profile: bool = False,
) -> str | None:
    """Read the OAuth account email configured inside *config_dir* (``.claude.json``).

    :param config_dir: Claude Code ``CLAUDE_CONFIG_DIR`` path.
    :param is_default_profile: Whether *config_dir* is the default profile.
    :returns: Non-empty ``oauthAccount.emailAddress`` string, or ``None`` if
        absent or unreadable.
    """
    email, _ = read_config_dir_account_identity(config_dir, is_default_profile=is_default_profile)
    return email


def verify_config_dir_account_email(
    config_dir: Path,
    expected_email: str | None,
    *,
    expected_org: str | None = None,
    session_id: str | None = None,
    is_default_profile: bool = False,
) -> str | None:
    """Verify that *config_dir*'s ``.claude.json`` matches the expected identity.

    Raises :class:`CswapError` when the actual ``oauthAccount.emailAddress`` or
    ``oauthAccount.organizationUuid`` differs from the expected pin.

    :param config_dir: Prepared ``CLAUDE_CONFIG_DIR`` for the Claude process.
    :param expected_email: Account email expected from the pin or cswap slot; ``None``
        skips the email check (an inventory entry without an email).
    :param expected_org: Optional organization UUID expected from the pin or slot.
    :param session_id: Optional Omnigent session ID for error context.
    :param is_default_profile: Whether *config_dir* is the default profile.
    :returns: Actual email read from *config_dir*, or ``None`` if not present.
    :raises CswapPinnedAccountError: When the profile holds another account's email or org.
    :raises CswapError: When the profile's identity cannot be read.
    """
    claude_json = _resolve_config_json_path(config_dir, is_default_profile=is_default_profile)
    actual_email, actual_org = read_config_dir_account_identity(
        config_dir, is_default_profile=is_default_profile
    )
    norm_expected_email = (expected_email or "").strip()
    if norm_expected_email:
        if not actual_email:
            raise CswapError(
                f"Claude account email could not be confirmed at startup for session "
                f"{session_id or '?'}: expected {norm_expected_email}, but "
                f"{claude_json} is missing, malformed, or has no "
                f"oauthAccount.emailAddress"
            )
        if actual_email.lower() != norm_expected_email.lower():
            raise CswapPinnedAccountError(
                f"Claude account email mismatch at startup for session {session_id or '?'}: "
                f"expected {expected_email}, but {claude_json} has {actual_email}"
            )
    norm_expected_org = (expected_org or "").strip()
    if norm_expected_org:
        if not actual_org:
            raise CswapError(
                f"Claude account organization could not be confirmed at startup for session "
                f"{session_id or '?'}: expected {norm_expected_org}, but "
                f"{claude_json} is missing, malformed, or has no "
                f"oauthAccount.organizationUuid"
            )
        if actual_org != norm_expected_org:
            raise CswapPinnedAccountError(
                f"Claude account organization mismatch at startup for session "
                f"{session_id or '?'}: expected {norm_expected_org}, "
                f"but {claude_json} has {actual_org}"
            )
    return actual_email


def find_account_slot(
    inventory: CswapInventory,
    selector: int | str,
) -> CswapAccountSlot | None:
    """Look up an account slot by slot number or account email.

    :param inventory: Current cswap inventory.
    :param selector: Slot number (``2``, or ``"2"``) or account email
        (case-insensitive), e.g. ``"alice@example.com"``.
    :returns: Matching slot, or ``None`` when nothing matches.
    """
    if isinstance(selector, int):
        return inventory.slot_by_number(selector)
    if re.fullmatch(r"[0-9]+", selector):
        return inventory.slot_by_number(int(selector))
    wanted = selector.lower()
    return next(
        (slot for slot in inventory.accounts if (slot.email or "").strip().lower() == wanted),
        None,
    )


def parse_bool_flag(value: object) -> bool:
    """Strictly parse a JSON boolean request flag (only ``True`` is truthy)."""
    return value is True


def parse_account_selector(value: object) -> int | str:
    """Validate a client-supplied Claude account selector.

    Accepts a positive JSON integer, an ASCII-digit string (``"2"``, ``>= 1``) or an
    email (exactly one ``@``, non-blank sides, no whitespace). The raw string is matched
    without trimming. Booleans, floats (``2.0`` too), ``0``, negatives, non-ASCII digits
    and other strings are rejected.

    :param value: Raw ``claude_account`` value from the request.
    :returns: A slot number, or the email string.
    :raises ValueError: When the value is not a slot number or an email.
    """
    invalid = ValueError("claude_account must be a cswap slot number or an account email")
    if isinstance(value, bool):
        raise invalid
    if isinstance(value, int):
        if value <= 0:
            raise invalid
        return value
    if not isinstance(value, str):
        raise invalid
    if re.fullmatch(r"[0-9]+", value):
        if int(value) <= 0:
            raise invalid
        return int(value)
    if not re.fullmatch(r"[^@\s]+@[^@\s]+", value):
        raise invalid
    return value


def same_account(left: CswapAccountSlot | None, right: CswapAccountSlot | None) -> bool:
    """Return whether two slots are the same account: by email when both have one, else by slot."""
    if left is None or right is None:
        return False
    if left.email and right.email:
        return left.email.strip().lower() == right.email.strip().lower()
    return left.email is None and right.email is None and left.number == right.number


def resolve_account_identity(
    inventory: CswapInventory,
    *,
    slot: int | None,
    email: str | None,
    slot_must_be_emailless: bool = False,
) -> CswapAccountSlot:
    """Resolve a requested account identity (email when known, else slot) to its current slot.

    :param inventory: Current cswap inventory.
    :param slot: Requested slot number; secondary to ``email``.
    :param email: Requested account email; wins over ``slot`` when present.
    :param slot_must_be_emailless: Re-checking a queued slot-only request: the slot
        had no email when requested, so one appearing now means it was reassigned.
    :returns: The slot currently holding the requested account.
    :raises CswapPinnedAccountError: When the account is no longer in the inventory
        or its slot now holds a different account.
    """
    if email:
        target = find_account_slot(inventory, email)
        if target is None:
            raise CswapPinnedAccountError(
                f"Claude account {email} is no longer in the cswap inventory."
            )
        return target
    target = inventory.slot_by_number(slot) if slot is not None else None
    if target is None:
        raise CswapPinnedAccountError(f"cswap slot #{slot} is no longer in the inventory.")
    if slot_must_be_emailless and target.email is not None:
        raise CswapPinnedAccountError(
            f"cswap slot #{slot} now holds {target.email}, a different account than requested."
        )
    return target


def account_to_wire(slot: CswapAccountSlot) -> dict[str, object]:
    """Serialize a slot for API clients, without any credential material.

    :param slot: Account slot from the cswap inventory.
    :returns: Dict with ``slot``, ``email``, ``organization``, ``plan``,
        ``usable``, ``usage_status``, ``five_hour_pct`` and ``seven_day_pct``.
    """
    return {
        "slot": slot.number,
        "email": slot.email,
        "organization": slot.organization_uuid,
        "plan": slot.plan,
        "usable": slot.is_usable(),
        "usage_status": slot.usage_status,
        "five_hour_pct": slot.five_hour_pct,
        "seven_day_pct": slot.seven_day_pct,
    }


def build_account_labels(
    slot: CswapAccountSlot,
    *,
    rotated: bool = False,
    actual_email: str | None = None,
    actual_org: str | None = None,
    is_default_profile: bool | None = None,
    rotated_external_session_id: str | None = None,
) -> dict[str, str]:
    """Build session labels identifying the pinned Claude account.

    :param slot: Pinned cswap slot.
    :param rotated: When ``True``, stamps ``omnigent.claude_account_rotated_at``.
    :param actual_email: Actual OAuth email read from the prepared config dir;
        takes precedence over ``slot.email`` when provided.
    :param actual_org: Actual OAuth organization UUID; takes precedence over
        ``slot.organization_uuid`` when provided.
    :param is_default_profile: When provided, stamps ``omnigent.claude_profile``
        to ``"default"`` or ``"isolated"``.
    :param rotated_external_session_id: Fresh Claude session UUID minted for an
        account rotation, stored as a mutable label because ``external_session_id``
        on the conversation row is write-once.
    :returns: Dict of label keys and string values safe to PATCH onto a session.
    """
    effective_email = (actual_email or "").strip() or slot.email
    effective_org = (actual_org or "").strip() or slot.organization_uuid
    labels: dict[str, str] = {CLAUDE_ACCOUNT_SLOT_LABEL_KEY: str(slot.number)}
    if effective_email:
        labels[CLAUDE_ACCOUNT_EMAIL_LABEL_KEY] = effective_email
    if effective_org:
        labels[CLAUDE_ACCOUNT_ORG_LABEL_KEY] = effective_org
    if is_default_profile is not None:
        labels[CLAUDE_PROFILE_LABEL_KEY] = (
            CLAUDE_PROFILE_DEFAULT_VALUE if is_default_profile else CLAUDE_PROFILE_ISOLATED_VALUE
        )
    if rotated:
        labels[CLAUDE_ACCOUNT_ROTATED_AT_LABEL_KEY] = datetime.now(UTC).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
    if rotated_external_session_id and rotated_external_session_id.strip():
        labels[CLAUDE_ACCOUNT_EXTERNAL_SESSION_ID_LABEL_KEY] = rotated_external_session_id.strip()
    return labels


def check_global_switch_allowed(
    target_slot: CswapAccountSlot,
    inventory: CswapInventory,
    live_default_sessions: Sequence[DefaultProfileSession],
    *,
    force: bool = False,
) -> tuple[DefaultProfileSession, ...]:
    """Check whether switching the global cswap login to *target_slot* is safe.

    Switching away from the active login rewrites the shared default profile
    directory beneath any live sessions bound to ``omnigent.claude_profile=default``.
    Unless *force* is ``True``, raises :class:`CswapSwitchBlockedError` listing
    the live sessions; when *force* is ``True``, returns the affected sessions so
    the caller can flag them to fail closed on their next resume.

    :param target_slot: Destination cswap slot.
    :param inventory: Current cswap inventory.
    :param live_default_sessions: Live sessions currently running on the default profile.
    :param force: When ``True``, allow switching and return affected sessions to flag.
    :returns: Affected default-profile sessions (empty when already active or none live).
    :raises CswapSwitchBlockedError: When live default-profile sessions block the switch.
    """
    already_active = target_slot.active or (
        inventory.active_account_number is not None
        and inventory.active_account_number == target_slot.number
    )
    if already_active:
        return ()

    affected = tuple(
        sess
        for sess in live_default_sessions
        if sess.slot_number is None or sess.slot_number != target_slot.number
    )
    if affected and not force:
        described = ", ".join(
            f"{sess.session_id} ({sess.email or f'slot #{sess.slot_number}'})"
            if (sess.email or sess.slot_number is not None)
            else sess.session_id
            for sess in affected
        )
        raise CswapSwitchBlockedError(
            f"Cannot switch global Claude login to slot #{target_slot.number} "
            f"({target_slot.display_name}): live session(s) running on the default "
            f"profile: {described}. Stop those sessions first or pass force=True "
            f"(forced sessions will be flagged and refuse to resume).",
            blocking_sessions=tuple(sess.session_id for sess in affected),
        )
    return affected


def run_cswap_switch(
    target_slot: CswapAccountSlot,
    *,
    cswap_bin: str | None = None,
    timeout_s: float = 30.0,
) -> None:
    """Execute ``cswap switch <slot>`` to change the global live Claude login.

    :param target_slot: Destination cswap slot.
    :param cswap_bin: Optional explicit path to ``cswap`` executable.
    :param timeout_s: Subprocess timeout in seconds.
    :raises CswapError: If ``cswap`` is missing or exits non-zero.
    """
    binary = resolve_cswap_binary(cswap_bin)
    if binary is None:
        raise CswapError("cswap executable was not found on PATH")
    try:
        proc = subprocess.run(
            [binary, "switch", str(target_slot.number)],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise CswapError(f"cswap switch {target_slot.number} failed: {exc}") from exc
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()[:400]
        raise CswapError(
            f"cswap switch {target_slot.number} exited with code {proc.returncode}: {detail}"
        )


async def switch_global_cswap_slot_async(
    target: int | str,
    *,
    live_default_sessions: Sequence[DefaultProfileSession],
    flag_session: Callable[[DefaultProfileSession], Awaitable[None]] | None = None,
    force: bool = False,
    inventory: CswapInventory | None = None,
    cswap_bin: str | None = None,
    timeout_s: float = 30.0,
    run_switch: Callable[[CswapAccountSlot], Awaitable[None]] | None = None,
) -> GlobalSwitchResult:
    """Switch the global cswap active slot after guarding live default-profile sessions.

    Refuses with :class:`CswapSwitchBlockedError` if any live session is using
    the default profile unless *force* is ``True``. On *force*, flags every
    affected session via *flag_session* BEFORE mutating the global login so a
    flagging failure aborts fail-closed.

    :param target: Destination slot number or account email.
    :param live_default_sessions: Live sessions currently using the default profile.
    :param flag_session: Async callback that marks an affected session invalidated.
    :param force: When ``True``, flag live default-profile sessions and switch anyway.
    :param inventory: Optional pre-loaded cswap inventory (tests).
    :param cswap_bin: Optional explicit path to ``cswap`` executable.
    :param timeout_s: Subprocess timeout in seconds.
    :param run_switch: Optional async override for running ``cswap switch`` (tests).
    :returns: :class:`GlobalSwitchResult`.
    :raises CswapSwitchBlockedError: When blocked by live default-profile sessions.
    :raises CswapError: If inventory is unavailable, target is invalid/unusable,
        flagging fails, or ``cswap switch`` fails.
    """
    inv = (
        inventory
        if inventory is not None
        else await load_cswap_inventory_async(cswap_bin=cswap_bin)
    )
    if inv is None:
        raise CswapError("Cannot switch global Claude login: cswap inventory is unavailable.")

    target_slot = find_account_slot(inv, target)
    if target_slot is None:
        raise CswapError(
            f"Cannot switch global Claude login: account {target!r} not found in cswap inventory."
        )
    if not target_slot.is_usable():
        raise CswapError(
            f"Cannot switch global Claude login: slot #{target_slot.number} "
            f"({target_slot.display_name}) is unavailable "
            f"(status={target_slot.usage_status or 'unusable'})."
        )

    affected = check_global_switch_allowed(target_slot, inv, live_default_sessions, force=force)
    if affected:
        if flag_session is None:
            raise CswapError(
                "Cannot force global Claude switch without a session flagger to invalidate "
                "affected default-profile sessions."
            )
        for sess in affected:
            await flag_session(sess)

    already_active = target_slot.active or (
        inv.active_account_number is not None and inv.active_account_number == target_slot.number
    )
    if not already_active:
        if run_switch is not None:
            await run_switch(target_slot)
        else:
            await asyncio.to_thread(
                run_cswap_switch, target_slot, cswap_bin=cswap_bin, timeout_s=timeout_s
            )

    return GlobalSwitchResult(
        slot=target_slot,
        switched=not already_active,
        flagged_sessions=tuple(sess.session_id for sess in affected),
    )


def format_rotation_note(
    *,
    from_slot: CswapAccountSlot | None,
    to_slot: CswapAccountSlot,
    reason: str,
) -> str:
    """Format a concise human-readable summary of an account rotation.

    :param from_slot: Outgoing account slot, if known.
    :param to_slot: Incoming account slot.
    :param reason: Short trigger description, e.g. ``"usage threshold"`` or
        ``"manual request"``.
    :returns: Human-readable status sentence.
    """
    if from_slot is not None and from_slot.number != to_slot.number:
        return (
            f"Switched Claude account from #{from_slot.number} ({from_slot.display_name}) "
            f"to #{to_slot.number} ({to_slot.display_name}) ({reason}; fresh session transcript)."
        )
    return (
        f"Switched Claude account to #{to_slot.number} ({to_slot.display_name}) "
        f"({reason}; fresh session transcript)."
    )
