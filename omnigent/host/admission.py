"""Host admission control: refuse new runners while the host is full or overloaded.

Defaults: at most ``max(2, cores // 2)`` runners, and no launch while the
1-minute load average is above ``2 * cores``.

Environment overrides (read when a launch is checked):

* ``OMNIGENT_HOST_MAX_RUNNERS``: runner limit.
* ``OMNIGENT_HOST_MAX_LOAD_FACTOR``: load limit as a multiple of the core count.
* ``OMNIGENT_HOST_ADMISSION=0``: turn the check off.

The machine readers (:func:`cpu_count`, :func:`load_average_1m`) are module
level so tests can replace them and never depend on real host load.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Mapping
from dataclasses import dataclass

from omnigent.process_logging import env_truthy

ADMISSION_ENV_VAR = "OMNIGENT_HOST_ADMISSION"
MAX_RUNNERS_ENV_VAR = "OMNIGENT_HOST_MAX_RUNNERS"
MAX_LOAD_FACTOR_ENV_VAR = "OMNIGENT_HOST_MAX_LOAD_FACTOR"

DEFAULT_LOAD_FACTOR = 2.0


@dataclass(frozen=True)
class AdmissionLimits:
    """Host admission thresholds.

    :param max_runners: Most runners the host runs at once.
    :param max_load: 1-minute load average above which launches are refused.
    """

    max_runners: int
    max_load: float


def cpu_count() -> int:
    """Number of CPU cores on this host (at least 1)."""
    return os.cpu_count() or 1


def load_average_1m() -> float | None:
    """The 1-minute load average, or ``None`` where unsupported."""
    try:
        return os.getloadavg()[0]
    except (OSError, AttributeError):
        return None


def admission_limits(environ: Mapping[str, str], *, cores: int) -> AdmissionLimits | None:
    """Resolve admission limits, or ``None`` when admission control is off.

    :param environ: Environment to read the overrides from.
    :param cores: CPU core count the defaults scale with.
    """
    raw = environ.get(ADMISSION_ENV_VAR)
    if raw is not None and not env_truthy(raw):
        return None
    max_runners = max(2, cores // 2)
    factor = DEFAULT_LOAD_FACTOR
    with contextlib.suppress(ValueError):
        max_runners = max(1, int(environ.get(MAX_RUNNERS_ENV_VAR, max_runners)))
    with contextlib.suppress(ValueError):
        factor = max(0.0, float(environ.get(MAX_LOAD_FACTOR_ENV_VAR, factor)))
    return AdmissionLimits(max_runners=max_runners, max_load=factor * cores)


def admission_refusal(
    active_runners: int,
    limits: AdmissionLimits | None,
    *,
    load_1m: float | None,
) -> str | None:
    """Explain why a new runner must be refused, or ``None`` to admit it.

    :param active_runners: Runners this host currently runs.
    :param limits: Result of :func:`admission_limits`.
    :param load_1m: 1-minute load average; ``None`` when unavailable.
    """
    if limits is None:
        return None
    if active_runners >= limits.max_runners:
        return (
            f"host is at its runner limit ({active_runners}/{limits.max_runners}); "
            "retry once a session closes"
        )
    if load_1m is not None and load_1m > limits.max_load:
        return (
            f"host load is too high (1-minute load {load_1m:.1f} > {limits.max_load:.1f}); "
            "retry shortly"
        )
    return None
