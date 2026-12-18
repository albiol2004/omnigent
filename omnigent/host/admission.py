"""Host admission control: refuse new runners while the host is overloaded.

A launch is refused while the 1-minute load average is above ``2 * cores``.

Environment overrides (read when a launch is checked):

* ``OMNIGENT_HOST_MAX_LOAD_FACTOR``: load limit as a multiple of the core count.
* ``OMNIGENT_HOST_ADMISSION=0``: turn the check off.

The machine readers (:func:`cpu_count`, :func:`load_average_1m`) are module
level so tests can replace them and never depend on real host load.
"""

from __future__ import annotations

import contextlib
import math
import os
from collections.abc import Mapping
from dataclasses import dataclass

from omnigent.process_logging import env_truthy

ADMISSION_ENV_VAR = "OMNIGENT_HOST_ADMISSION"
MAX_LOAD_FACTOR_ENV_VAR = "OMNIGENT_HOST_MAX_LOAD_FACTOR"

DEFAULT_LOAD_FACTOR = 2.0


@dataclass(frozen=True)
class AdmissionLimits:
    """Host admission thresholds.

    :param max_load: 1-minute load average above which launches are refused.
    """

    max_load: float


def cpu_count() -> int:
    """Number of CPU cores on this host (at least 1)."""
    return os.cpu_count() or 1


def load_average_1m() -> float | None:
    """The 1-minute load average (a non-blocking /proc read), or ``None`` if unreadable."""
    try:
        return os.getloadavg()[0]
    except (OSError, AttributeError):
        return None


def admission_limits(environ: Mapping[str, str], *, cores: int) -> AdmissionLimits | None:
    """Resolve admission limits, or ``None`` when admission control is off.

    :param environ: Environment to read the overrides from.
    :param cores: CPU core count the default scales with.
    """
    raw = environ.get(ADMISSION_ENV_VAR)
    if raw is not None and not env_truthy(raw):
        return None
    factor = DEFAULT_LOAD_FACTOR
    with contextlib.suppress(ValueError):
        parsed = float(environ.get(MAX_LOAD_FACTOR_ENV_VAR, factor))
        # A non-finite or non-positive factor would refuse (or admit) everything.
        if math.isfinite(parsed) and parsed > 0:
            factor = parsed
    return AdmissionLimits(max_load=factor * cores)


def admission_refusal(limits: AdmissionLimits | None, *, load_1m: float | None) -> str | None:
    """Explain why a new runner must be refused, or ``None`` to admit it.

    :param limits: Result of :func:`admission_limits`.
    :param load_1m: 1-minute load average; ``None`` when unavailable.
    """
    if limits is None or load_1m is None:
        return None
    if load_1m > limits.max_load:
        return (
            f"host load is too high (1-minute load {load_1m:.1f} > {limits.max_load:.1f}); "
            "retry shortly"
        )
    return None
