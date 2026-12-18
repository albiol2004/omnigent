"""Host admission thresholds and overrides."""

from __future__ import annotations

import pytest

from omnigent.host.admission import admission_limits, admission_refusal


@pytest.mark.parametrize(
    ("load", "expect_refusal"),
    [(3.0, False), (16.0, False), (17.0, True)],
)
def test_admission_refuses_only_above_the_load_ceiling(load: float, expect_refusal: bool) -> None:
    # Bug: launches were admitted while the host was overloaded.
    limits = admission_limits({}, cores=8)  # 8 cores: load > 16 refused
    assert limits is not None
    assert limits.max_load == 16.0
    assert (admission_refusal(limits, load_1m=load) is not None) is expect_refusal


def test_admission_overrides_and_off_switch() -> None:
    loose = admission_limits({"OMNIGENT_HOST_MAX_LOAD_FACTOR": "4"}, cores=8)
    assert loose is not None
    assert loose.max_load == 32.0
    assert admission_limits({"OMNIGENT_HOST_ADMISSION": "0"}, cores=8) is None
    assert admission_refusal(None, load_1m=999.0) is None


def test_admission_ignores_unparseable_factor_and_unreadable_load() -> None:
    # Bug: NaN/inf/0 factors produced a zero or infinite ceiling (refuse or admit everything).
    for bad in ("lots", "nan", "NaN", "inf", "-inf", "0", "-2"):
        limits = admission_limits({"OMNIGENT_HOST_MAX_LOAD_FACTOR": bad}, cores=8)
        assert limits is not None
        assert limits.max_load == 16.0, bad
    assert admission_refusal(limits, load_1m=None) is None
