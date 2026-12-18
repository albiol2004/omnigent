"""Host admission thresholds and overrides."""

from __future__ import annotations

import pytest

from omnigent.host.admission import admission_limits, admission_refusal


@pytest.mark.parametrize(
    ("active", "load", "expect_refusal"),
    [(1, 3.0, False), (4, 3.0, True), (1, 17.0, True), (1, 16.0, False)],
)
def test_admission_refuses_at_the_runner_limit_or_under_overload(
    active: int, load: float, expect_refusal: bool
) -> None:
    # Bug: launches were admitted past the runner limit or the load ceiling.
    limits = admission_limits({}, cores=8)  # 8 cores: 4 runners, load > 16 refused
    assert limits is not None
    assert (limits.max_runners, limits.max_load) == (4, 16.0)
    assert (admission_refusal(active, limits, load_1m=load) is not None) is expect_refusal


def test_admission_defaults_and_overrides() -> None:
    one_core = admission_limits({}, cores=1)
    assert one_core is not None
    assert one_core.max_runners == 2
    seven = admission_limits({"OMNIGENT_HOST_MAX_RUNNERS": "7"}, cores=8)
    assert seven is not None
    assert seven.max_runners == 7
    loose = admission_limits({"OMNIGENT_HOST_MAX_LOAD_FACTOR": "4"}, cores=8)
    assert loose is not None
    assert loose.max_load == 32.0
    assert admission_limits({"OMNIGENT_HOST_ADMISSION": "0"}, cores=8) is None
    assert admission_refusal(99, None, load_1m=999.0) is None


def test_admission_ignores_unparseable_overrides_and_unknown_load() -> None:
    limits = admission_limits({"OMNIGENT_HOST_MAX_RUNNERS": "many"}, cores=8)
    assert limits is not None
    assert limits.max_runners == 4
    assert admission_refusal(1, limits, load_1m=None) is None
