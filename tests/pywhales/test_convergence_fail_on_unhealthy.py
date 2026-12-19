from dataclasses import FrozenInstanceError, fields, replace
from pathlib import Path
from typing import Any, NotRequired, TypedDict

import pytest

from pywhales import DockerClient
from pywhales._observation import ObservationState
from pywhales.convergence import (
    ComposeTarget,
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    Outcome,
    Success,
    capture_compose,
    capture_containers,
    wait,
)
from pywhales.exceptions import ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    A,
    container,
    snapshot,
    store_compose,
    store_standalone,
)


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("confirming", [False, True])
def test_fail_on_unhealthy_on_first_or_confirming_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    confirming: bool,
) -> None:
    ready = container(A, health="healthy")
    unhealthy = container(A, health="unhealthy")
    stages = [ready, ready, unhealthy] if confirming else [ready, unhealthy]
    if kind == "compose":
        store_compose(tmp_path, *(snapshot(stage) for stage in stages))
        target = capture_compose(
            fake_cli, ("web",), fail_on_unhealthy=True, policy=policy, timeout=5
        )
    else:
        store_standalone(tmp_path, {A: [[stage] for stage in stages]})
        target = capture_containers(
            fake_cli, (A,), fail_on_unhealthy=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_unhealthy is True
    attribute = next(
        field.name for field in fields(target) if field.name == "fail_on_unhealthy"
    )
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, False)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="unhealthy")
    assert isinstance(result, Failure) and result.cause is None
    assert result.service_id is None and result.state is None


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("invalid", [0, 1, None, "true", [], 1.0])
def test_fail_on_unhealthy_rejects_non_bool_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    invalid: object,
) -> None:
    value: Any = invalid
    with pytest.raises(ValueError):
        if kind == "compose":
            capture_compose(
                fake_cli, ("web",), fail_on_unhealthy=value, policy=policy, timeout=5
            )
        else:
            capture_containers(
                fake_cli, (A,), fail_on_unhealthy=value, policy=policy, timeout=5
            )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize(
    "case,enabled,expected",
    [
        ("default", False, Deadline(DeadlineDetail(1, unhealthy_containers=1))),
        ("starting", True, Deadline(DeadlineDetail(1, unhealthy_containers=1))),
        (
            "created",
            True,
            Deadline(
                DeadlineDetail(1, non_running_containers=1, unhealthy_containers=1)
            ),
        ),
        (
            "paused",
            True,
            Deadline(DeadlineDetail(1, paused_containers=1, unhealthy_containers=1)),
        ),
        (
            "restarting",
            True,
            Deadline(
                DeadlineDetail(1, restarting_containers=1, unhealthy_containers=1)
            ),
        ),
        (
            "over_budget",
            True,
            Deadline(
                DeadlineDetail(
                    1, unhealthy_containers=1, restart_budget_exceeded_containers=1
                )
            ),
        ),
        ("missing_unconfigured", False, Success()),
        ("missing_unconfigured", True, Success()),
        (
            "missing_configured",
            True,
            Deadline(DeadlineDetail(1, unhealthy_containers=1)),
        ),
        ("completion", True, Success()),
    ],
)
def test_unhealthy_policy_eligibility_and_defaults(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    case: str,
    enabled: bool,
    expected: Outcome,
) -> None:
    import pywhales.convergence._groups as groups_module

    member = container(
        A,
        status="created"
        if case == "created"
        else "exited"
        if case == "completion"
        else "running",
        health=None
        if case.startswith("missing_")
        else "starting"
        if case == "starting"
        else "unhealthy",
        restarting=case == "restarting",
        paused=case == "paused",
        restarts=2 if case == "over_budget" else 0,
    )
    if case == "missing_configured":
        member["Config"]["Healthcheck"] = {"Test": ["CMD", "check"]}

    class Options(TypedDict):
        max_restarts: int
        policy: InspectionPolicy
        timeout: float
        fail_on_unhealthy: NotRequired[bool]

    options: Options = {"max_restarts": 1, "policy": policy, "timeout": 5}
    if case != "default":
        options["fail_on_unhealthy"] = enabled
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli,
            ("web",),
            completion_services=("web",) if case == "completion" else (),
            **options,
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli, (A,), completion=(A,) if case == "completion" else (), **options
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_unhealthy is enabled
    invalid: Any = 1
    with pytest.raises(ValueError):
        replace(target, fail_on_unhealthy=invalid)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == expected
