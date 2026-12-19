from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    ComposeTarget,
    ContainerTarget,
    Failure,
    capture_compose,
    capture_containers,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import calls_of, inspection
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    A,
    B,
    C,
    container,
    snapshot,
    store_compose,
    store_standalone,
)


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize(
    "case", ["blocker", "completion", "malformed", "exited", "superseded"]
)
def test_unhealthy_failure_precedence_across_members(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    case: str,
) -> None:
    first = container(A, health="unhealthy", restarts=0)
    second = container(B, service="job", restarts=0)
    ready_first, ready_second = (
        container(A, restarts=0),
        container(B, service="job", restarts=0),
    )
    if case == "completion":
        second["State"]["Status"] = "exited"
        second["State"]["ExitCode"] = 3
    elif case == "malformed":
        second["RestartCount"] = "bad"
    elif case == "exited":
        second["State"]["Status"] = "exited"
    elif case == "superseded":
        second["Id"] = C
    else:
        second["State"]["Status"] = "created"
    if kind == "compose":
        store_compose(
            tmp_path, snapshot(ready_first, ready_second), snapshot(first, second)
        )
        target = capture_compose(
            fake_cli,
            ("web", "job"),
            completion_services=("job",) if case == "completion" else (),
            max_restarts=0,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(
            tmp_path, {A: [[ready_first], [first]], B: [[ready_second], [second]]}
        )
        target = capture_containers(
            fake_cli,
            (A, B),
            completion=(B,) if case == "completion" else (),
            max_restarts=0,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    expected = {
        "blocker": "unhealthy",
        "completion": "completion_failed",
        "malformed": "malformed",
        "exited": "exited",
        "superseded": "superseded",
    }
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert isinstance(result, Failure)
    assert result.reason == expected[case] and result.cause is None


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("confirming", [False, True])
def test_fail_on_restart_budget_on_first_or_confirming_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    confirming: bool,
) -> None:
    ready = container(A, restarts=1)
    over = container(A, restarts=2)
    stages = [ready, ready, over] if confirming else [ready, over]
    if kind == "compose":
        store_compose(tmp_path, *(snapshot(stage) for stage in stages))
        target = capture_compose(
            fake_cli,
            ("web",),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[stage] for stage in stages]})
        target = capture_containers(
            fake_cli,
            (A,),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_restart_budget is True
    attribute = next(
        field.name for field in fields(target) if field.name == "fail_on_restart_budget"
    )
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, False)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="restart_budget_exceeded")
    assert isinstance(result, Failure) and result.cause is None
    assert result.service_id is None and result.state is None
    assert len([call for call in calls_of(tmp_path) if call == inspection(A)]) == len(
        stages
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("invalid", [0, 1, None, "true", [], 1.0])
def test_fail_on_restart_budget_rejects_non_bool_before_launch(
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
                fake_cli,
                ("web",),
                max_restarts=1,
                fail_on_restart_budget=value,
                policy=policy,
                timeout=5,
            )
        else:
            capture_containers(
                fake_cli,
                (A,),
                max_restarts=1,
                fail_on_restart_budget=value,
                policy=policy,
                timeout=5,
            )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize(
    "max_restarts,dry_run", [(None, False), (1, True), (None, True)]
)
def test_fail_on_restart_budget_needs_a_budget_and_a_live_client_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    max_restarts: int | None,
    dry_run: bool,
) -> None:
    fake_cli.client_config.compose_dry_run = dry_run
    with pytest.raises(ValueError):
        if kind == "compose":
            capture_compose(
                fake_cli,
                ("web",),
                max_restarts=max_restarts,
                fail_on_restart_budget=True,
                policy=policy,
                timeout=5,
            )
        else:
            capture_containers(
                fake_cli,
                (A,),
                max_restarts=max_restarts,
                fail_on_restart_budget=True,
                policy=policy,
                timeout=5,
            )
    assert not (tmp_path / "calls").exists()
