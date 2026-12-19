from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales._observation import ObservationState
from pywhales.convergence import (
    ComposeTarget,
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Failure,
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
    B,
    container,
    snapshot,
    store_compose,
    store_standalone,
)


@pytest.mark.parametrize("kind", ["compose", "standalone"])
def test_restart_budget_policy_defaults_false_and_validates_hand_built_targets(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    member = container(A, restarts=0)
    config = fake_cli.client_config
    invalid: Any = 1
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli, ("web",), max_restarts=1, policy=policy, timeout=5
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli, (A,), max_restarts=1, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_restart_budget is False
    assert replace(target, fail_on_restart_budget=True).fail_on_restart_budget is True
    with pytest.raises(ValueError):
        replace(target, fail_on_restart_budget=invalid)
    with pytest.raises(ValueError):
        replace(target, fail_on_restart_budget=True, max_restarts=None)
    with pytest.raises(ValueError):
        if isinstance(target, ComposeTarget):
            ComposeTarget(
                client_config=config,
                services=target.services,
                fail_on_restart_budget=True,
            )
        else:
            ContainerTarget(
                client_config=config,
                container_ids=target.container_ids,
                fail_on_restart_budget=True,
            )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("status", ["running", "exited"])
def test_restart_budget_blocker_is_unchanged_without_the_failure_flag(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    status: str,
) -> None:
    import pywhales.convergence._groups as groups_module

    member = container(A, status=status, restarts=2)
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli,
            ("web",),
            max_restarts=1,
            fail_on_exit=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli, (A,), max_restarts=1, fail_on_exit=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(
            1,
            non_running_containers=int(status == "exited"),
            restart_budget_exceeded_containers=1,
        )
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
def test_restart_budget_failure_ignores_completion_members(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    long_running = container(A, restarts=0)
    job = container(B, service="job", status="exited", restarts=99)
    if kind == "compose":
        store_compose(tmp_path, snapshot(long_running, job))
        target = capture_compose(
            fake_cli,
            ("web", "job"),
            completion_services=("job",),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[long_running]], B: [[job]]})
        target = capture_containers(
            fake_cli,
            (A, B),
            completion=(B,),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Success()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("other", ["completion", "malformed", "exited", "unhealthy"])
def test_restart_budget_failure_precedence_across_members(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    other: str,
) -> None:
    ready_first = container(A, restarts=0)
    ready_second = container(B, service="job", restarts=0)
    first = container(A, restarts=2)
    second = container(B, service="job", restarts=0)
    if other == "completion":
        second["State"]["Status"] = "exited"
        second["State"]["ExitCode"] = 3
    elif other == "malformed":
        second["RestartCount"] = "bad"
    elif other == "exited":
        second["State"]["Status"] = "exited"
    else:
        second["State"]["Health"] = {"Status": "unhealthy"}
    if kind == "compose":
        store_compose(
            tmp_path, snapshot(ready_first, ready_second), snapshot(first, second)
        )
        target = capture_compose(
            fake_cli,
            ("web", "job"),
            completion_services=("job",) if other == "completion" else (),
            max_restarts=1,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            fail_on_restart_budget=True,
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
            completion=(B,) if other == "completion" else (),
            max_restarts=1,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    expected = {
        "completion": "completion_failed",
        "malformed": "malformed",
        "exited": "restart_budget_exceeded",
        "unhealthy": "restart_budget_exceeded",
    }
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert isinstance(result, Failure)
    assert result.reason == expected[other] and result.cause is None
