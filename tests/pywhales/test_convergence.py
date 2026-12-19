import json
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Deadline,
    Failure,
    StackTarget,
    Success,
    capture_service,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import capture_global, global_service


def test_matching_template_converges_via_fake_cli(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(tmp_path, [service()], [task()])
    target = capture(fake_cli, policy)
    assert isinstance(
        wait(target, policy=policy, timeout=2, poll_interval=0.01), Success
    )
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls == [
        ["service", "inspect", "service-a"],
        ["service", "inspect", "service-a"],
        ["service", "ps", "--quiet", "--no-trunc", "service-a"],
        ["inspect", "--type", "task", "task-a"],
        ["service", "inspect", "service-a"],
    ]


@pytest.mark.parametrize("mutation", ["stale", "missing", "duplicate", "history"])
def test_insufficient_current_task_evidence_never_succeeds(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, mutation: str
) -> None:
    current = task()
    tasks = [current]
    if mutation == "stale":
        current["Spec"]["ContainerSpec"]["Mounts"][0]["Future"]["A"] = 9
    elif mutation == "missing":
        del current["Spec"]
    elif mutation == "duplicate":
        tasks.append(task("task-b"))
    else:
        current["DesiredState"] = "shutdown"
    store(tmp_path, [service()], tasks)
    result = wait(
        capture(fake_cli, policy), policy=policy, timeout=0.2, poll_interval=1
    )
    assert isinstance(result, Deadline)


@pytest.mark.parametrize(
    "state,expected",
    [
        ("paused", "update_failed"),
        ("rollback_started", "update_failed"),
        ("rollback_paused", "update_failed"),
        ("rollback_completed", "update_failed"),
        ("failed", "update_failed"),
        ("mystery", "malformed"),
    ],
)
def test_failed_update_states_are_terminal(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    state: str,
    expected: str,
) -> None:
    snapshot = service()
    snapshot["UpdateStatus"] = {"State": state}
    store(tmp_path, [snapshot], [task()])
    result = wait(
        capture(fake_cli, policy), policy=policy, timeout=2, poll_interval=0.01
    )
    assert (
        isinstance(result, Failure)
        and result.reason == expected
        and result.state == (None if state == "mystery" else state)
    )


@pytest.mark.parametrize("state", [None, "completed", "updating"])
def test_update_progress_state(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, state: str | None
) -> None:
    snapshot = service()
    if state is not None:
        snapshot["UpdateStatus"] = {"State": state}
    store(tmp_path, [snapshot], [task()])
    result = wait(
        capture(fake_cli, policy),
        policy=policy,
        timeout=0.4 if state == "updating" else 3,
        poll_interval=1,
    )
    assert isinstance(result, Deadline if state == "updating" else Success)


@pytest.mark.parametrize(
    "mode",
    [
        {"Global": {}},
        {"ReplicatedJob": {"MaxConcurrent": 0}},
        {"GlobalJob": {}},
        {},
        {"Replicated": {}},
        {"Replicated": {"Replicas": -1}},
    ],
)
def test_unsupported_modes_fail_closed(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mode: dict[str, Any],
) -> None:
    snapshot = service()
    snapshot["Spec"]["Mode"] = mode
    store(tmp_path, [snapshot], [])
    result = capture_service(fake_cli, "service-a", policy=policy, timeout=2)
    assert isinstance(result, Failure) and result.reason == "unsupported"


def test_zero_and_fixed_stack_membership(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(
        tmp_path,
        [service(replicas=0), service("service-b")],
        [task(service_id="service-b")],
    )
    target = StackTarget(
        services=(capture(fake_cli, policy), capture(fake_cli, policy, "service-b"))
    )
    assert isinstance(
        wait(target, policy=policy, timeout=2, poll_interval=0.01), Success
    )


def test_stack_rejects_mutable_membership(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(tmp_path, [global_service()], [])
    members: Any = [capture_global(fake_cli, policy)]
    with pytest.raises(ValueError):
        StackTarget(services=members)
