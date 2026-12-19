import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import Failure, Outcome, Success, wait
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import (
    batched,
    launches,
    many_services,
    spec_changed,
    stack_of,
)

STAGES = [pytest.param(1, id="cycle"), pytest.param(2, id="final-recheck")]


SPEC_DRIFT = [
    pytest.param("Labels", {"team": "blue"}, id="labels"),
    pytest.param(
        "UpdateConfig", {"Parallelism": 2, "Order": "stop-first"}, id="update-config"
    ),
    pytest.param("EndpointSpec", {"Mode": "dnsrr"}, id="endpoint"),
    pytest.param("FutureField", {"Nested": [1, 3]}, id="unknown-field"),
]


def configured_service(identity: str = "service-a") -> dict[str, Any]:
    """Return a service whose Spec holds fields besides Mode and TaskTemplate."""
    snapshot = service(identity)
    snapshot["Spec"].update(
        Name=identity,
        Labels={"team": "red"},
        UpdateConfig={"Parallelism": 1, "Order": "stop-first"},
        EndpointSpec={"Mode": "vip"},
        FutureField={"Nested": [1, 2]},
    )
    return snapshot


def status_bumped(snapshot: dict[str, Any], state: str = "completed") -> dict[str, Any]:
    """Return the service after the manager advanced its revision to report status.

    The desired Spec is untouched; only manager-owned fields move.
    """
    return {
        **snapshot,
        "Version": {"Index": snapshot["Version"]["Index"] + 1},
        "UpdatedAt": "2026-12-19T00:00:00Z",
        "PreviousSpec": {"Name": "previous"},
        "Endpoint": {"VirtualIPs": []},
        "UpdateStatus": {"State": state, "Message": "reported by the manager"},
    }


def script_services(
    path: Path, sequences: Mapping[str, Sequence[dict[str, Any] | None]]
) -> None:
    """Make the fake CLI answer each service's nth inspection from its sequence."""
    data = json.loads((path / "data.json").read_text())
    data["sequences"] = sequences
    (path / "data.json").write_text(json.dumps(data))


@pytest.mark.parametrize("stage", STAGES)
def test_status_only_revision_bump_keeps_the_captured_generation(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, stage: int
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    script_services(
        tmp_path, {"service-a": [snapshot] * stage + [status_bumped(snapshot)]}
    )
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == Success()
    assert target.version == 5


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("field,value", SPEC_DRIFT)
def test_spec_change_outside_the_template_is_superseded(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: int,
    field: str,
    value: object,
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    changed = spec_changed(snapshot, **{field: value})
    script_services(tmp_path, {"service-a": [snapshot] * stage + [changed]})
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == Failure(reason="superseded", service_id="service-a")
    assert len(launches(tmp_path, ["service", "ps"])) == stage - 1


@pytest.mark.parametrize(
    "runtime,expected",
    [
        ("container", Success()),
        ("plugin", Failure(reason="superseded", service_id="service-a")),
    ],
)
def test_only_the_default_runtime_is_normalized_in_the_spec(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    runtime: str,
    expected: Outcome,
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    template = {**snapshot["Spec"]["TaskTemplate"], "Runtime": runtime}
    store(tmp_path, [spec_changed(snapshot, TaskTemplate=template)], [task()])
    assert wait(target, policy=policy, timeout=2, poll_interval=0.01) == expected


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize(
    "state,expected",
    [
        (
            "paused",
            Failure(reason="update_failed", service_id="service-a", state="paused"),
        ),
        ("mystery", Failure(reason="malformed", service_id="service-a")),
    ],
)
def test_update_status_reported_with_a_revision_bump_is_not_supersession(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: int,
    state: str,
    expected: Outcome,
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    script_services(
        tmp_path, {"service-a": [snapshot] * stage + [status_bumped(snapshot, state)]}
    )
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == expected


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("state", ["rollback_started", "rollback_completed"])
def test_a_rollback_that_rewrites_the_spec_is_superseded(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: int,
    state: str,
) -> None:
    """The manager copies the previous spec back, so the captured one is replaced."""
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    rolled_back = status_bumped(spec_changed(snapshot, Labels={"team": "old"}), state)
    script_services(tmp_path, {"service-a": [snapshot] * stage + [rolled_back]})
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == Failure(reason="superseded", service_id="service-a")


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("spec_drift", [False, True])
def test_stack_generation_follows_the_spec_at_the_cycle_and_the_fence(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    stage: int,
    spec_drift: bool,
) -> None:
    names = many_services(3)
    base = [configured_service(name) for name in names]
    store(
        tmp_path,
        base,
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    target = stack_of(fake_cli, policy, names)
    changed = (
        spec_changed(base[1], Labels={"team": "blue"})
        if spec_drift
        else status_bumped(base[1])
    )
    script_services(tmp_path, {names[1]: [base[1]] * stage + [changed]})
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == (
        Failure(reason="superseded", service_id=names[1]) if spec_drift else Success()
    )
