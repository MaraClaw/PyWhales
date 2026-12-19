import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Deadline,
    DeadlineDetail,
    Failure,
    NodeTarget,
    StackTarget,
    Success,
    capture_nodes,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import (
    assert_reaped,
    calls_of,
    hang_at,
    service,
    store,
    task,
    track_processes,
)
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import (
    SERVICE,
    batched,
    launches,
    many_nodes,
    many_services,
    node,
    outcome_shape,
    stack_of,
    store_nodes,
)


def test_service_removed_before_the_ready_fence_matches_single_probes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_services(3)
    store(
        tmp_path,
        [service(name) for name in names],
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {names[1]: [service(names[1]), service(names[1]), None]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    shapes: list[object] = []
    counts: list[int] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        target = stack_of(fake_cli, policy, names)
        spent = len(launches(tmp_path, SERVICE))
        result = wait(
            target, policy=batched(policy, limit), timeout=5, poll_interval=0.01
        )
        assert isinstance(result, Failure)
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, SERVICE)) - spent)
    assert shapes[0] == shapes[1]
    assert isinstance(shapes[0], tuple) and shapes[0][:2] == ("observation", names[1])
    assert counts == [5, 4]


def headless_service(identity: str) -> dict[str, Any]:
    bad = service(identity)
    del bad["Spec"]["Mode"]
    return bad


SERVICE_FALLBACKS = [
    pytest.param(headless_service("service-1"), 2, "ValidationError", id="malformed"),
    pytest.param(
        {"error": "Error response from daemon: permission denied\n"},
        3,
        "DockerException",
        id="cli-failure",
    ),
    pytest.param(service("other"), 3, "ParsingError", id="foreign-id"),
]


@pytest.mark.parametrize("bad,expected,cause", SERVICE_FALLBACKS)
def test_stack_batch_failures_match_single_probes_in_target_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    bad: object,
    expected: int,
    cause: str,
) -> None:
    names = many_services(3)
    store(
        tmp_path,
        [service(name) for name in names],
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {names[1]: [service(names[1]), bad]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    shapes: list[object] = []
    counts: list[int] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        target = stack_of(fake_cli, policy, names)
        spent = len(launches(tmp_path, SERVICE))
        result = wait(
            target, policy=batched(policy, limit), timeout=5, poll_interval=0.01
        )
        assert isinstance(result, Failure)
        assert cause in {item.__name__ for item in type(result.cause).__mro__}
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, SERVICE)) - spent)
    assert shapes[0] == shapes[1]
    assert isinstance(shapes[0], tuple) and shapes[0][:2] == ("observation", names[1])
    assert counts == [2, expected]


def test_deadline_reaps_a_hung_service_batch_and_keeps_the_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = many_services(2)
    store(tmp_path, [service(name) for name in names], [task("task-0", names[0])])
    target = stack_of(fake_cli, policy, names)
    chunk = [*SERVICE, *names]
    hang_at(tmp_path, chunk, 2)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=batched(policy, 2), timeout=1.5, poll_interval=0.01)
    assert result == Deadline(DeadlineDetail(2, missing_ready_slots=1))
    assert_reaped(processes)
    assert launches(tmp_path, SERVICE) == [
        *([[*SERVICE, name] for name in names]),
        chunk,
        chunk,
    ]
    assert calls_of(tmp_path)[-1] == chunk


@pytest.mark.parametrize("kind", ["nodes", "stack"])
def test_node_and_service_chunks_are_preceded_by_an_observation_checkpoint(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    import pywhales.convergence._walk as walk_module

    size_two = batched(policy, 2)
    target: NodeTarget | StackTarget
    if kind == "nodes":
        names = many_nodes(5)
        store_nodes(tmp_path, {name: [[node(name)]] for name in names})
        captured = capture_nodes(fake_cli, tuple(names), policy=size_two, timeout=5)
        assert isinstance(captured, NodeTarget)
        target, expected = captured, 6
    else:
        names = many_services(3)
        store(
            tmp_path,
            [service(name) for name in names],
            [task(f"task-{index}", name) for index, name in enumerate(names)],
        )
        target, expected = stack_of(fake_cli, policy, names), 4
    events: list[str] = []
    launch, check = inspect_module.run, walk_module.check_observation

    def spy_run(args: Sequence[object]) -> str:
        pair = "inspect" in args and ("node" in args or "service" in args)
        events.append("inspect" if pair else "other")
        return launch(args)

    def spy_check() -> None:
        events.append("check")
        check()

    monkeypatch.setattr(inspect_module, "run", spy_run)
    monkeypatch.setattr(walk_module, "check_observation", spy_check)
    assert wait(target, policy=size_two, timeout=5, poll_interval=0.01) == Success()
    inspections = [index for index, event in enumerate(events) if event == "inspect"]
    assert len(inspections) == expected
    assert all(events[index - 1] == "check" for index in inspections)
