import json
import os
import select
from pathlib import Path
from threading import Event, Thread
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Cancelled,
    Failure,
    NodeTarget,
    Outcome,
    Success,
    capture_nodes,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import assert_reaped, calls_of, track_processes
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import (
    NODE,
    batched,
    launches,
    many_nodes,
    node,
    outcome_shape,
    shape_of,
    store_nodes,
)


def test_node_passes_inspect_one_launch_per_chunk(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_nodes(5)
    leader = node(names[0], manager=True)
    leader["ManagerStatus"]["Leader"] = True
    store_nodes(
        tmp_path,
        {name: [[leader if name == names[0] else node(name)]] for name in names},
    )
    chunks = [[*NODE, *names[0:2]], [*NODE, *names[2:4]], [*NODE, names[4]]]
    singles = [[*NODE, name] for name in names]
    results: list[Outcome] = []
    for limit, expected in ((1, singles * 3), (2, chunks * 3)):
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        target = capture_nodes(
            fake_cli,
            tuple(names),
            manager_ids=(names[0],),
            require_leader=True,
            policy=run_policy,
            timeout=5,
        )
        assert isinstance(target, NodeTarget)
        results.append(wait(target, policy=run_policy, timeout=5, poll_interval=0.01))
        assert launches(tmp_path, NODE) == expected
    assert results == [Success(), Success()]


def test_node_removed_mid_wait_matches_single_probes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_nodes(3)
    nodes: dict[str, list[Any]] = {name: [[node(name)]] for name in names}
    nodes[names[1]] = [[node(names[1])], None]
    store_nodes(tmp_path, nodes)
    shapes: list[object] = []
    waits: list[list[list[str]]] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        target = capture_nodes(fake_cli, tuple(names), policy=run_policy, timeout=5)
        assert isinstance(target, NodeTarget)
        captured = len(launches(tmp_path, NODE))
        result = wait(target, policy=run_policy, timeout=5, poll_interval=0.01)
        shapes.append(shape_of(result))
        waits.append(launches(tmp_path, NODE)[captured:])
    assert shapes == [outcome_shape(Failure(reason="superseded"))] * 2
    assert waits == [
        [[*NODE, names[0]], [*NODE, names[1]]],
        [[*NODE, *names], [*NODE, names[0]], [*NODE, names[1]]],
    ]


def wrong_state() -> list[dict[str, Any]]:
    bad = node("node-1")
    bad["Status"]["State"] = "future"
    return [bad]


NODE_FALLBACKS = [
    pytest.param(None, 3, ("observation", "superseded"), id="missing"),
    pytest.param(
        {"error": "Error response from daemon: permission denied\n"},
        3,
        ("observation", "observation"),
        id="cli-failure",
    ),
    pytest.param(
        {"error": "Error response from daemon: node node-1 not found\ndenied\n"},
        3,
        ("observation", "observation"),
        id="lookalike-missing",
    ),
    pytest.param([node("other")], 3, ("malformed", "malformed"), id="foreign-id"),
    pytest.param(wrong_state(), 2, ("malformed", "malformed"), id="malformed-item"),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("bad,expected,reasons", NODE_FALLBACKS)
def test_node_batch_failures_match_single_probes_in_target_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: str,
    bad: object,
    expected: int,
    reasons: tuple[str, str],
) -> None:
    names = many_nodes(3)
    nodes: dict[str, list[Any]] = {name: [[node(name)]] for name in names}
    nodes[names[1]] = [bad] if stage == "capture" else [[node(names[1])], bad]
    store_nodes(tmp_path, nodes)
    shapes: list[object] = []
    counts: list[int] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        outcome: object = capture_nodes(
            fake_cli, tuple(names), policy=run_policy, timeout=5
        )
        spent = 0 if stage == "capture" else len(launches(tmp_path, NODE))
        if stage == "wait":
            assert isinstance(outcome, NodeTarget)
            outcome = wait(outcome, policy=run_policy, timeout=5, poll_interval=0.01)
        shapes.append(shape_of(outcome))
        counts.append(len(launches(tmp_path, NODE)) - spent)
    assert shapes[0] == shapes[1]
    assert counts == [2, expected]
    assert isinstance(shapes[0], tuple)
    assert shapes[0][0] == reasons[stage == "wait"]


def test_cancellation_reaps_a_hung_node_batch_without_reprobing(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = many_nodes(2)
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    size_two = batched(policy, 2)
    target = capture_nodes(fake_cli, tuple(names), policy=size_two, timeout=5)
    assert isinstance(target, NodeTarget)
    chunk = [*NODE, *names]
    fifo = tmp_path / "notification"
    os.mkfifo(fifo)
    data = json.loads((tmp_path / "data.json").read_text())
    data["hang_at"] = {"args": chunk, "occurrence": 2, "notify": str(fifo)}
    (tmp_path / "data.json").write_text(json.dumps(data))
    processes = track_processes(monkeypatch)
    descriptor = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    cancel = Event()
    results: list[Outcome] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=size_two, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    try:
        worker.start()
        ready, _, _ = select.select([descriptor], [], [], 10)
        assert ready and os.read(descriptor, 32) == b"started"
        cancel.set()
    finally:
        worker.join(5)
        os.close(descriptor)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)
    assert launches(tmp_path, NODE) == [chunk, chunk]
    assert calls_of(tmp_path)[-1] == chunk


def test_node_batching_fits_a_launch_attempt_budget_that_single_probes_exhaust(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import ObservationLimitError

    names = many_nodes(4)
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    target = capture_nodes(fake_cli, tuple(names), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    budget = {"max_total_launch_attempts": 4}
    packed = wait(
        target, policy=batched(policy, 4, **budget), timeout=5, poll_interval=0.01
    )
    singles = wait(
        target, policy=batched(policy, 1, **budget), timeout=5, poll_interval=0.01
    )
    assert packed == Success()
    assert isinstance(singles, Failure) and singles.reason == "observation"
    assert isinstance(singles.cause, ObservationLimitError)
