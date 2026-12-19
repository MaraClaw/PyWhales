import json
import os
import select
from pathlib import Path
from threading import Event, Thread

import pytest

from pywhales import DockerClient
from pywhales._observation import ObservationState
from pywhales.convergence import (
    Cancelled,
    Deadline,
    DeadlineDetail,
    Failure,
    NodeTarget,
    Outcome,
    capture_nodes,
    wait,
)
from pywhales.exceptions import ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import assert_reaped, track_processes
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import node, store_nodes


@pytest.mark.parametrize(
    "mutation", ["id", "state", "availability", "role", "reachability", "shape"]
)
def test_nodes_malformed_wire_is_rejected_during_capture_and_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, mutation: str
) -> None:
    good, bad = node("node-a", manager=True), node("node-a", manager=True)
    if mutation == "id":
        bad["ID"] = "other"
    elif mutation == "state":
        bad["Status"]["State"] = "future"
    elif mutation == "availability":
        bad["Spec"]["Availability"] = 1
    elif mutation == "role":
        bad["Spec"]["Role"] = "future"
    elif mutation == "reachability":
        bad["ManagerStatus"]["Reachability"] = "future"
    payload = [] if mutation == "shape" else [bad]
    store_nodes(tmp_path, {"node-a": [payload, [good], payload]})
    assert capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5) == Failure(
        reason="malformed"
    )
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="malformed"
    )


@pytest.mark.parametrize(
    "error",
    [
        "Error response from daemon: permission denied\n",
        "Error response from daemon: node other not found\n",
        "Error response from daemon: node node-a not found\npermission denied\n",
        "Error: No such container: node-a\n",
    ],
)
def test_node_unrelated_inspection_failure_is_not_disappearance(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, error: str
) -> None:
    from pywhales.exceptions import DockerException

    good = node("node-a")
    store_nodes(tmp_path, {"node-a": [[good], {"error": error}]})
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert isinstance(result, Failure) and result.reason == "observation"
    assert isinstance(result.cause, DockerException)
    assert result.service_id is None


def test_node_disappearance_is_observation_at_capture_and_superseded_afterward(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import DockerException

    good = node("node-a")
    store_nodes(tmp_path, {"node-a": [None, [good], None]})
    missing = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(missing, Failure) and missing.reason == "observation"
    assert type(missing.cause) is DockerException and missing.service_id is None
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="superseded"
    )


def test_nodes_confirming_pass_regression_replaces_candidate(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    ready, down = node("node-a"), node("node-a")
    down["Status"]["State"] = "down"
    store_nodes(tmp_path, {"node-a": [[ready], [ready], [down]]})
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(1, non_ready_nodes=1)
    )


@pytest.mark.parametrize("cancelled", [False, True])
@pytest.mark.parametrize("confirming", [False, True])
@pytest.mark.parametrize("require_leader", [False, True])
def test_nodes_hung_child_is_reaped_and_partial_cycle_not_published(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cancelled: bool,
    confirming: bool,
    require_leader: bool,
) -> None:
    import pywhales._bounded_capture as capture_module
    import pywhales.convergence._groups as groups_module

    manager, worker = node("node-a", manager=True), node("node-b")
    manager["ManagerStatus"]["Leader"] = True
    down = node("node-a", manager=True)
    down["Status"]["State"] = "down"
    store_nodes(
        tmp_path, {"node-a": [[manager], [down], [manager]], "node-b": [[worker]]}
    )
    target = capture_nodes(
        fake_cli,
        ("node-a", "node-b"),
        manager_ids=("node-a",),
        require_leader=require_leader,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)
    fifo = tmp_path / "notification"
    os.mkfifo(fifo)
    data = json.loads((tmp_path / "data.json").read_text())
    data["hang_at"] = {
        "args": ["node", "inspect", "node-b"],
        "occurrence": 4 if confirming else 3,
        "notify": str(fifo),
    }
    (tmp_path / "data.json").write_text(json.dumps(data))
    processes = track_processes(monkeypatch)
    descriptor = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    cancel, expired = Event(), Event()
    original_check = capture_module.check_observation

    def check(state: ObservationState) -> None:
        if expired.is_set():
            raise ObservationTimeout()
        original_check(state)

    monkeypatch.setattr(capture_module, "check_observation", check)
    monkeypatch.setattr(groups_module, "_pause", lambda state, interval: None)
    results: list[Outcome] = []
    worker_thread = Thread(
        target=lambda: results.append(
            wait(target, policy=policy, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    try:
        worker_thread.start()
        ready, _, _ = select.select([descriptor], [], [], 10)
        assert ready and os.read(descriptor, 32) == b"started"
        if cancelled:
            cancel.set()
        else:
            expired.set()
    finally:
        worker_thread.join(5)
        if worker_thread.is_alive():
            cancel.set()
            worker_thread.join(5)
        os.close(descriptor)
    assert not worker_thread.is_alive()
    assert results == [
        Cancelled()
        if cancelled
        else Deadline(
            DeadlineDetail(
                2, non_ready_nodes=1, leader_mismatch_managers=int(require_leader)
            )
        )
    ]
    assert_reaped(processes)
