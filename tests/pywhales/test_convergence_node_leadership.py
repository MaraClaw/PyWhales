from pathlib import Path

import pytest

from pywhales import DockerClient
from pywhales._observation import ObservationState
from pywhales.convergence import (
    Deadline,
    DeadlineDetail,
    NodeTarget,
    Success,
    capture_nodes,
    wait,
)
from pywhales.exceptions import ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import captured_nodes, node, store_nodes


@pytest.mark.parametrize("leaders", [(None, False), (False, False), (True, True)])
def test_nodes_leader_mismatch_is_bounded_aggregate(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    leaders: tuple[bool | None, bool],
) -> None:
    import pywhales.convergence._groups as groups_module

    first, second = node("node-a", manager=True), node("node-b", manager=True)
    other = node("node-c", manager=True)
    other["ManagerStatus"]["Leader"] = True
    if leaders[0] is None:
        del first["ManagerStatus"]["Leader"]
    else:
        first["ManagerStatus"]["Leader"] = leaders[0]
    second["ManagerStatus"]["Leader"] = leaders[1]
    store_nodes(
        tmp_path, {"node-a": [[first]], "node-b": [[second]], "node-c": [[other]]}
    )
    target = capture_nodes(
        fake_cli,
        ("node-a", "node-b", "node-c"),
        manager_ids=("node-a", "node-b"),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Deadline(DeadlineDetail(3, leader_mismatch_managers=2))
    assert "node-a" not in repr(result) and "node-b" not in repr(result)


@pytest.mark.parametrize("other_leader", [True, "invalid"])
def test_nodes_leader_can_change_between_clear_passes_and_ignores_other_nodes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    other_leader: object,
) -> None:
    first, second, other = (
        node(identity, manager=True) for identity in ("node-a", "node-b", "node-c")
    )
    first["ManagerStatus"]["Leader"] = True
    del second["ManagerStatus"]["Leader"]
    other["ManagerStatus"]["Leader"] = other_leader
    first_after, second_after = (
        node("node-a", manager=True),
        node("node-b", manager=True),
    )
    second_after["ManagerStatus"]["Leader"] = True
    store_nodes(
        tmp_path,
        {
            "node-a": [[first], [first], [first_after]],
            "node-b": [[second], [second], [second_after]],
            "node-c": [[other]],
        },
    )
    target = capture_nodes(
        fake_cli,
        ("node-a", "node-b", "node-c"),
        manager_ids=("node-a", "node-b"),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Success()


@pytest.mark.parametrize("missing", [False, True])
def test_nodes_missing_or_demoted_manager_remains_pending_with_leadership(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    missing: bool,
) -> None:
    import pywhales.convergence._groups as groups_module

    manager = node("node-a", manager=True)
    if missing:
        del manager["ManagerStatus"]
    else:
        manager["Spec"]["Role"] = "worker"
        manager["ManagerStatus"]["Leader"] = None
    store_nodes(tmp_path, {"node-a": [[manager]]})
    target = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(
            1,
            non_manager_nodes=int(not missing),
            unreachable_managers=int(missing),
            leader_mismatch_managers=1,
        )
    )


def test_nodes_leader_loss_on_confirming_pass_blocks_success(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    leader, follower = node("node-a", manager=True), node("node-a", manager=True)
    leader["ManagerStatus"]["Leader"] = True
    store_nodes(tmp_path, {"node-a": [[leader], [leader], [follower]]})
    target = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(1, leader_mismatch_managers=1)
    )


@pytest.mark.parametrize(
    "blocker", ["state", "availability", "demotion", "missing", "unreachable"]
)
def test_nodes_blockers_are_bounded_counts_without_identity(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    blocker: str,
) -> None:
    import pywhales.convergence._groups as groups_module

    manager, worker = node("node-a", manager=True), node("node-b")
    if blocker == "state":
        worker["Status"]["State"] = "disconnected"
    elif blocker == "availability":
        worker["Spec"]["Availability"] = "drain"
    elif blocker == "demotion":
        manager["Spec"]["Role"] = "worker"
        del manager["ManagerStatus"]
    elif blocker == "missing":
        del manager["ManagerStatus"]
    else:
        manager["ManagerStatus"]["Reachability"] = "unreachable"
    store_nodes(tmp_path, {"node-a": [[manager]], "node-b": [[worker]]})
    target = captured_nodes(fake_cli, policy)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Deadline(
        DeadlineDetail(
            2,
            non_ready_nodes=int(blocker == "state"),
            unavailable_nodes=int(blocker == "availability"),
            non_manager_nodes=int(blocker == "demotion"),
            unreachable_managers=int(blocker in {"demotion", "missing", "unreachable"}),
        )
    )
    assert "node-a" not in repr(result) and "node-b" not in repr(result)
