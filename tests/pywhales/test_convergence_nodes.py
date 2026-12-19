from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import Failure, NodeTarget, Success, capture_nodes, wait
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import calls_of
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import captured_nodes, node, store_nodes


def test_nodes_recover_with_version_changes_and_confirm_complete_pass(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    manager, worker = node("node-a", manager=True), node("node-b")
    down = node("node-a", manager=True)
    down["Status"]["State"] = "down"
    recovered = node("node-a", manager=True)
    recovered["Version"]["Index"] = 9
    store_nodes(
        tmp_path, {"node-a": [[manager], [down], [recovered]], "node-b": [[worker]]}
    )
    target = captured_nodes(fake_cli, policy)
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()
    assert calls_of(tmp_path).count(["node", "inspect", "node-b"]) == 4


@pytest.mark.parametrize(
    "nodes,managers",
    [
        ((), ()),
        (("a", "a"), ()),
        (("",), ()),
        (["a"], ()),
        (("a",), ("b",)),
        (("a",), ("a", "a")),
        (("a",), ["a"]),
        (("a",), (None,)),
    ],
)
def test_nodes_invalid_membership_rejected_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    nodes: object,
    managers: object,
) -> None:
    selected: Any = nodes
    designated: Any = managers
    with pytest.raises(ValueError):
        capture_nodes(
            fake_cli, selected, manager_ids=designated, policy=policy, timeout=5
        )
    assert not (tmp_path / "calls").exists()


def test_node_target_is_frozen_and_dry_run_is_rejected(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    target = NodeTarget(client_config=fake_cli.client_config, node_ids=("node-a",))
    attribute = next(item.name for item in fields(target) if item.name == "node_ids")
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, ("node-b",))
    fake_cli.client_config.compose_dry_run = True
    with pytest.raises(ValueError):
        capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert not (tmp_path / "calls").exists()
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="unsupported"
    )


@pytest.mark.parametrize(
    "flag,managers", [(1, ("node-a",)), (None, ("node-a",)), (True, ())]
)
def test_nodes_invalid_leadership_selection_rejected_before_lookup(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    flag: object,
    managers: tuple[str, ...],
) -> None:
    selected_flag: Any = flag
    with pytest.raises(ValueError):
        capture_nodes(
            fake_cli,
            ("node-a",),
            manager_ids=managers,
            require_leader=selected_flag,
            policy=policy,
            timeout=5,
        )
    with pytest.raises(ValueError):
        NodeTarget(
            client_config=fake_cli.client_config,
            node_ids=("node-a",),
            manager_ids=managers,
            require_leader=selected_flag,
        )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_nodes_malformed_leader_is_conditional_at_capture_and_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, value: object
) -> None:
    good, bad = node("node-a", manager=True), node("node-a", manager=True)
    good["ManagerStatus"]["Leader"] = True
    bad["ManagerStatus"]["Leader"] = value
    store_nodes(tmp_path, {"node-a": [[bad], [good], [bad], [bad], [bad]]})
    result = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert result == Failure(reason="malformed")
    assert isinstance(result, Failure) and result.cause is None
    target = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget) and target.require_leader is True
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="malformed")
    assert isinstance(result, Failure) and result.cause is None
    default = capture_nodes(
        fake_cli, ("node-a",), manager_ids=("node-a",), policy=policy, timeout=5
    )
    assert isinstance(default, NodeTarget) and not default.require_leader
    assert wait(default, policy=policy, timeout=5, poll_interval=1) == Success()
