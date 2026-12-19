"""Swarm, node and batching builders for the convergence tests."""

import json
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from pywhales import DockerClient
from pywhales.convergence import (
    Failure,
    NodeTarget,
    ServiceTarget,
    StackTarget,
    capture_nodes,
    capture_service,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import calls_of, capture, service, task
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import container, snapshot


def spec_changed(snapshot: dict[str, Any], **changes: object) -> dict[str, Any]:
    """Return the service with desired Spec fields replaced and its revision kept.

    The unchanged revision shows that only the Spec decides the generation.
    """
    return {**snapshot, "Spec": {**snapshot["Spec"], **changes}}


def global_service(identity: str = "service-a") -> dict[str, Any]:
    snapshot = service(identity)
    snapshot["Spec"]["Mode"] = {"Global": {}}
    return snapshot


def job_service(*, global_job: bool = False, iteration: int = 1) -> dict[str, Any]:
    snapshot = service()
    snapshot["Spec"]["Mode"] = (
        {"GlobalJob": {}} if global_job else {"ReplicatedJob": {"TotalCompletions": 2}}
    )
    snapshot["JobStatus"] = {"JobIteration": {"Index": iteration} if iteration else {}}
    return snapshot


def job_task(
    identity: str, slot: int, iteration: int, state: str = "complete"
) -> dict[str, Any]:
    current = task(identity, slot=slot)
    current["JobIteration"] = {"Index": iteration} if iteration else {}
    current["Status"]["State"] = state
    current["DesiredState"] = "shutdown"
    return current


def global_task(
    identity: str, node_id: str, service_id: str = "service-a"
) -> dict[str, Any]:
    current = task(identity, service_id)
    current.pop("Slot")
    current["NodeID"] = node_id
    return current


def capture_global(
    client: DockerClient, policy: InspectionPolicy, identity: str = "service-a"
) -> ServiceTarget:
    result = capture_service(
        client,
        identity,
        policy=policy,
        timeout=5,
        approved_node_ids=("node-a", "node-b"),
    )
    assert isinstance(result, ServiceTarget)
    return result


def node(identity: str, *, manager: bool = False) -> dict[str, Any]:
    result: dict[str, Any] = {
        "ID": identity,
        "Version": {"Index": 1},
        "Spec": {"Role": "manager" if manager else "worker", "Availability": "active"},
        "Status": {"State": "ready"},
    }
    if manager:
        result["ManagerStatus"] = {"Reachability": "reachable", "Leader": False}
    return result


def store_nodes(path: Path, nodes: dict[str, list[Any]]) -> None:
    (path / "data.json").write_text(json.dumps({"tasks": [], "nodes": nodes}))


def captured_nodes(client: DockerClient, policy: InspectionPolicy) -> NodeTarget:
    target = capture_nodes(
        client, ("node-a", "node-b"), manager_ids=("node-a",), policy=policy, timeout=5
    )
    assert isinstance(target, NodeTarget)
    return target


TASK = ["inspect", "--type", "task"]


CONTAINER = ["inspect", "--type", "container"]


NODE = ["node", "inspect"]


SERVICE = ["service", "inspect"]


def many(count: int) -> list[str]:
    return [format(index, "x").rjust(64, "0") for index in range(1, count + 1)]


def batched(policy: InspectionPolicy, size: int, **limits: int) -> InspectionPolicy:
    return replace(policy, max_references=size, **limits)


def launches(path: Path, prefix: list[str]) -> list[list[str]]:
    return [call for call in calls_of(path) if call[: len(prefix)] == prefix]


def outcome_shape(result: object) -> tuple[object, ...]:
    assert isinstance(result, Failure)
    cause = result.cause
    return (
        result.reason,
        result.service_id,
        None if cause is None else type(cause),
        None if cause is None else str(cause),
    )


def add_task_data(path: Path, **extras: object) -> None:
    data = json.loads((path / "data.json").read_text())
    (path / "data.json").write_text(json.dumps({**data, **extras}))


def inspections(path: Path, identities: Sequence[str]) -> dict[str, int]:
    calls = launches(path, TASK)
    return {
        identity: sum(identity in call[len(TASK) :] for call in calls)
        for identity in identities
    }


def container_set(identities: Sequence[str]) -> dict[str, Any]:
    return snapshot(*(container(identity) for identity in identities))


def reply_size(*wires: dict[str, Any]) -> int:
    """Return the bytes the fake CLI prints for one inspect reply, newline included."""
    return len(json.dumps(list(wires))) + 1


def many_nodes(count: int) -> list[str]:
    return [f"node-{index}" for index in range(count)]


def many_services(count: int) -> list[str]:
    return [f"service-{index}" for index in range(count)]


def shape_of(result: object) -> object:
    return outcome_shape(result) if isinstance(result, Failure) else result


def stack_of(
    client: DockerClient, policy: InspectionPolicy, names: list[str]
) -> StackTarget:
    return StackTarget(services=tuple(capture(client, policy, name) for name in names))
