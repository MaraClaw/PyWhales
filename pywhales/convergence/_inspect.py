"""Launch inspections for Swarm and container IDs, singly or as one batched reply."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass

from pydantic import BaseModel, JsonValue

from pywhales.client_config import ClientConfig, ParsingError
from pywhales.convergence._wire import (
    ContainerMissing,
    ContainerWire,
    NodeMissing,
    NodeWire,
    ServiceWire,
    StandaloneContainerWire,
    TaskMissing,
    TaskWire,
)
from pywhales.exceptions import DockerException, NoSuchContainer
from pywhales.utils import run, type_adapter


def inspect_service(config: ClientConfig, service_id: str) -> ServiceWire:
    """Inspect exactly one immutable service ID."""
    payload = run([*config.docker_cmd, "service", "inspect", service_id])
    results = type_adapter(list[ServiceWire]).validate_json(payload)
    if len(results) != 1 or results[0].id != service_id:
        raise ParsingError("Service inspect identity mismatch")
    return results[0]


def inspect_node(config: ClientConfig, node_id: str) -> NodeWire:
    """Inspect an exact ID, distinguishing only its exact missing-node response."""
    try:
        payload = run([*config.docker_cmd, "node", "inspect", node_id])
    except DockerException as error:
        if (
            type(error) is DockerException
            and error.stderr
            == f"Error response from daemon: node {node_id} not found\n"
        ):
            raise NodeMissing(error) from error
        raise
    results = type_adapter(list[NodeWire]).validate_json(payload)
    if len(results) != 1 or results[0].id != node_id:
        raise ParsingError("Node inspect identity mismatch")
    return results[0]


def inspect_task(config: ClientConfig, task_id: str) -> TaskWire:
    """Inspect one listed task ID, distinguishing only its exact missing-task response.

    Raises:
        TaskMissing: If the probe fails with exactly a plain ``DockerException``
            whose stderr is the daemon's not-found response for ``task_id``.
    """
    try:
        payload = run([*config.docker_cmd, "inspect", "--type", "task", task_id])
    except DockerException as error:
        if (
            type(error) is DockerException
            and error.stderr
            == f"Error response from daemon: task {task_id} not found\n"
        ):
            raise TaskMissing from error
        raise
    results = type_adapter(list[TaskWire]).validate_json(payload)
    if len(results) != 1 or results[0].id != task_id:
        raise ParsingError("Task inspect identity mismatch")
    return results[0]


def list_compose_ids(config: ClientConfig, services: tuple[str, ...]) -> list[str]:
    """List the project's container IDs for the selected services, stopped included."""
    output = run([*config.get_compose_command(), "ps", "--all", "--quiet", *services])
    identities = output.splitlines()
    if any(not identity for identity in identities) or len(identities) != len(
        set(identities)
    ):
        raise ParsingError("Invalid container listing")
    return identities


def inspect_container(config: ClientConfig, container_id: str) -> ContainerWire:
    """Inspect exactly one listed container, requiring its full ID in the reply.

    Raises:
        ContainerMissing: If the probe fails with exactly a plain ``NoSuchContainer``
            whose stderr is one of Docker's not-found responses for ``container_id``.
    """
    try:
        payload = run(
            [*config.docker_cmd, "inspect", "--type", "container", container_id]
        )
    except NoSuchContainer as error:
        if type(error) is NoSuchContainer and error.stderr in (
            f"Error: No such container: {container_id}\n",
            f"Error response from daemon: No such container: {container_id}\n",
        ):
            raise ContainerMissing(container_id, error) from error
        raise
    results = type_adapter(list[ContainerWire]).validate_json(payload)
    if len(results) != 1 or results[0].id != container_id:
        raise ParsingError("Container inspect identity mismatch")
    return results[0]


def inspect_standalone(config: ClientConfig, reference: str) -> StandaloneContainerWire:
    """Inspect exactly one container without requiring Compose labels."""
    payload = run([*config.docker_cmd, "inspect", "--type", "container", reference])
    results = type_adapter(list[StandaloneContainerWire]).validate_json(payload)
    if len(results) != 1:
        raise ParsingError("Container inspect identity mismatch")
    return results[0]


def resolve_container(config: ClientConfig, reference: str) -> StandaloneContainerWire:
    """Resolve a name or ID prefix to one matching container projection."""
    result = inspect_standalone(config, reference)
    if not result.id.startswith(reference) and (
        result.name is None
        or result.name.removeprefix("/") != reference.removeprefix("/")
    ):
        raise ParsingError("Container inspect identity mismatch")
    return result


@dataclass(frozen=True, slots=True)
class Kind[Wire: BaseModel]:
    """One batchable inspection: its command, wire model, ID key and single probe."""

    command: tuple[str, ...]
    model: type[Wire]
    key: str
    single: Callable[[ClientConfig, str], Wire]


TASKS = Kind(("inspect", "--type", "task"), TaskWire, "ID", inspect_task)


CONTAINERS = Kind(
    ("inspect", "--type", "container"), ContainerWire, "Id", inspect_container
)


STANDALONES = Kind(
    ("inspect", "--type", "container"),
    StandaloneContainerWire,
    "Id",
    inspect_standalone,
)


SERVICES = Kind(("service", "inspect"), ServiceWire, "ID", inspect_service)


NODES = Kind(("node", "inspect"), NodeWire, "ID", inspect_node)


def batch_items[Wire: BaseModel](
    config: ClientConfig, kind: Kind[Wire], chunk: Sequence[str]
) -> list[dict[str, JsonValue]]:
    """Inspect a chunk in one launch and return raw items in request order.

    Items are mapped by their ``kind.key`` value, never by position, and that set
    must equal the requested IDs exactly.

    Raises:
        ParsingError: If the reply's IDs are not exactly the requested IDs.
    """
    payload = run([*config.docker_cmd, *kind.command, *chunk])
    by_id: dict[str, dict[str, JsonValue]] = {}
    for item in type_adapter(list[dict[str, JsonValue]]).validate_json(payload):
        identity = item.get(kind.key)
        if type(identity) is not str or identity in by_id:
            raise ParsingError("Batch inspect identity mismatch")
        by_id[identity] = item
    if by_id.keys() != set(chunk) or len(by_id) != len(chunk):
        raise ParsingError("Batch inspect identity mismatch")
    return [by_id[identity] for identity in chunk]
