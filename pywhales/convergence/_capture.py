"""Capture Swarm services and nodes within a bounded observation."""

import math
import time
from threading import Event

from pydantic import ValidationError

from pywhales._observation import observation
from pywhales.client_config import ClientNotFoundError, ParsingError
from pywhales.convergence._generation import target_from_wire
from pywhales.convergence._inspect import inspect_service
from pywhales.convergence._node import capture_selected
from pywhales.convergence._types import (
    Cancelled,
    Deadline,
    Failure,
    NodeTarget,
    ServiceTarget,
)
from pywhales.docker_client import DockerClient
from pywhales.exceptions import (
    DockerException,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)
from pywhales.inventory import InspectionPolicy


def positive(value: float) -> None:
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        raise ValueError("Duration must be positive and finite")


def capture_service(
    client: DockerClient,
    service_id: str,
    *,
    policy: InspectionPolicy,
    timeout: float,
    cancel: Event | None = None,
    approved_node_ids: tuple[str, ...] | None = None,
) -> ServiceTarget | Failure | Deadline | Cancelled:
    """Capture an immutable service ID and generation within a bounded observation.

    Args:
        client: Client whose configuration selects the manager.
        service_id: Exact immutable service ID, not a name or abbreviated ID.
        policy: Required observation limits.
        timeout: Positive finite total seconds for capture.
        cancel: Optional cancellation event.
        approved_node_ids: Fixed, nonempty distinct node IDs for a Global service;
            omit for a Replicated service.

    Returns:
        A target or a typed failure, deadline, or cancellation outcome.

    Raises:
        ValueError: If supplied node membership is not a nonempty tuple of distinct,
            nonempty strings, or the timeout or service ID is invalid.
    """
    positive(timeout)
    if not service_id:
        raise ValueError("Service ID must not be empty")
    if approved_node_ids is not None and (
        type(approved_node_ids) is not tuple
        or not approved_node_ids
        or any(type(node_id) is not str or not node_id for node_id in approved_node_ids)
        or len(set(approved_node_ids)) != len(approved_node_ids)
    ):
        raise ValueError("Approved node IDs must be a nonempty tuple of distinct IDs")
    deadline = time.monotonic() + timeout
    try:
        with observation(policy, deadline=deadline, cancel=cancel):
            return target_from_wire(
                client.client_config,
                inspect_service(client.client_config, service_id),
                approved_node_ids,
            )
    except ObservationCancelled:
        return Cancelled()
    except ObservationTimeout:
        return Deadline()
    except (
        DockerException,
        ObservationLimitError,
        OSError,
        ClientNotFoundError,
        ParsingError,
        ValidationError,
        ValueError,
    ) as error:
        return Failure(reason="observation", service_id=service_id, cause=error)


def capture_nodes(
    client: DockerClient,
    node_ids: tuple[str, ...],
    *,
    manager_ids: tuple[str, ...] = (),
    require_leader: bool = False,
    policy: InspectionPolicy,
    timeout: float,
    cancel: Event | None = None,
) -> NodeTarget | Failure | Deadline | Cancelled:
    """Capture exact Swarm node IDs and a fixed designated-manager subset.

    Args:
        client: Client selecting the daemon; dry-run configurations are rejected.
        node_ids: Nonempty tuple of distinct exact node IDs.
        manager_ids: Distinct selected IDs required to remain reachable managers.
        require_leader: Require exactly one observed leader among designated managers.
            Requires a nonempty manager subset and does not discover other managers.
        policy: Required observation limits.
        timeout: Positive finite total seconds for capture.
        cancel: Optional cancellation event.

    Returns:
        A fixed target, or a typed failure, deadline, or cancellation outcome.

    Raises:
        ValueError: If membership, leader flag, timeout, or client configuration is invalid.
    """
    positive(timeout)
    target = NodeTarget(
        client_config=client.client_config,
        node_ids=node_ids,
        manager_ids=manager_ids,
        require_leader=require_leader,
    )
    if client.client_config.compose_dry_run:
        raise ValueError("A dry-run client cannot be captured")
    scope = observation(policy, deadline=time.monotonic() + timeout, cancel=cancel)
    return capture_selected(target, scope)
