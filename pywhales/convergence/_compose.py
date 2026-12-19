"""Capture and evaluate a Compose project's selected services each cycle.

A cycle re-lists the project's containers, inspects each one, and keeps only
counts, never container payloads. A long-running service is ready when it is
``running``; a completion service, marked at capture, when it has exited 0.
"""

from collections.abc import Container
from contextlib import AbstractContextManager
from dataclasses import dataclass

from pywhales._observation import ObservationState
from pywhales.client_config import ClientConfig, ParsingError
from pywhales.convergence._groups import (
    INTERRUPTIONS,
    evaluate_groups,
    outcome,
    restarts,
    wait_groups,
)
from pywhales.convergence._inspect import list_compose_ids
from pywhales.convergence._types import (
    Cancelled,
    ComposeService,
    ComposeTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    Outcome,
)
from pywhales.convergence._walk import inspect_containers
from pywhales.convergence._wire import (
    ContainerMissing,
    ContainerWire,
    StandaloneContainerWire,
)
from pywhales.exceptions import NoSuchContainer


@dataclass(frozen=True, slots=True)
class Selection:
    """Caller-chosen services, completion designation and optional restart budget."""

    services: tuple[str, ...]
    completion: tuple[str, ...]
    max_restarts: int | None
    fail_on_exit: bool = False
    fail_on_unhealthy: bool = False
    fail_on_restart_budget: bool = False


def validate_selection(config: ClientConfig, selection: Selection) -> None:
    """Reject an invalid selection or a dry-run client before any launch."""
    services, completion = selection.services, selection.completion
    if (
        type(services) is not tuple
        or not services
        or any(type(name) is not str or not name for name in services)
        or len(set(services)) != len(services)
    ):
        raise ValueError("Services must be a nonempty tuple of distinct names")
    if (
        type(completion) is not tuple
        or any(type(name) is not str or not name for name in completion)
        or len(set(completion)) != len(completion)
        or not set(completion) <= set(services)
    ):
        raise ValueError("Completion services must be distinct selected services")
    budget = selection.max_restarts
    if budget is not None and (type(budget) is not int or budget < 0):
        raise ValueError("Restart budget must be None or a nonnegative integer")
    if type(selection.fail_on_exit) is not bool:
        raise ValueError("fail_on_exit must be a bool")
    if type(selection.fail_on_unhealthy) is not bool:
        raise ValueError("fail_on_unhealthy must be a bool")
    if type(selection.fail_on_restart_budget) is not bool:
        raise ValueError("fail_on_restart_budget must be a bool")
    if selection.fail_on_restart_budget and budget is None:
        raise ValueError("fail_on_restart_budget needs max_restarts")
    if config.compose_dry_run:
        raise ValueError("A dry-run client cannot be captured")


def _inspect_members(
    config: ClientConfig, identities: list[str]
) -> list[ContainerWire]:
    """Inspect the listed IDs in order and drop one-off containers."""
    containers = inspect_containers(config, identities)
    return [item for item in containers if item.config.labels.oneoff != "True"]


def list_members(
    config: ClientConfig,
    services: tuple[str, ...],
    captured: Container[str] = frozenset(),
) -> list[ContainerWire]:
    """List and inspect the selected services' containers, leaving out one-offs.

    A quiet listing carries only IDs, so a listed container whose own probe reports
    it missing could be a one-off that exited or a replica that went away. Unless it
    is a captured member, whose loss is final, one fresh listing and inspection
    settles it under the caller's observation scope. A fresh listing that still
    names the container, or a second missing container, is an unstable view and
    fails closed with that container's missing response.

    Args:
        config: Client settings selecting the Compose project.
        services: Selected service names.
        captured: IDs already captured as members, whose loss is never rechecked.

    Returns:
        The non-one-off containers of one complete view of the selected services.

    Raises:
        NoSuchContainer: If a listed container is missing and the view doesn't settle.
    """
    identities = list_compose_ids(config, services)
    try:
        return _inspect_members(config, identities)
    except ContainerMissing as missing:
        if missing.identity in captured:
            raise missing.cause from None
        vanished = missing
    identities = list_compose_ids(config, services)
    if vanished.identity in identities:
        raise vanished.cause
    try:
        return _inspect_members(config, identities)
    except ContainerMissing as unstable:
        raise unstable.cause from None


def snapshot_target(
    config: ClientConfig, selection: Selection
) -> ComposeTarget | Failure:
    """Capture each selected service's current containers and single config hash."""
    services, completion = selection.services, selection.completion
    members = list_members(config, services)
    if {member.config.labels.service for member in members} - set(services):
        raise ParsingError("Container outside the selected services")
    if selection.max_restarts is not None:
        for member in members:
            if member.config.labels.service not in completion:
                restarts(member)
    captured: list[ComposeService] = []
    for name in services:
        group = [member for member in members if member.config.labels.service == name]
        hashes = {member.config.labels.config_hash for member in group}
        if len(hashes) != 1:
            return Failure(reason="unsupported")
        config_hash = hashes.pop()
        if config_hash is None or not config_hash:
            raise ParsingError("Missing Compose config hash")
        captured.append(
            ComposeService(
                name=name,
                config_hash=config_hash,
                container_ids=tuple(member.id for member in group),
                completion=name in completion,
            )
        )
    return ComposeTarget(
        client_config=config,
        services=tuple(captured),
        max_restarts=selection.max_restarts,
        fail_on_exit=selection.fail_on_exit,
        fail_on_unhealthy=selection.fail_on_unhealthy,
        fail_on_restart_budget=selection.fail_on_restart_budget,
    )


def capture_project(
    config: ClientConfig,
    selection: Selection,
    scope: AbstractContextManager[ObservationState],
) -> ComposeTarget | Failure | Deadline | Cancelled:
    """Capture the selected services inside an already bounded observation scope."""
    try:
        with scope:
            return snapshot_target(config, selection)
    except INTERRUPTIONS as error:
        return outcome(error, None)


def check_compose(target: ComposeTarget) -> DeadlineDetail | Failure:
    """Re-list the project, then count each blocker once per affected service.

    Membership is the non-one-off containers of the selected services. Any added or
    vanished container, or a changed service label or config hash, is superseded.
    A listed container that vanishes before inspection and isn't a captured member
    is first settled by one fresh listing, as ``list_members`` describes.
    A completion container that exited nonzero and isn't restarting is a failure.
    """
    config = target.client_config
    if config.compose_dry_run:
        return Failure(reason="unsupported")
    expected = {
        identity: (service.name, service.config_hash)
        for service in target.services
        for identity in service.container_ids
    }
    try:
        members = list_members(
            config, tuple(service.name for service in target.services), expected.keys()
        )
    except NoSuchContainer:
        return Failure(reason="superseded")
    current = {member.id: member for member in members}
    if {
        identity: (member.config.labels.service, member.config.labels.config_hash)
        for identity, member in current.items()
    } != expected:
        return Failure(reason="superseded")
    groups: list[tuple[bool, list[ContainerWire | StandaloneContainerWire]]] = [
        (service.completion, [current[identity] for identity in service.container_ids])
        for service in target.services
    ]
    return evaluate_groups(
        groups,
        target.max_restarts,
        target.fail_on_exit,
        target.fail_on_unhealthy,
        target.fail_on_restart_budget,
    )


def wait_compose(
    target: ComposeTarget,
    scope: AbstractContextManager[ObservationState],
    poll_interval: float,
) -> Outcome:
    """Poll the captured services under an already bounded observation scope.

    Every cycle re-lists membership. Once all containers are ready the project is
    evaluated again, and success needs that final pass to be ready and unchanged.
    The scope is entered here, so a deadline reached as it exits still yields the
    latest complete cycle's counts.
    """
    return wait_groups(lambda: check_compose(target), scope, poll_interval)
