"""Capture and evaluate fixed standalone container membership."""

from contextlib import AbstractContextManager

from pywhales._observation import ObservationState, check_observation
from pywhales.client_config import ClientConfig
from pywhales.convergence._compose import (
    INTERRUPTIONS,
    Selection,
    evaluate_groups,
    outcome,
    restarts,
    wait_groups,
)
from pywhales.convergence._inspect import resolve_container
from pywhales.convergence._types import (
    Cancelled,
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    Outcome,
)
from pywhales.convergence._walk import inspect_standalones
from pywhales.convergence._wire import ContainerWire, StandaloneContainerWire
from pywhales.exceptions import NoSuchContainer


def capture_selected(
    config: ClientConfig,
    selection: Selection,
    scope: AbstractContextManager[ObservationState],
) -> ContainerTarget | Failure | Deadline | Cancelled:
    """Resolve selections within the bounded scope, retaining only full IDs."""
    try:
        with scope:
            ids: list[str] = []
            completed: list[str] = []
            for reference in selection.services:
                check_observation()
                member = resolve_container(config, reference)
                if member.id in ids:
                    return Failure(reason="malformed")
                ids.append(member.id)
                if reference in selection.completion:
                    completed.append(member.id)
                elif selection.max_restarts is not None:
                    restarts(member)
            return ContainerTarget(
                client_config=config,
                container_ids=tuple(ids),
                completion=tuple(completed),
                max_restarts=selection.max_restarts,
                fail_on_exit=selection.fail_on_exit,
                fail_on_unhealthy=selection.fail_on_unhealthy,
                fail_on_restart_budget=selection.fail_on_restart_budget,
            )
    except INTERRUPTIONS as error:
        return outcome(error, None)


def check_containers(target: ContainerTarget) -> DeadlineDetail | Failure:
    """Inspect captured IDs and evaluate each as a separate readiness unit."""
    if target.client_config.compose_dry_run:
        return Failure(reason="unsupported")
    groups: list[tuple[bool, list[ContainerWire | StandaloneContainerWire]]] = []
    members = inspect_standalones(target.client_config, target.container_ids)
    try:
        for identity, member in zip(target.container_ids, members, strict=True):
            if member.id != identity:
                return Failure(reason="superseded")
            groups.append((identity in target.completion, [member]))
    except NoSuchContainer:
        return Failure(reason="superseded")
    return evaluate_groups(
        groups,
        target.max_restarts,
        target.fail_on_exit,
        target.fail_on_unhealthy,
        target.fail_on_restart_budget,
    )


def wait_containers(
    target: ContainerTarget,
    scope: AbstractContextManager[ObservationState],
    poll_interval: float,
) -> Outcome:
    """Wait using Compose's cycle, final recheck, and interruption handling."""
    return wait_groups(lambda: check_containers(target), scope, poll_interval)
