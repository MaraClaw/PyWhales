"""Capture Compose services and standalone containers within a bounded observation."""

import time
from threading import Event

from pywhales._observation import observation
from pywhales.convergence._capture import positive
from pywhales.convergence._compose import Selection, capture_project, validate_selection
from pywhales.convergence._container import capture_selected
from pywhales.convergence._types import (
    Cancelled,
    ComposeTarget,
    ContainerTarget,
    Deadline,
    Failure,
)
from pywhales.docker_client import DockerClient
from pywhales.inventory import InspectionPolicy


def capture_compose(
    client: DockerClient,
    services: tuple[str, ...],
    *,
    completion_services: tuple[str, ...] = (),
    max_restarts: int | None = None,
    fail_on_exit: bool = False,
    fail_on_unhealthy: bool = False,
    fail_on_restart_budget: bool = False,
    policy: InspectionPolicy,
    timeout: float,
    cancel: Event | None = None,
) -> ComposeTarget | Failure | Deadline | Cancelled:
    """Capture selected services of the client's configured Compose project.

    Records each service's full container IDs and ``com.docker.compose.config-hash``
    label from a listing that includes stopped containers, ignoring one-off
    ``compose run`` containers. The client's project, files and profiles select the
    project. A hash doesn't cover replica count; the fixed container IDs do, so a
    later scale-up or recreate reads as ``superseded``.

    Args:
        client: Client whose configuration selects the Compose project.
        services: Explicit, distinct service names; never inferred by discovery.
            A service not marked as a completion service is long-running: its
            containers must be ``running``, so an exited one-shot blocks ``wait``
            by default.
        completion_services: Distinct names, a subset of ``services``, that are
            expected to run once and exit. Such a service is done when every
            captured container is ``exited`` with code 0 and not restarting, and a
            container that exited nonzero and isn't restarting ends ``wait`` with
            ``completion_failed``. Fixed at capture, unlike discovery.
        max_restarts: ``None`` (default) leaves Docker's ``RestartCount`` unchecked.
            A nonnegative integer, never a bool, fixes a restart budget into the
            target: each long-running container's current ``RestartCount`` must be
            at most this, in every cycle and the final pass, and a service above it
            stays unsettled even while running and healthy. The counter isn't
            assumed monotonic, so a later within-budget reading clears the blocker.
            Completion services ignore it. A missing, negative or non-integer
            count on an enabled long-running container is ``malformed``.
        fail_on_exit: Fail on a non-restarting long-running container's exit,
            regardless of exit code, unless it exceeds its restart budget.
        fail_on_unhealthy: Fail on an eligible running container reporting unhealthy.
        fail_on_restart_budget: Fail with ``restart_budget_exceeded`` when a
            long-running container's ``RestartCount`` exceeds ``max_restarts``.
            Requires ``max_restarts``; completion services never trigger it.
        policy: Required observation limits.
        timeout: Positive finite total seconds for capture.
        cancel: Optional cancellation event.

    Returns:
        A target; ``unsupported`` if a selected service has no containers or its
        containers carry different config hashes; ``malformed`` for unusable CLI
        output; or another typed failure, deadline, or cancellation outcome.

    Raises:
        ValueError: If the timeout is invalid, services isn't a nonempty tuple of
            distinct nonempty names, completion_services isn't a tuple of distinct
            selected names, max_restarts isn't ``None`` or a nonnegative integer,
            a failure policy isn't a bool, fail_on_restart_budget is enabled
            without max_restarts, or the client is in dry-run mode.
    """
    positive(timeout)
    selection = Selection(
        services,
        completion_services,
        max_restarts,
        fail_on_exit,
        fail_on_unhealthy,
        fail_on_restart_budget,
    )
    validate_selection(client.client_config, selection)
    scope = observation(policy, deadline=time.monotonic() + timeout, cancel=cancel)
    return capture_project(client.client_config, selection, scope)


def capture_containers(
    client: DockerClient,
    references: tuple[str, ...],
    *,
    completion: tuple[str, ...] = (),
    max_restarts: int | None = None,
    fail_on_exit: bool = False,
    fail_on_unhealthy: bool = False,
    fail_on_restart_budget: bool = False,
    policy: InspectionPolicy,
    timeout: float,
    cancel: Event | None = None,
) -> ContainerTarget | Failure | Deadline | Cancelled:
    """Capture fixed standalone container IDs without modifying daemon state.

    Args:
        client: Client selecting the daemon; dry-run configurations are rejected.
        references: Nonempty tuple of distinct container names or ID prefixes.
        completion: Distinct selected references expected to exit successfully.
        max_restarts: Optional nonnegative restart budget for long-running members.
        fail_on_exit: Fail on a non-restarting long-running container's exit,
            regardless of exit code, unless it exceeds its restart budget.
        fail_on_unhealthy: Fail on an eligible running container reporting unhealthy.
        fail_on_restart_budget: Fail with ``restart_budget_exceeded`` when a
            long-running member's ``RestartCount`` exceeds ``max_restarts``.
            Requires ``max_restarts``; completion members never trigger it.
        policy: Required observation limits.
        timeout: Positive finite total seconds for capture.
        cancel: Optional cancellation event.

    Returns:
        A fixed target, or a typed failure, deadline, or cancellation outcome.

    Raises:
        ValueError: If the timeout, selection, restart budget, flag, or client is invalid.
    """
    positive(timeout)
    selection = Selection(
        references,
        completion,
        max_restarts,
        fail_on_exit,
        fail_on_unhealthy,
        fail_on_restart_budget,
    )
    validate_selection(client.client_config, selection)
    scope = observation(policy, deadline=time.monotonic() + timeout, cancel=cancel)
    return capture_selected(client.client_config, selection, scope)
