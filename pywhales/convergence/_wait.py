"""Wait for captured service, stack, Compose, container or node membership."""

import time
from collections.abc import Iterator
from threading import Event
from typing import assert_never

from pydantic import ValidationError

from pywhales._observation import check_observation, observation
from pywhales.client_config import ClientNotFoundError, ParsingError
from pywhales.convergence._capture import positive
from pywhales.convergence._chunks import size_hints
from pywhales.convergence._compose import wait_compose
from pywhales.convergence._container import wait_containers
from pywhales.convergence._generation import same_generation
from pywhales.convergence._groups import pause_on_signal, wakes_on_cancel
from pywhales.convergence._node import wait_nodes
from pywhales.convergence._service import (
    ServiceObservation,
    check_service,
    summarize,
    task_history,
)
from pywhales.convergence._types import (
    Cancelled,
    ComposeTarget,
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    NodeTarget,
    Outcome,
    ServiceTarget,
    StackTarget,
    Success,
)
from pywhales.convergence._walk import inspect_services
from pywhales.convergence._wire import ServiceWire
from pywhales.exceptions import (
    DockerException,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)
from pywhales.inventory import InspectionPolicy


def _observe(
    service: ServiceTarget, snapshots: Iterator[ServiceWire] | None
) -> ServiceObservation | Failure:
    """Check a service from the cycle's next batched snapshot, or inspect it alone."""
    if snapshots is None:
        return check_service(service)
    return check_service(service, next(snapshots))


def wait(
    target: ServiceTarget | StackTarget | ComposeTarget | ContainerTarget | NodeTarget,
    *,
    policy: InspectionPolicy,
    timeout: float,
    poll_interval: float,
    cancel: Event | None = None,
) -> Outcome:
    """Wait for captured service, stack, Compose, container or node membership.

    Service and stack waits list each service's tasks every cycle. Within one call,
    a listed task that can never count again is inspected only once, and a task the
    daemon reports not found when probed alone is skipped for that cycle.

    Within one call, once a multi-ID inspection's reply exceeds the per-response
    limit, later inspections of that kind through the same client plan chunks of
    half as many IDs, down to single probes; nothing carries over to another call.

    Args:
        target: Captured service generation, explicitly fixed stack membership, or
            Compose services, standalone containers, or Swarm nodes. Nodes must be
            ready and active; designated managers must remain reachable managers.
            Compose re-lists the project
            each cycle; standalone targets inspect their fixed IDs: containers
            must be ``running``, not restarting or paused, and ``healthy`` if they
            have a healthcheck; membership or config-hash changes are ``superseded``.
            Completion services instead need every container ``exited`` with code
            0 and not restarting, and fail as ``completion_failed`` on a nonzero
            exit that isn't restarting. A target with ``max_restarts`` also needs
            every long-running container's ``RestartCount`` within that budget.
            With ``fail_on_exit``, an exited non-restarting long-running container
            within that budget fails as ``exited`` instead of blocking.
            With ``fail_on_unhealthy``, a running, unpaused, non-restarting and
            within-budget long-running container reporting unhealthy fails instead.
            With ``fail_on_restart_budget``, a long-running container past the
            budget fails as ``restart_budget_exceeded`` before exit or health checks.
        policy: Required per-launch observation bounds.
        timeout: Positive finite total seconds from entry.
        poll_interval: Positive finite seconds between observations.
        cancel: Optional cancellation event. When it and every enclosing token are
            ``CancelToken`` instances, the pause between polls ends the moment one
            is set; a plain event anywhere in scope is checked in 50 ms slices.

    Returns:
        Success, terminal failure, deadline, or cancellation. Failure causes and
        captured templates may contain confidential wire data. Cleanup can outlast
        the deadline and stops only local CLI processes, not daemon-side work.
        Deadline detail retains only the latest complete cycle after all applicable
        generation rechecks, never a partial cycle or a fresh inspection at expiry.
        Unusable Compose, container or node output is ``malformed`` with no cause.
    """
    positive(timeout)
    positive(poll_interval)
    deadline = time.monotonic() + timeout
    if isinstance(target, ComposeTarget):
        with size_hints():
            return wait_compose(
                target,
                observation(policy, deadline=deadline, cancel=cancel),
                poll_interval,
            )
    if isinstance(target, ContainerTarget):
        with size_hints():
            return wait_containers(
                target,
                observation(policy, deadline=deadline, cancel=cancel),
                poll_interval,
            )
    if isinstance(target, NodeTarget):
        with size_hints():
            return wait_nodes(
                target,
                observation(policy, deadline=deadline, cancel=cancel),
                poll_interval,
            )
    targets = (target,) if isinstance(target, ServiceTarget) else target.services
    current: str | None = None
    last_complete: DeadlineDetail | None = None
    try:
        with (
            observation(policy, deadline=deadline, cancel=cancel) as state,
            task_history(),
            size_hints(),
        ):
            batched = state.policy.max_references > 1
            while True:
                check_observation(state)
                observations: list[ServiceObservation] = []
                snapshots = inspect_services(targets) if batched else None
                for service in targets:
                    check_observation(state)
                    current = service.service_id
                    match _observe(service, snapshots):
                        case Failure() as failure:
                            return failure
                        case ServiceObservation() as checked:
                            observations.append(checked)
                        case unreachable:
                            assert_never(unreachable)
                ready = all(item.ready for item in observations)
                rechecked_updates = 0
                if ready:
                    fences = inspect_services(targets)
                    for service in targets:
                        current = service.service_id
                        latest = next(fences)
                        if not same_generation(service, latest):
                            return Failure(
                                reason="superseded", service_id=service.service_id
                            )
                        update = (
                            latest.update.state if latest.update is not None else None
                        )
                        if service.mode in {"replicated_job", "global_job"}:
                            update = None
                        if update in {
                            "paused",
                            "rollback_started",
                            "rollback_paused",
                            "rollback_completed",
                            "failed",
                        }:
                            return Failure(
                                reason="update_failed",
                                service_id=service.service_id,
                                state=update,
                            )
                        if update not in {None, "updating", "completed"}:
                            return Failure(
                                reason="malformed",
                                service_id=service.service_id,
                            )
                        if update == "updating":
                            ready = False
                            rechecked_updates += 1
                check_observation(state)
                last_complete = summarize(observations, rechecked_updates)
                if ready:
                    return Success()
                if wakes_on_cancel(state):
                    pause_on_signal(state, poll_interval)
                    continue
                next_poll = time.monotonic() + poll_interval
                while time.monotonic() < next_poll:
                    check_observation(state)
                    remaining = min(
                        next_poll - time.monotonic(), deadline - time.monotonic(), 0.05
                    )
                    if cancel is None:
                        time.sleep(max(0, remaining))
                    else:
                        cancel.wait(max(0, remaining))
    except ObservationCancelled:
        return Cancelled()
    except ObservationTimeout:
        return Deadline(last_complete)
    except (
        DockerException,
        ObservationLimitError,
        OSError,
        ClientNotFoundError,
        ParsingError,
        ValidationError,
        ValueError,
    ) as error:
        return Failure(reason="observation", service_id=current, cause=error)
