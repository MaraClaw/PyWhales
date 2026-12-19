"""Evaluate grouped containers and poll them until a complete cycle settles.

Compose services are groups and each standalone container is a singleton group, so
Compose and standalone targets share these readiness rules and the polling loop.
"""

import time
from collections.abc import Callable, Iterable
from contextlib import AbstractContextManager
from threading import TIMEOUT_MAX, Event

from pydantic import ValidationError

from pywhales._observation import (
    ObservationState,
    cancel_wakeups,
    check_observation,
    needs_cancel_poll,
)
from pywhales.client_config import ClientNotFoundError, ParsingError
from pywhales.convergence._types import (
    Cancelled,
    Deadline,
    DeadlineDetail,
    Failure,
    Outcome,
    Success,
)
from pywhales.convergence._wire import ContainerWire, StandaloneContainerWire
from pywhales.exceptions import (
    DockerException,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)

SLEEP_SLICE = 0.05


INTERRUPTIONS = (
    ObservationCancelled,
    ObservationTimeout,
    ValidationError,
    ParsingError,
    DockerException,
    ObservationLimitError,
    OSError,
    ClientNotFoundError,
    ValueError,
)


def outcome(
    error: Exception, last: DeadlineDetail | None
) -> Cancelled | Deadline | Failure:
    """Map an interruption to its outcome without keeping malformed input."""
    match error:
        case ObservationCancelled():
            return Cancelled()
        case ObservationTimeout():
            return Deadline(last)
        case ValidationError() | ParsingError():
            return Failure(reason="malformed")
        case _:
            return Failure(reason="observation", cause=error)


def restarts(container: ContainerWire | StandaloneContainerWire) -> int:
    """Return Docker's top-level ``RestartCount``, which must be a real integer."""
    count = container.restart_count
    if type(count) is not int or count < 0:
        raise ParsingError("Invalid restart count")
    return count


def _affected(
    groups: Iterable[list[ContainerWire | StandaloneContainerWire]],
    blocked: Callable[[ContainerWire | StandaloneContainerWire], bool],
) -> int:
    return sum(any(map(blocked, group)) for group in groups)


def _finished(container: ContainerWire | StandaloneContainerWire) -> bool:
    state = container.state
    return state.status == "exited" and state.exit_code == 0 and not state.restarting


def _failed(container: ContainerWire | StandaloneContainerWire) -> bool:
    state = container.state
    return state.status == "exited" and state.exit_code != 0 and not state.restarting


def evaluate_groups(
    groups: list[tuple[bool, list[ContainerWire | StandaloneContainerWire]]],
    budget: int | None,
    fail_on_exit: bool,
    fail_on_unhealthy: bool,
    fail_on_restart_budget: bool,
) -> DeadlineDetail | Failure:
    """Evaluate grouped containers using the shared Compose readiness rules."""
    completion = [group for done, group in groups if done]
    if any(_failed(container) for group in completion for container in group):
        return Failure(reason="completion_failed")
    running = [group for done, group in groups if not done]
    over_budget = 0
    if budget is not None:
        counts = [[restarts(container) for container in group] for group in running]
        over_budget = sum(any(count > budget for count in group) for group in counts)
    if fail_on_restart_budget and over_budget:
        return Failure(reason="restart_budget_exceeded")
    if fail_on_exit and any(
        container.state.status == "exited"
        and not container.state.restarting
        and (budget is None or restarts(container) <= budget)
        for group in running
        for container in group
    ):
        return Failure(reason="exited")
    if fail_on_unhealthy and any(
        container.state.status == "running"
        and not container.state.paused
        and not container.state.restarting
        and (budget is None or restarts(container) <= budget)
        and container.state.health is not None
        and container.state.health.status == "unhealthy"
        for group in running
        for container in group
    ):
        return Failure(reason="unhealthy")
    return DeadlineDetail(
        captured_services=len(groups),
        non_running_containers=_affected(
            running, lambda container: container.state.status != "running"
        ),
        restarting_containers=_affected(
            running, lambda container: container.state.restarting
        ),
        paused_containers=_affected(running, lambda container: container.state.paused),
        unhealthy_containers=_affected(
            running,
            lambda container: (
                (container.config.healthcheck and container.state.health is None)
                or (
                    container.state.health is not None
                    and container.state.health.status != "healthy"
                )
            ),
        ),
        unfinished_completion_containers=_affected(
            completion, lambda container: not _finished(container)
        ),
        restart_budget_exceeded_containers=over_budget,
    )


def _settled(cycle: DeadlineDetail | Failure) -> bool:
    return isinstance(cycle, DeadlineDetail) and cycle == DeadlineDetail(
        cycle.captured_services
    )


def wakes_on_cancel(state: ObservationState) -> bool:
    """Return whether every active token can signal a pause, so none needs slices.

    A scope with no token or any plain event keeps the timed ``SLEEP_SLICE`` checks.
    """
    return bool(state.cancel_tokens) and not needs_cancel_poll(state.cancel_tokens)


def _pause_end(state: ObservationState, interval: float) -> float:
    """Return the monotonic time of the next poll, capped at the effective deadline."""
    end = time.monotonic() + interval
    return end if state.deadline is None else min(end, state.deadline)


def pause_on_signal(state: ObservationState, interval: float) -> None:
    """Block until the next poll, the effective deadline or any active token fires.

    Only for a scope where ``wakes_on_cancel`` is true. Every token is registered
    before the first check, so a set that lands after the check still ends the wait.
    The caller's next checkpoint reports cancellation before the deadline, as the
    sliced pause does.

    Args:
        state: The enclosing observation, whose tokens and deadline bound the pause.
        interval: Positive finite seconds to the next poll.

    Raises:
        ObservationCancelled: If an active token is set.
    """
    end = _pause_end(state, interval)
    signalled = Event()
    with cancel_wakeups(state.cancel_tokens, signalled.set):
        while (now := time.monotonic()) < end:
            signalled.clear()
            check_observation(state)
            # A wait beyond the OS primitive's limit resumes in the next pass.
            signalled.wait(min(end - now, TIMEOUT_MAX))


def _pause(state: ObservationState, interval: float) -> None:
    """Wait for the next poll, noticing cancellation and expiry promptly.

    Block on the tokens themselves when each one can signal; otherwise sleep in
    short slices and check the observation each time.
    """
    if wakes_on_cancel(state):
        pause_on_signal(state, interval)
        return
    end = _pause_end(state, interval)
    while (now := time.monotonic()) < end:
        check_observation(state)
        time.sleep(min(end - now, SLEEP_SLICE))


def wait_groups(
    check: Callable[[], DeadlineDetail | Failure],
    scope: AbstractContextManager[ObservationState],
    poll_interval: float,
) -> Outcome:
    """Run complete cycles and a final all-clear under the shared clock."""
    last_complete: DeadlineDetail | None = None
    try:
        with scope as state:
            while True:
                check_observation(state)
                cycle = check()
                if _settled(cycle):
                    cycle = check()
                if isinstance(cycle, Failure):
                    return cycle
                check_observation(state)
                last_complete = cycle
                if _settled(cycle):
                    return Success()
                _pause(state, poll_interval)
    except INTERRUPTIONS as error:
        return outcome(error, last_complete)
