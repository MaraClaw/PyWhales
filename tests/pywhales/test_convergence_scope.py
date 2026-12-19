from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from threading import TIMEOUT_MAX, Event, Thread

import pytest

from pywhales import CancelToken, DockerClient
from pywhales._observation import observation
from pywhales.convergence import (
    Cancelled,
    ComposeTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    Outcome,
    ServiceTarget,
    Success,
    capture_compose,
    wait,
)
from pywhales.convergence._service import ServiceObservation
from pywhales.exceptions import ObservationCancelled, ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import (
    assert_reaped,
    calls_of,
    hang_at,
    inspection,
    track_processes,
)
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    PS,
    A,
    PauseWaits,
    compose_target,
    container,
    pending_target,
    snapshot,
    store_compose,
    use_virtual_clock,
)
from tests.pywhales.convergence_group_fakes import pause_waits as pause_waits


def test_signalled_swarm_pause_ends_at_the_deadline(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._wait as wait_module

    target = pending_target("swarm", fake_cli, policy, tmp_path)
    use_virtual_clock(monkeypatch, pause_waits)
    polls: list[float] = []

    def observe(_: ServiceTarget) -> ServiceObservation:
        polls.append(pause_waits.now)
        return ServiceObservation(True, False, False, False, False, False)

    monkeypatch.setattr(wait_module, "check_service", observe)
    result = wait(
        target, policy=policy, timeout=2, poll_interval=10, cancel=CancelToken()
    )
    assert isinstance(result, Deadline)
    assert polls == [100.0]
    assert pause_waits.timeouts == [2.0]
    assert pause_waits.slept == []


def test_signalled_compose_pause_honors_an_earlier_enclosing_deadline(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._compose as compose_module

    target = pending_target("compose", fake_cli, policy, tmp_path)
    use_virtual_clock(monkeypatch, pause_waits)
    cycles: list[float] = []

    def check(_: ComposeTarget) -> DeadlineDetail:
        cycles.append(pause_waits.now)
        return DeadlineDetail(1, unhealthy_containers=1)

    monkeypatch.setattr(compose_module, "check_compose", check)
    results: list[Outcome] = []
    with (
        pytest.raises(ObservationTimeout),
        observation(policy, deadline=101.5, cancel=CancelToken()),
    ):
        results.append(
            wait(
                target,
                policy=policy,
                timeout=30,
                poll_interval=20,
                cancel=CancelToken(),
            )
        )
    assert results == [Deadline(DeadlineDetail(1, unhealthy_containers=1))]
    assert cycles == [100.0]
    assert pause_waits.timeouts == [1.5]
    assert pause_waits.slept == []


def test_signalled_pause_keeps_a_huge_wait_under_the_os_limit(
    policy: InspectionPolicy, pause_waits: PauseWaits
) -> None:
    import pywhales.convergence._groups as groups_module

    token = CancelToken()
    raised: list[type[Exception]] = []

    def pause() -> None:
        try:
            with observation(policy, cancel=token) as state:
                groups_module._pause(state, 1e300)
        except (ObservationCancelled, OverflowError) as error:
            raised.append(type(error))

    worker = Thread(target=pause)
    worker.start()
    try:
        assert pause_waits.blocked.wait(10)
        token.set()
        worker.join(5)
        assert not worker.is_alive()
    finally:
        token.set()
        worker.join(5)
    assert raised == [ObservationCancelled]
    assert pause_waits.timeouts == [TIMEOUT_MAX]


def test_capture_and_wait_accept_a_cancel_token_and_leave_no_registration(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    token = CancelToken()
    captured = capture_compose(
        fake_cli, ("web",), policy=policy, timeout=5, cancel=token
    )
    assert isinstance(captured, ComposeTarget)
    result = wait(captured, policy=policy, timeout=5, poll_interval=0.01, cancel=token)
    assert result == Success()
    token.set()
    cancelled = capture_compose(
        fake_cli, ("web",), policy=policy, timeout=5, cancel=token
    )
    assert cancelled == Cancelled()
    assert not token._wakers


@pytest.mark.parametrize(
    "health,hung,occurrence,expected",
    [
        ("starting", "listing", 2, None),
        ("starting", "inspect", 3, DeadlineDetail(1, unhealthy_containers=1)),
        ("healthy", "listing", 3, None),
    ],
    ids=["first-listing", "second-inspect", "final-pass"],
)
def test_compose_deadline_reaps_hung_child_and_keeps_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    health: str,
    hung: str,
    occurrence: int,
    expected: DeadlineDetail | None,
) -> None:
    store_compose(tmp_path, snapshot(container(A, health=health)))
    target = compose_target(fake_cli, policy)
    command = PS if hung == "listing" else inspection(A)
    hang_at(tmp_path, command, occurrence)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(expected)
    assert (tmp_path / "started").exists()
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == command
    assert calls_of(tmp_path).count(command) == occurrence


def test_compose_every_launch_runs_under_the_observation_scope(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    from pywhales._observation import get_observation

    cancel = Event()
    scoped: list[bool] = []
    launch = inspect_module.run

    def spy(args: Sequence[object]) -> str:
        state = get_observation()
        scoped.append(
            state is not None
            and state.policy == policy
            and state.deadline is not None
            and cancel in state.cancel_tokens
        )
        return launch(args)

    monkeypatch.setattr(inspect_module, "run", spy)
    store_compose(tmp_path, snapshot(container(A)))
    captured = capture_compose(
        fake_cli, ("web",), policy=policy, timeout=5, cancel=cancel
    )
    assert isinstance(captured, ComposeTarget)
    result = wait(captured, policy=policy, timeout=5, poll_interval=0.01, cancel=cancel)
    assert result == Success()
    assert len(scoped) == len(calls_of(tmp_path)) == 6 and all(scoped)


@pytest.mark.parametrize("limit", ["max_argv_bytes", "max_response_bytes"])
@pytest.mark.parametrize("stage", ["capture", "wait"])
def test_compose_observation_limits_are_failures_with_the_cause(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: str,
    stage: str,
) -> None:
    from pywhales.exceptions import ObservationLimitError

    store_compose(tmp_path, snapshot(container(A)))
    bounded = replace(policy, **{limit: 1})
    if stage == "capture":
        result = capture_compose(fake_cli, ("web",), policy=bounded, timeout=5)
    else:
        target = compose_target(fake_cli, policy)
        result = wait(target, policy=bounded, timeout=5, poll_interval=0.01)
    assert isinstance(result, Failure) and result.reason == "observation"
    assert isinstance(result.cause, ObservationLimitError)
