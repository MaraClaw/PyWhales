import time
from contextlib import suppress
from pathlib import Path
from threading import Event, Thread
from types import SimpleNamespace

import pytest

from pywhales import CancelToken, DockerClient
from pywhales._observation import observation
from pywhales.convergence import Cancelled, Outcome, wait
from pywhales.exceptions import ObservationCancelled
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


@pytest.mark.parametrize("command", ["listing", "inspect"])
def test_compose_cancellation_reaps_hung_child(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    target = compose_target(fake_cli, policy)
    hung = PS if command == "listing" else inspection(A)
    hang_at(tmp_path, hung, 2)
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[object] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=policy, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    worker.start()
    end = time.monotonic() + 10
    while not (tmp_path / "started").exists() and time.monotonic() < end:
        Event().wait(0.01)
    assert (tmp_path / "started").exists()
    cancel.set()
    worker.join(5)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == hung


def test_compose_cancel_is_noticed_within_sleep_slices(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    store_compose(tmp_path, snapshot(container(A, health="starting")))
    target = compose_target(fake_cli, policy)
    cancel = Event()
    slices: list[float] = []

    def sleep(seconds: float) -> None:
        slices.append(seconds)
        cancel.set()

    clock = SimpleNamespace(monotonic=time.monotonic, sleep=sleep)
    monkeypatch.setattr(groups_module, "time", clock)
    result = wait(target, policy=policy, timeout=30, poll_interval=20, cancel=cancel)
    assert result == Cancelled()
    assert slices == [0.05]


@pytest.mark.parametrize("kind", ["compose", "swarm"])
@pytest.mark.parametrize("fire", ["own", "enclosing"])
def test_pause_blocks_until_any_cancel_token_signals(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    kind: str,
    fire: str,
) -> None:
    target = pending_target(kind, fake_cli, policy, tmp_path)
    own, enclosing = CancelToken(), CancelToken()
    results: list[Outcome] = []

    def run() -> None:
        with suppress(ObservationCancelled), observation(policy, cancel=enclosing):
            results.append(
                wait(target, policy=policy, timeout=30, poll_interval=20, cancel=own)
            )

    worker = Thread(target=run)
    worker.start()
    try:
        assert pause_waits.blocked.wait(10)
        (own if fire == "own" else enclosing).set()
        worker.join(5)
        assert not worker.is_alive()
    finally:
        own.set()
        enclosing.set()
        worker.join(5)
    assert results == [Cancelled()]
    (timeout,) = pause_waits.timeouts
    assert timeout is not None and timeout > 10
    assert not own._wakers and not enclosing._wakers


def test_a_plain_event_in_scope_keeps_the_timer_slices(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    target = pending_target("compose", fake_cli, policy, tmp_path)
    plain = Event()
    slices: list[float] = []

    def sleep(seconds: float) -> None:
        slices.append(seconds)
        plain.set()

    clock = SimpleNamespace(monotonic=time.monotonic, sleep=sleep)
    monkeypatch.setattr(groups_module, "time", clock)
    results: list[Outcome] = []
    with pytest.raises(ObservationCancelled), observation(policy, cancel=plain):
        results.append(
            wait(
                target,
                policy=policy,
                timeout=30,
                poll_interval=20,
                cancel=CancelToken(),
            )
        )
    assert results == [Cancelled()]
    assert slices == [0.05]
    assert pause_waits.timeouts == []


def test_pause_without_a_token_keeps_the_timer_slices(
    policy: InspectionPolicy,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    use_virtual_clock(monkeypatch, pause_waits)
    with observation(policy) as state:
        groups_module._pause(state, 0.2)
    assert pause_waits.timeouts == []
    assert len(pause_waits.slept) >= 4
    assert max(pause_waits.slept) <= groups_module.SLEEP_SLICE
    assert sum(pause_waits.slept) == pytest.approx(0.2)
