import json
import os
import select
from collections.abc import Iterator, Sequence
from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from threading import Event, Thread
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales._observation import ObservationState
from pywhales.convergence import (
    Cancelled,
    ComposeTarget,
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    Outcome,
    capture_compose,
    capture_containers,
    wait,
)
from pywhales.exceptions import ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import (
    assert_reaped,
    calls_of,
    inspection,
    track_processes,
)
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    A,
    B,
    container,
    snapshot,
    standalone,
    store_compose,
    store_standalone,
)


def test_standalone_final_pass_must_stay_ready(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    ready = standalone(A, health="healthy")
    unhealthy = standalone(A, health="unhealthy")
    store_standalone(tmp_path, {A: [[ready], [ready], [unhealthy]]})
    target = capture_containers(fake_cli, (A,), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(1, unhealthy_containers=1)
    )


@pytest.mark.parametrize("value", [None, "1", True, -1])
def test_standalone_enabled_restart_budget_rejects_malformed_counts(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, value: object
) -> None:
    member = standalone(A)
    member["RestartCount"] = value
    store_standalone(tmp_path, {A: [[member]]})
    assert capture_containers(
        fake_cli, (A,), max_restarts=1, policy=policy, timeout=5
    ) == Failure(reason="malformed")


def test_standalone_deadline_discards_partial_later_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._container as container_module
    import pywhales.convergence._groups as groups_module
    from pywhales.client_config import ClientConfig
    from pywhales.convergence._wire import StandaloneContainerWire

    first = standalone(A, health="starting")
    second = standalone(B)
    store_standalone(tmp_path, {A: [[first]], B: [[second]]})
    target = capture_containers(fake_cli, (A, B), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)
    inspect = container_module.inspect_standalones
    inspections = 0

    def expire_during_second_cycle(
        config: ClientConfig, identities: Sequence[str]
    ) -> Iterator[StandaloneContainerWire]:
        nonlocal inspections
        for member in inspect(config, identities):
            inspections += 1
            if inspections == 4:
                raise ObservationTimeout()
            yield member

    monkeypatch.setattr(
        container_module, "inspect_standalones", expire_during_second_cycle
    )
    monkeypatch.setattr(groups_module, "_pause", lambda state, interval: None)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(2, unhealthy_containers=1)
    )


def test_standalone_cancellation_reaps_hung_inspection(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    member = standalone(A)
    store_standalone(tmp_path, {A: [[member]]})
    target = capture_containers(fake_cli, (A,), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)
    fifo = tmp_path / "notification"
    os.mkfifo(fifo)
    data = json.loads((tmp_path / "data.json").read_text())
    data["hang_at"] = {"args": inspection(A), "occurrence": 2, "notify": str(fifo)}
    (tmp_path / "data.json").write_text(json.dumps(data))
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[Outcome] = []
    descriptor = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=policy, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    try:
        worker.start()
        ready, _, _ = select.select([descriptor], [], [], 10)
        assert ready and os.read(descriptor, 32) == b"started"
    finally:
        cancel.set()
        worker.join(5)
        os.close(descriptor)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("exit_code", [0, 137])
@pytest.mark.parametrize("confirming", [False, True])
def test_fail_on_exit_observes_first_or_confirming_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    exit_code: int,
    confirming: bool,
) -> None:
    ready = container(A)
    exited = container(A, status="exited", exit_code=exit_code)
    stages = [ready, ready, exited] if confirming else [ready, exited]
    if kind == "compose":
        store_compose(tmp_path, *(snapshot(stage) for stage in stages))
        target = capture_compose(
            fake_cli, ("web",), fail_on_exit=True, policy=policy, timeout=5
        )
    else:
        store_standalone(tmp_path, {A: [[stage] for stage in stages]})
        target = capture_containers(
            fake_cli, (A,), fail_on_exit=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_exit is True
    attribute = next(
        field.name for field in fields(target) if field.name == "fail_on_exit"
    )
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, False)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="exited")
    assert isinstance(result, Failure) and result.cause is None
    assert len([call for call in calls_of(tmp_path) if call == inspection(A)]) == len(
        stages
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("invalid", [0, 1, None, "true", [], 1.0])
def test_fail_on_exit_rejects_non_bool_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    invalid: object,
) -> None:
    value: Any = invalid
    with pytest.raises(ValueError):
        if kind == "compose":
            capture_compose(
                fake_cli, ("web",), fail_on_exit=value, policy=policy, timeout=5
            )
        else:
            capture_containers(
                fake_cli, (A,), fail_on_exit=value, policy=policy, timeout=5
            )
    assert not (tmp_path / "calls").exists()
