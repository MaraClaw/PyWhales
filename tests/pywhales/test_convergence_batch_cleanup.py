import time
from collections.abc import Sequence
from pathlib import Path
from threading import Event, Thread
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Cancelled,
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Success,
    capture_containers,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import (
    assert_reaped,
    calls_of,
    hang_at,
    track_processes,
)
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    A,
    B,
    C,
    compose_target,
    container,
    snapshot,
    standalone,
    store_compose,
    store_standalone,
)
from tests.pywhales.convergence_swarm_fakes import (
    CONTAINER,
    batched,
    container_set,
    launches,
    many,
    outcome_shape,
)


def test_every_chunk_launch_is_preceded_by_an_observation_checkpoint(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    import pywhales.convergence._walk as walk_module

    store_compose(tmp_path, container_set(many(5)))
    target = compose_target(fake_cli, batched(policy, 2))
    events: list[str] = []
    launch, check = inspect_module.run, walk_module.check_observation

    def spy_run(args: Sequence[object]) -> str:
        events.append("inspect" if "--type" in args else "other")
        return launch(args)

    def spy_check() -> None:
        events.append("check")
        check()

    monkeypatch.setattr(inspect_module, "run", spy_run)
    monkeypatch.setattr(walk_module, "check_observation", spy_check)
    result = wait(target, policy=batched(policy, 2), timeout=5, poll_interval=0.01)
    assert result == Success()
    inspections = [index for index, event in enumerate(events) if event == "inspect"]
    assert len(inspections) == 6
    assert all(events[index - 1] == "check" for index in inspections)


@pytest.mark.parametrize(
    "health,occurrence,expected",
    [
        ("healthy", 2, None),
        ("starting", 3, DeadlineDetail(1, unhealthy_containers=1)),
    ],
    ids=["first-pass", "second-cycle"],
)
def test_deadline_reaps_a_hung_batch_and_keeps_the_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    health: str,
    occurrence: int,
    expected: DeadlineDetail | None,
) -> None:
    store_compose(tmp_path, snapshot(container(A, health=health), container(B)))
    target = compose_target(fake_cli, batched(policy, 2))
    chunk = [*CONTAINER, A, B]
    hang_at(tmp_path, chunk, occurrence)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=batched(policy, 2), timeout=1.5, poll_interval=0.01)
    assert result == Deadline(expected)
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == chunk
    assert calls_of(tmp_path).count(chunk) == occurrence


def test_cancellation_reaps_a_hung_batch_without_reprobing(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_compose(tmp_path, snapshot(container(A), container(B)))
    size_two = batched(policy, 2)
    target = compose_target(fake_cli, size_two)
    chunk = [*CONTAINER, A, B]
    hang_at(tmp_path, chunk, 2)
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[object] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=size_two, timeout=30, poll_interval=1, cancel=cancel)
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
    assert calls_of(tmp_path)[-1] == chunk and calls_of(tmp_path).count(chunk) == 2


def test_standalone_checks_fixed_ids_in_chunks_but_resolves_references_singly(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ids = many(5)
    named = standalone(ids[0])
    named["Name"] = "/db"
    entries = {identity: [[standalone(identity)]] for identity in ids}
    store_standalone(tmp_path, {**entries, "db": [[named]]})
    size_two = batched(policy, 2)
    references = ("db", *ids[1:])
    target = capture_containers(fake_cli, references, policy=size_two, timeout=5)
    assert isinstance(target, ContainerTarget) and target.container_ids == tuple(ids)
    assert launches(tmp_path, CONTAINER) == [[*CONTAINER, item] for item in references]
    (tmp_path / "calls").unlink()
    assert wait(target, policy=size_two, timeout=5, poll_interval=0.01) == Success()
    chunks = [[*CONTAINER, *ids[0:2]], [*CONTAINER, *ids[2:4]], [*CONTAINER, ids[4]]]
    assert launches(tmp_path, CONTAINER) == chunks * 2


def corrupt_standalone(identity: str) -> dict[str, Any]:
    wire = standalone(identity)
    del wire["State"]
    return wire


STANDALONE_FALLBACKS = [
    pytest.param(None, 3, id="vanished"),
    pytest.param([standalone(C)], 3, id="recreated-as-another-id"),
    pytest.param([corrupt_standalone(B)], 2, id="corrupt-item"),
]


@pytest.mark.parametrize("later,expected", STANDALONE_FALLBACKS)
def test_standalone_batch_failures_match_single_probes_in_target_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    later: list[dict[str, Any]] | None,
    expected: int,
) -> None:
    entries: dict[str, list[Any]] = {
        identity: [[standalone(identity)]] for identity in (A, B, C)
    }
    entries[B] = [[standalone(B)], later]
    shapes: list[tuple[object, ...]] = []
    counts: list[int] = []
    for limit in (1, 3):
        store_standalone(tmp_path, entries)
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        target = capture_containers(fake_cli, (A, B, C), policy=run_policy, timeout=5)
        assert isinstance(target, ContainerTarget)
        result = wait(target, policy=run_policy, timeout=5, poll_interval=0.01)
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, CONTAINER)) - 3)
    assert shapes[0] == shapes[1]
    assert counts[1] == expected
