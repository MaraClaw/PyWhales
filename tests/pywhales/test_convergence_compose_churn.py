import time
from pathlib import Path
from threading import Event, Thread
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Cancelled,
    Deadline,
    DeadlineDetail,
    Failure,
    capture_compose,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import (
    assert_reaped,
    calls_of,
    hang_at,
    inspection,
    listings,
    track_processes,
)
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    HELPER,
    LATE_HELPER,
    PS,
    WEB_PAIR,
    WEB_PAIR_VANISHING,
    A,
    B,
    also_listing,
    compose_target,
    container,
    snapshot,
    store_compose,
    with_errors,
)
from tests.pywhales.convergence_swarm_fakes import (
    CONTAINER,
    batched,
    launches,
    outcome_shape,
)

CONNECT_FAILED = "Cannot connect to the Docker daemon. Is the docker daemon running?\n"


FAILS_CLOSED = {
    "capture": ("observation", "NoSuchContainer"),
    "wait": ("superseded", None),
}


def either_stage(kind: tuple[str, str | None]) -> dict[str, tuple[str, str | None]]:
    return {"capture": kind, "wait": kind}


def outcome_at(
    stage: str,
    client: DockerClient,
    policy: InspectionPolicy,
    path: Path,
    *scripted: dict[str, Any],
) -> object:
    """Capture, or wait on a captured web pair, over the scripted listings."""
    if stage == "capture":
        store_compose(path, *scripted)
        return capture_compose(client, ("web",), policy=policy, timeout=5)
    store_compose(path, WEB_PAIR)
    target = compose_target(client, policy)
    store_compose(path, *scripted)
    return wait(target, policy=policy, timeout=5, poll_interval=0.01)


def failure_kind(result: object) -> tuple[str, str | None]:
    assert isinstance(result, Failure)
    cause = result.cause
    return result.reason, None if cause is None else type(cause).__name__


# Inspect launches per limit: a failed batch (limit 3 only) plus one single probe
# per listed container, doubled only when the fresh listing doesn't repeat the ID.
CHURN = [
    pytest.param(WEB_PAIR_VANISHING, {1: 3, 3: 4}, id="listed-again"),
    pytest.param(also_listing(WEB_PAIR, LATE_HELPER), {1: 6, 3: 8}, id="another"),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("second,launched", CHURN)
def test_compose_persistent_churn_fails_closed_after_one_relist(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: str,
    second: dict[str, Any],
    launched: dict[int, int],
) -> None:
    shapes: list[tuple[object, ...]] = []
    for limit in (1, 3):
        result = outcome_at(
            stage,
            fake_cli,
            batched(policy, limit),
            tmp_path,
            WEB_PAIR_VANISHING,
            second,
        )
        shapes.append(outcome_shape(result))
        assert failure_kind(result) == FAILS_CLOSED[stage]
        assert listings(tmp_path) == 2
        assert len(launches(tmp_path, CONTAINER)) == launched[limit]
    assert shapes[0] == shapes[1]


UNRELATED = [
    pytest.param(
        (with_errors(WEB_PAIR_VANISHING, {HELPER: CONNECT_FAILED}),),
        1,
        either_stage(("observation", "DockerException")),
        id="transport",
    ),
    pytest.param(
        (
            with_errors(
                WEB_PAIR_VANISHING, {HELPER: f"Error: No such container: {A}\n"}
            ),
        ),
        1,
        FAILS_CLOSED,
        id="other-container",
    ),
    pytest.param(
        (
            with_errors(
                WEB_PAIR_VANISHING,
                {HELPER: f"Error: No such container: {HELPER}\nretry later\n"},
            ),
        ),
        1,
        FAILS_CLOSED,
        id="trailing-text",
    ),
    pytest.param(
        ({**WEB_PAIR_VANISHING, "raw": {HELPER: "not json"}},),
        1,
        either_stage(("malformed", None)),
        id="malformed",
    ),
    pytest.param(
        (WEB_PAIR_VANISHING, with_errors(WEB_PAIR, {A: CONNECT_FAILED})),
        2,
        either_stage(("observation", "DockerException")),
        id="transport-in-recheck",
    ),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("scripted,listed,expected", UNRELATED)
def test_compose_recheck_leaves_other_failures_unchanged(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: str,
    scripted: tuple[dict[str, Any], ...],
    listed: int,
    expected: dict[str, tuple[str, str | None]],
) -> None:
    shapes: list[tuple[object, ...]] = []
    for limit in (1, 3):
        result = outcome_at(
            stage, fake_cli, batched(policy, limit), tmp_path, *scripted
        )
        shapes.append(outcome_shape(result))
        assert failure_kind(result) == expected[stage]
        assert listings(tmp_path) == listed
    assert shapes[0] == shapes[1]


@pytest.mark.parametrize(
    "limit,hung,occurrence",
    [
        (1, PS, 2),
        (3, PS, 2),
        (1, inspection(A), 2),
        (3, [*CONTAINER, A, B], 1),
    ],
    ids=["listing", "listing-batched", "inspect", "inspect-batched"],
)
def test_compose_cancellation_reaps_a_hung_recheck(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    limit: int,
    hung: list[str],
    occurrence: int,
) -> None:
    sized = batched(policy, limit)
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, sized)
    store_compose(tmp_path, WEB_PAIR_VANISHING, WEB_PAIR)
    hang_at(tmp_path, hung, occurrence)
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[object] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=sized, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    worker.start()
    end = time.monotonic() + 10
    while (
        worker.is_alive()
        and not (tmp_path / "started").exists()
        and time.monotonic() < end
    ):
        Event().wait(0.01)
    assert (tmp_path / "started").exists()
    cancel.set()
    worker.join(5)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == hung
    assert calls_of(tmp_path).count(hung) == occurrence


def test_compose_deadline_in_a_recheck_keeps_the_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    starting = snapshot(container(A, health="starting"), container(B))
    store_compose(tmp_path, starting)
    target = compose_target(fake_cli, policy)
    store_compose(tmp_path, starting, also_listing(starting), starting)
    hang_at(tmp_path, PS, 3)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(
        DeadlineDetail(captured_services=1, unhealthy_containers=1)
    )
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == PS
