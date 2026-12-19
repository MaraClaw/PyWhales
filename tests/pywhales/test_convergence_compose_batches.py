from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import ComposeTarget, Failure, Success, capture_compose, wait
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import listings
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    A,
    B,
    C,
    compose_target,
    container,
    store_compose,
)
from tests.pywhales.convergence_swarm_fakes import (
    CONTAINER,
    batched,
    container_set,
    launches,
    many,
    outcome_shape,
    reply_size,
    shape_of,
)


def test_compose_inspects_containers_in_chunks_each_pass(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ids = many(5)
    store_compose(tmp_path, container_set(many(5)))
    chunks = [[*CONTAINER, *ids[0:2]], [*CONTAINER, *ids[2:4]], [*CONTAINER, ids[4]]]
    target = compose_target(fake_cli, batched(policy, 2))
    assert launches(tmp_path, CONTAINER) == chunks
    (tmp_path / "calls").unlink()
    result = wait(target, policy=batched(policy, 2), timeout=5, poll_interval=0.01)
    assert result == Success()
    assert listings(tmp_path) == 2
    assert launches(tmp_path, CONTAINER) == chunks * 2


def mismatched_id(bad: dict[str, Any]) -> None:
    bad["containers"][B]["Id"] = "z" * 64


def vanished_last(bad: dict[str, Any]) -> None:
    del bad["containers"][C]


def corrupt_middle(bad: dict[str, Any]) -> None:
    del bad["containers"][B]["State"]


def junk_reply(bad: dict[str, Any]) -> None:
    bad["raw"] = {B: "not json"}


def vanished_then_corrupt(bad: dict[str, Any]) -> None:
    del bad["containers"][A]
    corrupt_middle(bad)


def corrupt_then_vanished(bad: dict[str, Any]) -> None:
    corrupt_middle(bad)
    vanished_last(bad)


COMPOSE_FALLBACKS = [
    pytest.param(mismatched_id, 3, id="identity-mismatch"),
    pytest.param(vanished_last, 4, id="vanished"),
    pytest.param(corrupt_middle, 2, id="corrupt-item"),
    pytest.param(junk_reply, 3, id="junk-reply"),
    pytest.param(vanished_then_corrupt, 2, id="vanished-then-corrupt"),
    pytest.param(corrupt_then_vanished, 3, id="corrupt-then-vanished"),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("mutate,expected", COMPOSE_FALLBACKS)
def test_compose_batch_failures_match_single_probes_in_listing_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mutate: Callable[[dict[str, Any]], None],
    expected: int,
    stage: str,
) -> None:
    shapes: list[tuple[object, ...]] = []
    counts: list[int] = []
    for limit in (1, 3):
        bad = container_set([A, B, C])
        mutate(bad)
        if stage == "capture":
            store_compose(tmp_path, bad)
            result = capture_compose(
                fake_cli, ("web",), policy=batched(policy, limit), timeout=5
            )
        else:
            store_compose(tmp_path, container_set([A, B, C]))
            target = compose_target(fake_cli, policy)
            store_compose(tmp_path, bad)
            result = wait(
                target, policy=batched(policy, limit), timeout=5, poll_interval=0.01
            )
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, CONTAINER)))
    assert shapes[0] == shapes[1]
    assert counts[1] == expected
    if stage == "wait":
        assert shapes[0][0] in {"malformed", "superseded"} and shapes[0][2] is None
    else:
        assert shapes[0][0] in {"malformed", "observation"}


def test_compose_response_over_the_limit_falls_back_to_single_probes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ids = many(3)
    store_compose(tmp_path, container_set(ids))
    target = compose_target(fake_cli, policy)
    (tmp_path / "calls").unlink()
    tight = batched(policy, 3, max_response_bytes=reply_size(container(ids[0])) + 40)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    singles = [[*CONTAINER, identity] for identity in ids]
    assert launches(tmp_path, CONTAINER) == [[*CONTAINER, *ids], *singles, *singles]


@pytest.mark.parametrize("ending", ["success", "failure"])
def test_overflowed_batch_is_probed_again_only_by_the_next_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, ending: str
) -> None:
    ids = many(3)
    failing = ending == "failure"
    scripted = container_set(ids)
    if failing:
        scripted["containers"][ids[1]]["State"]["Status"] = "exited"
    store_compose(tmp_path, scripted)
    target = capture_compose(
        fake_cli, ("web",), fail_on_exit=failing, policy=policy, timeout=5
    )
    assert isinstance(target, ComposeTarget)
    tight = batched(policy, 3, max_response_bytes=reply_size(container(ids[0])) + 40)
    singles = [[*CONTAINER, identity] for identity in ids]
    expected = [[*CONTAINER, *ids], *singles, *([] if failing else singles)]
    for _ in range(2):
        (tmp_path / "calls").unlink()
        result = wait(target, policy=tight, timeout=5, poll_interval=0.01)
        assert result == (Failure(reason="exited") if failing else Success())
        assert launches(tmp_path, CONTAINER) == expected


def exits(wire: dict[str, Any]) -> None:
    wire["State"]["Status"] = "exited"


def stateless(wire: dict[str, Any]) -> None:
    del wire["State"]


@pytest.mark.parametrize(
    "mutate,reason",
    [pytest.param(exits, "exited", id="exits"), pytest.param(stateless, "malformed")],
)
def test_skipping_an_overflowed_batch_still_detects_the_next_polls_change(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mutate: Callable[[dict[str, Any]], None],
    reason: str,
) -> None:
    ids = many(3)
    healthy, changed = container_set(ids), container_set(ids)
    mutate(changed["containers"][ids[1]])
    store_compose(tmp_path, healthy)
    target = capture_compose(
        fake_cli, ("web",), fail_on_exit=True, policy=policy, timeout=5
    )
    assert isinstance(target, ComposeTarget)
    tight = batched(policy, 3, max_response_bytes=reply_size(container(ids[0])) + 40)
    shapes: list[object] = []
    traces: list[list[list[str]]] = []
    for limits in (tight, batched(tight, 1)):
        store_compose(tmp_path, healthy, changed)
        result = wait(target, policy=limits, timeout=5, poll_interval=0.01)
        shapes.append(shape_of(result))
        traces.append(launches(tmp_path, CONTAINER))
    assert shapes[0] == shapes[1]
    assert isinstance(shapes[0], tuple) and shapes[0][0] == reason
    assert traces[0] == [[*CONTAINER, *ids], *traces[1]]


@pytest.mark.parametrize("fit", [2, 1])
def test_overflow_lowers_the_chunk_size_for_the_rest_of_the_walk_and_later_walks(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, fit: int
) -> None:
    ids = many(8)
    store_compose(tmp_path, container_set(ids))
    target = compose_target(fake_cli, policy)
    (tmp_path / "calls").unlink()
    wires = [container(identity) for identity in ids]
    tight = batched(policy, 4, max_response_bytes=reply_size(*wires[:fit]) + 40)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()

    def runs(*bounds: tuple[int, int]) -> list[list[str]]:
        return [[*CONTAINER, *ids[start:stop]] for start, stop in bounds]

    singles = runs(*((index, index + 1) for index in range(8)))
    pairs = runs((0, 2), (2, 4), (4, 6), (6, 8))
    first_walk = [*runs((0, 4)), *singles[:4]]
    if fit == 2:
        first_walk += pairs[2:]
        second_walk = pairs
    else:
        first_walk += [*runs((4, 6)), *singles[4:]]
        second_walk = singles
    assert launches(tmp_path, CONTAINER) == [*first_walk, *second_walk]


@pytest.mark.parametrize(
    "budget", ["max_total_launch_attempts", "max_total_response_bytes"]
)
def test_overflow_fallback_leaves_the_budget_for_the_confirming_pass(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, budget: str
) -> None:
    ids = many(3)
    store_compose(tmp_path, container_set(ids))
    target = compose_target(fake_cli, policy)
    (tmp_path / "calls").unlink()
    one = reply_size(container(ids[0]))
    cap = one + 40
    pass_launches = 1 + len(ids)
    pass_bytes = len("\n".join(ids)) + 1 + len(ids) * one
    failed_batch_bytes = cap + 1
    needed = {
        "max_total_launch_attempts": 2 * pass_launches + 1,
        "max_total_response_bytes": 2 * pass_bytes + failed_batch_bytes,
    }
    tight = batched(policy, 3, max_response_bytes=cap, **{budget: needed[budget]})
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
