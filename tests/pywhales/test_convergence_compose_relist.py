from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import Failure, Success, wait
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import listings
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    HELPER,
    MIGRATE,
    WEB_PAIR,
    WEB_PAIR_VANISHING,
    A,
    B,
    C,
    also_listing,
    compose_target,
    container,
    migrating,
    snapshot,
    store_compose,
    with_errors,
)
from tests.pywhales.convergence_swarm_fakes import batched

MISSING_REPLIES = [
    pytest.param({}, id="classic"),
    pytest.param(
        {HELPER: f"Error response from daemon: No such container: {HELPER}\n"},
        id="daemon",
    ),
]


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize("reply", MISSING_REPLIES)
def test_compose_capture_relists_once_when_a_listed_container_vanishes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    reply: dict[str, str],
) -> None:
    fresh = snapshot(container(A), container(B), container(C, oneoff=True))
    store_compose(tmp_path, with_errors(WEB_PAIR_VANISHING, reply), fresh)
    target = compose_target(fake_cli, batched(policy, limit))
    assert target.services[0].container_ids == (A, B)
    assert listings(tmp_path) == 2


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize("reply", MISSING_REPLIES)
def test_compose_wait_relists_once_and_still_needs_the_final_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    reply: dict[str, str],
) -> None:
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, policy)
    fresh = snapshot(container(A), container(B), container(C, oneoff=True))
    store_compose(tmp_path, with_errors(WEB_PAIR_VANISHING, reply), fresh)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Success()
    assert listings(tmp_path) == 3


@pytest.mark.parametrize("limit", [1, 3])
def test_compose_lost_captured_container_is_superseded_without_a_relist(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, limit: int
) -> None:
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, policy)
    store_compose(tmp_path, snapshot(container(A), listing=[A, B]), WEB_PAIR)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")
    assert listings(tmp_path) == 1


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize(
    "fresh",
    [
        snapshot(container(A), container(C)),
        snapshot(container(A), container(B), container(C)),
        snapshot(container(A), container(B, config_hash="hash-2")),
        snapshot(container(A)),
    ],
    ids=["replaced", "replica-joined", "config-hash", "captured-lost"],
)
def test_compose_judges_the_relisted_view_when_a_listed_container_vanishes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    fresh: dict[str, Any],
) -> None:
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, policy)
    store_compose(tmp_path, WEB_PAIR_VANISHING, fresh)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")
    assert listings(tmp_path) == 2


@pytest.mark.parametrize("limit", [1, 3])
def test_compose_relisted_view_keeps_the_completion_failure(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, limit: int
) -> None:
    store_compose(tmp_path, migrating())
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    failed = migrating(status="exited", exit_code=1)
    store_compose(tmp_path, also_listing(failed), failed)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Failure(reason="completion_failed")
    assert listings(tmp_path) == 2
