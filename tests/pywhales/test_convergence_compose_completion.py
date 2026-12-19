import time
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Deadline,
    DeadlineDetail,
    Failure,
    Success,
    capture_compose,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import calls_of, inspection, listings
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    MIGRATE,
    PS,
    SECRETS,
    A,
    B,
    C,
    compose_target,
    container,
    migrating,
    snapshot,
    store_compose,
)


def test_compose_counts_each_affected_service_once_across_a_mixed_project(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = ("web", "db", "cache", "queue", "ok")
    store_compose(
        tmp_path,
        snapshot(
            container(A, restarting=True),
            container(B, service="db", paused=True, status="paused"),
            container(C, service="cache", status="exited"),
            container("d" * 64, service="cache", status="dead"),
            container("e" * 64, service="queue", health="starting"),
            container("f" * 64, service="ok", health="healthy"),
        ),
    )
    target = compose_target(fake_cli, policy, names)
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == Deadline(
        DeadlineDetail(
            5,
            non_running_containers=2,
            restarting_containers=1,
            paused_containers=1,
            unhealthy_containers=1,
        )
    )


def test_exited_zero_one_shot_is_a_blocker_unless_left_out_of_the_selection(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        snapshot(container(A), container(B, service="migrate", status="exited")),
    )
    with_one_shot = compose_target(fake_cli, policy, ("web", "migrate"))
    assert with_one_shot.services[1].container_ids == (B,)
    blocked = wait(with_one_shot, policy=policy, timeout=1.5, poll_interval=0.01)
    assert blocked == Deadline(DeadlineDetail(2, non_running_containers=1))
    long_running = compose_target(fake_cli, policy)
    assert wait(long_running, policy=policy, timeout=5, poll_interval=0.01) == Success()


def test_compose_completion_service_is_marked_at_capture(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, migrating(status="exited"))
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    assert [service.completion for service in target.services] == [False, True]
    plain = compose_target(fake_cli, policy, MIGRATE)
    assert [service.completion for service in plain.services] == [False, False]
    assert target != plain


def test_compose_mixed_selection_succeeds_when_completion_container_exited_zero(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, migrating(status="exited"))
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()
    listing = [*PS, "migrate"]
    assert calls_of(tmp_path) == [listing, inspection(A), inspection(B)] * 3


def test_compose_completion_health_is_ignored_once_exited_zero(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, migrating(status="exited", health="unhealthy"))
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()


@pytest.mark.parametrize("exit_code", [1, 137])
def test_compose_completion_nonzero_exit_fails_immediately_without_payload(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, exit_code: int
) -> None:
    store_compose(tmp_path, migrating(status="exited", exit_code=exit_code))
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    started = time.monotonic()
    result = wait(target, policy=policy, timeout=30, poll_interval=5)
    assert time.monotonic() - started < 5
    assert result == Failure(reason="completion_failed")
    assert isinstance(result, Failure)
    assert (result.service_id, result.state, result.cause) == (None, None, None)
    assert str(exit_code) not in repr(result)
    assert not any(secret in repr(result) for secret in SECRETS)
    assert listings(tmp_path) == 2


def test_compose_nonzero_exit_of_a_long_running_service_is_not_a_completion_failure(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(container(A, status="exited", exit_code=1)))
    target = compose_target(fake_cli, policy)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(DeadlineDetail(1, non_running_containers=1))


@pytest.mark.parametrize(
    "flags",
    [
        {"status": "created"},
        {"status": "running"},
        {"status": "paused", "paused": True},
        {"status": "dead", "exit_code": 1},
        {"status": "restarting", "restarting": True, "exit_code": 1},
        {"status": "exited", "restarting": True, "exit_code": 1},
        {"status": "exited", "restarting": True},
    ],
    ids=[
        "created",
        "running",
        "paused",
        "dead",
        "restarting",
        "exited-restarting-nonzero",
        "exited-restarting-zero",
    ],
)
def test_compose_unfinished_completion_container_is_counted_not_failed(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    flags: dict[str, Any],
) -> None:
    store_compose(tmp_path, migrating(**flags))
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(DeadlineDetail(2, unfinished_completion_containers=1))


def test_compose_unfinished_counter_is_per_service_and_joins_other_blockers(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        snapshot(
            container(A, health="starting"),
            container(B, service="migrate", status="created"),
            container(C, service="migrate", status="exited"),
            container("d" * 64, service="seed", status="exited"),
        ),
    )
    names = ("web", "migrate", "seed")
    target = compose_target(fake_cli, policy, names, completion=("migrate", "seed"))
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(
        DeadlineDetail(3, unhealthy_containers=1, unfinished_completion_containers=1)
    )


def test_compose_polls_until_the_completion_container_finishes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    stages = [
        migrating(status="created"),
        migrating(status="running"),
        migrating(status="restarting", restarting=True, exit_code=1),
        migrating(status="exited"),
    ]
    store_compose(tmp_path, *stages)
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    assert wait(target, policy=policy, timeout=10, poll_interval=0.01) == Success()
    assert listings(tmp_path) == len(stages) + 1


def test_compose_completion_failure_is_not_reached_while_restarting(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        migrating(status="created"),
        migrating(status="restarting", restarting=True, exit_code=1),
        migrating(status="exited", exit_code=1),
    )
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    result = wait(target, policy=policy, timeout=10, poll_interval=0.01)
    assert result == Failure(reason="completion_failed")
    assert listings(tmp_path) == 3


def test_compose_gone_completion_container_is_superseded_not_failed(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, migrating(status="exited", exit_code=1))
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    store_compose(
        tmp_path, migrating(status="exited"), snapshot(container(A), listing=[A, B])
    )
    result = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")


def test_compose_completion_service_without_containers_is_unsupported(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    result = capture_compose(
        fake_cli,
        MIGRATE,
        completion_services=("migrate",),
        policy=policy,
        timeout=5,
    )
    assert result == Failure(reason="unsupported")
