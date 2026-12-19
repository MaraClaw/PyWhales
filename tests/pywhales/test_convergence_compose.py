from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    ComposeService,
    Deadline,
    DeadlineDetail,
    Failure,
    Success,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import calls_of, inspection, listings
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    PS,
    A,
    B,
    C,
    compose_target,
    container,
    snapshot,
    store_compose,
)


@pytest.mark.parametrize(
    "test",
    [["CMD", "credential-payload"], ["CMD-SHELL", "credential-payload"], [], ["NONE"]],
)
def test_compose_configured_healthcheck_requires_health_state(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    test: list[str],
) -> None:
    member = container(A)
    member["Config"]["Healthcheck"] = {"Test": test}
    store_compose(tmp_path, snapshot(member))
    target = compose_target(fake_cli, policy)
    outcome = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    if test and test[0] != "NONE":
        assert outcome == Deadline(
            DeadlineDetail(captured_services=1, unhealthy_containers=1)
        )
    else:
        assert outcome == Success()


def test_compose_capture_stores_full_ids_and_per_service_hashes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        snapshot(
            container(A), container(B), container(C, service="db", config_hash="hash-2")
        ),
    )
    target = compose_target(fake_cli, policy, ("web", "db"))
    assert target.services == (
        ComposeService(name="web", config_hash="hash-1", container_ids=(A, B)),
        ComposeService(name="db", config_hash="hash-2", container_ids=(C,)),
    )
    assert calls_of(tmp_path)[0] == [*PS, "db"]


def test_compose_listing_follows_configured_project_globals(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    fake_cli.client_config.compose_project_name = "demo"
    store_compose(tmp_path, snapshot(container(A)))
    compose_target(fake_cli, policy)
    assert calls_of(tmp_path)[0] == [
        "compose",
        "--project-name",
        "demo",
        "ps",
        "--all",
        "--quiet",
        "web",
    ]


def test_compose_healthy_and_unchecked_services_succeed_after_a_final_relist(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        snapshot(container(A, health="healthy"), container(B, service="db")),
    )
    target = compose_target(fake_cli, policy, ("web", "db"))
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()
    listing = [*PS, "db"]
    assert calls_of(tmp_path) == [listing, inspection(A), inspection(B)] * 3


@pytest.mark.parametrize(
    "blockers",
    [
        [{"health": "starting"}, {"health": "unhealthy"}],
        [{"status": "restarting", "restarting": True}, {"status": "created"}],
        [{"status": "paused", "paused": True}],
    ],
    ids=["health", "restart", "pause"],
)
def test_compose_keeps_polling_through_blockers_until_ready(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    blockers: list[dict[str, Any]],
) -> None:
    stages: list[dict[str, Any]] = [
        {"health": "healthy"},
        *blockers,
        {"health": "healthy"},
    ]
    store_compose(tmp_path, *(snapshot(container(A, **stage)) for stage in stages))
    target = compose_target(fake_cli, policy)
    assert wait(target, policy=policy, timeout=10, poll_interval=0.01) == Success()
    assert listings(tmp_path) == len(stages) + 1


def test_compose_success_needs_the_final_pass_to_be_ready_too(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ready, unhealthy = container(A, health="healthy"), container(A, health="unhealthy")
    store_compose(
        tmp_path, snapshot(ready), snapshot(ready), snapshot(unhealthy), snapshot(ready)
    )
    target = compose_target(fake_cli, policy)
    assert wait(target, policy=policy, timeout=10, poll_interval=0.01) == Success()
    assert listings(tmp_path) == 5


def test_compose_final_pass_detects_change_after_all_are_ready(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        snapshot(container(A)),
        snapshot(container(A)),
        snapshot(container(A), container(B)),
    )
    target = compose_target(fake_cli, policy)
    result = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")
    assert listings(tmp_path) == 3


@pytest.mark.parametrize(
    "flags,expected",
    [
        ({"restarting": True}, DeadlineDetail(1, restarting_containers=1)),
        ({"paused": True}, DeadlineDetail(1, paused_containers=1)),
        ({"status": "exited"}, DeadlineDetail(1, non_running_containers=1)),
        ({"health": "starting"}, DeadlineDetail(1, unhealthy_containers=1)),
        (
            {"status": "restarting", "restarting": True, "health": "unhealthy"},
            DeadlineDetail(
                1,
                non_running_containers=1,
                restarting_containers=1,
                unhealthy_containers=1,
            ),
        ),
    ],
    ids=["restarting-flag", "paused-flag", "exited", "starting", "overlap"],
)
def test_compose_non_ready_states_poll_until_the_deadline(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    flags: dict[str, Any],
    expected: DeadlineDetail,
) -> None:
    store_compose(tmp_path, snapshot(container(A, **flags)))
    target = compose_target(fake_cli, policy)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(expected)
