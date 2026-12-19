import json
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import Failure, Success, capture_compose, wait
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import calls_of, inspection, listings
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    MIGRATE,
    SECRETS,
    A,
    B,
    C,
    compose_target,
    container,
    corrupted,
    migrating,
    snapshot,
    store_compose,
)


@pytest.mark.parametrize(
    "final,expected",
    [
        (migrating(status="exited", exit_code=2), Failure(reason="completion_failed")),
        (migrating(status="created"), Success()),
        (
            migrating(status="restarting", restarting=True, exit_code=1),
            Success(),
        ),
    ],
    ids=["nonzero", "created", "restarting"],
)
def test_compose_completion_success_needs_the_final_pass_to_finish_too(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    final: dict[str, Any],
    expected: Failure | Success,
) -> None:
    done = migrating(status="exited")
    store_compose(tmp_path, done, done, final, done, done)
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    result = wait(target, policy=policy, timeout=10, poll_interval=0.01)
    assert result == expected
    assert listings(tmp_path) == (3 if isinstance(expected, Failure) else 5)


def test_compose_final_pass_detects_completion_change_after_all_are_done(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    done = migrating(status="exited")
    store_compose(tmp_path, done, done, snapshot(container(A)))
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    result = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")
    assert listings(tmp_path) == 3


@pytest.mark.parametrize("exit_code", [None, "0", False, 0.0])
def test_compose_completion_without_a_usable_exit_code_is_malformed(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, exit_code: object
) -> None:
    done = migrating(status="exited")
    wire = container(B, service="migrate", status="exited")
    if exit_code is None:
        del wire["State"]["ExitCode"]
    else:
        wire["State"]["ExitCode"] = exit_code
    damaged = snapshot(container(A), wire)
    damaged["raw"] = {B: json.dumps([wire])}
    store_compose(tmp_path, done, done, damaged)
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    result = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert result == Failure(reason="malformed")
    assert isinstance(result, Failure) and result.cause is None


@pytest.mark.parametrize(
    "completion",
    [("db",), ("web", "web"), ["web"], "web", (1,), ("",)],
    ids=["unselected", "duplicate", "list", "string", "not-string", "blank"],
)
def test_compose_capture_rejects_invalid_completion_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    completion: tuple[str, ...],
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    with pytest.raises(ValueError):
        capture_compose(
            fake_cli,
            ("web",),
            completion_services=completion,
            policy=policy,
            timeout=5,
        )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize(
    "changed",
    [
        snapshot(container(A), container(C)),
        snapshot(container(A), container(B, config_hash="hash-2")),
        snapshot(container(A), container(B), container(C)),
        snapshot(container(A)),
        snapshot(),
        snapshot(container(A), listing=[A, B]),
        snapshot(container(A), container(B, service="db")),
    ],
    ids=[
        "recreated",
        "config-hash",
        "scaled-up",
        "vanished",
        "all-vanished",
        "vanished-after-listing",
        "relabelled",
    ],
)
def test_compose_membership_or_hash_change_is_superseded(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    changed: dict[str, Any],
) -> None:
    store_compose(tmp_path, snapshot(container(A), container(B)), changed)
    target = compose_target(fake_cli, policy)
    result = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")
    assert "web" not in repr(result) and A not in repr(result)


def test_compose_ignores_one_off_containers_in_capture_and_every_cycle(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    web = container(A)
    one_off = container(C, oneoff=True, status="exited", health="unhealthy")
    store_compose(
        tmp_path, snapshot(web, one_off), snapshot(web), snapshot(web, one_off)
    )
    target = compose_target(fake_cli, policy)
    assert target.services[0].container_ids == (A,)
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()
    assert inspection(C) in calls_of(tmp_path)


@pytest.mark.parametrize(
    "members,services",
    [
        ([], ("web",)),
        ([container(A)], ("web", "db")),
        ([container(A, oneoff=True)], ("web",)),
        ([container(A), container(B, config_hash="hash-2")], ("web",)),
    ],
    ids=["none", "missing-service", "only-one-off", "mixed-hashes"],
)
def test_compose_capture_rejects_unusable_selection(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    members: list[dict[str, Any]],
    services: tuple[str, ...],
) -> None:
    store_compose(tmp_path, snapshot(*members))
    result = capture_compose(fake_cli, services, policy=policy, timeout=5)
    assert result == Failure(reason="unsupported")


MALFORMED = [
    "not-json",
    "no-results",
    "two-results",
    "short-id",
    "other-id",
    "no-state",
    "no-exit-code",
    "string-exit-code",
    "bool-exit-code",
    "string-flag",
    "empty-status",
    "numeric-health",
    "null-labels",
    "no-service-label",
    "duplicate-listing",
    "blank-listing",
]


@pytest.mark.parametrize("kind", MALFORMED)
def test_compose_malformed_output_fails_without_payload_in_capture_and_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    store_compose(tmp_path, corrupted(kind))
    captured = capture_compose(fake_cli, ("web",), policy=policy, timeout=5)
    assert isinstance(captured, Failure) and captured.reason == "malformed"
    store_compose(tmp_path, snapshot(container(A, health="healthy")), corrupted(kind))
    result = wait(
        compose_target(fake_cli, policy), policy=policy, timeout=5, poll_interval=0.01
    )
    assert isinstance(result, Failure) and result.reason == "malformed"
    assert captured.cause is None and result.cause is None
    assert not any(secret in repr(captured) + repr(result) for secret in SECRETS)


def test_compose_capture_without_config_hash_label_is_malformed(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    unlabelled = container(A)
    del unlabelled["Config"]["Labels"]["com.docker.compose.config-hash"]
    store_compose(tmp_path, snapshot(unlabelled))
    result = capture_compose(fake_cli, ("web",), policy=policy, timeout=5)
    assert isinstance(result, Failure) and result.reason == "malformed"


def test_compose_capture_rejects_a_listing_outside_the_selection(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    unselected = snapshot(container(A), container(B, service="db"))
    unselected["raw_listing"] = f"{A}\n{B}"
    store_compose(tmp_path, unselected)
    result = capture_compose(fake_cli, ("web",), policy=policy, timeout=5)
    assert result == Failure(reason="malformed")


@pytest.mark.parametrize(
    "services",
    [(), ("web", "web"), ("",), (1,), ["web"], "web"],
    ids=["empty", "duplicate", "blank", "not-text", "list", "text"],
)
def test_compose_capture_rejects_invalid_selection_before_launch(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, services: object
) -> None:
    selection: Any = services
    with pytest.raises(ValueError):
        capture_compose(fake_cli, selection, policy=policy, timeout=5)
    assert not (tmp_path / "calls").exists()


def test_compose_dry_run_client_is_rejected_at_capture_and_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    target = compose_target(fake_cli, policy)
    launched = len(calls_of(tmp_path))
    fake_cli.client_config.compose_dry_run = True
    with pytest.raises(ValueError):
        capture_compose(fake_cli, ("web",), policy=policy, timeout=5)
    result = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert result == Failure(reason="unsupported")
    assert len(calls_of(tmp_path)) == launched
