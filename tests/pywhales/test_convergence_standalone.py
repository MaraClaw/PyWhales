from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales._observation import ObservationState
from pywhales.convergence import (
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    Success,
    capture_containers,
    wait,
)
from pywhales.exceptions import ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import A, B, standalone, store_standalone


def test_standalone_resolves_names_and_prefixes_and_waits_for_completion(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    db = standalone(A, health="healthy", restarts=0)
    db["Name"] = "/db"
    db["Config"]["Healthcheck"] = {"Test": ["CMD", "check"]}
    job = standalone(B, status="exited", restarts=99)
    store_standalone(tmp_path, {"db": [[db]], B[:12]: [[job]], A: [[db]], B: [[job]]})
    target = capture_containers(
        fake_cli,
        ("db", B[:12]),
        completion=(B[:12],),
        max_restarts=0,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, ContainerTarget)
    assert target.container_ids == (A, B) and target.completion == (B,)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Success()


@pytest.mark.parametrize("invalid", [None, "0", False, 0.0])
def test_standalone_invalid_exit_code_is_malformed_in_capture_and_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, invalid: object
) -> None:
    good = standalone(A, status="exited")
    bad = standalone(A, status="exited")
    if invalid is None:
        del bad["State"]["ExitCode"]
    else:
        bad["State"]["ExitCode"] = invalid
    store_standalone(tmp_path, {A: [[bad], [good], [bad]]})
    assert capture_containers(
        fake_cli, (A,), completion=(A,), policy=policy, timeout=5
    ) == Failure(reason="malformed")
    target = capture_containers(
        fake_cli, (A,), completion=(A,), policy=policy, timeout=5
    )
    assert isinstance(target, ContainerTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="malformed"
    )


@pytest.mark.parametrize("changed", [None, "recreated"])
def test_standalone_disappearance_or_recreation_is_superseded(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    changed: str | None,
) -> None:
    original = standalone(A)
    later = None if changed is None else [standalone(B)]
    store_standalone(tmp_path, {A: [[original], later]})
    target = capture_containers(fake_cli, (A,), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="superseded"
    )


def test_standalone_missing_reference_and_duplicate_resolution_fail(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import NoSuchContainer

    member = standalone(A)
    member["Name"] = "/db"
    store_standalone(tmp_path, {"db": [[member]], A[:12]: [[member]]})
    missing = capture_containers(fake_cli, ("missing",), policy=policy, timeout=5)
    assert isinstance(missing, Failure) and missing.reason == "observation"
    assert isinstance(missing.cause, NoSuchContainer)
    assert capture_containers(
        fake_cli, ("db", A[:12]), policy=policy, timeout=5
    ) == Failure(reason="malformed")


@pytest.mark.parametrize("reply", [[], "multiple", "wrong-name", "short-id"])
def test_standalone_resolver_rejects_unmatched_or_ambiguous_replies(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, reply: object
) -> None:
    member = standalone(A)
    if reply == "short-id":
        member["Id"] = A[:12]
    payload = [member, standalone(B)] if reply == "multiple" else [member]
    if reply == []:
        payload = []
    store_standalone(tmp_path, {"db": [payload]})
    assert capture_containers(fake_cli, ("db",), policy=policy, timeout=5) == Failure(
        reason="malformed"
    )


@pytest.mark.parametrize(
    "references,completion,budget",
    [
        ((), (), None),
        (("",), (), None),
        (("a", "a"), (), None),
        (["a"], (), None),
        (("a",), ("b",), None),
        (("a",), ("a", "a"), None),
        (("a",), (["a"],), None),
        (("a",), (), True),
        (("a",), (), -1),
    ],
)
def test_standalone_invalid_selection_fails_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    references: object,
    completion: object,
    budget: object,
) -> None:
    selected: Any = references
    finished: Any = completion
    limit: Any = budget
    with pytest.raises(ValueError):
        capture_containers(
            fake_cli,
            selected,
            completion=finished,
            max_restarts=limit,
            policy=policy,
            timeout=5,
        )
    assert not (tmp_path / "calls").exists()


def test_standalone_dry_run_and_target_validation(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    fake_cli.client_config.compose_dry_run = True
    with pytest.raises(ValueError):
        capture_containers(fake_cli, (A,), policy=policy, timeout=5)
    assert not (tmp_path / "calls").exists()
    with pytest.raises(ValueError):
        ContainerTarget(client_config=fake_cli.client_config, container_ids=(A, A))
    target = ContainerTarget(client_config=fake_cli.client_config, container_ids=(A,))
    with pytest.raises(FrozenInstanceError):
        setattr(target, fields(target)[1].name, (B,))
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="unsupported"
    )


def test_standalone_deadline_counts_health_restart_and_unfinished(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    db = standalone(A, restarts=2)
    db["Config"]["Healthcheck"] = {"Test": ["CMD", "check"]}
    job = standalone(B, status="created")
    store_standalone(tmp_path, {A: [[db]], B: [[job]]})
    target = capture_containers(
        fake_cli, (A, B), completion=(B,), max_restarts=1, policy=policy, timeout=5
    )
    assert isinstance(target, ContainerTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(
            2,
            unhealthy_containers=1,
            unfinished_completion_containers=1,
            restart_budget_exceeded_containers=1,
        )
    )


def test_standalone_final_pass_rechecks_completion_failure(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    done = standalone(A, status="exited")
    failed = standalone(A, status="exited", exit_code=2)
    store_standalone(tmp_path, {A: [[done], [done], [failed]]})
    target = capture_containers(
        fake_cli, (A,), completion=(A,), policy=policy, timeout=5
    )
    assert isinstance(target, ContainerTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="completion_failed"
    )
