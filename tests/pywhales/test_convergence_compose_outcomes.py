import logging
from collections.abc import Mapping
from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from threading import Event
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Cancelled,
    ComposeService,
    ComposeTarget,
    Deadline,
    Failure,
    Success,
    capture_compose,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import hang_at
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    PS,
    SECRETS,
    A,
    C,
    compose_target,
    container,
    corrupted,
    snapshot,
    store_compose,
)


def test_compose_capture_deadline_has_no_detail(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    hang_at(tmp_path, PS, 1)
    result = capture_compose(fake_cli, ("web",), policy=policy, timeout=1)
    assert result == Deadline(None)
    assert (tmp_path / "started").exists()


def test_compose_capture_cancelled_before_launch_runs_nothing(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    cancel = Event()
    cancel.set()
    result = capture_compose(
        fake_cli, ("web",), policy=policy, timeout=5, cancel=cancel
    )
    assert result == Cancelled()
    assert not (tmp_path / "calls").exists()


def test_compose_outcomes_never_carry_identities_labels_or_payloads(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
) -> None:
    ready = snapshot(container(A, health="healthy"))
    store_compose(tmp_path, ready)
    target = compose_target(fake_cli, policy)
    outcomes = [wait(target, policy=policy, timeout=5, poll_interval=0.01)]
    store_compose(tmp_path, ready, snapshot(container(C)))
    outcomes.append(wait(target, policy=policy, timeout=5, poll_interval=0.01))
    store_compose(tmp_path, ready, snapshot(container(A, health="unhealthy")))
    outcomes.append(wait(target, policy=policy, timeout=1.5, poll_interval=0.01))
    store_compose(tmp_path, ready, corrupted("not-json"))
    outcomes.append(wait(target, policy=policy, timeout=5, poll_interval=0.01))
    assert [type(outcome) for outcome in outcomes] == [
        Success,
        Failure,
        Deadline,
        Failure,
    ]
    for outcome in outcomes:
        shown = (
            repr(outcome)
            + str(outcome)
            + str(vars(outcome) if hasattr(outcome, "__dict__") else "")
        )
        assert not any(secret in shown for secret in SECRETS)
    assert not any(
        isinstance(getattr(outcome, "detail", None), Mapping) for outcome in outcomes
    )


def test_compose_diagnostics_withhold_payloads_when_debugging(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("PYWHALES_DEBUG", "1")
    caplog.set_level(logging.DEBUG)
    store_compose(tmp_path, snapshot(container(A, health="healthy")))
    target = compose_target(fake_cli, policy)
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()
    output = capfd.readouterr()
    shown = output.out + output.err + caplog.text
    assert not any(secret in shown for secret in ("credential-payload", A, "private"))


WEB_SERVICE = ComposeService(name="web", config_hash="hash-1", container_ids=(A,))


@pytest.mark.parametrize(
    "fields_",
    [
        {"name": "web", "config_hash": "hash-1", "container_ids": ()},
        {"name": "web", "config_hash": "hash-1", "container_ids": ("",)},
        {"name": "web", "config_hash": "hash-1", "container_ids": (A, A)},
        {"name": "web", "config_hash": "hash-1", "container_ids": [A]},
        {"name": "", "config_hash": "hash-1", "container_ids": (A,)},
        {"name": "web", "config_hash": "", "container_ids": (A,)},
        {
            "name": "web",
            "config_hash": "hash-1",
            "container_ids": (A,),
            "completion": 1,
        },
    ],
    ids=[
        "empty",
        "blank-id",
        "duplicate-id",
        "list",
        "no-name",
        "no-hash",
        "non-bool-completion",
    ],
)
def test_compose_service_rejects_invalid_identity(fields_: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        ComposeService(**fields_)


@pytest.mark.parametrize(
    "services",
    [
        (),
        [WEB_SERVICE],
        (WEB_SERVICE, WEB_SERVICE),
        (
            WEB_SERVICE,
            ComposeService(name="db", config_hash="hash-1", container_ids=(A,)),
        ),
        ("web",),
    ],
    ids=["empty", "list", "duplicate-name", "duplicate-id", "not-service"],
)
def test_compose_target_rejects_invalid_membership(
    fake_cli: DockerClient, services: object
) -> None:
    members: Any = services
    with pytest.raises(ValueError):
        ComposeTarget(client_config=fake_cli.client_config, services=members)


def test_compose_target_is_frozen_and_keeps_config_out_of_equality_and_repr(
    fake_cli: DockerClient,
) -> None:
    other = DockerClient(client_call=["private-docker"])
    first = ComposeTarget(client_config=fake_cli.client_config, services=(WEB_SERVICE,))
    second = ComposeTarget(client_config=other.client_config, services=(WEB_SERVICE,))
    assert first == second
    assert "client_config" not in repr(second) and "private-docker" not in repr(second)
    for attribute in fields(first):
        with pytest.raises(FrozenInstanceError):
            setattr(first, attribute.name, None)
    for attribute in fields(WEB_SERVICE):
        with pytest.raises(FrozenInstanceError):
            setattr(WEB_SERVICE, attribute.name, None)
