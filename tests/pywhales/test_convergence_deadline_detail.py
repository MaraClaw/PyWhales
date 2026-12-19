import time
from dataclasses import FrozenInstanceError, asdict, dataclass, field, fields, replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Deadline,
    DeadlineDetail,
    ServiceTarget,
    StackTarget,
    wait,
)
from pywhales.convergence._service import ServiceObservation
from pywhales.exceptions import ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy


def test_fake_clock_deadline_stops_polling(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales._observation as observation_module
    import pywhales.convergence._wait as wait_module

    store(tmp_path, [service()], [])
    target = capture(fake_cli, policy)
    current = [100.0]
    polls = []

    def sleep(seconds: float) -> None:
        current[0] += seconds

    def observe(_: ServiceTarget) -> ServiceObservation:
        polls.append(current[0])
        return ServiceObservation(True, False, False, False, False, False)

    clock = SimpleNamespace(monotonic=lambda: current[0], sleep=sleep)
    monkeypatch.setattr(wait_module, "time", clock)
    monkeypatch.setattr(observation_module, "time", clock)
    monkeypatch.setattr(wait_module, "check_service", observe)
    result = wait(target, policy=policy, timeout=2, poll_interval=1)
    assert isinstance(result, Deadline)
    assert polls == [100.0, 101.0]


@pytest.mark.parametrize("counter", [item.name for item in fields(DeadlineDetail)])
@pytest.mark.parametrize("value", [-1, 2, True, 0.5])
def test_deadline_counts_reject_invalid_values(
    counter: str, value: int | float
) -> None:
    detail = DeadlineDetail(1)
    if counter == "captured_services" and type(value) is int and value == 2:
        assert replace(detail, captured_services=2).captured_services == 2
    else:
        with pytest.raises(ValueError):
            replace(detail, **{counter: value})


def test_deadline_detail_is_immutable_and_optional() -> None:
    detail = DeadlineDetail(2, missing_ready_slots=1, stale_templates=1)
    outcome = Deadline(detail)
    for attribute in fields(detail):
        with pytest.raises(FrozenInstanceError):
            setattr(detail, attribute.name, 2)
    for attribute in fields(outcome):
        with pytest.raises(FrozenInstanceError):
            setattr(outcome, attribute.name, None)
    assert Deadline().detail is None
    assert all(type(value) is int for value in asdict(detail).values())


@pytest.mark.parametrize("subclass", [False, True])
def test_deadline_rejects_payload_bearing_detail(subclass: bool) -> None:
    @dataclass(frozen=True, slots=True)
    class PayloadDetail(DeadlineDetail):
        wire: dict[str, str] = field(default_factory=dict)

    payload = {"secret": "credential-payload"}
    detail = PayloadDetail(1, wire=payload) if subclass else payload
    with pytest.raises(ValueError):
        replace(Deadline(), detail=detail)


@pytest.mark.parametrize(
    "mutation,expected",
    [
        ("empty", DeadlineDetail(1, missing_ready_slots=1)),
        ("duplicate", DeadlineDetail(1, duplicate_slots=1)),
        ("stale", DeadlineDetail(1, missing_ready_slots=1, stale_templates=1)),
        ("nonrunning", DeadlineDetail(1, missing_ready_slots=1, non_running_tasks=1)),
        ("missing", DeadlineDetail(1, missing_ready_slots=1, invalid_task_shape=1)),
        ("slot", DeadlineDetail(1, missing_ready_slots=1, invalid_task_shape=1)),
        ("updating", DeadlineDetail(1, ongoing_updates=1)),
        ("history", DeadlineDetail(1, missing_ready_slots=1)),
        (
            "overlap",
            DeadlineDetail(
                1,
                missing_ready_slots=1,
                duplicate_slots=1,
                stale_templates=1,
                non_running_tasks=1,
                invalid_task_shape=1,
                ongoing_updates=1,
            ),
        ),
    ],
)
def test_each_deadline_reason_counts_services_not_tasks(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mutation: str,
    expected: DeadlineDetail,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._wait as wait_module

    def expire_after_cycle(seconds: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(
        wait_module,
        "time",
        SimpleNamespace(monotonic=time.monotonic, sleep=expire_after_cycle),
    )
    snapshot, current = service(), task()
    tasks = [current]
    if mutation == "empty":
        tasks = []
    elif mutation == "duplicate":
        tasks.extend([task("task-b"), task("task-c")])
    elif mutation == "stale":
        current["Spec"]["ContainerSpec"]["Image"] = "credential-payload"
    elif mutation == "nonrunning":
        current["Status"]["State"] = "starting"
    elif mutation == "missing":
        del current["Spec"]
    elif mutation == "slot":
        current["Slot"] = 2
    elif mutation == "updating":
        snapshot["UpdateStatus"] = {"State": "updating"}
    elif mutation == "history":
        current["DesiredState"] = "shutdown"
        current["Slot"] = -1
        current["Status"]["State"] = "failed"
        current["Spec"]["ContainerSpec"]["Image"] = "credential-payload"
    elif mutation == "overlap":
        snapshot["UpdateStatus"] = {"State": "updating"}
        current["Slot"] = 2
        current["Status"]["State"] = "starting"
        current["Spec"]["ContainerSpec"]["Image"] = "credential-payload"
        tasks.append({**current, "ID": "task-b", "Spec": None})
    store(tmp_path, [snapshot], tasks)
    result = wait(
        capture(fake_cli, policy), policy=policy, timeout=30, poll_interval=10
    )
    assert isinstance(result, Deadline) and result.detail == expected
    assert "credential-payload" not in repr(result)
    assert "service-a" not in repr(result) and "task-a" not in repr(result)


def test_mixed_stack_summary_counts_only_affected_captured_services(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._wait as wait_module

    def expire_after_cycle(seconds: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(
        wait_module,
        "time",
        SimpleNamespace(monotonic=time.monotonic, sleep=expire_after_cycle),
    )
    updating = service("service-b")
    updating["UpdateStatus"] = {"State": "updating"}
    stale = task("task-b", "service-b")
    stale["Spec"]["ForceUpdate"] = 99
    history = task("history", "service-c", slot=-1)
    history["DesiredState"] = "shutdown"
    del history["Spec"]
    store(
        tmp_path,
        [service(), updating, service("service-c", replicas=0), service("service-d")],
        [task(), stale, history],
    )
    target = StackTarget(
        services=tuple(
            capture(fake_cli, policy, f"service-{suffix}") for suffix in "abcd"
        )
    )
    result = wait(target, policy=policy, timeout=30, poll_interval=10)
    assert isinstance(result, Deadline)
    assert result.detail == DeadlineDetail(
        4, missing_ready_slots=2, stale_templates=1, ongoing_updates=1
    )
