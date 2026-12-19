from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import Deadline, DeadlineDetail, Outcome, ServiceTarget, wait
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import (
    add_task_data,
    batched,
    inspections,
    job_service,
    job_task,
    launches,
)


def task_row(identity: str, desired: str, observed: str) -> dict[str, Any]:
    row = task(identity)
    row["DesiredState"], row["Status"]["State"] = desired, observed
    return row


def wait_cycles(
    target: ServiceTarget,
    policy: InspectionPolicy,
    cycles: int,
    monkeypatch: pytest.MonkeyPatch,
) -> Outcome:
    import pywhales._observation as observation_module
    import pywhales.convergence._wait as wait_module

    current = [100.0]

    def sleep(seconds: float) -> None:
        current[0] += seconds

    clock = SimpleNamespace(monotonic=lambda: current[0], sleep=sleep)
    monkeypatch.setattr(wait_module, "time", clock)
    monkeypatch.setattr(observation_module, "time", clock)
    return wait(target, policy=policy, timeout=cycles, poll_interval=1)


@pytest.mark.parametrize("size", [1, 3])
def test_swarm_wait_inspects_settled_history_once_per_call(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    size: int,
) -> None:
    active = [
        task_row("starting", "running", "starting"),
        task_row("failing", "running", "failed"),
        task_row("stopping", "shutdown", "running"),
        task_row("preparing", "ready", "preparing"),
    ]
    settled = [
        task_row(f"old-{state}", "shutdown", state)
        for state in ("complete", "shutdown", "failed", "rejected", "remove")
    ] + [task_row("removed", "remove", "orphaned")]
    store(tmp_path, [service()], [*active, *settled])
    target = capture(fake_cli, policy)
    expected = {row["ID"]: 3 for row in active} | {row["ID"]: 1 for row in settled}
    for _ in range(2):
        (tmp_path / "calls").unlink()
        result = wait_cycles(target, batched(policy, size), 3, monkeypatch)
        assert result == Deadline(
            DeadlineDetail(
                1, missing_ready_slots=1, duplicate_slots=1, non_running_tasks=1
            )
        )
        assert len(launches(tmp_path, ["service", "ps"])) == 3
        assert inspections(tmp_path, list(expected)) == expected


def test_swarm_history_reuse_follows_each_listing(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    starting = task_row("starting", "running", "starting")
    old = task_row("old", "shutdown", "shutdown")
    fresh = task_row("fresh", "running", "starting")
    flipped = task_row("flip", "shutdown", "failed")
    store(tmp_path, [service()], [])
    add_task_data(
        tmp_path,
        task_sequences={
            "service-a": [
                [starting, task_row("flip", "running", "failed"), old],
                [starting, flipped, old],
                [starting, flipped, fresh],
                [starting, flipped, fresh],
            ]
        },
    )
    target = capture(fake_cli, policy)
    (tmp_path / "calls").unlink()
    assert isinstance(wait_cycles(target, policy, 4, monkeypatch), Deadline)
    assert len(launches(tmp_path, ["service", "ps"])) == 4
    assert inspections(tmp_path, ["starting", "flip", "old", "fresh"]) == {
        "starting": 4,
        "flip": 2,
        "old": 1,
        "fresh": 2,
    }


def test_swarm_job_rows_from_other_iterations_are_inspected_once(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy = job_task("legacy", 0, 1)
    del legacy["JobIteration"]
    previous = [job_task("prev-a", 0, 1), job_task("prev-b", 1, 1, "failed"), legacy]
    current = [job_task("cur-a", 0, 2, "running"), job_task("cur-b", 1, 2)]
    store(tmp_path, [job_service(iteration=2)], [*previous, *current])
    target = capture(fake_cli, policy)
    (tmp_path / "calls").unlink()
    assert isinstance(wait_cycles(target, policy, 3, monkeypatch), Deadline)
    expected = {row["ID"]: 1 for row in previous} | {row["ID"]: 3 for row in current}
    assert inspections(tmp_path, list(expected)) == expected
