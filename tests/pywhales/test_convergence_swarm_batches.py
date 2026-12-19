import json
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import Failure, Success, wait
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import (
    TASK,
    add_task_data,
    batched,
    job_service,
    job_task,
    launches,
    outcome_shape,
)


def swarm_history(running: int, history: int) -> list[dict[str, Any]]:
    tasks = [task(f"task-{index}", slot=index + 1) for index in range(running)]
    for index in range(history):
        old = task(f"old-{index}", slot=1)
        old["DesiredState"], old["Status"]["State"] = "shutdown", "shutdown"
        tasks.append(old)
    return tasks


def test_swarm_wait_inspects_listed_tasks_in_chunks(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    tasks = swarm_history(3, 4)
    identities = [item["ID"] for item in tasks]
    store(tmp_path, [service(replicas=3)], tasks)
    target = capture(fake_cli, policy)
    (tmp_path / "calls").unlink()
    result = wait(target, policy=batched(policy, 3), timeout=5, poll_interval=0.01)
    assert result == Success()
    assert launches(tmp_path, TASK) == [
        [*TASK, *identities[0:3]],
        [*TASK, *identities[3:6]],
        [*TASK, *identities[6:]],
    ]


def test_batching_fits_a_launch_attempt_budget_that_single_probes_exhaust(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import ObservationLimitError

    store(tmp_path, [service(replicas=3)], swarm_history(3, 4))
    target = capture(fake_cli, policy)
    budget = {"max_total_launch_attempts": 8}
    packed = wait(
        target, policy=batched(policy, 3, **budget), timeout=5, poll_interval=0.01
    )
    singles = wait(
        target, policy=batched(policy, 1, **budget), timeout=5, poll_interval=0.01
    )
    assert packed == Success()
    assert isinstance(singles, Failure) and singles.reason == "observation"
    assert isinstance(singles.cause, ObservationLimitError)


def failed_job(identity: str) -> dict[str, Any]:
    return job_task(identity, 0, 1, "failed")


def broken_job(identity: str) -> dict[str, Any]:
    current = job_task(identity, 1, 1)
    del current["Status"]
    return current


def pruned(identity: str) -> str:
    return f"Error response from daemon: task {identity} not found\n"


SWARM_FALLBACKS = [
    pytest.param(
        [failed_job("a"), broken_job("b"), job_task("c", 1, 1)],
        {},
        4,
        1,
        id="failed-then-malformed",
    ),
    pytest.param(
        [failed_job("a"), job_task("b", 1, 1)],
        {"vanished_tasks": ["b"]},
        4,
        2,
        id="failed-then-missing",
    ),
    pytest.param(
        [broken_job("a"), failed_job("b")], {}, 4, 2, id="malformed-then-failed"
    ),
    pytest.param(
        [job_task("a", 0, 1), failed_job("b")],
        {"vanished_tasks": ["a"]},
        4,
        2,
        id="missing-then-failed",
    ),
    pytest.param(
        [job_task("a", 0, 1), job_task("b", 1, 1), failed_job("c")],
        {"task_inspect_overrides": {"b": {**job_task("b", 1, 1), "ServiceID": "x"}}},
        4,
        1,
        id="foreign-service-then-failed",
    ),
    pytest.param(
        [job_task("a", 0, 1), job_task("b", 1, 1), failed_job("c")],
        {"task_inspect_overrides": {"b": {**job_task("b", 1, 1), "ID": "wrong"}}},
        4,
        3,
        id="wrong-id-in-batch",
    ),
    pytest.param(
        [
            failed_job("a"),
            job_task("b", 1, 1),
            job_task("c", 0, 1),
            job_task("d", 1, 1),
        ],
        {"vanished_tasks": ["c"]},
        2,
        1,
        id="later-chunk-never-launches",
    ),
    pytest.param(
        [job_task("a", 0, 1), failed_job("b")],
        {"task_errors": {"a": {"single": pruned("a"), "batch": pruned("a")}}},
        4,
        3,
        id="pruned-then-failed",
    ),
    pytest.param(
        [job_task("a", 0, 1), failed_job("b")],
        {
            "task_errors": {
                "a": {
                    "single": "Error response from daemon: rpc error\n",
                    "batch": pruned("a"),
                }
            }
        },
        4,
        2,
        id="batch-stderr-never-classified",
    ),
]


@pytest.mark.parametrize("tasks,extras,size,expected", SWARM_FALLBACKS)
def test_swarm_batch_failures_match_single_probes_in_listing_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    tasks: list[dict[str, Any]],
    extras: dict[str, Any],
    size: int,
    expected: int,
) -> None:
    snapshot_ = job_service()
    snapshot_["Spec"]["TaskTemplate"]["RestartPolicy"] = {"Condition": "none"}
    store(tmp_path, [snapshot_], tasks)
    data = json.loads((tmp_path / "data.json").read_text())
    (tmp_path / "data.json").write_text(json.dumps({**data, **extras}))
    target = capture(fake_cli, policy)
    shapes: list[tuple[object, ...]] = []
    counts: list[int] = []
    for limit in (1, size):
        (tmp_path / "calls").unlink()
        result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=1)
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, TASK)))
    assert shapes[0] == shapes[1]
    assert counts[1] == expected


@pytest.mark.parametrize(
    "size,expected",
    [
        pytest.param(1, [["old-1"], ["old-0"], ["task-0"]], id="single"),
        pytest.param(
            2,
            [["old-1", "old-0"], ["old-1"], ["old-0"], ["task-0"]],
            id="batch",
        ),
    ],
)
def test_swarm_task_pruned_after_listing_is_skipped_for_the_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    size: int,
    expected: list[list[str]],
) -> None:
    store(tmp_path, [service()], swarm_history(1, 2)[::-1])
    target = capture(fake_cli, policy)
    add_task_data(
        tmp_path,
        task_errors={"old-0": {"single": pruned("old-0"), "batch": pruned("old-0")}},
    )
    (tmp_path / "calls").unlink()
    result = wait(target, policy=batched(policy, size), timeout=5, poll_interval=1)
    assert result == Success()
    assert launches(tmp_path, TASK) == [[*TASK, *ids] for ids in expected]


@pytest.mark.parametrize(
    "error",
    [
        "Error response from daemon: permission denied\n",
        "Error response from daemon: task old-1 not found\n",
        "Error response from daemon: task old-0 not found\npermission denied\n",
        "Error response from daemon: task old-0 not found",
        "Error: No such task: old-0\n",
    ],
)
def test_swarm_unrelated_task_probe_failure_still_ends_the_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, error: str
) -> None:
    from pywhales.exceptions import DockerException

    store(tmp_path, [service()], swarm_history(1, 2)[::-1])
    target = capture(fake_cli, policy)
    add_task_data(
        tmp_path, task_errors={"old-0": {"single": error, "batch": pruned("old-0")}}
    )
    shapes: list[tuple[object, ...]] = []
    for limit in (1, 2):
        result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=1)
        assert isinstance(result, Failure) and result.reason == "observation"
        assert result.service_id == "service-a"
        assert isinstance(result.cause, DockerException)
        assert result.cause.stderr == error
        shapes.append(outcome_shape(result))
    assert shapes[0] == shapes[1]
