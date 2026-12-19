import json
import os
import select
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from threading import Event

import pytest

from pywhales import DockerClient
from pywhales._observation import ObservationState
from pywhales.convergence import (
    Deadline,
    DeadlineDetail,
    Failure,
    StackTarget,
    capture_service,
    wait,
)
from pywhales.exceptions import ObservationTimeout
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import (
    capture_global,
    global_service,
    global_task,
    spec_changed,
)


@pytest.mark.parametrize(
    "stage",
    ["first", "later-member", "first-recheck", "later-recheck", "latest-member"],
)
def test_partial_cycles_never_replace_complete_detail_and_hung_children_are_reaped(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
) -> None:
    import pywhales._bounded_capture as capture_module

    store(tmp_path, [service(), service("service-b")], [task("task-b", "service-b")])
    target = StackTarget(
        services=(capture(fake_cli, policy), capture(fake_cli, policy, "service-b"))
    )
    data = json.loads((tmp_path / "data.json").read_text())
    later = stage.startswith(("later", "latest"))
    recheck = stage.endswith("recheck")
    data["task_sequences"] = {"service-a": [[], [task()]] if later else [[task()]]}
    command = (
        ["service", "inspect", "service-b"]
        if recheck
        else ["service", "ps", "--quiet", "--no-trunc", "service-b"]
    )
    occurrence = (4 if later else 3) if recheck else (2 if later else 1)
    expected = DeadlineDetail(2, missing_ready_slots=1) if later else None
    if stage == "latest-member":
        stale = task()
        stale["Spec"]["ForceUpdate"] = 99
        data["task_sequences"] = {"service-a": [[], [stale], []]}
        occurrence = 3
        expected = DeadlineDetail(2, missing_ready_slots=1, stale_templates=1)
    fifo = tmp_path / "notification"
    os.mkfifo(fifo)
    data["hang_at"] = {
        "args": command,
        "occurrence": occurrence,
        "notify": str(fifo),
    }
    (tmp_path / "data.json").write_text(json.dumps(data))
    processes: list[subprocess.Popen[bytes]] = []
    popen = subprocess.Popen
    expired = Event()
    descriptor = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    check = capture_module.check_observation

    def expire_at_hung_child(state: ObservationState) -> None:
        if expired.is_set():
            raise ObservationTimeout()
        check(state)

    matching = 0

    def track(
        args: list[str],
        *,
        stdout: int,
        stderr: int,
        env: Mapping[str, str],
        pass_fds: Sequence[int],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        nonlocal matching
        process = popen(
            args,
            stdout=stdout,
            stderr=stderr,
            env=env,
            pass_fds=pass_fds,
            start_new_session=start_new_session,
        )
        processes.append(process)
        if args[-len(command) :] == command:
            matching += 1
            if matching == occurrence - (1 if recheck else 0):
                ready, _, _ = select.select([descriptor], [], [], 10)
                assert ready and os.read(descriptor, 32) == b"started"
                expired.set()
        return process

    monkeypatch.setattr(subprocess, "Popen", track)
    monkeypatch.setattr(capture_module, "check_observation", expire_at_hung_child)
    try:
        result = wait(target, policy=policy, timeout=30, poll_interval=0.01)
    finally:
        os.close(descriptor)
    assert isinstance(result, Deadline)
    assert result.detail == expected
    assert (tmp_path / "started").exists()
    assert all(process.returncode is not None for process in processes)
    assert all(
        process.stdout is not None and process.stdout.closed for process in processes
    )
    assert all(
        process.stderr is not None and process.stderr.closed for process in processes
    )
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls[-1] == command and calls.count(command) == occurrence


@pytest.mark.parametrize("state", ["updating", "paused", "mystery", "superseded"])
def test_final_generation_recheck_precedes_publication_and_success(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    state: str,
) -> None:
    snapshot, changed = service(), service()
    if state == "superseded":
        changed["Spec"]["Labels"] = {"team": "blue"}
    else:
        changed["UpdateStatus"] = {"State": state}
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {"service-a": [snapshot, snapshot, changed]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    result = wait(target, policy=policy, timeout=2, poll_interval=10)
    if state == "updating":
        assert isinstance(result, Deadline) and result.detail == DeadlineDetail(
            1, ongoing_updates=1
        )
    else:
        assert isinstance(result, Failure)
        assert (
            result.reason
            == {
                "paused": "update_failed",
                "mystery": "malformed",
                "superseded": "superseded",
            }[state]
        )


def test_expiry_at_final_checkpoint_discards_candidate(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._wait as wait_module

    store(tmp_path, [service()], [])
    target = capture(fake_cli, policy)
    check = wait_module.check_observation
    checkpoints = 0

    def expire(state: ObservationState | None = None) -> None:
        nonlocal checkpoints
        checkpoints += 1
        if checkpoints == 3:
            raise ObservationTimeout()
        check(state)

    monkeypatch.setattr(wait_module, "check_observation", expire)
    result = wait(target, policy=policy, timeout=2, poll_interval=10)
    assert isinstance(result, Deadline) and result.detail is None
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls[-1][:2] == ["service", "ps"]


def test_final_stack_rechecks_continue_after_an_ongoing_update(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    first, second = global_service(), service("service-b")
    store(
        tmp_path,
        [first, second],
        [
            global_task("task-a", "node-a"),
            global_task("task-c", "node-b"),
            task("task-b", "service-b"),
        ],
    )
    target = StackTarget(
        services=(
            capture_global(fake_cli, policy),
            capture(fake_cli, policy, "service-b"),
        )
    )
    updating = {**first, "UpdateStatus": {"State": "updating"}}
    superseded = spec_changed(second, Labels={"team": "blue"})
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {
        "service-a": [first, first, updating],
        "service-b": [second, second, superseded],
    }
    (tmp_path / "data.json").write_text(json.dumps(data))
    result = wait(target, policy=policy, timeout=3, poll_interval=10)
    assert isinstance(result, Failure) and result.reason == "superseded"
    assert result.service_id == "service-b"


@pytest.mark.parametrize("limit", ["max_argv_bytes", "max_response_bytes"])
def test_observation_limits_are_failures_not_deadline_detail(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, limit: str
) -> None:
    from pywhales.exceptions import ObservationLimitError

    store(tmp_path, [service()], [task()])
    target = capture(fake_cli, policy)
    bounded = replace(policy, **{limit: 1})
    result = wait(target, policy=bounded, timeout=2, poll_interval=10)
    assert isinstance(result, Failure) and result.reason == "observation"
    assert isinstance(result.cause, ObservationLimitError)


def test_capture_deadline_has_no_complete_cycle_detail(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(tmp_path, [service()], [])
    data = json.loads((tmp_path / "data.json").read_text())
    data["hang_at"] = {"args": ["service", "inspect", "service-a"], "occurrence": 1}
    (tmp_path / "data.json").write_text(json.dumps(data))
    result = capture_service(fake_cli, "service-a", policy=policy, timeout=2)
    assert isinstance(result, Deadline) and result.detail is None
    assert (tmp_path / "started").exists()
