import json
import subprocess
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from threading import Event, Thread

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Cancelled,
    Deadline,
    Failure,
    StackTarget,
    Success,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import capture_global, global_service


@pytest.mark.parametrize("global_mode", [False, True])
def test_cancellation_reaps_hung_fake_cli(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    global_mode: bool,
) -> None:
    store(tmp_path, [global_service() if global_mode else service()], [task()])
    target = (
        capture_global(fake_cli, policy) if global_mode else capture(fake_cli, policy)
    )
    (tmp_path / "hang").touch()
    cancel = Event()
    processes: list[subprocess.Popen[bytes]] = []
    popen = subprocess.Popen
    launched = Event()

    def track(
        args: list[str],
        *,
        stdout: int,
        stderr: int,
        env: Mapping[str, str],
        pass_fds: Sequence[int],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        process = popen(
            args,
            stdout=stdout,
            stderr=stderr,
            env=env,
            pass_fds=pass_fds,
            start_new_session=start_new_session,
        )
        processes.append(process)
        if "ps" in args:
            launched.set()
        return process

    monkeypatch.setattr(subprocess, "Popen", track)
    results = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=policy, timeout=5, poll_interval=1, cancel=cancel)
        )
    )
    worker.start()
    assert launched.wait(2)
    end = time.monotonic() + 2
    while not (tmp_path / "started").exists() and time.monotonic() < end:
        Event().wait(0.01)
    assert (tmp_path / "started").exists()
    cancel.set()
    worker.join(3)
    assert not worker.is_alive()
    assert len(results) == 1 and isinstance(results[0], Cancelled)
    assert processes[-1].returncode is not None
    assert processes[-1].stdout is not None and processes[-1].stdout.closed
    assert processes[-1].stderr is not None and processes[-1].stderr.closed
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls[-1][:2] == ["service", "ps"]


def test_deadline_reaps_hung_child(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store(tmp_path, [service()], [task()])
    target = capture(fake_cli, policy)
    (tmp_path / "hang").touch()
    processes: list[subprocess.Popen[bytes]] = []
    popen = subprocess.Popen

    def track(
        args: list[str],
        *,
        stdout: int,
        stderr: int,
        env: Mapping[str, str],
        pass_fds: Sequence[int],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        process = popen(
            args,
            stdout=stdout,
            stderr=stderr,
            env=env,
            pass_fds=pass_fds,
            start_new_session=start_new_session,
        )
        processes.append(process)
        return process

    monkeypatch.setattr(subprocess, "Popen", track)
    result = wait(target, policy=policy, timeout=2, poll_interval=1)
    assert isinstance(result, Deadline)
    assert result.detail is None
    assert (tmp_path / "started").exists()
    assert processes[-1].returncode is not None
    assert processes[-1].stdout is not None and processes[-1].stdout.closed
    assert processes[-1].stderr is not None and processes[-1].stderr.closed
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls[-1][:2] == ["service", "ps"]


def test_stack_waits_for_every_fixed_service(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(tmp_path, [service(), service("service-b")], [task()])
    target = StackTarget(
        services=(capture(fake_cli, policy), capture(fake_cli, policy, "service-b"))
    )
    assert isinstance(
        wait(target, policy=policy, timeout=0.3, poll_interval=1), Deadline
    )


def test_template_change_without_version_change_is_superseded(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    snapshot = service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    snapshot["Spec"]["TaskTemplate"]["ContainerSpec"]["Mounts"][0]["Future"]["A"] = 8
    store(tmp_path, [snapshot], [task()])
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert isinstance(result, Failure) and result.reason == "superseded"


def test_rollout_sequence_reaches_completed(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    updating = service()
    updating["UpdateStatus"] = {"State": "updating"}
    completed = service()
    completed["UpdateStatus"] = {"State": "completed"}
    store(tmp_path, [completed], [task()])
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {"service-a": [completed, updating, completed]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    result = wait(
        capture(fake_cli, policy), policy=policy, timeout=3, poll_interval=0.01
    )
    assert isinstance(result, Success)
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert sum(call[:2] == ["service", "ps"] for call in calls) == 2


def test_changed_mode_is_superseded(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    snapshot = service()
    store(tmp_path, [snapshot], [])
    target = capture(fake_cli, policy)
    snapshot["Spec"]["Mode"] = {"Global": {}}
    store(tmp_path, [snapshot], [])
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert isinstance(result, Failure) and result.reason == "superseded"


def test_mutations_do_not_invoke_observation_or_rollback(
    fake_cli: DockerClient, tmp_path: Path
) -> None:
    store(tmp_path, [], [])
    fake_cli.stack.deploy("sample", [])
    fake_cli.service.update("service-a", detach=True)
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls == [
        ["stack", "deploy", "--resolve-image", "always", "sample"],
        ["service", "update", "--detach", "service-a"],
    ]
