import json
import logging
import os
import select
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import FrozenInstanceError, asdict, dataclass, field, fields, replace
from pathlib import Path
from threading import TIMEOUT_MAX, Event, Thread
from types import SimpleNamespace
from typing import Any, NotRequired, TypedDict, override

import pytest
from pydantic import JsonValue

from pywhales import CancelToken, DockerClient
from pywhales._observation import ObservationState, observation
from pywhales.convergence import (
    Cancelled,
    ComposeService,
    ComposeTarget,
    ContainerTarget,
    Deadline,
    DeadlineDetail,
    Failure,
    NodeTarget,
    Outcome,
    ServiceTarget,
    StackTarget,
    Success,
    capture_compose,
    capture_containers,
    capture_nodes,
    capture_service,
    wait,
)
from pywhales.convergence import _wire as wire_types
from pywhales.convergence._service import ServiceObservation
from pywhales.exceptions import ObservationCancelled, ObservationTimeout
from pywhales.inventory import InspectionPolicy
from pywhales.telemetry import LaunchRecord, RefusalRecord, TelemetryRecord


@pytest.fixture
def policy() -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1, max_argv_bytes=65536, max_response_bytes=65536
    )


@pytest.fixture
def fake_cli(tmp_path: Path) -> DockerClient:
    script = tmp_path / "docker.py"
    script.write_text("""import json, pathlib, sys, threading
root = pathlib.Path(__file__).parent
args = sys.argv[1:]
with (root / "calls").open("a") as log:
    log.write(json.dumps(args) + "\\n")
data = json.loads((root / "data.json").read_text())
calls = [json.loads(line) for line in (root / "calls").read_text().splitlines()]
hang = data.get("hang_at")
if hang and args == hang["args"] and calls.count(args) == hang["occurrence"]:
    (root / "started").write_text(str(__import__("os").getpid()))
    if "notify" in hang:
        with open(hang["notify"], "w") as signal:
            signal.write("started")
    threading.Event().wait()
tasks = data["tasks"]
for identity, sequence in data.get("task_sequences", {}).items():
    count = sum(call[:2] == ["service", "ps"] and call[-1] == identity for call in calls)
    tasks = [item for item in tasks if item["ServiceID"] != identity] + sequence[min(max(count - 1, 0), len(sequence) - 1)]
if args[:2] == ["node", "inspect"]:
    found, failure = [], None
    for identity in args[2:]:
        entries = data.get("nodes", {}).get(identity, [None])
        count = sum(call[:2] == args[:2] and identity in call[2:] for call in calls)
        result = entries[min(count, len(entries)) - 1]
        if result is None:
            failure = failure or "Error response from daemon: node " + identity + " not found\\n"
        elif isinstance(result, dict) and "error" in result:
            failure = failure or result["error"]
        else:
            found += result
    if failure is None or found:
        print(json.dumps(found))
    if failure:
        sys.stderr.write(failure)
        sys.exit(1)
elif args[:2] == ["service", "inspect"]:
    found, failure = [], None
    for identity in args[2:]:
        sequence = data.get("sequences", {}).get(identity)
        count = sum(call[:2] == args[:2] and identity in call[2:] for call in calls)
        entry = sequence[min(count, len(sequence)) - 1] if sequence else data["services"][identity]
        if entry is None:
            failure = failure or "Error: No such service: " + identity + "\\n"
        elif "error" in entry:
            failure = failure or entry["error"]
        else:
            found.append(entry)
    if failure is None or found:
        print(json.dumps(found))
    if failure:
        sys.stderr.write(failure)
        sys.exit(1)
elif args[:2] == ["service", "ps"]:
    if (root / "hang").exists():
        (root / "started").touch()
        threading.Event().wait()
    print("\\n".join(task["ID"] for task in tasks if task["ServiceID"] == args[-1]))
elif args[:3] == ["inspect", "--type", "task"]:
    overrides = data.get("task_inspect_overrides", {})
    vanished = data.get("vanished_tasks", [])
    mode = "batch" if len(args) > 4 else "single"
    errors = [data.get("task_errors", {}).get(identity, {}).get(mode) for identity in args[3:]]
    found = []
    for identity, error in zip(args[3:], errors):
        if error is None:
            found += [overrides[identity]] if identity in overrides else [item for item in tasks if item["ID"] == identity and identity not in vanished]
    print(json.dumps(found))
    if any(errors):
        sys.stderr.write("".join(error for error in errors if error))
        sys.exit(1)
    if len(args) > 4 and len(found) < len(args) - 3:
        sys.stderr.write("Error: No such task\\n")
        sys.exit(1)
elif args[:3] == ["inspect", "--type", "container"] and "standalone" in data:
    found, absent = [], False
    for reference in args[3:]:
        entries = data["standalone"].get(reference, [])
        count = sum(call[:3] == args[:3] and reference in call[3:] for call in calls)
        result = entries[min(count, len(entries)) - 1] if entries else None
        if result is None:
            absent = True
            sys.stderr.write("Error: No such container: " + reference + "\\n")
        else:
            found += result
    if found or len(args) > 4:
        print(json.dumps(found))
    if absent:
        sys.exit(1)
elif args[0] == "compose" or args[:3] == ["inspect", "--type", "container"]:
    snapshots = data["compose"]
    cycle = sum(call[0] == "compose" for call in calls)
    snapshot = snapshots[min(cycle, len(snapshots)) - 1]
    members = snapshot["containers"]
    if args[0] == "compose":
        selected = args[args.index("--quiet") + 1:]
        label = "com.docker.compose.service"
        print(snapshot["raw_listing"] if "raw_listing" in snapshot else "\\n".join(
            identity for identity in snapshot["listing"]
            if identity not in members or not selected or members[identity]["Config"]["Labels"][label] in selected
        ))
    elif any(ref in snapshot.get("errors", {}) for ref in args[3:]):
        sys.stderr.write(next(snapshot["errors"][ref] for ref in args[3:] if ref in snapshot["errors"]))
        sys.exit(1)
    elif any(ref in snapshot.get("raw", {}) for ref in args[3:]):
        print(next(snapshot["raw"][ref] for ref in args[3:] if ref in snapshot["raw"]))
    else:
        found = [members[ref] for ref in args[3:] if ref in members]
        if found:
            print(json.dumps(found))
        if len(found) < len(args) - 3:
            sys.stderr.write("Error: No such container: " + next(ref for ref in args[3:] if ref not in members) + "\\n")
            sys.exit(1)
elif args[:2] in (["stack", "deploy"], ["service", "update"]):
    pass
else:
    sys.exit(2)
""")
    return DockerClient(client_call=[sys.executable, str(script)])


def service(identity: str = "service-a", replicas: int = 1) -> dict[str, Any]:
    return {
        "ID": identity,
        "Version": {"Index": 5},
        "Spec": {
            "Mode": {"Replicated": {"Replicas": replicas}},
            "TaskTemplate": {
                "ContainerSpec": {
                    "Image": "example:1",
                    "Mounts": [{"Target": "/data", "Future": {"A": 2}}],
                },
                "ForceUpdate": 3,
            },
        },
    }


def task(
    identity: str = "task-a", service_id: str = "service-a", slot: int = 1
) -> dict[str, Any]:
    return {
        "ID": identity,
        "ServiceID": service_id,
        "Slot": slot,
        "DesiredState": "running",
        "Status": {"State": "running"},
        "Spec": {**service()["Spec"]["TaskTemplate"], "Runtime": "container"},
    }


def store(
    path: Path, services: list[dict[str, Any]], tasks: list[dict[str, Any]]
) -> None:
    (path / "data.json").write_text(
        json.dumps(
            {"services": {item["ID"]: item for item in services}, "tasks": tasks}
        )
    )


def capture(
    client: DockerClient, policy: InspectionPolicy, identity: str = "service-a"
) -> ServiceTarget:
    result = capture_service(client, identity, policy=policy, timeout=2)
    assert isinstance(result, ServiceTarget)
    return result


def test_matching_template_converges_via_fake_cli(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(tmp_path, [service()], [task()])
    target = capture(fake_cli, policy)
    assert isinstance(
        wait(target, policy=policy, timeout=2, poll_interval=0.01), Success
    )
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls == [
        ["service", "inspect", "service-a"],
        ["service", "inspect", "service-a"],
        ["service", "ps", "--quiet", "--no-trunc", "service-a"],
        ["inspect", "--type", "task", "task-a"],
        ["service", "inspect", "service-a"],
    ]


@pytest.mark.parametrize("mutation", ["stale", "missing", "duplicate", "history"])
def test_insufficient_current_task_evidence_never_succeeds(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, mutation: str
) -> None:
    current = task()
    tasks = [current]
    if mutation == "stale":
        current["Spec"]["ContainerSpec"]["Mounts"][0]["Future"]["A"] = 9
    elif mutation == "missing":
        del current["Spec"]
    elif mutation == "duplicate":
        tasks.append(task("task-b"))
    else:
        current["DesiredState"] = "shutdown"
    store(tmp_path, [service()], tasks)
    result = wait(
        capture(fake_cli, policy), policy=policy, timeout=0.2, poll_interval=1
    )
    assert isinstance(result, Deadline)


@pytest.mark.parametrize(
    "state,expected",
    [
        ("paused", "update_failed"),
        ("rollback_started", "update_failed"),
        ("rollback_paused", "update_failed"),
        ("rollback_completed", "update_failed"),
        ("failed", "update_failed"),
        ("mystery", "malformed"),
    ],
)
def test_failed_update_states_are_terminal(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    state: str,
    expected: str,
) -> None:
    snapshot = service()
    snapshot["UpdateStatus"] = {"State": state}
    store(tmp_path, [snapshot], [task()])
    result = wait(
        capture(fake_cli, policy), policy=policy, timeout=2, poll_interval=0.01
    )
    assert (
        isinstance(result, Failure)
        and result.reason == expected
        and result.state == (None if state == "mystery" else state)
    )


@pytest.mark.parametrize("state", [None, "completed", "updating"])
def test_update_progress_state(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, state: str | None
) -> None:
    snapshot = service()
    if state is not None:
        snapshot["UpdateStatus"] = {"State": state}
    store(tmp_path, [snapshot], [task()])
    result = wait(
        capture(fake_cli, policy),
        policy=policy,
        timeout=0.4 if state == "updating" else 3,
        poll_interval=1,
    )
    assert isinstance(result, Deadline if state == "updating" else Success)


@pytest.mark.parametrize(
    "mode",
    [
        {"Global": {}},
        {"ReplicatedJob": {"MaxConcurrent": 0}},
        {"GlobalJob": {}},
        {},
        {"Replicated": {}},
        {"Replicated": {"Replicas": -1}},
    ],
)
def test_unsupported_modes_fail_closed(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mode: dict[str, Any],
) -> None:
    snapshot = service()
    snapshot["Spec"]["Mode"] = mode
    store(tmp_path, [snapshot], [])
    result = capture_service(fake_cli, "service-a", policy=policy, timeout=2)
    assert isinstance(result, Failure) and result.reason == "unsupported"


def test_zero_and_fixed_stack_membership(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(
        tmp_path,
        [service(replicas=0), service("service-b")],
        [task(service_id="service-b")],
    )
    target = StackTarget(
        services=(capture(fake_cli, policy), capture(fake_cli, policy, "service-b"))
    )
    assert isinstance(
        wait(target, policy=policy, timeout=2, poll_interval=0.01), Success
    )


def test_stack_rejects_mutable_membership(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(tmp_path, [global_service()], [])
    members: Any = [capture_global(fake_cli, policy)]
    with pytest.raises(ValueError):
        StackTarget(services=members)


STAGES = [pytest.param(1, id="cycle"), pytest.param(2, id="final-recheck")]
SPEC_DRIFT = [
    pytest.param("Labels", {"team": "blue"}, id="labels"),
    pytest.param(
        "UpdateConfig", {"Parallelism": 2, "Order": "stop-first"}, id="update-config"
    ),
    pytest.param("EndpointSpec", {"Mode": "dnsrr"}, id="endpoint"),
    pytest.param("FutureField", {"Nested": [1, 3]}, id="unknown-field"),
]


def configured_service(identity: str = "service-a") -> dict[str, Any]:
    """Return a service whose Spec holds fields besides Mode and TaskTemplate."""
    snapshot = service(identity)
    snapshot["Spec"].update(
        Name=identity,
        Labels={"team": "red"},
        UpdateConfig={"Parallelism": 1, "Order": "stop-first"},
        EndpointSpec={"Mode": "vip"},
        FutureField={"Nested": [1, 2]},
    )
    return snapshot


def status_bumped(snapshot: dict[str, Any], state: str = "completed") -> dict[str, Any]:
    """Return the service after the manager advanced its revision to report status.

    The desired Spec is untouched; only manager-owned fields move.
    """
    return {
        **snapshot,
        "Version": {"Index": snapshot["Version"]["Index"] + 1},
        "UpdatedAt": "2026-12-19T00:00:00Z",
        "PreviousSpec": {"Name": "previous"},
        "Endpoint": {"VirtualIPs": []},
        "UpdateStatus": {"State": state, "Message": "reported by the manager"},
    }


def spec_changed(snapshot: dict[str, Any], **changes: object) -> dict[str, Any]:
    """Return the service with desired Spec fields replaced and its revision kept.

    The unchanged revision shows that only the Spec decides the generation.
    """
    return {**snapshot, "Spec": {**snapshot["Spec"], **changes}}


def script_services(
    path: Path, sequences: Mapping[str, Sequence[dict[str, Any] | None]]
) -> None:
    """Make the fake CLI answer each service's nth inspection from its sequence."""
    data = json.loads((path / "data.json").read_text())
    data["sequences"] = sequences
    (path / "data.json").write_text(json.dumps(data))


@pytest.mark.parametrize("stage", STAGES)
def test_status_only_revision_bump_keeps_the_captured_generation(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, stage: int
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    script_services(
        tmp_path, {"service-a": [snapshot] * stage + [status_bumped(snapshot)]}
    )
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == Success()
    assert target.version == 5


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("field,value", SPEC_DRIFT)
def test_spec_change_outside_the_template_is_superseded(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: int,
    field: str,
    value: object,
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    changed = spec_changed(snapshot, **{field: value})
    script_services(tmp_path, {"service-a": [snapshot] * stage + [changed]})
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == Failure(reason="superseded", service_id="service-a")
    assert len(launches(tmp_path, ["service", "ps"])) == stage - 1


@pytest.mark.parametrize(
    "runtime,expected",
    [
        ("container", Success()),
        ("plugin", Failure(reason="superseded", service_id="service-a")),
    ],
)
def test_only_the_default_runtime_is_normalized_in_the_spec(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    runtime: str,
    expected: Outcome,
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    template = {**snapshot["Spec"]["TaskTemplate"], "Runtime": runtime}
    store(tmp_path, [spec_changed(snapshot, TaskTemplate=template)], [task()])
    assert wait(target, policy=policy, timeout=2, poll_interval=0.01) == expected


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize(
    "state,expected",
    [
        (
            "paused",
            Failure(reason="update_failed", service_id="service-a", state="paused"),
        ),
        ("mystery", Failure(reason="malformed", service_id="service-a")),
    ],
)
def test_update_status_reported_with_a_revision_bump_is_not_supersession(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: int,
    state: str,
    expected: Outcome,
) -> None:
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    script_services(
        tmp_path, {"service-a": [snapshot] * stage + [status_bumped(snapshot, state)]}
    )
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == expected


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("state", ["rollback_started", "rollback_completed"])
def test_a_rollback_that_rewrites_the_spec_is_superseded(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: int,
    state: str,
) -> None:
    """The manager copies the previous spec back, so the captured one is replaced."""
    snapshot = configured_service()
    store(tmp_path, [snapshot], [task()])
    target = capture(fake_cli, policy)
    rolled_back = status_bumped(spec_changed(snapshot, Labels={"team": "old"}), state)
    script_services(tmp_path, {"service-a": [snapshot] * stage + [rolled_back]})
    result = wait(target, policy=policy, timeout=2, poll_interval=0.01)
    assert result == Failure(reason="superseded", service_id="service-a")


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("spec_drift", [False, True])
def test_stack_generation_follows_the_spec_at_the_cycle_and_the_fence(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    stage: int,
    spec_drift: bool,
) -> None:
    names = many_services(3)
    base = [configured_service(name) for name in names]
    store(
        tmp_path,
        base,
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    target = stack_of(fake_cli, policy, names)
    changed = (
        spec_changed(base[1], Labels={"team": "blue"})
        if spec_drift
        else status_bumped(base[1])
    )
    script_services(tmp_path, {names[1]: [base[1]] * stage + [changed]})
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == (
        Failure(reason="superseded", service_id=names[1]) if spec_drift else Success()
    )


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
    from pywhales.exceptions import ObservationTimeout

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
    from pywhales.exceptions import ObservationTimeout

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
    from pywhales.exceptions import ObservationTimeout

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
    from pywhales.exceptions import ObservationTimeout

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


def global_service(identity: str = "service-a") -> dict[str, Any]:
    snapshot = service(identity)
    snapshot["Spec"]["Mode"] = {"Global": {}}
    return snapshot


def job_service(*, global_job: bool = False, iteration: int = 1) -> dict[str, Any]:
    snapshot = service()
    snapshot["Spec"]["Mode"] = (
        {"GlobalJob": {}} if global_job else {"ReplicatedJob": {"TotalCompletions": 2}}
    )
    snapshot["JobStatus"] = {"JobIteration": {"Index": iteration} if iteration else {}}
    return snapshot


def job_task(
    identity: str, slot: int, iteration: int, state: str = "complete"
) -> dict[str, Any]:
    current = task(identity, slot=slot)
    current["JobIteration"] = {"Index": iteration} if iteration else {}
    current["Status"]["State"] = state
    current["DesiredState"] = "shutdown"
    return current


@pytest.mark.parametrize("global_job", [False, True])
def test_job_current_iteration_completes_via_fake_cli(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, global_job: bool
) -> None:
    snapshot = job_service(global_job=global_job, iteration=0)
    first, second = job_task("a", 0, 0), job_task("b", 1, 0)
    first["NodeID"], second["NodeID"] = "node-a", "node-b"
    snapshot["UpdateStatus"] = {"State": "failed"}
    store(tmp_path, [snapshot], [first, second])
    target = (
        capture_global(fake_cli, policy) if global_job else capture(fake_cli, policy)
    )
    assert isinstance(wait(target, policy=policy, timeout=5, poll_interval=1), Success)


@pytest.mark.parametrize("stage", [1, 2])
def test_job_rerun_supersedes_at_cycle_or_final_recheck(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, stage: int
) -> None:
    snapshot = job_service()
    store(tmp_path, [snapshot], [job_task("a", 0, 1), job_task("b", 1, 1)])
    target = capture(fake_cli, policy)
    changed = job_service(iteration=2)
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {"service-a": [snapshot] * stage + [changed]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert isinstance(result, Failure) and result.reason == "superseded"


def test_job_version_bump_is_not_a_new_generation(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    snapshot = job_service()
    store(tmp_path, [snapshot], [job_task("a", 0, 1), job_task("b", 1, 1)])
    target = capture(fake_cli, policy)
    snapshot["Version"]["Index"] += 1
    store(tmp_path, [snapshot], [job_task("a", 0, 1), job_task("b", 1, 1)])
    assert isinstance(wait(target, policy=policy, timeout=5, poll_interval=1), Success)


def test_job_generation_ignores_spec_outside_mode_and_template(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    snapshot = job_service()
    done = [job_task("a", 0, 1), job_task("b", 1, 1)]
    store(tmp_path, [snapshot], done)
    target = capture(fake_cli, policy)
    store(tmp_path, [spec_changed(snapshot, Labels={"team": "blue"})], done)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Success()


def test_job_template_change_is_superseded(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    snapshot = job_service()
    done = [job_task("a", 0, 1), job_task("b", 1, 1)]
    store(tmp_path, [snapshot], done)
    target = capture(fake_cli, policy)
    template = {**snapshot["Spec"]["TaskTemplate"], "ForceUpdate": 4}
    store(tmp_path, [spec_changed(snapshot, TaskTemplate=template)], done)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="superseded", service_id="service-a")


@pytest.mark.parametrize(
    "condition,expected",
    [
        ("none", "failure"),
        ("any", "deadline"),
        (None, "deadline"),
        ("future", "deadline"),
    ],
)
def test_job_failures_and_stale_tasks(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    condition: str | None,
    expected: str,
) -> None:
    snapshot = job_service()
    if condition is not None:
        snapshot["Spec"]["TaskTemplate"]["RestartPolicy"] = {"Condition": condition}
    store(tmp_path, [snapshot], [job_task("a", 0, 1, "failed"), job_task("old", 1, 0)])
    result = wait(capture(fake_cli, policy), policy=policy, timeout=2, poll_interval=5)
    if expected == "failure":
        assert isinstance(result, Failure) and result.reason == "completion_failed"
    else:
        assert isinstance(result, Deadline) and result.detail == DeadlineDetail(
            1, missing_ready_slots=1
        )


def test_job_retry_replacement_same_slot_is_not_duplicate(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(
        tmp_path,
        [job_service()],
        [job_task("a", 0, 1, "failed"), job_task("b", 0, 1), job_task("c", 1, 1)],
    )
    assert isinstance(
        wait(capture(fake_cli, policy), policy=policy, timeout=5, poll_interval=1),
        Success,
    )


def test_global_job_stale_completion_does_not_count(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    first, stale = job_task("a", 0, 1), job_task("b", 0, 0)
    first["NodeID"], stale["NodeID"] = "node-a", "node-b"
    store(tmp_path, [job_service(global_job=True)], [first, stale])
    result = wait(
        capture_global(fake_cli, policy), policy=policy, timeout=2, poll_interval=5
    )
    assert isinstance(result, Deadline)
    assert result.detail == DeadlineDetail(1, missing_ready_nodes=1)


def test_job_without_status_is_malformed(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    snapshot = job_service()
    del snapshot["JobStatus"]
    store(tmp_path, [snapshot], [])
    result = capture_service(fake_cli, "service-a", policy=policy, timeout=2)
    assert isinstance(result, Failure) and result.reason == "malformed"


def global_task(
    identity: str, node_id: str, service_id: str = "service-a"
) -> dict[str, Any]:
    current = task(identity, service_id)
    current.pop("Slot")
    current["NodeID"] = node_id
    return current


def capture_global(
    client: DockerClient, policy: InspectionPolicy, identity: str = "service-a"
) -> ServiceTarget:
    result = capture_service(
        client,
        identity,
        policy=policy,
        timeout=5,
        approved_node_ids=("node-a", "node-b"),
    )
    assert isinstance(result, ServiceTarget)
    return result


@pytest.mark.parametrize(
    "membership", [(), ("node-a", "node-a"), ("",), (1,), ["node-a"]]
)
def test_global_capture_rejects_invalid_membership_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    membership: tuple[str, ...],
) -> None:
    with pytest.raises(ValueError):
        capture_service(
            fake_cli,
            "service-a",
            policy=policy,
            timeout=5,
            approved_node_ids=membership,
        )
    assert not (tmp_path / "calls").exists()


def test_capture_freezes_global_membership_and_rejects_replicated_override(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store(tmp_path, [global_service(), service("service-b")], [])
    target = capture_global(fake_cli, policy)
    assert target.mode == "global" and target.approved_node_ids == ("node-a", "node-b")
    result = capture_service(
        fake_cli, "service-b", policy=policy, timeout=5, approved_node_ids=("node-a",)
    )
    assert isinstance(result, Failure) and result.reason == "unsupported"


@pytest.mark.parametrize(
    "mutation, expected",
    [
        ("absent", DeadlineDetail(1, missing_ready_nodes=1)),
        (
            "missing",
            DeadlineDetail(1, missing_ready_nodes=1, missing_node_assignments=1),
        ),
        ("empty", DeadlineDetail(1, missing_ready_nodes=1, missing_node_assignments=1)),
        (
            "duplicate",
            DeadlineDetail(1, missing_ready_nodes=1, duplicate_node_assignments=1),
        ),
        ("extra-duplicate", DeadlineDetail(1, duplicate_node_assignments=1)),
        ("outside", DeadlineDetail(1, missing_ready_nodes=1, outside_approved_nodes=1)),
        ("extra-outside", DeadlineDetail(1, outside_approved_nodes=1)),
        ("stale", DeadlineDetail(1, missing_ready_nodes=1, stale_templates=1)),
        ("nonrunning", DeadlineDetail(1, missing_ready_nodes=1, non_running_tasks=1)),
        ("history", DeadlineDetail(1, missing_ready_nodes=1)),
    ],
)
def test_global_membership_blockers_are_safe_affected_service_counts(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mutation: str,
    expected: DeadlineDetail,
) -> None:
    first, second = global_task("task-a", "node-a"), global_task("task-b", "node-b")
    tasks = [first, second]
    if mutation == "absent":
        tasks.pop()
    elif mutation == "missing":
        del second["NodeID"]
    elif mutation == "empty":
        second["NodeID"] = ""
    elif mutation == "duplicate":
        second["NodeID"] = "node-a"
    elif mutation == "extra-duplicate":
        tasks.append(global_task("task-c", "node-a"))
    elif mutation == "outside":
        second["NodeID"] = "private-outside-node"
    elif mutation == "extra-outside":
        tasks.append(global_task("task-c", "private-outside-node"))
    elif mutation == "stale":
        second["Spec"]["ContainerSpec"]["Image"] = "private-template"
    elif mutation == "nonrunning":
        second["Status"]["State"] = "starting"
    else:
        second["DesiredState"] = "shutdown"
    store(tmp_path, [global_service()], tasks)
    result = wait(
        capture_global(fake_cli, policy), policy=policy, timeout=4, poll_interval=10
    )
    assert isinstance(result, Deadline) and result.detail == expected
    assert "node-a" not in repr(result) and "private" not in repr(result)


@pytest.mark.parametrize("node_id", [None, 4, True, [], {}])
def test_global_malformed_node_wire_fails_safely(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, node_id: object
) -> None:
    current = global_task("task-a", "node-a")
    current["NodeID"] = node_id
    store(tmp_path, [global_service()], [current])
    result = wait(
        capture_global(fake_cli, policy), policy=policy, timeout=5, poll_interval=1
    )
    assert isinstance(result, Failure) and result.reason == "observation"
    assert "NodeID" not in repr(result)


@pytest.mark.parametrize("field", ["ID", "ServiceID"])
def test_global_mismatched_task_identity_fails_safely(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, field: str
) -> None:
    current = global_task("task-a", "node-a")
    store(tmp_path, [global_service()], [current])
    data = json.loads((tmp_path / "data.json").read_text())
    data["task_inspect_overrides"] = {"task-a": {**current, field: "wrong-id"}}
    (tmp_path / "data.json").write_text(json.dumps(data))
    result = wait(
        capture_global(fake_cli, policy), policy=policy, timeout=5, poll_interval=1
    )
    assert isinstance(result, Failure) and result.reason == "observation"
    assert "wrong-id" not in repr(result)


def test_global_reassignment_and_history_converge_in_mixed_stack(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    first = global_task("task-a", "node-a")
    wrong = global_task("task-b", "node-a")
    replacement = global_task("task-c", "node-b")
    history = {**wrong, "DesiredState": "shutdown"}
    store(
        tmp_path,
        [global_service(), service("service-b")],
        [task("task-d", "service-b")],
    )
    target = StackTarget(
        services=(
            capture_global(fake_cli, policy),
            capture(fake_cli, policy, "service-b"),
        )
    )
    data = json.loads((tmp_path / "data.json").read_text())
    data["task_sequences"] = {
        "service-a": [[first, wrong], [first, history, replacement]]
    }
    (tmp_path / "data.json").write_text(json.dumps(data))
    assert isinstance(
        wait(target, policy=policy, timeout=10, poll_interval=0.01), Success
    )
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert (
        sum(call[:2] == ["service", "ps"] and call[-1] == "service-a" for call in calls)
        == 2
    )
    assert calls[-2:] == [
        ["service", "inspect", "service-a"],
        ["service", "inspect", "service-b"],
    ]


def test_global_final_recheck_detects_supersession_in_mixed_stack(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    first, second = global_service(), service("service-b")
    store(
        tmp_path,
        [first, second],
        [
            global_task("task-a", "node-a"),
            global_task("task-b", "node-b"),
            task("task-c", "service-b"),
        ],
    )
    target = StackTarget(
        services=(
            capture_global(fake_cli, policy),
            capture(fake_cli, policy, "service-b"),
        )
    )
    changed = spec_changed(first, Labels={"team": "blue"})
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {"service-a": [first, first, changed]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    result = wait(target, policy=policy, timeout=10, poll_interval=1)
    assert isinstance(result, Failure) and result.reason == "superseded"


def test_global_partial_recheck_retains_previous_complete_cycle_and_reaps_child(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = global_task("task-a", "node-a")
    second = global_task("task-b", "node-b")
    store(
        tmp_path,
        [global_service(), service("service-b")],
        [task("task-c", "service-b")],
    )
    target = StackTarget(
        services=(
            capture_global(fake_cli, policy),
            capture(fake_cli, policy, "service-b"),
        )
    )
    data = json.loads((tmp_path / "data.json").read_text())
    stale = global_task("task-a", "node-a")
    stale["Spec"]["ForceUpdate"] = 99
    data["task_sequences"] = {"service-a": [[], [stale], [first, second]]}
    data["hang_at"] = {"args": ["service", "inspect", "service-b"], "occurrence": 5}
    (tmp_path / "data.json").write_text(json.dumps(data))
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
    result = wait(target, policy=policy, timeout=10, poll_interval=0.01)
    assert isinstance(result, Deadline)
    assert result.detail == DeadlineDetail(2, missing_ready_nodes=1, stale_templates=1)
    assert (tmp_path / "started").exists()
    assert all(process.returncode is not None for process in processes)
    assert all(
        process.stdout is not None and process.stdout.closed for process in processes
    )
    assert all(
        process.stderr is not None and process.stderr.closed for process in processes
    )
    calls = [json.loads(line) for line in (tmp_path / "calls").read_text().splitlines()]
    assert calls[-1] == ["service", "inspect", "service-b"]
    assert calls.count(calls[-1]) == 5


A, B, C = ("a" * 64, "b" * 64, "c" * 64)
SECRETS = (A, B, C, "web", "private-project", "private-label", "private-name")
SECRETS += ("hash-1", "hash-2", "credential-payload")
PS = ["compose", "ps", "--all", "--quiet", "web"]


def container(
    identity: str,
    *,
    service: str = "web",
    status: str = "running",
    health: str | None = None,
    config_hash: str = "hash-1",
    oneoff: bool = False,
    restarting: bool = False,
    paused: bool = False,
    exit_code: int = 0,
    restarts: int | None = None,
) -> dict[str, Any]:
    state: dict[str, Any] = {
        "Status": status,
        "Running": status in {"running", "restarting", "paused"},
        "Restarting": restarting,
        "Paused": paused,
        "ExitCode": exit_code,
    }
    if health is not None:
        state["Health"] = {"Status": health, "Log": [{"Output": "credential-payload"}]}
    wire: dict[str, Any] = {
        "Id": identity,
        "Name": "/private-name",
        "State": state,
        "Config": {
            "Env": ["TOKEN=credential-payload"],
            "Cmd": ["--password=credential-payload"],
            "Labels": {
                "com.docker.compose.project": "private-project",
                "com.docker.compose.service": service,
                "com.docker.compose.config-hash": config_hash,
                "com.docker.compose.oneoff": "True" if oneoff else "False",
                "com.example.private": "private-label",
            },
        },
    }
    if restarts is not None:
        wire["RestartCount"] = restarts
    return wire


def snapshot(
    *members: dict[str, Any], listing: list[str] | None = None
) -> dict[str, Any]:
    return {
        "listing": [item["Id"] for item in members] if listing is None else listing,
        "containers": {item["Id"]: item for item in members},
    }


def store_compose(path: Path, *snapshots: dict[str, Any]) -> None:
    """Replace the scripted snapshots and restart the per-cycle call count."""
    (path / "calls").unlink(missing_ok=True)
    (path / "data.json").write_text(
        json.dumps({"services": {}, "tasks": [], "compose": list(snapshots)})
    )


def compose_target(
    client: DockerClient,
    policy: InspectionPolicy,
    services: tuple[str, ...] = ("web",),
    *,
    completion: tuple[str, ...] = (),
) -> ComposeTarget:
    result = capture_compose(
        client, services, completion_services=completion, policy=policy, timeout=5
    )
    assert isinstance(result, ComposeTarget)
    return result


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


def calls_of(path: Path) -> list[list[str]]:
    return [json.loads(line) for line in (path / "calls").read_text().splitlines()]


def inspection(identity: str) -> list[str]:
    return ["inspect", "--type", "container", identity]


def listings(path: Path) -> int:
    return sum(call[0] == "compose" for call in calls_of(path))


def track_processes(
    monkeypatch: pytest.MonkeyPatch,
) -> list[subprocess.Popen[bytes]]:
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
    return processes


def assert_reaped(processes: list[subprocess.Popen[bytes]]) -> None:
    assert processes
    for process in processes:
        assert process.returncode is not None
        assert process.stdout is not None and process.stdout.closed
        assert process.stderr is not None and process.stderr.closed


def hang_at(path: Path, args: list[str], occurrence: int) -> None:
    data = json.loads((path / "data.json").read_text())
    data["hang_at"] = {"args": args, "occurrence": occurrence}
    (path / "data.json").write_text(json.dumps(data))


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


MIGRATE = ("web", "migrate")


def migrating(
    *,
    status: str = "running",
    health: str | None = None,
    restarting: bool = False,
    paused: bool = False,
    exit_code: int = 0,
) -> dict[str, Any]:
    return snapshot(
        container(A),
        container(
            B,
            service="migrate",
            status=status,
            health=health,
            restarting=restarting,
            paused=paused,
            exit_code=exit_code,
        ),
    )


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


def broken(identity: str, kind: str) -> str:
    wire = container(identity, health="healthy")
    if kind == "not-json":
        return "not json"
    if kind == "no-results":
        return "[]"
    if kind == "two-results":
        return json.dumps([wire, container(C)])
    if kind == "short-id":
        wire["Id"] = identity[:12]
    elif kind == "other-id":
        wire["Id"] = C
    elif kind == "no-state":
        del wire["State"]
    elif kind == "no-exit-code":
        del wire["State"]["ExitCode"]
    elif kind == "string-exit-code":
        wire["State"]["ExitCode"] = "0"
    elif kind == "bool-exit-code":
        wire["State"]["ExitCode"] = False
    elif kind == "string-flag":
        wire["State"]["Paused"] = "false"
    elif kind == "empty-status":
        wire["State"]["Status"] = ""
    elif kind == "numeric-health":
        wire["State"]["Health"]["Status"] = 3
    elif kind == "null-labels":
        wire["Config"]["Labels"] = None
    elif kind == "no-service-label":
        del wire["Config"]["Labels"]["com.docker.compose.service"]
    return json.dumps([wire])


def corrupted(kind: str) -> dict[str, Any]:
    damaged = snapshot(container(A, health="healthy"))
    if kind == "duplicate-listing":
        damaged["raw_listing"] = f"{A}\n{A}"
    elif kind == "blank-listing":
        damaged["raw_listing"] = f"{A}\n\n"
    else:
        damaged["raw"] = {A: broken(A, kind)}
    return damaged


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


@pytest.mark.parametrize("command", ["listing", "inspect"])
def test_compose_cancellation_reaps_hung_child(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    target = compose_target(fake_cli, policy)
    hung = PS if command == "listing" else inspection(A)
    hang_at(tmp_path, hung, 2)
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[object] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=policy, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    worker.start()
    end = time.monotonic() + 10
    while not (tmp_path / "started").exists() and time.monotonic() < end:
        Event().wait(0.01)
    assert (tmp_path / "started").exists()
    cancel.set()
    worker.join(5)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == hung


def test_compose_cancel_is_noticed_within_sleep_slices(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    store_compose(tmp_path, snapshot(container(A, health="starting")))
    target = compose_target(fake_cli, policy)
    cancel = Event()
    slices: list[float] = []

    def sleep(seconds: float) -> None:
        slices.append(seconds)
        cancel.set()

    clock = SimpleNamespace(monotonic=time.monotonic, sleep=sleep)
    monkeypatch.setattr(groups_module, "time", clock)
    result = wait(target, policy=policy, timeout=30, poll_interval=20, cancel=cancel)
    assert result == Cancelled()
    assert slices == [0.05]


@dataclass
class PauseWaits:
    """What the convergence pauses asked of their wake event, and of the timer."""

    timeouts: list[float | None] = field(default_factory=list)
    slept: list[float] = field(default_factory=list)
    blocked: Event = field(default_factory=Event)
    now: float = 100.0
    reads: int = 0
    virtual: bool = False


@pytest.fixture
def pause_waits(monkeypatch: pytest.MonkeyPatch) -> PauseWaits:
    """Record each wake-event wait of a signalled pause; blocked is set when one starts."""
    import pywhales.convergence._groups as groups_module

    record = PauseWaits()

    class Recording(Event):
        @override
        def wait(self, timeout: float | None = None) -> bool:
            record.timeouts.append(timeout)
            record.blocked.set()
            if not record.virtual:
                return super().wait(timeout)
            assert timeout is not None
            record.now += timeout
            return self.is_set()

    monkeypatch.setattr(groups_module, "Event", Recording)
    return record


def use_virtual_clock(monkeypatch: pytest.MonkeyPatch, record: PauseWaits) -> None:
    """Run the convergence modules on a clock that only pauses and sleeps advance."""
    import pywhales._observation as observation_module
    import pywhales.convergence._groups as groups_module
    import pywhales.convergence._wait as wait_module

    def monotonic() -> float:
        record.reads += 1
        assert record.reads < 10_000, "A wait polled a clock that never advances"
        return record.now

    def sleep(seconds: float) -> None:
        record.slept.append(seconds)
        record.now += seconds

    clock = SimpleNamespace(monotonic=monotonic, sleep=sleep)
    record.virtual = True
    for module in (groups_module, observation_module, wait_module):
        monkeypatch.setattr(module, "time", clock)


def pending_target(
    kind: str, client: DockerClient, policy: InspectionPolicy, path: Path
) -> ComposeTarget | ServiceTarget:
    """Capture a target that never settles, so its wait pauses between polls."""
    if kind == "compose":
        store_compose(path, snapshot(container(A, health="starting")))
        return compose_target(client, policy)
    store(path, [service()], [])
    return capture(client, policy)


@pytest.mark.parametrize("kind", ["compose", "swarm"])
@pytest.mark.parametrize("fire", ["own", "enclosing"])
def test_pause_blocks_until_any_cancel_token_signals(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    kind: str,
    fire: str,
) -> None:
    target = pending_target(kind, fake_cli, policy, tmp_path)
    own, enclosing = CancelToken(), CancelToken()
    results: list[Outcome] = []

    def run() -> None:
        with suppress(ObservationCancelled), observation(policy, cancel=enclosing):
            results.append(
                wait(target, policy=policy, timeout=30, poll_interval=20, cancel=own)
            )

    worker = Thread(target=run)
    worker.start()
    try:
        assert pause_waits.blocked.wait(10)
        (own if fire == "own" else enclosing).set()
        worker.join(5)
        assert not worker.is_alive()
    finally:
        own.set()
        enclosing.set()
        worker.join(5)
    assert results == [Cancelled()]
    (timeout,) = pause_waits.timeouts
    assert timeout is not None and timeout > 10
    assert not own._wakers and not enclosing._wakers


def test_a_plain_event_in_scope_keeps_the_timer_slices(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    target = pending_target("compose", fake_cli, policy, tmp_path)
    plain = Event()
    slices: list[float] = []

    def sleep(seconds: float) -> None:
        slices.append(seconds)
        plain.set()

    clock = SimpleNamespace(monotonic=time.monotonic, sleep=sleep)
    monkeypatch.setattr(groups_module, "time", clock)
    results: list[Outcome] = []
    with pytest.raises(ObservationCancelled), observation(policy, cancel=plain):
        results.append(
            wait(
                target,
                policy=policy,
                timeout=30,
                poll_interval=20,
                cancel=CancelToken(),
            )
        )
    assert results == [Cancelled()]
    assert slices == [0.05]
    assert pause_waits.timeouts == []


def test_pause_without_a_token_keeps_the_timer_slices(
    policy: InspectionPolicy,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module

    use_virtual_clock(monkeypatch, pause_waits)
    with observation(policy) as state:
        groups_module._pause(state, 0.2)
    assert pause_waits.timeouts == []
    assert len(pause_waits.slept) >= 4
    assert max(pause_waits.slept) <= groups_module.SLEEP_SLICE
    assert sum(pause_waits.slept) == pytest.approx(0.2)


def test_signalled_swarm_pause_ends_at_the_deadline(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._wait as wait_module

    target = pending_target("swarm", fake_cli, policy, tmp_path)
    use_virtual_clock(monkeypatch, pause_waits)
    polls: list[float] = []

    def observe(_: ServiceTarget) -> ServiceObservation:
        polls.append(pause_waits.now)
        return ServiceObservation(True, False, False, False, False, False)

    monkeypatch.setattr(wait_module, "check_service", observe)
    result = wait(
        target, policy=policy, timeout=2, poll_interval=10, cancel=CancelToken()
    )
    assert isinstance(result, Deadline)
    assert polls == [100.0]
    assert pause_waits.timeouts == [2.0]
    assert pause_waits.slept == []


def test_signalled_compose_pause_honors_an_earlier_enclosing_deadline(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    pause_waits: PauseWaits,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._compose as compose_module

    target = pending_target("compose", fake_cli, policy, tmp_path)
    use_virtual_clock(monkeypatch, pause_waits)
    cycles: list[float] = []

    def check(_: ComposeTarget) -> DeadlineDetail:
        cycles.append(pause_waits.now)
        return DeadlineDetail(1, unhealthy_containers=1)

    monkeypatch.setattr(compose_module, "check_compose", check)
    results: list[Outcome] = []
    with (
        pytest.raises(ObservationTimeout),
        observation(policy, deadline=101.5, cancel=CancelToken()),
    ):
        results.append(
            wait(
                target,
                policy=policy,
                timeout=30,
                poll_interval=20,
                cancel=CancelToken(),
            )
        )
    assert results == [Deadline(DeadlineDetail(1, unhealthy_containers=1))]
    assert cycles == [100.0]
    assert pause_waits.timeouts == [1.5]
    assert pause_waits.slept == []


def test_signalled_pause_keeps_a_huge_wait_under_the_os_limit(
    policy: InspectionPolicy, pause_waits: PauseWaits
) -> None:
    import pywhales.convergence._groups as groups_module

    token = CancelToken()
    raised: list[type[Exception]] = []

    def pause() -> None:
        try:
            with observation(policy, cancel=token) as state:
                groups_module._pause(state, 1e300)
        except (ObservationCancelled, OverflowError) as error:
            raised.append(type(error))

    worker = Thread(target=pause)
    worker.start()
    try:
        assert pause_waits.blocked.wait(10)
        token.set()
        worker.join(5)
        assert not worker.is_alive()
    finally:
        token.set()
        worker.join(5)
    assert raised == [ObservationCancelled]
    assert pause_waits.timeouts == [TIMEOUT_MAX]


def test_capture_and_wait_accept_a_cancel_token_and_leave_no_registration(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(container(A)))
    token = CancelToken()
    captured = capture_compose(
        fake_cli, ("web",), policy=policy, timeout=5, cancel=token
    )
    assert isinstance(captured, ComposeTarget)
    result = wait(captured, policy=policy, timeout=5, poll_interval=0.01, cancel=token)
    assert result == Success()
    token.set()
    cancelled = capture_compose(
        fake_cli, ("web",), policy=policy, timeout=5, cancel=token
    )
    assert cancelled == Cancelled()
    assert not token._wakers


@pytest.mark.parametrize(
    "health,hung,occurrence,expected",
    [
        ("starting", "listing", 2, None),
        ("starting", "inspect", 3, DeadlineDetail(1, unhealthy_containers=1)),
        ("healthy", "listing", 3, None),
    ],
    ids=["first-listing", "second-inspect", "final-pass"],
)
def test_compose_deadline_reaps_hung_child_and_keeps_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    health: str,
    hung: str,
    occurrence: int,
    expected: DeadlineDetail | None,
) -> None:
    store_compose(tmp_path, snapshot(container(A, health=health)))
    target = compose_target(fake_cli, policy)
    command = PS if hung == "listing" else inspection(A)
    hang_at(tmp_path, command, occurrence)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(expected)
    assert (tmp_path / "started").exists()
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == command
    assert calls_of(tmp_path).count(command) == occurrence


def test_compose_every_launch_runs_under_the_observation_scope(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    from pywhales._observation import get_observation

    cancel = Event()
    scoped: list[bool] = []
    launch = inspect_module.run

    def spy(args: Sequence[object]) -> str:
        state = get_observation()
        scoped.append(
            state is not None
            and state.policy == policy
            and state.deadline is not None
            and cancel in state.cancel_tokens
        )
        return launch(args)

    monkeypatch.setattr(inspect_module, "run", spy)
    store_compose(tmp_path, snapshot(container(A)))
    captured = capture_compose(
        fake_cli, ("web",), policy=policy, timeout=5, cancel=cancel
    )
    assert isinstance(captured, ComposeTarget)
    result = wait(captured, policy=policy, timeout=5, poll_interval=0.01, cancel=cancel)
    assert result == Success()
    assert len(scoped) == len(calls_of(tmp_path)) == 6 and all(scoped)


@pytest.mark.parametrize("limit", ["max_argv_bytes", "max_response_bytes"])
@pytest.mark.parametrize("stage", ["capture", "wait"])
def test_compose_observation_limits_are_failures_with_the_cause(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: str,
    stage: str,
) -> None:
    from pywhales.exceptions import ObservationLimitError

    store_compose(tmp_path, snapshot(container(A)))
    bounded = replace(policy, **{limit: 1})
    if stage == "capture":
        result = capture_compose(fake_cli, ("web",), policy=bounded, timeout=5)
    else:
        target = compose_target(fake_cli, policy)
        result = wait(target, policy=bounded, timeout=5, poll_interval=0.01)
    assert isinstance(result, Failure) and result.reason == "observation"
    assert isinstance(result.cause, ObservationLimitError)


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


ABSENT = "<absent>"
INVALID_RESTARTS = [ABSENT, None, "2", True, 1.5, -1]
INVALID_IDS = ["absent", "null", "string", "bool", "float", "negative"]


def counted(identity: str, value: object, *, service: str = "web") -> dict[str, Any]:
    """A healthy container whose raw RestartCount is ``value`` (or missing)."""
    wire = container(identity, service=service, health="healthy")
    if value != ABSENT:
        wire["RestartCount"] = value
    return wire


def budgeted(
    client: DockerClient,
    policy: InspectionPolicy,
    services: tuple[str, ...] = ("web",),
    *,
    completion: tuple[str, ...] = (),
    budget: int = 1,
) -> ComposeTarget:
    result = capture_compose(
        client,
        services,
        completion_services=completion,
        max_restarts=budget,
        policy=policy,
        timeout=5,
    )
    assert isinstance(result, ComposeTarget)
    return result


@pytest.mark.parametrize("budget", [-1, True, False, 1.5, "1", [1]])
def test_compose_capture_rejects_invalid_restart_budget_before_launch(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, budget: object
) -> None:
    store_compose(tmp_path, snapshot(counted(A, 0)))
    invalid: Any = budget
    with pytest.raises(ValueError):
        capture_compose(
            fake_cli, ("web",), max_restarts=invalid, policy=policy, timeout=5
        )
    assert not (tmp_path / "calls").exists()


def test_compose_restart_budget_is_frozen_on_the_target_and_unset_by_default(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(counted(A, 0)))
    plain = compose_target(fake_cli, policy)
    zero = budgeted(fake_cli, policy, budget=0)
    assert plain.max_restarts is None and zero.max_restarts == 0
    assert plain != zero and zero == budgeted(fake_cli, policy, budget=0)
    assert zero != budgeted(fake_cli, policy, budget=1)
    for invalid in (-1, True, 1.5, "1"):
        bad: Any = invalid
        with pytest.raises(ValueError):
            replace(zero, max_restarts=bad)


def test_compose_restart_budget_holds_a_healthy_service_until_within_budget(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    def stage(restarts: int) -> dict[str, Any]:
        return snapshot(counted(A, restarts))

    store_compose(tmp_path, stage(0), stage(0), stage(2), stage(1), stage(0))
    target = budgeted(fake_cli, policy)
    assert wait(target, policy=policy, timeout=10, poll_interval=0.01) == Success()
    assert listings(tmp_path) == 5


def test_compose_restart_budget_final_pass_must_stay_within_budget(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ok, over = snapshot(counted(A, 1)), snapshot(counted(A, 2))
    store_compose(tmp_path, ok, ok, over, ok, ok)
    target = budgeted(fake_cli, policy)
    assert wait(target, policy=policy, timeout=10, poll_interval=0.01) == Success()
    assert listings(tmp_path) == 5


def test_compose_over_budget_service_expires_with_a_bounded_live_counter(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(tmp_path, snapshot(counted(A, 1)), snapshot(counted(A, 2)))
    target = budgeted(fake_cli, policy)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(DeadlineDetail(1, restart_budget_exceeded_containers=1))
    assert not any(secret in repr(result) for secret in SECRETS)


def test_compose_restart_counter_counts_services_once_and_joins_other_blockers(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        snapshot(
            counted(A, 3),
            counted(B, 5),
            counted(C, 2, service="db"),
            container("d" * 64, service="cache", health="starting", restarts=3),
        ),
    )
    names = ("web", "db", "cache")
    target = budgeted(fake_cli, policy, names, budget=2)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(
        DeadlineDetail(3, unhealthy_containers=1, restart_budget_exceeded_containers=2)
    )


@pytest.mark.parametrize("value", [ABSENT, "x", None, 99, -1])
def test_compose_completion_services_ignore_the_restart_budget(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, value: object
) -> None:
    done = container(B, service="migrate", status="exited")
    if value != ABSENT:
        done["RestartCount"] = value
    store_compose(tmp_path, snapshot(counted(A, 0), done))
    target = budgeted(fake_cli, policy, MIGRATE, completion=("migrate",), budget=0)
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()


def test_compose_restart_budget_keeps_completion_rules_and_joins_unfinished(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    def stage(status: str, exit_code: int = 0) -> dict[str, Any]:
        return snapshot(
            counted(A, 2),
            container(B, service="migrate", status=status, exit_code=exit_code),
        )

    store_compose(tmp_path, stage("created"))
    target = budgeted(fake_cli, policy, MIGRATE, completion=("migrate",))
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(
        DeadlineDetail(
            2, unfinished_completion_containers=1, restart_budget_exceeded_containers=1
        )
    )
    store_compose(tmp_path, stage("exited"), stage("exited", exit_code=1))
    failed = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert failed == Failure(reason="completion_failed")


@pytest.mark.parametrize(
    "value", [*INVALID_RESTARTS, 0, 99], ids=[*INVALID_IDS, "zero", "huge"]
)
def test_compose_disabled_budget_ignores_any_restart_count(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, value: object
) -> None:
    store_compose(tmp_path, snapshot(counted(A, value)))
    target = compose_target(fake_cli, policy)
    assert target.max_restarts is None
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()


@pytest.mark.parametrize("value", INVALID_RESTARTS, ids=INVALID_IDS)
def test_compose_enabled_budget_malformed_restart_count_fails_safely(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, value: object
) -> None:
    store_compose(tmp_path, snapshot(counted(A, value)))
    captured = capture_compose(
        fake_cli, ("web",), max_restarts=1, policy=policy, timeout=5
    )
    ready = snapshot(counted(A, 0))
    store_compose(tmp_path, ready, ready, snapshot(counted(A, value)))
    result = wait(
        budgeted(fake_cli, policy), policy=policy, timeout=5, poll_interval=0.01
    )
    for outcome in (captured, result):
        assert outcome == Failure(reason="malformed")
        assert isinstance(outcome, Failure) and outcome.cause is None
    assert listings(tmp_path) == 3


def test_compose_enabled_budget_validates_every_member_not_just_the_first(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    store_compose(
        tmp_path,
        snapshot(counted(A, 0), counted(B, 0)),
        snapshot(counted(A, 9), counted(B, "9")),
    )
    result = wait(
        budgeted(fake_cli, policy), policy=policy, timeout=5, poll_interval=0.01
    )
    assert result == Failure(reason="malformed")


@pytest.mark.parametrize("drift", ["hash", "membership"])
def test_compose_over_budget_replacement_or_hash_drift_stays_superseded(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, drift: str
) -> None:
    store_compose(tmp_path, snapshot(counted(A, 0)))
    target = budgeted(fake_cli, policy)
    changed = counted(A, 9)
    if drift == "hash":
        changed["Config"]["Labels"]["com.docker.compose.config-hash"] = "hash-2"
        later = snapshot(changed)
    else:
        later = snapshot(changed, counted(B, 9))
    store_compose(tmp_path, snapshot(counted(A, 0)), later)
    result = wait(target, policy=policy, timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")


def test_compose_restart_budget_deadline_reaps_hung_child_and_keeps_last_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_compose(tmp_path, snapshot(counted(A, 2)))
    target = budgeted(fake_cli, policy)
    command = inspection(A)
    hang_at(tmp_path, command, 3)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(DeadlineDetail(1, restart_budget_exceeded_containers=1))
    assert (tmp_path / "started").exists()
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == command


def store_standalone(path: Path, entries: dict[str, list[Any]]) -> None:
    (path / "data.json").write_text(
        json.dumps({"services": {}, "tasks": [], "standalone": entries})
    )


def standalone(
    identity: str,
    *,
    status: str = "running",
    health: str | None = None,
    restarts: int | None = None,
    exit_code: int = 0,
) -> dict[str, Any]:
    wire = container(
        identity, status=status, health=health, restarts=restarts, exit_code=exit_code
    )
    wire["Config"]["Labels"] = None
    return wire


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
    from pywhales.exceptions import ObservationTimeout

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


def test_standalone_final_pass_must_stay_ready(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    ready = standalone(A, health="healthy")
    unhealthy = standalone(A, health="unhealthy")
    store_standalone(tmp_path, {A: [[ready], [ready], [unhealthy]]})
    target = capture_containers(fake_cli, (A,), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(1, unhealthy_containers=1)
    )


@pytest.mark.parametrize("value", [None, "1", True, -1])
def test_standalone_enabled_restart_budget_rejects_malformed_counts(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, value: object
) -> None:
    member = standalone(A)
    member["RestartCount"] = value
    store_standalone(tmp_path, {A: [[member]]})
    assert capture_containers(
        fake_cli, (A,), max_restarts=1, policy=policy, timeout=5
    ) == Failure(reason="malformed")


def test_standalone_deadline_discards_partial_later_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._container as container_module
    import pywhales.convergence._groups as groups_module
    from pywhales.client_config import ClientConfig
    from pywhales.convergence._wire import StandaloneContainerWire
    from pywhales.exceptions import ObservationTimeout

    first = standalone(A, health="starting")
    second = standalone(B)
    store_standalone(tmp_path, {A: [[first]], B: [[second]]})
    target = capture_containers(fake_cli, (A, B), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)
    inspect = container_module.inspect_standalones
    inspections = 0

    def expire_during_second_cycle(
        config: ClientConfig, identities: Sequence[str]
    ) -> Iterator[StandaloneContainerWire]:
        nonlocal inspections
        for member in inspect(config, identities):
            inspections += 1
            if inspections == 4:
                raise ObservationTimeout()
            yield member

    monkeypatch.setattr(
        container_module, "inspect_standalones", expire_during_second_cycle
    )
    monkeypatch.setattr(groups_module, "_pause", lambda state, interval: None)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(2, unhealthy_containers=1)
    )


def test_standalone_cancellation_reaps_hung_inspection(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    member = standalone(A)
    store_standalone(tmp_path, {A: [[member]]})
    target = capture_containers(fake_cli, (A,), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)
    fifo = tmp_path / "notification"
    os.mkfifo(fifo)
    data = json.loads((tmp_path / "data.json").read_text())
    data["hang_at"] = {"args": inspection(A), "occurrence": 2, "notify": str(fifo)}
    (tmp_path / "data.json").write_text(json.dumps(data))
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[Outcome] = []
    descriptor = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=policy, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    try:
        worker.start()
        ready, _, _ = select.select([descriptor], [], [], 10)
        assert ready and os.read(descriptor, 32) == b"started"
    finally:
        cancel.set()
        worker.join(5)
        os.close(descriptor)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("exit_code", [0, 137])
@pytest.mark.parametrize("confirming", [False, True])
def test_fail_on_exit_observes_first_or_confirming_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    exit_code: int,
    confirming: bool,
) -> None:
    ready = container(A)
    exited = container(A, status="exited", exit_code=exit_code)
    stages = [ready, ready, exited] if confirming else [ready, exited]
    if kind == "compose":
        store_compose(tmp_path, *(snapshot(stage) for stage in stages))
        target = capture_compose(
            fake_cli, ("web",), fail_on_exit=True, policy=policy, timeout=5
        )
    else:
        store_standalone(tmp_path, {A: [[stage] for stage in stages]})
        target = capture_containers(
            fake_cli, (A,), fail_on_exit=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_exit is True
    attribute = next(
        field.name for field in fields(target) if field.name == "fail_on_exit"
    )
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, False)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="exited")
    assert isinstance(result, Failure) and result.cause is None
    assert len([call for call in calls_of(tmp_path) if call == inspection(A)]) == len(
        stages
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("invalid", [0, 1, None, "true", [], 1.0])
def test_fail_on_exit_rejects_non_bool_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    invalid: object,
) -> None:
    value: Any = invalid
    with pytest.raises(ValueError):
        if kind == "compose":
            capture_compose(
                fake_cli, ("web",), fail_on_exit=value, policy=policy, timeout=5
            )
        else:
            capture_containers(
                fake_cli, (A,), fail_on_exit=value, policy=policy, timeout=5
            )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("blocker", ["restarting", "over_budget"])
def test_fail_on_exit_preserves_restart_blockers(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    blocker: str,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    member = container(
        A, status="exited", restarting=blocker == "restarting", restarts=2
    )
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli,
            ("web",),
            fail_on_exit=True,
            max_restarts=2 if blocker == "restarting" else 1,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli,
            (A,),
            fail_on_exit=True,
            max_restarts=2 if blocker == "restarting" else 1,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Deadline(
        DeadlineDetail(
            1,
            non_running_containers=1,
            restarting_containers=int(blocker == "restarting"),
            restart_budget_exceeded_containers=int(blocker == "over_budget"),
        )
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("exit_code", [0, 3])
def test_fail_on_exit_keeps_completion_semantics(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    exit_code: int,
) -> None:
    member = container(A, status="exited", exit_code=exit_code)
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli,
            ("web",),
            completion_services=("web",),
            fail_on_exit=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli, (A,), completion=(A,), fail_on_exit=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == (
        Success() if exit_code == 0 else Failure(reason="completion_failed")
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
def test_fail_on_exit_requires_valid_restart_counts_for_the_complete_evaluation(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    ready_a, ready_b = container(A, restarts=0), container(B, restarts=0)
    exited = container(A, status="exited", restarts=0)
    malformed = container(B, restarts=0)
    malformed["RestartCount"] = "bad"
    if kind == "compose":
        store_compose(tmp_path, snapshot(ready_a, ready_b), snapshot(exited, malformed))
        target = capture_compose(
            fake_cli,
            ("web",),
            fail_on_exit=True,
            max_restarts=0,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(
            tmp_path, {A: [[ready_a], [exited]], B: [[ready_b], [malformed]]}
        )
        target = capture_containers(
            fake_cli,
            (A, B),
            fail_on_exit=True,
            max_restarts=0,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="malformed")
    assert isinstance(result, Failure) and result.cause is None


@pytest.mark.parametrize("kind", ["compose", "standalone"])
def test_fail_on_exit_rejects_malformed_exit_code_without_cause(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    ready = container(A)
    malformed = container(A, status="exited")
    malformed["State"]["ExitCode"] = "0"
    if kind == "compose":
        store_compose(tmp_path, snapshot(ready), snapshot(malformed))
        target = capture_compose(
            fake_cli, ("web",), fail_on_exit=True, policy=policy, timeout=5
        )
    else:
        store_standalone(tmp_path, {A: [[ready], [malformed]]})
        target = capture_containers(
            fake_cli, (A,), fail_on_exit=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="malformed")
    assert isinstance(result, Failure) and result.cause is None


@pytest.mark.parametrize("kind", ["compose", "standalone"])
def test_target_exit_policy_defaults_false_and_rejects_invalid_values(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    if kind == "compose":
        store_compose(tmp_path, snapshot(container(A)))
        target = capture_compose(fake_cli, ("web",), policy=policy, timeout=5)
    else:
        store_standalone(tmp_path, {A: [[container(A)]]})
        target = capture_containers(fake_cli, (A,), policy=policy, timeout=5)
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_exit is False
    invalid: Any = 1
    with pytest.raises(ValueError):
        replace(target, fail_on_exit=invalid)


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("confirming", [False, True])
def test_fail_on_unhealthy_on_first_or_confirming_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    confirming: bool,
) -> None:
    ready = container(A, health="healthy")
    unhealthy = container(A, health="unhealthy")
    stages = [ready, ready, unhealthy] if confirming else [ready, unhealthy]
    if kind == "compose":
        store_compose(tmp_path, *(snapshot(stage) for stage in stages))
        target = capture_compose(
            fake_cli, ("web",), fail_on_unhealthy=True, policy=policy, timeout=5
        )
    else:
        store_standalone(tmp_path, {A: [[stage] for stage in stages]})
        target = capture_containers(
            fake_cli, (A,), fail_on_unhealthy=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_unhealthy is True
    attribute = next(
        field.name for field in fields(target) if field.name == "fail_on_unhealthy"
    )
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, False)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="unhealthy")
    assert isinstance(result, Failure) and result.cause is None
    assert result.service_id is None and result.state is None


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("invalid", [0, 1, None, "true", [], 1.0])
def test_fail_on_unhealthy_rejects_non_bool_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    invalid: object,
) -> None:
    value: Any = invalid
    with pytest.raises(ValueError):
        if kind == "compose":
            capture_compose(
                fake_cli, ("web",), fail_on_unhealthy=value, policy=policy, timeout=5
            )
        else:
            capture_containers(
                fake_cli, (A,), fail_on_unhealthy=value, policy=policy, timeout=5
            )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize(
    "case,enabled,expected",
    [
        ("default", False, Deadline(DeadlineDetail(1, unhealthy_containers=1))),
        ("starting", True, Deadline(DeadlineDetail(1, unhealthy_containers=1))),
        (
            "created",
            True,
            Deadline(
                DeadlineDetail(1, non_running_containers=1, unhealthy_containers=1)
            ),
        ),
        (
            "paused",
            True,
            Deadline(DeadlineDetail(1, paused_containers=1, unhealthy_containers=1)),
        ),
        (
            "restarting",
            True,
            Deadline(
                DeadlineDetail(1, restarting_containers=1, unhealthy_containers=1)
            ),
        ),
        (
            "over_budget",
            True,
            Deadline(
                DeadlineDetail(
                    1, unhealthy_containers=1, restart_budget_exceeded_containers=1
                )
            ),
        ),
        ("missing_unconfigured", False, Success()),
        ("missing_unconfigured", True, Success()),
        (
            "missing_configured",
            True,
            Deadline(DeadlineDetail(1, unhealthy_containers=1)),
        ),
        ("completion", True, Success()),
    ],
)
def test_unhealthy_policy_eligibility_and_defaults(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    case: str,
    enabled: bool,
    expected: Outcome,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    member = container(
        A,
        status="created"
        if case == "created"
        else "exited"
        if case == "completion"
        else "running",
        health=None
        if case.startswith("missing_")
        else "starting"
        if case == "starting"
        else "unhealthy",
        restarting=case == "restarting",
        paused=case == "paused",
        restarts=2 if case == "over_budget" else 0,
    )
    if case == "missing_configured":
        member["Config"]["Healthcheck"] = {"Test": ["CMD", "check"]}

    class Options(TypedDict):
        max_restarts: int
        policy: InspectionPolicy
        timeout: float
        fail_on_unhealthy: NotRequired[bool]

    options: Options = {"max_restarts": 1, "policy": policy, "timeout": 5}
    if case != "default":
        options["fail_on_unhealthy"] = enabled
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli,
            ("web",),
            completion_services=("web",) if case == "completion" else (),
            **options,
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli, (A,), completion=(A,) if case == "completion" else (), **options
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_unhealthy is enabled
    invalid: Any = 1
    with pytest.raises(ValueError):
        replace(target, fail_on_unhealthy=invalid)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == expected


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize(
    "case", ["blocker", "completion", "malformed", "exited", "superseded"]
)
def test_unhealthy_failure_precedence_across_members(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    case: str,
) -> None:
    first = container(A, health="unhealthy", restarts=0)
    second = container(B, service="job", restarts=0)
    ready_first, ready_second = (
        container(A, restarts=0),
        container(B, service="job", restarts=0),
    )
    if case == "completion":
        second["State"]["Status"] = "exited"
        second["State"]["ExitCode"] = 3
    elif case == "malformed":
        second["RestartCount"] = "bad"
    elif case == "exited":
        second["State"]["Status"] = "exited"
    elif case == "superseded":
        second["Id"] = C
    else:
        second["State"]["Status"] = "created"
    if kind == "compose":
        store_compose(
            tmp_path, snapshot(ready_first, ready_second), snapshot(first, second)
        )
        target = capture_compose(
            fake_cli,
            ("web", "job"),
            completion_services=("job",) if case == "completion" else (),
            max_restarts=0,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(
            tmp_path, {A: [[ready_first], [first]], B: [[ready_second], [second]]}
        )
        target = capture_containers(
            fake_cli,
            (A, B),
            completion=(B,) if case == "completion" else (),
            max_restarts=0,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    expected = {
        "blocker": "unhealthy",
        "completion": "completion_failed",
        "malformed": "malformed",
        "exited": "exited",
        "superseded": "superseded",
    }
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert isinstance(result, Failure)
    assert result.reason == expected[case] and result.cause is None


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("confirming", [False, True])
def test_fail_on_restart_budget_on_first_or_confirming_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    confirming: bool,
) -> None:
    ready = container(A, restarts=1)
    over = container(A, restarts=2)
    stages = [ready, ready, over] if confirming else [ready, over]
    if kind == "compose":
        store_compose(tmp_path, *(snapshot(stage) for stage in stages))
        target = capture_compose(
            fake_cli,
            ("web",),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[stage] for stage in stages]})
        target = capture_containers(
            fake_cli,
            (A,),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_restart_budget is True
    attribute = next(
        field.name for field in fields(target) if field.name == "fail_on_restart_budget"
    )
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, False)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="restart_budget_exceeded")
    assert isinstance(result, Failure) and result.cause is None
    assert result.service_id is None and result.state is None
    assert len([call for call in calls_of(tmp_path) if call == inspection(A)]) == len(
        stages
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("invalid", [0, 1, None, "true", [], 1.0])
def test_fail_on_restart_budget_rejects_non_bool_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    invalid: object,
) -> None:
    value: Any = invalid
    with pytest.raises(ValueError):
        if kind == "compose":
            capture_compose(
                fake_cli,
                ("web",),
                max_restarts=1,
                fail_on_restart_budget=value,
                policy=policy,
                timeout=5,
            )
        else:
            capture_containers(
                fake_cli,
                (A,),
                max_restarts=1,
                fail_on_restart_budget=value,
                policy=policy,
                timeout=5,
            )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize(
    "max_restarts,dry_run", [(None, False), (1, True), (None, True)]
)
def test_fail_on_restart_budget_needs_a_budget_and_a_live_client_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    max_restarts: int | None,
    dry_run: bool,
) -> None:
    fake_cli.client_config.compose_dry_run = dry_run
    with pytest.raises(ValueError):
        if kind == "compose":
            capture_compose(
                fake_cli,
                ("web",),
                max_restarts=max_restarts,
                fail_on_restart_budget=True,
                policy=policy,
                timeout=5,
            )
        else:
            capture_containers(
                fake_cli,
                (A,),
                max_restarts=max_restarts,
                fail_on_restart_budget=True,
                policy=policy,
                timeout=5,
            )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
def test_restart_budget_policy_defaults_false_and_validates_hand_built_targets(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    member = container(A, restarts=0)
    config = fake_cli.client_config
    invalid: Any = 1
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli, ("web",), max_restarts=1, policy=policy, timeout=5
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli, (A,), max_restarts=1, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert target.fail_on_restart_budget is False
    assert replace(target, fail_on_restart_budget=True).fail_on_restart_budget is True
    with pytest.raises(ValueError):
        replace(target, fail_on_restart_budget=invalid)
    with pytest.raises(ValueError):
        replace(target, fail_on_restart_budget=True, max_restarts=None)
    with pytest.raises(ValueError):
        if isinstance(target, ComposeTarget):
            ComposeTarget(
                client_config=config,
                services=target.services,
                fail_on_restart_budget=True,
            )
        else:
            ContainerTarget(
                client_config=config,
                container_ids=target.container_ids,
                fail_on_restart_budget=True,
            )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("status", ["running", "exited"])
def test_restart_budget_blocker_is_unchanged_without_the_failure_flag(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    status: str,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    member = container(A, status=status, restarts=2)
    if kind == "compose":
        store_compose(tmp_path, snapshot(member))
        target = capture_compose(
            fake_cli,
            ("web",),
            max_restarts=1,
            fail_on_exit=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[member]]})
        target = capture_containers(
            fake_cli, (A,), max_restarts=1, fail_on_exit=True, policy=policy, timeout=5
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(
            1,
            non_running_containers=int(status == "exited"),
            restart_budget_exceeded_containers=1,
        )
    )


@pytest.mark.parametrize("kind", ["compose", "standalone"])
def test_restart_budget_failure_ignores_completion_members(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    long_running = container(A, restarts=0)
    job = container(B, service="job", status="exited", restarts=99)
    if kind == "compose":
        store_compose(tmp_path, snapshot(long_running, job))
        target = capture_compose(
            fake_cli,
            ("web", "job"),
            completion_services=("job",),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(tmp_path, {A: [[long_running]], B: [[job]]})
        target = capture_containers(
            fake_cli,
            (A, B),
            completion=(B,),
            max_restarts=1,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Success()


@pytest.mark.parametrize("kind", ["compose", "standalone"])
@pytest.mark.parametrize("other", ["completion", "malformed", "exited", "unhealthy"])
def test_restart_budget_failure_precedence_across_members(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    kind: str,
    other: str,
) -> None:
    ready_first = container(A, restarts=0)
    ready_second = container(B, service="job", restarts=0)
    first = container(A, restarts=2)
    second = container(B, service="job", restarts=0)
    if other == "completion":
        second["State"]["Status"] = "exited"
        second["State"]["ExitCode"] = 3
    elif other == "malformed":
        second["RestartCount"] = "bad"
    elif other == "exited":
        second["State"]["Status"] = "exited"
    else:
        second["State"]["Health"] = {"Status": "unhealthy"}
    if kind == "compose":
        store_compose(
            tmp_path, snapshot(ready_first, ready_second), snapshot(first, second)
        )
        target = capture_compose(
            fake_cli,
            ("web", "job"),
            completion_services=("job",) if other == "completion" else (),
            max_restarts=1,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    else:
        store_standalone(
            tmp_path, {A: [[ready_first], [first]], B: [[ready_second], [second]]}
        )
        target = capture_containers(
            fake_cli,
            (A, B),
            completion=(B,) if other == "completion" else (),
            max_restarts=1,
            fail_on_exit=True,
            fail_on_unhealthy=True,
            fail_on_restart_budget=True,
            policy=policy,
            timeout=5,
        )
    assert isinstance(target, (ComposeTarget, ContainerTarget))
    expected = {
        "completion": "completion_failed",
        "malformed": "malformed",
        "exited": "restart_budget_exceeded",
        "unhealthy": "restart_budget_exceeded",
    }
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert isinstance(result, Failure)
    assert result.reason == expected[other] and result.cause is None


def node(identity: str, *, manager: bool = False) -> dict[str, Any]:
    result: dict[str, Any] = {
        "ID": identity,
        "Version": {"Index": 1},
        "Spec": {"Role": "manager" if manager else "worker", "Availability": "active"},
        "Status": {"State": "ready"},
    }
    if manager:
        result["ManagerStatus"] = {"Reachability": "reachable", "Leader": False}
    return result


def store_nodes(path: Path, nodes: dict[str, list[Any]]) -> None:
    (path / "data.json").write_text(json.dumps({"tasks": [], "nodes": nodes}))


def captured_nodes(client: DockerClient, policy: InspectionPolicy) -> NodeTarget:
    target = capture_nodes(
        client, ("node-a", "node-b"), manager_ids=("node-a",), policy=policy, timeout=5
    )
    assert isinstance(target, NodeTarget)
    return target


def test_nodes_recover_with_version_changes_and_confirm_complete_pass(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    manager, worker = node("node-a", manager=True), node("node-b")
    down = node("node-a", manager=True)
    down["Status"]["State"] = "down"
    recovered = node("node-a", manager=True)
    recovered["Version"]["Index"] = 9
    store_nodes(
        tmp_path, {"node-a": [[manager], [down], [recovered]], "node-b": [[worker]]}
    )
    target = captured_nodes(fake_cli, policy)
    assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()
    assert calls_of(tmp_path).count(["node", "inspect", "node-b"]) == 4


@pytest.mark.parametrize(
    "nodes,managers",
    [
        ((), ()),
        (("a", "a"), ()),
        (("",), ()),
        (["a"], ()),
        (("a",), ("b",)),
        (("a",), ("a", "a")),
        (("a",), ["a"]),
        (("a",), (None,)),
    ],
)
def test_nodes_invalid_membership_rejected_before_launch(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    nodes: object,
    managers: object,
) -> None:
    selected: Any = nodes
    designated: Any = managers
    with pytest.raises(ValueError):
        capture_nodes(
            fake_cli, selected, manager_ids=designated, policy=policy, timeout=5
        )
    assert not (tmp_path / "calls").exists()


def test_node_target_is_frozen_and_dry_run_is_rejected(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    target = NodeTarget(client_config=fake_cli.client_config, node_ids=("node-a",))
    attribute = next(item.name for item in fields(target) if item.name == "node_ids")
    with pytest.raises(FrozenInstanceError):
        setattr(target, attribute, ("node-b",))
    fake_cli.client_config.compose_dry_run = True
    with pytest.raises(ValueError):
        capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert not (tmp_path / "calls").exists()
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="unsupported"
    )


@pytest.mark.parametrize(
    "flag,managers", [(1, ("node-a",)), (None, ("node-a",)), (True, ())]
)
def test_nodes_invalid_leadership_selection_rejected_before_lookup(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    flag: object,
    managers: tuple[str, ...],
) -> None:
    selected_flag: Any = flag
    with pytest.raises(ValueError):
        capture_nodes(
            fake_cli,
            ("node-a",),
            manager_ids=managers,
            require_leader=selected_flag,
            policy=policy,
            timeout=5,
        )
    with pytest.raises(ValueError):
        NodeTarget(
            client_config=fake_cli.client_config,
            node_ids=("node-a",),
            manager_ids=managers,
            require_leader=selected_flag,
        )
    assert not (tmp_path / "calls").exists()


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_nodes_malformed_leader_is_conditional_at_capture_and_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, value: object
) -> None:
    good, bad = node("node-a", manager=True), node("node-a", manager=True)
    good["ManagerStatus"]["Leader"] = True
    bad["ManagerStatus"]["Leader"] = value
    store_nodes(tmp_path, {"node-a": [[bad], [good], [bad], [bad], [bad]]})
    result = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert result == Failure(reason="malformed")
    assert isinstance(result, Failure) and result.cause is None
    target = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget) and target.require_leader is True
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Failure(reason="malformed")
    assert isinstance(result, Failure) and result.cause is None
    default = capture_nodes(
        fake_cli, ("node-a",), manager_ids=("node-a",), policy=policy, timeout=5
    )
    assert isinstance(default, NodeTarget) and not default.require_leader
    assert wait(default, policy=policy, timeout=5, poll_interval=1) == Success()


@pytest.mark.parametrize("leaders", [(None, False), (False, False), (True, True)])
def test_nodes_leader_mismatch_is_bounded_aggregate(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    leaders: tuple[bool | None, bool],
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    first, second = node("node-a", manager=True), node("node-b", manager=True)
    other = node("node-c", manager=True)
    other["ManagerStatus"]["Leader"] = True
    if leaders[0] is None:
        del first["ManagerStatus"]["Leader"]
    else:
        first["ManagerStatus"]["Leader"] = leaders[0]
    second["ManagerStatus"]["Leader"] = leaders[1]
    store_nodes(
        tmp_path, {"node-a": [[first]], "node-b": [[second]], "node-c": [[other]]}
    )
    target = capture_nodes(
        fake_cli,
        ("node-a", "node-b", "node-c"),
        manager_ids=("node-a", "node-b"),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Deadline(DeadlineDetail(3, leader_mismatch_managers=2))
    assert "node-a" not in repr(result) and "node-b" not in repr(result)


@pytest.mark.parametrize("other_leader", [True, "invalid"])
def test_nodes_leader_can_change_between_clear_passes_and_ignores_other_nodes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    other_leader: object,
) -> None:
    first, second, other = (
        node(identity, manager=True) for identity in ("node-a", "node-b", "node-c")
    )
    first["ManagerStatus"]["Leader"] = True
    del second["ManagerStatus"]["Leader"]
    other["ManagerStatus"]["Leader"] = other_leader
    first_after, second_after = (
        node("node-a", manager=True),
        node("node-b", manager=True),
    )
    second_after["ManagerStatus"]["Leader"] = True
    store_nodes(
        tmp_path,
        {
            "node-a": [[first], [first], [first_after]],
            "node-b": [[second], [second], [second_after]],
            "node-c": [[other]],
        },
    )
    target = capture_nodes(
        fake_cli,
        ("node-a", "node-b", "node-c"),
        manager_ids=("node-a", "node-b"),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Success()


@pytest.mark.parametrize("missing", [False, True])
def test_nodes_missing_or_demoted_manager_remains_pending_with_leadership(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    missing: bool,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    manager = node("node-a", manager=True)
    if missing:
        del manager["ManagerStatus"]
    else:
        manager["Spec"]["Role"] = "worker"
        manager["ManagerStatus"]["Leader"] = None
    store_nodes(tmp_path, {"node-a": [[manager]]})
    target = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(
            1,
            non_manager_nodes=int(not missing),
            unreachable_managers=int(missing),
            leader_mismatch_managers=1,
        )
    )


def test_nodes_leader_loss_on_confirming_pass_blocks_success(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    leader, follower = node("node-a", manager=True), node("node-a", manager=True)
    leader["ManagerStatus"]["Leader"] = True
    store_nodes(tmp_path, {"node-a": [[leader], [leader], [follower]]})
    target = capture_nodes(
        fake_cli,
        ("node-a",),
        manager_ids=("node-a",),
        require_leader=True,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(1, leader_mismatch_managers=1)
    )


@pytest.mark.parametrize(
    "blocker", ["state", "availability", "demotion", "missing", "unreachable"]
)
def test_nodes_blockers_are_bounded_counts_without_identity(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    blocker: str,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    manager, worker = node("node-a", manager=True), node("node-b")
    if blocker == "state":
        worker["Status"]["State"] = "disconnected"
    elif blocker == "availability":
        worker["Spec"]["Availability"] = "drain"
    elif blocker == "demotion":
        manager["Spec"]["Role"] = "worker"
        del manager["ManagerStatus"]
    elif blocker == "missing":
        del manager["ManagerStatus"]
    else:
        manager["ManagerStatus"]["Reachability"] = "unreachable"
    store_nodes(tmp_path, {"node-a": [[manager]], "node-b": [[worker]]})
    target = captured_nodes(fake_cli, policy)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert result == Deadline(
        DeadlineDetail(
            2,
            non_ready_nodes=int(blocker == "state"),
            unavailable_nodes=int(blocker == "availability"),
            non_manager_nodes=int(blocker == "demotion"),
            unreachable_managers=int(blocker in {"demotion", "missing", "unreachable"}),
        )
    )
    assert "node-a" not in repr(result) and "node-b" not in repr(result)


@pytest.mark.parametrize(
    "mutation", ["id", "state", "availability", "role", "reachability", "shape"]
)
def test_nodes_malformed_wire_is_rejected_during_capture_and_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, mutation: str
) -> None:
    good, bad = node("node-a", manager=True), node("node-a", manager=True)
    if mutation == "id":
        bad["ID"] = "other"
    elif mutation == "state":
        bad["Status"]["State"] = "future"
    elif mutation == "availability":
        bad["Spec"]["Availability"] = 1
    elif mutation == "role":
        bad["Spec"]["Role"] = "future"
    elif mutation == "reachability":
        bad["ManagerStatus"]["Reachability"] = "future"
    payload = [] if mutation == "shape" else [bad]
    store_nodes(tmp_path, {"node-a": [payload, [good], payload]})
    assert capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5) == Failure(
        reason="malformed"
    )
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="malformed"
    )


@pytest.mark.parametrize(
    "error",
    [
        "Error response from daemon: permission denied\n",
        "Error response from daemon: node other not found\n",
        "Error response from daemon: node node-a not found\npermission denied\n",
        "Error: No such container: node-a\n",
    ],
)
def test_node_unrelated_inspection_failure_is_not_disappearance(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, error: str
) -> None:
    from pywhales.exceptions import DockerException

    good = node("node-a")
    store_nodes(tmp_path, {"node-a": [[good], {"error": error}]})
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    result = wait(target, policy=policy, timeout=5, poll_interval=1)
    assert isinstance(result, Failure) and result.reason == "observation"
    assert isinstance(result.cause, DockerException)
    assert result.service_id is None


def test_node_disappearance_is_observation_at_capture_and_superseded_afterward(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import DockerException

    good = node("node-a")
    store_nodes(tmp_path, {"node-a": [None, [good], None]})
    missing = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(missing, Failure) and missing.reason == "observation"
    assert type(missing.cause) is DockerException and missing.service_id is None
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Failure(
        reason="superseded"
    )


def test_nodes_confirming_pass_regression_replaces_candidate(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    ready, down = node("node-a"), node("node-a")
    down["Status"]["State"] = "down"
    store_nodes(tmp_path, {"node-a": [[ready], [ready], [down]]})
    target = capture_nodes(fake_cli, ("node-a",), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)

    def expire(state: ObservationState, interval: float) -> None:
        raise ObservationTimeout()

    monkeypatch.setattr(groups_module, "_pause", expire)
    assert wait(target, policy=policy, timeout=5, poll_interval=1) == Deadline(
        DeadlineDetail(1, non_ready_nodes=1)
    )


@pytest.mark.parametrize("cancelled", [False, True])
@pytest.mark.parametrize("confirming", [False, True])
@pytest.mark.parametrize("require_leader", [False, True])
def test_nodes_hung_child_is_reaped_and_partial_cycle_not_published(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cancelled: bool,
    confirming: bool,
    require_leader: bool,
) -> None:
    import pywhales._bounded_capture as capture_module
    import pywhales.convergence._groups as groups_module
    from pywhales.exceptions import ObservationTimeout

    manager, worker = node("node-a", manager=True), node("node-b")
    manager["ManagerStatus"]["Leader"] = True
    down = node("node-a", manager=True)
    down["Status"]["State"] = "down"
    store_nodes(
        tmp_path, {"node-a": [[manager], [down], [manager]], "node-b": [[worker]]}
    )
    target = capture_nodes(
        fake_cli,
        ("node-a", "node-b"),
        manager_ids=("node-a",),
        require_leader=require_leader,
        policy=policy,
        timeout=5,
    )
    assert isinstance(target, NodeTarget)
    fifo = tmp_path / "notification"
    os.mkfifo(fifo)
    data = json.loads((tmp_path / "data.json").read_text())
    data["hang_at"] = {
        "args": ["node", "inspect", "node-b"],
        "occurrence": 4 if confirming else 3,
        "notify": str(fifo),
    }
    (tmp_path / "data.json").write_text(json.dumps(data))
    processes = track_processes(monkeypatch)
    descriptor = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    cancel, expired = Event(), Event()
    original_check = capture_module.check_observation

    def check(state: ObservationState) -> None:
        if expired.is_set():
            raise ObservationTimeout()
        original_check(state)

    monkeypatch.setattr(capture_module, "check_observation", check)
    monkeypatch.setattr(groups_module, "_pause", lambda state, interval: None)
    results: list[Outcome] = []
    worker_thread = Thread(
        target=lambda: results.append(
            wait(target, policy=policy, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    try:
        worker_thread.start()
        ready, _, _ = select.select([descriptor], [], [], 10)
        assert ready and os.read(descriptor, 32) == b"started"
        if cancelled:
            cancel.set()
        else:
            expired.set()
    finally:
        worker_thread.join(5)
        if worker_thread.is_alive():
            cancel.set()
            worker_thread.join(5)
        os.close(descriptor)
    assert not worker_thread.is_alive()
    assert results == [
        Cancelled()
        if cancelled
        else Deadline(
            DeadlineDetail(
                2, non_ready_nodes=1, leader_mismatch_managers=int(require_leader)
            )
        )
    ]
    assert_reaped(processes)


TASK = ["inspect", "--type", "task"]
CONTAINER = ["inspect", "--type", "container"]
NODE = ["node", "inspect"]
SERVICE = ["service", "inspect"]


def many(count: int) -> list[str]:
    return [format(index, "x").rjust(64, "0") for index in range(1, count + 1)]


def batched(policy: InspectionPolicy, size: int, **limits: int) -> InspectionPolicy:
    return replace(policy, max_references=size, **limits)


def launches(path: Path, prefix: list[str]) -> list[list[str]]:
    return [call for call in calls_of(path) if call[: len(prefix)] == prefix]


def outcome_shape(result: object) -> tuple[object, ...]:
    assert isinstance(result, Failure)
    cause = result.cause
    return (
        result.reason,
        result.service_id,
        None if cause is None else type(cause),
        None if cause is None else str(cause),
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


def task_row(identity: str, desired: str, observed: str) -> dict[str, Any]:
    row = task(identity)
    row["DesiredState"], row["Status"]["State"] = desired, observed
    return row


def add_task_data(path: Path, **extras: object) -> None:
    data = json.loads((path / "data.json").read_text())
    (path / "data.json").write_text(json.dumps({**data, **extras}))


def inspections(path: Path, identities: Sequence[str]) -> dict[str, int]:
    calls = launches(path, TASK)
    return {
        identity: sum(identity in call[len(TASK) :] for call in calls)
        for identity in identities
    }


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


def container_set(identities: Sequence[str]) -> dict[str, Any]:
    return snapshot(*(container(identity) for identity in identities))


def test_compose_inspects_containers_in_chunks_each_pass(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ids = many(5)
    store_compose(tmp_path, container_set(many(5)))
    chunks = [[*CONTAINER, *ids[0:2]], [*CONTAINER, *ids[2:4]], [*CONTAINER, ids[4]]]
    target = compose_target(fake_cli, batched(policy, 2))
    assert launches(tmp_path, CONTAINER) == chunks
    (tmp_path / "calls").unlink()
    result = wait(target, policy=batched(policy, 2), timeout=5, poll_interval=0.01)
    assert result == Success()
    assert listings(tmp_path) == 2
    assert launches(tmp_path, CONTAINER) == chunks * 2


def mismatched_id(bad: dict[str, Any]) -> None:
    bad["containers"][B]["Id"] = "z" * 64


def vanished_last(bad: dict[str, Any]) -> None:
    del bad["containers"][C]


def corrupt_middle(bad: dict[str, Any]) -> None:
    del bad["containers"][B]["State"]


def junk_reply(bad: dict[str, Any]) -> None:
    bad["raw"] = {B: "not json"}


def vanished_then_corrupt(bad: dict[str, Any]) -> None:
    del bad["containers"][A]
    corrupt_middle(bad)


def corrupt_then_vanished(bad: dict[str, Any]) -> None:
    corrupt_middle(bad)
    vanished_last(bad)


COMPOSE_FALLBACKS = [
    pytest.param(mismatched_id, 3, id="identity-mismatch"),
    pytest.param(vanished_last, 4, id="vanished"),
    pytest.param(corrupt_middle, 2, id="corrupt-item"),
    pytest.param(junk_reply, 3, id="junk-reply"),
    pytest.param(vanished_then_corrupt, 2, id="vanished-then-corrupt"),
    pytest.param(corrupt_then_vanished, 3, id="corrupt-then-vanished"),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("mutate,expected", COMPOSE_FALLBACKS)
def test_compose_batch_failures_match_single_probes_in_listing_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mutate: Callable[[dict[str, Any]], None],
    expected: int,
    stage: str,
) -> None:
    shapes: list[tuple[object, ...]] = []
    counts: list[int] = []
    for limit in (1, 3):
        bad = container_set([A, B, C])
        mutate(bad)
        if stage == "capture":
            store_compose(tmp_path, bad)
            result = capture_compose(
                fake_cli, ("web",), policy=batched(policy, limit), timeout=5
            )
        else:
            store_compose(tmp_path, container_set([A, B, C]))
            target = compose_target(fake_cli, policy)
            store_compose(tmp_path, bad)
            result = wait(
                target, policy=batched(policy, limit), timeout=5, poll_interval=0.01
            )
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, CONTAINER)))
    assert shapes[0] == shapes[1]
    assert counts[1] == expected
    if stage == "wait":
        assert shapes[0][0] in {"malformed", "superseded"} and shapes[0][2] is None
    else:
        assert shapes[0][0] in {"malformed", "observation"}


def reply_size(*wires: dict[str, Any]) -> int:
    """Return the bytes the fake CLI prints for one inspect reply, newline included."""
    return len(json.dumps(list(wires))) + 1


def test_compose_response_over_the_limit_falls_back_to_single_probes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ids = many(3)
    store_compose(tmp_path, container_set(ids))
    target = compose_target(fake_cli, policy)
    (tmp_path / "calls").unlink()
    tight = batched(policy, 3, max_response_bytes=reply_size(container(ids[0])) + 40)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    singles = [[*CONTAINER, identity] for identity in ids]
    assert launches(tmp_path, CONTAINER) == [[*CONTAINER, *ids], *singles, *singles]


@pytest.mark.parametrize("ending", ["success", "failure"])
def test_overflowed_batch_is_probed_again_only_by_the_next_wait(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, ending: str
) -> None:
    ids = many(3)
    failing = ending == "failure"
    scripted = container_set(ids)
    if failing:
        scripted["containers"][ids[1]]["State"]["Status"] = "exited"
    store_compose(tmp_path, scripted)
    target = capture_compose(
        fake_cli, ("web",), fail_on_exit=failing, policy=policy, timeout=5
    )
    assert isinstance(target, ComposeTarget)
    tight = batched(policy, 3, max_response_bytes=reply_size(container(ids[0])) + 40)
    singles = [[*CONTAINER, identity] for identity in ids]
    expected = [[*CONTAINER, *ids], *singles, *([] if failing else singles)]
    for _ in range(2):
        (tmp_path / "calls").unlink()
        result = wait(target, policy=tight, timeout=5, poll_interval=0.01)
        assert result == (Failure(reason="exited") if failing else Success())
        assert launches(tmp_path, CONTAINER) == expected


def exits(wire: dict[str, Any]) -> None:
    wire["State"]["Status"] = "exited"


def stateless(wire: dict[str, Any]) -> None:
    del wire["State"]


@pytest.mark.parametrize(
    "mutate,reason",
    [pytest.param(exits, "exited", id="exits"), pytest.param(stateless, "malformed")],
)
def test_skipping_an_overflowed_batch_still_detects_the_next_polls_change(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    mutate: Callable[[dict[str, Any]], None],
    reason: str,
) -> None:
    ids = many(3)
    healthy, changed = container_set(ids), container_set(ids)
    mutate(changed["containers"][ids[1]])
    store_compose(tmp_path, healthy)
    target = capture_compose(
        fake_cli, ("web",), fail_on_exit=True, policy=policy, timeout=5
    )
    assert isinstance(target, ComposeTarget)
    tight = batched(policy, 3, max_response_bytes=reply_size(container(ids[0])) + 40)
    shapes: list[object] = []
    traces: list[list[list[str]]] = []
    for limits in (tight, batched(tight, 1)):
        store_compose(tmp_path, healthy, changed)
        result = wait(target, policy=limits, timeout=5, poll_interval=0.01)
        shapes.append(shape_of(result))
        traces.append(launches(tmp_path, CONTAINER))
    assert shapes[0] == shapes[1]
    assert isinstance(shapes[0], tuple) and shapes[0][0] == reason
    assert traces[0] == [[*CONTAINER, *ids], *traces[1]]


@pytest.mark.parametrize("fit", [2, 1])
def test_overflow_lowers_the_chunk_size_for_the_rest_of_the_walk_and_later_walks(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, fit: int
) -> None:
    ids = many(8)
    store_compose(tmp_path, container_set(ids))
    target = compose_target(fake_cli, policy)
    (tmp_path / "calls").unlink()
    wires = [container(identity) for identity in ids]
    tight = batched(policy, 4, max_response_bytes=reply_size(*wires[:fit]) + 40)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()

    def runs(*bounds: tuple[int, int]) -> list[list[str]]:
        return [[*CONTAINER, *ids[start:stop]] for start, stop in bounds]

    singles = runs(*((index, index + 1) for index in range(8)))
    pairs = runs((0, 2), (2, 4), (4, 6), (6, 8))
    first_walk = [*runs((0, 4)), *singles[:4]]
    if fit == 2:
        first_walk += pairs[2:]
        second_walk = pairs
    else:
        first_walk += [*runs((4, 6)), *singles[4:]]
        second_walk = singles
    assert launches(tmp_path, CONTAINER) == [*first_walk, *second_walk]


@pytest.mark.parametrize(
    "budget", ["max_total_launch_attempts", "max_total_response_bytes"]
)
def test_overflow_fallback_leaves_the_budget_for_the_confirming_pass(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, budget: str
) -> None:
    ids = many(3)
    store_compose(tmp_path, container_set(ids))
    target = compose_target(fake_cli, policy)
    (tmp_path / "calls").unlink()
    one = reply_size(container(ids[0]))
    cap = one + 40
    pass_launches = 1 + len(ids)
    pass_bytes = len("\n".join(ids)) + 1 + len(ids) * one
    failed_batch_bytes = cap + 1
    needed = {
        "max_total_launch_attempts": 2 * pass_launches + 1,
        "max_total_response_bytes": 2 * pass_bytes + failed_batch_bytes,
    }
    tight = batched(policy, 3, max_response_bytes=cap, **{budget: needed[budget]})
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()


@pytest.mark.parametrize(
    "reason,lowers",
    [
        pytest.param("response", True, id="response"),
        pytest.param("total_response", False, id="total-response"),
        pytest.param("total_io", False, id="total-io"),
        pytest.param("total_launch_attempts", False, id="launch-attempts"),
        pytest.param("concurrent_children", False, id="concurrent-children"),
        pytest.param(None, False, id="launch-failure"),
    ],
)
def test_only_a_response_overflow_lowers_the_chunk_size(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    reason: str | None,
    lowers: bool,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    from pywhales.exceptions import ObservationLimitError

    ids = many(3)
    store_compose(tmp_path, container_set(ids))
    size_three = batched(policy, 3)
    target = compose_target(fake_cli, size_three)
    failure = (
        OSError("launch failed")
        if reason is None
        else ObservationLimitError(reason, 1, 2)
    )
    batches: list[Sequence[object]] = []
    launch = inspect_module.run

    def spy_run(args: Sequence[object]) -> str:
        operands = (
            list(args)[list(args).index("--type") + 2 :] if "--type" in args else []
        )
        if len(operands) > 1:
            batches.append(operands)
            if len(batches) == 1:
                raise failure
        return launch(args)

    monkeypatch.setattr(inspect_module, "run", spy_run)
    assert wait(target, policy=size_three, timeout=5, poll_interval=0.01) == Success()
    assert len(batches) == (1 if lowers else 2)


@pytest.mark.parametrize("kind", ["standalone", "nodes"])
def test_confirming_pass_skips_the_batch_that_overflowed_the_response_limit(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    target: ContainerTarget | NodeTarget
    if kind == "standalone":
        names, prefix, sample = many(3), CONTAINER, standalone
        store_standalone(tmp_path, {name: [[standalone(name)]] for name in names})
        containers = capture_containers(
            fake_cli, tuple(names), policy=policy, timeout=5
        )
        assert isinstance(containers, ContainerTarget)
        target = containers
    else:
        names, prefix, sample = many_nodes(3), NODE, node
        store_nodes(tmp_path, {name: [[node(name)]] for name in names})
        nodes = capture_nodes(fake_cli, tuple(names), policy=policy, timeout=5)
        assert isinstance(nodes, NodeTarget)
        target = nodes
    (tmp_path / "calls").unlink()
    tight = batched(policy, 3, max_response_bytes=reply_size(sample(names[0])) + 40)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    singles = [[*prefix, name] for name in names]
    assert launches(tmp_path, prefix) == [[*prefix, *names], *singles, *singles]


def bulky_service(identity: str) -> dict[str, Any]:
    wire = service(identity)
    wire["Padding"] = "x" * 1000
    return wire


def test_overflow_ceilings_are_kept_per_client_config(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "docker.py").write_text((tmp_path / "docker.py").read_text())
    other = DockerClient(client_call=[sys.executable, str(elsewhere / "docker.py")])
    names = many_services(4)
    homes, others = names[:2], names[2:]
    for path, build, members in (
        (tmp_path, bulky_service, homes),
        (elsewhere, service, others),
    ):
        store(
            path,
            [build(name) for name in members],
            [task(f"task-{name}", name) for name in members],
        )
    clients = (fake_cli, fake_cli, other, other)
    target = StackTarget(
        services=tuple(
            capture(client, policy, name)
            for client, name in zip(clients, names, strict=True)
        )
    )
    bulky = [bulky_service(name) for name in homes]
    cap = reply_size(bulky[0]) + 40
    assert reply_size(*bulky) > cap >= reply_size(*(service(name) for name in others))
    for path in (tmp_path, elsewhere):
        (path / "calls").unlink()
    tight = batched(policy, 2, max_response_bytes=cap)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    singles = [[*SERVICE, name] for name in homes]
    assert launches(tmp_path, SERVICE) == [[*SERVICE, *homes], *singles, *singles]
    assert launches(elsewhere, SERVICE) == [[*SERVICE, *others]] * 2


def test_overflow_ceilings_are_kept_per_inspect_kind(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_services(2)
    tasks = [
        task(f"task-{index}-{slot}", name, slot)
        for index, name in enumerate(names)
        for slot in (1, 2)
    ]
    services = [service(name, replicas=2) for name in names]
    store(tmp_path, services, tasks)
    target = stack_of(fake_cli, policy, names)
    cap = reply_size(*services) + 40
    assert reply_size(*tasks[:2]) > cap >= reply_size(tasks[0])
    (tmp_path / "calls").unlink()
    tight = batched(policy, 2, max_response_bytes=cap)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    ids = [item["ID"] for item in tasks]
    assert launches(tmp_path, SERVICE) == [[*SERVICE, *names]] * 2
    assert launches(tmp_path, TASK) == [
        [*TASK, *ids[:2]],
        *([*TASK, identity] for identity in ids),
    ]


HELPER, LATE_HELPER = ("d" * 64, "e" * 64)
CONNECT_FAILED = "Cannot connect to the Docker daemon. Is the docker daemon running?\n"
WEB_PAIR = snapshot(container(A), container(B))


def also_listing(scripted: dict[str, Any], gone: str = HELPER) -> dict[str, Any]:
    """List one more container that no longer inspects, like a vanished helper."""
    return {**scripted, "listing": [*scripted["listing"], gone]}


def with_errors(scripted: dict[str, Any], errors: dict[str, str]) -> dict[str, Any]:
    return {**scripted, "errors": errors}


WEB_PAIR_VANISHING = also_listing(WEB_PAIR)
MISSING_REPLIES = [
    pytest.param({}, id="classic"),
    pytest.param(
        {HELPER: f"Error response from daemon: No such container: {HELPER}\n"},
        id="daemon",
    ),
]
FAILS_CLOSED = {
    "capture": ("observation", "NoSuchContainer"),
    "wait": ("superseded", None),
}


def either_stage(kind: tuple[str, str | None]) -> dict[str, tuple[str, str | None]]:
    return {"capture": kind, "wait": kind}


def outcome_at(
    stage: str,
    client: DockerClient,
    policy: InspectionPolicy,
    path: Path,
    *scripted: dict[str, Any],
) -> object:
    """Capture, or wait on a captured web pair, over the scripted listings."""
    if stage == "capture":
        store_compose(path, *scripted)
        return capture_compose(client, ("web",), policy=policy, timeout=5)
    store_compose(path, WEB_PAIR)
    target = compose_target(client, policy)
    store_compose(path, *scripted)
    return wait(target, policy=policy, timeout=5, poll_interval=0.01)


def failure_kind(result: object) -> tuple[str, str | None]:
    assert isinstance(result, Failure)
    cause = result.cause
    return result.reason, None if cause is None else type(cause).__name__


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize("reply", MISSING_REPLIES)
def test_compose_capture_relists_once_when_a_listed_container_vanishes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    reply: dict[str, str],
) -> None:
    fresh = snapshot(container(A), container(B), container(C, oneoff=True))
    store_compose(tmp_path, with_errors(WEB_PAIR_VANISHING, reply), fresh)
    target = compose_target(fake_cli, batched(policy, limit))
    assert target.services[0].container_ids == (A, B)
    assert listings(tmp_path) == 2


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize("reply", MISSING_REPLIES)
def test_compose_wait_relists_once_and_still_needs_the_final_pass(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    reply: dict[str, str],
) -> None:
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, policy)
    fresh = snapshot(container(A), container(B), container(C, oneoff=True))
    store_compose(tmp_path, with_errors(WEB_PAIR_VANISHING, reply), fresh)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Success()
    assert listings(tmp_path) == 3


@pytest.mark.parametrize("limit", [1, 3])
def test_compose_lost_captured_container_is_superseded_without_a_relist(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, limit: int
) -> None:
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, policy)
    store_compose(tmp_path, snapshot(container(A), listing=[A, B]), WEB_PAIR)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")
    assert listings(tmp_path) == 1


@pytest.mark.parametrize("limit", [1, 3])
@pytest.mark.parametrize(
    "fresh",
    [
        snapshot(container(A), container(C)),
        snapshot(container(A), container(B), container(C)),
        snapshot(container(A), container(B, config_hash="hash-2")),
        snapshot(container(A)),
    ],
    ids=["replaced", "replica-joined", "config-hash", "captured-lost"],
)
def test_compose_judges_the_relisted_view_when_a_listed_container_vanishes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    limit: int,
    fresh: dict[str, Any],
) -> None:
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, policy)
    store_compose(tmp_path, WEB_PAIR_VANISHING, fresh)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Failure(reason="superseded")
    assert listings(tmp_path) == 2


@pytest.mark.parametrize("limit", [1, 3])
def test_compose_relisted_view_keeps_the_completion_failure(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, limit: int
) -> None:
    store_compose(tmp_path, migrating())
    target = compose_target(fake_cli, policy, MIGRATE, completion=("migrate",))
    failed = migrating(status="exited", exit_code=1)
    store_compose(tmp_path, also_listing(failed), failed)
    result = wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
    assert result == Failure(reason="completion_failed")
    assert listings(tmp_path) == 2


# Inspect launches per limit: a failed batch (limit 3 only) plus one single probe
# per listed container, doubled only when the fresh listing doesn't repeat the ID.
CHURN = [
    pytest.param(WEB_PAIR_VANISHING, {1: 3, 3: 4}, id="listed-again"),
    pytest.param(also_listing(WEB_PAIR, LATE_HELPER), {1: 6, 3: 8}, id="another"),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("second,launched", CHURN)
def test_compose_persistent_churn_fails_closed_after_one_relist(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: str,
    second: dict[str, Any],
    launched: dict[int, int],
) -> None:
    shapes: list[tuple[object, ...]] = []
    for limit in (1, 3):
        result = outcome_at(
            stage,
            fake_cli,
            batched(policy, limit),
            tmp_path,
            WEB_PAIR_VANISHING,
            second,
        )
        shapes.append(outcome_shape(result))
        assert failure_kind(result) == FAILS_CLOSED[stage]
        assert listings(tmp_path) == 2
        assert len(launches(tmp_path, CONTAINER)) == launched[limit]
    assert shapes[0] == shapes[1]


UNRELATED = [
    pytest.param(
        (with_errors(WEB_PAIR_VANISHING, {HELPER: CONNECT_FAILED}),),
        1,
        either_stage(("observation", "DockerException")),
        id="transport",
    ),
    pytest.param(
        (
            with_errors(
                WEB_PAIR_VANISHING, {HELPER: f"Error: No such container: {A}\n"}
            ),
        ),
        1,
        FAILS_CLOSED,
        id="other-container",
    ),
    pytest.param(
        (
            with_errors(
                WEB_PAIR_VANISHING,
                {HELPER: f"Error: No such container: {HELPER}\nretry later\n"},
            ),
        ),
        1,
        FAILS_CLOSED,
        id="trailing-text",
    ),
    pytest.param(
        ({**WEB_PAIR_VANISHING, "raw": {HELPER: "not json"}},),
        1,
        either_stage(("malformed", None)),
        id="malformed",
    ),
    pytest.param(
        (WEB_PAIR_VANISHING, with_errors(WEB_PAIR, {A: CONNECT_FAILED})),
        2,
        either_stage(("observation", "DockerException")),
        id="transport-in-recheck",
    ),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("scripted,listed,expected", UNRELATED)
def test_compose_recheck_leaves_other_failures_unchanged(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: str,
    scripted: tuple[dict[str, Any], ...],
    listed: int,
    expected: dict[str, tuple[str, str | None]],
) -> None:
    shapes: list[tuple[object, ...]] = []
    for limit in (1, 3):
        result = outcome_at(
            stage, fake_cli, batched(policy, limit), tmp_path, *scripted
        )
        shapes.append(outcome_shape(result))
        assert failure_kind(result) == expected[stage]
        assert listings(tmp_path) == listed
    assert shapes[0] == shapes[1]


@pytest.mark.parametrize(
    "limit,hung,occurrence",
    [
        (1, PS, 2),
        (3, PS, 2),
        (1, inspection(A), 2),
        (3, [*CONTAINER, A, B], 1),
    ],
    ids=["listing", "listing-batched", "inspect", "inspect-batched"],
)
def test_compose_cancellation_reaps_a_hung_recheck(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    limit: int,
    hung: list[str],
    occurrence: int,
) -> None:
    sized = batched(policy, limit)
    store_compose(tmp_path, WEB_PAIR)
    target = compose_target(fake_cli, sized)
    store_compose(tmp_path, WEB_PAIR_VANISHING, WEB_PAIR)
    hang_at(tmp_path, hung, occurrence)
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[object] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=sized, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    worker.start()
    end = time.monotonic() + 10
    while (
        worker.is_alive()
        and not (tmp_path / "started").exists()
        and time.monotonic() < end
    ):
        Event().wait(0.01)
    assert (tmp_path / "started").exists()
    cancel.set()
    worker.join(5)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == hung
    assert calls_of(tmp_path).count(hung) == occurrence


def test_compose_deadline_in_a_recheck_keeps_the_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    starting = snapshot(container(A, health="starting"), container(B))
    store_compose(tmp_path, starting)
    target = compose_target(fake_cli, policy)
    store_compose(tmp_path, starting, also_listing(starting), starting)
    hang_at(tmp_path, PS, 3)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=policy, timeout=1.5, poll_interval=0.01)
    assert result == Deadline(
        DeadlineDetail(captured_services=1, unhealthy_containers=1)
    )
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == PS


def test_every_chunk_launch_is_preceded_by_an_observation_checkpoint(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    import pywhales.convergence._walk as walk_module

    store_compose(tmp_path, container_set(many(5)))
    target = compose_target(fake_cli, batched(policy, 2))
    events: list[str] = []
    launch, check = inspect_module.run, walk_module.check_observation

    def spy_run(args: Sequence[object]) -> str:
        events.append("inspect" if "--type" in args else "other")
        return launch(args)

    def spy_check() -> None:
        events.append("check")
        check()

    monkeypatch.setattr(inspect_module, "run", spy_run)
    monkeypatch.setattr(walk_module, "check_observation", spy_check)
    result = wait(target, policy=batched(policy, 2), timeout=5, poll_interval=0.01)
    assert result == Success()
    inspections = [index for index, event in enumerate(events) if event == "inspect"]
    assert len(inspections) == 6
    assert all(events[index - 1] == "check" for index in inspections)


@pytest.mark.parametrize(
    "health,occurrence,expected",
    [
        ("healthy", 2, None),
        ("starting", 3, DeadlineDetail(1, unhealthy_containers=1)),
    ],
    ids=["first-pass", "second-cycle"],
)
def test_deadline_reaps_a_hung_batch_and_keeps_the_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    health: str,
    occurrence: int,
    expected: DeadlineDetail | None,
) -> None:
    store_compose(tmp_path, snapshot(container(A, health=health), container(B)))
    target = compose_target(fake_cli, batched(policy, 2))
    chunk = [*CONTAINER, A, B]
    hang_at(tmp_path, chunk, occurrence)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=batched(policy, 2), timeout=1.5, poll_interval=0.01)
    assert result == Deadline(expected)
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == chunk
    assert calls_of(tmp_path).count(chunk) == occurrence


def test_cancellation_reaps_a_hung_batch_without_reprobing(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store_compose(tmp_path, snapshot(container(A), container(B)))
    size_two = batched(policy, 2)
    target = compose_target(fake_cli, size_two)
    chunk = [*CONTAINER, A, B]
    hang_at(tmp_path, chunk, 2)
    processes = track_processes(monkeypatch)
    cancel = Event()
    results: list[object] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=size_two, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    worker.start()
    end = time.monotonic() + 10
    while not (tmp_path / "started").exists() and time.monotonic() < end:
        Event().wait(0.01)
    assert (tmp_path / "started").exists()
    cancel.set()
    worker.join(5)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)
    assert calls_of(tmp_path)[-1] == chunk and calls_of(tmp_path).count(chunk) == 2


def test_standalone_checks_fixed_ids_in_chunks_but_resolves_references_singly(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    ids = many(5)
    named = standalone(ids[0])
    named["Name"] = "/db"
    entries = {identity: [[standalone(identity)]] for identity in ids}
    store_standalone(tmp_path, {**entries, "db": [[named]]})
    size_two = batched(policy, 2)
    references = ("db", *ids[1:])
    target = capture_containers(fake_cli, references, policy=size_two, timeout=5)
    assert isinstance(target, ContainerTarget) and target.container_ids == tuple(ids)
    assert launches(tmp_path, CONTAINER) == [[*CONTAINER, item] for item in references]
    (tmp_path / "calls").unlink()
    assert wait(target, policy=size_two, timeout=5, poll_interval=0.01) == Success()
    chunks = [[*CONTAINER, *ids[0:2]], [*CONTAINER, *ids[2:4]], [*CONTAINER, ids[4]]]
    assert launches(tmp_path, CONTAINER) == chunks * 2


def corrupt_standalone(identity: str) -> dict[str, Any]:
    wire = standalone(identity)
    del wire["State"]
    return wire


STANDALONE_FALLBACKS = [
    pytest.param(None, 3, id="vanished"),
    pytest.param([standalone(C)], 3, id="recreated-as-another-id"),
    pytest.param([corrupt_standalone(B)], 2, id="corrupt-item"),
]


@pytest.mark.parametrize("later,expected", STANDALONE_FALLBACKS)
def test_standalone_batch_failures_match_single_probes_in_target_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    later: list[dict[str, Any]] | None,
    expected: int,
) -> None:
    entries: dict[str, list[Any]] = {
        identity: [[standalone(identity)]] for identity in (A, B, C)
    }
    entries[B] = [[standalone(B)], later]
    shapes: list[tuple[object, ...]] = []
    counts: list[int] = []
    for limit in (1, 3):
        store_standalone(tmp_path, entries)
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        target = capture_containers(fake_cli, (A, B, C), policy=run_policy, timeout=5)
        assert isinstance(target, ContainerTarget)
        result = wait(target, policy=run_policy, timeout=5, poll_interval=0.01)
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, CONTAINER)) - 3)
    assert shapes[0] == shapes[1]
    assert counts[1] == expected


def many_nodes(count: int) -> list[str]:
    return [f"node-{index}" for index in range(count)]


def many_services(count: int) -> list[str]:
    return [f"service-{index}" for index in range(count)]


def shape_of(result: object) -> object:
    return outcome_shape(result) if isinstance(result, Failure) else result


def test_node_passes_inspect_one_launch_per_chunk(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_nodes(5)
    leader = node(names[0], manager=True)
    leader["ManagerStatus"]["Leader"] = True
    store_nodes(
        tmp_path,
        {name: [[leader if name == names[0] else node(name)]] for name in names},
    )
    chunks = [[*NODE, *names[0:2]], [*NODE, *names[2:4]], [*NODE, names[4]]]
    singles = [[*NODE, name] for name in names]
    results: list[Outcome] = []
    for limit, expected in ((1, singles * 3), (2, chunks * 3)):
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        target = capture_nodes(
            fake_cli,
            tuple(names),
            manager_ids=(names[0],),
            require_leader=True,
            policy=run_policy,
            timeout=5,
        )
        assert isinstance(target, NodeTarget)
        results.append(wait(target, policy=run_policy, timeout=5, poll_interval=0.01))
        assert launches(tmp_path, NODE) == expected
    assert results == [Success(), Success()]


def test_node_removed_mid_wait_matches_single_probes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_nodes(3)
    nodes: dict[str, list[Any]] = {name: [[node(name)]] for name in names}
    nodes[names[1]] = [[node(names[1])], None]
    store_nodes(tmp_path, nodes)
    shapes: list[object] = []
    waits: list[list[list[str]]] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        target = capture_nodes(fake_cli, tuple(names), policy=run_policy, timeout=5)
        assert isinstance(target, NodeTarget)
        captured = len(launches(tmp_path, NODE))
        result = wait(target, policy=run_policy, timeout=5, poll_interval=0.01)
        shapes.append(shape_of(result))
        waits.append(launches(tmp_path, NODE)[captured:])
    assert shapes == [outcome_shape(Failure(reason="superseded"))] * 2
    assert waits == [
        [[*NODE, names[0]], [*NODE, names[1]]],
        [[*NODE, *names], [*NODE, names[0]], [*NODE, names[1]]],
    ]


def wrong_state() -> list[dict[str, Any]]:
    bad = node("node-1")
    bad["Status"]["State"] = "future"
    return [bad]


NODE_FALLBACKS = [
    pytest.param(None, 3, ("observation", "superseded"), id="missing"),
    pytest.param(
        {"error": "Error response from daemon: permission denied\n"},
        3,
        ("observation", "observation"),
        id="cli-failure",
    ),
    pytest.param(
        {"error": "Error response from daemon: node node-1 not found\ndenied\n"},
        3,
        ("observation", "observation"),
        id="lookalike-missing",
    ),
    pytest.param([node("other")], 3, ("malformed", "malformed"), id="foreign-id"),
    pytest.param(wrong_state(), 2, ("malformed", "malformed"), id="malformed-item"),
]


@pytest.mark.parametrize("stage", ["capture", "wait"])
@pytest.mark.parametrize("bad,expected,reasons", NODE_FALLBACKS)
def test_node_batch_failures_match_single_probes_in_target_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    stage: str,
    bad: object,
    expected: int,
    reasons: tuple[str, str],
) -> None:
    names = many_nodes(3)
    nodes: dict[str, list[Any]] = {name: [[node(name)]] for name in names}
    nodes[names[1]] = [bad] if stage == "capture" else [[node(names[1])], bad]
    store_nodes(tmp_path, nodes)
    shapes: list[object] = []
    counts: list[int] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, limit)
        outcome: object = capture_nodes(
            fake_cli, tuple(names), policy=run_policy, timeout=5
        )
        spent = 0 if stage == "capture" else len(launches(tmp_path, NODE))
        if stage == "wait":
            assert isinstance(outcome, NodeTarget)
            outcome = wait(outcome, policy=run_policy, timeout=5, poll_interval=0.01)
        shapes.append(shape_of(outcome))
        counts.append(len(launches(tmp_path, NODE)) - spent)
    assert shapes[0] == shapes[1]
    assert counts == [2, expected]
    assert isinstance(shapes[0], tuple)
    assert shapes[0][0] == reasons[stage == "wait"]


def test_cancellation_reaps_a_hung_node_batch_without_reprobing(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = many_nodes(2)
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    size_two = batched(policy, 2)
    target = capture_nodes(fake_cli, tuple(names), policy=size_two, timeout=5)
    assert isinstance(target, NodeTarget)
    chunk = [*NODE, *names]
    fifo = tmp_path / "notification"
    os.mkfifo(fifo)
    data = json.loads((tmp_path / "data.json").read_text())
    data["hang_at"] = {"args": chunk, "occurrence": 2, "notify": str(fifo)}
    (tmp_path / "data.json").write_text(json.dumps(data))
    processes = track_processes(monkeypatch)
    descriptor = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    cancel = Event()
    results: list[Outcome] = []
    worker = Thread(
        target=lambda: results.append(
            wait(target, policy=size_two, timeout=30, poll_interval=1, cancel=cancel)
        )
    )
    try:
        worker.start()
        ready, _, _ = select.select([descriptor], [], [], 10)
        assert ready and os.read(descriptor, 32) == b"started"
        cancel.set()
    finally:
        worker.join(5)
        os.close(descriptor)
    assert not worker.is_alive()
    assert results == [Cancelled()]
    assert_reaped(processes)
    assert launches(tmp_path, NODE) == [chunk, chunk]
    assert calls_of(tmp_path)[-1] == chunk


def test_node_batching_fits_a_launch_attempt_budget_that_single_probes_exhaust(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import ObservationLimitError

    names = many_nodes(4)
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    target = capture_nodes(fake_cli, tuple(names), policy=policy, timeout=5)
    assert isinstance(target, NodeTarget)
    budget = {"max_total_launch_attempts": 4}
    packed = wait(
        target, policy=batched(policy, 4, **budget), timeout=5, poll_interval=0.01
    )
    singles = wait(
        target, policy=batched(policy, 1, **budget), timeout=5, poll_interval=0.01
    )
    assert packed == Success()
    assert isinstance(singles, Failure) and singles.reason == "observation"
    assert isinstance(singles.cause, ObservationLimitError)


def long_nodes(count: int) -> list[str]:
    return [f"node-{index}-{'n' * 40}" for index in range(count)]


def observed_client(path: Path, records: list[TelemetryRecord]) -> DockerClient:
    return DockerClient(
        client_call=[sys.executable, str(path / "docker.py")],
        telemetry_observer=records.append,
    )


def node_argv(client: DockerClient, names: Sequence[str]) -> int:
    from pywhales._launch_limits import argv_size

    docker = [str(argument) for argument in client.client_config.docker_cmd]
    return argv_size([*docker, *NODE, *names])


@pytest.mark.parametrize(
    "size,fit,expected",
    [
        pytest.param(4, 3, [(0, 3), (3, 6)], id="argv-bytes"),
        pytest.param(2, 6, [(0, 2), (2, 4), (4, 6)], id="max-references"),
    ],
)
def test_node_chunks_split_to_fit_argv_bytes_without_single_probes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    size: int,
    fit: int,
    expected: list[tuple[int, int]],
) -> None:
    names = long_nodes(6)
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    records: list[TelemetryRecord] = []
    client = observed_client(tmp_path, records)
    tight = batched(policy, size, max_argv_bytes=node_argv(client, names[:fit]))
    target = capture_nodes(client, tuple(names), policy=tight, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    chunks = [[*NODE, *names[start:stop]] for start, stop in expected]
    assert launches(tmp_path, NODE) == calls_of(tmp_path) == chunks * 3
    assert not any(isinstance(record, RefusalRecord) for record in records)
    launched = [record for record in records if isinstance(record, LaunchRecord)]
    assert len(launched) == len(chunks) * 3


def test_node_too_long_to_launch_alone_is_refused_as_its_single_probe(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import ObservationLimitError

    names = ["node-a", "node-b", f"node-{'n' * 200}", "node-d"]
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    records: list[TelemetryRecord] = []
    client = observed_client(tmp_path, records)
    limit = node_argv(client, names[2:3]) - 1
    assert node_argv(client, [names[0], names[1], names[3]]) <= limit
    walks: list[tuple[object, ...]] = []
    for size in (1, 4):
        records.clear()
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, size, max_argv_bytes=limit)
        result = capture_nodes(client, tuple(names), policy=run_policy, timeout=5)
        assert isinstance(result, Failure) and result.reason == "observation"
        cause = result.cause
        assert isinstance(cause, ObservationLimitError)
        refusals = [record for record in records if isinstance(record, RefusalRecord)]
        walks.append((cause.reason, cause.limit, cause.measured, len(refusals)))
        assert launches(tmp_path, NODE) == (
            [[*NODE, names[0]], [*NODE, names[1]]]
            if size == 1
            else [[*NODE, *names[:2]]]
        )
    assert walks == [("argv", limit, limit + 1, 1)] * 2


def test_byte_fit_batches_still_reprobe_singly_after_a_runtime_failure(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = long_nodes(6)
    entries: dict[str, list[Any]] = {name: [[node(name)]] for name in names}
    rpc = {"error": "Error response from daemon: rpc error\n"}
    entries[names[2]] = [rpc, [node(names[2])]]
    store_nodes(tmp_path, entries)
    records: list[TelemetryRecord] = []
    client = observed_client(tmp_path, records)
    tight = batched(policy, 4, max_argv_bytes=node_argv(client, names[:2]))
    target = capture_nodes(client, tuple(names), policy=tight, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    pairs = [[*NODE, *names[start : start + 2]] for start in (0, 2, 4)]
    assert launches(tmp_path, NODE) == [
        *pairs[:2],
        [*NODE, names[2]],
        [*NODE, names[3]],
        pairs[2],
        *pairs * 2,
    ]
    assert not any(isinstance(record, RefusalRecord) for record in records)


def stack_of(
    client: DockerClient, policy: InspectionPolicy, names: list[str]
) -> StackTarget:
    return StackTarget(services=tuple(capture(client, policy, name) for name in names))


def test_stack_inspects_services_in_chunks_each_cycle_and_at_the_fence(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_services(5)
    store(
        tmp_path,
        [service(name) for name in names],
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    target = stack_of(fake_cli, policy, names)
    chunks = [[*SERVICE, *names[0:2]], [*SERVICE, *names[2:4]], [*SERVICE, names[4]]]
    singles = [[*SERVICE, name] for name in names]
    results: list[Outcome] = []
    for limit, expected in ((1, singles * 2), (2, chunks * 2)):
        (tmp_path / "calls").unlink(missing_ok=True)
        results.append(
            wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
        )
        assert launches(tmp_path, SERVICE) == expected
    assert results == [Success(), Success()]


def test_stack_batches_never_span_client_configs(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "docker.py").write_text((tmp_path / "docker.py").read_text())
    other = DockerClient(client_call=[sys.executable, str(elsewhere / "docker.py")])
    assert other.client_config is not fake_cli.client_config
    names = many_services(4)
    for path, members in ((tmp_path, (0, 1, 3)), (elsewhere, (2,))):
        store(
            path,
            [service(names[index]) for index in members],
            [task(f"task-{index}", names[index]) for index in members],
        )
    clients = (fake_cli, fake_cli, other, fake_cli)
    target = StackTarget(
        services=tuple(
            capture(client, policy, name)
            for client, name in zip(clients, names, strict=True)
        )
    )
    home_singles = [[*SERVICE, names[0]], [*SERVICE, names[1]], [*SERVICE, names[3]]]
    home_chunks = [[*SERVICE, names[0], names[1]], [*SERVICE, names[3]]]
    results: list[Outcome] = []
    for limit, expected in ((1, home_singles), (4, home_chunks)):
        for path in (tmp_path, elsewhere):
            (path / "calls").unlink(missing_ok=True)
        results.append(
            wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
        )
        assert launches(tmp_path, SERVICE) == expected * 2
        assert launches(elsewhere, SERVICE) == [[*SERVICE, names[2]]] * 2
    assert results == [Success(), Success()]


def test_service_removed_before_the_ready_fence_matches_single_probes(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_services(3)
    store(
        tmp_path,
        [service(name) for name in names],
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {names[1]: [service(names[1]), service(names[1]), None]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    shapes: list[object] = []
    counts: list[int] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        target = stack_of(fake_cli, policy, names)
        spent = len(launches(tmp_path, SERVICE))
        result = wait(
            target, policy=batched(policy, limit), timeout=5, poll_interval=0.01
        )
        assert isinstance(result, Failure)
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, SERVICE)) - spent)
    assert shapes[0] == shapes[1]
    assert isinstance(shapes[0], tuple) and shapes[0][:2] == ("observation", names[1])
    assert counts == [5, 4]


def headless_service(identity: str) -> dict[str, Any]:
    bad = service(identity)
    del bad["Spec"]["Mode"]
    return bad


SERVICE_FALLBACKS = [
    pytest.param(headless_service("service-1"), 2, "ValidationError", id="malformed"),
    pytest.param(
        {"error": "Error response from daemon: permission denied\n"},
        3,
        "DockerException",
        id="cli-failure",
    ),
    pytest.param(service("other"), 3, "ParsingError", id="foreign-id"),
]


@pytest.mark.parametrize("bad,expected,cause", SERVICE_FALLBACKS)
def test_stack_batch_failures_match_single_probes_in_target_order(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    bad: object,
    expected: int,
    cause: str,
) -> None:
    names = many_services(3)
    store(
        tmp_path,
        [service(name) for name in names],
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    data = json.loads((tmp_path / "data.json").read_text())
    data["sequences"] = {names[1]: [service(names[1]), bad]}
    (tmp_path / "data.json").write_text(json.dumps(data))
    shapes: list[object] = []
    counts: list[int] = []
    for limit in (1, 3):
        (tmp_path / "calls").unlink(missing_ok=True)
        target = stack_of(fake_cli, policy, names)
        spent = len(launches(tmp_path, SERVICE))
        result = wait(
            target, policy=batched(policy, limit), timeout=5, poll_interval=0.01
        )
        assert isinstance(result, Failure)
        assert cause in {item.__name__ for item in type(result.cause).__mro__}
        shapes.append(outcome_shape(result))
        counts.append(len(launches(tmp_path, SERVICE)) - spent)
    assert shapes[0] == shapes[1]
    assert isinstance(shapes[0], tuple) and shapes[0][:2] == ("observation", names[1])
    assert counts == [2, expected]


def test_deadline_reaps_a_hung_service_batch_and_keeps_the_last_complete_cycle(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = many_services(2)
    store(tmp_path, [service(name) for name in names], [task("task-0", names[0])])
    target = stack_of(fake_cli, policy, names)
    chunk = [*SERVICE, *names]
    hang_at(tmp_path, chunk, 2)
    processes = track_processes(monkeypatch)
    result = wait(target, policy=batched(policy, 2), timeout=1.5, poll_interval=0.01)
    assert result == Deadline(DeadlineDetail(2, missing_ready_slots=1))
    assert_reaped(processes)
    assert launches(tmp_path, SERVICE) == [
        *([[*SERVICE, name] for name in names]),
        chunk,
        chunk,
    ]
    assert calls_of(tmp_path)[-1] == chunk


@pytest.mark.parametrize("kind", ["nodes", "stack"])
def test_node_and_service_chunks_are_preceded_by_an_observation_checkpoint(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    import pywhales.convergence._walk as walk_module

    size_two = batched(policy, 2)
    target: NodeTarget | StackTarget
    if kind == "nodes":
        names = many_nodes(5)
        store_nodes(tmp_path, {name: [[node(name)]] for name in names})
        captured = capture_nodes(fake_cli, tuple(names), policy=size_two, timeout=5)
        assert isinstance(captured, NodeTarget)
        target, expected = captured, 6
    else:
        names = many_services(3)
        store(
            tmp_path,
            [service(name) for name in names],
            [task(f"task-{index}", name) for index, name in enumerate(names)],
        )
        target, expected = stack_of(fake_cli, policy, names), 4
    events: list[str] = []
    launch, check = inspect_module.run, walk_module.check_observation

    def spy_run(args: Sequence[object]) -> str:
        pair = "inspect" in args and ("node" in args or "service" in args)
        events.append("inspect" if pair else "other")
        return launch(args)

    def spy_check() -> None:
        events.append("check")
        check()

    monkeypatch.setattr(inspect_module, "run", spy_run)
    monkeypatch.setattr(walk_module, "check_observation", spy_check)
    assert wait(target, policy=size_two, timeout=5, poll_interval=0.01) == Success()
    inspections = [index for index, event in enumerate(events) if event == "inspect"]
    assert len(inspections) == expected
    assert all(events[index - 1] == "check" for index in inspections)


def assert_adapters_built_once(
    built: list[Any], cycle: Callable[[], None], expected: Sequence[Any]
) -> None:
    """Repeat a decode cycle and require each expected adapter built exactly once."""
    cycle()
    first = list(built)
    for _ in range(3):
        cycle()
    assert built == first
    assert all(first.count(kind) == 1 for kind in expected)
    assert len(first) == len(expected)


def test_swarm_decoders_build_each_adapter_once_across_cycles(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    adapter_constructions: list[Any],
) -> None:
    store(tmp_path, [service()], [task()])
    target = capture(fake_cli, policy)

    def cycle() -> None:
        assert wait(target, policy=policy, timeout=5, poll_interval=0.01) == Success()

    assert_adapters_built_once(
        adapter_constructions,
        cycle,
        [list[wire_types.ServiceWire], list[wire_types.TaskWire]],
    )


def test_node_decoders_build_each_adapter_once_across_cycles(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    adapter_constructions: list[Any],
) -> None:
    store_nodes(
        tmp_path,
        {"node-a": [[node("node-a", manager=True)]], "node-b": [[node("node-b")]]},
    )
    target = captured_nodes(fake_cli, policy)

    def cycle() -> None:
        for limits in (policy, batched(policy, 2)):
            assert (
                wait(target, policy=limits, timeout=5, poll_interval=0.01) == Success()
            )

    assert_adapters_built_once(
        adapter_constructions,
        cycle,
        [list[wire_types.NodeWire], list[dict[str, JsonValue]]],
    )


def test_compose_decoders_build_each_adapter_once_across_cycles(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    adapter_constructions: list[Any],
) -> None:
    members = [container(identity, health="healthy") for identity in (A, B)]
    for member in members:
        member["Config"]["Healthcheck"] = {"Test": ["CMD", "check"]}
    store_compose(tmp_path, snapshot(*members))
    target = compose_target(fake_cli, policy)

    def cycle() -> None:
        for limits in (policy, batched(policy, 2)):
            assert (
                wait(target, policy=limits, timeout=5, poll_interval=0.01) == Success()
            )

    assert_adapters_built_once(
        adapter_constructions,
        cycle,
        [
            list[wire_types.ContainerWire],
            list[dict[str, JsonValue]],
            dict[str, JsonValue],
            list[str],
        ],
    )


def test_standalone_decoders_build_each_adapter_once_across_cycles(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    adapter_constructions: list[Any],
) -> None:
    members = [standalone(identity, health="healthy") for identity in (A, B)]
    for member in members:
        member["Config"]["Healthcheck"] = {"Test": ["CMD", "check"]}
    store_standalone(tmp_path, {member["Id"]: [[member]] for member in members})
    target = capture_containers(fake_cli, (A, B), policy=policy, timeout=5)
    assert isinstance(target, ContainerTarget)

    def cycle() -> None:
        for limits in (policy, batched(policy, 2)):
            assert (
                wait(target, policy=limits, timeout=5, poll_interval=0.01) == Success()
            )

    assert_adapters_built_once(
        adapter_constructions,
        cycle,
        [
            list[wire_types.StandaloneContainerWire],
            list[dict[str, JsonValue]],
            dict[str, JsonValue],
            list[str],
        ],
    )
