"""Fake Docker CLI, process tracking and shared builders for the convergence tests.

Nothing here launches Docker: `fake_cli` backs every call with a Python stand-in
that reads `data.json` and logs each invocation.
"""

import json
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import ServiceTarget, capture_service
from pywhales.inventory import InspectionPolicy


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
