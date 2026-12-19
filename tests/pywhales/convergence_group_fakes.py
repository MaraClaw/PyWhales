"""Compose and standalone container builders for the convergence tests."""

import json
from dataclasses import dataclass, field
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import Any, override

import pytest

from pywhales import DockerClient
from pywhales.convergence import ComposeTarget, ServiceTarget, capture_compose
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store
from tests.pywhales.convergence_fakes import policy as policy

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


HELPER, LATE_HELPER = ("d" * 64, "e" * 64)


WEB_PAIR = snapshot(container(A), container(B))


def also_listing(scripted: dict[str, Any], gone: str = HELPER) -> dict[str, Any]:
    """List one more container that no longer inspects, like a vanished helper."""
    return {**scripted, "listing": [*scripted["listing"], gone]}


def with_errors(scripted: dict[str, Any], errors: dict[str, str]) -> dict[str, Any]:
    return {**scripted, "errors": errors}


WEB_PAIR_VANISHING = also_listing(WEB_PAIR)
