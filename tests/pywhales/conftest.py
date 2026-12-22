"""Fixtures for documentation provider doubles and Pydantic adapter counting."""

import json
import subprocess
from collections.abc import Callable, Iterable, Mapping, Sequence
from itertools import pairwise
from subprocess import PIPE, CompletedProcess
from typing import Any, Final
from unittest.mock import MagicMock

import pydantic
import pytest
from pytest_mock import MockerFixture

import pywhales.utils
from docs import docs_utils
from pywhales import DockerClient
from pywhales.client_config import ClientConfig
from pywhales.components.system.models import SystemInfo
from pywhales.exceptions import DockerException, DockerTimeout, NoSuchImage
from pywhales.telemetry._lifecycle import ExecutionTelemetry

type Launches = list[tuple[list[str], float | None]]
type Listed = Callable[[str, dict[str, str]], list[tuple[str, dict[str, str]]]]

INSPECTED: Final[dict[str, dict[str, object]]] = {
    "network": {"Id": "network-id", "IPAM": {}},
    "container": {
        "Id": "container-id",
        "State": {},
        "HostConfig": {"LogConfig": {}, "RestartPolicy": {}},
        "GraphDriver": {},
        "Config": {},
        "NetworkSettings": {},
    },
    "node": {
        "ID": "node-id",
        "Version": {},
        "Spec": {},
        "Description": {
            "Platform": {},
            "Resources": {},
            "Engine": {},
            "TLSInfo": {},
        },
        "Status": {},
        "ManagerStatus": {},
    },
    "service": {
        "ID": "service-id",
        "Spec": {"TaskTemplate": {"ContainerSpec": {}, "Resources": {}}},
        "Endpoint": {},
    },
    "config": {"ID": "config-id", "Version": {}, "Spec": {}},
}


@pytest.fixture
def launches(monkeypatch: pytest.MonkeyPatch) -> Launches:
    """Send every plain launch to ``subprocess.run`` and record its time bound.

    A bounded launch otherwise starts an owned ``Popen``, reaching a real CLI past
    a test's ``subprocess.run`` replacement. The launch clock is frozen at zero,
    so each recorded deadline equals the timeout the launch was given.

    Returns:
        Launched argument lists with their timeouts, ``None`` when unbounded.
    """
    recorded: Launches = []

    def launch(
        args: list[str],
        env: Mapping[str, str],
        pass_fds: Sequence[int],
        input: bytes | Iterable[bytes] | None,
        deadline: float | None,
        telemetry: ExecutionTelemetry,
        *,
        capture_stdout: bool,
        capture_stderr: bool,
        raw_diagnostics: bool,
    ) -> CompletedProcess[bytes]:
        assert input is None, "the documentation providers send no stdin"
        recorded.append((args, deadline))
        return subprocess.run(
            args,
            input=input,
            stdout=PIPE if capture_stdout else None,
            stderr=PIPE if capture_stderr else None,
            env=env,
            pass_fds=pass_fds,
        )

    monkeypatch.setattr(pywhales.utils, "isolates", lambda *fds, tty=False: True)
    monkeypatch.setattr(pywhales.utils, "_run_isolated", launch)
    monkeypatch.setattr(pywhales.utils, "monotonic", lambda: 0.0)
    return recorded


class FakeDockerCLI:
    """``subprocess.run`` replacement answering the live documentation providers.

    A command starting with a stalled prefix raises the DockerTimeout that an
    expired deadline raises. Inspect payloads carry only what providers read.

    Attributes:
        launches: Every launch so far with its time bound.
        images: Image names the daemon holds.
        swarm: Local Swarm state, changed by ``swarm init`` and ``swarm leave``.
        stalled: Command prefixes, such as ``"container rm"``, that never finish.
        dropped: Command prefixes that take effect and then exit unsuccessfully.
    """

    def __init__(self, launches: Launches) -> None:
        """Start an empty daemon with an inactive Swarm."""
        self.swarm = "inactive"
        self.images: set[str] = set()
        self.stalled: set[str] = set()
        self.dropped: set[str] = set()
        self.launches = launches
        self._labelled: dict[str, tuple[str, list[str]]] = {}
        self._plugins: list[str] = []
        self._builder = ""

    def commands(self) -> list[str]:
        """Return each launch without its executable and context option."""
        return [" ".join(args[3:]) for args, _ in self.launches]

    def __call__(self, args: list[str], **options: object) -> CompletedProcess[bytes]:
        """Answer one launch, failing on a command no provider should run."""
        command = args[3:]
        if " ".join(command).startswith(tuple(self.stalled)):
            assert self.launches[-1][1] is not None, f"unbounded stall: {command}"
            raise DockerTimeout(args, -9)
        output: object = ""
        match command:
            case ["system", "info", *_]:
                output = {"Swarm": {"LocalNodeState": self.swarm}}
            case ["swarm", "init", *_]:
                self.swarm = "active"
            case ["swarm", "leave", *_]:
                self.swarm = "inactive"
            case ["image", "inspect", reference]:
                name = reference.removesuffix("-id")
                if name not in self.images:
                    return CompletedProcess(args, 1, b"", b"No such image")
                output = [{"Id": f"{name}-id", "GraphDriver": {}, "RootFS": {}}]
            case ["image", "pull", name]:
                self.images.add(name)
            case ["image", "ls", *_]:
                output = "\n".join(f"{name}:latest" for name in self.images)
            case ["image", "rm", *_, name]:
                self.images.discard(name)
            case ["plugin", "install", *_, name]:
                self._plugins.append(f"{name}:latest")
            case ["plugin", "list", "--format", _]:
                output = "\n".join(self._plugins)
            case ["plugin", "list", *_]:
                output = "\n".join("plugin-id" for _ in self._plugins)
            case ["plugin", "inspect", _]:
                output = [{"Id": "plugin-id", "Name": self._plugins[0]}]
            case ["plugin", "remove", *_]:
                self._plugins.clear()
            case ["buildx", "create", "--name", name]:
                self._builder = output = name
            case ["buildx", "ls", "--format", "{{json . }}"]:
                output = {"Name": self._builder, "Nodes": [{"Name": "node0"}]}
            case ["volume", "create", name]:
                output = name
            case ["volume", "inspect", name]:
                output = [{"Name": name}]
            case [group, "inspect", _]:
                output = [INSPECTED[group]]
            case [("network" | "config" | "service") as group, "create", *tail]:
                if "--name" in tail:
                    name = tail[tail.index("--name") + 1]
                else:
                    name = tail[-2 if group == "config" else -1]
                labels = [
                    value for option, value in pairwise(tail) if option == "--label"
                ]
                self._labelled[group] = name, labels
                output = f"{group}-id"
            case [group, "ls", *tail] if "--filter" in tail:
                wanted = tail[tail.index("--filter") + 1]
                name, labels = self._labelled.get(group, ("", []))
                if wanted.removeprefix("label=") in labels:
                    output = f"{name}\t{group}-id"
            case ["container", "run", *_]:
                output = "container-id"
            case ["node", "list", *_]:
                output = "node-id"
            case [_, "list" | "ls" | "rm" | "remove", *_]:
                pass
            case unexpected:
                raise AssertionError(unexpected)
        if " ".join(command).startswith(tuple(self.dropped)):
            return CompletedProcess(args, 1, b"", b"response lost")
        text = output if isinstance(output, str) else json.dumps(output)
        return CompletedProcess(args, 0, text.encode(), b"")


@pytest.fixture
def docker_cli(mocker: MockerFixture, launches: Launches) -> FakeDockerCLI:
    """Give the documentation providers a real client over FakeDockerCLI.

    Args:
        mocker: Replaces the shared client and subprocess access for one test.
        launches: Records each launch with its time bound.

    Returns:
        The fake CLI, initially holding nothing and stalling nothing.
    """
    cli = FakeDockerCLI(launches)
    config = ClientConfig(
        context="docs-context", _client_call_with_path=["docker-docs"]
    )
    mocker.patch.object(docs_utils, "docker", DockerClient(client_config=config))
    mocker.patch("subprocess.run", side_effect=cli)
    return cli


@pytest.fixture
def daemon(mocker: MockerFixture, launches: Launches) -> MagicMock:
    """Replace documentation Docker access with stateful resource mocks.

    The bounded client that providers derive is the same mock, resources record
    removal, inventory helpers use mock state, and any launch is rejected. No real
    daemon is started or contacted; pytest restores patches after each test.

    Args:
        mocker: Installs scoped replacements for providers and subprocess access.
        launches: Routes bounded launches to the rejecting subprocess replacement.

    Returns:
        A mutable client mock exposing named example resources and acquisitions.
    """
    client = MagicMock()
    client.client_config = ClientConfig()
    mocker.patch.object(docs_utils, "docker", client)
    mocker.patch.object(docs_utils, "DockerClient", return_value=client)
    for kind in (
        "network",
        "node",
        "service",
        "config",
        "volume",
        "builder",
        "image",
        "plugin",
        "container",
    ):
        resource = MagicMock(name=kind)
        resource.id = f"{kind}-id"
        resource.name = f"{kind}-name"
        resource.remove.return_value = None
        client.attach_mock(resource, f"example_{kind}")
    client.system.info.return_value = SystemInfo.model_validate(
        {"Swarm": {"LocalNodeState": "inactive"}}
    )
    client.node.list.return_value = [client.example_node]
    for kind in ("network", "service", "config", "volume"):
        getattr(client, kind).create.return_value = getattr(client, f"example_{kind}")
    client.buildx.create.return_value = client.example_builder
    client.run.return_value = client.example_container
    client.image.inspect.side_effect = NoSuchImage(["docker", "image", "inspect"], 1)
    client.image.pull.return_value = client.example_image
    client.image.exists.return_value = True
    client.plugin.list.return_value = []
    client.plugin.install.return_value = client.example_plugin
    client.plugin.inspect.side_effect = DockerException(
        ["docker", "plugin", "inspect"], 1
    )

    def inventory(
        _client: DockerClient,
        command: Sequence[str],
        reference: Callable[[str], object],
    ) -> list[tuple[str, MagicMock]]:
        resources = getattr(client, command[0]).list()
        if "--filter" in command:
            wanted = command[command.index("--filter") + 1].removeprefix("label=")
            key, value = wanted.split("=", 1)
            resources = [
                resource for resource in resources if resource.labels.get(key) == value
            ]
        return [(resource.name, resource) for resource in resources]

    def names(_client: DockerClient, command: Sequence[str]) -> list[str]:
        if command[0] == "image":
            return (
                ["ubuntu:latest", "busybox:latest"]
                if client.image.exists.return_value
                else []
            )
        return [resource.name for resource in client.plugin.list()]

    mocker.patch.object(docs_utils, "_example_inventory", side_effect=inventory)
    mocker.patch.object(docs_utils, "_example_names", side_effect=names)
    mocker.patch("subprocess.run", side_effect=AssertionError("external command"))
    return client


@pytest.fixture
def lose_create(daemon: MagicMock) -> Callable[[str, Listed], list[MagicMock]]:
    """Return a helper that fails a create after resources already exist.

    Args:
        daemon: Double whose create and list operations the helper replaces.

    Returns:
        Given a resource kind and a function mapping the requested name and labels
        to the listed names and labels, arm the create and return the list that
        fills with those resources when it runs.
    """

    def arm(kind: str, listed: Listed) -> list[MagicMock]:
        api = getattr(daemon, kind)
        found: list[MagicMock] = []

        def create(
            *args: object, labels: dict[str, str] | None = None, name: str = ""
        ) -> None:
            for found_name, found_labels in listed(name or str(args[0]), labels or {}):
                resource = MagicMock()
                resource.name, resource.labels = found_name, found_labels
                found.append(resource)
            api.list.return_value = found
            raise LookupError("response lost")

        api.create.side_effect = create
        return found

    return arm


@pytest.fixture
def adapter_constructions(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Record Pydantic adapter constructions against an empty shared cache.

    Replaces ``pydantic.TypeAdapter`` with a function that appends each requested
    type to the returned list before building the real adapter, and swaps in an
    empty ``pywhales.utils`` adapter cache so first use is observable. It forwards
    only the type, and adapters built through a ``TypeAdapter`` name imported from
    Pydantic before the patch aren't counted. pytest restores both replacements
    after the test.

    Args:
        monkeypatch: Installs the counting adapter class and the empty cache.

    Returns:
        The constructed types in construction order, unhashable ones included.
    """
    constructed: list[Any] = []
    build = pydantic.TypeAdapter

    def counting(type_: type[Any]) -> pydantic.TypeAdapter[Any]:
        constructed.append(type_)
        return build(type_)

    monkeypatch.setattr(pydantic, "TypeAdapter", counting)
    monkeypatch.setattr(pywhales.utils, "_ADAPTERS", {})
    return constructed
