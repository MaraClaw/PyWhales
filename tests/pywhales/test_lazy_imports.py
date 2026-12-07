"""Lazy package imports, observed in fresh interpreters that preload nothing.

Importing ``pywhales`` must load no command group, resource model or inventory
code, and each group must load, and each public name resolve, on first use. Child
processes report ``sys.modules`` as JSON and the tests compare module sets,
never wall-clock import time. Every case runs without Docker or a daemon.
"""

import ast
import importlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Final

import pytest

import pywhales
from pywhales import DockerClient
from pywhales.docker_client import _ALIASES, _GROUPS

ROOT: Final = Path(__file__).resolve().parents[2]
COMMON: Final = "import json, sys\n"
REPORT: Final = """
print(json.dumps(sorted(
    name for name in sys.modules if name == "pywhales" or name.startswith("pywhales.")
)))
"""
EXPORTS: Final = {
    "Builder": "pywhales.components.buildx.cli_wrapper",
    "CancelToken": "pywhales._observation",
    "ClientNotFoundError": "pywhales.client_config",
    "Config": "pywhales.components.config.cli_wrapper",
    "Container": "pywhales.components.container.cli_wrapper",
    "ContainerStats": "pywhales.components.container.cli_wrapper",
    "Context": "pywhales.components.context.cli_wrapper",
    "DockerClient": "pywhales.docker_client",
    "DockerContextConfig": "pywhales.components.context.cli_wrapper",
    "DockerContextConfigDict": "pywhales.components.context.cli_wrapper",
    "DockerException": "pywhales.exceptions",
    "Image": "pywhales.components.image.cli_wrapper",
    "InspectionPolicy": "pywhales.inventory",
    "InventoryKind": "pywhales.inventory",
    "InventoryPayload": "pywhales.inventory",
    "InventoryRecord": "pywhales.inventory",
    "InventoryRequest": "pywhales.inventory",
    "InventoryResource": "pywhales.inventory",
    "InventorySnapshot": "pywhales.inventory",
    "KubernetesContextConfig": "pywhales.components.context.cli_wrapper",
    "Network": "pywhales.components.network.cli_wrapper",
    "Node": "pywhales.components.node.cli_wrapper",
    "ObservationCancelled": "pywhales.exceptions",
    "ObservationLimitError": "pywhales.exceptions",
    "ObservationTimeout": "pywhales.exceptions",
    "Plugin": "pywhales.components.plugin.cli_wrapper",
    "Secret": "pywhales.components.secret.cli_wrapper",
    "Service": "pywhales.components.service.cli_wrapper",
    "Stack": "pywhales.components.stack.cli_wrapper",
    "StreamBufferLimitError": "pywhales.exceptions",
    "SystemInfo": "pywhales.components.system.cli_wrapper",
    "Task": "pywhales.components.task.cli_wrapper",
    "Version": "pywhales.docker_client",
    "Volume": "pywhales.components.volume.cli_wrapper",
    "capture_inventory": "pywhales.inventory",
    "observation": "pywhales._observation",
}
"""Each public name that is not a submodule, with the module that defines it."""
WRAPPERS: Final = sorted(
    ".".join(path.relative_to(ROOT).with_suffix("").parts)
    for path in (ROOT / "pywhales/components").rglob("cli_wrapper.py")
)
UNRELATED_GROUPS: Final = ("compose", "swarm", "plugin", "context", "manifest")
PACKAGES: Final = sorted(
    f"pywhales.{path.parent.name}"
    for path in (ROOT / "pywhales").glob("*/__init__.py")
    if path.parent.name != "components"
)
"""Subpackages other than the command groups, such as the opt-in application ones."""
FIRST_IMPORTS: Final = [
    *WRAPPERS,
    "pywhales.docker_client",
    "pywhales.inventory",
    *PACKAGES,
]
RACE: Final = """
import json, shutil, subprocess, threading


def forbidden(*args, **kwargs):
    raise AssertionError("executable lookup or process launch")


shutil.which = forbidden
subprocess.Popen = forbidden
subprocess.run = forbidden

import pywhales
import pywhales.components.container.cli_wrapper as container_module
import pywhales.docker_client as client_module

THREADS = 12
errors = []


def widen(cls):
    # Count constructions; hold the first until a racing second one starts.
    original = cls.__init__
    calls = []
    racer = threading.Event()

    def init(self, *args, **kwargs):
        calls.append(threading.get_ident())
        if len(calls) == 1:
            racer.wait(0.2)
        else:
            racer.set()
        original(self, *args, **kwargs)

    cls.__init__ = init
    return calls, lambda: setattr(cls, "__init__", original)


def race(read):
    gate = threading.Barrier(THREADS)
    seen = []

    def work(index):
        try:
            gate.wait()
            seen.append(read(index))
        except BaseException as error:
            errors.append(repr(error))

    threads = [threading.Thread(target=work, args=(i,)) for i in range(THREADS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return seen


calls, restore = widen(client_module.DockerClient)
shared = race(lambda index: pywhales.docker)
restore()
shared_builds = len(calls)

client = client_module.DockerClient()
calls, restore = widen(container_module.ContainerCLI)
members = race(lambda index: client.container if index % 2 else client.run)
restore()
groups = [item for item in members if isinstance(item, container_module.ContainerCLI)]
aliases = [
    item for item in members if not isinstance(item, container_module.ContainerCLI)
]

print(json.dumps({
    "errors": errors,
    "shared_objects": len({id(item) for item in shared}),
    "shared_builds": shared_builds,
    "group_objects": len({id(item) for item in groups}),
    "group_builds": len(calls),
    "alias_objects": len({id(item) for item in aliases}),
    "reads": len(shared) + len(members),
}))
"""

RACE_GROUPS: Final = """
import json, threading

import pywhales._lazy as lazy
from pywhales.docker_client import _ALIASES, _GROUPS, DockerClient

original = lazy.import_module
meter = threading.Lock()
running = peak = 0


def watched(name):
    global running, peak
    with meter:
        running += 1
        peak = max(peak, running)
    try:
        return original(name)
    finally:
        with meter:
            running -= 1


lazy.import_module = watched
client = DockerClient()
names = [*_GROUPS, *_ALIASES]
gate = threading.Barrier(len(names))
errors = []
read = {}


def work(name):
    try:
        gate.wait()
        read[name] = getattr(client, name)
    except BaseException as error:
        errors.append(f"{name}: {error!r}")


threads = [threading.Thread(target=work, args=(name,)) for name in names]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()

print(json.dumps({
    "errors": errors,
    "groups": {name: type(read[name]).__name__ for name in _GROUPS if name in read},
    "strays": sorted(
        alias
        for alias, (group, _) in _ALIASES.items()
        if alias in read and read[alias].__self__ is not read[group]
    ),
    "reads": len(read),
    "peak": peak,
}))
"""


def child(code: str, tmp_path: Path) -> str:
    """Run ``code`` in a fresh interpreter whose PATH holds no executable."""
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=ROOT,
        env={**os.environ, "PATH": str(tmp_path)},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout


def loaded_after(statements: str, tmp_path: Path) -> set[str]:
    """Return the pywhales modules a fresh interpreter holds after ``statements``."""
    return set(json.loads(child(COMMON + statements + REPORT, tmp_path)))


def command_groups(modules: set[str]) -> set[str]:
    """Return the loaded command-group wrapper modules."""
    return {name for name in modules if name.endswith(".cli_wrapper")}


def test_import_loads_only_the_package_and_its_import_helper(tmp_path: Path) -> None:
    assert loaded_after("import pywhales", tmp_path) == {"pywhales", "pywhales._lazy"}


def test_dir_lists_every_public_name_without_importing_it(tmp_path: Path) -> None:
    code = (
        COMMON
        + """
import pywhales

names = dir(pywhales)
modules = sorted(m for m in sys.modules if m == "pywhales" or m.startswith("pywhales."))
print(json.dumps({"names": names, "modules": modules}))
"""
    )
    report = json.loads(child(code, tmp_path))

    assert report["modules"] == ["pywhales", "pywhales._lazy"]
    assert {*pywhales.__all__, "docker", "docker_client"} <= set(report["names"])


def test_observation_names_load_no_command_group_or_inventory(tmp_path: Path) -> None:
    modules = loaded_after("from pywhales import observation, CancelToken", tmp_path)

    assert "pywhales._observation" in modules
    assert not command_groups(modules)
    assert "pywhales.inventory" not in modules


def test_observation_module_does_not_import_inventory_itself(tmp_path: Path) -> None:
    modules = loaded_after("import pywhales._observation", tmp_path)

    assert "pywhales.inventory" not in modules
    assert not command_groups(modules)


@pytest.mark.parametrize(
    "statements",
    [
        "import pywhales; pywhales.DockerClient()",
        "from pywhales import DockerClient; DockerClient(client_type='docker')",
        "import pywhales; pywhales.docker",
    ],
)
def test_building_a_client_loads_no_command_group_or_inventory(
    statements: str, tmp_path: Path
) -> None:
    modules = loaded_after(statements, tmp_path)

    assert "pywhales.docker_client" in modules
    assert not command_groups(modules)
    assert "pywhales.inventory" not in modules


@pytest.mark.parametrize("use", ["docker.container", "docker.run", "docker.logs"])
def test_first_use_of_container_loads_only_its_own_dependencies(
    use: str, tmp_path: Path
) -> None:
    modules = loaded_after(f"import pywhales; pywhales.{use}", tmp_path)

    assert "pywhales.components.container.cli_wrapper" in modules
    for group in (*UNRELATED_GROUPS, "checkpoint"):
        assert f"pywhales.components.{group}.cli_wrapper" not in modules
    assert "pywhales.inventory" not in modules


def test_first_use_of_compose_leaves_swarm_and_inventory_unloaded(
    tmp_path: Path,
) -> None:
    modules = loaded_after("import pywhales; pywhales.docker.compose", tmp_path)

    assert "pywhales.components.compose.cli_wrapper" in modules
    for group in ("swarm", "plugin", "context", "manifest", "checkpoint"):
        assert f"pywhales.components.{group}.cli_wrapper" not in modules
    assert "pywhales.inventory" not in modules


def test_first_launches_load_no_inventory_or_unrelated_group(tmp_path: Path) -> None:
    modules = loaded_after(
        """
from pywhales import DockerClient
from pywhales.utils import run

client = DockerClient(client_call=[sys.executable, "-c", "pass"])
assert client.container.list() == []
run([sys.executable, "-c", "pass"])
""",
        tmp_path,
    )

    assert "pywhales.components.container.cli_wrapper" in modules
    assert "pywhales.inventory" not in modules
    for group in (*UNRELATED_GROUPS, "checkpoint"):
        assert f"pywhales.components.{group}.cli_wrapper" not in modules


@pytest.mark.parametrize("module", FIRST_IMPORTS)
def test_every_entry_point_imports_cleanly_as_the_first_pywhales_import(
    module: str, tmp_path: Path
) -> None:
    modules = loaded_after(
        f"import importlib; importlib.import_module({module!r})", tmp_path
    )

    assert module in modules


def test_wrapper_discovery_finds_every_command_group() -> None:
    assert {module for module, _ in _GROUPS.values()} <= set(WRAPPERS)
    assert "pywhales.components.buildx.imagetools.cli_wrapper" in WRAPPERS


def test_public_names_are_the_objects_their_modules_define() -> None:
    assert set(pywhales.__all__) == {*EXPORTS, "enums"}
    for name, module in EXPORTS.items():
        assert getattr(pywhales, name) is getattr(importlib.import_module(module), name)
    assert pywhales.enums is importlib.import_module("pywhales.enums")
    assert pywhales.docker_client is importlib.import_module("pywhales.docker_client")


def test_public_names_are_listed_and_the_shared_client_is_a_docker_client() -> None:
    names = dir(pywhales)

    assert {*pywhales.__all__, "docker", "docker_client"} <= set(names)
    assert isinstance(pywhales.docker, DockerClient)
    assert pywhales.docker is pywhales.docker
    assert pywhales.docker.client_config.client_type == "docker"


def test_unknown_names_raise_attribute_error_and_import_error() -> None:
    unknown = "not_a_public_name"

    with pytest.raises(AttributeError, match=unknown):
        getattr(pywhales, unknown)
    assert not hasattr(pywhales, "trust")
    with pytest.raises(ImportError):
        exec(f"from pywhales import {unknown}")


def test_groups_and_aliases_are_built_once_per_client() -> None:
    client = DockerClient()

    assert "container" not in vars(client) and "run" not in vars(client)
    group = client.container
    assert vars(client)["container"] is group
    assert client.container is group
    assert client.run == group.run
    assert client.run is client.run
    assert client.ps == group.list
    assert group.client_config is client.client_config


@pytest.mark.parametrize("alias", sorted(_ALIASES))
def test_every_alias_is_the_bound_method_of_its_group(alias: str) -> None:
    group, attribute = _ALIASES[alias]
    client = DockerClient()

    assert getattr(client, alias) == getattr(getattr(client, group), attribute)
    assert getattr(client, alias) is getattr(client, alias)


def test_clients_bind_groups_to_their_own_config() -> None:
    first, second = DockerClient(host="first"), DockerClient(host="second")

    assert first.container is not second.container
    assert first.container.client_config is first.client_config
    assert second.container.client_config is second.client_config
    assert first.run == first.container.run
    assert second.run == second.container.run
    assert first.run != second.run


def test_client_dir_lists_groups_and_aliases_that_are_not_built_yet() -> None:
    client = DockerClient()

    assert not {"container", "run"} & set(vars(client))
    assert {*_GROUPS, *_ALIASES} <= set(dir(client))


def test_unknown_client_attributes_raise_attribute_error() -> None:
    client = DockerClient()

    removed = "trust"

    for name in (removed, "inspect", "rmi", "container_"):
        assert not hasattr(client, name)
    with pytest.raises(AttributeError, match=removed):
        getattr(client, removed)


def test_type_checking_declarations_match_the_runtime_tables() -> None:
    tree = ast.parse((ROOT / "pywhales/docker_client.py").read_text())
    client = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "DockerClient"
    )
    init = next(
        node
        for node in client.body
        if isinstance(node, ast.FunctionDef) and node.name == "__init__"
    )
    declared = next(
        node
        for node in init.body
        if isinstance(node, ast.If) and ast.unparse(node.test) == "TYPE_CHECKING"
    )
    groups: dict[str, str] = {}
    aliases: dict[str, tuple[str, str]] = {}
    for statement in declared.body:
        assert isinstance(statement, ast.Assign)
        (target,) = statement.targets
        assert isinstance(target, ast.Attribute)
        match statement.value:
            case ast.Call(func=ast.Name(id=class_name)):
                groups[target.attr] = class_name
            case ast.Attribute(
                value=ast.Attribute(value=ast.Name(id="self"), attr=group),
                attr=attribute,
            ):
                aliases[target.attr] = (group, attribute)
            case unexpected:
                pytest.fail(f"unrecognized declaration {ast.unparse(unexpected)}")

    assert groups == {name: class_name for name, (_, class_name) in _GROUPS.items()}
    assert aliases == dict(_ALIASES)
    for module, class_name in _GROUPS.values():
        assert hasattr(importlib.import_module(module), class_name)
    for group, attribute in _ALIASES.values():
        assert group in _GROUPS
        assert hasattr(
            getattr(importlib.import_module(_GROUPS[group][0]), _GROUPS[group][1]),
            attribute,
        )


@pytest.mark.parametrize("attempt", range(3))
def test_threads_importing_every_group_at_once_import_one_at_a_time(
    attempt: int, tmp_path: Path
) -> None:
    report = json.loads(child(RACE_GROUPS, tmp_path))

    assert report == {
        "errors": [],
        "groups": {name: class_name for name, (_, class_name) in _GROUPS.items()},
        "strays": [],
        "reads": len(_GROUPS) + len(_ALIASES),
        "peak": 1,
    }


def test_threads_racing_on_first_access_build_each_object_once(tmp_path: Path) -> None:
    report = json.loads(child(RACE, tmp_path))

    assert report == {
        "errors": [],
        "shared_objects": 1,
        "shared_builds": 1,
        "group_objects": 1,
        "group_builds": 1,
        "alias_objects": 1,
        "reads": 24,
    }
