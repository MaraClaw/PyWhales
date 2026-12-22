"""Mocked documentation acquisition, partial-failure, and cleanup-order contracts.

The daemon fixture replaces Docker resources and inventory operations; these
tests exercise live-provider code without a real Docker daemon.
"""

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Final
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from pytest_mock import MockerFixture

from docs import autogen, docs_utils
from pywhales.components.system.models import SystemInfo
from pywhales.exceptions import DockerException, DockerTimeout
from pywhales.utils import PROJECT_ROOT

if TYPE_CHECKING:
    from tests.pywhales.conftest import FakeDockerCLI

DEMOS: Final[dict[str, Callable[[], str]]] = {
    "networks": docs_utils.generate_code_demo_networks,
    "configs": docs_utils.generate_code_demo_configs,
    "services": docs_utils.generate_code_demo_services,
    "volumes": docs_utils.generate_code_demo_volumes,
    "builders": docs_utils.generate_code_demo_builders,
    "images": docs_utils.generate_code_demo_images,
    "plugins": docs_utils.generate_code_demo_plugins,
    "containers": docs_utils.generate_code_demo_containers,
}


@pytest.mark.parametrize(
    "scenario",
    [
        (demo, acquired)
        for demo in ("images", "plugins", "containers", "volumes", "builders")
        for acquired in (False, True)
    ],
)
def test_live_demo_reclaims_partial_acquisition_when_metadata_loading_fails(
    scenario: tuple[str, bool], daemon: MagicMock
) -> None:
    demo, acquired = scenario
    failure = LookupError("after acquisition")
    if demo == "images":
        daemon.image.pull.side_effect = failure
        daemon.image.exists.return_value = acquired
        release = daemon.image.remove
    else:
        component = {
            "plugins": "plugin",
            "containers": "container",
            "volumes": "volume",
            "builders": "buildx",
        }[demo]
        kind = "builder" if demo == "builders" else demo[:-1]
        resource = getattr(daemon, f"example_{kind}")
        api = getattr(daemon, component)

        def fail_after_creation(name: str) -> None:
            resource.name = name
            api.list.return_value = [resource] if acquired else []
            raise failure

        if demo == "containers":

            def fail_after_run(*args: object, name: str, **kwargs: object) -> None:
                fail_after_creation(name)

            daemon.run.side_effect = fail_after_run
        else:
            method = api.install if demo == "plugins" else api.create
            method.side_effect = fail_after_creation
        release = daemon.plugin.remove if demo == "plugins" else resource.remove

    with pytest.raises(LookupError, match="after acquisition"):
        DEMOS[demo]()

    if acquired:
        release.assert_called_once()
    else:
        release.assert_not_called()
    if demo == "containers":
        daemon.image.remove.assert_called_once()


@pytest.mark.parametrize("demo", ["networks", "configs", "services"])
def test_live_demo_releases_a_labelled_resource_when_its_create_response_is_lost(
    demo: str,
    daemon: MagicMock,
    lose_create: Callable[..., list[MagicMock]],
) -> None:
    found = lose_create(demo[:-1], lambda name, labels: [(name, labels)])

    with pytest.raises(LookupError, match="response lost"):
        DEMOS[demo]()

    getattr(daemon, demo[:-1]).list.assert_called_once_with()
    found[0].remove.assert_called_once_with()


@pytest.mark.parametrize(
    ("demo", "removal"),
    [
        ("networks", "network remove network-id"),
        ("configs", "config rm config-id"),
        ("services", "service remove service-id"),
    ],
)
def test_live_demo_finds_a_lost_create_by_its_ownership_label(
    demo: str, removal: str, docker_cli: FakeDockerCLI
) -> None:
    docker_cli.dropped = {f"{demo[:-1]} create"}

    with pytest.raises(DockerException):
        DEMOS[demo]()

    commands = docker_cli.commands()
    assert sum(" --filter label=" in command for command in commands) == 1
    assert commands.count(removal) == 1
    for _, timeout in docker_cli.launches:
        assert timeout == docs_utils.LIVE_COMMAND_TIMEOUT


@pytest.mark.parametrize("demo", ["volumes", "builders", "containers"])
def test_live_demo_does_not_remove_reused_named_resources_when_name_exists(
    demo: str, daemon: MagicMock, mocker: MockerFixture
) -> None:
    identifier = UUID(int=0)
    mocker.patch.object(docs_utils, "uuid4", return_value=identifier)
    kind = "builder" if demo == "builders" else demo[:-1]
    api = daemon.buildx if demo == "builders" else getattr(daemon, kind)
    resource = getattr(daemon, f"example_{kind}")
    resource.name = f"pywhales-docs-{identifier.hex}"
    api.list.return_value = [resource]

    DEMOS[demo]()

    api.create.assert_not_called()
    if demo == "containers":
        daemon.run.assert_not_called()
    resource.remove.assert_not_called()


@pytest.mark.parametrize("state", ["active", "pending", "locked", "error", None])
def test_swarm_demo_preserves_membership_when_manager_operations_fail(
    state: str | None, daemon: MagicMock
) -> None:
    daemon.system.info.return_value = SystemInfo.model_validate(
        {"Swarm": {"LocalNodeState": state}}
    )
    daemon.node.list.side_effect = DockerException(["docker", "node", "ls"], 1)

    with pytest.raises(DockerException):
        docs_utils.generate_code_demo_nodes()

    daemon.swarm.init.assert_not_called()
    daemon.swarm.leave.assert_not_called()


def test_swarm_demo_does_not_leave_when_initialization_fails(daemon: MagicMock) -> None:
    daemon.swarm.init.side_effect = DockerException(["docker", "swarm", "init"], 1)

    with pytest.raises(DockerException):
        docs_utils.generate_code_demo_nodes()

    daemon.swarm.leave.assert_not_called()


@pytest.mark.parametrize("demo", ["networks", "services"])
def test_live_demo_releases_dependents_first_when_cleaning_up(
    demo: str, daemon: MagicMock
) -> None:
    DEMOS[demo]()

    names = [call[0] for call in daemon.mock_calls]
    order = (
        ["example_container.remove", "example_network.remove", "image.remove"]
        if demo == "networks"
        else ["example_service.remove", "image.remove", "swarm.leave"]
    )
    positions = [names.index(name) for name in order]
    assert positions == sorted(positions)


def test_live_volume_demo_formats_useful_values_when_requested(
    daemon: MagicMock,
) -> None:
    output = docs_utils.generate_code_demo_volumes()

    assert output.startswith(
        "In [4]: super_print(volume.name)\ntype = <class 'str'>, value = volume-name\n"
    )


def test_live_demo_keeps_the_first_timeout_when_a_release_also_stalls(
    docker_cli: FakeDockerCLI,
) -> None:
    docker_cli.stalled = {"network inspect", "container rm"}

    with pytest.raises(DockerTimeout) as raised:
        docs_utils.generate_code_demo_networks()

    assert raised.value.docker_command[3:5] == ["network", "inspect"]
    assert any("DockerTimeout" in note for note in raised.value.__notes__)
    assert [
        command.split()[:2]
        for command in docker_cli.commands()
        if command.startswith(("container rm", "network remove", "image rm"))
    ] == [["container", "rm"], ["network", "remove"], ["image", "rm"]]


def test_live_demo_keeps_the_rendering_error_when_a_release_fails(
    daemon: MagicMock, mocker: MockerFixture
) -> None:
    mocker.patch.object(docs_utils, "write_code", side_effect=LookupError("rendering"))
    daemon.example_container.remove.side_effect = DockerException(["docker", "rm"], 1)

    with pytest.raises(LookupError, match="rendering") as raised:
        docs_utils.generate_code_demo_containers()

    assert "DockerException" in raised.value.__notes__[0]
    daemon.image.remove.assert_called_once()


def test_live_demo_reports_a_release_failure_after_releasing_the_rest(
    daemon: MagicMock,
) -> None:
    failure = DockerException(["docker", "rm"], 1)
    daemon.example_container.remove.side_effect = failure

    with pytest.raises(DockerException) as raised:
        docs_utils.generate_code_demo_containers()

    assert raised.value is failure
    daemon.image.remove.assert_called_once()


@pytest.mark.parametrize(
    ("demo", "prerequisites"),
    [
        ("networks", ["image.pull", "image.remove"]),
        ("images", ["image.pull", "image.remove"]),
        ("containers", ["image.pull", "image.remove"]),
        ("configs", ["swarm.init", "swarm.leave"]),
        ("services", ["swarm.init", "image.pull", "image.remove", "swarm.leave"]),
    ],
)
def test_direct_live_demo_owns_its_prerequisites_on_every_call(
    demo: str, prerequisites: list[str], daemon: MagicMock
) -> None:
    DEMOS[demo]()
    DEMOS[demo]()

    recorded = ("image.pull", "image.remove", "swarm.init", "swarm.leave")
    assert [
        call[0] for call in daemon.mock_calls if call[0] in recorded
    ] == prerequisites * 2


def test_live_run_keeps_releasing_when_a_shared_release_fails(
    daemon: MagicMock, tmp_path: Path
) -> None:
    autogen.md_generate(autogen.pages, PROJECT_ROOT / "docs" / "template", tmp_path)
    failure = DockerException(["docker", "image", "rm"], 1)

    def remove(name: str, **kwargs: object) -> None:
        if name == "ubuntu":
            raise failure

    daemon.image.remove.side_effect = remove

    with pytest.raises(DockerException) as raised:
        docs_utils.add_all_code_examples(tmp_path, live_examples=True)

    assert raised.value is failure
    daemon.service.create.assert_called_once()
    daemon.swarm.leave.assert_called_once_with(force=True)
    assert daemon.mock_calls[-1][0] == "swarm.leave"
