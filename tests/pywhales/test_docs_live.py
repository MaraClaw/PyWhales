"""Live-example rendering and ownership regressions using mocked Docker state.

The daemon fixture mocks acquisitions, inventory, and context cleanup and rejects
subprocess.run calls. Despite the filename, these are not live-daemon tests.
"""

from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Final
from unittest.mock import MagicMock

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
    "nodes": docs_utils.generate_code_demo_nodes,
    "services": docs_utils.generate_code_demo_services,
    "configs": docs_utils.generate_code_demo_configs,
    "volumes": docs_utils.generate_code_demo_volumes,
    "builders": docs_utils.generate_code_demo_builders,
    "images": docs_utils.generate_code_demo_images,
    "plugins": docs_utils.generate_code_demo_plugins,
    "containers": docs_utils.generate_code_demo_containers,
}


@pytest.mark.parametrize(
    "scenario", [(demo, failure) for demo in DEMOS for failure in (False, True)]
)
def test_live_demo_releases_its_acquisitions_when_rendering_finishes(
    scenario: tuple[str, bool], daemon: MagicMock, mocker: MockerFixture
) -> None:
    demo, format_fails = scenario
    provider = DEMOS[demo]
    if format_fails:
        mocker.patch.object(docs_utils, "write_code", side_effect=LookupError)

    if format_fails:
        with pytest.raises(LookupError):
            provider()
    else:
        output = provider()
        assert "In [" in output
        assert "type =" in output
        assert f"{demo[:-1]}." in output

    resources = {
        "networks": ["network", "container"],
        "nodes": [],
        "services": ["service"],
        "configs": ["config"],
        "volumes": ["volume"],
        "builders": ["builder"],
        "images": [],
        "plugins": [],
        "containers": ["container"],
    }
    for kind in resources[demo]:
        kwargs = {"force": True} if kind == "container" else {}
        getattr(daemon, f"example_{kind}").remove.assert_called_once_with(**kwargs)
    if demo in ("networks", "containers", "images", "services"):
        image_name = "busybox" if demo == "services" else "ubuntu"
        daemon.image.pull.assert_called_once_with(image_name)
        daemon.image.remove.assert_called_once_with(image_name, force=True, prune=False)
    if demo == "plugins":
        daemon.plugin.remove.assert_called_once_with(
            "mochoa/s3fs-volume-plugin", force=True
        )
    if demo in ("nodes", "services", "configs"):
        daemon.swarm.init.assert_called_once_with()
        daemon.swarm.leave.assert_called_once_with(force=True)
    if demo in ("networks", "containers"):
        assert daemon.run.call_args.kwargs["pull"] == "never"


@pytest.mark.parametrize(
    "scenario",
    [
        (demo, failure)
        for demo in (
            "networks",
            "containers",
            "images",
            "plugins",
            "nodes",
            "services",
            "configs",
        )
        for failure in (False, True)
    ],
)
def test_live_demo_preserves_borrowed_state_when_it_already_exists(
    scenario: tuple[str, bool], daemon: MagicMock, mocker: MockerFixture
) -> None:
    demo, format_fails = scenario
    daemon.image.inspect.side_effect = None
    daemon.image.inspect.return_value = daemon.example_image
    daemon.example_plugin.name = "mochoa/s3fs-volume-plugin:latest"
    daemon.plugin.list.return_value = [daemon.example_plugin]
    daemon.plugin.inspect.side_effect = None
    daemon.plugin.inspect.return_value = daemon.example_plugin
    daemon.system.info.return_value = SystemInfo.model_validate(
        {"Swarm": {"LocalNodeState": "active"}}
    )
    provider = DEMOS[demo]
    if format_fails:
        mocker.patch.object(docs_utils, "write_code", side_effect=LookupError)

    if format_fails:
        with pytest.raises(LookupError):
            provider()
    else:
        provider()

    daemon.image.pull.assert_not_called()
    daemon.image.remove.assert_not_called()
    daemon.example_image.remove.assert_not_called()
    daemon.plugin.install.assert_not_called()
    daemon.plugin.remove.assert_not_called()
    daemon.example_plugin.remove.assert_not_called()
    daemon.swarm.init.assert_not_called()
    daemon.swarm.leave.assert_not_called()


@pytest.mark.parametrize(
    "demo", ["networks", "containers", "services", "configs", "nodes"]
)
def test_live_demo_cleans_prior_acquisitions_when_next_provider_fails(
    demo: str, daemon: MagicMock
) -> None:
    failure = DockerException(["docker", "provider"], 1)
    if demo in ("networks", "containers"):
        daemon.run.side_effect = failure
    elif demo == "services":
        daemon.service.create.side_effect = failure
    elif demo == "configs":
        daemon.config.create.side_effect = failure
    else:
        daemon.node.list.side_effect = failure
    provider = DEMOS[demo]

    with pytest.raises(DockerException) as raised:
        provider()

    assert raised.value is failure
    if demo in ("networks", "containers", "services"):
        daemon.image.remove.assert_called_once()
    if demo == "networks":
        daemon.example_network.remove.assert_called_once_with()
    if demo in ("services", "configs", "nodes"):
        daemon.swarm.leave.assert_called_once_with(force=True)


@pytest.mark.parametrize("demo", ["images", "plugins"])
def test_live_demo_does_not_acquire_when_inventory_is_unavailable(
    demo: str, daemon: MagicMock
) -> None:
    failure = DockerException(["docker", "inventory"], 1)
    daemon.image.inspect.side_effect = failure
    daemon.plugin.list.side_effect = failure
    daemon.plugin.inspect.side_effect = failure
    provider = DEMOS[demo]

    with pytest.raises(DockerException) as raised:
        provider()

    assert raised.value is failure
    daemon.image.pull.assert_not_called()
    daemon.plugin.install.assert_not_called()


def test_live_network_and_config_use_fresh_names_when_host_has_named_resources(
    daemon: MagicMock,
) -> None:
    docs_utils.generate_code_demo_networks()
    docs_utils.generate_code_demo_configs()
    docs_utils.generate_code_demo_volumes()
    docs_utils.generate_code_demo_builders()

    assert daemon.network.create.call_args.args[0] != "my-network"
    assert daemon.config.create.call_args.args[0] != "my_config"
    assert daemon.volume.create.call_args.args[0].startswith("pywhales-docs-")
    assert daemon.buildx.create.call_args.kwargs["name"].startswith("pywhales-docs-")


def test_live_run_bounds_every_launch_without_changing_the_shared_client(
    docker_cli: FakeDockerCLI, tmp_path: Path
) -> None:
    autogen.md_generate(autogen.pages, PROJECT_ROOT / "docs" / "template", tmp_path)

    docs_utils.add_all_code_examples(tmp_path, live_examples=True)

    commands = docker_cli.commands()
    for created in (
        "plugin install",
        "config create",
        "network create",
        "volume create",
        "container run",
        "buildx create",
        "node list",
        "service create",
    ):
        assert any(command.startswith(created) for command in commands)
    for args, timeout in docker_cli.launches:
        assert args[:3] == ["docker-docs", "--context", "docs-context"]
        assert timeout == docs_utils.LIVE_COMMAND_TIMEOUT
    assert docs_utils.docker.client_config.default_timeout is None


@pytest.mark.parametrize("demo", DEMOS)
def test_direct_live_demo_bounds_every_launch(
    demo: str, docker_cli: FakeDockerCLI
) -> None:
    DEMOS[demo]()

    assert docker_cli.launches
    for _, timeout in docker_cli.launches:
        assert timeout == docs_utils.LIVE_COMMAND_TIMEOUT


@pytest.mark.parametrize(
    ("demo", "stalled", "releases"),
    [
        ("networks", "container list", ["network remove", "image rm"]),
        ("networks", "network inspect", ["container rm", "network remove", "image rm"]),
        ("networks", "container rm", ["container rm", "network remove", "image rm"]),
        ("services", "service inspect", ["service remove", "image rm", "swarm leave"]),
    ],
)
def test_stalled_live_command_surfaces_after_bounded_releases(
    demo: str, stalled: str, releases: list[str], docker_cli: FakeDockerCLI
) -> None:
    docker_cli.stalled = {stalled}

    with pytest.raises(DockerTimeout) as raised:
        DEMOS[demo]()

    assert " ".join(raised.value.docker_command[3:]).startswith(stalled)
    commands = docker_cli.commands()
    start = next(i for i, command in enumerate(commands) if command.startswith(stalled))
    assert [
        release
        for command in commands[start:]
        for release in releases
        if command.startswith(release)
    ] == releases
    for _, timeout in docker_cli.launches:
        assert timeout == docs_utils.LIVE_COMMAND_TIMEOUT


def test_stalled_live_demo_leaves_a_borrowed_image_alone(
    docker_cli: FakeDockerCLI,
) -> None:
    docker_cli.images = {"ubuntu"}
    docker_cli.stalled = {"network inspect"}

    with pytest.raises(DockerTimeout):
        docs_utils.generate_code_demo_networks()

    commands = docker_cli.commands()
    assert any(command.startswith("network remove") for command in commands)
    assert not any(
        command.startswith(("image pull", "image rm")) for command in commands
    )


@pytest.mark.parametrize("demo", ["networks", "configs", "services"])
@pytest.mark.parametrize(
    "listed",
    [
        pytest.param(lambda name, labels: [], id="absent"),
        pytest.param(lambda name, labels: [(name, {})], id="pre-existing"),
        pytest.param(lambda name, labels: [(name, labels)] * 2, id="ambiguous"),
        pytest.param(lambda name, labels: [("other", labels)], id="conflicting"),
    ],
)
def test_live_demo_leaves_resources_it_cannot_attribute(
    demo: str,
    listed: Callable[[str, dict[str, str]], list[tuple[str, dict[str, str]]]],
    daemon: MagicMock,
    lose_create: Callable[..., list[MagicMock]],
) -> None:
    found = lose_create(demo[:-1], listed)

    with pytest.raises(LookupError, match="response lost"):
        DEMOS[demo]()

    getattr(daemon, demo[:-1]).list.assert_called_once_with()
    for resource in found:
        resource.remove.assert_not_called()


@pytest.mark.parametrize("demo", ["networks", "configs", "services"])
def test_live_demo_keeps_the_create_error_when_the_recovery_lookup_fails(
    demo: str, daemon: MagicMock
) -> None:
    api = getattr(daemon, demo[:-1])
    api.create.side_effect = LookupError("response lost")
    api.list.side_effect = DockerException(["docker", "ls"], 1)

    with pytest.raises(LookupError, match="response lost") as raised:
        DEMOS[demo]()

    assert "DockerException" in raised.value.__notes__[0]
    if demo != "networks":
        daemon.swarm.leave.assert_called_once_with(force=True)


@pytest.mark.parametrize("format_fails", [False, True])
@pytest.mark.parametrize("demo", ["networks", "configs", "services"])
def test_live_demo_does_not_search_after_a_successful_create(
    demo: str, format_fails: bool, daemon: MagicMock, mocker: MockerFixture
) -> None:
    if format_fails:
        mocker.patch.object(docs_utils, "write_code", side_effect=LookupError)
        with pytest.raises(LookupError):
            DEMOS[demo]()
    else:
        DEMOS[demo]()

    getattr(daemon, demo[:-1]).list.assert_not_called()
    getattr(daemon, f"example_{demo[:-1]}").remove.assert_called_once_with()


FRESH_RUN: Final = [
    "plugin remove",
    "swarm init",
    "config rm",
    "image pull ubuntu",
    "container rm",
    "network remove",
    "volume remove",
    "container rm",
    "buildx rm",
    "image pull busybox",
    "service remove",
    "image rm busybox",
    "image rm ubuntu",
    "swarm leave",
]


def lifecycle(commands: list[str]) -> list[str]:
    """Reduce launches to acquisitions and releases, naming the image of each."""
    steps = []
    for words in (command.split() for command in commands):
        match words:
            case ["image", "pull" | "rm" as verb, *_, name]:
                steps.append(f"image {verb} {name}")
            case ["swarm", verb, *_] | [_, "rm" | "remove" as verb, *_]:
                steps.append(f"{words[0]} {verb}")
    return steps


def render_pages(destination: Path) -> Path:
    """Generate the pages that a documentation run fills with examples."""
    autogen.md_generate(autogen.pages, PROJECT_ROOT / "docs" / "template", destination)
    return destination


@pytest.mark.parametrize("borrowed", [False, True])
def test_consecutive_live_runs_each_acquire_shared_prerequisites_once(
    borrowed: bool, docker_cli: FakeDockerCLI, tmp_path: Path
) -> None:
    expected = FRESH_RUN
    if borrowed:
        docker_cli.images = {"ubuntu"}
        docker_cli.swarm = "active"
        expected = [
            step
            for step in FRESH_RUN
            if not step.startswith("swarm") and not step.endswith("ubuntu")
        ]

    for run in ("first", "second"):
        pages = render_pages(tmp_path / run)
        docker_cli.launches.clear()
        docs_utils.add_all_code_examples(pages, live_examples=True)
        assert lifecycle(docker_cli.commands()) == expected


@pytest.mark.parametrize(
    ("stalled", "expected"),
    [
        pytest.param("swarm init", FRESH_RUN[:2], id="swarm-init"),
        pytest.param(
            "image pull ubuntu", [*FRESH_RUN[:4], "swarm leave"], id="shared-pull"
        ),
        pytest.param(
            "network inspect",
            [*FRESH_RUN[:6], "image rm ubuntu", "swarm leave"],
            id="first-ubuntu-consumer",
        ),
        pytest.param(
            "buildx create",
            [*FRESH_RUN[:8], "image rm ubuntu", "swarm leave"],
            id="later-provider",
        ),
    ],
)
def test_live_run_releases_shared_prerequisites_when_a_command_stalls_midway(
    stalled: str, expected: list[str], docker_cli: FakeDockerCLI, tmp_path: Path
) -> None:
    docker_cli.stalled = {stalled}

    with pytest.raises(DockerTimeout):
        docs_utils.add_all_code_examples(render_pages(tmp_path), live_examples=True)

    assert lifecycle(docker_cli.commands()) == expected


def test_live_run_releases_shared_prerequisites_when_formatting_fails(
    docker_cli: FakeDockerCLI, tmp_path: Path, mocker: MockerFixture
) -> None:
    def fail_on_images(index: int, attribute_access: str, value: object) -> str:
        if attribute_access.startswith("image."):
            raise LookupError("rendering")
        return ""

    mocker.patch.object(docs_utils, "write_code", side_effect=fail_on_images)

    with pytest.raises(LookupError, match="rendering"):
        docs_utils.add_all_code_examples(render_pages(tmp_path), live_examples=True)

    assert lifecycle(docker_cli.commands()) == [
        *FRESH_RUN[:7],
        "image rm ubuntu",
        "swarm leave",
    ]
