from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from pywhales import DockerClient, docker
from pywhales.exceptions import NoSuchContainer


@pytest.mark.parametrize(
    "method",
    [
        "attach",
        "commit",
        "diff",
        "inspect",
        "kill",
        "logs",
        "pause",
        "remove",
        "restart",
        "start",
        "stop",
        "unpause",
        "wait",
    ],
)
def test_functions_nosuchcontainer(ctr_client: DockerClient, method: str) -> None:
    with pytest.raises(NoSuchContainer):
        getattr(ctr_client.container, method)("DOODODGOIHURHURI")


def test_copy_nosuchcontainer(ctr_client: DockerClient) -> None:
    with pytest.raises(NoSuchContainer):
        ctr_client.container.copy(
            ("dodueizbgueirzhgueoz", "/dududada"), "/tmp/dudufeoz"
        )


def test_execute_nosuchcontainer(ctr_client: DockerClient) -> None:
    with pytest.raises(NoSuchContainer):
        ctr_client.container.execute("dodueizbgueirzhgueoz", ["echo", "dudu"])


def test_export_nosuchcontainer(ctr_client: DockerClient, tmp_path: Path) -> None:
    dest = tmp_path / "dodo.tar"
    with pytest.raises(NoSuchContainer):
        ctr_client.container.export("some_random_container_that_does_not_exists", dest)


def test_rename_nosuchcontainer(ctr_client: DockerClient) -> None:
    with pytest.raises(NoSuchContainer):
        ctr_client.container.rename("dodueizbgueirzhgueoz", "new_name")


def test_update_nosuchcontainer(ctr_client: DockerClient) -> None:
    with pytest.raises(NoSuchContainer):
        ctr_client.container.update("grueighuri", cpus=1)


def test_prune(ctr_client: DockerClient) -> None:
    for container in ctr_client.container.list(filters=[("name", "test-container")]):
        ctr_client.container.remove(container, force=True)
    container = ctr_client.container.create("busybox")
    assert container in ctr_client.container.list(all=True)

    # container not pruned because it is not old enough
    ctr_client.container.prune(filters=[("until", "100h")])
    assert container in ctr_client.container.list(all=True)

    # container not pruned because it is does not have label "dne"
    ctr_client.container.prune(filters=[("label", "dne")])
    assert container in ctr_client.container.list(all=True)

    # container not pruned because it is not old enough and does not have label "dne"
    ctr_client.container.prune(filters=[("until", "100h"), ("label", "dne")])
    assert container in ctr_client.container.list(all=True)

    # container pruned
    ctr_client.container.prune()
    assert container not in ctr_client.container.list(all=True)


def test_prune_streaming(ctr_client: DockerClient) -> None:
    for container in ctr_client.container.list(filters=[("name", "test-container")]):
        ctr_client.container.remove(container, force=True)
    container = ctr_client.container.create("busybox")
    assert container in ctr_client.container.list(all=True)

    # container not pruned because it is not old enough
    logs = list(
        ctr_client.container.prune(filters=[("until", "100h")], stream_logs=True)
    )
    assert container in ctr_client.container.list(all=True)

    assert len(logs) >= 1
    logs_as_big_binary = b""
    for log_type, log_value in logs:
        assert log_type in ("stdout", "stderr")
        logs_as_big_binary += log_value

    assert b"Total reclaimed space:" in logs_as_big_binary

    # container not pruned because it is does not have label "dne"
    logs = list(
        ctr_client.container.prune(filters=[("label", "dne")], stream_logs=True)
    )
    assert container in ctr_client.container.list(all=True)

    assert len(logs) >= 1
    logs_as_big_binary = b""
    for log_type, log_value in logs:
        assert log_type in ("stdout", "stderr")
        logs_as_big_binary += log_value

    assert b"Total reclaimed space:" in logs_as_big_binary

    # container not pruned because it is not old enough and does not have label "dne"
    logs = list(
        ctr_client.container.prune(
            filters=[("until", "100h"), ("label", "dne")], stream_logs=True
        )
    )
    assert container in ctr_client.container.list(all=True)

    assert len(logs) >= 1
    logs_as_big_binary = b""
    for log_type, log_value in logs:
        assert log_type in ("stdout", "stderr")
        logs_as_big_binary += log_value

    assert b"Total reclaimed space:" in logs_as_big_binary

    # container pruned
    logs = list(ctr_client.container.prune(stream_logs=True))
    assert container not in ctr_client.container.list(all=True)

    assert len(logs) >= 3

    logs_as_big_binary = b""
    for log_type, log_value in logs:
        assert log_type in ("stdout", "stderr")
        logs_as_big_binary += log_value

    assert b"Total reclaimed space:" in logs_as_big_binary


def test_run_detached_interactive(ctr_client: DockerClient) -> None:
    with ctr_client.run("ubuntu", interactive=True, detach=True, tty=False) as c:
        c.execute(["true"])


@patch("pywhales.components.container.cli_wrapper.ContainerCLI.inspect")
@patch("pywhales.components.container.cli_wrapper.run")
def test_attach_default(run_mock: Mock, inspect_mock: Mock) -> None:
    test_container_name = "test_dummy_container"

    docker.attach(test_container_name)

    inspect_mock.assert_called_once_with(test_container_name)
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "attach",
            "--sig-proxy",
            test_container_name,
        ],
        tty=True,
    )


@patch("pywhales.components.container.cli_wrapper.ContainerCLI.inspect")
@patch("pywhales.components.container.cli_wrapper.run")
def test_attach_detach_keys_argument(run_mock: Mock, inspect_mock: Mock) -> None:
    test_container_name = "test_dummy_container"
    test_detach_key = "dummy"

    docker.attach(test_container_name, detach_keys=test_detach_key)

    inspect_mock.assert_called_once_with(test_container_name)
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "attach",
            "--detach-keys",
            test_detach_key,
            "--sig-proxy",
            test_container_name,
        ],
        tty=True,
    )


@patch("pywhales.components.container.cli_wrapper.ContainerCLI.inspect")
@patch("pywhales.components.container.cli_wrapper.run")
def test_attach_no_stdin_argument(run_mock: Mock, inspect_mock: Mock) -> None:
    test_container_name = "test_dummy_container"

    docker.attach(test_container_name, stdin=False)

    inspect_mock.assert_called_once_with(test_container_name)
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "attach",
            "--no-stdin",
            "--sig-proxy",
            test_container_name,
        ],
        tty=True,
    )


@patch("pywhales.components.container.cli_wrapper.ContainerCLI.inspect")
@patch("pywhales.components.container.cli_wrapper.run")
def test_attach_sig_proxy_argument(run_mock: Mock, inspect_mock: Mock) -> None:
    test_container_name = "test_dummy_container"

    docker.attach(test_container_name, sig_proxy=False)

    inspect_mock.assert_called_once_with(test_container_name)
    run_mock.assert_called_once_with(
        [*docker.client_config.docker_cmd, "attach", test_container_name], tty=True
    )
