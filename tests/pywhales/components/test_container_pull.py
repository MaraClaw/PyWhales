from unittest.mock import Mock, patch

from pywhales import docker


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_create_default_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.create(test_image_name)

    image_cli_mock._pull_if_necessary.assert_called_once_with(test_image_name)
    image_cli_mock.pull.assert_not_called()
    run_mock.assert_called_once_with(
        [*docker.client_config.docker_cmd, "create", test_image_name], env={}
    )


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_create_missing_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.create(test_image_name, pull="missing")

    image_cli_mock._pull_if_necessary.assert_called_once_with(test_image_name)
    image_cli_mock.pull.assert_not_called()
    run_mock.assert_called_once_with(
        [*docker.client_config.docker_cmd, "create", test_image_name], env={}
    )


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_create_always_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.create(test_image_name, pull="always")

    image_cli_mock._pull_if_necessary.assert_not_called()
    image_cli_mock.pull.assert_called_once_with(test_image_name)
    run_mock.assert_called_once_with(
        [*docker.client_config.docker_cmd, "create", test_image_name], env={}
    )


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_create_never_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.create(test_image_name, pull="never")

    image_cli_mock._pull_if_necessary.assert_not_called()
    image_cli_mock.pull.assert_not_called()
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "create",
            "--pull",
            "never",
            test_image_name,
        ],
        env={},
    )


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_run_default_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.run(test_image_name)

    image_cli_mock._pull_if_necessary.assert_called_once_with(test_image_name)
    image_cli_mock.pull.assert_not_called()
    run_mock.assert_called_once_with(
        [*docker.client_config.docker_cmd, "container", "run", test_image_name],
        tty=False,
        capture_stderr=False,
        pass_fds=(),
        timeout=None,
        env={},
        workload_status=True,
    )


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_run_missing_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.run(test_image_name, pull="missing")

    image_cli_mock._pull_if_necessary.assert_called_once_with(test_image_name)
    image_cli_mock.pull.assert_not_called()
    run_mock.assert_called_once_with(
        [*docker.client_config.docker_cmd, "container", "run", test_image_name],
        tty=False,
        capture_stderr=False,
        pass_fds=(),
        timeout=None,
        env={},
        workload_status=True,
    )


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_run_always_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.run(test_image_name, pull="always")

    image_cli_mock._pull_if_necessary.assert_not_called()
    image_cli_mock.pull.assert_called_once_with(test_image_name)
    run_mock.assert_called_once_with(
        [*docker.client_config.docker_cmd, "container", "run", test_image_name],
        tty=False,
        capture_stderr=False,
        pass_fds=(),
        timeout=None,
        env={},
        workload_status=True,
    )


@patch("pywhales.components.container.cli_wrapper.run")
@patch("pywhales.components.container.cli_wrapper.Container")
@patch("pywhales.components.image.cli_wrapper.ImageCLI")
def test_run_never_pull(image_mock: Mock, _: Mock, run_mock: Mock) -> None:
    image_cli_mock = Mock()
    image_mock.return_value = image_cli_mock

    test_image_name = "test_dummy_image"

    docker.run(test_image_name, pull="never")

    image_cli_mock._pull_if_necessary.assert_not_called()
    image_cli_mock.pull.assert_not_called()
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "container",
            "run",
            "--pull",
            "never",
            test_image_name,
        ],
        tty=False,
        capture_stderr=False,
        pass_fds=(),
        timeout=None,
        env={},
        workload_status=True,
    )
