import json
import traceback
from collections.abc import Iterator
from subprocess import CompletedProcess
from types import TracebackType
from unittest.mock import patch

import pytest

import pywhales
from pywhales import DockerClient
from pywhales.exceptions import (
    DockerException,
    NoSuchContainer,
    NoSuchImage,
    NoSuchNetwork,
    NoSuchVolume,
)


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
def test_batch_inspect_cache_reload_and_expiration(component: str) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    api = {
        "container": client.container,
        "image": client.image,
        "network": client.network,
        "volume": client.volume,
    }[component]
    snapshot = {"Id": "identity", "Name": "named", "RepoTags": ["named:latest"]}
    with (
        patch(
            "subprocess.run",
            return_value=CompletedProcess([], 0, json.dumps([snapshot]).encode(), b""),
        ) as command,
        patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 3600),
    ):
        resource = api.inspect(["named"])[0]
        initial = resource._get_inspect_result()
        assert command.call_count == 1
        resource.reload()
        refreshed = resource._get_inspect_result()
        assert refreshed is not initial
        assert command.call_count == 2
        resource._refreshed_at = None
        assert resource._get_inspect_result() is not refreshed
        assert command.call_count == 3
        assert command.call_args.args[0] == [
            "docker-test",
            component,
            "inspect",
            "named" if component == "volume" else "identity",
        ]


def test_batch_inspect_container_aliases_and_reload() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    snapshot = {"Id": "a" * 64, "Name": "/named", "Path": "before"}
    existing = pywhales.Container(client.client_config, "a" * 64, is_immutable_id=True)

    def references() -> Iterator[str | pywhales.Container]:
        yield "named"
        yield existing
        yield "a" * 12

    with (
        patch(
            "subprocess.run",
            return_value=CompletedProcess(
                [], 0, json.dumps([snapshot] * 3).encode(), b""
            ),
        ) as command,
        patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 3600),
    ):
        resources = client.container.inspect(references())
        assert [resource.id for resource in resources] == ["a" * 64] * 3
        assert [resource.name for resource in resources] == ["named"] * 3
        assert resources[0].path == "before"
        assert command.call_count == 1
        snapshot["Path"] = "after"
        command.return_value = CompletedProcess(
            [], 0, json.dumps([snapshot]).encode(), b""
        )
        resources[0].reload()
        assert resources[0].path == "after"
        resources[0]._refreshed_at = None
        assert resources[0].path == "after"
        assert command.call_count == 3
        assert command.call_args.args[0][-1] == "a" * 64


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
@pytest.mark.parametrize("body_outcome", ["success", "error", "interrupt"])
@pytest.mark.parametrize(
    "cleanup_outcome", ["success", "missing", "error", "wrong-missing", "interrupt"]
)
def test_resource_cleanup_exception_matrix(
    component: str, body_outcome: str, cleanup_outcome: str
) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    resource_type = {
        "container": pywhales.Container,
        "image": pywhales.Image,
        "network": pywhales.Network,
        "volume": pywhales.Volume,
    }[component]
    missing_type = {
        "container": NoSuchContainer,
        "image": NoSuchImage,
        "network": NoSuchNetwork,
        "volume": NoSuchVolume,
    }[component]
    resource = resource_type(client.client_config, "resource", is_immutable_id=True)
    body_error = {
        "success": None,
        "error": ValueError("body"),
        "interrupt": KeyboardInterrupt("body"),
    }[body_outcome]
    cleanup_error = {
        "success": None,
        "missing": missing_type(["docker-test", component, "rm", "resource"], 1),
        "error": DockerException(["docker-test", component, "rm", "resource"], 17),
        "wrong-missing": (NoSuchVolume if component != "volume" else NoSuchImage)(
            ["docker-test", component, "rm", "resource"], 1
        ),
        "interrupt": KeyboardInterrupt("cleanup"),
    }[cleanup_outcome]
    body_tb: TracebackType | None = None
    cleanup_tb: TracebackType | None = None

    def command_response(
        command: list[str], **kwargs: object
    ) -> CompletedProcess[bytes]:
        nonlocal cleanup_tb
        if command[2] == "inspect":
            return CompletedProcess(
                command,
                0,
                b'[{"Id":"resource","HostConfig":{"AutoRemove":false},"State":{"Running":false}}]',
                b"",
            )
        if cleanup_error is not None:
            try:
                raise cleanup_error
            except BaseException as failure:
                cleanup_tb = failure.__traceback__
                raise
        return CompletedProcess(command, 0, b"", b"")

    def use_resource() -> None:
        nonlocal body_tb
        with resource:
            if body_error is not None:
                try:
                    raise body_error
                except BaseException as failure:
                    body_tb = failure.__traceback__
                    raise

    with (
        patch("subprocess.run", side_effect=command_response) as command,
        patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 3600),
    ):
        effective_cleanup = None if cleanup_outcome == "missing" else cleanup_error
        if body_error is None and effective_cleanup is None:
            use_resource()
        else:
            with pytest.raises(BaseException) as raised:
                use_resource()
            if body_error is not None and effective_cleanup is not None:
                assert isinstance(raised.value, BaseExceptionGroup)
                assert raised.value.exceptions == (body_error, effective_cleanup)
                assert body_error.__traceback__ is body_tb
            else:
                assert raised.value is (
                    body_error if body_error is not None else effective_cleanup
                )
            if effective_cleanup is not None:
                assert cleanup_tb is not None
                assert any(
                    frame is cleanup_tb.tb_frame
                    for frame, _ in traceback.walk_tb(effective_cleanup.__traceback__)
                )
        remove_command = command.call_args.args[0]
        operation = "rm" if component in {"container", "image"} else "remove"
        assert remove_command[:3] == ["docker-test", component, operation]
        assert remove_command[-1] == "resource"
