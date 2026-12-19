import json
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

import pywhales
from pywhales import DockerClient
from pywhales.client_config import ParsingError
from pywhales.exceptions import DockerException


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
def test_batch_inspect_hydrates_in_request_order(component: str) -> None:
    client = DockerClient(host="test-host")
    client.client_config._client_call_with_path = ["docker-test"]
    api = {
        "container": client.container,
        "image": client.image,
        "network": client.network,
        "volume": client.volume,
    }[component]
    references = ["second", "first", "second"]
    snapshots = [{"Id": name, "Name": name} for name in references]
    response = CompletedProcess([], 0, json.dumps(snapshots).encode(), b"")
    with (
        patch("subprocess.run", return_value=response) as command,
        patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 3600),
    ):
        resources = api.inspect(iter(references))
        assert [str(resource) for resource in resources] == references
        assert all(
            resource.client_config is client.client_config for resource in resources
        )
        assert all(
            resource._get_inspect_result() is resource._inspect_result
            for resource in resources
        )
        assert resources[0] is not resources[2]
        command.assert_called_once()
        assert command.call_args.args[0] == [
            "docker-test",
            "--host",
            "test-host",
            component,
            "inspect",
            *references,
        ]


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
def test_batch_inspect_empty_avoids_executable_lookup(component: str) -> None:
    client = DockerClient(client_call=["not-installed"])
    api = {
        "container": client.container,
        "image": client.image,
        "network": client.network,
        "volume": client.volume,
    }[component]
    with patch("shutil.which", side_effect=AssertionError("executable lookup")):
        assert api.inspect(iter(())) == []


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
@pytest.mark.parametrize(
    "payload",
    [
        "invalid json",
        "{}",
        "[]",
        "[{}, {}]",
        "[null, null]",
        '[{"Id":"first","Name":"first"}]',
        '[{"Id":"first","Name":"first"},{"Id":"second","Name":"second"},{}]',
        '[{"Id":"wrong","Name":"wrong"},{"Id":"second","Name":"second"}]',
        '[{"Id":"second","Name":"second"},{"Id":"first","Name":"first"}]',
        '[{"Id":"","Name":""},{"Id":"second","Name":"second"}]',
        '[{"Id":"first","Name":"first","Created":"invalid"},{"Id":"second","Name":"second"}]',
    ],
    ids=[
        "json",
        "shape",
        "empty",
        "identity",
        "item-shape",
        "short",
        "long",
        "mismatch",
        "reordered",
        "empty-identity",
        "model",
    ],
)
def test_batch_inspect_rejects_invalid_success(component: str, payload: str) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    api = {
        "container": client.container,
        "image": client.image,
        "network": client.network,
        "volume": client.volume,
    }[component]
    if component == "volume":
        payload = payload.replace('"Created"', '"CreatedAt"')
    with (
        patch(
            "subprocess.run",
            return_value=CompletedProcess([], 0, payload.encode(), b""),
        ),
        pytest.raises(ParsingError),
    ):
        api.inspect(["first", "second"])


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
def test_batch_inspect_preserves_partial_command_failure(component: str) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    api = {
        "container": client.container,
        "image": client.image,
        "network": client.network,
        "volume": client.volume,
    }[component]
    output = b'[{"Id":"first","Name":"first"}]'
    with (
        patch(
            "subprocess.run",
            return_value=CompletedProcess([], 17, output, b"permission denied"),
        ),
        pytest.raises(DockerException) as failure,
    ):
        api.inspect(["first", "second"])
    assert failure.value.return_code == 17
    assert failure.value.stdout == output.decode()
    assert failure.value.stderr == "permission denied"
    assert failure.value.docker_command == [
        "docker-test",
        component,
        "inspect",
        "first",
        "second",
    ]


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
def test_batch_inspect_preserves_scalar_and_lazy_list_contracts(component: str) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    api = {
        "container": client.container,
        "image": client.image,
        "network": client.network,
        "volume": client.volume,
    }[component]
    resource_type = {
        "container": pywhales.Container,
        "image": pywhales.Image,
        "network": pywhales.Network,
        "volume": pywhales.Volume,
    }[component]
    snapshot = b'[{"Id":"identity","Name":"named"}]'
    with patch(
        "subprocess.run", return_value=CompletedProcess([], 0, snapshot, b"")
    ) as command:
        resource = api.inspect("named")
        assert isinstance(resource, resource_type)
        assert str(resource) == ("named" if component == "volume" else "identity")
        assert resource.client_config is client.client_config
        assert resource._inspect_result is not None
        assert command.call_count == 1
        command.return_value = CompletedProcess([], 0, b"identity", b"")
        listed = api.list()
        assert len(listed) == 1
        assert str(listed[0]) == "identity"
        assert listed[0]._inspect_result is None
        assert command.call_count == 2


@pytest.mark.parametrize("component", ["container", "image", "network", "volume"])
def test_batch_inspect_rejects_inconsistent_repeated_references(component: str) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    api = {
        "container": client.container,
        "image": client.image,
        "network": client.network,
        "volume": client.volume,
    }[component]
    snapshots = [
        {"Id": "a" * 64, "Name": "named", "RepoTags": ["named:latest"]},
        {
            "Id": "b" * 64,
            "Name": "other" if component == "volume" else "named",
            "RepoTags": ["named:latest"],
        },
    ]
    with (
        patch(
            "subprocess.run",
            return_value=CompletedProcess([], 0, json.dumps(snapshots).encode(), b""),
        ),
        pytest.raises(ParsingError),
    ):
        api.inspect(["named", "named"])
