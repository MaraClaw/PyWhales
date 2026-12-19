import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from pytest_mock import MockerFixture

from pywhales import DockerClient
from pywhales.components.service import cli_wrapper as service_cli
from pywhales.components.service.models import ServiceInspectResult
from pywhales.test_utils import get_all_jsons, random_name
from pywhales.utils import stream_stdout_and_stderr
from tests.pywhales.components.log_cap_fakes import (
    LOG_CAP_CASES,
    STREAM_CASE,
    LogCapCase,
    assert_capped_logs,
    capped_logs_client,
)


def test_eager_service_logs_release_process_when_decoding_fails() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    with stream_stdout_and_stderr(
        [sys.executable, "-c", "import os; os.write(1, b'\\xff\\n'); input()"],
        pipe_stdin=True,
    ) as stream:
        with (
            patch.object(client.service, "inspect"),
            patch(
                "pywhales.components.service.cli_wrapper.stream_stdout_and_stderr",
                return_value=stream,
            ),
            pytest.raises(UnicodeDecodeError),
        ):
            client.service.logs("named")
        assert stream._process.poll() is not None
        assert all(not thread.is_alive() for thread in stream._threads)
        assert all(
            pipe.closed
            for pipe in (stream.stdin, stream._process.stdout, stream._process.stderr)
            if pipe is not None
        )


def test_streaming_service_logs_transfer_process_ownership() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    with stream_stdout_and_stderr(
        [sys.executable, "-c", "print('ready', flush=True); input()"], pipe_stdin=True
    ) as stream:
        with (
            patch.object(client.service, "inspect"),
            patch(
                "pywhales.components.service.cli_wrapper.stream_stdout_and_stderr",
                return_value=stream,
            ),
        ):
            result = client.service.logs("named", stream=True, follow=True)
        assert result is stream
        assert next(stream) == ("stdout", b"ready\n")
        assert stream._process.poll() is None


def test_eager_service_logs_preserve_text_result() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    with (
        stream_stdout_and_stderr(
            [sys.executable, "-c", "print('hello'); print('world')"]
        ) as stream,
        patch.object(client.service, "inspect"),
        patch(
            "pywhales.components.service.cli_wrapper.stream_stdout_and_stderr",
            return_value=stream,
        ),
    ):
        assert client.service.logs("named") == "hello\nworld\n"
        assert stream._process.poll() == 0


@pytest.mark.parametrize("case", LOG_CAP_CASES, ids=lambda case: case.name)
def test_eager_service_logs_honor_the_client_output_cap(
    case: LogCapCase, tmp_path: Path, mocker: MockerFixture
) -> None:
    client = capped_logs_client(case, tmp_path)
    mocker.patch.object(client.service, "inspect")
    start = mocker.spy(service_cli, "stream_stdout_and_stderr")

    assert_capped_logs(
        case, start, lambda: client.service.logs("named", follow=case.follow)
    )


def test_streaming_service_logs_ignore_the_client_output_cap(
    tmp_path: Path, mocker: MockerFixture
) -> None:
    client = capped_logs_client(STREAM_CASE, tmp_path)
    mocker.patch.object(client.service, "inspect")

    with client.service.logs("named", stream=True) as output:
        assert list(output) == [("stdout", b"abcdefghij\n")]


@pytest.mark.parametrize("json_file", get_all_jsons("services"))
def test_load_json(json_file: Path) -> None:
    json_as_txt = json_file.read_text()
    ServiceInspectResult(**json.loads(json_as_txt))


@pytest.mark.usefixtures("swarm_mode")
def test_tasks(docker_client: DockerClient) -> None:
    service = docker_client.service.create("busybox", ["sleep", "infinity"])

    tasks = service.ps()
    assert len(tasks) > 0
    assert tasks[0].desired_state == "running"
    docker_client.service.remove(service)


@pytest.mark.usefixtures("swarm_mode")
def test_get_logs(docker_client: DockerClient) -> None:
    with docker_client.service.create(
        "busybox", ["sh", "-c", "echo dodo && sleep infinity"]
    ) as my_service:
        assert my_service.ps()[0].desired_state == "running"
        assert docker_client.service.logs(my_service).split("|")[-1].strip() == "dodo"


@pytest.mark.usefixtures("swarm_mode")
def test_get_list_of_services(docker_client: DockerClient) -> None:
    with docker_client.service.create(
        "busybox", ["sh", "-c", "echo dodo && sleep infinity"]
    ) as my_service:
        list_of_services = docker_client.service.list()
        assert [my_service] == list_of_services


@pytest.mark.usefixtures("swarm_mode")
def test_list_filters(docker_client: DockerClient) -> None:
    random_label_value = random_name()
    with (
        docker_client.service.create(
            "busybox",
            ["sleep", "infinity"],
            labels={"dodo": random_label_value},
        ) as my_service,
        docker_client.service.create(
            "busybox",
            ["sleep", "infinity"],
            labels={"dodo": "something"},
        ),
    ):
        expected_services = docker_client.service.list(
            filters=[("label", f"dodo={random_label_value}")]
        )
        assert expected_services == [my_service]
        no_expected_services = docker_client.service.list(
            filters=[("label", f"dodo={random_name()}")]
        )
        assert len(no_expected_services) == 0


@pytest.mark.usefixtures("swarm_mode")
def test_get_list_of_services_no_services(docker_client: DockerClient) -> None:
    assert docker_client.service.list() == []


@pytest.mark.usefixtures("swarm_mode")
def test_remove_empty_services_list(docker_client: DockerClient) -> None:
    with docker_client.service.create(
        "busybox", ["sh", "-c", "echo dodo && sleep infinity"]
    ) as my_service:
        assert my_service in docker_client.service.list()
        set_services = set(docker_client.service.list())
        docker_client.service.remove([])
        assert set(docker_client.service.list()) == set_services
