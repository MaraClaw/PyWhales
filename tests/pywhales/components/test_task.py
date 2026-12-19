import json
from pathlib import Path
from subprocess import CompletedProcess
from typing import assert_type
from unittest.mock import patch

import pytest

from pywhales import DockerClient, docker
from pywhales.client_config import ClientConfig, ParsingError
from pywhales.components.task.cli_wrapper import Task, TaskCLI
from pywhales.components.task.models import TaskInspectResult
from pywhales.exceptions import DockerException
from pywhales.test_utils import get_all_jsons
from tests.pywhales.components.repr_fakes import assert_handle_reprs


def test_task_repr_uses_only_held_snapshot() -> None:
    identity = "0123456789abcdefghijklmno"
    config = ClientConfig(_client_call_with_path=["docker-test"])
    handle = Task(config, identity, is_immutable_id=True)
    snapshot = TaskInspectResult(id=identity, name="service.1")
    assert_handle_reprs(
        handle,
        snapshot,
        lazy="pywhales.Task(id='0123456789ab', name=<not loaded>)",
        loaded="pywhales.Task(id='0123456789ab', name=service.1)",
        partial="pywhales.Task(id='None', name=<not loaded>)",
    )


@pytest.mark.parametrize("json_file", get_all_jsons("tasks"))
def test_load_json(json_file: Path) -> None:
    json_as_txt = json_file.read_text()
    TaskInspectResult(**json.loads(json_as_txt))


@pytest.mark.usefixtures("swarm_mode")
def test_list_tasks() -> None:
    service = docker.service.create("busybox", ["sleep", "infinity"])

    # Todo: use a context manager
    tasks = docker.task.list()
    repr(tasks)
    assert len(tasks) >= 1
    assert tasks[0].desired_state == "running"
    assert tasks[0].service_id == service.id
    docker.service.remove(service)


def _check_inspect_types(api: TaskCLI) -> None:
    assert_type(api.inspect("task"), Task)
    assert_type(api.inspect(["task"]), list[Task])


def test_batch_inspect_preserves_task_aliases_positionally() -> None:
    client = DockerClient(host="inventory-host")
    client.client_config._client_call_with_path = ["docker-test"]
    references = ["service.1", "service.2", "service.1"]
    payload = [{"ID": identity} for identity in ["a" * 25, "b" * 25, "a" * 25]]
    with patch(
        "subprocess.run",
        return_value=CompletedProcess([], 0, json.dumps(payload).encode(), b""),
    ) as command:
        resources = client.task.inspect(references)
    assert isinstance(resources, list)
    assert [resource.id for resource in resources] == ["a" * 25, "b" * 25, "a" * 25]
    assert resources[0] is not resources[2]
    assert all(resource._inspect_result is not None for resource in resources)
    assert all(resource.client_config is client.client_config for resource in resources)
    command.assert_called_once()
    assert command.call_args.args[0] == [
        "docker-test",
        "--host",
        "inventory-host",
        "inspect",
        "--type",
        "task",
        *references,
    ]


@pytest.mark.parametrize(
    "payload",
    [
        "{}",
        "null",
        "[1, 2]",
        "[]",
        '[{"ID": "one"}]',
        '[{"ID": "one"}, {"ID": "one"}, {"ID": "one"}]',
        '[{"ID": "one"}, {"ID": 2}]',
        '[{"ID": "one"}, {"ID": ""}]',
        '[{"ID": "one"}, {}]',
        '[{"ID": "one"}, {"ID": "two"}]',
        '[{"ID": "one"}, {"ID": "one", "Slot": 2}]',
    ],
)
def test_batch_inspect_validates_all_tasks_before_hydration(payload: str) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    with (
        patch(
            "subprocess.run",
            return_value=CompletedProcess([], 0, payload.encode(), b""),
        ) as command,
        patch.object(Task, "_set_inspect_result") as hydrate,
        pytest.raises(ParsingError),
    ):
        client.task.inspect(["alias", "alias"])
    command.assert_called_once()
    hydrate.assert_not_called()


def test_batch_inspect_rejects_task_full_id_mismatch_before_hydration() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    payload = json.dumps([{"ID": "a" * 25}, {"ID": "c" * 25}]).encode()
    with (
        patch("subprocess.run", return_value=CompletedProcess([], 0, payload, b"")),
        patch.object(Task, "_set_inspect_result") as hydrate,
        pytest.raises(ParsingError),
    ):
        client.task.inspect(["a" * 25, "b" * 25])
    hydrate.assert_not_called()


def test_batch_inspect_empty_tasks_avoids_lookup() -> None:
    with patch("shutil.which") as lookup, patch("subprocess.run") as command:
        assert DockerClient().task.inspect([]) == []
    lookup.assert_not_called()
    command.assert_not_called()


_TASK_ID = "a" * 25


def _task_client() -> DockerClient:
    client = DockerClient(host="inventory-host")
    client.client_config._client_call_with_path = ["docker-test"]
    return client


def _typed_inspect(reference: str) -> list[str]:
    return [
        "docker-test",
        "--host",
        "inventory-host",
        "inspect",
        "--type",
        "task",
        reference,
    ]


def _task_response(task_id: str) -> CompletedProcess[bytes]:
    payload = json.dumps([{"ID": task_id, "Slot": 3}]).encode()
    return CompletedProcess([], 0, payload, b"")


def test_lazy_task_inspection_is_restricted_to_swarm_tasks() -> None:
    client = _task_client()
    with patch("subprocess.run", return_value=_task_response(_TASK_ID)) as command:
        task = Task(client.client_config, _TASK_ID, is_immutable_id=True)
        command.assert_not_called()
        assert task.slot == 3
        task.reload()
    assert [call.args[0] for call in command.call_args_list] == [
        _typed_inspect(_TASK_ID)
    ] * 2


def test_scalar_task_inspect_resolves_the_reference_as_a_swarm_task() -> None:
    client = _task_client()
    with patch("subprocess.run", return_value=_task_response(_TASK_ID)) as command:
        task = client.task.inspect("service.1")
    assert task.id == _TASK_ID
    command.assert_called_once()
    assert command.call_args.args[0] == _typed_inspect("service.1")


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (_task_response("b" * 25), ParsingError),
        (CompletedProcess([], 1, b"", b"daemon unavailable"), DockerException),
    ],
    ids=["other-task", "cli-failure"],
)
def test_failed_task_reload_keeps_the_last_snapshot(
    failure: CompletedProcess[bytes], expected: type[Exception]
) -> None:
    client = _task_client()
    task = Task(client.client_config, _TASK_ID, is_immutable_id=True)
    with patch(
        "subprocess.run", side_effect=[_task_response(_TASK_ID), failure]
    ) as command:
        assert task.slot == 3
        held, refreshed_at = task._held_inspect_result(), task._refreshed_at
        with pytest.raises(expected):
            task.reload()
    assert task._held_inspect_result() is held
    assert task._refreshed_at == refreshed_at
    assert [call.args[0] for call in command.call_args_list] == [
        _typed_inspect(_TASK_ID)
    ] * 2
