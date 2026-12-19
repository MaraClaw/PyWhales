import json
from collections.abc import Callable, Sequence
from pathlib import Path
from subprocess import CompletedProcess
from typing import assert_type
from unittest.mock import patch

import pytest

from pywhales import DockerClient, Node, Service, Stack, docker, observation
from pywhales.client_config import ClientConfig, ParsingError
from pywhales.components.task.cli_wrapper import Task, TaskCLI
from pywhales.components.task.models import TaskInspectResult
from pywhales.exceptions import DockerException
from pywhales.telemetry import RefusalRecord, TelemetryRecord
from pywhales.test_utils import get_all_jsons
from tests.pywhales.components.argv_fakes import Rule, calls
from tests.pywhales.components.hydration_fakes import (
    INSPECT_FAILURES,
    FakeCli,
    fake_daemon,
    identity_of,
)
from tests.pywhales.components.repr_fakes import assert_handle_reprs
from tests.pywhales.components.test_container import (
    argv_bytes,
    inspected,
    listing,
    observed_client,
    policy_of,
    snapshots,
    spans,
    window_rules,
)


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
    # we could do more checks here if needed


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


def test_list_without_services_makes_no_service_ps_call() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    with patch(
        "subprocess.run", return_value=CompletedProcess([], 0, b"", b"")
    ) as command:
        assert client.task.list() == []
    command.assert_called_once()
    assert command.call_args.args[0] == ["docker-test", "service", "list", "--quiet"]


def test_list_passes_listed_services_to_one_service_ps() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    responses = [b"full\n", b"full-id\n", b"task-id\n"]
    with patch(
        "subprocess.run",
        side_effect=[CompletedProcess([], 0, out, b"") for out in responses],
    ) as command:
        tasks = client.task.list()
    assert [task.id for task in tasks] == ["task-id"]
    assert [call.args[0] for call in command.call_args_list] == [
        ["docker-test", "service", "list", "--quiet"],
        ["docker-test", "service", "inspect", "full", "--format", "{{.ID}}"],
        ["docker-test", "service", "ps", "--quiet", "--no-trunc", "full-id"],
    ]


def test_hydrated_task_list_batches_across_services() -> None:
    services = [identity_of("service", index) for index in range(2)]
    ids = [identity_of("task", index) for index in range(5)]
    service_cli = FakeCli("service", services)
    task_cli = FakeCli("task", ids)
    task_cli.reorder = True
    owners = [services[0], *([services[1]] * 4)]
    for identity, owner in zip(ids, owners, strict=True):
        task_cli.present[identity]["ServiceID"] = owner

    def run_fake(argv: Sequence[str], **kwargs: object) -> CompletedProcess[bytes]:
        fake = (
            service_cli
            if argv[1:3] in (["service", "list"], ["service", "inspect"])
            else task_cli
        )
        return fake(argv, **kwargs)

    with (
        fake_daemon(task_cli, chunk_size=2) as client,
        patch("subprocess.run", side_effect=run_fake) as command,
    ):
        tasks = client.task.list(hydrate=True)
        assert [task.id for task in tasks] == ids
        assert [task.service_id for task in tasks] == owners
        assert command.call_count == 6

    assert service_cli.resolves() == [[identity[:12] for identity in services]]
    assert task_cli.lists() == [
        ["docker-test", "service", "ps", "--quiet", "--no-trunc", *services]
    ]
    assert task_cli.inspects() == [ids[:2], ids[2:4], ids[4:]]


def test_vanished_tasks_only_reprobe_the_affected_chunk() -> None:
    ids = [identity_of("task", index) for index in range(6)]
    cli = FakeCli("task", ids)
    cli.vanish_on_list = {ids[1], ids[2]}
    with fake_daemon(cli, chunk_size=3) as client:
        tasks = client.service.ps("api", hydrate=True)
        assert [task.id for task in tasks] == [ids[0], *ids[3:]]
        assert [task.name for task in tasks] == [
            "task-0000",
            "task-0003",
            "task-0004",
            "task-0005",
        ]

    assert cli.inspects() == [ids[:3], ids[:1], ids[1:3], ids[1:2], ids[2:3], ids[3:]]


@pytest.mark.parametrize(
    "failure", [*INSPECT_FAILURES, "unrequested", "mixed", "blank-line", "empty"]
)
def test_task_hydration_propagates_failures_without_bisection(failure: str) -> None:
    ids = [identity_of("task", index) for index in range(2)]
    cli = FakeCli("task", ids)
    missing = f"Error response from daemon: task {ids[0]} not found\n".encode()
    stderr = {
        "unrequested": b"Error response from daemon: task unrequested not found\n",
        "mixed": missing + b"permission denied\n",
        "blank-line": missing + b"\n",
        "empty": b"",
    }
    expected = INSPECT_FAILURES.get(failure, DockerException)
    with (
        fake_daemon(cli) as client,
        patch(
            "subprocess.run",
            side_effect=cli.failing({"inspect"}, stderr.get(failure, failure)),
        ),
        pytest.raises(expected) as caught,
    ):
        client.service.ps("api", hydrate=True)
    assert type(caught.value) is expected
    assert cli.inspects() == [ids]


TASK_INSPECT = ("inspect", "--type", "task")

_TASK_LISTINGS: dict[str, tuple[str, Callable[[DockerClient], list[Task]]]] = {
    "service": ("service", lambda client: client.service.ps("api", hydrate=True)),
    "service-handle": (
        "service",
        lambda client: Service(client.client_config, "api", is_immutable_id=True).ps(
            hydrate=True
        ),
    ),
    "node": ("node", lambda client: client.node.ps("n1", hydrate=True)),
    "node-handle": (
        "node",
        lambda client: Node(client.client_config, "n1", is_immutable_id=True).ps(
            hydrate=True
        ),
    ),
    "stack": ("stack", lambda client: client.stack.ps("web", hydrate=True)),
    "stack-handle": (
        "stack",
        lambda client: Stack(client.client_config, "web").ps(hydrate=True),
    ),
}


def _task_ids(count: int) -> list[str]:
    return [identity_of("task", index) for index in range(count)]


@pytest.mark.parametrize("producer", list(_TASK_LISTINGS))
@pytest.mark.parametrize(
    ("shortfall", "sizes"),
    [(0, (2, 1)), (1, (1, 1, 1))],
    ids=["exact-fit", "one-byte-short"],
)
def test_observed_task_producers_size_batches_by_the_typed_inspect_argv(
    tmp_path: Path, producer: str, shortfall: int, sizes: tuple[int, ...]
) -> None:
    group, list_tasks = _TASK_LISTINGS[producer]
    ids = _task_ids(3)
    rules = [
        listing((group, "ps"), ids),
        *window_rules(TASK_INSPECT, ids, [(0, 3), *spans(*sizes)], snapshots("task")),
    ]
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(tmp_path, rules, telemetry.append)
    limit = argv_bytes(client, TASK_INSPECT, ids[:2]) - shortfall
    with observation(policy_of(argv=limit)):
        tasks = list_tasks(client)
    assert [task.id for task in tasks] == ids
    assert all(task._pinned for task in tasks)
    assert inspected(log, TASK_INSPECT) == [ids[a:b] for a, b in spans(*sizes)]
    assert not any(isinstance(record, RefusalRecord) for record in telemetry)


def test_observed_task_list_sizes_the_typed_inspects_after_the_service_launches(
    tmp_path: Path,
) -> None:
    service = identity_of("service", 0)
    reference = service[:12]
    ids = _task_ids(3)
    rules = [
        listing(("service", "list"), [reference]),
        Rule(
            match=("service", "inspect", reference, "--format", "{{.ID}}"),
            stdout=f"{service}\n",
        ),
        listing(("service", "ps"), ids),
        *window_rules(TASK_INSPECT, ids, [(0, 3), *spans(2, 1)], snapshots("task")),
    ]
    client, log = observed_client(tmp_path, rules)
    limit = argv_bytes(client, TASK_INSPECT, ids[:2])
    with observation(policy_of(argv=limit)):
        tasks = client.task.list(hydrate=True)
    assert [task.id for task in tasks] == ids
    assert calls(log) == [
        ["service", "list", "--quiet"],
        ["service", "inspect", reference, "--format", "{{.ID}}"],
        ["service", "ps", "--quiet", "--no-trunc", service],
        [*TASK_INSPECT, *ids[:2]],
        [*TASK_INSPECT, *ids[2:]],
    ]


def test_observed_task_hydration_reprobes_only_the_affected_chunk(
    tmp_path: Path,
) -> None:
    ids = _task_ids(6)
    gone = {ids[1]: f"Error response from daemon: task {ids[1]} not found"}
    chosen = [(0, 3), (3, 6), (0, 1), (1, 3), (1, 2), (2, 3)]
    rules = [
        listing(("service", "ps"), ids),
        *window_rules(TASK_INSPECT, ids, [(0, 6), *chosen], snapshots("task", gone)),
    ]
    client, log = observed_client(tmp_path, rules)
    with observation(policy_of(references=3)):
        tasks = client.service.ps("api", hydrate=True)
    assert [task.id for task in tasks] == [ids[0], *ids[2:]]
    assert inspected(log, TASK_INSPECT) == [
        ids[:3],
        ids[:1],
        ids[1:3],
        ids[1:2],
        ids[2:3],
        ids[3:],
    ]


def test_observed_task_hydration_does_not_reprobe_other_failures(
    tmp_path: Path,
) -> None:
    ids = _task_ids(4)
    gone = {ids[0]: "Error response from daemon: permission denied"}
    rules = [
        listing(("service", "ps"), ids),
        *window_rules(
            TASK_INSPECT,
            ids,
            [(0, 4), *spans(2, 2)],
            snapshots("task", gone),
        ),
    ]
    client, log = observed_client(tmp_path, rules)
    with (
        observation(policy_of(references=2)),
        pytest.raises(DockerException) as caught,
    ):
        client.service.ps("api", hydrate=True)
    assert type(caught.value) is DockerException
    assert inspected(log, TASK_INSPECT) == [ids[:2]]


type _Call = Callable[[DockerClient], object]

_REJECTED: list[tuple[str, _Call]] = [
    ("inspect", lambda c: c.task.inspect("--bad")),
    ("inspect-list", lambda c: c.task.inspect(["abcde" * 5, "--bad"])),
    ("logs", lambda c: c.task.logs("--bad")),
]


@pytest.mark.parametrize(
    "call", [call for _, call in _REJECTED], ids=[name for name, _ in _REJECTED]
)
def test_flag_like_operands_are_rejected_before_lookup(call: _Call) -> None:
    client = DockerClient()
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        patch.object(
            ClientConfig,
            "get_client_call_with_path",
            side_effect=AssertionError("command lookup"),
        ),
        patch(
            "pywhales.components.task.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        pytest.raises(ValueError) as rejected,
    ):
        call(client)

    assert "--bad" not in str(rejected.value)
    assert "--bad" not in repr(rejected.value.args)
