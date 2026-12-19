from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest

from pywhales import DockerClient, Node, Service, Stack, observation
from pywhales.client_config import ClientConfig
from pywhales.components.task.cli_wrapper import Task
from pywhales.exceptions import DockerException
from pywhales.telemetry import RefusalRecord, TelemetryRecord
from tests.pywhales.components.argv_fakes import Rule, calls
from tests.pywhales.components.hydration_fakes import identity_of
from tests.pywhales.components.observed_fakes import (
    argv_bytes,
    inspected,
    listing,
    observed_client,
    policy_of,
    snapshots,
    spans,
    window_rules,
)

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
