import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    Failure,
    NodeTarget,
    Outcome,
    StackTarget,
    Success,
    capture_nodes,
    wait,
)
from pywhales.inventory import InspectionPolicy
from pywhales.telemetry import LaunchRecord, RefusalRecord, TelemetryRecord
from tests.pywhales.convergence_fakes import calls_of, capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_swarm_fakes import (
    NODE,
    SERVICE,
    batched,
    launches,
    many_services,
    node,
    stack_of,
    store_nodes,
)


def long_nodes(count: int) -> list[str]:
    return [f"node-{index}-{'n' * 40}" for index in range(count)]


def observed_client(path: Path, records: list[TelemetryRecord]) -> DockerClient:
    return DockerClient(
        client_call=[sys.executable, str(path / "docker.py")],
        telemetry_observer=records.append,
    )


def node_argv(client: DockerClient, names: Sequence[str]) -> int:
    from pywhales._launch_limits import argv_size

    docker = [str(argument) for argument in client.client_config.docker_cmd]
    return argv_size([*docker, *NODE, *names])


@pytest.mark.parametrize(
    "size,fit,expected",
    [
        pytest.param(4, 3, [(0, 3), (3, 6)], id="argv-bytes"),
        pytest.param(2, 6, [(0, 2), (2, 4), (4, 6)], id="max-references"),
    ],
)
def test_node_chunks_split_to_fit_argv_bytes_without_single_probes(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    size: int,
    fit: int,
    expected: list[tuple[int, int]],
) -> None:
    names = long_nodes(6)
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    records: list[TelemetryRecord] = []
    client = observed_client(tmp_path, records)
    tight = batched(policy, size, max_argv_bytes=node_argv(client, names[:fit]))
    target = capture_nodes(client, tuple(names), policy=tight, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    chunks = [[*NODE, *names[start:stop]] for start, stop in expected]
    assert launches(tmp_path, NODE) == calls_of(tmp_path) == chunks * 3
    assert not any(isinstance(record, RefusalRecord) for record in records)
    launched = [record for record in records if isinstance(record, LaunchRecord)]
    assert len(launched) == len(chunks) * 3


def test_node_too_long_to_launch_alone_is_refused_as_its_single_probe(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    from pywhales.exceptions import ObservationLimitError

    names = ["node-a", "node-b", f"node-{'n' * 200}", "node-d"]
    store_nodes(tmp_path, {name: [[node(name)]] for name in names})
    records: list[TelemetryRecord] = []
    client = observed_client(tmp_path, records)
    limit = node_argv(client, names[2:3]) - 1
    assert node_argv(client, [names[0], names[1], names[3]]) <= limit
    walks: list[tuple[object, ...]] = []
    for size in (1, 4):
        records.clear()
        (tmp_path / "calls").unlink(missing_ok=True)
        run_policy = batched(policy, size, max_argv_bytes=limit)
        result = capture_nodes(client, tuple(names), policy=run_policy, timeout=5)
        assert isinstance(result, Failure) and result.reason == "observation"
        cause = result.cause
        assert isinstance(cause, ObservationLimitError)
        refusals = [record for record in records if isinstance(record, RefusalRecord)]
        walks.append((cause.reason, cause.limit, cause.measured, len(refusals)))
        assert launches(tmp_path, NODE) == (
            [[*NODE, names[0]], [*NODE, names[1]]]
            if size == 1
            else [[*NODE, *names[:2]]]
        )
    assert walks == [("argv", limit, limit + 1, 1)] * 2


def test_byte_fit_batches_still_reprobe_singly_after_a_runtime_failure(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = long_nodes(6)
    entries: dict[str, list[Any]] = {name: [[node(name)]] for name in names}
    rpc = {"error": "Error response from daemon: rpc error\n"}
    entries[names[2]] = [rpc, [node(names[2])]]
    store_nodes(tmp_path, entries)
    records: list[TelemetryRecord] = []
    client = observed_client(tmp_path, records)
    tight = batched(policy, 4, max_argv_bytes=node_argv(client, names[:2]))
    target = capture_nodes(client, tuple(names), policy=tight, timeout=5)
    assert isinstance(target, NodeTarget)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    pairs = [[*NODE, *names[start : start + 2]] for start in (0, 2, 4)]
    assert launches(tmp_path, NODE) == [
        *pairs[:2],
        [*NODE, names[2]],
        [*NODE, names[3]],
        pairs[2],
        *pairs * 2,
    ]
    assert not any(isinstance(record, RefusalRecord) for record in records)


def test_stack_inspects_services_in_chunks_each_cycle_and_at_the_fence(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_services(5)
    store(
        tmp_path,
        [service(name) for name in names],
        [task(f"task-{index}", name) for index, name in enumerate(names)],
    )
    target = stack_of(fake_cli, policy, names)
    chunks = [[*SERVICE, *names[0:2]], [*SERVICE, *names[2:4]], [*SERVICE, names[4]]]
    singles = [[*SERVICE, name] for name in names]
    results: list[Outcome] = []
    for limit, expected in ((1, singles * 2), (2, chunks * 2)):
        (tmp_path / "calls").unlink(missing_ok=True)
        results.append(
            wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
        )
        assert launches(tmp_path, SERVICE) == expected
    assert results == [Success(), Success()]


def test_stack_batches_never_span_client_configs(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "docker.py").write_text((tmp_path / "docker.py").read_text())
    other = DockerClient(client_call=[sys.executable, str(elsewhere / "docker.py")])
    assert other.client_config is not fake_cli.client_config
    names = many_services(4)
    for path, members in ((tmp_path, (0, 1, 3)), (elsewhere, (2,))):
        store(
            path,
            [service(names[index]) for index in members],
            [task(f"task-{index}", names[index]) for index in members],
        )
    clients = (fake_cli, fake_cli, other, fake_cli)
    target = StackTarget(
        services=tuple(
            capture(client, policy, name)
            for client, name in zip(clients, names, strict=True)
        )
    )
    home_singles = [[*SERVICE, names[0]], [*SERVICE, names[1]], [*SERVICE, names[3]]]
    home_chunks = [[*SERVICE, names[0], names[1]], [*SERVICE, names[3]]]
    results: list[Outcome] = []
    for limit, expected in ((1, home_singles), (4, home_chunks)):
        for path in (tmp_path, elsewhere):
            (path / "calls").unlink(missing_ok=True)
        results.append(
            wait(target, policy=batched(policy, limit), timeout=5, poll_interval=0.01)
        )
        assert launches(tmp_path, SERVICE) == expected * 2
        assert launches(elsewhere, SERVICE) == [[*SERVICE, names[2]]] * 2
    assert results == [Success(), Success()]
