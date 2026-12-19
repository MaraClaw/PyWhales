import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from pywhales import DockerClient
from pywhales.convergence import (
    ContainerTarget,
    NodeTarget,
    StackTarget,
    Success,
    capture_containers,
    capture_nodes,
    wait,
)
from pywhales.inventory import InspectionPolicy
from tests.pywhales.convergence_fakes import capture, service, store, task
from tests.pywhales.convergence_fakes import fake_cli as fake_cli
from tests.pywhales.convergence_fakes import policy as policy
from tests.pywhales.convergence_group_fakes import (
    compose_target,
    standalone,
    store_compose,
    store_standalone,
)
from tests.pywhales.convergence_swarm_fakes import (
    CONTAINER,
    NODE,
    SERVICE,
    TASK,
    batched,
    container_set,
    launches,
    many,
    many_nodes,
    many_services,
    node,
    reply_size,
    stack_of,
    store_nodes,
)


@pytest.mark.parametrize(
    "reason,lowers",
    [
        pytest.param("response", True, id="response"),
        pytest.param("total_response", False, id="total-response"),
        pytest.param("total_io", False, id="total-io"),
        pytest.param("total_launch_attempts", False, id="launch-attempts"),
        pytest.param("concurrent_children", False, id="concurrent-children"),
        pytest.param(None, False, id="launch-failure"),
    ],
)
def test_only_a_response_overflow_lowers_the_chunk_size(
    fake_cli: DockerClient,
    policy: InspectionPolicy,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    reason: str | None,
    lowers: bool,
) -> None:
    import pywhales.convergence._inspect as inspect_module
    from pywhales.exceptions import ObservationLimitError

    ids = many(3)
    store_compose(tmp_path, container_set(ids))
    size_three = batched(policy, 3)
    target = compose_target(fake_cli, size_three)
    failure = (
        OSError("launch failed")
        if reason is None
        else ObservationLimitError(reason, 1, 2)
    )
    batches: list[Sequence[object]] = []
    launch = inspect_module.run

    def spy_run(args: Sequence[object]) -> str:
        operands = (
            list(args)[list(args).index("--type") + 2 :] if "--type" in args else []
        )
        if len(operands) > 1:
            batches.append(operands)
            if len(batches) == 1:
                raise failure
        return launch(args)

    monkeypatch.setattr(inspect_module, "run", spy_run)
    assert wait(target, policy=size_three, timeout=5, poll_interval=0.01) == Success()
    assert len(batches) == (1 if lowers else 2)


@pytest.mark.parametrize("kind", ["standalone", "nodes"])
def test_confirming_pass_skips_the_batch_that_overflowed_the_response_limit(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path, kind: str
) -> None:
    target: ContainerTarget | NodeTarget
    if kind == "standalone":
        names, prefix, sample = many(3), CONTAINER, standalone
        store_standalone(tmp_path, {name: [[standalone(name)]] for name in names})
        containers = capture_containers(
            fake_cli, tuple(names), policy=policy, timeout=5
        )
        assert isinstance(containers, ContainerTarget)
        target = containers
    else:
        names, prefix, sample = many_nodes(3), NODE, node
        store_nodes(tmp_path, {name: [[node(name)]] for name in names})
        nodes = capture_nodes(fake_cli, tuple(names), policy=policy, timeout=5)
        assert isinstance(nodes, NodeTarget)
        target = nodes
    (tmp_path / "calls").unlink()
    tight = batched(policy, 3, max_response_bytes=reply_size(sample(names[0])) + 40)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    singles = [[*prefix, name] for name in names]
    assert launches(tmp_path, prefix) == [[*prefix, *names], *singles, *singles]


def bulky_service(identity: str) -> dict[str, Any]:
    wire = service(identity)
    wire["Padding"] = "x" * 1000
    return wire


def test_overflow_ceilings_are_kept_per_client_config(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "docker.py").write_text((tmp_path / "docker.py").read_text())
    other = DockerClient(client_call=[sys.executable, str(elsewhere / "docker.py")])
    names = many_services(4)
    homes, others = names[:2], names[2:]
    for path, build, members in (
        (tmp_path, bulky_service, homes),
        (elsewhere, service, others),
    ):
        store(
            path,
            [build(name) for name in members],
            [task(f"task-{name}", name) for name in members],
        )
    clients = (fake_cli, fake_cli, other, other)
    target = StackTarget(
        services=tuple(
            capture(client, policy, name)
            for client, name in zip(clients, names, strict=True)
        )
    )
    bulky = [bulky_service(name) for name in homes]
    cap = reply_size(bulky[0]) + 40
    assert reply_size(*bulky) > cap >= reply_size(*(service(name) for name in others))
    for path in (tmp_path, elsewhere):
        (path / "calls").unlink()
    tight = batched(policy, 2, max_response_bytes=cap)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    singles = [[*SERVICE, name] for name in homes]
    assert launches(tmp_path, SERVICE) == [[*SERVICE, *homes], *singles, *singles]
    assert launches(elsewhere, SERVICE) == [[*SERVICE, *others]] * 2


def test_overflow_ceilings_are_kept_per_inspect_kind(
    fake_cli: DockerClient, policy: InspectionPolicy, tmp_path: Path
) -> None:
    names = many_services(2)
    tasks = [
        task(f"task-{index}-{slot}", name, slot)
        for index, name in enumerate(names)
        for slot in (1, 2)
    ]
    services = [service(name, replicas=2) for name in names]
    store(tmp_path, services, tasks)
    target = stack_of(fake_cli, policy, names)
    cap = reply_size(*services) + 40
    assert reply_size(*tasks[:2]) > cap >= reply_size(tasks[0])
    (tmp_path / "calls").unlink()
    tight = batched(policy, 2, max_response_bytes=cap)
    assert wait(target, policy=tight, timeout=5, poll_interval=0.01) == Success()
    ids = [item["ID"] for item in tasks]
    assert launches(tmp_path, SERVICE) == [[*SERVICE, *names]] * 2
    assert launches(tmp_path, TASK) == [
        [*TASK, *ids[:2]],
        *([*TASK, identity] for identity in ids),
    ]
