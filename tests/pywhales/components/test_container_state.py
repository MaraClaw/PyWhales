import contextlib
import json
import signal
from datetime import datetime, timedelta, timezone

import pytest

import pywhales
from pywhales import DockerClient
from pywhales.components.container.models import ContainerState
from pywhales.test_utils import random_name

json_state = """
{
    "Status": "running",
    "Running": true,
    "Paused": false,
    "Restarting": false,
    "OOMKilled": false,
    "Dead": false,
    "Pid": 1462,
    "ExitCode": 0,
    "Error": "",
    "StartedAt": "2020-09-02T20:14:54.3151689Z",
    "FinishedAt": "2020-09-02T22:14:50.4625972+02:00"
}
"""


def test_container_state(ctr_client: DockerClient) -> None:
    a = ContainerState(**json.loads(json_state))

    assert a.status == "running"
    assert a.running is True
    assert a.exit_code == 0
    assert a.finished_at == datetime(
        2020, 9, 2, 22, 14, 50, 462597, tzinfo=timezone(timedelta(hours=2))
    )


def test_restart(ctr_client: DockerClient) -> None:
    cmd = ["sleep", "infinity"]
    with contextlib.ExitStack() as stack:
        containers = [
            stack.enter_context(ctr_client.run("busybox:1", cmd, detach=True))
            for _ in range(3)
        ]
        ctr_client.kill(containers)
        ctr_client.wait(containers)

        ctr_client.restart(containers)
        for container in containers:
            container.reload()
            assert container.state is not None
            assert container.state.running is True


def test_execute(ctr_client: DockerClient) -> None:
    my_container = ctr_client.run(
        "busybox:1", ["sleep", "infinity"], detach=True, remove=True
    )
    exec_result = ctr_client.execute(my_container, ["echo", "dodo"])
    assert exec_result == "dodo"
    ctr_client.kill(my_container)


def test_execute_simple_mistake(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox:1", ["sleep", "infinity"], detach=True, remove=True
    ) as my_container:
        with pytest.raises(TypeError) as err:
            ctr_client.execute(my_container, "echo dodo")
        assert f"docker.execute('{my_container.name}', ['echo', 'dodo'], ...)" in str(
            err
        )


def test_execute_stream(ctr_client: DockerClient) -> None:
    my_container = ctr_client.run(
        "busybox:1", ["sleep", "infinity"], detach=True, remove=True
    )
    exec_result = list(
        ctr_client.execute(my_container, ["sh", "-c", ">&2 echo dodo"], stream=True)
    )
    assert exec_result == [("stderr", b"dodo\n")]
    ctr_client.kill(my_container)


def test_execute_interactive_stream(ctr_client: DockerClient) -> None:
    my_container = ctr_client.run(
        "busybox:1", ["sleep", "infinity"], detach=True, remove=True
    )
    proc = ctr_client.execute(my_container, ["cat"], interactive=True, stream=True)
    assert proc.stdin is not None
    proc.stdin.write(b"hello\n")
    proc.stdin.close()
    output = list(proc)
    assert ("stdout", b"hello\n") in output
    ctr_client.kill(my_container)


def test_diff(ctr_client: DockerClient) -> None:
    my_container = ctr_client.run(
        "busybox:1", ["sleep", "infinity"], detach=True, remove=True
    )

    ctr_client.execute(my_container, ["mkdir", "/some_path"])
    ctr_client.execute(my_container, ["touch", "/some_file"])
    ctr_client.execute(my_container, ["rm", "-rf", "/tmp"])

    diff = ctr_client.diff(my_container)
    assert diff == {"/some_path": "A", "/some_file": "A", "/tmp": "D"}
    ctr_client.kill(my_container)


def test_methods(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox:1", ["sleep", "infinity"], detach=True
    ) as my_container:
        my_container.kill()
        ctr_client.wait(my_container)
        my_container.reload()
        assert my_container.state is not None
        assert my_container.state.running is not True


def test_kill_signal(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox:1", ["sleep", "infinity"], init=True, detach=True
    ) as my_container:
        my_container.kill(signal=signal.SIGINT)
        assert ctr_client.wait(my_container) == 130
        my_container.reload()
        assert my_container.state is not None
        assert my_container.state.running is not True
        assert my_container.state.exit_code == 130


def test_context_manager(ctr_client: DockerClient) -> None:
    container_name = random_name()
    with (
        pytest.raises(ArithmeticError),
        ctr_client.run(
            "busybox:1", ["sleep", "infinity"], detach=True, name=container_name
        ),
    ):
        raise ArithmeticError

    assert container_name not in [x.name for x in ctr_client.container.list(all=True)]


def test_context_manager_with_create(ctr_client: DockerClient) -> None:
    container_name = random_name()
    with (
        pytest.raises(ArithmeticError),
        ctr_client.container.create(
            "busybox:1", ["sleep", "infinity"], name=container_name
        ) as c,
    ):
        assert isinstance(c, pywhales.Container)
        raise ArithmeticError

    assert container_name not in [x.name for x in ctr_client.container.list(all=True)]


def test_list_filters(ctr_client: DockerClient) -> None:
    random_label_value = random_name()

    containers_with_labels = []

    for _ in range(3):
        containers_with_labels.append(
            ctr_client.run(
                "busybox",
                ["sleep", "infinity"],
                remove=True,
                detach=True,
                labels={"dodo": random_label_value},
            )
        )

    containers_with_wrong_labels = []
    for _ in range(3):
        containers_with_wrong_labels.append(
            ctr_client.run(
                "busybox",
                ["sleep", "infinity"],
                remove=True,
                detach=True,
                labels={"dodo": "something"},
            )
        )

    expected_containers_with_labels = ctr_client.container.list(
        filters=[("label", f"dodo={random_label_value}")]
    )

    assert set(expected_containers_with_labels) == set(containers_with_labels)

    for container in containers_with_labels + containers_with_wrong_labels:
        container.kill()


def test_list_filters_client(docker_client: DockerClient) -> None:
    random_label_value = random_name()

    containers_with_labels = []
    for _ in range(3):
        containers_with_labels.append(
            docker_client.run(
                "busybox",
                ["sleep", "infinity"],
                remove=True,
                detach=True,
                labels={"dodo": random_label_value},
            )
        )

    containers_with_wrong_labels = []
    for _ in range(3):
        containers_with_wrong_labels.append(
            docker_client.run(
                "busybox",
                ["sleep", "infinity"],
                remove=True,
                detach=True,
                labels={"dodo": "something"},
            )
        )

    expected_containers_with_labels = docker_client.container.list(
        filters=[("label", f"dodo={random_label_value}")]
    )

    assert set(expected_containers_with_labels) == set(containers_with_labels)

    for container in containers_with_labels + containers_with_wrong_labels:
        container.kill()
