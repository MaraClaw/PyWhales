import json
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from pytest_mock import MockerFixture

from pywhales import DockerClient, docker
from pywhales.components.container.cli_wrapper import ContainerStats
from pywhales.exceptions import DockerException
from pywhales.test_utils import get_all_jsons


def test_wait_single_container(ctr_client: DockerClient) -> None:
    cont_1 = ctr_client.run("busybox", ["sh", "-c", "sleep 2 && exit 8"], detach=True)
    with cont_1:
        exit_code = ctr_client.wait(cont_1)

    assert exit_code == 8


def test_wait_single_container_already_finished(ctr_client: DockerClient) -> None:
    cont_1 = ctr_client.run("busybox", ["sh", "-c", "exit 8"], detach=True)
    first_exit_code = ctr_client.wait(cont_1)
    second_exit_code = ctr_client.wait(cont_1)

    assert first_exit_code == second_exit_code == 8


def test_wait_multiple_container(ctr_client: DockerClient) -> None:
    cont_1 = ctr_client.run("busybox", ["sh", "-c", "sleep 2 && exit 8"], detach=True)
    cont_2 = ctr_client.run("busybox", ["sh", "-c", "sleep 2 && exit 10"], detach=True)

    with cont_1, cont_2:
        exit_codes = ctr_client.wait([cont_1, cont_2])

    assert exit_codes == [8, 10]


def test_wait_multiple_container_random_exit_order(ctr_client: DockerClient) -> None:
    cont_1 = ctr_client.run("busybox", ["sh", "-c", "sleep 4 && exit 8"], detach=True)
    cont_2 = ctr_client.run("busybox", ["sh", "-c", "sleep 2 && exit 10"], detach=True)

    with cont_1, cont_2:
        exit_codes = ctr_client.wait([cont_1, cont_2])

    assert exit_codes == [8, 10]


def test_pause_unpause(ctr_client: DockerClient) -> None:
    container = ctr_client.run(
        "busybox", ["ping", "www.google.com"], detach=True, remove=True
    )

    with container:
        assert container.state is not None
        assert container.state.running is True
        container.pause()
        try:
            container.reload()
            assert container.state.paused is True
        finally:
            container.unpause()
        container.reload()
        assert container.state.paused is not True
        assert container.state.running is True


@pytest.mark.parametrize("json_file", get_all_jsons("stats"))
def test_load_stats_json(json_file: Path) -> None:
    json_as_txt = json_file.read_text()
    stats = ContainerStats(json.loads(json_as_txt))
    assert stats.memory_used > 100


def test_stats_all(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox", ["sleep", "infinity"], detach=True, stop_timeout=1
    ) as container:
        for stat in ctr_client.stats():
            if stat.container_id == container.id:
                break
        else:
            pytest.fail(f"No statistics for container {container.id}")
        assert stat.container_name == container.name
        assert stat.cpu_percentage <= 5
        assert stat.memory_used <= 100_000_000


def test_stats_container(ctr_client: DockerClient) -> None:
    with (
        ctr_client.run("busybox", ["sleep", "infinity"], detach=True) as container,
        ctr_client.run("busybox", ["sleep", "infinity"], detach=True),
    ):
        stats = ctr_client.stats(containers=[container.id])
        assert len(stats) == 1
        assert stats[0].container_name == container.name


@patch("pywhales.components.container.cli_wrapper.run")
def test_stats_cli_default(run_mock: Mock) -> None:
    docker.container.stats()
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "container",
            "stats",
            "--format",
            "{{json .}}",
            "--no-stream",
            "--no-trunc",
        ]
    )


@patch("pywhales.components.container.cli_wrapper.run")
def test_stats_cli_container(run_mock: Mock) -> None:
    test_containers = ["dummy_container_0", "dummy_container_1"]
    docker.container.stats(containers=test_containers)
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "container",
            "stats",
            "--format",
            "{{json .}}",
            "--no-stream",
            "--no-trunc",
            *test_containers,
        ]
    )


def test_stats_cli_empty_selection(ctr_client: DockerClient) -> None:
    assert ctr_client.container.stats(containers=[]) == []


def test_remove_anonymous_volume_too(ctr_client: DockerClient) -> None:
    container = ctr_client.run("postgres:9.6.20-alpine", detach=True)

    assert container.mounts is not None
    volume_id = container.mounts[0].name
    assert volume_id is not None
    volume = ctr_client.volume.inspect(volume_id)

    with container:
        pass

    assert volume not in ctr_client.volume.list()
    assert container not in ctr_client.ps(all=True)


def test_remove_nothing(ctr_client: DockerClient) -> None:
    ctr_client.container.remove([])


def test_stop_nothing(ctr_client: DockerClient) -> None:
    ctr_client.container.stop([])


def test_kill_nothing(ctr_client: DockerClient) -> None:
    with ctr_client.run("ubuntu", ["sleep", "infinity"], detach=True, remove=True):
        set_of_containers = set(ctr_client.ps())
        ctr_client.container.kill([])
        assert set_of_containers == set(ctr_client.ps())


@patch("pywhales.components.container.cli_wrapper.run")
def test_start_detach_keys(run_mock: Mock) -> None:
    docker.start("ctr_name", detach_keys="a,b")
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "container",
            "start",
            "--detach-keys",
            "a,b",
            "ctr_name",
        ],
        timeout=None,
    )


def test_exec_env(ctr_client: DockerClient) -> None:
    with ctr_client.run("ubuntu", ["sleep", "infinity"], detach=True, remove=True) as c:
        result = c.execute(["bash", "-c", "echo $DODO"], envs={"DODO": "dada"})

    assert result == "dada"


def test_exec_env_file(ctr_client: DockerClient, tmp_path: Path) -> None:
    env_file = tmp_path / "variables.env"
    env_file.write_text("DODO=dada\n")

    with ctr_client.run("ubuntu", ["sleep", "infinity"], detach=True, remove=True) as c:
        result = c.execute(["bash", "-c", "echo $DODO"], env_files=[env_file])
    assert result == "dada"


@patch("pywhales.components.container.cli_wrapper.run")
def test_exec_detach_keys(run_mock: Mock) -> None:
    docker.execute("ctr_name", ["cmd"], detach_keys="a,b")
    run_mock.assert_called_once_with(
        [
            *docker.client_config.docker_cmd,
            "exec",
            "--detach-keys",
            "a,b",
            "ctr_name",
            "cmd",
        ],
        tty=False,
        pass_fds=(),
        timeout=None,
        env={},
        workload_status=True,
    )


def test_export_file(ctr_client: DockerClient, tmp_path: Path) -> None:
    dest = tmp_path / "dodo.tar"
    with ctr_client.run(
        "busybox", ["sleep", "infinity"], detach=True, remove=True
    ) as c:
        c.export(dest)

    assert dest.exists()
    assert dest.stat().st_size > 10_000


def test_exec_privilged_flag(ctr_client: DockerClient, mocker: MockerFixture) -> None:
    fake_completed_process = mocker.MagicMock()
    fake_completed_process.returncode = 0

    patched_run = mocker.patch("subprocess.run")
    patched_run.return_value = fake_completed_process
    ctr_client.execute("my_container", ["some_command"], privileged=True)

    assert patched_run.call_args[0][0][1:] == [
        "exec",
        "--privileged",
        "my_container",
        "some_command",
    ]


def test_exec_change_user(ctr_client: DockerClient) -> None:
    with ctr_client.run("ubuntu", ["sleep", "infinity"], detach=True, remove=True) as c:
        c.execute(["useradd", "-ms", "/bin/bash", "newuser"])
        assert c.execute(["whoami"], user="newuser") == "newuser"


def test_exec_change_directory(ctr_client: DockerClient) -> None:
    with ctr_client.run("ubuntu", ["sleep", "infinity"], detach=True, remove=True) as c:
        assert c.execute(["pwd"], workdir="/tmp") == "/tmp"
        assert c.execute(["pwd"], workdir="/etc") == "/etc"
        assert c.execute(["pwd"], workdir="/usr/lib") == "/usr/lib"


def test_exec_interactive_no_tty(ctr_client: DockerClient) -> None:
    with ctr_client.run("ubuntu", ["sleep", "infinity"], detach=True, remove=True) as c:
        with pytest.raises(DockerException) as no_tty_exc:
            c.execute(["/bin/bash", "-c", "hi"], interactive=True, tty=False)
        assert no_tty_exc.value.stdout == ""
        assert no_tty_exc.value.stderr is not None
        assert "hi: command not found" in no_tty_exc.value.stderr
