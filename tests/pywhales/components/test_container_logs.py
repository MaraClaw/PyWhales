import signal
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest
from pytest_mock import MockerFixture

from pywhales import DockerClient
from pywhales.components.container import cli_wrapper as container_cli
from pywhales.test_utils import random_name
from pywhales.utils import stream_stdout_and_stderr
from tests.pywhales.components.log_cap_fakes import (
    LOG_CAP_CASES,
    STREAM_CASE,
    LogCapCase,
    assert_capped_logs,
    capped_logs_client,
)


@pytest.mark.parametrize("source", ["stdout", "stderr"])
@pytest.mark.parametrize("follow", [False, True])
def test_eager_container_logs_release_child_when_decoding_fails(
    source: str, follow: bool
) -> None:
    client = DockerClient(client_call=[sys.executable])
    with (
        stream_stdout_and_stderr(
            [
                sys.executable,
                "-c",
                "import sys; print('ready', flush=True); sys.stdin.buffer.read(1); "
                f"sys.{source}.buffer.write(b'\\xff\\n'); sys.{source}.buffer.flush(); "
                "sys.stdin.buffer.read(1)",
            ],
            pipe_stdin=True,
        ) as raw,
        patch.object(client.container, "inspect"),
        patch(
            "pywhales.components.container.cli_wrapper.stream_stdout_and_stderr",
            return_value=raw,
        ) as start,
    ):
        assert raw._queue.get(timeout=3) == ("stdout", b"ready\n")
        assert raw.stdin is not None
        raw.stdin.write(b"x")
        raw.stdin.flush()

        with pytest.raises(UnicodeDecodeError):
            client.container.logs("workload", follow=follow)

        assert raw._process.returncode == (
            1 if sys.platform == "win32" else -signal.SIGKILL
        )
        assert all(not thread.is_alive() for thread in raw._threads)
        assert all(
            pipe.closed
            for pipe in (raw.stdin, raw._process.stdout, raw._process.stderr)
            if pipe is not None
        )
        assert ("--follow" in start.call_args.args[0]) is follow


@pytest.mark.parametrize("source", ["stdout", "stderr"])
def test_eager_container_logs_preserve_text_when_child_exits(source: str) -> None:
    client = DockerClient(client_call=[sys.executable])
    with (
        stream_stdout_and_stderr(
            [
                sys.executable,
                "-c",
                f"import sys; sys.{source}.buffer.write(b'first\\nlast')",
            ]
        ) as raw,
        patch.object(client.container, "inspect"),
        patch(
            "pywhales.components.container.cli_wrapper.stream_stdout_and_stderr",
            return_value=raw,
        ),
    ):
        output = client.container.logs("workload")

        assert output == "first\nlast"
        assert raw._process.returncode == 0
        assert all(not thread.is_alive() for thread in raw._threads)


@pytest.mark.parametrize("case", LOG_CAP_CASES, ids=lambda case: case.name)
def test_eager_container_logs_honor_the_client_output_cap(
    case: LogCapCase, tmp_path: Path, mocker: MockerFixture
) -> None:
    client = capped_logs_client(case, tmp_path)
    mocker.patch.object(client.container, "inspect")
    start = mocker.spy(container_cli, "stream_stdout_and_stderr")

    assert_capped_logs(
        case, start, lambda: client.container.logs("workload", follow=case.follow)
    )


def test_streaming_container_logs_ignore_the_client_output_cap(
    tmp_path: Path, mocker: MockerFixture
) -> None:
    client = capped_logs_client(STREAM_CASE, tmp_path)
    mocker.patch.object(client.container, "inspect")

    with client.container.logs("workload", stream=True) as output:
        assert list(output) == [("stdout", b"abcdefghij\n")]


@pytest.mark.parametrize("source", ["stdout", "stderr"])
@pytest.mark.parametrize("follow", [False, True])
def test_streaming_container_logs_retain_caller_ownership(
    source: str, follow: bool
) -> None:
    client = DockerClient(client_call=[sys.executable])
    with (
        stream_stdout_and_stderr(
            [
                sys.executable,
                "-c",
                "import sys; print('ready', flush=True); sys.stdin.buffer.read(1); "
                f"sys.{source}.buffer.write(b'\\xff\\n'); sys.{source}.buffer.flush(); "
                "sys.stdin.buffer.read(1)",
            ],
            pipe_stdin=True,
        ) as raw,
        patch.object(client.container, "inspect"),
        patch(
            "pywhales.components.container.cli_wrapper.stream_stdout_and_stderr",
            return_value=raw,
        ) as start,
    ):
        assert raw._queue.get(timeout=3) == ("stdout", b"ready\n")

        output = client.container.logs("workload", follow=follow, stream=True)

        assert output is raw
        assert raw._process.poll() is None
        assert raw.stdin is not None
        raw.stdin.write(b"x")
        raw.stdin.flush()
        assert next(output) == (source, b"\xff\n")
        assert raw._process.poll() is None
        assert ("--follow" in start.call_args.args[0]) is follow
        output.close()
        assert raw._process.returncode is not None
        assert all(not thread.is_alive() for thread in raw._threads)


def test_simple_logs(ctr_client: DockerClient) -> None:
    with ctr_client.run("busybox:1", ["echo", "dodo"], detach=True) as c:
        time.sleep(0.3)
        output = ctr_client.container.logs(c)
        assert output == "dodo\n"


def test_simple_logs_stderr(ctr_client: DockerClient) -> None:
    with ctr_client.run("busybox:1", ["sh", "-c", ">&2 echo dodo"], detach=True) as c:
        time.sleep(0.3)
        output = ctr_client.container.logs(c)
        assert output == "dodo\n"


def test_simple_logs_do_not_follow(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox:1", ["sh", "-c", "sleep 3 && echo dodo"], detach=True
    ) as c:
        output = ctr_client.container.logs(c, follow=False)
        assert output == ""


def test_simple_logs_follow(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox:1", ["sh", "-c", "sleep 3 && echo dodo"], detach=True
    ) as c:
        output = ctr_client.container.logs(c, follow=True)
        assert output == "dodo\n"


def test_simple_logs_stream(ctr_client: DockerClient) -> None:
    with ctr_client.run("busybox:1", ["echo", "dodo"], detach=True) as c:
        time.sleep(0.3)
        output = list(ctr_client.container.logs(c, stream=True))
        assert output == [("stdout", b"dodo\n")]


def test_simple_logs_stream_stderr(ctr_client: DockerClient) -> None:
    with ctr_client.run("busybox:1", ["sh", "-c", ">&2 echo dodo"], detach=True) as c:
        time.sleep(0.3)
        output = list(ctr_client.container.logs(c, stream=True))
        assert output == [("stderr", b"dodo\n")]


def test_simple_logs_stream_stdout_and_stderr(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox:1", ["sh", "-c", ">&2 echo dodo && echo dudu"], detach=True
    ) as c:
        time.sleep(0.3)
        output = list(ctr_client.container.logs(c, stream=True))

        # the order of stderr and stdout is not guaranteed.
        assert set(output) == {("stderr", b"dodo\n"), ("stdout", b"dudu\n")}


def test_simple_logs_stream_wait(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "busybox:1", ["sh", "-c", "sleep 3 && echo dodo"], detach=True
    ) as c:
        time.sleep(0.3)
        output = list(ctr_client.container.logs(c, follow=True, stream=True))
        assert output == [("stdout", b"dodo\n")]


def test_rename(ctr_client: DockerClient) -> None:
    name = random_name()
    new_name = random_name()
    assert name != new_name
    container = ctr_client.container.run("hello-world", name=name, detach=True)
    ctr_client.container.rename(container, new_name)
    container.reload()

    assert container.name == new_name
    ctr_client.container.remove(container)


def test_name(ctr_client: DockerClient) -> None:
    name = random_name()
    container = ctr_client.container.run("hello-world", name=name, detach=True)
    assert container.name == name
    ctr_client.container.remove(container)
