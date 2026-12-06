"""Task logs launched through a recording fake CLI, without a daemon."""

import sys
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from pytest_mock import MockerFixture

from pywhales import DockerClient
from pywhales.components.task import cli_wrapper as task_cli
from pywhales.components.task.cli_wrapper import Task
from pywhales.exceptions import DockerException, DockerTimeout
from pywhales.utils import stream_stdout_and_stderr
from tests.pywhales.components.argv_fakes import Rule, calls, make_fake_cli
from tests.pywhales.components.log_cap_fakes import (
    KILLED,
    LOG_CAP_CASES,
    STREAM_CASE,
    LogCapCase,
    assert_capped_logs,
    capped_logs_client,
)

TASK_ID = "abcde" * 5


@pytest.fixture
def fake(tmp_path: Path) -> tuple[DockerClient, Path]:
    return make_fake_cli(
        tmp_path, [Rule(match=("logs",), stdout="out line\n", stderr="err line\n")]
    )


def test_defaults_launch_service_logs_once_without_a_preflight(
    fake: tuple[DockerClient, Path],
) -> None:
    client, log = fake
    text = client.task.logs(TASK_ID)
    assert sorted(text.splitlines()) == ["err line", "out line"]
    assert calls(log) == [["service", "logs", TASK_ID]]


def test_every_option_reaches_argv_in_service_logs_order(
    fake: tuple[DockerClient, Path],
) -> None:
    client, log = fake
    client.task.logs(
        TASK_ID,
        True,
        timedelta(minutes=5),
        10,
        True,
        True,
        True,
        False,
        False,
        task_ids=False,
    )
    assert calls(log) == [
        [
            "service",
            "logs",
            "--details",
            "--since",
            "300.0s",
            "--tail",
            "10",
            "--timestamps",
            "--follow",
            "--raw",
            "--no-task-ids",
            "--no-resolve",
            "--no-trunc",
            TASK_ID,
        ]
    ]


def test_tail_zero_is_forwarded(fake: tuple[DockerClient, Path]) -> None:
    client, log = fake
    client.task.logs(TASK_ID, tail=0)
    assert calls(log) == [["service", "logs", "--tail", "0", TASK_ID]]


def test_task_handle_targets_its_id(fake: tuple[DockerClient, Path]) -> None:
    client, log = fake
    task = Task(client.client_config, TASK_ID, is_immutable_id=True)
    client.task.logs(task)
    assert calls(log) == [["service", "logs", TASK_ID]]


def test_stream_returns_an_owned_stream_of_labelled_records(
    fake: tuple[DockerClient, Path],
) -> None:
    client, log = fake
    with client.task.logs(TASK_ID, stream=True) as stream:
        records = list(stream)
    assert set(records) == {("stdout", b"out line\n"), ("stderr", b"err line\n")}
    assert calls(log) == [["service", "logs", TASK_ID]]


@pytest.mark.parametrize("source", ["stdout", "stderr"])
@pytest.mark.parametrize("follow", [False, True])
def test_eager_task_logs_release_child_when_decoding_fails(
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
        patch(
            "pywhales.components.task.cli_wrapper.stream_stdout_and_stderr",
            return_value=raw,
        ) as start,
    ):
        assert raw._queue.get(timeout=3) == ("stdout", b"ready\n")
        assert raw.stdin is not None
        raw.stdin.write(b"x")
        raw.stdin.flush()

        with pytest.raises(UnicodeDecodeError):
            client.task.logs(TASK_ID, follow=follow)

        assert raw._process.returncode == KILLED
        assert all(not thread.is_alive() for thread in raw._threads)
        assert all(
            pipe.closed
            for pipe in (raw.stdin, raw._process.stdout, raw._process.stderr)
            if pipe is not None
        )
        assert ("--follow" in start.call_args.args[0]) is follow


@pytest.mark.parametrize("source", ["stdout", "stderr"])
def test_eager_task_logs_preserve_text_when_child_exits(source: str) -> None:
    client = DockerClient(client_call=[sys.executable])
    with (
        stream_stdout_and_stderr(
            [
                sys.executable,
                "-c",
                f"import sys; sys.{source}.buffer.write(b'first\\nlast')",
            ]
        ) as raw,
        patch(
            "pywhales.components.task.cli_wrapper.stream_stdout_and_stderr",
            return_value=raw,
        ),
    ):
        output = client.task.logs(TASK_ID)

        assert output == "first\nlast"
        assert raw._process.returncode == 0
        assert all(not thread.is_alive() for thread in raw._threads)


@pytest.mark.parametrize("case", LOG_CAP_CASES, ids=lambda case: case.name)
def test_eager_task_logs_honor_the_client_output_cap(
    case: LogCapCase, tmp_path: Path, mocker: MockerFixture
) -> None:
    client = capped_logs_client(case, tmp_path)
    start = mocker.spy(task_cli, "stream_stdout_and_stderr")

    assert_capped_logs(
        case, start, lambda: client.task.logs(TASK_ID, follow=case.follow)
    )


def test_streaming_task_logs_ignore_the_client_output_cap(tmp_path: Path) -> None:
    client = capped_logs_client(STREAM_CASE, tmp_path)

    with client.task.logs(TASK_ID, stream=True) as output:
        assert list(output) == [("stdout", b"abcdefghij\n")]


@pytest.mark.parametrize("timeout", [0.0, -1.0, float("nan"), float("inf"), True])
@pytest.mark.parametrize("stream", [False, True])
def test_invalid_timeout_precedes_executable_lookup(
    timeout: float, stream: bool
) -> None:
    client = DockerClient(client_call=["missing-pywhales-test-executable"])
    with pytest.raises(ValueError):
        client.task.logs(TASK_ID, stream=stream, timeout=timeout)


def test_cli_failure_is_raised_once(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path,
        [
            Rule(
                match=("logs",),
                stderr="Error response from daemon: not found\n",
                exit_code=1,
            )
        ],
    )
    with pytest.raises(DockerException) as failure:
        client.task.logs(TASK_ID)
    assert failure.value.return_code == 1
    assert calls(log) == [["service", "logs", TASK_ID]]


def test_expired_deadline_kills_the_local_cli(tmp_path: Path) -> None:
    client, _ = make_fake_cli(
        tmp_path, [Rule(match=("logs",), stdout="partial\n", sleep=30)]
    )
    with pytest.raises(DockerTimeout):
        client.task.logs(TASK_ID, timeout=0.5)


_REJECTED: list[tuple[str, Callable[[DockerClient], object]]] = [
    ("logs", lambda c: c.task.logs("--bad")),
    ("inspect", lambda c: c.task.inspect("--bad")),
    ("inspect-list", lambda c: c.task.inspect([TASK_ID, "--bad"])),
]


@pytest.mark.parametrize(
    "call", [call for _, call in _REJECTED], ids=[name for name, _ in _REJECTED]
)
def test_flag_like_operands_launch_nothing(
    tmp_path: Path, call: Callable[[DockerClient], object]
) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        call(client)

    assert calls(log) == []
