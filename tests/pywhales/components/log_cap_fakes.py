"""Shared cases for the client output cap on collected logs; no daemon needed.

Container, service, task and Compose ``logs()`` collect a launched stream into one
string. Each group's test module runs these cases through a recording fake CLI,
which is a real child process, and checks the stream the wrapper launched was
released. A case whose output passes the cap keeps the fake CLI alive after it
writes, so only the cap can end that run.
"""

import signal
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from unittest.mock import Mock

import pytest

from pywhales import DockerClient
from pywhales.exceptions import ObservationLimitError
from tests.pywhales.components.argv_fakes import Rule, fake_cli_call

KILLED: Final = 1 if sys.platform == "win32" else -signal.SIGKILL


@dataclass(frozen=True)
class LogCapCase:
    """One fake logs CLI run and the outcome the client output cap requires.

    Attributes:
        name: Pytest id.
        cap: Client ``max_captured_output_bytes``, or ``None`` for no cap.
        stdout: Text the fake CLI writes to stdout first.
        stderr: Text it writes to stderr next.
        follow: Whether the call passes ``follow=True``.
        text: Text the output comes to when nothing stops the run, or ``None``
            when the output passes the cap by one byte and the cap must stop it.
    """

    name: str
    cap: int | None
    stdout: str = ""
    stderr: str = ""
    follow: bool = False
    text: str | None = None


LOG_CAP_CASES: Final = (
    LogCapCase("exact-cap", 7, stdout="abcdef\n", text="abcdef\n"),
    LogCapCase(
        "exact-cap-across-streams",
        9,
        stdout="abcd\n",
        stderr="efg\n",
        text="abcd\nefg\n",
    ),
    LogCapCase("one-byte-over", 7, stdout="abcdefg\n"),
    LogCapCase("stderr-overflow", 7, stderr="abcdefg\n"),
    LogCapCase("overflow-across-streams", 8, stdout="abcd\n", stderr="efg\n"),
    LogCapCase("unterminated-oversized-line", 64, stdout="x" * 1_000_000),
    LogCapCase("follow-within-cap", 7, stdout="abcdef\n", follow=True, text="abcdef\n"),
    LogCapCase("follow-over", 7, stdout="abcdefg\n", follow=True),
    LogCapCase("no-cap", None, stdout="x" * 200_000 + "\n", text="x" * 200_000 + "\n"),
)


STREAM_CASE: Final = LogCapCase("stream", 4, stdout="abcdefghij\n", text="abcdefghij\n")
"""Output well past its cap, which a returned stream still delivers whole."""


def capped_logs_client(case: LogCapCase, tmp_path: Path) -> DockerClient:
    """Return a client whose fake CLI answers any ``logs`` call as ``case`` says.

    Args:
        case: Output to write, and the client cap to configure.
        tmp_path: Directory receiving the fake CLI script, rules and call log.

    Returns:
        A client with ``max_captured_output_bytes`` set to the case's cap.
    """
    client_call, _ = fake_cli_call(
        tmp_path,
        [
            Rule(
                match=("logs",),
                stdout=case.stdout,
                stderr=case.stderr,
                sleep=0 if case.text is not None else 30,
            )
        ],
    )
    return DockerClient(client_call=client_call, max_captured_output_bytes=case.cap)


def assert_capped_logs(
    case: LogCapCase, start: Mock, collect: Callable[[], str]
) -> None:
    """Run a collecting ``logs()`` call and check its outcome and cleanup.

    Args:
        case: The case the client and fake CLI were built from.
        start: Spy on the wrapper module's ``stream_stdout_and_stderr``, which
            records the launched argv and the stream it returned.
        collect: Zero-argument call of the wrapper's non-streamed ``logs()``.
    """
    if case.text is None:
        assert case.cap is not None
        with pytest.raises(ObservationLimitError) as failure:
            collect()
        assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
            "response",
            case.cap,
            case.cap + 1,
        )
    else:
        # Stdout and stderr records may interleave in either order.
        collected = collect()
        assert sorted(collected.splitlines(keepends=True)) == sorted(
            case.text.splitlines(keepends=True)
        )

    stream = start.spy_return
    assert ("--follow" in start.call_args.args[0]) is case.follow
    assert not stream._watchdog.is_alive()
    assert stream._process.returncode == (0 if case.text is not None else KILLED)
    assert all(not thread.is_alive() for thread in stream._threads)
    assert all(
        pipe is None or pipe.closed
        for pipe in (stream._process.stdout, stream._process.stderr)
    )
    # A limit error was delivered once, never again.
    assert list(stream) == []
