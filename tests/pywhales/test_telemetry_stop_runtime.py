import os
import select
import subprocess
import sys
from collections.abc import Callable, Generator, Iterable
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from time import monotonic
from typing import IO, Final, Literal, assert_never
from unittest.mock import patch

import pytest

from pywhales import DockerClient, _capture_pipes
from pywhales._archive_deadline import ArchiveDeadline
from pywhales._capture_pipes import CapturePipes
from pywhales._observation import CancelToken, observation
from pywhales._process_stream import _ProcessCore
from pywhales.exceptions import (
    DockerTimeout,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
    StreamBufferLimitError,
)
from pywhales.inventory import InspectionPolicy
from pywhales.telemetry import (
    BoundedExporter,
    CompletionRecord,
    LaunchRecord,
    Outcome,
    StopReason,
    TelemetryRecord,
)
from pywhales.utils import run, stream_stdout_and_stderr
from tests.pywhales.stand_ins import (
    RESCUE_AFTER,
    RESCUE_STATUS,
    assert_not_rescued,
    recorded_children,
    rescued,
)

type Family = Literal["captured", "stream", "archive_load", "archive_save"]
type Stop = Literal["command_timeout", "scope_timeout", "cancelled"]
FAMILIES: list[Family] = ["captured", "stream", "archive_load", "archive_save"]
WAITS = "import threading; threading.Event().wait()"
POLICY: Final = InspectionPolicy(
    max_references=1, max_argv_bytes=65536, max_response_bytes=1024
)
STOPPED: Final[dict[Stop, tuple[type[Exception], Outcome]]] = {
    "command_timeout": (DockerTimeout, "timeout"),
    "scope_timeout": (ObservationTimeout, "timeout"),
    "cancelled": (ObservationCancelled, "cancelled"),
}
# The pause falls inside the first line, so only a reader that joins both writes
# and then reaches EOF delivers these values.
BEFORE_PAUSE: Final = b"Loaded image: fi"
AFTER_PAUSE: Final = b"rst\nLoaded image: second"
DELIVERED: Final[dict[Family, object]] = {
    "captured": "Loaded image: first\nLoaded image: second",
    "stream": [
        ("stdout", b"Loaded image: first\n"),
        ("stdout", b"Loaded image: second"),
    ],
    "archive_load": ["first", "second"],
    "archive_save": b"Loaded image: first\nLoaded image: second",
}
# Every module that binds the helper through which the runtime stops a child.
STOP_SITES = (
    "pywhales._archive_deadline",
    "pywhales._bounded_capture",
    "pywhales._process_stream",
    "pywhales._readiness",
    "pywhales._stdin_pump",
    "pywhales.utils",
)


@pytest.fixture
def children() -> Generator[list[subprocess.Popen[bytes]]]:
    """Record the launched stand-ins and reap any a failing case left behind."""
    with recorded_children() as processes:
        yield processes


@contextmanager
def suppressed_stops() -> Generator[None]:
    """Turn every runtime stop into a no-op, as a missed stop would be."""
    with ExitStack() as patches:
        for module in STOP_SITES:
            patches.enter_context(patch(f"{module}.kill_launch", lambda process: None))
        yield


def transfer(
    client: DockerClient,
    family: Family,
    *,
    upload: bytes = b"input",
    timeout: float | None = None,
) -> object:
    """Run one launch of ``family`` to its end and return what it delivered."""
    match family:
        case "captured":
            return run(client.docker_cmd, timeout=timeout)
        case "stream":
            with stream_stdout_and_stderr(client.docker_cmd, timeout=timeout) as stream:
                return list(stream)
        case "archive_load":
            return client.image.load(upload, timeout=timeout)
        case "archive_save":
            return b"".join(client.image.save("sample", timeout=timeout))
        case unreachable:
            assert_never(unreachable)


@contextmanager
def watched_pipes(family: Family, report: Callable[[bool], None]) -> Generator[None]:
    """Tell ``report`` what each real attempt on the child's pipes found.

    ``False`` means an open pipe had no output yet, or no room for more input, so
    the runtime has to wait; ``True`` means output was ready. Every wrapper calls
    the function it replaces. Captured output is peeked with
    ``windows_pipe_readiness`` on Windows and selected by ``CapturePipes``
    elsewhere; streams and archives learn it from their nonblocking pipes.
    """
    match family:
        case "captured" if os.name == "nt":
            peek = _capture_pipes.windows_pipe_readiness

            def watched_peek(fds: Iterable[int]) -> list[tuple[int, int]]:
                found = peek(fds)
                report(bool(found))
                return found

            with patch.object(_capture_pipes, "windows_pipe_readiness", watched_peek):
                yield
        case "captured":
            ready = CapturePipes.ready

            def watched_ready(
                pipes: CapturePipes, timeout: float | None
            ) -> list[tuple[int, int]]:
                # Probe beside ready(), never through it: ready() consumes the
                # child's exit notification, so an extra call would sleep past it.
                if not select.select(list(pipes._pipes), [], [], 0)[0]:
                    report(False)
                found = ready(pipes, timeout)
                if found:
                    report(True)
                return found

            with patch.object(CapturePipes, "ready", watched_ready):
                yield
        case "stream":
            read_stream = _ProcessCore._read

            def watched_stream_read(
                core: _ProcessCore, pipe: IO[bytes]
            ) -> tuple[bytes, ObservationLimitError | None]:
                try:
                    chunk, overflow = read_stream(core, pipe)
                except BlockingIOError:
                    if pipe is core._process.stdout:
                        report(False)
                    raise
                if chunk and pipe is core._process.stdout:
                    report(True)
                return chunk, overflow

            with patch.object(_ProcessCore, "_read", watched_stream_read):
                yield
        case "archive_load" | "archive_save":
            read_archive, send = ArchiveDeadline._read, ArchiveDeadline._send

            def watched_read(
                owner: ArchiveDeadline, pipe: IO[bytes], size: int
            ) -> bytes:
                try:
                    chunk = read_archive(owner, pipe, size)
                except BlockingIOError:
                    if pipe is owner.process.stdout:
                        report(False)
                    raise
                if chunk and pipe is owner.process.stdout:
                    report(True)
                return chunk

            def watched_send(
                owner: ArchiveDeadline, pipe: IO[bytes], view: memoryview
            ) -> int:
                try:
                    written = send(owner, pipe, view)
                except BlockingIOError:
                    report(False)
                    raise
                if not written:
                    report(False)
                return written

            with (
                patch.object(ArchiveDeadline, "_read", watched_read),
                patch.object(ArchiveDeadline, "_send", watched_send),
            ):
                yield
        case unreachable:
            assert_never(unreachable)


def check_stopped_case(
    family: Family,
    stop: Stop,
    children: list[subprocess.Popen[bytes]],
    *,
    upload: bytes = b"input",
    rescue_after: float = RESCUE_AFTER,
) -> CompletionRecord:
    """Expect ``stop`` to end a stand-in of ``family`` that never reads or writes.

    A cancellation token is set as soon as the runtime finds it has to wait.
    """
    records: list[TelemetryRecord] = []
    client = DockerClient(
        client_call=[sys.executable, "-c", rescued(WAITS, after=rescue_after)],
        default_timeout=0.2 if stop == "command_timeout" else None,
        telemetry_observer=records.append,
    )
    token = CancelToken()

    def cancel_on_first_wait(ready: bool) -> None:
        if not ready:
            token.set()

    error, outcome = STOPPED[stop]
    with (
        patch.object(client.image, "inspect", return_value=[]),
        watched_pipes(family, cancel_on_first_wait)
        if stop == "cancelled"
        else nullcontext(),
        pytest.raises(error),
        observation(
            POLICY,
            deadline=monotonic() + 0.2 if stop == "scope_timeout" else None,
            cancel=token if stop == "cancelled" else None,
        ),
    ):
        transfer(client, family, upload=upload)

    launch, completed = records
    assert isinstance(launch, LaunchRecord)
    assert isinstance(completed, CompletionRecord)
    assert launch.family == completed.family == family
    assert completed.attempt_id == launch.attempt_id
    assert completed.return_code is not None
    assert (completed.outcome, completed.stop_reason) == (outcome, stop)
    (child,) = children
    assert child.returncode == completed.return_code
    assert_not_rescued(child.returncode)
    return completed


@pytest.mark.parametrize("family", FAMILIES)
@pytest.mark.parametrize("scope_timeout", [False, True])
def test_real_deadline_projects_the_same_reason_across_execution_families(
    family: Family, scope_timeout: bool, children: list[subprocess.Popen[bytes]]
) -> None:
    stop: Stop = "scope_timeout" if scope_timeout else "command_timeout"
    check_stopped_case(family, stop, children)


@pytest.mark.parametrize("family", FAMILIES)
def test_a_missed_stop_fails_the_deadline_case_through_its_rescue(
    family: Family, children: list[subprocess.Popen[bytes]]
) -> None:
    with suppressed_stops(), pytest.raises(AssertionError, match="rescue timer"):
        check_stopped_case(family, "command_timeout", children, rescue_after=2)

    (child,) = children
    assert child.returncode == RESCUE_STATUS


@pytest.mark.parametrize("family", FAMILIES)
def test_cancellation_stops_a_silent_stand_in(
    family: Family, children: list[subprocess.Popen[bytes]]
) -> None:
    check_stopped_case(family, "cancelled", children)


@pytest.mark.parametrize("stop", ["command_timeout", "scope_timeout", "cancelled"])
def test_a_blocked_upload_is_stopped(
    stop: Stop, children: list[subprocess.Popen[bytes]]
) -> None:
    upload = bytes(1 << 20)  # Far more than any default pipe buffer holds.
    completed = check_stopped_case("archive_load", stop, children, upload=upload)

    assert completed.stdin_bytes is not None
    assert completed.stdin_bytes < len(upload)


def pausing_stand_in(release: Path) -> str:
    """Return a CLI that writes, pauses until ``release`` exists, writes and exits."""
    return (
        "import os, sys, time\n"
        "if 'load' in sys.argv:\n"
        "    assert sys.stdin.buffer.read() == b'input'\n"
        f"os.write(1, {BEFORE_PAUSE!r})\n"
        f"while not os.path.exists({str(release)!r}):\n"
        "    time.sleep(0.01)\n"
        f"os.write(1, {AFTER_PAUSE!r})\n"
    )


@pytest.mark.parametrize("family", FAMILIES)
def test_a_paused_stand_in_delivers_exact_bytes_up_to_eof(
    family: Family, tmp_path: Path, children: list[subprocess.Popen[bytes]]
) -> None:
    release = tmp_path / "release"
    records: list[TelemetryRecord] = []
    client = DockerClient(
        client_call=[sys.executable, "-c", rescued(pausing_stand_in(release))],
        telemetry_observer=records.append,
    )
    reports: list[bool] = []

    def release_once_idle(ready: bool) -> None:
        reports.append(ready)
        # Nothing to read after output was read: the reader is waiting on an open
        # pipe, so the stand-in may write the rest and exit.
        if not ready and True in reports:
            release.touch()

    with (
        patch.object(client.image, "inspect", return_value=[]),
        watched_pipes(family, release_once_idle),
        observation(POLICY),
    ):
        # A timeout is what makes load() read its pipes without blocking.
        delivered = transfer(client, family, timeout=60)

    assert delivered == DELIVERED[family]
    if os.name == "nt":
        assert set(reports) == {False, True}
    launch, completed = records
    assert isinstance(launch, LaunchRecord)
    assert isinstance(completed, CompletionRecord)
    assert launch.family == completed.family == family
    assert completed.attempt_id == launch.attempt_id
    assert (completed.outcome, completed.stop_reason) == ("success", None)
    assert completed.stdout_bytes == len(BEFORE_PAUSE + AFTER_PAUSE)
    (child,) = children
    assert child.returncode == completed.return_code == 0


@pytest.mark.parametrize("piped_input", [False, True])
def test_client_capture_cap_records_one_response_stop(piped_input: bool) -> None:
    records: list[TelemetryRecord] = []
    client = DockerClient(
        client_call=[sys.executable],
        max_captured_output_bytes=8,
        telemetry_observer=records.append,
    )
    command = [
        *client.docker_cmd,
        "-c",
        "import os; os.write(1,b'secret'); os.write(2,b'xyz')",
    ]
    data = b"" if piped_input else None
    with pytest.raises(ObservationLimitError) as error:
        run(command, input=data)
    assert (error.value.reason, error.value.limit, error.value.measured) == (
        "response",
        8,
        9,
    )
    assert "secret" not in str(error.value) and "secret" not in repr(error.value)
    launch, completion = records
    assert isinstance(launch, LaunchRecord) and isinstance(completion, CompletionRecord)
    assert launch.attempt_id == completion.attempt_id
    assert (completion.outcome, completion.stop_reason) == ("limit", "response")
    assert (completion.stdout_bytes, completion.stderr_bytes) == (6, 3)
    assert completion.return_code is not None

    client.client_config.max_captured_output_bytes = 9
    assert run(command, input=data, return_stderr=True) == ("secret", "xyz")


@pytest.mark.parametrize("close_first", [False, True])
def test_stream_keeps_stop_reason_after_terminal_state_is_cleared(
    close_first: bool,
) -> None:
    records: list[TelemetryRecord] = []
    client = DockerClient(
        client_call=[
            sys.executable,
            "-c",
            rescued(
                "import os,threading; os.write(1,b'overflow'); threading.Event().wait()"
            ),
        ],
        telemetry_observer=records.append,
    )
    policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=1024,
        max_total_stream_bytes=4,
    )
    with observation(policy):
        stream = stream_stdout_and_stderr(client.docker_cmd)
    try:
        assert stream._released.wait(3)
        if close_first:
            stream.close()
        with pytest.raises(ObservationLimitError) as failure:
            next(stream)
        stream.close()
        stream.close()

        assert failure.value.reason == "total_stream"
        launch, completed = records
        assert isinstance(launch, LaunchRecord)
        assert isinstance(completed, CompletionRecord)
        assert completed.attempt_id == launch.attempt_id
        assert (completed.outcome, completed.stop_reason) == ("limit", "total_stream")
        assert completed.return_code == stream._process.returncode
        assert_not_rescued(completed.return_code)
        assert list(stream) == []
        assert not stream._watchdog.is_alive()
        assert all(not thread.is_alive() for thread in stream._threads)
    finally:
        stream._process.kill()
        stream.close()


@pytest.mark.parametrize(
    ("write", "reason"),
    [
        ("os.write(1, b'overflow\\n')", "buffer_output_record"),
        ("os.write(2, b'a\\nb\\nc\\n')", "buffer_stderr_history"),
    ],
)
def test_real_stream_buffer_overflow_is_counted_under_its_own_reason(
    write: str, reason: StopReason
) -> None:
    exporter = BoundedExporter(
        lambda record: None, capacity=4, drop_policy="drop_newest"
    )
    client = DockerClient(
        client_call=[
            sys.executable,
            "-c",
            rescued(f"import os,threading; {write}; threading.Event().wait()"),
        ],
        telemetry_observer=exporter,
    )
    stream = stream_stdout_and_stderr(client.docker_cmd, buffer_bytes=4)
    try:
        assert stream._released.wait(3)
        with pytest.raises(StreamBufferLimitError):
            next(stream)
        stream.close()

        assert_not_rescued(stream._process.returncode)
        counts = exporter.stop_reason_counts
        assert counts[reason] == 1 and sum(counts.values()) == 1
    finally:
        stream._process.kill()
        stream.close()
        exporter.shutdown(flush=False)
