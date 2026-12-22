import subprocess
import sys
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from time import monotonic
from typing import Final, Literal, assert_never
from unittest.mock import patch

import pytest

from pywhales import DockerClient
from pywhales._observation import observation
from pywhales.exceptions import (
    DockerTimeout,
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
type Stop = Literal["command_timeout", "scope_timeout"]
FAMILIES: list[Family] = ["captured", "stream", "archive_load", "archive_save"]
WAITS = "import threading; threading.Event().wait()"
POLICY: Final = InspectionPolicy(
    max_references=1, max_argv_bytes=65536, max_response_bytes=1024
)
STOPPED: Final[dict[Stop, tuple[type[Exception], Outcome]]] = {
    "command_timeout": (DockerTimeout, "timeout"),
    "scope_timeout": (ObservationTimeout, "timeout"),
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


def check_stopped_case(
    family: Family,
    stop: Stop,
    children: list[subprocess.Popen[bytes]],
    *,
    upload: bytes = b"input",
    rescue_after: float = RESCUE_AFTER,
) -> CompletionRecord:
    """Expect ``stop`` to end a stand-in of ``family`` that never reads or writes."""
    records: list[TelemetryRecord] = []
    client = DockerClient(
        client_call=[sys.executable, "-c", rescued(WAITS, after=rescue_after)],
        default_timeout=0.2 if stop == "command_timeout" else None,
        telemetry_observer=records.append,
    )
    error, outcome = STOPPED[stop]
    with (
        patch.object(client.image, "inspect", return_value=[]),
        pytest.raises(error),
        observation(
            POLICY,
            deadline=monotonic() + 0.2 if stop == "scope_timeout" else None,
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
