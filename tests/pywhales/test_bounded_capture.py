import errno
import os
import select
import signal
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import (
    Buffer,
    Callable,
    Generator,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import ExitStack
from contextvars import copy_context
from dataclasses import dataclass, replace
from pathlib import Path
from threading import Barrier, Event, Lock, Thread
from typing import IO, Literal, TypedDict, assert_never, override
from unittest.mock import patch

import pytest

import pywhales._readiness
from pywhales import CancelToken, DockerClient
from pywhales._archive_deadline import ArchiveDeadline
from pywhales._capture_pipes import CapturePipes
from pywhales._observation import (
    ObservationState,
    _ChildReservation,
    get_observation,
    observation,
)
from pywhales._process_stream import ProcessStream
from pywhales._readiness import WakeLatch, wait_ready
from pywhales.client_config import ClientConfig
from pywhales.exceptions import (
    DockerException,
    DockerTimeout,
    NoSuchContainer,
    NoSuchImage,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)
from pywhales.inventory import InspectionPolicy, InventoryRequest, capture_inventory
from pywhales.telemetry import CompletionRecord, LaunchRecord, TelemetryRecord
from pywhales.utils import run, stream_stdout_and_stderr
from tests.pywhales.components.log_cap_fakes import KILLED
from tests.pywhales.process_groups import Grandchild, holder, stdin_from


def policy(response: int = 1024, argv: int = 65536) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1, max_argv_bytes=argv, max_response_bytes=response
    )


class OutputOptions(TypedDict, total=False):
    tty: bool
    capture_stdout: bool
    capture_stderr: bool


class RunOptions(OutputOptions, total=False):
    input: bytes | Iterable[bytes]


def test_combined_streams_at_exact_limit_and_decode() -> None:
    with observation(policy(8)):
        result = run(
            [
                sys.executable,
                "-c",
                "import os; os.write(1,b'ab\\xff\\n'); os.write(2,b'err!')",
            ],
            return_stderr=True,
        )
    assert result == ("ab\ufffd", "err!")


@pytest.mark.parametrize("descriptor", [1, 2])
def test_unterminated_output_over_limit_is_rejected(descriptor: int) -> None:
    with observation(policy(8)), pytest.raises(ObservationLimitError) as failure:
        run([sys.executable, "-c", f"import os; os.write({descriptor}, b'x'*9)"])
    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "response",
        8,
        9,
    )


@pytest.mark.parametrize(("client_cap", "scope_cap"), [(5, 8), (8, 5), (None, 5)])
def test_effective_response_cap_precedes_total_io(
    client_cap: int | None, scope_cap: int
) -> None:
    config = ClientConfig(
        client_call=[sys.executable], max_captured_output_bytes=client_cap
    )
    limits = replace(policy(scope_cap), max_total_io_bytes=5, max_total_stream_bytes=1)
    with observation(limits) as state, pytest.raises(ObservationLimitError) as error:
        run(
            [
                *config.docker_cmd,
                "-c",
                "import os; os.write(1,b'abc'); os.write(2,b'def')",
            ]
        )
    assert (error.value.reason, error.value.limit, error.value.measured) == (
        "response",
        5,
        6,
    )
    assert state.io_accounts[0].consumed == 6
    assert state.stream_accounts[0].consumed == 0


def test_stdout_and_stderr_share_the_budget() -> None:
    with observation(policy(8)), pytest.raises(ObservationLimitError):
        run(
            [
                sys.executable,
                "-c",
                "import os; os.write(1,b'12345'); os.write(2,b'6789')",
            ]
        )


def test_effective_environment_is_checked_before_launch() -> None:
    with (
        observation(policy()),
        pytest.raises(ObservationLimitError) as failure,
    ):
        run([sys.executable, "-c", "pass"], env={"PRIVATE": "secret\0value"})
    assert failure.value.reason == "environment"
    assert "secret" not in str(failure.value)


@pytest.mark.parametrize("layer", ["client", "operation"])
def test_invalid_environment_during_observation_is_safe_and_never_launches(
    layer: str,
) -> None:
    config = ClientConfig(client_call=[sys.executable])
    command = [*config.docker_cmd, "-c", "pass"]
    invalid = {"PRIVATE": "secret\0value"}
    if layer == "client":
        config.environment = invalid
    with (
        patch("pywhales._bounded_capture.subprocess.Popen") as launch,
        observation(policy()),
        pytest.raises(ObservationLimitError) as failure,
    ):
        run(command, env=invalid if layer == "operation" else {})
    assert failure.value.reason == "environment"
    assert "secret" not in "".join(traceback.format_exception(failure.value))
    launch.assert_not_called()


@pytest.mark.parametrize(
    "options",
    [
        {"tty": True},
        {"capture_stdout": False},
        {"capture_stderr": False},
        {"input": b""},
        {"input": ()},
    ],
)
def test_unsupported_modes_fail_before_launch(options: RunOptions) -> None:
    with observation(policy()), pytest.raises(ValueError):
        run(["does-not-exist"], **options)


def test_pre_cancelled_scope_never_launches(tmp_path: Path) -> None:
    marker = tmp_path / "launched"
    cancel = Event()
    with pytest.raises(ObservationCancelled), observation(policy(), cancel=cancel):
        cancel.set()
        run(
            [
                sys.executable,
                "-c",
                "from pathlib import Path; Path(__import__('sys').argv[1]).touch()",
                marker,
            ]
        )
    assert not marker.exists()


def test_expired_scope_never_launches(tmp_path: Path) -> None:
    marker = tmp_path / "launched"
    with pytest.raises(ObservationTimeout), observation(policy(), deadline=0):
        run(
            [
                sys.executable,
                "-c",
                "from pathlib import Path; Path(__import__('sys').argv[1]).touch()",
                marker,
            ]
        )
    assert not marker.exists()


def test_cancellation_interrupts_read_and_reaps_child() -> None:
    cancel = Event()
    processes: list[subprocess.Popen[bytes]] = []
    popen = subprocess.Popen

    def launch(
        args: list[str],
        *,
        stdout: int,
        stderr: int,
        env: Mapping[str, str],
        pass_fds: Sequence[int],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        process = popen(
            args,
            stdout=stdout,
            stderr=stderr,
            env=env,
            pass_fds=pass_fds,
            start_new_session=start_new_session,
        )
        processes.append(process)
        return process

    timer = Thread(target=lambda: (time.sleep(0.3), cancel.set()))
    timer.start()
    try:
        with (
            patch("pywhales._bounded_capture.subprocess.Popen", side_effect=launch),
            pytest.raises(ObservationCancelled),
            observation(policy(), cancel=cancel),
        ):
            run([sys.executable, "-c", "import threading; threading.Event().wait()"])
    finally:
        timer.join()
    assert len(processes) == 1
    process = processes[0]
    assert process.returncode is not None
    assert process.stdout is not None and process.stdout.closed
    assert process.stderr is not None and process.stderr.closed


@pytest.mark.parametrize("selected_first", [True, False])
def test_earliest_deadline_wins(selected_first: bool) -> None:
    expected = DockerTimeout if selected_first else ObservationTimeout
    with (
        pytest.raises(expected),
        observation(
            policy(), deadline=time.monotonic() + (2 if selected_first else 0.2)
        ),
    ):
        run(
            [sys.executable, "-c", "import threading; threading.Event().wait()"],
            timeout=0.2 if selected_first else 2,
        )


@pytest.mark.parametrize("raw", [False, True])
def test_selected_timeout_preserves_partial_output_and_diagnostics(raw: bool) -> None:
    secret = "partial-secret"
    config = ClientConfig(client_call=[sys.executable], raw_diagnostics=raw)
    with pytest.raises(DockerTimeout) as failure, observation(policy()):
        run(
            [
                *config.docker_cmd,
                "-c",
                f"import os,threading; os.write(1,{secret.encode()!r}); threading.Event().wait()",
            ],
            timeout=0.5,
        )
    assert failure.value.stdout == secret
    assert (secret in str(failure.value)) is raw


@pytest.mark.parametrize("raw", [False, True])
def test_failure_preserves_classification_and_diagnostics(raw: bool) -> None:
    secret = "No such container: secret-value"
    config = ClientConfig(client_call=[sys.executable], raw_diagnostics=raw)
    with observation(policy()), pytest.raises(NoSuchContainer) as failure:
        run(
            [
                *config.docker_cmd,
                "-c",
                f"import sys; sys.stderr.write({secret!r}); sys.exit(7)",
            ]
        )
    assert failure.value.stderr == secret
    assert (secret in str(failure.value)) is raw


def test_native_e2big_is_translated_without_cause() -> None:
    with (
        observation(policy()),
        patch(
            "pywhales._bounded_capture.subprocess.Popen",
            side_effect=OSError(errno.E2BIG, "secret"),
        ),
        pytest.raises(ObservationLimitError) as failure,
    ):
        run([sys.executable, "-c", "pass"])
    assert failure.value.reason == "native_argv"
    assert failure.value.__cause__ is None
    assert "secret" not in str(failure.value)


@pytest.mark.skipif(os.name == "nt", reason="POSIX fork and inherited descriptors")
@pytest.mark.parametrize("timeout", [None, 0.1])
def test_scope_deadline_interrupts_descendant_pipe_after_direct_child_exit(
    timeout: float | None,
) -> None:
    release_read, release_write = os.pipe()
    status_read, status_write = os.pipe()
    try:
        code = (
            "import os,sys\n"
            "release,status=map(int,sys.argv[1:])\n"
            "if os.fork()==0:\n"
            " os.write(status,b'R'); os.read(release,1); os._exit(0)\n"
            "os._exit(0)\n"
        )
        with (
            pytest.raises(ObservationTimeout),
            observation(policy(), deadline=time.monotonic() + 0.5),
        ):
            run(
                [sys.executable, "-c", code, release_read, status_write],
                pass_fds=(release_read, status_write),
                timeout=timeout,
            )
        assert os.read(status_read, 1) == b"R"
    finally:
        os.close(release_read)
        os.close(status_write)
        os.close(release_write)
        assert os.read(status_read, 1) == b""
        os.close(status_read)


@dataclass(frozen=True)
class BackgroundCapture:
    """A bounded capture running in its own thread and its eventual outcome."""

    thread: Thread
    outcome: list[str | BaseException]


def capture_in_thread(
    args: Sequence[object],
    *,
    pass_fds: Sequence[int] = (),
    timeout: float | None = None,
    input: bytes | None = None,
    cancel: Event | None = None,
    outer_cancel: Event | None = None,
    observed: bool = True,
) -> BackgroundCapture:
    outcome: list[str | BaseException] = []

    def capture() -> None:
        try:
            with ExitStack() as scopes:
                if observed:
                    if outer_cancel is not None:
                        scopes.enter_context(observation(policy(), cancel=outer_cancel))
                    scopes.enter_context(observation(policy(), cancel=cancel))
                outcome.append(
                    run(args, pass_fds=pass_fds, timeout=timeout, input=input)
                )
        except BaseException as error:
            outcome.append(error)

    thread = Thread(target=capture, daemon=True)
    thread.start()
    return BackgroundCapture(thread, outcome)


@pytest.fixture
def ready_timeouts(monkeypatch: pytest.MonkeyPatch) -> list[float | None]:
    """Record the timeout of every capture wait."""
    timeouts: list[float | None] = []
    ready = CapturePipes.ready

    def record(self: CapturePipes, timeout: float | None) -> list[tuple[int, int]]:
        timeouts.append(timeout)
        return ready(self, timeout)

    monkeypatch.setattr(CapturePipes, "ready", record)
    return timeouts


_CAPTURE_HOLDER = (
    "import os,sys\n"
    "release,status=map(int,sys.argv[1:3])\n"
    "if os.fork()==0:\n"
    " os.write(status,b'R'); os.read(release,1); os._exit(0)\n"
)


@pytest.mark.skipif(os.name == "nt", reason="POSIX descriptors")
@pytest.mark.parametrize("scenario", ["eof_before_exit", "exit_before_eof"])
def test_capture_notices_exit_independently_of_pipe_eof_without_polling(
    scenario: str, ready_timeouts: list[float | None]
) -> None:
    release_read, release_write = os.pipe()
    status_read, status_write = os.pipe()
    eof_first = scenario == "eof_before_exit"
    code = (
        # The child closes both outputs, then lives until released.
        "import os,sys\nrelease,status=map(int,sys.argv[1:3])\n"
        "os.close(1); os.close(2); os.write(status,b'R'); os.read(release,1)\n"
        if eof_first
        # The child exits at once while its descendant holds both outputs.
        else _CAPTURE_HOLDER + "os.write(1,b'done')\nos._exit(0)\n"
    )
    before = set(threading.enumerate())
    try:
        capture = capture_in_thread(
            [sys.executable, "-c", code, release_read, status_write],
            pass_fds=(release_read, status_write),
            timeout=None if eof_first else 0.2,
        )
        assert select.select([status_read], [], [], 3)[0]
        assert os.read(status_read, 1) == b"R"

        # When the selected timeout passes and the state is otherwise idle.
        time.sleep(0.6)
        settled = len(ready_timeouts)
        time.sleep(0.3)

        # Then the capture still waits, untimed and without spinning.
        assert capture.thread.is_alive() and not capture.outcome
        assert len(ready_timeouts) == settled <= 5
        assert ready_timeouts[-1] is None

        # And finishes as soon as the child exits or the descendant lets go.
        os.write(release_write, b"x")
        capture.thread.join(3)
        assert not capture.thread.is_alive()
        assert capture.outcome == ["" if eof_first else "done"]
        assert set(threading.enumerate()) == before
    finally:
        os.write(release_write, b"x")
        for descriptor in (release_read, release_write, status_write):
            os.close(descriptor)
        assert os.read(status_read, 1) == b""
        os.close(status_read)


@pytest.mark.skipif(os.name == "nt", reason="POSIX descriptors")
def test_selected_timeout_waits_for_the_remaining_time_in_one_wait(
    ready_timeouts: list[float | None],
) -> None:
    before = set(threading.enumerate())

    with observation(policy()), pytest.raises(DockerTimeout):
        run(
            [sys.executable, "-c", "import threading; threading.Event().wait()"],
            timeout=0.6,
        )

    assert 1 <= len(ready_timeouts) <= 2
    assert ready_timeouts[0] is not None and 0.3 < ready_timeouts[0] <= 0.6
    assert set(threading.enumerate()) == before


def test_cancel_token_keeps_bounded_waits(ready_timeouts: list[float | None]) -> None:
    cancel = Event()
    capture = capture_in_thread(
        [sys.executable, "-c", "import threading; threading.Event().wait()"],
        cancel=cancel,
    )
    time.sleep(0.3)

    cancel.set()
    capture.thread.join(3)

    assert not capture.thread.is_alive()
    assert isinstance(capture.outcome[0], ObservationCancelled)
    assert ready_timeouts
    assert all(timeout is not None and timeout <= 0.05 for timeout in ready_timeouts)


@pytest.mark.skipif(os.name == "nt", reason="POSIX readiness descriptors")
@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("mode", ["outer", "inner", "mixed"])
def test_cancel_token_wakes_untimed_capture_and_unregisters(
    mode: str,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    outer = CancelToken()
    inner = Event() if mode == "mixed" else CancelToken()
    entered = Event()
    timeouts: list[float | None] = []
    ready = CapturePipes.ready

    def record(self: CapturePipes, timeout: float | None) -> list[tuple[int, int]]:
        timeouts.append(timeout)
        entered.set()
        return ready(self, timeout)

    monkeypatch.setattr(CapturePipes, "ready", record)
    with (
        ExitStack() as cleanup,
        Grandchild() as child,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        capture = capture_in_thread(
            [sys.executable, "-c", holder("os._exit(0)\n"), *child.argv],
            pass_fds=child.fds,
            cancel=inner,
            outer_cancel=outer,
        )
        cleanup.callback(capture.thread.join, 3)
        child.started()
        assert entered.wait(timeout=3)

        (inner if mode == "inner" else outer).set()
        capture.thread.join(timeout=3)
        assert not capture.thread.is_alive(), "cancellation did not wake the selector"
        child.assert_gone()

    assert [type(result) for result in capture.outcome] == [ObservationCancelled]
    assert timeouts
    if mode == "mixed":
        assert all(timeout is not None and timeout <= 0.05 for timeout in timeouts)
    else:
        assert all(timeout is None for timeout in timeouts)
    assert not outer._wakers
    if isinstance(inner, CancelToken):
        assert not inner._wakers
    (process,) = children
    assert_released(process)


def assert_idle_drain_outcome(
    capture: BackgroundCapture,
    exit_code: int,
    records: list[TelemetryRecord],
    children: list[subprocess.Popen[bytes]],
) -> None:
    """Check the leader's status, output, telemetry and cleanup after an abandonment."""
    (result,) = capture.outcome
    if exit_code == 0:
        assert result == "captured"
    else:
        assert isinstance(result, NoSuchContainer)
        assert result.return_code == exit_code
        assert result.stdout == "captured"
        assert result.stderr == "Error: No such container: lost"
    launch, completion = records
    assert isinstance(launch, LaunchRecord) and isinstance(completion, CompletionRecord)
    assert completion.attempt_id == launch.attempt_id
    assert completion.return_code == exit_code and completion.stop_reason is None
    assert completion.outcome == ("success" if exit_code == 0 else "failure")
    (process,) = children
    assert_released(process)


@pytest.mark.skipif(os.name == "nt", reason="POSIX process group and passed fds")
@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("exit_code", [0, 17])
def test_observed_capture_idle_drain_keeps_exit_status_and_output(
    exit_code: int, children: list[subprocess.Popen[bytes]]
) -> None:
    records: list[TelemetryRecord] = []
    client = DockerClient(
        client_call=[sys.executable],
        post_exit_drain_idle_timeout=0.05,
        telemetry_observer=records.append,
    )
    with (
        ExitStack() as cleanup,
        Grandchild() as child,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        script = holder(
            "os.write(1, b'captured')\n"
            "os.write(2, b'Error: No such container: lost')\n"
            f"os._exit({exit_code})\n"
        )
        capture = capture_in_thread(
            [*client.docker_cmd, "-c", script, *child.argv],
            pass_fds=child.fds,
        )
        cleanup.callback(capture.thread.join, 3)
        child.started()
        capture.thread.join(timeout=3)
        assert not capture.thread.is_alive(), "idle drain did not end"
        child.assert_gone()

    assert_idle_drain_outcome(capture, exit_code, records, children)


@pytest.mark.skipif(os.name == "nt", reason="POSIX process group and passed fds")
@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("exit_code", [0, 17])
@pytest.mark.parametrize(
    "branch", ["own_group", "terminal", "terminal_timeout", "terminal_input"]
)
def test_unobserved_capture_idle_drain_keeps_exit_status_and_output(
    branch: Literal["own_group", "terminal", "terminal_timeout", "terminal_input"],
    exit_code: int,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    own_group = branch == "own_group"
    monkeypatch.setattr("pywhales.utils.isolates", lambda *fds, tty=False: own_group)
    records: list[TelemetryRecord] = []
    client = DockerClient(
        client_call=[sys.executable],
        post_exit_drain_idle_timeout=0.05,
        telemetry_observer=records.append,
    )
    with ExitStack() as cleanup, Grandchild() as child:
        script = holder(
            "os.write(1, b'captured')\n"
            "os.write(2, b'Error: No such container: lost')\n"
            f"os._exit({exit_code})\n"
        )
        capture = capture_in_thread(
            [*client.docker_cmd, "-c", script, *child.argv],
            pass_fds=child.fds,
            timeout=30 if branch == "terminal_timeout" else None,
            input=b"go" if branch == "terminal_input" else None,
            observed=False,
        )
        cleanup.callback(capture.thread.join, 3)
        child.started()
        capture.thread.join(timeout=3)
        assert not capture.thread.is_alive(), "idle drain did not end"
        if own_group:
            child.assert_gone()
        else:
            child.assert_alive()

    assert_idle_drain_outcome(capture, exit_code, records, children)


@pytest.mark.skipif(os.name == "nt", reason="POSIX process group and passed fds")
@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("scoped", [False, True])
def test_idle_bound_leaves_descendant_alive_when_pipes_reach_eof(scoped: bool) -> None:
    client = DockerClient(
        client_call=[sys.executable], post_exit_drain_idle_timeout=1e-100
    )
    with (
        ExitStack() as scopes,
        Grandchild() as child,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        if scoped:
            scopes.enter_context(observation(policy()))
        result = run(
            [
                *client.docker_cmd,
                "-c",
                holder("os.write(1, b'done')\nos._exit(0)\n", holds_output=False),
                *child.argv,
            ],
            pass_fds=child.fds,
        )
        assert result == "done"
        child.started()
        child.assert_alive()


def test_capture_helper_start_failure_unwinds_child_and_pipes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    processes: list[subprocess.Popen[bytes]] = []
    popen = subprocess.Popen

    def launch(
        args: list[str],
        *,
        stdout: int,
        stderr: int,
        env: Mapping[str, str],
        pass_fds: Sequence[int],
        start_new_session: bool,
    ) -> subprocess.Popen[bytes]:
        process = popen(
            args,
            stdout=stdout,
            stderr=stderr,
            env=env,
            pass_fds=pass_fds,
            start_new_session=start_new_session,
        )
        processes.append(process)
        return process

    class FailingThread(Thread):
        @override
        def start(self) -> None:
            raise RuntimeError("can't start new thread")

    monkeypatch.setattr(pywhales._readiness, "Thread", FailingThread)
    before = set(threading.enumerate())

    with (
        patch("pywhales._bounded_capture.subprocess.Popen", side_effect=launch),
        observation(policy()),
        pytest.raises(RuntimeError),
    ):
        run([sys.executable, "-c", "import threading; threading.Event().wait()"])

    (process,) = processes
    assert process.returncode == -signal.SIGKILL
    assert process.stdout is not None and process.stdout.closed
    assert process.stderr is not None and process.stderr.closed
    assert set(threading.enumerate()) == before


@pytest.mark.skipif(os.name == "nt", reason="POSIX wake sockets and passed fds")
@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("own_group", [True, False])
@pytest.mark.parametrize("failure", ["wake_socket", "exit_watcher"])
def test_unobserved_capture_setup_failure_kills_the_child_before_reaping_it(
    failure: Literal["wake_socket", "exit_watcher"],
    own_group: bool,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("pywhales.utils.isolates", lambda *fds, tty=False: own_group)
    client = DockerClient(client_call=[sys.executable], max_captured_output_bytes=1024)
    with Grandchild() as child:
        error: Exception

        def fail() -> None:
            # Fail only once the silent launch has a descendant to stop.
            child.started()
            raise error

        match failure:
            case "wake_socket":
                error = OSError(errno.EMFILE, "Too many open files")
                monkeypatch.setattr("pywhales._readiness.socket.socketpair", fail)
            case "exit_watcher":
                error = RuntimeError("can't start new thread")

                class FailingThread(Thread):
                    @override
                    def start(self) -> None:
                        fail()

                monkeypatch.setattr("pywhales._readiness.Thread", FailingThread)
            case unreachable:
                assert_never(unreachable)

        capture = capture_in_thread(
            [*client.docker_cmd, "-c", holder("signal.pause()\n"), *child.argv],
            pass_fds=child.fds,
            input=b"go",
            observed=False,
        )
        capture.thread.join(timeout=10)
        stuck = capture.thread.is_alive()
        if stuck:
            # Bounded rescue: end the child so the blocked caller can finish.
            children[0].kill()
            capture.thread.join(timeout=5)
        assert capture.outcome == [error]
        assert not stuck, "setup failure left the caller waiting for a running child"
        if own_group:
            child.assert_gone()
        else:
            child.assert_alive()

    (process,) = children
    assert process.returncode == -signal.SIGKILL
    assert_released(process)


COUNT_STDIN = "import sys; sys.stdout.write(str(len(sys.stdin.buffer.read())))"
NEVER_READS_STDIN = "import threading; threading.Event().wait()"


def stdin_policy(limit: int, *, response: int = 1024) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=response,
        max_total_stdin_bytes=limit,
    )


def pieces(payload: bytes, size: int) -> Iterator[bytes]:
    for start in range(0, len(payload), size):
        yield payload[start : start + size]


@pytest.fixture
def children() -> Generator[list[subprocess.Popen[bytes]]]:
    """Record scoped captured, stream, and archive children, stdin pipe included."""
    processes: list[subprocess.Popen[bytes]] = []
    popen = subprocess.Popen

    def launch(
        args: list[str],
        *,
        stdout: int,
        stderr: int | None,
        env: Mapping[str, str],
        pass_fds: Sequence[int] = (),
        stdin: int | None = None,
        bufsize: int = -1,
        start_new_session: bool = False,
    ) -> subprocess.Popen[bytes]:
        process = popen(
            args,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            env=env,
            pass_fds=pass_fds,
            bufsize=bufsize,
            start_new_session=start_new_session,
        )
        processes.append(process)
        return process

    with (
        patch("pywhales._bounded_capture.subprocess.Popen", side_effect=launch),
        patch("pywhales.utils.Popen", side_effect=launch),
        patch("pywhales.components.image.cli_wrapper.Popen", side_effect=launch),
    ):
        yield processes


@pytest.fixture
def owned_threads_end() -> Generator[None]:
    """Fail a test that leaves a writer, reaper or watcher thread behind."""
    before = set(threading.enumerate())
    yield
    assert set(threading.enumerate()) - before == set()


def assert_released(process: subprocess.Popen[bytes]) -> None:
    """Check the child was reaped and none of its pipes is left open."""
    assert process.returncode is not None
    assert all(
        pipe.closed
        for pipe in (process.stdin, process.stdout, process.stderr)
        if pipe is not None
    )


@pytest.mark.parametrize("form", ["bytes", "chunks"])
def test_upload_ending_exactly_at_the_budget_succeeds(form: str) -> None:
    payload = b"0123456789"

    with observation(stdin_policy(10)) as state:
        result = run(
            [sys.executable, "-c", COUNT_STDIN],
            input=payload if form == "bytes" else pieces(payload, 3),
        )

    assert result == "10"
    assert state.stdin_accounts[0].consumed == 10


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("form", ["bytes", "chunks"])
def test_upload_past_the_budget_stops_at_the_limit_and_reaps_the_child(
    form: str, children: list[subprocess.Popen[bytes]]
) -> None:
    payload = b"0123456789A"

    with (
        observation(stdin_policy(10)) as state,
        pytest.raises(ObservationLimitError) as failure,
    ):
        run(
            [sys.executable, "-c", COUNT_STDIN],
            input=payload if form == "bytes" else pieces(payload, 4),
        )

    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "total_stdin",
        10,
        11,
    )
    assert state.stdin_accounts[0].consumed == 10
    (child,) = children
    assert_released(child)


@pytest.mark.parametrize("payload", [b"", (), (b"", b"")])
def test_empty_input_sends_eof_and_consumes_nothing(
    payload: bytes | Iterable[bytes],
) -> None:
    with observation(stdin_policy(1)) as state:
        assert run([sys.executable, "-c", COUNT_STDIN], input=payload) == "0"

    assert state.stdin_accounts[0].consumed == 0


def test_input_is_pulled_lazily_and_never_past_the_failing_chunk() -> None:
    pulled: list[int] = []

    def chunks() -> Generator[bytes]:
        for index in range(3):
            pulled.append(index)
            yield b"x" * 6

    with observation(stdin_policy(10)) as state, pytest.raises(ObservationLimitError):
        run([sys.executable, "-c", COUNT_STDIN], input=chunks())

    assert pulled == [0, 1]
    assert state.stdin_accounts[0].consumed == 10


def test_a_failing_producer_surfaces_unchanged_after_the_child_is_reaped(
    children: list[subprocess.Popen[bytes]],
) -> None:
    original = ValueError("private-producer-error")

    def chunks() -> Generator[bytes]:
        yield b"accepted"
        raise original

    with observation(stdin_policy(100)) as state, pytest.raises(ValueError) as raised:
        run([sys.executable, "-c", COUNT_STDIN], input=chunks())

    assert raised.value is original
    assert state.stdin_accounts[0].consumed == 8
    assert_released(children[0])


def test_output_is_drained_while_a_large_upload_is_pending() -> None:
    flood = 1024 * 1024
    upload = b"u" * (512 * 1024)
    code = (
        "import sys\n"
        f"sys.stdout.buffer.write(b'o' * {flood}); sys.stdout.buffer.flush()\n"
        f"sys.stderr.buffer.write(b'e' * {flood}); sys.stderr.buffer.flush()\n"
        "sys.stdout.write(str(len(sys.stdin.buffer.read())))\n"
    )
    scope = InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=4 * flood,
        max_total_stdin_bytes=len(upload),
    )

    # The child fills both output pipes before it reads any input, so a call that
    # finished the upload first would deadlock until the timeout.
    with observation(scope) as state:
        out, err = run(
            [sys.executable, "-c", code],
            input=pieces(upload, 65536),
            return_stderr=True,
            timeout=30,
        )

    assert out == "o" * flood + str(len(upload))
    assert err == "e" * flood
    assert state.stdin_accounts[0].consumed == len(upload)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("stop", ["cancel", "scope_deadline", "timeout"])
def test_a_blocked_upload_stops_on_its_first_stop_and_reaps_the_child(
    stop: str, children: list[subprocess.Popen[bytes]], monkeypatch: pytest.MonkeyPatch
) -> None:
    blocked, cancel = Event(), Event()
    write = os.write

    def watch(fd: int, data: Buffer) -> int:
        try:
            return write(fd, data)
        except BlockingIOError:
            blocked.set()
            raise

    def cancel_once_blocked() -> None:
        if blocked.wait(timeout=10):
            cancel.set()

    monkeypatch.setattr(os, "write", watch)
    payload = b"x" * (4 * 1024 * 1024)
    expected = {
        "cancel": ObservationCancelled,
        "scope_deadline": ObservationTimeout,
        "timeout": DockerTimeout,
    }[stop]
    canceller = Thread(target=cancel_once_blocked) if stop == "cancel" else None
    if canceller is not None:
        canceller.start()
    scopes: list[ObservationState] = []
    try:
        with (
            pytest.raises(expected),
            observation(
                stdin_policy(2 * len(payload)),
                deadline=time.monotonic() + 0.5 if stop == "scope_deadline" else None,
                cancel=cancel if stop == "cancel" else None,
            ) as state,
        ):
            scopes.append(state)
            run(
                [sys.executable, "-c", NEVER_READS_STDIN],
                input=payload,
                timeout=0.5 if stop == "timeout" else None,
            )
    finally:
        if canceller is not None:
            canceller.join(timeout=10)

    assert 0 < scopes[0].stdin_accounts[0].consumed < len(payload)
    assert_released(children[0])


def test_child_exiting_early_keeps_only_the_accepted_input(
    children: list[subprocess.Popen[bytes]],
) -> None:
    payload = b"x" * (2 * 1024 * 1024)

    with observation(stdin_policy(len(payload))) as state:
        result = run(
            [sys.executable, "-c", "import os; os.read(0, 1); print('done')"],
            input=payload,
        )

    assert result == "done"
    assert 0 < state.stdin_accounts[0].consumed < len(payload)
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("layout", ["shared", "nested"])
def test_competing_uploads_charge_every_enclosing_account_and_never_pass_a_limit(
    layout: str,
) -> None:
    gate = Barrier(2)
    outcomes: list[str | BaseException] = []
    inner_totals: list[int] = []

    def upload() -> Iterator[bytes]:
        yield b"a" * 30
        # Both uploads have had their first chunk accepted before either goes on.
        gate.wait(timeout=10)
        yield b"b" * 40

    def compete() -> None:
        try:
            if layout == "nested":
                with observation(stdin_policy(80)) as inner:
                    try:
                        outcomes.append(
                            run([sys.executable, "-c", COUNT_STDIN], input=upload())
                        )
                    finally:
                        inner_totals.append(inner.stdin_accounts[1].consumed)
            else:
                outcomes.append(
                    run([sys.executable, "-c", COUNT_STDIN], input=upload())
                )
        except BaseException as error:
            outcomes.append(error)

    with observation(stdin_policy(100)) as state:
        workers = [Thread(target=copy_context().run, args=(compete,)) for _ in range(2)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
            assert not worker.is_alive()

    # One upload fits whole, the other is cut at the shared limit: none is lost,
    # and no capacity is left reserved by the writer that finished first.
    assert sorted(type(outcome).__name__ for outcome in outcomes) == [
        "ObservationLimitError",
        "str",
    ]
    assert "70" in outcomes
    assert state.stdin_accounts[0].consumed == 100
    if layout == "nested":
        assert sorted(inner_totals) == [30, 70]


def test_stdin_bytes_never_count_against_the_response_budget() -> None:
    scope = InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=1024,
        max_total_response_bytes=10,
        max_total_stdin_bytes=1000,
    )

    with observation(scope) as state:
        result = run(
            [sys.executable, "-c", "import sys; sys.stdin.buffer.read(); print('ok')"],
            input=b"x" * 500,
        )

    assert result == "ok"
    assert state.stdin_accounts[0].consumed == 500
    assert state.response_accounts[0].consumed == 3


@pytest.mark.parametrize(
    "options", [{"tty": True}, {"capture_stdout": False}, {"capture_stderr": False}]
)
def test_a_stdin_budget_keeps_the_tty_and_uncaptured_output_refusals(
    options: OutputOptions,
) -> None:
    with (
        patch("pywhales._bounded_capture.subprocess.Popen") as launch,
        observation(stdin_policy(10)),
        pytest.raises(ValueError),
    ):
        run(["does-not-exist"], input=b"x", **options)

    launch.assert_not_called()


def test_a_stopped_scope_launches_nothing_and_never_pulls_input() -> None:
    pulled: list[int] = []
    cancel = Event()

    def chunks() -> Generator[bytes]:
        pulled.append(1)
        yield b"x"

    with (
        patch("pywhales._bounded_capture.subprocess.Popen") as launch,
        pytest.raises(ObservationCancelled),
        observation(stdin_policy(10), cancel=cancel),
    ):
        cancel.set()
        run([sys.executable, "-c", COUNT_STDIN], input=chunks())

    launch.assert_not_called()
    assert pulled == []


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("failure", ["spawn", "exit", "response"])
def test_launch_reservation_is_not_refunded_after_failure(
    failure: str, children: list[subprocess.Popen[bytes]], tmp_path: Path
) -> None:
    command = {
        "spawn": [str(tmp_path / "missing-cli")],
        "exit": [sys.executable, "-c", "raise SystemExit(7)"],
        "response": [sys.executable, "-c", "print('x' * 20)"],
    }[failure]
    expected = {
        "spawn": FileNotFoundError,
        "exit": DockerException,
        "response": ObservationLimitError,
    }[failure]
    with observation(
        replace(policy(8), max_total_launch_attempts=1, max_concurrent_children=1)
    ) as state:
        with pytest.raises(expected):
            run(command)
        with pytest.raises(ObservationLimitError) as refused:
            run([sys.executable, "-c", "pass"])
        assert refused.value.reason == "total_launch_attempts"
        assert state.launch_accounts[0].consumed == 1
        assert state.child_accounts[0].consumed == 0

    assert len(children) == (0 if failure == "spawn" else 1)
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_interrupted_child_is_reaped_without_refunding_its_launch(
    children: list[subprocess.Popen[bytes]], monkeypatch: pytest.MonkeyPatch
) -> None:
    cancel = Event()
    ready = CapturePipes.ready

    def cancel_when_ready(
        self: CapturePipes, timeout: float | None
    ) -> list[tuple[int, int]]:
        result = ready(self, timeout)
        if result:
            cancel.set()
        return result

    monkeypatch.setattr(CapturePipes, "ready", cancel_when_ready)
    with observation(
        replace(policy(), max_total_launch_attempts=1), cancel=cancel
    ) as state:
        with pytest.raises(ObservationCancelled):
            run(
                [
                    sys.executable,
                    "-c",
                    "import threading; print('ready', flush=True); threading.Event().wait()",
                ]
            )
        cancel.clear()
        with pytest.raises(ObservationLimitError) as refused:
            run([sys.executable, "-c", "pass"])
        assert refused.value.reason == "total_launch_attempts"
        assert state.launch_accounts[0].consumed == 1

    assert len(children) == 1
    assert_released(children[0])


ARCHIVE_CLI = """
import json, sys
if sys.argv[1:3] == ['image', 'inspect']:
    print(json.dumps([{'Id': value} for value in sys.argv[3:]]))
elif sys.argv[1:3] == ['image', 'load']:
    sys.stdin.buffer.read()
    print('Loaded image: sample')
elif sys.argv[1:3] == ['image', 'save']:
    sys.stdout.buffer.write(b'archive')
else:
    print('stream')
"""


@pytest.mark.usefixtures("owned_threads_end")
def test_real_captured_stream_and_archive_children_share_one_launch_budget(
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = DockerClient(client_call=[sys.executable, "-c", ARCHIVE_CLI])
    bounds = replace(
        policy(),
        max_total_launch_attempts=5,
        max_total_stdin_bytes=1024,
        max_concurrent_children=1,
    )
    with observation(bounds) as state:
        assert run(client.docker_cmd) == "stream"
        with stream_stdout_and_stderr(client.docker_cmd) as stream:
            assert list(stream) == [("stdout", b"stream\n")]
        saved = client.image.save("sha256:" + "a" * 64)
        assert state.launch_accounts[0].consumed == 3
        assert client.image.load(b"archive") == ["sample"]
        assert b"".join(saved) == b"archive"
        with pytest.raises(ObservationLimitError) as refused:
            run(client.docker_cmd)
        assert refused.value.reason == "total_launch_attempts"
        assert state.launch_accounts[0].consumed == 5
        assert state.child_accounts[0].consumed == 0
    assert len(children) == 5
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("same_scope", [True, False])
def test_lazy_save_charges_eager_inspect_then_first_iteration_scope(
    children: list[subprocess.Popen[bytes]], same_scope: bool
) -> None:
    client = DockerClient(client_call=[sys.executable, "-c", ARCHIVE_CLI])
    bounds = replace(policy(), max_total_launch_attempts=1, max_concurrent_children=1)
    with observation(bounds) as creator:
        saved = client.image.save("sha256:" + "a" * 64)
        assert isinstance(saved, Generator)
        assert creator.launch_accounts[0].consumed == 1
        if same_scope:
            with pytest.raises(ObservationLimitError) as refused:
                next(saved)
            assert refused.value.reason == "total_launch_attempts"
    if not same_scope:
        with observation(bounds) as iterator:
            assert b"".join(saved) == b"archive"
            assert iterator.launch_accounts[0].consumed == 1
        assert creator.launch_accounts[0].consumed == 1
    assert len(children) == (1 if same_scope else 2)
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_copied_contexts_compete_for_shared_child_slots_and_reuse_after_close(
    children: list[subprocess.Popen[bytes]],
) -> None:
    start = Barrier(6)
    outcomes: list[ProcessStream | BaseException] = []
    bounds = replace(policy(), max_concurrent_children=2, max_total_launch_attempts=3)

    def launch() -> None:
        try:
            with observation(replace(bounds, max_concurrent_children=1)):
                start.wait(timeout=5)
                outcomes.append(
                    stream_stdout_and_stderr(
                        [
                            sys.executable,
                            "-c",
                            "import threading; threading.Event().wait()",
                        ]
                    )
                )
        except BaseException as error:
            outcomes.append(error)

    with observation(bounds) as state:
        workers = [Thread(target=copy_context().run, args=(launch,)) for _ in range(6)]
        streams: list[ProcessStream] = []
        try:
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join(timeout=5)
                assert not worker.is_alive()
            streams = [value for value in outcomes if isinstance(value, ProcessStream)]
            failures = [value for value in outcomes if isinstance(value, BaseException)]
            assert len(streams) == 2
            assert len(failures) == 4
            assert all(
                isinstance(error, ObservationLimitError)
                and error.reason == "concurrent_children"
                for error in failures
            )
            assert state.child_accounts[0].consumed == 2
            assert state.launch_accounts[0].consumed == 2
            streams[0].close()
            streams[0].close()
            assert state.child_accounts[0].consumed == 1
            assert run([sys.executable, "-c", "print('reused')"]) == "reused"
            assert state.launch_accounts[0].consumed == 3
            assert state.child_accounts[0].consumed == 1
        finally:
            for stream in streams:
                stream.close()
        assert state.child_accounts[0].consumed == 0
    assert len(children) == 3
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_capture_returns_child_slot_while_pipe_drain_is_paused(
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reaped, drain = Event(), Event()
    released = _ChildReservation.release
    ready = CapturePipes.ready
    outcomes: list[str | BaseException] = []

    def release(self: _ChildReservation) -> None:
        released(self)
        reaped.set()

    def paused(self: CapturePipes, timeout: float | None) -> list[tuple[int, int]]:
        if threading.current_thread() is worker:
            assert drain.wait(timeout=5)
        return ready(self, timeout)

    def capture() -> None:
        try:
            outcomes.append(run([sys.executable, "-c", "print('buffered')"]))
        except BaseException as error:
            outcomes.append(error)

    monkeypatch.setattr(_ChildReservation, "release", release)
    monkeypatch.setattr(CapturePipes, "ready", paused)
    with observation(replace(policy(), max_concurrent_children=1)) as state:
        worker = Thread(target=copy_context().run, args=(capture,))
        worker.start()
        try:
            assert reaped.wait(timeout=5)
            assert worker.is_alive()
            assert state.child_accounts[0].consumed == 0
            assert run([sys.executable, "-c", "print('reused')"]) == "reused"
        finally:
            drain.set()
            worker.join(timeout=5)
        assert not worker.is_alive()
        assert outcomes == ["buffered"]
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_stream_returns_child_slot_with_a_saturated_undrained_queue(
    children: list[subprocess.Popen[bytes]],
) -> None:
    with observation(replace(policy(), max_concurrent_children=1)) as state:
        with stream_stdout_and_stderr(
            [sys.executable, "-c", "import os; os.write(1, b'a\\nb\\nc\\n')"],
            buffer_bytes=2,
        ) as stream:
            stream._reaper.join(timeout=5)
            assert not stream._reaper.is_alive()
            assert state.child_accounts[0].consumed == 0
            assert not stream._released.is_set()
            assert run([sys.executable, "-c", "print('reused')"]) == "reused"
            assert list(stream) == [
                ("stdout", b"a\n"),
                ("stdout", b"b\n"),
                ("stdout", b"c\n"),
            ]
        assert state.child_accounts[0].consumed == 0
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_archive_load_releases_before_a_stalled_input_producer_finishes(
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered, resume, reaped = Event(), Event(), Event()
    released = _ChildReservation.release
    outcomes: list[list[str] | BaseException] = []

    def release(self: _ChildReservation) -> None:
        released(self)
        reaped.set()

    def chunks() -> Iterator[bytes]:
        entered.set()
        assert resume.wait(timeout=5)
        yield b""

    client = DockerClient(
        client_call=[sys.executable, "-c", "print('Loaded image: sample')"]
    )

    def load() -> None:
        try:
            outcomes.append(client.image.load(chunks()))
        except BaseException as error:
            outcomes.append(error)

    monkeypatch.setattr(_ChildReservation, "release", release)
    with observation(replace(policy(), max_concurrent_children=1)) as state:
        worker = Thread(target=copy_context().run, args=(load,))
        worker.start()
        try:
            assert entered.wait(timeout=5)
            assert reaped.wait(timeout=5)
            assert worker.is_alive()
            assert state.child_accounts[0].consumed == 0
            assert run([sys.executable, "-c", "print('reused')"]) == "reused"
        finally:
            resume.set()
            worker.join(timeout=5)
        assert not worker.is_alive()
        assert outcomes == [["sample"]]
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_lazy_save_releases_at_reap_before_resume_and_close_never_releases_twice(
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reaped = Event()
    owners: list[ArchiveDeadline] = []
    publish = ArchiveDeadline._publish_exit

    def publish_exit(self: ArchiveDeadline) -> None:
        publish(self)
        owners.append(self)
        reaped.set()

    monkeypatch.setattr(ArchiveDeadline, "_publish_exit", publish_exit)
    client = DockerClient(client_call=[sys.executable, "-c", ARCHIVE_CLI])
    bounds = replace(policy(), max_concurrent_children=1, max_total_launch_attempts=3)
    with observation(bounds) as creator:
        saved = client.image.save("sha256:" + "a" * 64)
        assert isinstance(saved, Generator)
        assert creator.launch_accounts[0].consumed == 1
        assert creator.child_accounts[0].consumed == 0
    with observation(bounds) as iterator:
        try:
            assert next(saved) == b"archive"
            assert reaped.wait(timeout=5)
            assert iterator.child_accounts[0].consumed == 0
            assert iterator.launch_accounts[0].consumed == 1
            assert creator.launch_accounts[0].consumed == 1
            assert owners[0]._scope is iterator
            assert owners[0]._reaper is not None
            assert owners[0]._remaining() is None
            with stream_stdout_and_stderr(
                [sys.executable, "-c", "import threading; threading.Event().wait()"]
            ):
                saved.close()
                saved.close()
                assert iterator.child_accounts[0].consumed == 1
        finally:
            saved.close()
        assert iterator.child_accounts[0].consumed == 0
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(
    "family", ["captured", "stream", "archive_load", "archive_save"]
)
@pytest.mark.parametrize("ending", ["spawn", "setup", "exit", "cancel", "timeout"])
def test_terminal_child_paths_return_capacity_without_refunding_attempts(
    family: Literal["captured", "stream", "archive_load", "archive_save"],
    ending: str,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cancel = Event()
    code = (
        "raise SystemExit(7)"
        if ending == "exit"
        else "import os, threading; os.write(1,b'ready\\n'); threading.Event().wait()"
    )
    client = DockerClient(client_call=[sys.executable, "-c", code])
    bounds = replace(
        policy(),
        max_concurrent_children=1,
        max_total_launch_attempts=2,
        max_total_stdin_bytes=1024,
    )
    timeout = 0.2 if ending == "timeout" else None
    ready = CapturePipes.ready

    def cancel_on_output(
        self: CapturePipes,
        remaining: float | None,
    ) -> list[tuple[int, int]]:
        result = ready(self, remaining)
        if result:
            cancel.set()
        return result

    def chunks() -> Iterator[bytes]:
        if ending == "cancel":
            cancel.set()
        yield b"archive"

    def execute() -> None:
        match family:
            case "captured":
                run(client.docker_cmd, timeout=timeout)
            case "stream":
                with stream_stdout_and_stderr(
                    client.docker_cmd, timeout=timeout
                ) as stream:
                    for _ in stream:
                        if ending == "cancel":
                            cancel.set()
            case "archive_load":
                client.image.load(chunks(), timeout=timeout)
            case "archive_save":
                saved = client.image.save("sample", timeout=timeout)
                assert isinstance(saved, Generator)
                try:
                    for _ in saved:
                        if ending == "cancel":
                            cancel.set()
                finally:
                    saved.close()
            case unreachable:
                assert_never(unreachable)

    expected = {
        "spawn": FileNotFoundError,
        "setup": RuntimeError,
        "exit": DockerException,
        "cancel": ObservationCancelled,
        "timeout": DockerTimeout,
    }[ending]
    with observation(bounds, cancel=cancel) as state:
        with ExitStack() as patches:
            patches.enter_context(
                patch.object(client.image, "inspect", return_value=[])
            )
            if ending == "spawn":
                target = {
                    "captured": "pywhales._bounded_capture.subprocess.Popen",
                    "stream": "pywhales.utils.Popen",
                    "archive_load": "pywhales.components.image.cli_wrapper.Popen",
                    "archive_save": "pywhales.components.image.cli_wrapper.Popen",
                }[family]
                patches.enter_context(patch(target, side_effect=FileNotFoundError))
            if ending == "setup":
                target = {
                    "captured": "pywhales._bounded_capture.watch_exit",
                    "stream": "pywhales.utils.ProcessStream",
                    "archive_load": "pywhales.components.image.cli_wrapper.ArchiveDeadline",
                    "archive_save": "pywhales.components.image.cli_wrapper.ArchiveDeadline",
                }[family]
                patches.enter_context(patch(target, side_effect=RuntimeError("setup")))
            if ending == "cancel" and family == "captured":
                monkeypatch.setattr(CapturePipes, "ready", cancel_on_output)
            try:
                with pytest.raises(expected):
                    execute()
            finally:
                cancel.clear()
                monkeypatch.setattr(CapturePipes, "ready", ready)
        assert state.child_accounts[0].consumed == 0
        assert state.launch_accounts[0].consumed == 1
        for child in children:
            assert_released(child)
        assert run([sys.executable, "-c", "print('reused')"]) == "reused"
        assert state.child_accounts[0].consumed == 0
        assert state.launch_accounts[0].consumed == 2
    assert len(children) == (1 if ending == "spawn" else 2)
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(
    ("family", "fail_at"),
    [
        ("captured", 1),
        ("stream", 1),
        ("stream", 2),
        ("stream", 3),
        ("stream", 4),
        ("archive_load", 1),
        ("archive_load", 2),
        ("archive_save", 1),
        ("archive_save", 2),
        ("archive_save", 3),
        ("archive_load", 0),
        ("archive_save", 0),
    ],
)
def test_partial_worker_and_pipe_setup_failure_reaps_before_returning_capacity(
    family: str,
    fail_at: int,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    starts = 0
    start = Thread.start

    def failing_start(self: Thread) -> None:
        nonlocal starts
        starts += 1
        if starts == fail_at:
            raise RuntimeError("thread setup")
        start(self)

    def failing_blocking(fd: int, blocking: bool) -> None:
        raise RuntimeError("pipe setup")

    client = DockerClient(
        client_call=[sys.executable, "-c", "import threading; threading.Event().wait()"]
    )
    bounds = replace(policy(), max_concurrent_children=1, max_total_launch_attempts=2)
    with observation(bounds) as state:
        with monkeypatch.context() as setup:
            setup.setattr(Thread, "start", failing_start)
            if fail_at == 0:
                setup.setattr(os, "set_blocking", failing_blocking)
            with (
                patch.object(client.image, "inspect", return_value=[]),
                pytest.raises(RuntimeError),
            ):
                if family == "captured":
                    run(client.docker_cmd)
                elif family == "stream":
                    stream_stdout_and_stderr(client.docker_cmd)
                elif family == "archive_load":
                    client.image.load(b"archive", timeout=30)
                else:
                    next(client.image.save("sample", timeout=30))
        assert state.child_accounts[0].consumed == 0
        assert state.launch_accounts[0].consumed == 1
        assert len(children) == 1
        assert_released(children[0])
        assert run([sys.executable, "-c", "print('reused')"]) == "reused"
        assert state.child_accounts[0].consumed == 0
        assert state.launch_accounts[0].consumed == 2
    for child in children:
        assert_released(child)


@pytest.mark.skipif(os.name == "nt", reason="POSIX descriptors")
@pytest.mark.usefixtures("owned_threads_end")
def test_output_eof_does_not_return_capacity_before_child_reap(
    children: list[subprocess.Popen[bytes]],
) -> None:
    gate_read, gate_write = os.pipe()
    ready_read, ready_write = os.pipe()
    try:
        bounds = replace(
            policy(), max_concurrent_children=1, max_total_launch_attempts=2
        )
        with (
            observation(bounds) as state,
            stream_stdout_and_stderr(
                [
                    sys.executable,
                    "-c",
                    "import os,sys; os.close(1); os.close(2); "
                    "os.write(int(sys.argv[2]),b'R'); os.read(int(sys.argv[1]),1)",
                    gate_read,
                    ready_write,
                ],
                pass_fds=(gate_read, ready_write),
            ) as stream,
        ):
            assert select.select([ready_read], [], [], 5)[0]
            assert os.read(ready_read, 1) == b"R"
            for reader in stream._threads:
                reader.join(timeout=5)
                assert not reader.is_alive()
            assert state.child_accounts[0].consumed == 1
            with pytest.raises(ObservationLimitError) as refused:
                run([sys.executable, "-c", "pass"])
            assert refused.value.reason == "concurrent_children"
            assert state.launch_accounts[0].consumed == 1
            os.write(gate_write, b"X")
            stream._reaper.join(timeout=5)
            assert not stream._reaper.is_alive()
            assert state.child_accounts[0].consumed == 0
            assert run([sys.executable, "-c", "print('reused')"]) == "reused"
    finally:
        for fd in (gate_read, gate_write, ready_read, ready_write):
            os.close(fd)
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_inventory_plan_does_not_reserve_child_slots_for_sequential_chunks(
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = DockerClient(client_call=[sys.executable, "-c", ARCHIVE_CLI])
    bounds = replace(policy(), max_concurrent_children=1, max_total_launch_attempts=3)
    references = tuple("sha256:" + value * 64 for value in "abc")
    with observation(bounds) as state:
        snapshot = capture_inventory(
            [
                InventoryRequest(
                    kind="image",
                    references=references,
                    client_config=client.client_config,
                )
            ],
            policy=bounds,
        )
        assert tuple(record.id for record in snapshot.records) == references
        assert state.launch_accounts[0].consumed == 3
        assert state.child_accounts[0].consumed == 0
        assert capture_inventory((), policy=bounds).records == ()
    assert len(children) == 3
    for child in children:
        assert_released(child)


ECHO_STDIN = "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read())"
CONTENTION_CLI = """
import os, sys
if sys.argv[1:3] == ['image', 'load']:
    sys.stdin.buffer.read()
else:
    os.write(1, b'abcd')
"""


def aggregate_policy(limit: int, *, stdin: int = 1 << 22) -> InspectionPolicy:
    return replace(stdin_policy(stdin), max_total_io_bytes=limit)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(("limit", "fits"), [(20, True), (19, False)])
def test_uploaded_input_and_output_share_one_aggregate_to_the_exact_byte(
    limit: int, fits: bool, children: list[subprocess.Popen[bytes]]
) -> None:
    with observation(aggregate_policy(limit)) as state:
        if fits:
            assert (
                run([sys.executable, "-c", ECHO_STDIN], input=b"0123456789")
                == "0123456789"
            )
        else:
            with pytest.raises(ObservationLimitError) as failure:
                run([sys.executable, "-c", ECHO_STDIN], input=b"0123456789")
            assert (
                failure.value.reason,
                failure.value.limit,
                failure.value.measured,
            ) == ("total_io", 19, 20)

    assert state.stdin_accounts[0].consumed == 10
    assert state.io_accounts[0].consumed == 20
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
def test_an_upload_stops_at_the_aggregate_limit_and_reaps_a_child_that_never_reads(
    children: list[subprocess.Popen[bytes]],
) -> None:
    with (
        observation(aggregate_policy(1000)) as state,
        pytest.raises(ObservationLimitError) as failure,
    ):
        run([sys.executable, "-c", NEVER_READS_STDIN], input=b"x" * 5000)

    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "total_io",
        1000,
        1001,
    )
    assert state.stdin_accounts[0].consumed == state.io_accounts[0].consumed == 1000
    assert_released(children[0])


def test_the_aggregate_counts_only_input_a_partial_pipe_accepted() -> None:
    payload = b"x" * (2 * 1024 * 1024)

    with observation(aggregate_policy(len(payload) + 100)) as state:
        result = run(
            [sys.executable, "-c", "import os; os.read(0, 1); print('done')"],
            input=payload,
        )

    accepted = state.stdin_accounts[0].consumed
    assert result == "done"
    assert 0 < accepted < len(payload)
    assert state.io_accounts[0].consumed == accepted + len("done\n")


def recording_owner(
    owners: list[ArchiveDeadline], *, reaped: bool = False
) -> type[ArchiveDeadline]:
    class RecordingOwner(ArchiveDeadline):
        def __init__(
            self,
            process: subprocess.Popen[bytes],
            command: list[str],
            deadline: float | None,
            *,
            raw: bool,
            observation: ObservationState | None = None,
            reservation: _ChildReservation | None = None,
        ) -> None:
            if reaped:
                process.wait(timeout=3)
            super().__init__(
                process,
                command,
                deadline,
                raw=raw,
                observation=observation,
                reservation=reservation,
            )
            owners.append(self)

    return RecordingOwner


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(("limit", "fits"), [(28, True), (27, False)])
def test_archive_upload_and_reads_share_the_aggregate_to_the_exact_byte(
    limit: int, fits: bool, children: list[subprocess.Popen[bytes]]
) -> None:
    client = DockerClient(client_call=[sys.executable, "-c", ARCHIVE_CLI])

    with observation(aggregate_policy(limit)) as state:
        if fits:
            assert client.image.load(b"archive") == ["sample"]
        else:
            with pytest.raises(ObservationLimitError) as failure:
                client.image.load(b"archive")
            assert (
                failure.value.reason,
                failure.value.limit,
                failure.value.measured,
            ) == ("total_io", 27, 28)

    assert state.io_accounts[0].consumed == 28
    assert state.stdin_accounts[0].consumed == 7
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
def test_archive_load_keeps_charging_after_its_aggregate_only_scope_exits(
    children: list[subprocess.Popen[bytes]],
) -> None:
    owners: list[ArchiveDeadline] = []
    seen: list[ObservationState | None] = []
    scopes = ExitStack()
    state = scopes.enter_context(observation(replace(policy(), max_total_io_bytes=10)))
    client = DockerClient(client_call=[sys.executable, "-c", ARCHIVE_CLI])

    def chunks() -> Iterator[bytes]:
        assert not state.io_accounts[0].lock.locked()
        yield b"abcd"
        scopes.close()
        seen.append(get_observation())
        assert not state.io_accounts[0].lock.locked()
        yield b"efghijk"

    try:
        with (
            patch(
                "pywhales.components.image.cli_wrapper.ArchiveDeadline",
                recording_owner(owners),
            ),
            pytest.raises(ObservationLimitError) as failure,
        ):
            client.image.load(chunks())
    finally:
        scopes.close()

    (owner,) = owners
    assert seen == [None]
    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "total_io",
        10,
        11,
    )
    assert state.io_accounts[0].consumed == 10
    assert owner._scope is state and owner._reaper is not None
    assert owner._remaining() is None
    assert owner.process.returncode is not None and not owner.thread.is_alive()
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
def test_archive_save_ending_exactly_at_the_aggregate_succeeds_with_no_lock_held() -> (
    None
):
    client = DockerClient(
        client_call=[sys.executable, "-c", "import os; os.write(1,b'first\\n')"]
    )
    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(aggregate_policy(6)) as state,
    ):
        archive = client.image.save("sample")
        chunks = []
        for chunk in archive:
            # Caller code between yields never runs under an accounting lock.
            assert not state.io_accounts[0].lock.locked()
            chunks.append(chunk)

    assert chunks == [b"first\n"]
    assert state.io_accounts[0].consumed == 6


@pytest.mark.usefixtures("owned_threads_end")
def test_archive_save_overflow_reaps_the_child_and_never_charges_its_drain() -> None:
    owners: list[ArchiveDeadline] = []
    client = DockerClient(
        client_call=[
            sys.executable,
            "-c",
            "import os,threading; os.write(1,b'x'*100); threading.Event().wait()",
        ]
    )
    with (
        patch.object(client.image, "inspect", return_value=[]),
        patch(
            "pywhales.components.image.cli_wrapper.ArchiveDeadline",
            recording_owner(owners),
        ),
        observation(aggregate_policy(10)) as state,
    ):
        archive = client.image.save("sample")
        with pytest.raises(ObservationLimitError) as failure:
            next(archive)
        assert list(archive) == []

    (owner,) = owners
    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "total_io",
        10,
        11,
    )
    # The watchdog drained the other 89 bytes for telemetry without charging them.
    assert (state.io_accounts[0].consumed, owner.stdout_bytes) == (11, 100)
    assert owner.process.returncode is not None and not owner.thread.is_alive()


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("diagnostics", [None, 4])
def test_archive_stream_budget_wins_a_same_read_tie_with_the_aggregate(
    diagnostics: int | None,
) -> None:
    client = DockerClient(
        client_call=[
            sys.executable,
            "-c",
            "import os,threading; os.write(1,b'x'*100); threading.Event().wait()",
        ]
    )
    bounds = replace(
        policy(),
        max_total_stream_bytes=5,
        max_total_io_bytes=5,
        max_total_archive_stderr_bytes=diagnostics,
    )
    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(bounds) as state,
        pytest.raises(ObservationLimitError) as failure,
    ):
        next(client.image.save("sample"))

    assert (failure.value.reason, failure.value.limit) == ("total_stream", 5)
    assert state.stream_accounts[0].consumed == state.io_accounts[0].consumed == 6


LOAD_SAMPLE = "import sys; sys.stdin.buffer.read(); print('Loaded image: sample')"
LOAD_SAMPLE_AND_LINGER = (
    "import sys, time; sys.stdin.buffer.read(); "
    "print('Loaded image: sample', flush=True); time.sleep(5)"
)
FLOOD_AND_LINGER = "import os, time; os.write(1, b'x' * 100); time.sleep(5)"
GATED_BURST = (
    "import os, sys; os.write(1, b'abc\\n'); "
    "sys.stdin.buffer.read(1); os.write(1, b'x' * 100)"
)


def load_client(code: str, cap: int | None) -> DockerClient:
    return DockerClient(
        client_call=[sys.executable, "-c", code], max_captured_output_bytes=cap
    )


def enter_load_scope(stack: ExitStack, mode: str) -> None:
    if mode == "scoped":
        stack.enter_context(observation(policy()))
    elif mode == "diagnostic":
        stack.enter_context(observation(diagnostic_policy(64)))


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("mode", ["no-deadline", "unobserved", "scoped", "diagnostic"])
@pytest.mark.parametrize(("cap", "fits"), [(21, True), (20, False)])
def test_archive_load_output_passes_the_client_cap_by_exactly_one_byte(
    mode: str, cap: int, fits: bool, children: list[subprocess.Popen[bytes]]
) -> None:
    client = load_client(LOAD_SAMPLE if fits else LOAD_SAMPLE_AND_LINGER, cap)
    timeout = None if mode == "no-deadline" else 10

    with ExitStack() as stack:
        enter_load_scope(stack, mode)
        if fits:
            assert client.image.load(b"archive", timeout=timeout) == ["sample"]
        else:
            with pytest.raises(ObservationLimitError) as failure:
                client.image.load(b"archive", timeout=timeout)
            assert (
                failure.value.reason,
                failure.value.limit,
                failure.value.measured,
            ) == ("response", cap, cap + 1)

    assert_released(children[0])
    assert children[0].returncode == (0 if fits else KILLED)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("binding", [False, True], ids=["response-only", "binding"])
@pytest.mark.parametrize(
    ("cap", "scope_limit", "effective"), [(64, 8, 8), (5, 1024, 5)]
)
def test_archive_load_stops_at_the_tighter_of_the_client_cap_and_the_scope_limit(
    cap: int,
    scope_limit: int,
    effective: int,
    binding: bool,
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = load_client(LOAD_SAMPLE_AND_LINGER, cap)
    scope = policy(response=scope_limit)
    if binding:
        scope = replace(scope, max_total_stream_bytes=10_000)

    with observation(scope), pytest.raises(ObservationLimitError) as failure:
        client.image.load(b"archive", timeout=10)

    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "response",
        effective,
        effective + 1,
    )
    assert_released(children[0])
    assert children[0].returncode == KILLED


@pytest.mark.usefixtures("owned_threads_end")
def test_archive_load_cap_is_snapshotted_before_any_input_is_pulled(
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = load_client(LOAD_SAMPLE_AND_LINGER, 20)

    def chunks() -> Iterator[bytes]:
        client.client_config.max_captured_output_bytes = None
        yield b"archive"

    with pytest.raises(ObservationLimitError) as failure:
        client.image.load(chunks(), timeout=10)

    assert (failure.value.limit, failure.value.measured) == (20, 21)
    assert_released(children[0])


def test_archive_load_without_a_client_cap_stays_outside_the_scope_limit() -> None:
    client = load_client(LOAD_SAMPLE, None)

    with observation(policy(response=5)):
        assert client.image.load(b"archive") == ["sample"]


def test_archive_load_under_the_client_cap_never_charges_total_response() -> None:
    client = load_client(LOAD_SAMPLE, 1024)

    with observation(replace(policy(), max_total_response_bytes=1)) as state:
        assert client.image.load(b"archive") == ["sample"]

    assert state.response_accounts[0].consumed == 0


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("diagnostics", [None, 4])
@pytest.mark.parametrize(
    "bounds", [{"max_total_stream_bytes": 5}, {"max_total_io_bytes": 5}]
)
def test_archive_load_response_limit_wins_a_same_read_tie_with_scope_budgets(
    bounds: dict[str, int], diagnostics: int | None
) -> None:
    client = load_client(FLOOD_AND_LINGER, 5)
    scope = replace(policy(), max_total_archive_stderr_bytes=diagnostics, **bounds)

    with observation(scope) as state, pytest.raises(ObservationLimitError) as failure:
        client.image.load(b"", timeout=10)

    assert (failure.value.reason, failure.value.limit) == ("response", 5)
    assert [
        account.consumed for account in (*state.stream_accounts, *state.io_accounts)
    ] == [6]


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("diagnostics", [None, 4])
def test_archive_load_reads_one_byte_past_the_client_cap_and_no_more(
    diagnostics: int | None,
) -> None:
    client = load_client(FLOOD_AND_LINGER, 5)
    scope = replace(
        policy(),
        max_total_stream_bytes=10_000,
        max_total_archive_stderr_bytes=diagnostics,
    )

    with observation(scope) as state, pytest.raises(ObservationLimitError):
        client.image.load(b"", timeout=10)

    assert [account.consumed for account in state.stream_accounts] == [6]


def test_archive_owner_cuts_every_read_by_the_bytes_already_counted() -> None:
    command = [sys.executable, "-c", GATED_BURST]
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0
    ) as process:
        assert process.stdin is not None and process.stdout is not None
        owner = ArchiveDeadline(process, command, None, raw=False, response_limit=8)
        try:
            assert owner.read(process.stdout) == b"abc\n"
            owner.write(process.stdin, b"go")
            process.stdin.close()
            with pytest.raises(ObservationLimitError) as failure:
                owner.read(process.stdout)
        finally:
            owner.close()

    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "response",
        8,
        9,
    )
    # The second read asks for the 5 bytes the cap still allows, not for 9.
    assert owner.stdout_bytes == 9
    assert_released(process)


def test_archive_save_payload_is_never_capped_by_the_client_cap() -> None:
    client = DockerClient(
        client_call=[sys.executable, "-c", "import os; os.write(1, b'x' * 100)"],
        max_captured_output_bytes=5,
    )

    with patch.object(client.image, "inspect", return_value=[]):
        assert b"".join(client.image.save("sample")) == b"x" * 100


SAVE_READS = ["plain", "timeout", "event-token", "idle", "cancel-token"]


def failing_save_client(
    stderr: bytes, cap: int | None, *, idle: float | None = None
) -> DockerClient:
    code = f"import os; os.write(1, b'archive'); os.write(2, {stderr!r}); os._exit(3)"
    return DockerClient(
        client_call=[sys.executable, "-c", code],
        max_captured_output_bytes=cap,
        post_exit_drain_idle_timeout=idle,
    )


def enter_save_read(
    stack: ExitStack, variant: str, response: int = 1024
) -> float | None:
    """Enter the scope that picks how a failed save's stderr is read."""
    if variant == "event-token":
        stack.enter_context(observation(policy(response), cancel=Event()))
    elif variant == "cancel-token":
        stack.enter_context(observation(policy(response), cancel=CancelToken()))
    return 30 if variant == "timeout" else None


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("variant", SAVE_READS)
@pytest.mark.parametrize(("size", "fits"), [(64, True), (65, False), (5000, False)])
def test_failed_archive_save_stderr_passes_the_client_cap_by_exactly_one_byte(
    variant: str, size: int, fits: bool, children: list[subprocess.Popen[bytes]]
) -> None:
    idle = 5.0 if variant == "idle" else None
    client = failing_save_client(b"e" * size, 64, idle=idle)

    with ExitStack() as stack, patch.object(client.image, "inspect", return_value=[]):
        timeout = enter_save_read(stack, variant)
        if fits:
            with pytest.raises(DockerException) as failed:
                list(client.image.save("sample", timeout=timeout))
            assert (failed.value.return_code, failed.value.stderr) == (3, "e" * size)
        else:
            with pytest.raises(ObservationLimitError) as overflow:
                list(client.image.save("sample", timeout=timeout))
            assert (
                overflow.value.reason,
                overflow.value.limit,
                overflow.value.measured,
            ) == ("response", 64, 65)

    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("idle", [None, 5.0], ids=["no-idle-bound", "idle-bound"])
def test_failed_archive_save_stderr_reads_are_not_sized_by_a_huge_cap(
    idle: float | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    sizes: list[int] = []
    read = os.read

    def sized(fd: int, size: int) -> bytes:
        sizes.append(size)
        return read(fd, size)

    client = failing_save_client(b"boom\n", 2**62, idle=idle)
    monkeypatch.setattr(os, "read", sized)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        pytest.raises(DockerException) as failed,
    ):
        list(client.image.save("sample"))

    assert failed.value.stderr == "boom\n"
    assert max(sizes) <= 65536


def test_failed_archive_save_without_a_client_cap_keeps_the_whole_stderr() -> None:
    client = failing_save_client(b"e" * 5000, None)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(policy(8)),
        pytest.raises(DockerException) as failed,
    ):
        list(client.image.save("sample"))

    assert failed.value.stderr == "e" * 5000


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(
    ("cap", "scope_limit", "effective"), [(64, 8, 8), (5, 1024, 5)]
)
def test_failed_archive_save_stderr_stops_at_the_tighter_of_the_cap_and_the_scope_limit(
    cap: int, scope_limit: int, effective: int
) -> None:
    client = failing_save_client(b"e" * 5000, cap)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(policy(scope_limit)),
        pytest.raises(ObservationLimitError) as overflow,
    ):
        list(client.image.save("sample"))

    assert (overflow.value.reason, overflow.value.limit, overflow.value.measured) == (
        "response",
        effective,
        effective + 1,
    )


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(
    ("excess", "error"), [(0, NoSuchImage), (1, ObservationLimitError)]
)
def test_failed_archive_save_reports_no_such_image_only_within_the_client_cap(
    excess: int, error: type[Exception]
) -> None:
    message = b"Error response from daemon: No such image: sample"
    client = failing_save_client(message, len(message) - excess)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        pytest.raises(error),
    ):
        list(client.image.save("sample"))


@pytest.mark.usefixtures("owned_threads_end")
def test_post_exit_stderr_is_not_charged_so_no_such_image_keeps_its_precedence() -> (
    None
):
    code = (
        "import os,sys; os.write(1,b'ab'); "
        "os.write(2,b'Error response from daemon: No such image: sample'); "
        "sys.exit(1)"
    )
    owners: list[ArchiveDeadline] = []
    client = DockerClient(client_call=[sys.executable, "-c", code])
    with (
        patch.object(client.image, "inspect", return_value=[]),
        patch(
            "pywhales.components.image.cli_wrapper.ArchiveDeadline",
            recording_owner(owners),
        ),
        observation(aggregate_policy(2)) as state,
        pytest.raises(NoSuchImage),
    ):
        list(client.image.save("sample"))

    (owner,) = owners
    assert owner.concurrent and not owner.charged
    assert state.io_accounts[0].consumed == 2
    assert owner.stderr_bytes is not None and owner.stderr_bytes > 0


FLOOD = 3 * 65536
BLOCK = 65536


def completes_within[T](
    call: Callable[[], T], children: Sequence[subprocess.Popen[bytes]]
) -> T:
    """Run ``call`` here on a thread; if it stays blocked, kill ``children`` and fail."""
    outcome: list[T | BaseException] = []

    def run_call() -> None:
        try:
            outcome.append(call())
        except BaseException as error:
            outcome.append(error)

    worker = Thread(target=copy_context().run, args=(run_call,), daemon=True)
    worker.start()
    worker.join(timeout=5)
    if worker.is_alive():
        for child in children:
            child.kill()
        worker.join(timeout=5)
        pytest.fail("the call stayed blocked")
    result = outcome[0]
    if isinstance(result, BaseException):
        raise result
    return result


def first_block(archive: Iterator[bytes]) -> bytes:
    """Read ``BLOCK`` archive bytes, however a bounded save splits them."""
    block = b""
    while len(block) < BLOCK:
        block += next(archive)
    return block


def flooding_save_client(
    flood: int,
    *,
    tail: bytes = b"",
    status: int,
    cap: int | None = None,
    idle: float | None = None,
    observer: Callable[[TelemetryRecord], None] | None = None,
) -> DockerClient:
    """Return a client whose save CLI fills stderr with ``flood`` bytes, then the archive."""
    code = (
        "import os, sys\n"
        "out, err = sys.stdout.buffer, sys.stderr.buffer\n"
        f"err.write(b'e' * {flood} + {tail!r}); err.flush()\n"
        "out.write(b'archive'); out.flush()\n"
        f"os._exit({status})"
    )
    return DockerClient(
        client_call=[sys.executable, "-c", code],
        max_captured_output_bytes=cap,
        post_exit_drain_idle_timeout=idle,
        telemetry_observer=observer,
    )


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("variant", SAVE_READS)
@pytest.mark.parametrize("fits", [True, False], ids=["exact", "one-byte-over"])
def test_failed_archive_save_with_flooded_stderr_passes_the_client_cap_by_one_byte(
    variant: str, fits: bool, children: list[subprocess.Popen[bytes]]
) -> None:
    cap = FLOOD if fits else FLOOD - 1
    idle = 5.0 if variant == "idle" else None
    client = flooding_save_client(FLOOD, status=3, cap=cap, idle=idle)

    with ExitStack() as stack, patch.object(client.image, "inspect", return_value=[]):
        timeout = enter_save_read(stack, variant, 2 * FLOOD)
        archive = client.image.save("sample", timeout=timeout)
        if fits:
            with pytest.raises(DockerException) as failed:
                completes_within(lambda: list(archive), children)
            assert (failed.value.return_code, failed.value.stderr) == (3, "e" * FLOOD)
        else:
            with pytest.raises(ObservationLimitError) as overflow:
                completes_within(lambda: list(archive), children)
            assert (
                overflow.value.reason,
                overflow.value.limit,
                overflow.value.measured,
            ) == ("response", cap, cap + 1)

    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("variant", SAVE_READS)
def test_successful_archive_save_ignores_flooded_stderr_over_the_client_cap(
    variant: str, children: list[subprocess.Popen[bytes]]
) -> None:
    records: list[TelemetryRecord] = []
    idle = 5.0 if variant == "idle" else None
    client = flooding_save_client(
        FLOOD, status=0, cap=64, idle=idle, observer=records.append
    )

    with ExitStack() as stack, patch.object(client.image, "inspect", return_value=[]):
        timeout = enter_save_read(stack, variant)
        archive = client.image.save("sample", timeout=timeout)
        assert completes_within(lambda: b"".join(archive), children) == b"archive"

    completed = records[-1]
    assert isinstance(completed, CompletionRecord)
    assert (completed.outcome, completed.stop_reason, completed.return_code) == (
        "success",
        None,
        0,
    )
    # Reading went on past the cap: the CLI could not have finished otherwise.
    assert completed.stderr_bytes is not None and completed.stderr_bytes > 64
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(
    ("excess", "error"), [(0, NoSuchImage), (1, ObservationLimitError)]
)
def test_failed_archive_save_with_flooded_stderr_reports_no_such_image_within_the_cap(
    excess: int, error: type[Exception], children: list[subprocess.Popen[bytes]]
) -> None:
    message = b"Error response from daemon: No such image: sample"
    client = flooding_save_client(
        FLOOD, tail=message, status=1, cap=FLOOD + len(message) - excess
    )

    with (
        patch.object(client.image, "inspect", return_value=[]),
        pytest.raises(error) as raised,
    ):
        completes_within(lambda: list(client.image.save("sample")), children)

    if isinstance(raised.value, NoSuchImage):
        assert raised.value.stderr == "e" * FLOOD + message.decode()


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(
    ("flood", "cap", "outcome", "exact"),
    [
        (64, 64, "failure", True),
        (100, 64, "limit", True),
        (FLOOD, FLOOD, "failure", True),
        (FLOOD, 64, "limit", False),
    ],
    ids=["exact-fit", "one-write-over", "flood-exact-fit", "flood-over"],
)
def test_failed_archive_save_telemetry_counts_every_stderr_byte_it_read(
    flood: int,
    cap: int,
    outcome: str,
    exact: bool,
    children: list[subprocess.Popen[bytes]],
) -> None:
    records: list[TelemetryRecord] = []
    client = flooding_save_client(flood, status=3, cap=cap, observer=records.append)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        pytest.raises(
            DockerException if outcome == "failure" else ObservationLimitError
        ),
    ):
        completes_within(lambda: list(client.image.save("sample")), children)

    completed = records[-1]
    assert isinstance(completed, CompletionRecord)
    assert (completed.outcome, completed.return_code) == (outcome, 3)
    # Draining goes on past the cap, so telemetry holds what was read, not cap + 1.
    assert completed.stderr_bytes is not None
    if exact:
        assert completed.stderr_bytes == flood
    else:
        assert cap < completed.stderr_bytes <= flood


@pytest.mark.usefixtures("owned_threads_end")
def test_flooded_lazy_save_returns_its_child_slot_at_reap_while_the_consumer_pauses(
    children: list[subprocess.Popen[bytes]], monkeypatch: pytest.MonkeyPatch
) -> None:
    reaped = Event()
    release = _ChildReservation.release

    def released(self: _ChildReservation) -> None:
        release(self)
        reaped.set()

    monkeypatch.setattr(_ChildReservation, "release", released)
    code = (
        "import os, sys\n"
        f"sys.stdout.buffer.write(b'a' * {BLOCK}); sys.stdout.buffer.flush()\n"
        f"sys.stderr.buffer.write(b'e' * {FLOOD}); sys.stderr.buffer.flush()\n"
        "os._exit(0)"
    )
    client = DockerClient(client_call=[sys.executable, "-c", code])
    bounds = replace(policy(), max_concurrent_children=1)
    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(bounds) as state,
    ):
        saved = client.image.save("sample")
        assert isinstance(saved, Generator)
        try:
            # Given a consumer paused after its first block while the CLI fills
            # stderr past any pipe and exits.
            assert first_block(saved) == b"a" * BLOCK

            # Then the slot came back at reap, not when the consumer resumes.
            assert reaped.wait(timeout=5)
            assert state.child_accounts[0].consumed == 0
            assert run([sys.executable, "-c", "print('reused')"]) == "reused"
        finally:
            saved.close()
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
def test_flooded_stderr_charges_no_stream_or_aggregate_budget(
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = flooding_save_client(FLOOD, status=0)
    bounds = replace(policy(), max_total_stream_bytes=7, max_total_io_bytes=7)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(bounds) as state,
    ):
        archive = client.image.save("sample")
        assert completes_within(lambda: b"".join(archive), children) == b"archive"

    assert (state.stream_accounts[0].consumed, state.io_accounts[0].consumed) == (7, 7)
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(("status", "allowance"), [(3, 2 * FLOOD), (0, 64)])
def test_flooded_archive_save_keeps_the_diagnostic_allowance_precedence(
    status: int, allowance: int, children: list[subprocess.Popen[bytes]]
) -> None:
    client = flooding_save_client(FLOOD, status=status, cap=64)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(diagnostic_policy(allowance)),
    ):
        archive = client.image.save("sample")
        if status:
            # Within its allowance the client cap never applies.
            with pytest.raises(DockerException) as failed:
                completes_within(lambda: list(archive), children)
            assert failed.value.stderr == "e" * FLOOD
        else:
            # Past it, even a successful save stops with the allowance's own reason.
            with pytest.raises(ObservationLimitError) as overflow:
                completes_within(lambda: list(archive), children)
            assert (
                overflow.value.reason,
                overflow.value.limit,
                overflow.value.measured,
            ) == ("total_archive_stderr", allowance, allowance + 1)

    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("fail_at", [0, 1, 2, 3])
def test_default_lazy_save_partial_setup_unwinds_every_started_worker(
    fail_at: int,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = 0
    start = Thread.start
    error = RuntimeError("diagnostic setup")

    def failing_start(self: Thread) -> None:
        nonlocal started
        started += 1
        if started == fail_at:
            raise error
        start(self)

    def failing_pipe(fd: int, blocking: bool) -> None:
        raise error

    client = DockerClient(
        client_call=[sys.executable, "-c", "import os; os.write(1, b'archive')"]
    )
    with (
        monkeypatch.context() as setup,
        patch.object(
            pywhales._readiness, "reap_launch", wraps=pywhales._readiness.reap_launch
        ) as reap,
    ):
        setup.setattr(Thread, "start", failing_start)
        if fail_at == 0:
            setup.setattr(os, "set_blocking", failing_pipe)
        with (
            patch.object(client.image, "inspect", return_value=[]),
            pytest.raises(RuntimeError) as failure,
        ):
            next(client.image.save("sample"))

    assert failure.value is error
    assert len(children) == 1
    assert_released(children[0])
    reap.assert_called_once_with(children[0])


@pytest.mark.usefixtures("owned_threads_end")
def test_copied_contexts_never_overspend_one_aggregate_across_four_families(
    children: list[subprocess.Popen[bytes]],
) -> None:
    limit = 15
    client = DockerClient(client_call=[sys.executable, "-c", CONTENTION_CLI])
    start = Barrier(4)
    outcomes: dict[str, object] = {}

    def streamed() -> object:
        with stream_stdout_and_stderr(client.docker_cmd) as stream:
            return list(stream)

    work: dict[str, Callable[[], object]] = {
        "captured": lambda: run(client.docker_cmd),
        "stream": streamed,
        "load": lambda: client.image.load(b"abcd"),
        "save": lambda: b"".join(client.image.save("sample")),
    }

    def compete(name: str) -> None:
        start.wait(timeout=10)
        try:
            outcomes[name] = work[name]()
        except ObservationLimitError as error:
            outcomes[name] = error

    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(replace(policy(), max_total_io_bytes=limit)) as state,
    ):
        workers = [
            Thread(target=copy_context().run, args=(compete, name)) for name in work
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
            assert not worker.is_alive()

    failures = {
        name: outcome
        for name, outcome in outcomes.items()
        if isinstance(outcome, ObservationLimitError)
    }
    expected: dict[str, object] = {
        "captured": "abcd",
        "stream": [("stdout", b"abcd")],
        "load": [],
        "save": b"abcd",
    }
    # Sixteen bytes were demanded of fifteen: some operation lost, none overspent.
    assert len(outcomes) == 4 and failures
    assert {(e.reason, e.limit, e.measured) for e in failures.values()} == {
        ("total_io", limit, limit + 1)
    }
    assert all(
        outcome == expected[name]
        for name, outcome in outcomes.items()
        if name not in failures
    )
    # Only an upload cut at the limit leaves it unexceeded by a detection byte.
    assert state.io_accounts[0].consumed == limit + (
        0 if set(failures) == {"load"} else 1
    )
    assert len(children) == 4
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("family", ["captured", "stream", "archive_save"])
def test_readiness_waits_hold_no_aggregate_account_lock(
    family: str,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cancel = Event()
    holders: list[bool] = []
    entries = Lock()
    waiting = 0
    # Both stream readers are idle once the second one waits, so no one can hold it.
    expected = 2 if family == "stream" else 1
    client = DockerClient(client_call=[sys.executable, "-c", NEVER_READS_STDIN])

    def check_then_stop() -> None:
        nonlocal waiting
        with entries:
            waiting += 1
            if waiting == expected:
                holders.append(state.io_accounts[0].lock.locked())
                cancel.set()

    ready = CapturePipes.ready
    wait = ArchiveDeadline._wait_concurrent

    def captured_ready(
        self: CapturePipes, timeout: float | None
    ) -> list[tuple[int, int]]:
        check_then_stop()
        return ready(self, timeout)

    def stream_wait(fd: int, *, latch: WakeLatch | None = None) -> None:
        check_then_stop()
        wait_ready(fd, latch=latch)

    def archive_wait(
        self: ArchiveDeadline,
        pipe: IO[bytes],
        *,
        writable: bool,
        started: float | None = None,
    ) -> float | None:
        if pipe is self.process.stdout:
            check_then_stop()
        return wait(self, pipe, writable=writable, started=started)

    monkeypatch.setattr(CapturePipes, "ready", captured_ready)
    monkeypatch.setattr("pywhales._process_stream.wait_ready", stream_wait)
    monkeypatch.setattr(ArchiveDeadline, "_wait_concurrent", archive_wait)
    with (
        patch.object(client.image, "inspect", return_value=[]),
        pytest.raises(ObservationCancelled),
        observation(replace(policy(), max_total_io_bytes=100), cancel=cancel) as state,
    ):
        match family:
            case "captured":
                run(client.docker_cmd)
            case "stream":
                with stream_stdout_and_stderr(client.docker_cmd) as stream:
                    list(stream)
            case "archive_save":
                next(client.image.save("sample", timeout=5))
            case _:
                raise AssertionError(family)

    assert holders == [False]
    for child in children:
        assert_released(child)


def diagnostic_policy(limit: int) -> InspectionPolicy:
    return replace(policy(), max_total_archive_stderr_bytes=limit)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("operation", ["load", "save"])
@pytest.mark.parametrize(("size", "fits"), [(4, True), (5, False)])
def test_archive_diagnostics_exact_eof_or_one_detection_byte_after_exit(
    operation: str, size: int, fits: bool, children: list[subprocess.Popen[bytes]]
) -> None:
    owners: list[ArchiveDeadline] = []
    code = f"import os; os.write(2,b'e'*{size}); os._exit(0)"
    client = DockerClient(client_call=[sys.executable, "-c", code])
    with (
        patch.object(client.image, "inspect", return_value=[]),
        patch(
            "pywhales.components.image.cli_wrapper.ArchiveDeadline",
            recording_owner(owners, reaped=True),
        ),
        observation(diagnostic_policy(4)) as state,
    ):

        def transfer() -> object:
            return (
                client.image.load(b"")
                if operation == "load"
                else list(client.image.save("sample"))
            )

        if fits:
            assert transfer() == []
        else:
            with pytest.raises(ObservationLimitError) as failure:
                transfer()
            assert (
                failure.value.reason,
                failure.value.limit,
                failure.value.measured,
            ) == ("total_archive_stderr", 4, 5)
    (owner,) = owners
    assert state.archive_stderr_accounts[0].consumed == size
    assert owner.stderr_bytes == size
    assert owner.stderr == b"e" * 4
    assert not owner.thread.is_alive() and all(not t.is_alive() for t in owner._readers)
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
def test_failed_archive_save_diagnostic_allowance_replaces_the_client_cap() -> None:
    client = failing_save_client(b"e" * 100, 8)

    with (
        patch.object(client.image, "inspect", return_value=[]),
        observation(diagnostic_policy(1024)),
        pytest.raises(DockerException) as failed,
    ):
        list(client.image.save("sample"))

    assert (failed.value.return_code, failed.value.stderr) == (3, "e" * 100)


@pytest.mark.usefixtures("owned_threads_end")
def test_competing_archive_loads_share_one_physical_detection_byte(
    children: list[subprocess.Popen[bytes]],
) -> None:
    start = Barrier(2)
    failures: list[ObservationLimitError] = []
    client = DockerClient(
        client_call=[sys.executable, "-c", "import os; os.write(2,b'e'*100)"]
    )
    owners: list[ArchiveDeadline] = []

    def load() -> None:
        start.wait(timeout=3)
        try:
            client.image.load(b"")
        except ObservationLimitError as failure:
            failures.append(failure)

    with (
        patch(
            "pywhales.components.image.cli_wrapper.ArchiveDeadline",
            recording_owner(owners),
        ),
        observation(diagnostic_policy(17)),
        observation(diagnostic_policy(17)) as state,
    ):
        workers = [Thread(target=copy_context().run, args=(load,)) for _ in range(2)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=3)
            assert not worker.is_alive()

    assert len(failures) == 2
    assert {e.reason for e in failures} == {"total_archive_stderr"}
    assert [a.consumed for a in state.archive_stderr_accounts] == [18, 18]
    assert sum(owner.stderr_bytes or 0 for owner in owners) == 18
    assert sum(len(owner.stderr or b"") for owner in owners) == 17
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_archive_loads_with_independent_diagnostic_accounts_keep_progressing(
    children: list[subprocess.Popen[bytes]],
) -> None:
    start = Barrier(2)
    outcomes: dict[int, list[str] | ObservationLimitError] = {}
    code = "import os; os.write(2,b'e'*100); os.write(1,b'Loaded image: sample\\n')"
    client = DockerClient(client_call=[sys.executable, "-c", code])

    def load(limit: int) -> None:
        with observation(diagnostic_policy(limit)) as state:
            start.wait(timeout=3)
            try:
                outcomes[limit] = client.image.load(b"")
            except ObservationLimitError as error:
                outcomes[limit] = error
            assert state.archive_stderr_accounts[0].consumed == (
                5 if limit == 4 else 100
            )

    workers = [Thread(target=load, args=(limit,)) for limit in (4, 100)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=3)
        assert not worker.is_alive()
    assert isinstance(outcomes[4], ObservationLimitError)
    assert outcomes[100] == ["sample"]
    for child in children:
        assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize(
    ("operation", "fail_at"),
    [
        ("load", 0),
        ("load", 1),
        ("load", 2),
        ("load", 3),
        ("load", 4),
        ("save", 0),
        ("save", 1),
        ("save", 2),
        ("save", 3),
    ],
)
def test_archive_diagnostics_partial_setup_unwinds_every_started_worker(
    operation: str,
    fail_at: int,
    children: list[subprocess.Popen[bytes]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = 0
    start = Thread.start
    error = RuntimeError("diagnostic setup")

    def failing_start(self: Thread) -> None:
        nonlocal started
        started += 1
        if started == fail_at:
            raise error
        start(self)

    def failing_pipe(fd: int, blocking: bool) -> None:
        raise error

    client = DockerClient(client_call=[sys.executable, "-c", NEVER_READS_STDIN])
    bounds = replace(
        diagnostic_policy(10), max_concurrent_children=1, max_total_launch_attempts=1
    )
    with observation(bounds) as state:
        with monkeypatch.context() as setup:
            setup.setattr(Thread, "start", failing_start)
            if fail_at == 0:
                setup.setattr(os, "set_blocking", failing_pipe)
            with (
                patch.object(client.image, "inspect", return_value=[]),
                pytest.raises(RuntimeError) as failure,
            ):
                if operation == "load":
                    client.image.load(b"")
                else:
                    next(client.image.save("sample"))
        assert failure.value is error
        assert state.child_accounts[0].consumed == 0
        assert state.launch_accounts[0].consumed == 1
    assert len(children) == 1
    assert_released(children[0])


@pytest.mark.skipif(os.name == "nt", reason="POSIX inherited descriptors")
@pytest.mark.usefixtures("owned_threads_end")
def test_archive_diagnostics_cancel_inherited_pipes_after_reap(
    children: list[subprocess.Popen[bytes]], monkeypatch: pytest.MonkeyPatch
) -> None:
    release_read, release_write = os.pipe()
    status_read, status_write = os.pipe()
    launch = subprocess.Popen
    owners: list[ArchiveDeadline] = []
    cancel = Event()
    code = _CAPTURE_HOLDER + "os.write(1,b'first')\nos._exit(0)\n"
    client = DockerClient(
        client_call=[sys.executable, "-c", code, str(release_read), str(status_write)]
    )

    def inherited_launch(
        command: list[str],
        environment: Mapping[str, str],
        observation: ObservationState | None,
        *,
        stdin: int | None = None,
        stderr: int | None = None,
    ) -> subprocess.Popen[bytes]:
        return launch(
            command,
            stdin=stdin,
            stdout=subprocess.PIPE,
            stderr=stderr,
            env=environment,
            pass_fds=(release_read, status_write),
            bufsize=0,
        )

    monkeypatch.setattr(
        "pywhales.components.image.cli_wrapper._launch_archive", inherited_launch
    )
    try:
        with (
            patch.object(client.image, "inspect", return_value=[]),
            patch(
                "pywhales.components.image.cli_wrapper.ArchiveDeadline",
                recording_owner(owners),
            ),
        ):
            archive = client.image.save("sample")
            assert isinstance(archive, Generator)
            try:
                with observation(
                    replace(diagnostic_policy(10), max_concurrent_children=1),
                    cancel=cancel,
                ) as state:
                    assert next(archive) == b"first"
                (owner,) = owners
                assert owner._exited.wait(timeout=3)
                assert state.child_accounts[0].consumed == 0
                assert select.select([status_read], [], [], 3)[0]
                assert os.read(status_read, 1) == b"R"
                assert not owner.released.is_set()
                reservation = state.reserve_child()
                try:
                    assert state.child_accounts[0].consumed == 1
                    cancel.set()
                    assert owner.released.wait(timeout=3)
                    with pytest.raises(ObservationCancelled):
                        next(archive)
                    assert list(archive) == []
                    assert state.child_accounts[0].consumed == 1
                finally:
                    reservation.release()
                assert state.child_accounts[0].consumed == 0
            finally:
                archive.close()
    finally:
        for descriptor in (release_read, release_write, status_write):
            os.close(descriptor)
        assert os.read(status_read, 1) == b""
        os.close(status_read)
    assert_released(children[0])


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX process groups")
@pytest.mark.parametrize(
    ("stop", "tail"),
    [
        ("deadline", "signal.pause()\n"),
        ("scope", "signal.pause()\n"),
        ("scope", "os._exit(0)\n"),
        ("cancel", "signal.pause()\n"),
        ("limit", "os.write(1, b'x' * 2048)\nsignal.pause()\n"),
    ],
    ids=["deadline", "scope-running", "scope-exited", "cancel", "limit"],
)
def test_observed_run_stop_kills_the_cli_process_group(
    stop: Literal["deadline", "scope", "cancel", "limit"], tail: str
) -> None:
    cancel = Event()
    expected: type[Exception] = {
        "deadline": DockerTimeout,
        "scope": ObservationTimeout,
        "cancel": ObservationCancelled,
        "limit": ObservationLimitError,
    }[stop]
    with Grandchild() as grandchild:
        # Given an observed run with piped stdin whose CLI, running or exited,
        # has a grandchild holding stdout and stderr.
        def cancel_once_started() -> None:
            grandchild.started()
            cancel.set()

        canceller = Thread(target=cancel_once_started, daemon=True)

        # When the command or scope deadline expires, the scope is cancelled, or
        # the response overflows its limit.
        with (
            pytest.raises(expected) as raised,
            observation(
                replace(policy(), max_total_stdin_bytes=16),
                deadline=time.monotonic() + (0.5 if stop == "scope" else 30),
                cancel=cancel,
            ),
        ):
            if stop == "cancel":
                canceller.start()
            run(
                [sys.executable, "-c", holder(tail), *grandchild.argv],
                pass_fds=grandchild.fds,
                input=b"",
                timeout=0.5 if stop == "deadline" else None,
            )

        # Then the grandchild died with the CLI's process group.
        if stop == "cancel":
            canceller.join(timeout=5)
            assert not canceller.is_alive()
        else:
            grandchild.started()
        grandchild.assert_gone()
        if isinstance(raised.value, DockerTimeout):
            assert raised.value.return_code == -signal.SIGKILL


type LaunchFamily = Literal["captured", "stream", "archive_load", "archive_save"]


def complete_one_launch(client: DockerClient, family: LaunchFamily) -> None:
    """Run one launch of the family against the shared fake archive CLI."""
    match family:
        case "captured":
            assert run(client.docker_cmd) == "stream"
        case "stream":
            with stream_stdout_and_stderr(client.docker_cmd) as stream:
                assert list(stream)
        case "archive_load":
            assert client.image.load(b"archive") == ["sample"]
        case "archive_save":
            with patch.object(client.image, "inspect", return_value=[]):
                assert b"".join(client.image.save("sample")) == b"archive"
        case unreachable:
            assert_never(unreachable)


@pytest.mark.usefixtures("owned_threads_end")
@pytest.mark.parametrize("observed", [False, True], ids=["unobserved", "observed"])
@pytest.mark.parametrize(
    "family", ["captured", "stream", "archive_load", "archive_save"]
)
@pytest.mark.parametrize(
    ("name", "invalid"),
    [("max_captured_output_bytes", 0), ("post_exit_drain_idle_timeout", 0.0)],
)
def test_invalid_mutated_limit_fails_before_any_spawn_and_repair_launches(
    name: str,
    invalid: float,
    family: LaunchFamily,
    observed: bool,
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = DockerClient(
        client_call=[sys.executable, "-c", ARCHIVE_CLI],
        max_captured_output_bytes=1024,
        post_exit_drain_idle_timeout=5.0,
    )
    config = client.client_config
    valid = getattr(config, name)

    with ExitStack() as stack:
        if observed:
            stack.enter_context(observation(policy()))
        setattr(config, name, invalid)
        with pytest.raises(ValueError, match=name):
            complete_one_launch(client, family)
        assert children == []

        setattr(config, name, valid)
        complete_one_launch(client, family)

    (child,) = children
    assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_invalid_limit_set_during_a_stream_fails_only_the_next_launch(
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = DockerClient(
        client_call=[
            sys.executable,
            "-c",
            "input(); print('long-record', flush=True); input()",
        ],
        max_captured_output_bytes=4,
    )

    with stream_stdout_and_stderr(
        client.docker_cmd, pipe_stdin=True, cap_output=True
    ) as stream:
        client.client_config.max_captured_output_bytes = 0
        with pytest.raises(ValueError, match="max_captured_output_bytes"):
            stream_stdout_and_stderr(client.docker_cmd, cap_output=True)
        assert len(children) == 1

        assert stream.stdin is not None
        stream.stdin.write(b"go\n")
        stream.stdin.flush()
        with pytest.raises(ObservationLimitError) as failure:
            list(stream)

    assert (failure.value.limit, failure.value.measured) == (4, 5)
    assert_released(children[0])


@pytest.mark.usefixtures("owned_threads_end")
def test_invalid_limit_set_during_an_archive_load_fails_only_the_next_launch(
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = load_client(LOAD_SAMPLE_AND_LINGER, 20)

    def chunks() -> Iterator[bytes]:
        client.client_config.max_captured_output_bytes = 0
        with pytest.raises(ValueError, match="max_captured_output_bytes"):
            client.image.load(b"archive")
        yield b"archive"

    with pytest.raises(ObservationLimitError) as failure:
        client.image.load(chunks(), timeout=10)

    assert (failure.value.limit, failure.value.measured) == (20, 21)
    (child,) = children
    assert_released(child)


@pytest.mark.usefixtures("owned_threads_end")
def test_invalid_mutated_limit_fails_inventory_planning_before_any_spawn(
    children: list[subprocess.Popen[bytes]],
) -> None:
    client = DockerClient(
        client_call=[sys.executable, "-c", ARCHIVE_CLI],
        max_captured_output_bytes=1024,
    )
    request = InventoryRequest(
        kind="image",
        references=("sha256:" + "a" * 64,),
        client_config=client.client_config,
    )

    client.client_config.max_captured_output_bytes = 0
    with pytest.raises(ValueError, match="max_captured_output_bytes"):
        capture_inventory([request], policy=policy())
    assert children == []

    client.client_config.max_captured_output_bytes = 1024
    assert len(capture_inventory([request], policy=policy()).records) == 1
    (child,) = children
    assert_released(child)
