import os
import select
import signal
import sys
import threading
from collections import Counter
from collections.abc import Buffer, Callable, Generator, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext, suppress
from contextvars import copy_context
from functools import partial
from subprocess import PIPE, Popen
from threading import Event, Thread
from time import monotonic, sleep
from types import TracebackType
from typing import IO, Literal, Self, override

import pytest

from pywhales import DockerClient, _archive_deadline
from pywhales._archive_deadline import ArchiveDeadline
from pywhales._observation import CancelToken, ObservationState, observation
from pywhales._readiness import CANCEL_CHECK, POLL_SLICE, WakeLatch
from pywhales.components.image import cli_wrapper
from pywhales.exceptions import (
    DockerException,
    DockerTimeout,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)
from pywhales.inventory import InspectionPolicy
from pywhales.telemetry import CompletionRecord, TelemetryRecord
from tests.pywhales.process_groups import BOUNDED_WAIT, Grandchild, holder, stdin_from

pytestmark = pytest.mark.skipif(os.name == "nt", reason="POSIX readiness waits")

_HOLDER = (
    "import os,sys\n"
    "release,status=map(int,sys.argv[1:3])\n"
    "if os.fork()==0:\n"
    " os.write(status,b'R'); os.read(release,1); os._exit(0)\n"
)


def test_deadline_read_waits_for_the_remaining_time_without_retrying(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Given a silent child and a deadline for the owner.
    attempts: Counter[int] = Counter()
    read = os.read

    def counted(fd: int, size: int) -> bytes:
        attempts[fd] += 1
        return read(fd, size)

    monkeypatch.setattr(os, "read", counted)
    command = [sys.executable, "-c", "import threading; threading.Event().wait()"]
    before = set(threading.enumerate())
    with Popen(command, stdout=PIPE, bufsize=0) as process:
        assert process.stdout is not None
        fd = process.stdout.fileno()
        owner = ArchiveDeadline(process, command, monotonic() + 0.8, raw=False)
        started = monotonic()

        # When a read waits for output that never comes.
        with pytest.raises(DockerTimeout):
            owner.read(process.stdout)

        # Then it waited out the deadline in one wait and the owner cleaned up.
        assert 0.6 < monotonic() - started < 3
        assert attempts[fd] <= 3
        owner.thread.join(timeout=3)
        assert owner.released.is_set() and process.returncode is not None
        assert process.stdout.closed
    assert set(threading.enumerate()) == before


def test_deadline_write_waits_for_the_remaining_time_with_exact_counters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    blocked: Counter[int] = Counter()
    accepted: Counter[int] = Counter()
    write = os.write

    def counted(fd: int, data: Buffer) -> int:
        try:
            count = write(fd, data)
        except BlockingIOError:
            blocked[fd] += 1
            raise
        accepted[fd] += count
        return count

    monkeypatch.setattr(os, "write", counted)
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    with Popen(command, stdin=PIPE, bufsize=0) as process:
        assert process.stdin is not None
        fd = process.stdin.fileno()
        owner = ArchiveDeadline(process, command, monotonic() + 0.8, raw=False)
        started = monotonic()

        with pytest.raises(DockerTimeout):
            owner.write(process.stdin, b"x" * (8 * 1024 * 1024))

        assert 0.6 < monotonic() - started < 3
        assert 0 < blocked[fd] <= 3
        assert owner.stdin_bytes == accepted[fd] > 0
        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL and process.stdin.closed


def test_deadline_stops_a_read_while_a_descendant_holds_the_pipe() -> None:
    release_read, release_write = os.pipe()
    status_read, status_write = os.pipe()
    command = [
        sys.executable,
        "-c",
        _HOLDER + "import time; time.sleep(60)\n",
        str(release_read),
        str(status_write),
    ]
    try:
        with Popen(
            command, stdout=PIPE, bufsize=0, pass_fds=(release_read, status_write)
        ) as process:
            assert process.stdout is not None
            owner = ArchiveDeadline(process, command, monotonic() + 0.5, raw=False)
            assert select.select([status_read], [], [], 3)[0]
            assert os.read(status_read, 1) == b"R"

            outcome: list[bytes | BaseException] = []

            def consume() -> None:
                assert process.stdout is not None
                try:
                    outcome.append(owner.read(process.stdout))
                except DockerTimeout as error:
                    outcome.append(error)

            reader = Thread(target=consume, daemon=True)
            reader.start()
            reader.join(timeout=3)

            assert not reader.is_alive(), "read waited for the descendant"
            assert [type(item) for item in outcome] == [DockerTimeout]
            owner.thread.join(timeout=3)
            assert not owner.thread.is_alive() and process.stdout.closed
    finally:
        os.write(release_write, b"x")
        for descriptor in (release_read, release_write, status_write):
            os.close(descriptor)
        assert os.read(status_read, 1) == b""
        os.close(status_read)


def test_read_after_natural_exit_ignores_the_passed_deadline_without_spinning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts: Counter[int] = Counter()
    read = os.read

    def counted(fd: int, size: int) -> bytes:
        attempts[fd] += 1
        return read(fd, size)

    monkeypatch.setattr(os, "read", counted)
    release_read, release_write = os.pipe()
    status_read, status_write = os.pipe()
    command = [
        sys.executable,
        "-c",
        _HOLDER + "os._exit(0)\n",
        str(release_read),
        str(status_write),
    ]
    outcome: list[bytes | BaseException] = []
    try:
        with Popen(
            command, stdout=PIPE, bufsize=0, pass_fds=(release_read, status_write)
        ) as process:
            assert process.stdout is not None
            fd = process.stdout.fileno()
            owner = ArchiveDeadline(process, command, monotonic() + 0.3, raw=False)

            def consume() -> None:
                assert process.stdout is not None
                try:
                    outcome.append(owner.read(process.stdout))
                except DockerTimeout as error:
                    outcome.append(error)

            reader = Thread(target=consume, daemon=True)
            reader.start()
            assert select.select([status_read], [], [], 3)[0]
            assert os.read(status_read, 1) == b"R"

            # When the deadline passes after the child exited on its own.
            sleep(0.8)

            # Then the read keeps waiting for the descendant, untimed.
            assert reader.is_alive() and not outcome and not owner.expired
            assert attempts[fd] <= 3

            # And reaches EOF once the descendant lets go.
            os.write(release_write, b"x")
            reader.join(timeout=3)
            assert outcome == [b""]
            assert not owner.expired
    finally:
        os.write(release_write, b"x")
        for descriptor in (release_read, release_write, status_write):
            os.close(descriptor)
        assert os.read(status_read, 1) == b""
        os.close(status_read)


@pytest.mark.parametrize("fail_at", [1, 2])
def test_owner_start_failure_kills_the_child_and_joins_its_helper(
    fail_at: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    starts = 0

    class FailingThread(Thread):
        @override
        def start(self) -> None:
            nonlocal starts
            starts += 1
            if starts == fail_at:
                raise RuntimeError("can't start new thread")
            super().start()

    monkeypatch.setattr(_archive_deadline, "Thread", FailingThread)
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    before = set(threading.enumerate())
    with Popen(command, stdout=PIPE, bufsize=0) as process:
        with pytest.raises(RuntimeError):
            ArchiveDeadline(process, command, monotonic() + 30, raw=False)

        assert process.wait(timeout=3) == -signal.SIGKILL
    assert set(threading.enumerate()) == before


def scope_state(
    *,
    deadline: float | None = None,
    cancel: Event | None = None,
    archive_stderr: int | None = None,
) -> ObservationState:
    """Return the state of a scope that has already exited, as a launch keeps it."""
    policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=1024,
        max_total_archive_stderr_bytes=archive_stderr,
    )
    with observation(policy, deadline=deadline, cancel=cancel) as state:
        return state


_BLOCKER = [sys.executable, "-c", "import threading; threading.Event().wait()"]


def test_scope_deadline_reaps_a_silent_child_and_check_reports_it() -> None:
    before = set(threading.enumerate())
    state = scope_state(deadline=monotonic() + 0.5)
    with Popen(_BLOCKER, stdout=PIPE, bufsize=0) as process:
        assert process.stdout is not None
        owner = ArchiveDeadline(process, _BLOCKER, None, raw=False, observation=state)

        with pytest.raises(ObservationTimeout):
            owner.read(process.stdout)

        assert owner.expired and owner.released.is_set()
        with pytest.raises(ObservationTimeout):
            owner.check()
        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL
        assert process.stdout.closed
    assert set(threading.enumerate()) == before


def test_cancel_token_interrupts_a_blocked_read_with_only_bounded_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timeouts: list[float | None] = []
    blocked = Event()
    wait_ready = _archive_deadline.wait_ready

    def record(
        fd: int,
        *,
        writable: bool = False,
        latch: WakeLatch | None = None,
        timeout: float | None = None,
    ) -> None:
        timeouts.append(timeout)
        blocked.set()
        wait_ready(fd, writable=writable, latch=latch, timeout=timeout)

    monkeypatch.setattr(_archive_deadline, "wait_ready", record)
    cancel = Event()
    state = scope_state(cancel=cancel)
    with Popen(_BLOCKER, stdout=PIPE, bufsize=0) as process:
        assert process.stdout is not None
        owner = ArchiveDeadline(process, _BLOCKER, None, raw=False, observation=state)
        outcome: list[bytes | BaseException] = []

        def consume() -> None:
            assert process.stdout is not None
            try:
                outcome.append(owner.read(process.stdout))
            except ObservationCancelled as error:
                outcome.append(error)

        reader = Thread(target=consume, daemon=True)
        reader.start()
        assert blocked.wait(timeout=3)

        cancel.set()
        reader.join(timeout=3)

        assert not reader.is_alive()
        assert [type(item) for item in outcome] == [ObservationCancelled]
        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL and process.stdout.closed
    assert timeouts
    assert all(timeout is not None and timeout <= CANCEL_CHECK for timeout in timeouts)


def test_cancel_token_interrupts_a_saturated_write() -> None:
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    cancel = Event()
    state = scope_state(cancel=cancel)
    with Popen(command, stdin=PIPE, bufsize=0) as process:
        assert process.stdin is not None
        owner = ArchiveDeadline(process, command, None, raw=False, observation=state)
        cancel.set()

        with pytest.raises(ObservationCancelled):
            owner.write(process.stdin, b"x" * (8 * 1024 * 1024))

        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL and process.stdin.closed


@pytest.mark.parametrize("command_first", [True, False])
def test_command_deadline_precedes_only_a_later_scope_deadline(
    command_first: bool,
) -> None:
    expected = DockerTimeout if command_first else ObservationTimeout
    now = monotonic()
    state = scope_state(deadline=now + (30 if command_first else 0.4))
    with Popen(_BLOCKER, stdout=PIPE, bufsize=0) as process:
        assert process.stdout is not None
        owner = ArchiveDeadline(
            process,
            _BLOCKER,
            now + (0.4 if command_first else 30),
            raw=False,
            observation=state,
        )

        with pytest.raises(expected):
            owner.read(process.stdout)

        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL


def test_equal_command_and_scope_deadlines_report_the_scope() -> None:
    deadline = monotonic() + 0.4
    state = scope_state(deadline=deadline)
    with Popen(_BLOCKER, stdout=PIPE, bufsize=0) as process:
        assert process.stdout is not None
        owner = ArchiveDeadline(
            process, _BLOCKER, deadline, raw=False, observation=state
        )

        with pytest.raises(ObservationTimeout):
            owner.read(process.stdout)


def test_cancel_token_wins_over_expired_command_and_scope_deadlines() -> None:
    cancel = Event()
    cancel.set()
    past = monotonic() - 1
    state = ObservationState(
        policy=InspectionPolicy(
            max_references=1, max_argv_bytes=65536, max_response_bytes=1024
        ),
        deadline=past,
        cancel_tokens=(cancel,),
        response_accounts=(),
    )
    with Popen(_BLOCKER, stdout=PIPE, bufsize=0) as process:
        assert process.stdout is not None
        owner = ArchiveDeadline(process, _BLOCKER, past, raw=False, observation=state)

        with pytest.raises(ObservationCancelled):
            owner.read(process.stdout)

        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL


def test_check_reports_a_scope_that_ended_after_a_natural_exit() -> None:
    cancel = Event()
    state = scope_state(cancel=cancel)
    command = [sys.executable, "-c", "pass"]
    with Popen(command, stdout=PIPE, bufsize=0) as process:
        owner = ArchiveDeadline(process, command, None, raw=False, observation=state)
        owner.thread.join(timeout=3)
        assert owner.released.is_set() and not owner.expired
        owner.check()

        cancel.set()

        with pytest.raises(ObservationCancelled):
            owner.check()
        assert process.returncode == 0


def test_scope_deadline_stops_a_read_while_a_descendant_holds_the_pipe() -> None:
    release_read, release_write = os.pipe()
    status_read, status_write = os.pipe()
    command = [
        sys.executable,
        "-c",
        _HOLDER + "os._exit(0)\n",
        str(release_read),
        str(status_write),
    ]
    state = scope_state(deadline=monotonic() + 0.6)
    try:
        with Popen(
            command, stdout=PIPE, bufsize=0, pass_fds=(release_read, status_write)
        ) as process:
            assert process.stdout is not None
            owner = ArchiveDeadline(
                process, command, None, raw=False, observation=state
            )
            assert select.select([status_read], [], [], 3)[0]
            assert os.read(status_read, 1) == b"R"
            outcome: list[bytes | BaseException] = []

            def consume() -> None:
                assert process.stdout is not None
                try:
                    outcome.append(owner.read(process.stdout))
                except ObservationTimeout as error:
                    outcome.append(error)

            reader = Thread(target=consume, daemon=True)
            reader.start()
            reader.join(timeout=3)

            assert not reader.is_alive(), "read waited for the descendant"
            assert [type(item) for item in outcome] == [ObservationTimeout]
            assert not owner.expired and process.returncode == 0
    finally:
        os.write(release_write, b"x")
        for descriptor in (release_read, release_write, status_write):
            os.close(descriptor)
        assert os.read(status_read, 1) == b""
        os.close(status_read)


def test_policy_only_scope_adds_no_monitoring() -> None:
    state = scope_state()
    command = [sys.executable, "-c", "print('x')"]
    with Popen(command, stdout=PIPE, bufsize=0) as process:
        owner = ArchiveDeadline(process, command, None, raw=False, observation=state)

        assert not owner.bounded
        assert process.stdout is not None
        assert b"".join(owner.chunks(process.stdout)) == b"x\n"
        owner.thread.join(timeout=3)


def _archive_client(
    code: str,
    grandchild: Grandchild,
    monkeypatch: pytest.MonkeyPatch,
    *,
    idle: float | None = None,
    cap: int | None = None,
) -> DockerClient:
    """Return a client whose archive CLI runs ``code`` with the grandchild's pipes."""
    monkeypatch.setattr(cli_wrapper, "Popen", partial(Popen, pass_fds=grandchild.fds))
    client = DockerClient(
        client_call=[sys.executable, "-c", code, *grandchild.argv],
        post_exit_drain_idle_timeout=idle,
        max_captured_output_bytes=cap,
    )
    monkeypatch.setattr(client.image, "inspect", lambda images: [])
    return client


_STOPS: dict[str, type[Exception]] = {
    "deadline": DockerTimeout,
    "scope": ObservationTimeout,
    "cancel": ObservationCancelled,
    "limit": ObservationLimitError,
}


@pytest.mark.parametrize("stop", ["deadline", "scope", "cancel", "limit"])
def test_save_stop_kills_the_cli_process_group(
    stop: Literal["deadline", "scope", "cancel", "limit"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cancel = Event()
    policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=1024,
        max_total_stream_bytes=16,
    )
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a save whose CLI, without a terminal on stdin, has a grandchild
        # holding stdout and stderr.
        size = 64 if stop == "limit" else 1
        tail = f"os.write(1, b'x' * {size})\nsignal.pause()\n"
        client = _archive_client(holder(tail), grandchild, monkeypatch)
        archive = client.image.save(
            "sample", timeout=0.5 if stop == "deadline" else None
        )

        # When a deadline expires, the scope is cancelled, or the archive
        # overflows the scope's stream budget.
        with (
            pytest.raises(_STOPS[stop]),
            observation(
                policy,
                deadline=monotonic() + (0.5 if stop == "scope" else 30),
                cancel=cancel,
            ),
        ):
            if stop != "limit":
                assert next(archive) == b"x"
            if stop == "cancel":
                cancel.set()
            list(archive)

        # Then the grandchild died with the CLI's process group.
        grandchild.started()
        grandchild.assert_gone()


@pytest.mark.parametrize("stop", ["deadline", "scope"])
def test_load_stop_kills_the_cli_process_group(
    stop: Literal["deadline", "scope"], monkeypatch: pytest.MonkeyPatch
) -> None:
    policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=1024,
        max_total_archive_stderr_bytes=1024,
    )
    with Grandchild() as grandchild:
        # Given a load with piped stdio whose CLI's grandchild holds its output.
        client = _archive_client(holder("signal.pause()\n"), grandchild, monkeypatch)

        # When the command or scope deadline expires.
        with (
            pytest.raises(_STOPS[stop]),
            observation(
                policy, deadline=monotonic() + (0.5 if stop == "scope" else 30)
            ),
        ):
            client.image.load(b"input", timeout=0.5 if stop == "deadline" else None)

        # Then the grandchild died with the CLI's process group.
        grandchild.started()
        grandchild.assert_gone()


@pytest.mark.parametrize("ending", ["close", "end"])
def test_save_closure_kills_the_group_but_completion_signals_nothing(
    ending: Literal["close", "end"], monkeypatch: pytest.MonkeyPatch
) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given an unbounded save whose CLI's grandchild holds its output, or
        # lets it reach EOF when the CLI exits.
        code = (
            holder("os.write(1, b'x'*65536)\nsignal.pause()\n")
            if ending == "close"
            else holder("os.write(1, b'x\\n')\n", holds_output=False)
        )
        archive = _archive_client(code, grandchild, monkeypatch).image.save("sample")

        # When the caller closes the archive after one block, or exhausts it.
        assert next(archive) == (b"x" * 65536 if ending == "close" else b"x\n")
        if ending == "close":
            assert isinstance(archive, Generator)
            archive.close()
        else:
            assert list(archive) == []

        # Then closure killed the CLI's group, while completion signalled nothing.
        grandchild.started()
        if ending == "close":
            grandchild.assert_gone()
        else:
            grandchild.assert_alive()


_IDLE = 0.3


def _within[T](call: Callable[[], T]) -> T:
    """Run ``call`` on a thread, in this context, and fail if it stays blocked."""
    outcome: list[T | BaseException] = []

    def run() -> None:
        try:
            outcome.append(call())
        except BaseException as error:
            outcome.append(error)

    worker = Thread(target=copy_context().run, args=(run,), daemon=True)
    worker.start()
    worker.join(BOUNDED_WAIT)
    assert not worker.is_alive(), "the call stayed blocked"
    result = outcome[0]
    if isinstance(result, BaseException):
        raise result
    return result


def _diagnostic_scope(concurrent: bool) -> AbstractContextManager[object]:
    """Return a scope enabling concurrent archive diagnostics, or no scope at all."""
    if not concurrent:
        return nullcontext()
    return observation(
        InspectionPolicy(
            max_references=1,
            max_argv_bytes=65536,
            max_response_bytes=1024,
            max_total_archive_stderr_bytes=1024,
        )
    )


def _stderr_holder(tail: str) -> str:
    """Return ``holder()`` code whose grandchild keeps only stderr open."""
    return holder(tail).replace(
        "    os.write(status, b'R')\n",
        "    os.close(1)\n    os.write(status, b'R')\n",
        1,
    )


@contextmanager
def _holding_descendant(
    tail: str, *, piped_stderr: bool = False
) -> Generator[tuple[Popen[bytes], list[str]]]:
    """Run ``_HOLDER`` code whose descendant keeps the CLI's pipes open."""
    release_read, release_write = os.pipe()
    status_read, status_write = os.pipe()
    command = [
        sys.executable,
        "-c",
        _HOLDER + tail,
        str(release_read),
        str(status_write),
    ]
    try:
        with Popen(
            command,
            stdout=PIPE,
            stderr=PIPE if piped_stderr else None,
            bufsize=0,
            pass_fds=(release_read, status_write),
        ) as process:
            assert select.select([status_read], [], [], 3)[0]
            assert os.read(status_read, 1) == b"R"
            yield process, command
    finally:
        os.write(release_write, b"x")
        for descriptor in (release_read, release_write, status_write):
            os.close(descriptor)
        assert os.read(status_read, 1) == b""
        os.close(status_read)


@pytest.mark.parametrize(
    ("concurrent", "sliced"),
    [(False, False), (True, False), (True, True)],
    ids=["default", "allowance", "allowance-with-pipe-slices"],
)
@pytest.mark.parametrize("status", [0, 3])
def test_save_abandons_an_idle_drain_and_reports_the_leader_status(
    concurrent: bool, sliced: bool, status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sliced:
        wait_ready = _archive_deadline.wait_ready

        def wait_slice(
            fd: int,
            *,
            writable: bool = False,
            latch: WakeLatch | None = None,
            timeout: float | None = None,
            wake: WakeLatch | None = None,
        ) -> None:
            # Model the repeated pipe wakeup of a Windows slice without EOF.
            wait_ready(
                fd,
                writable=writable,
                latch=latch,
                timeout=POLL_SLICE if timeout is None else min(timeout, POLL_SLICE),
                wake=wake,
            )

        monkeypatch.setattr(_archive_deadline, "wait_ready", wait_slice)
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a CLI that exits on its own while its grandchild holds both pipes.
        tail = f"os.write(1, b'archive')\nos.write(2, b'boom\\n')\nos._exit({status})\n"
        client = _archive_client(holder(tail), grandchild, monkeypatch, idle=_IDLE)

        # When the archive is consumed under the idle bound.
        with _diagnostic_scope(concurrent):
            archive = client.image.save("sample")
            if status == 0:
                assert _within(lambda: b"".join(archive)) == b"archive"
            else:
                with pytest.raises(DockerException) as failure:
                    _within(lambda: list(archive))

                # Then the leader's own status and stderr are reported.
                assert failure.value.return_code == status
                assert failure.value.stderr == "boom\n"

        # And the group that held the pipes is gone.
        grandchild.started()
        grandchild.assert_gone()


def test_save_failure_stderr_read_is_bounded_while_only_stderr_stays_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a failing save whose stdout reaches EOF but whose grandchild keeps stderr.
        tail = "os.write(1, b'archive')\nos.write(2, b'boom\\n')\nos._exit(3)\n"
        client = _archive_client(
            _stderr_holder(tail), grandchild, monkeypatch, idle=_IDLE
        )
        archive = client.image.save("sample")

        # When the failure path reads stderr.
        with pytest.raises(DockerException) as failure:
            _within(lambda: list(archive))

        # Then it didn't block past the bound, and kept the stderr it could read.
        assert failure.value.return_code == 3
        assert failure.value.stderr == "boom\n"
        grandchild.started()
        grandchild.assert_gone()


@pytest.mark.parametrize("idle", [None, _IDLE], ids=["no-idle-bound", "idle-bound"])
def test_save_failure_stderr_overflow_does_not_wait_for_a_descendant_holding_stderr(
    idle: float | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a failing save over the client's output cap whose grandchild keeps
        # stderr open, so no EOF is coming.
        tail = "os.write(1, b'archive')\nos.write(2, b'e' * 65)\nos._exit(3)\n"
        client = _archive_client(
            _stderr_holder(tail), grandchild, monkeypatch, idle=idle, cap=64
        )

        # When the failure path reads one byte past the cap.
        with pytest.raises(ObservationLimitError) as overflow:
            _within(lambda: list(client.image.save("sample")))

        # Then it stopped there and the group that held stderr is gone.
        assert (overflow.value.reason, overflow.value.limit) == ("response", 64)
        grandchild.started()
        grandchild.assert_gone()


_FLOOD = 4 * 65536
_BLOCK = 65536
_ARCHIVE = bytes([0, 255, 10]) * 30000


class _Gate:
    """Pipes a stand-in CLI inherits: it waits for one byte and reports on the other."""

    def __init__(self) -> None:
        self._go_read, self._go_write = os.pipe()
        self._status_read, self._status_write = os.pipe()
        self.fds = (self._go_read, self._status_write)
        self.argv = (str(self._go_read), str(self._status_write))

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        for descriptor in (
            self._go_read,
            self._go_write,
            self._status_read,
            self._status_write,
        ):
            os.close(descriptor)

    def go(self) -> None:
        """Let the CLI continue past its wait."""
        os.write(self._go_write, b"g")

    def reported(self) -> bool:
        """Say whether the CLI reported within the bounded wait."""
        ready, _, _ = select.select([self._status_read], [], [], BOUNDED_WAIT)
        if ready:
            os.read(self._status_read, 1)
        return bool(ready)


def _flooding_cli(
    *,
    block: int = 0,
    pause: bool = False,
    archive: bool = False,
    tail: bytes = b"",
    status: int = 0,
    linger: bool = False,
) -> str:
    """Return stand-in CLI code that fills stderr past any pipe mid-archive.

    The CLI writes ``block`` archive bytes, waits for a go byte if ``pause``,
    writes ``_FLOOD`` bytes to stderr and reports on the status descriptor. Then
    it writes ``_ARCHIVE`` if ``archive`` and ``tail`` to stderr, and exits with
    ``status`` or, if ``linger``, stays silent until killed. ``sys.argv[1:3]``
    are the go and status descriptors.
    """
    rest = f"out.write(bytes([0, 255, 10]) * {len(_ARCHIVE) // 3}); out.flush()\n"
    return (
        "import os, sys, threading\n"
        "go, report = int(sys.argv[1]), int(sys.argv[2])\n"
        "out, err = sys.stdout.buffer, sys.stderr.buffer\n"
        f"out.write(b'a' * {block}); out.flush()\n"
        + ("os.read(go, 1)\n" if pause else "")
        + f"err.write(b'e' * {_FLOOD}); err.flush()\n"
        + "os.write(report, b'F')\n"
        + (rest if archive else "")
        + f"err.write({tail!r}); err.flush()\n"
        + ("threading.Event().wait()\n" if linger else f"os._exit({status})\n")
    )


@contextmanager
def _flooded_client(
    code: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    observer: Callable[[TelemetryRecord], None] | None = None,
) -> Generator[tuple[DockerClient, _Gate]]:
    """Yield a client whose save CLI runs ``code``, killing a stalled child at exit."""
    launched: list[Popen[bytes]] = []
    with _Gate() as gate:

        def launch(
            command: list[str],
            *,
            stdin: int | None,
            stdout: int,
            stderr: int | None,
            env: Mapping[str, str],
            bufsize: int,
            start_new_session: bool,
        ) -> Popen[bytes]:
            process = Popen(
                command,
                stdin=stdin,
                stdout=stdout,
                stderr=stderr,
                env=env,
                bufsize=bufsize,
                start_new_session=start_new_session,
                pass_fds=gate.fds,
            )
            launched.append(process)
            return process

        monkeypatch.setattr(cli_wrapper, "Popen", launch)
        client = DockerClient(
            client_call=[sys.executable, "-c", code, *gate.argv],
            telemetry_observer=observer,
        )
        monkeypatch.setattr(client.image, "inspect", lambda images: [])
        try:
            yield client, gate
        finally:
            for process in launched:
                with suppress(ProcessLookupError):
                    process.kill()


def _watch_stderr_reads(monkeypatch: pytest.MonkeyPatch, size: int) -> Event:
    """Return an Event that an owner sets once it has read ``size`` stderr bytes."""
    drained = Event()
    record_read = ArchiveDeadline.record_read

    def counting(self: ArchiveDeadline, pipe: IO[bytes], chunk: bytes) -> None:
        record_read(self, pipe, chunk)
        if self.stderr_bytes is not None and self.stderr_bytes >= size:
            drained.set()

    monkeypatch.setattr(ArchiveDeadline, "record_read", counting)
    return drained


def _record_owners(monkeypatch: pytest.MonkeyPatch) -> list[ArchiveDeadline]:
    """Record each lazy save's owner, built with no keyword beyond the defaults."""
    owners: list[ArchiveDeadline] = []

    class Recording(ArchiveDeadline):
        def __init__(
            self,
            process: Popen[bytes],
            command: list[str],
            deadline: float | None,
            *,
            raw: bool,
            observation: ObservationState | None = None,
        ) -> None:
            super().__init__(
                process, command, deadline, raw=raw, observation=observation
            )
            owners.append(self)

    monkeypatch.setattr(cli_wrapper, "ArchiveDeadline", Recording)
    return owners


def _first_block(archive: Iterator[bytes]) -> bytes:
    """Read ``_BLOCK`` archive bytes, however a bounded save splits them."""
    block = b""
    while len(block) < _BLOCK:
        block += next(archive)
    return block


@pytest.mark.parametrize("status", [0, 3], ids=["success", "failure"])
def test_lazy_save_drains_stderr_that_fills_before_the_first_archive_byte(
    status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    tail = b"boom\n" if status else b""
    code = _flooding_cli(archive=True, tail=tail, status=status)
    with _flooded_client(code, monkeypatch) as (client, _):
        # Given a CLI that fills stderr past any pipe before its first archive byte.
        archive = client.image.save("sample")

        # When the archive is read, which the CLI cannot start writing unless
        # something drains stderr independently of it.
        # Then success keeps every archive byte and failure keeps all of stderr.
        if status == 0:
            assert _within(lambda: b"".join(archive)) == _ARCHIVE
        else:
            with pytest.raises(DockerException) as failure:
                _within(lambda: list(archive))
            assert failure.value.return_code == status
            assert failure.value.stderr == "e" * _FLOOD + "boom\n"


@pytest.mark.parametrize("timeout", [None, 60.0], ids=["unbounded", "bounded"])
@pytest.mark.parametrize("status", [0, 3], ids=["success", "failure"])
def test_lazy_save_drains_a_full_stderr_pipe_while_the_consumer_is_paused(
    timeout: float | None, status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    records: list[TelemetryRecord] = []
    tail = b"boom\n" if status else b""
    code = _flooding_cli(
        block=_BLOCK, pause=True, archive=True, tail=tail, status=status
    )
    drained = _watch_stderr_reads(monkeypatch, _FLOOD)
    with _flooded_client(code, monkeypatch, observer=records.append) as (client, gate):
        # Given a consumer that paused after its first archive block.
        archive = client.image.save("sample", timeout=timeout)
        chunks = [next(archive)]
        while sum(len(chunk) for chunk in chunks) < _BLOCK:
            chunks.append(next(archive))

        # When the CLI then fills stderr past any pipe while nothing reads the archive.
        gate.go()

        # Then it is never blocked on stderr, and the whole flood is drained meanwhile.
        assert gate.reported(), "the CLI stayed blocked writing stderr"
        assert drained.wait(BOUNDED_WAIT)

        # And the consumer resumes with every archive byte, in the blocks it would
        # have had without the flood, or with the failure and all of its stderr.
        if status == 0:
            chunks += _within(lambda: list(archive))
        else:
            with pytest.raises(DockerException) as failure:
                _within(lambda: chunks.extend(archive))
            assert failure.value.return_code == status
            assert failure.value.stderr == "e" * _FLOOD + "boom\n"
    assert b"".join(chunks) == b"a" * _BLOCK + _ARCHIVE
    if timeout is None:
        assert [len(chunk) for chunk in chunks] == [
            _BLOCK,
            _BLOCK,
            len(_ARCHIVE) - _BLOCK,
        ]
    completed = records[-1]
    assert isinstance(completed, CompletionRecord)
    assert (
        completed.outcome,
        completed.return_code,
        completed.stdout_bytes,
        completed.stderr_bytes,
    ) == (
        "success" if status == 0 else "failure",
        status,
        _BLOCK + len(_ARCHIVE),
        _FLOOD + len(tail),
    )


def test_closing_a_paused_save_whose_stderr_filled_releases_every_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    records: list[TelemetryRecord] = []
    owners = _record_owners(monkeypatch)
    drained = _watch_stderr_reads(monkeypatch, _FLOOD)
    code = _flooding_cli(block=_BLOCK, pause=True, linger=True)
    with _flooded_client(code, monkeypatch, observer=records.append) as (client, gate):
        # Given a paused save whose CLI filled stderr and then went quiet.
        archive = client.image.save("sample")
        assert isinstance(archive, Generator)
        assert _first_block(archive) == b"a" * _BLOCK
        gate.go()
        assert gate.reported(), "the CLI stayed blocked writing stderr"
        assert drained.wait(BOUNDED_WAIT)

        # When the consumer closes the archive.
        archive.close()

    # Then its reader and watcher ended, its pipes closed and its child was killed
    # and reaped, with every byte the reader took counted.
    (owner,) = owners
    assert owner.concurrent and len(owner._readers) == 1
    assert all(not reader.is_alive() for reader in owner._readers)
    assert not owner.thread.is_alive()
    assert owner.process.returncode == -signal.SIGKILL
    assert all(
        pipe.closed
        for pipe in (owner.process.stdout, owner.process.stderr)
        if pipe is not None
    )
    assert owner._wake is not None and owner._wake.fileno() is None
    completed = records[-1]
    assert isinstance(completed, CompletionRecord)
    assert (
        len(records),
        completed.outcome,
        completed.stdout_bytes,
        completed.stderr_bytes,
    ) == (2, "closed", _BLOCK, _FLOOD)


@pytest.mark.parametrize("stop", ["cancel", "deadline"])
def test_a_stop_ends_a_paused_save_whose_stderr_filled_and_joins_its_reader(
    stop: Literal["cancel", "deadline"], monkeypatch: pytest.MonkeyPatch
) -> None:
    records: list[TelemetryRecord] = []
    owners = _record_owners(monkeypatch)
    drained = _watch_stderr_reads(monkeypatch, _FLOOD)
    cancel = CancelToken()
    policy = InspectionPolicy(
        max_references=1, max_argv_bytes=65536, max_response_bytes=1024
    )
    code = _flooding_cli(block=_BLOCK, pause=True, linger=True)
    with _flooded_client(code, monkeypatch, observer=records.append) as (client, gate):
        # Given a save, first iterated in a scope, paused while its CLI fills stderr.
        archive = client.image.save(
            "sample", timeout=2.0 if stop == "deadline" else None
        )
        with observation(policy, cancel=cancel):
            assert _first_block(archive) == b"a" * _BLOCK
        gate.go()
        assert gate.reported(), "the CLI stayed blocked writing stderr"
        assert drained.wait(BOUNDED_WAIT)

        # When the scope is cancelled or the command deadline passes.
        if stop == "cancel":
            cancel.set()
        (owner,) = owners
        assert owner.released.wait(BOUNDED_WAIT)

        # Then its reader ended and its child was killed and reaped, and the stop is
        # reported on resumption, once.
        assert len(owner._readers) == 1
        assert all(not reader.is_alive() for reader in owner._readers)
        assert owner.process.returncode == -signal.SIGKILL
        with pytest.raises(ObservationCancelled if stop == "cancel" else DockerTimeout):
            next(archive)
        assert list(archive) == []
    assert all(
        pipe.closed
        for pipe in (owner.process.stdout, owner.process.stderr)
        if pipe is not None
    )
    completed = records[-1]
    assert isinstance(completed, CompletionRecord)
    assert (len(records), completed.outcome, completed.stderr_bytes) == (
        2,
        "cancelled" if stop == "cancel" else "timeout",
        _FLOOD,
    )


def test_a_successful_save_ignores_a_descendant_that_still_holds_stderr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a successful save whose CLI exited while a grandchild holds stderr.
        tail = "os.write(1, b'archive')\nos._exit(0)\n"
        client = _archive_client(_stderr_holder(tail), grandchild, monkeypatch)

        # When the archive is consumed.
        archive = client.image.save("sample")

        # Then it ends without waiting for diagnostics nobody uses, and signals nothing.
        assert _within(lambda: b"".join(archive)) == b"archive"
        grandchild.started()
        grandchild.assert_alive()


def test_the_command_deadline_does_not_cut_the_diagnostics_wait_after_a_natural_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a failed save whose grandchild keeps stderr open, with a command
        # deadline far inside the idle bound.
        tail = "os.write(1, b'archive')\nos.write(2, b'boom\\n')\nos._exit(3)\n"
        client = _archive_client(
            _stderr_holder(tail), grandchild, monkeypatch, idle=3 * _IDLE
        )
        archive = client.image.save("sample", timeout=_IDLE)

        # When the deadline passes while the diagnostics wait on the grandchild.
        with pytest.raises(DockerException) as failure:
            _within(lambda: list(archive))

        # Then only the idle bound ended the wait: the leader's own status and
        # stderr are reported, never a timeout.
        assert not isinstance(failure.value, DockerTimeout)
        assert (failure.value.return_code, failure.value.stderr) == (3, "boom\n")
        grandchild.started()
        grandchild.assert_gone()


@pytest.mark.parametrize("concurrent", [False, True], ids=["legacy", "concurrent"])
@pytest.mark.parametrize("status", [0, 4])
def test_load_abandons_an_idle_drain_and_reports_the_leader_status(
    concurrent: bool, status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    with Grandchild() as grandchild:
        # Given a load whose CLI exits on its own while its grandchild holds stdout.
        tail = (
            "sys.stdin.buffer.read()\n"
            "os.write(1, b'Loaded image: sample\\n')\n"
            "os.write(2, b'boom\\n')\n"
            f"os._exit({status})\n"
        )
        client = _archive_client(holder(tail), grandchild, monkeypatch, idle=_IDLE)

        # When the bytes are loaded under the idle bound.
        with _diagnostic_scope(concurrent):
            if status == 0:
                assert _within(lambda: client.image.load(b"input")) == ["sample"]
            else:
                with pytest.raises(DockerException) as failure:
                    _within(lambda: client.image.load(b"input"))

                # Then the leader's status, and stderr when it is drained, survive.
                assert failure.value.return_code == status
                assert failure.value.stderr == ("boom\n" if concurrent else None)
        if concurrent:
            grandchild.started()
            grandchild.assert_gone()


def test_a_paused_save_consumer_is_not_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a save with diagnostics whose CLI exited and whose grandchild is silent.
        client = _archive_client(
            holder("os.write(1, b'first')\nos._exit(0)\n"),
            grandchild,
            monkeypatch,
            idle=_IDLE,
        )
        with _diagnostic_scope(True):
            archive = client.image.save("sample")
            assert next(archive) == b"first"
            grandchild.started()

            # When the consumer pauses for several idle bounds.
            assert not Event().wait(3 * _IDLE)

            # Then nothing was killed, and the archive still completes once released.
            grandchild.assert_alive()
            assert _within(lambda: list(archive)) == []


def test_save_without_the_idle_bound_still_waits_for_the_holder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given the default client and a CLI whose grandchild holds stdout after exit.
        client = _archive_client(
            holder("os.write(1, b'archive')\n"), grandchild, monkeypatch
        )
        archive = client.image.save("sample")
        outcome: list[bytes] = []
        consumer = Thread(target=lambda: outcome.append(b"".join(archive)), daemon=True)
        consumer.start()
        grandchild.started()

        # When several idle bounds pass.
        assert not Event().wait(3 * _IDLE)

        # Then the consumer still waits, untimed, and ends when the grandchild lets go.
        assert consumer.is_alive()
        grandchild.assert_alive()
        consumer.join(BOUNDED_WAIT)
        assert outcome == [b"archive"]


@pytest.mark.parametrize("concurrent", [False, True], ids=["default", "allowance"])
def test_idle_bound_never_signals_a_launch_whose_pipes_reach_eof(
    concurrent: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a save whose grandchild released the pipes before the CLI exited.
        client = _archive_client(
            holder("os.write(1, b'x\\n')\n", holds_output=False),
            grandchild,
            monkeypatch,
            idle=_IDLE,
        )

        # When it is consumed to the end under the idle bound.
        with _diagnostic_scope(concurrent):
            archive = client.image.save("sample")
            assert _within(lambda: b"".join(archive)) == b"x\n"

        # Then the bound signalled nothing.
        grandchild.started()
        grandchild.assert_alive()


@pytest.mark.parametrize("concurrent", [False, True], ids=["legacy", "concurrent"])
def test_idle_bound_ends_a_blocked_read_at_eof_and_keeps_the_exit_status(
    concurrent: bool,
) -> None:
    state = scope_state(archive_stderr=1024) if concurrent else None
    with _holding_descendant("os._exit(0)\n", piped_stderr=concurrent) as (
        process,
        command,
    ):
        stdout = process.stdout
        assert stdout is not None
        owner = ArchiveDeadline(
            process,
            command,
            None,
            raw=False,
            observation=state,
            post_exit_drain_idle_timeout=_IDLE,
        )
        started = monotonic()

        # When a read waits for output only the descendant could still write.
        assert _within(lambda: owner.read(stdout)) == b""

        # Then it ended no earlier than the bound, without an error or an expiry.
        assert monotonic() - started >= _IDLE
        owner.check()
        assert owner.wait() == 0 and not owner.expired
        owner.close()
        assert process.returncode == 0 and not owner.thread.is_alive()
        if concurrent:
            assert owner.diagnostics() == b""


def test_idle_bound_replaces_the_untimed_wait_but_not_the_command_deadline() -> None:
    with _holding_descendant("os._exit(0)\n") as (process, command):
        stdout = process.stdout
        assert stdout is not None
        owner = ArchiveDeadline(
            process,
            command,
            monotonic() + 0.4,
            raw=False,
            post_exit_drain_idle_timeout=0.8,
        )

        # When the command deadline passes after the CLI exited on its own.
        assert _within(lambda: owner.read(stdout)) == b""

        # Then the read ended through the idle bound, never as a DockerTimeout.
        assert not owner.expired and owner.wait() == 0
        owner.close()


@pytest.mark.parametrize("concurrent", [False, True], ids=["legacy", "concurrent"])
def test_scope_deadline_wins_over_the_idle_bound(concurrent: bool) -> None:
    state = scope_state(
        deadline=monotonic() + 0.4, archive_stderr=1024 if concurrent else None
    )
    with _holding_descendant("os._exit(0)\n", piped_stderr=concurrent) as (
        process,
        command,
    ):
        stdout = process.stdout
        assert stdout is not None
        owner = ArchiveDeadline(
            process,
            command,
            None,
            raw=False,
            observation=state,
            post_exit_drain_idle_timeout=30,
        )

        with pytest.raises(ObservationTimeout):
            _within(lambda: owner.read(stdout))

        owner.close()


def _recording_waits(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[float | None], list[float | None], Event]:
    """Record every pipe-wait and Event-wait timeout the archive owner makes.

    Returns:
        The pipe-wait timeouts, the Event-wait timeouts and an Event set by the
        first pipe wait.
    """
    pipe_waits: list[float | None] = []
    event_waits: list[float | None] = []
    blocked = Event()
    wait_ready = _archive_deadline.wait_ready

    def record(
        fd: int,
        *,
        writable: bool = False,
        latch: WakeLatch | None = None,
        timeout: float | None = None,
        wake: WakeLatch | None = None,
    ) -> None:
        pipe_waits.append(timeout)
        blocked.set()
        wait_ready(fd, writable=writable, latch=latch, timeout=timeout, wake=wake)

    class RecordingEvent(Event):
        @override
        def wait(self, timeout: float | None = None) -> bool:
            event_waits.append(timeout)
            return super().wait(timeout)

    monkeypatch.setattr(_archive_deadline, "wait_ready", record)
    monkeypatch.setattr(_archive_deadline, "Event", RecordingEvent)
    return pipe_waits, event_waits, blocked


@pytest.mark.parametrize("idle", [None, 30.0], ids=["no-idle", "idle"])
@pytest.mark.parametrize("concurrent", [False, True], ids=["legacy", "concurrent"])
def test_wake_capable_token_ends_a_blocked_read_without_any_timer(
    concurrent: bool, idle: float | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipe_waits, event_waits, blocked = _recording_waits(monkeypatch)
    cancel = CancelToken()
    state = scope_state(cancel=cancel, archive_stderr=1024 if concurrent else None)
    before = set(threading.enumerate())
    with Popen(
        _BLOCKER, stdout=PIPE, stderr=PIPE if concurrent else None, bufsize=0
    ) as process:
        assert process.stdout is not None
        stdout = process.stdout
        owner = ArchiveDeadline(
            process,
            _BLOCKER,
            None,
            raw=False,
            observation=state,
            post_exit_drain_idle_timeout=idle,
        )
        outcome: list[BaseException] = []

        def consume() -> None:
            try:
                owner.read(stdout)
            except ObservationCancelled as error:
                outcome.append(error)

        reader = Thread(target=consume, daemon=True)
        reader.start()
        assert blocked.wait(timeout=3)

        # When the token is set while the read waits.
        cancel.set()
        reader.join(timeout=BOUNDED_WAIT)

        # Then the read ends cancelled, and no wait of the owner ever had a timer.
        assert not reader.is_alive()
        assert [type(error) for error in outcome] == [ObservationCancelled]
        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL
        owner.close()
    assert pipe_waits and all(timeout is None for timeout in pipe_waits)
    assert event_waits and all(timeout is None for timeout in event_waits)
    assert set(threading.enumerate()) == before


def test_wake_capable_token_ends_a_saturated_write_without_any_timer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pipe_waits, event_waits, blocked = _recording_waits(monkeypatch)
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    cancel = CancelToken()
    state = scope_state(cancel=cancel)
    with Popen(command, stdin=PIPE, bufsize=0) as process:
        assert process.stdin is not None
        stdin = process.stdin
        owner = ArchiveDeadline(process, command, None, raw=False, observation=state)
        outcome: list[BaseException] = []

        def feed() -> None:
            try:
                owner.write(stdin, b"x" * (8 * 1024 * 1024))
            except ObservationCancelled as error:
                outcome.append(error)

        writer = Thread(target=feed, daemon=True)
        writer.start()
        assert blocked.wait(timeout=3)

        cancel.set()
        writer.join(timeout=BOUNDED_WAIT)

        assert not writer.is_alive()
        assert [type(error) for error in outcome] == [ObservationCancelled]
        owner.thread.join(timeout=3)
        assert process.returncode == -signal.SIGKILL and stdin.closed
        owner.close()
    assert pipe_waits and all(timeout is None for timeout in pipe_waits)
    assert event_waits and all(timeout is None for timeout in event_waits)


def test_a_plain_token_beside_a_wake_capable_one_keeps_the_bounded_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pipe_waits, _, blocked = _recording_waits(monkeypatch)
    plain = Event()
    policy = InspectionPolicy(
        max_references=1, max_argv_bytes=65536, max_response_bytes=1024
    )
    with (
        observation(policy, cancel=plain),
        observation(policy, cancel=CancelToken()) as state,
    ):
        pass
    with Popen(_BLOCKER, stdout=PIPE, bufsize=0) as process:
        assert process.stdout is not None
        stdout = process.stdout
        owner = ArchiveDeadline(process, _BLOCKER, None, raw=False, observation=state)
        outcome: list[BaseException] = []

        def consume() -> None:
            try:
                owner.read(stdout)
            except ObservationCancelled as error:
                outcome.append(error)

        reader = Thread(target=consume, daemon=True)
        reader.start()
        assert blocked.wait(timeout=3)

        plain.set()
        reader.join(timeout=BOUNDED_WAIT)

        assert [type(error) for error in outcome] == [ObservationCancelled]
        owner.close()
    assert pipe_waits
    assert all(
        timeout is not None and timeout <= CANCEL_CHECK for timeout in pipe_waits
    )


@pytest.mark.parametrize("fail_at", [1, 2])
def test_owner_start_failure_closes_the_nudge_latch(
    fail_at: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    latches: list[WakeLatch] = []
    starts = 0

    class RecordingLatch(WakeLatch):
        def __init__(self) -> None:
            super().__init__()
            latches.append(self)

    class FailingThread(Thread):
        @override
        def start(self) -> None:
            nonlocal starts
            starts += 1
            if starts == fail_at:
                raise RuntimeError("can't start new thread")
            super().start()

    monkeypatch.setattr(_archive_deadline, "WakeLatch", RecordingLatch)
    monkeypatch.setattr(_archive_deadline, "Thread", FailingThread)
    command = [sys.executable, "-c", "import time; time.sleep(60)"]
    with Popen(command, stdout=PIPE, bufsize=0) as process:
        with pytest.raises(RuntimeError):
            ArchiveDeadline(
                process,
                command,
                monotonic() + 30,
                raw=False,
                post_exit_drain_idle_timeout=_IDLE,
            )

        assert process.wait(timeout=3) == -signal.SIGKILL
    assert latches and all(latch.fileno() is None for latch in latches)


def test_wake_capable_scope_without_the_idle_bound_cancels_a_failure_stderr_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stderr_read = Event()
    stalled = Event()
    late_waits: list[float | None] = []
    record_read = ArchiveDeadline.record_read
    wait_ready = _archive_deadline.wait_ready

    def reading(owner: ArchiveDeadline, pipe: IO[bytes], chunk: bytes) -> None:
        record_read(owner, pipe, chunk)
        if owner.stderr_bytes == len(b"boom\n"):
            stderr_read.set()

    def record(
        fd: int,
        *,
        writable: bool = False,
        latch: WakeLatch | None = None,
        timeout: float | None = None,
        wake: WakeLatch | None = None,
    ) -> None:
        if stderr_read.is_set():
            late_waits.append(timeout)
            stalled.set()
        wait_ready(fd, writable=writable, latch=latch, timeout=timeout, wake=wake)

    monkeypatch.setattr(ArchiveDeadline, "record_read", reading)
    monkeypatch.setattr(_archive_deadline, "wait_ready", record)
    cancel = CancelToken()
    policy = InspectionPolicy(
        max_references=1, max_argv_bytes=65536, max_response_bytes=1024
    )
    with (
        Grandchild() as grandchild,
        open(os.devnull, "rb") as null,
        stdin_from(null.fileno()),
    ):
        # Given a failed save whose stdout ended while a grandchild keeps stderr,
        # in a scope with only a wake-capable token and no idle bound.
        tail = "os.write(1, b'archive')\nos.write(2, b'boom\\n')\nos._exit(3)\n"
        client = _archive_client(_stderr_holder(tail), grandchild, monkeypatch)
        outcome: list[BaseException] = []
        with pytest.raises(ObservationCancelled), observation(policy, cancel=cancel):
            archive = client.image.save("sample")

            def consume() -> None:
                try:
                    list(archive)
                except ObservationCancelled as error:
                    outcome.append(error)

            consumer = Thread(target=copy_context().run, args=(consume,), daemon=True)
            consumer.start()
            assert stalled.wait(BOUNDED_WAIT)

            # When the token is set while the failure path waits for stderr.
            cancel.set()
            consumer.join(BOUNDED_WAIT)

            # Then the wait ended cancelled, and it never had a timer.
            assert not consumer.is_alive()
            assert [type(error) for error in outcome] == [ObservationCancelled]
            assert late_waits and all(timeout is None for timeout in late_waits)
            grandchild.started()
            grandchild.assert_gone()


def test_idle_bound_never_abandons_drains_whose_pipes_already_reached_eof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    kills: list[Popen[bytes]] = []
    drains = 0
    both_waiting = Event()
    gate = Event()
    guard = threading.Lock()
    kill_launch = _archive_deadline.kill_launch
    wait_ready = _archive_deadline.wait_ready

    def record_kill(process: Popen[bytes]) -> None:
        kills.append(process)
        kill_launch(process)

    def stall(
        fd: int,
        *,
        writable: bool = False,
        latch: WakeLatch | None = None,
        timeout: float | None = None,
        wake: WakeLatch | None = None,
    ) -> None:
        nonlocal drains
        if wake is None:
            wait_ready(fd, writable=writable, latch=latch, timeout=timeout)
            return
        with guard:
            drains += 1
            if drains == 2:
                both_waiting.set()
        wait_ready(fd, writable=writable, latch=latch, timeout=timeout, wake=wake)
        gate.wait()

    monkeypatch.setattr(_archive_deadline, "kill_launch", record_kill)
    monkeypatch.setattr(_archive_deadline, "wait_ready", stall)
    with Grandchild() as grandchild:
        command = [sys.executable, "-c", holder("os._exit(0)\n"), *grandchild.argv]
        with Popen(
            command, stdout=PIPE, stderr=PIPE, bufsize=0, pass_fds=grandchild.fds
        ) as process:
            stdout = process.stdout
            assert stdout is not None
            owner = ArchiveDeadline(
                process,
                command,
                None,
                raw=False,
                observation=scope_state(archive_stderr=1024),
                post_exit_drain_idle_timeout=_IDLE,
            )
            outcome: list[bytes] = []
            consumer = Thread(
                target=lambda: outcome.append(owner.read(stdout)), daemon=True
            )
            consumer.start()
            assert both_waiting.wait(BOUNDED_WAIT)
            grandchild.started()

            # Given both drains waited on a descendant that now exits, so EOF is
            # ready on both pipes while their readers have not been scheduled.
            grandchild.assert_alive()

            # When the idle bound elapses at that moment.
            assert not Event().wait(3 * _IDLE)
            gate.set()
            consumer.join(BOUNDED_WAIT)

            # Then nothing was killed: both drains simply reached EOF.
            assert outcome == [b""]
            assert owner.wait() == 0
            owner.close()
            assert not kills
