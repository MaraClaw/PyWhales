"""Deadline ownership for direct binary archive subprocesses."""

import os
from collections.abc import Callable, Generator, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from functools import partial
from subprocess import Popen
from threading import Event, Lock, Thread
from time import monotonic
from typing import IO, TYPE_CHECKING, Final, Literal

from pywhales._readiness import (
    CANCEL_CHECK,
    WakeLatch,
    await_exit,
    bounded_wait,
    kill_launch,
    read_ready_now,
    reap_launch,
    unwind_launch,
    wait_ready,
    watch_leader,
)
from pywhales.exceptions import (
    DockerTimeout,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)

if TYPE_CHECKING:
    from pywhales._observation import ObservationState, _ChildReservation

type _Stop = Literal["command", "timeout", "cancelled", "limit"]

_CHUNK_BYTES: Final = 65536
_EXIT_GRACE: Final = 1.0


class ArchiveDeadline:
    """Account for archive pipe I/O and stop an expired local child.

    Counters include successful writes and reads, never submitted buffer sizes.
    The pipe lock serializes caller I/O with watchdog drains. Reap the process
    and join thread before publishing counters; a deadline is optional.

    The child's exit is detected without reaping it; ``close()`` reaps it.
    Every stop goes through ``kill_launch()``, so a launch with its own process
    group loses the whole group, including a plugin that still holds a pipe
    after the CLI exited. A transfer that ``wait()`` completed signals nothing.

    Pipe waits are readiness waits made under the pipe lock, so the watchdog
    never closes a pipe beneath one. A wait lasts the remaining time to the
    deadline, which is when the watchdog needs the lock to expire the child,
    and has no timer at all without a deadline or after a natural exit.

    An observation snapshotted at launch adds its own deadline and cancel
    tokens, and keeps them after its ``with`` block exits. The watchdog expires
    the child when the scope ends first, and ``check()`` then raises
    ``ObservationTimeout`` or ``ObservationCancelled`` once the child is
    reaped. A plain ``Event`` token adds only the bounded cancel check to a
    wait. When every token is a wake-capable ``CancelToken``, the watcher and
    each caller wait sign up for it instead and sleep without that timer, so
    setting it ends them at once. A command deadline reports ``DockerTimeout``
    only when strictly earlier than the scope's, and a set token wins over
    both, as in a captured run. After a natural exit nothing is left to stop,
    but ``check()`` still reports a scope that ended before the transfer was
    delivered.

    The snapshot's stream accounts are charged by ``read()`` only, which runs on
    the caller's thread. The first read past a limit kills the child and stops
    the transfer through the same path a cancellation takes, so ``check()``
    raises ``ObservationLimitError`` once the child is reaped. The watchdog's
    drain after a kill and ``record_read()`` only count bytes for telemetry:
    neither charges a scope account, so a stderr-selected ``DockerException``
    still wins unless a save's diagnostics pass ``diagnostics_limit``. A budget
    alone adds no timer to a wait.

    The snapshot's stdin accounts are charged by ``write()`` for the bytes each
    pipe write accepted, so partial writes count and competing uploads never pass
    a shared limit. A write that finds an account exhausted while input remains
    stops the transfer like a stream overflow: ``check()`` raises reason
    ``total_stdin`` once the child is reaped. An upload ending exactly at the
    limit succeeds, and the transfer keeps charging after its scope exits.

    The snapshot's aggregate I/O accounts cover the same two caller-thread paths:
    ``read()`` and ``write()`` are each allowed by and charged to them in one
    locked step, so concurrent launches in copied contexts never overspend them.
    A read may take one detection byte past a limit and stops the transfer with
    reason ``total_io``; a stream overflow wins a same-read tie, and a write that
    finds an account spent stops it the same way. Nothing spends an overflowed
    account afterwards. The watchdog's drains and the post-exit stderr
    ``record_read`` stay outside it, and the readiness waits hold no account lock.
    A scope with only that budget is retained, with a reaper, but adds no timer.

    A response limit, set only for a load that collects its stdout, counts the
    bytes ``read()`` and the concurrent stdout reader take, with or without a
    scope, and charges no response account. Each read is cut to one byte past
    what the limit still allows, so the first excess byte is the only one read
    beyond it. That byte stops the transfer with reason ``response`` through the
    same path as a stream overflow and wins a same-read tie with a stream or
    aggregate overflow. Diagnostic stderr and the watchdog's drains stay
    uncounted. A save's stderr has its own limit, ``diagnostics_limit``, not this one.

    An archive stderr allowance enables independent output readers for uploads
    and a diagnostic reader for saves. Per-pipe locks protect readiness waits;
    the accounting lock covers only nonblocking operations. The enabled watcher
    survives child exit until output EOF or closure, so inherited pipes remain
    cancellable. Diagnostic reads use their separate shared accounts even after
    reap, and retain at most the effective allowance, excluding the detection byte.

    A save needs no allowance for that reader: a child with a piped stderr and no
    piped stdin always gets it, so a CLI that fills stderr never blocks while the
    consumer pauses between archive blocks. Without an allowance the reads charge no
    account and keep at most ``diagnostics_limit`` bytes (all of them when it is
    ``None``); the reader drains the rest and only counts it. ``diagnostics()``
    ignores a successful command's stderr. For a failed command it waits for EOF or
    for the first byte past the limit, which kills the launch and raises
    ``ObservationLimitError`` of reason ``response``. Closing a transfer that
    ``wait()`` completed signals nothing, even if a descendant still holds stderr.
    The opt-in post-exit idle bound covers a drain that waits for output after
    the CLI exited on its own while a descendant still holds a pipe. Only
    waiting counts, so a paused save consumer or a drain at EOF is never idle.
    Once every open output drain has waited without data for the bound, the
    launch is killed through ``kill_launch()`` and each drain ends at EOF,
    keeping the exit status, the output read so far and the bytes still buffered
    in the pipes. A scope stop wins over it, and it adds no stop reason, error
    or timeout. Data or EOF that is already waiting when the bound elapses wins
    too: a final nonblocking readiness check precedes every abandonment, since a
    reader whose wait ended may not have run yet. An owner with only this bound
    still gets nonblocking pipes and a watcher.
    """

    def __init__(
        self,
        process: Popen[bytes],
        command: list[str],
        deadline: float | None,
        *,
        raw: bool,
        observation: ObservationState | None = None,
        reservation: _ChildReservation | None = None,
        post_exit_drain_idle_timeout: float | None = None,
        response_limit: int | None = None,
        diagnostics_limit: int | None = None,
    ) -> None:
        """Start the owner's workers for a launched archive child.

        Args:
            process: Child to account for, and on a stop kill and reap.
            command: Argument list, reported by a command timeout.
            deadline: Monotonic command deadline, or ``None`` for none.
            raw: Whether a command timeout may expose raw diagnostics.
            observation: Scope snapshotted at launch, or ``None`` when unobserved.
            reservation: Child capacity released once, when the leader exits.
            post_exit_drain_idle_timeout: Positive finite seconds an output drain
                may wait without data after the CLI exited on its own, or
                ``None`` to wait untimed. Expiry ends the drain at EOF without
                an error and keeps the exit status.
            response_limit: Positive byte limit on the stdout the caller collects,
                or ``None`` for none. The first byte past it stops the transfer
                with an ``ObservationLimitError`` of reason ``response``.
            diagnostics_limit: Positive byte limit on the stderr a save keeps when
                no archive stderr allowance applies, or ``None`` to keep it all.
                Bytes past it are read and dropped, and only a failed command
                reports them, as an ``ObservationLimitError`` of reason
                ``response``.
        """
        from pywhales._observation import needs_cancel_poll

        self.process = process
        self._reservation = reservation
        self.command = command
        self.deadline = deadline
        self.raw = raw
        self._scope = (
            observation
            if observation is not None and observation.binds_launches
            else None
        )
        self.bounded = deadline is not None or self._scope is not None
        tokens: tuple[Event, ...] = (
            () if self._scope is None else self._scope.cancel_tokens
        )
        self._poll_cancel = needs_cancel_poll(tokens)
        self._push_cancel = bool(tokens) and not self._poll_cancel
        self._idle = post_exit_drain_idle_timeout
        self._stop: _Stop | None = None
        self._stop_lock = Lock()
        self._limit: ObservationLimitError | None = None
        self._response_limit = response_limit
        self._response_read = 0
        self._diagnostics_limit = diagnostics_limit
        self._overflow: ObservationLimitError | None = None
        self.expired = False
        self.stdout: bytes | None = None
        self.stderr: bytes | None = None
        self.stdin_bytes: int | None = None if process.stdin is None else 0
        self.stdout_bytes: int | None = None if process.stdout is None else 0
        self.stderr_bytes: int | None = None if process.stderr is None else 0
        self.released = Event()
        self.lock = Lock()
        self._exited = Event()
        self._finished = False
        self.charged = bool(self._scope and self._scope.archive_stderr_accounts)
        self.concurrent = self.charged or (
            process.stdin is None and process.stderr is not None
        )
        self._retired = False
        self._wake: WakeLatch | None = None
        self._nudge: WakeLatch | None = None
        self._changed = Event()
        self._abandoned = Event()
        self._exit_at: float | None = None
        self._idle_start: float | None = None
        self._idle_lock = Lock()
        self._drain_waits: dict[IO[bytes], float] = {}
        self._stdout_done = Event()
        self._stderr_done = Event()
        self._diagnosed = Event()
        self._readers: list[Thread] = []
        self._worker_error: BaseException | None = None
        self._diagnostics = bytearray()
        self._load_output = bytearray()
        self._pipe_locks = {
            pipe: Lock()
            for pipe in (process.stdin, process.stdout, process.stderr)
            if pipe is not None
        }
        started: list[Thread] = []
        try:
            if self.concurrent:
                self._wake = WakeLatch()
            if self._idle is not None or (self._push_cancel and not self.concurrent):
                self._nudge = WakeLatch()
            for pipe in (process.stdin, process.stdout, process.stderr):
                if pipe is not None and (
                    self.bounded
                    or self.concurrent
                    or self._idle is not None
                    or (pipe is process.stdin and os.name != "nt")
                ):
                    os.set_blocking(pipe.fileno(), False)
            self._reaper = (
                Thread(
                    target=watch_leader, args=(process, self._publish_exit), daemon=True
                )
                if self.concurrent
                or deadline is not None
                or (
                    self._scope is not None
                    and (
                        self._scope.deadline is not None
                        or self._scope.cancel_tokens
                        or self._scope.stream_accounts
                        or self._scope.stdin_accounts
                        or self._scope.io_accounts
                    )
                )
                else None
            )
            self.thread = Thread(
                target=self._watch_concurrent if self.concurrent else self._watch,
                daemon=True,
            )
            if self._reaper is not None:
                self._reaper.start()
                started.append(self._reaper)
            if self.concurrent:
                for pipe in (process.stderr, process.stdout if process.stdin else None):
                    if pipe is not None:
                        reader = Thread(target=self._collect, args=(pipe,), daemon=True)
                        reader.start()
                        self._readers.append(reader)
                        started.append(reader)
            self.thread.start()
            started.append(self.thread)
        except BaseException:
            if self._wake is not None:
                self._wake.set()
            self._changed.set()
            unwind_launch(process, self._wake, started)
            if self._nudge is not None:
                self._nudge.close()
            if reservation is not None:
                reservation.release()
            raise

    def _publish_exit(self) -> None:
        """Release child capacity before publishing exit, without draining pipes.

        A legacy caller already blocked in a pipe wait is nudged, so it can start
        timing the idle bound from the exit.
        """
        if self._reservation is not None:
            self._reservation.release()
        if self._idle is not None:
            self._exit_at = monotonic()
        self._exited.set()
        self._changed.set()
        if self._nudge is not None and not self.concurrent:
            self._nudge.set()

    def _collect(self, pipe: IO[bytes]) -> None:
        """Drain an enabled output pipe without running caller iterator code."""
        try:
            while chunk := self._read_concurrent(pipe, 65536):
                if pipe is self.process.stdout:
                    self._load_output.extend(chunk)
        except BaseException as error:
            with self._stop_lock:
                if self._worker_error is None:
                    self._worker_error = error.with_traceback(None)
            assert self._wake is not None
            self._wake.set()
        finally:
            if pipe is self.process.stdout:
                self.stdout = bytes(self._load_output)
                self._stdout_done.set()
            else:
                self.stderr = bytes(self._diagnostics)
                self._stderr_done.set()
                self._diagnosed.set()
            self._changed.set()

    def _watch_concurrent(self) -> None:
        """Enforce stops through pipe EOF, independently of local child exit."""
        assert self._wake is not None
        try:
            with self._cancel_wakeups(self._changed.set):
                while True:
                    # Clear before reading state: a change made afterwards keeps
                    # the flag set, so the wait below returns at once.
                    self._changed.clear()
                    if self._wake.is_set():
                        break
                    running = not self._exited.is_set()
                    reason = self._stop_reason(running=running)
                    if reason is not None:
                        self._claim(reason)
                        self.expired = True
                        self._wake.set()
                        break
                    if (
                        not running
                        and self._stdout_done.is_set()
                        and self._stderr_done.is_set()
                    ):
                        break
                    self._changed.wait(self._watch_timeout(running=running))
            # A stop wakes readers too. Their done flags no longer prove EOF.
            stopped = self._wake.is_set() and not self._retired
            if stopped:
                kill_launch(self.process)
            for reader in self._readers:
                reader.join()
            if self.expired and not self.charged:
                # Preserve the watchdog's uncharged drain of unread stdout.
                stdout = self.process.stdout
                if stdout is not None:
                    with self._pipe_locks[stdout]:
                        self.stdout = self._drain(stdout)
            if self._wake.is_set():
                self._close_concurrent_pipes()
            if stopped:
                reap_launch(self.process)
        finally:
            assert self._reaper is not None
            self._reaper.join()
            self.released.set()

    def _close_concurrent_pipes(self) -> None:
        """Close only after each pipe's nonblocking operation or wait has ended."""
        for pipe, lock in self._pipe_locks.items():
            with lock:
                if not pipe.closed:
                    with suppress(BrokenPipeError):
                        pipe.close()

    def close(self) -> None:
        """Reap and join owned workers without replacing an active caller error.

        A transfer that ``wait()`` has not completed is stopped first, so a
        process group that still holds a pipe dies before its leader is reaped.
        Repeated calls are safe.
        """
        if self.concurrent:
            assert self._wake is not None
            self._retired = self._finished
            self._wake.set()
            self._changed.set()
            self.thread.join()
            self._close_concurrent_pipes()
            self._wake.close()
        else:
            if not self._finished:
                kill_launch(self.process)
            self.thread.join()
        if self.process.returncode is None:
            reap_launch(self.process)
        if self._nudge is not None:
            self._nudge.close()

    def wait(self) -> int:
        """Wait for the child's exit after a completed transfer, without reaping.

        Returns:
            The child's exit code, or the negated signal number that ended it.
        """
        self._exited.wait()
        self._finished = True
        return await_exit(self.process)

    def output(self) -> bytes:
        """Finish enabled upload output and surface any recorded stop after cleanup."""
        for reader in self._readers:
            reader.join()
        self.check()
        return bytes(self._load_output)

    def diagnostics(self, *, failed: bool = True) -> bytes:
        """Wait for the stderr a finished command's outcome needs.

        An owner charged to an archive stderr allowance always waits for the whole
        stderr and surfaces an allowance overflow. For any other owner a successful
        command's stderr is ignored. A failed command's is awaited until EOF or the
        first byte past ``diagnostics_limit``, so a descendant that keeps stderr
        open and keeps writing can't hold the failure back.

        Args:
            failed: Whether the command exited unsuccessfully.

        Returns:
            The stderr kept; empty when a successful command's is ignored.

        Raises:
            DockerTimeout: The command deadline expired and the child was reaped.
            ObservationTimeout: The observation deadline passed first.
            ObservationCancelled: An observation token was set.
            ObservationLimitError: The stderr allowance overflowed, or a failed
                command wrote more than ``diagnostics_limit`` bytes, which has
                reason ``response`` and kills the launch first, including its
                process group where it has one, so a descendant that keeps stderr
                open ends with it.
        """
        if not (failed or self.charged):
            return b""
        self._diagnosed.wait()
        self.check()
        if self._overflow is not None:
            kill_launch(self.process)
            raise self._overflow
        return bytes(self._diagnostics)

    def _retain(self, chunk: bytes) -> None:
        """Keep what fits of an uncharged stderr read and remember the rest; lock held.

        The reader goes on draining past ``diagnostics_limit`` so the CLI never
        blocks on a full pipe. The first byte past it is only remembered, and wakes
        a failed command's wait for the end of stderr.
        """
        limit = self._diagnostics_limit
        if limit is None:
            self._diagnostics += chunk
            return
        room = max(0, limit - len(self._diagnostics))
        self._diagnostics += chunk[:room]
        if room < len(chunk) and self._overflow is None:
            self._overflow = ObservationLimitError("response", limit, limit + 1)
            self._diagnosed.set()

    def _read_concurrent(self, pipe: IO[bytes], size: int) -> bytes:
        """Read with independent pipe ownership and no account lock during waits."""
        assert self._wake is not None
        wait_started = None
        with self._pipe_locks[pipe]:
            while not self._wake.is_set():
                with self.lock:
                    try:
                        if pipe is self.process.stderr and self.charged:
                            assert self._scope is not None
                            chunk, overflow = self._scope.read_archive_stderr(
                                size, partial(self._read, pipe)
                            )
                            limit = self._scope.policy.max_total_archive_stderr_bytes
                            assert limit is not None
                            retained = chunk if overflow is None else chunk[:-1]
                            self._diagnostics.extend(
                                retained[: max(0, limit - len(self._diagnostics))]
                            )
                            if overflow is not None:
                                self._exceed(overflow)
                                return b""
                        elif pipe is self.process.stderr:
                            chunk = self._read(pipe, size)
                            self._retain(chunk)
                        else:
                            chunk, overflow = self._read_charged(pipe, size)
                            if self._charge(chunk, overflow):
                                return b""
                    except BlockingIOError:
                        if self._abandoned.is_set():
                            # Nothing is buffered and no more will come.
                            if pipe is self.process.stdout:
                                self._stdout_done.set()
                                self._changed.set()
                            return b""
                    except ObservationLimitError as error:
                        self._exceed(error)
                        return b""
                    else:
                        if not chunk and pipe is self.process.stdout:
                            self._stdout_done.set()
                            self._changed.set()
                        return chunk
                wait_started = self._wait_concurrent(
                    pipe, writable=False, started=wait_started
                )
        return b""

    def _write_concurrent(self, pipe: IO[bytes], data: bytes) -> None:
        """Send input while the output workers make independent pipe progress."""
        assert self._wake is not None
        offset = 0
        view = memoryview(data)
        with self._pipe_locks[pipe]:
            while offset < len(data) and not self._wake.is_set():
                blocked = False
                with self.lock:
                    try:
                        end = offset + 4096 if os.name == "nt" else len(view)
                        written = self._send(pipe, view[offset:end])
                    except BlockingIOError:
                        blocked = True
                    except ObservationLimitError as error:
                        self._exceed(error)
                        return
                    else:
                        assert self.stdin_bytes is not None
                        self.stdin_bytes += written
                        offset += written
                if blocked:
                    self._wait_concurrent(pipe, writable=True)

    def _stop_reason(self, *, running: bool) -> _Stop | None:
        """Return why the transfer must stop now, in the captured path's precedence.

        A set cancel token wins, then a command deadline strictly earlier than the
        scope's (only while the child runs), then the scope deadline.
        """
        scope = self._scope
        if scope is not None and any(token.is_set() for token in scope.cancel_tokens):
            return "cancelled"
        now = monotonic()
        if (
            running
            and self.deadline is not None
            and now >= self.deadline
            and (
                scope is None
                or scope.deadline is None
                or self.deadline < scope.deadline
            )
        ):
            return "command"
        if scope is not None and scope.deadline is not None and now >= scope.deadline:
            return "timeout"
        return None

    def _remaining(self, *, running: bool = True) -> float | None:
        """Return seconds to the next deadline or cancel check; None means no timer.

        Once the child has exited, only the observation still applies. A scope
        whose tokens are all wake-capable needs no cancel check.
        """
        scope = self._scope
        ends = [
            end
            for end in (
                self.deadline if running else None,
                None if scope is None else scope.deadline,
            )
            if end is not None
        ]
        remaining = bounded_wait(min(ends) - monotonic()) if ends else None
        if self._poll_cancel:
            remaining = (
                CANCEL_CHECK if remaining is None else min(remaining, CANCEL_CHECK)
            )
        return remaining

    def _claim(self, reason: _Stop) -> None:
        """Record why the transfer stopped; the first reason is never replaced."""
        with self._stop_lock:
            if self._stop is None:
                self._stop = reason

    def _watch(self) -> None:
        try:
            if self._reaper is None:
                await_exit(self.process)
                self._publish_exit()
                return
            with self._cancel_wakeups(self._changed.set):
                while True:
                    self._changed.clear()
                    if self._exited.is_set():
                        break
                    reason = self._stop_reason(running=True)
                    if reason is not None:
                        self._claim(reason)
                        break
                    self._changed.wait(self._remaining())
            if self._exited.is_set() and self._stop != "limit":
                return
            self.expired = True
            kill_launch(self.process)
            await_exit(self.process)
            with self.lock:
                self.stdout = self._drain(self.process.stdout)
                self.stderr = self._drain(self.process.stderr)
                for pipe in (
                    self.process.stdin,
                    self.process.stdout,
                    self.process.stderr,
                ):
                    if pipe is not None and not pipe.closed:
                        pipe.close()
            reap_launch(self.process)
        finally:
            if self._reaper is not None:
                self._reaper.join()
            self.released.set()

    def _wait(self, pipe: IO[bytes], *, writable: bool) -> bool:
        """Wait for readiness while holding the pipe lock.

        Returns:
            False if a deadline has passed, or a wake-capable token was set, and
            the watchdog has yet to decide between expiry and a natural exit;
            the caller then releases the lock and waits for that decision.
        """
        if self._nudge is not None:
            with self._cancel_wakeups(self._nudge.set):
                self._nudge.clear()
                return self._wait_nudged(pipe, writable=writable)
        running = not self.released.is_set()
        timeout = self._remaining(running=running)
        if timeout is not None and timeout <= 0:
            return not running
        wait_ready(pipe.fileno(), writable=writable, timeout=timeout)
        return True

    def _wait_concurrent(
        self, pipe: IO[bytes], *, writable: bool, started: float | None = None
    ) -> float | None:
        """Wait on one pipe of a concurrent owner, holding only its pipe lock.

        With the idle bound, an output wait is registered as a drain wait: the
        watcher decides when every open drain has idled, and an abandonment
        wakes the wait through the nudge latch, which is never cleared. Return
        the idle start time so Windows slices (or a scope poll) do not restart it.
        """
        timeout = self._remaining(running=not self._exited.is_set())
        if self._idle is None or writable:
            wait_ready(
                pipe.fileno(), writable=writable, latch=self._wake, timeout=timeout
            )
            return None
        with self._draining(pipe, started) as started:
            wait_ready(
                pipe.fileno(), latch=self._wake, timeout=timeout, wake=self._nudge
            )
        return started

    def _wait_nudged(self, pipe: IO[bytes], *, writable: bool) -> bool:
        """Wait on a legacy pipe that an exit, a token or the idle bound can re-time.

        The caller registered the nudge for cancellation and cleared it before
        this reads any state, so a change made afterwards ends the wait. A wait
        for output after a natural exit starts the idle clock, which only data
        resets, and abandons the drain once the bound has elapsed, unless a
        scope stop is pending: that one is reported instead.

        Returns:
            What ``_wait`` returns.
        """
        running = not self.released.is_set()
        timeout = self._remaining(running=running)
        if self._push_cancel and self._stop_reason(running=running) == "cancelled":
            return not running
        if not writable and self._idle is not None and self._exited.is_set():
            now = monotonic()
            if self._idle_start is None:
                self._idle_start = now
            left = self._idle_start + self._idle - now
            if left <= 0:
                if self._stop_reason(running=False) is not None:
                    return not running
                if not read_ready_now((pipe.fileno(),)):
                    self._abandon()
                return True
            timeout = left if timeout is None else min(timeout, left)
        if timeout is not None and timeout <= 0:
            return not running
        wait_ready(pipe.fileno(), writable=writable, timeout=timeout, wake=self._nudge)
        return True

    @contextmanager
    def _draining(self, pipe: IO[bytes], started: float | None) -> Generator[float]:
        """Mark ``pipe`` as waiting for output, which is all the idle bound counts.

        Once the child exited, the watcher is woken to time the new wait; before
        that it has nothing to time, and the exit itself wakes it.
        """
        with self._idle_lock:
            if started is None:
                started = monotonic()
            self._drain_waits[pipe] = started
        if self._exited.is_set():
            self._changed.set()
        try:
            yield started
        finally:
            with self._idle_lock:
                del self._drain_waits[pipe]

    def _open_drains(self) -> list[IO[bytes]]:
        """Return the output pipes whose drain has not reached EOF."""
        return [
            pipe
            for pipe, done in (
                (self.process.stdout, self._stdout_done),
                (self.process.stderr, self._stderr_done),
            )
            if pipe is not None and not done.is_set()
        ]

    def _drain_idle_end(self, open_pipes: list[IO[bytes]]) -> float | None:
        """Return when the open output drains will all have idled, if all wait now.

        A drain that is not waiting (a paused save consumer, or one processing
        data) keeps the launch from being idle, and a drain at EOF no longer counts.
        The caller holds the idle lock.
        """
        assert self._idle is not None and self._exit_at is not None
        starts = [
            self._drain_waits[pipe] for pipe in open_pipes if pipe in self._drain_waits
        ]
        if not open_pipes or len(starts) < len(open_pipes):
            return None
        return max(self._exit_at, *starts) + self._idle

    def _watch_timeout(self, *, running: bool) -> float | None:
        """Return how long the concurrent watcher may sleep, abandoning an idle drain.

        A pending scope stop makes the next pass report it instead of abandoning.
        """
        timeout = self._remaining(running=running)
        if running or self._idle is None or self._abandoned.is_set():
            return timeout
        with self._idle_lock:
            open_pipes = self._open_drains()
            end = self._drain_idle_end(open_pipes)
            if end is None:
                return timeout
            left = end - monotonic()
            if left > 0:
                return left if timeout is None else min(timeout, left)
            if self._stop_reason(running=False) is not None:
                return 0.0
            # A reader may not yet have resumed after its pipe became ready.
            # Hold the idle lock through the decision so it cannot read between
            # the timestamp check and the probe. Its next wait or EOF wakes us.
            if not read_ready_now(pipe.fileno() for pipe in open_pipes):
                self._abandon()
        return timeout

    def _abandon(self) -> None:
        """Stop waiting for output that descendants of the exited CLI still hold open.

        The group is killed through ``kill_launch()``, never reaped here, so the
        leader keeps its own exit status. Drains end at EOF once nothing is
        buffered; bytes still in the pipes stay readable.
        """
        with self._stop_lock:
            if self._abandoned.is_set():
                return
            self._abandoned.set()
        kill_launch(self.process)
        if self._nudge is not None:
            self._nudge.set()
        self._changed.set()

    def _cancel_wakeups(self, wake: Callable[[], None]) -> AbstractContextManager[None]:
        """Sign ``wake`` up with the scope's wake-capable tokens for one wait."""
        from pywhales._observation import cancel_wakeups

        tokens = () if self._scope is None else self._scope.cancel_tokens
        return cancel_wakeups(tokens, wake)

    def _drain(self, pipe: IO[bytes] | None) -> bytes | None:
        if pipe is None or pipe.closed:
            return None
        chunks = []
        while True:
            try:
                chunk = self._read(pipe, 65536)
            except BlockingIOError:
                break
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)

    def _read(self, pipe: IO[bytes], size: int) -> bytes:
        """Read once under the caller-held lock and account at the pipe boundary."""
        chunk = os.read(pipe.fileno(), size)
        self.record_read(pipe, chunk)
        if chunk:
            self._idle_start = None
        return chunk

    def _read_charged(
        self, pipe: IO[bytes], size: int
    ) -> tuple[bytes, ObservationLimitError | None]:
        """Read once for the caller thread under its limits and budgets; lock held.

        The read is cut so the response limit flags its overflow at the first
        excess byte, and the stream and aggregate accounts allow and charge it in
        the same locked step, so a stream budget flags its overflow there too and
        sibling readers never spend the same allowance. Watchdog drains never come
        through here.

        Returns:
            The bytes and the ``total_stream`` or ``total_io`` error this read
            caused, if any.

        Raises:
            BlockingIOError: Nothing is readable; no account was charged.
            ObservationLimitError: A stream or aggregate account was already
                overflowed.
        """
        if self._response_limit is not None:
            size = min(size, self._response_limit - self._response_read + 1)
        scope = self._scope
        if scope is None:
            return self._read(pipe, size), None
        return scope.read_stream(size, partial(self._read, pipe), fd=pipe.fileno())

    def record_read(self, pipe: IO[bytes], chunk: bytes) -> None:
        """Account for one pipe-boundary read while holding the lock."""
        if pipe is self.process.stdout:
            assert self.stdout_bytes is not None
            self.stdout_bytes += len(chunk)
        elif pipe is self.process.stderr:
            assert self.stderr_bytes is not None
            self.stderr_bytes += len(chunk)

    def check(self) -> None:
        """Raise if the transfer was stopped by a deadline or the observation.

        Raises:
            DockerTimeout: The command deadline expired and the child was reaped.
            ObservationTimeout: The observation deadline passed first.
            ObservationCancelled: An observation token was set.
            ObservationLimitError: A caller-thread read overflowed the response
                limit (reason ``response``) or a stream account (reason
                ``total_stream``), or a write found a stdin account exhausted
                (reason ``total_stdin``), and the child was reaped.
        """
        released = self.released.is_set()
        if self.expired:
            self.released.wait()
            if self._stop == "cancelled":
                raise ObservationCancelled()
            if self._stop == "timeout":
                raise ObservationTimeout()
            if self._stop == "limit":
                assert self._limit is not None
                raise self._limit
            raise DockerTimeout(
                self.command,
                await_exit(self.process),
                self.stdout,
                self.stderr,
                raw_diagnostics=self.raw,
            )
        if self._worker_error is not None:
            self.released.wait()
            raise self._worker_error
        if released and self._scope is not None:
            stop = self._stop_reason(running=False)
            if stop == "cancelled":
                raise ObservationCancelled()
            if stop == "timeout":
                raise ObservationTimeout()

    def _exceed(self, error: ObservationLimitError) -> None:
        """Stop the transfer for an exhausted budget; the lock is held.

        Kills the child and marks the transfer expired, so the next ``check()``
        raises ``error`` after the watchdog reaps and drains, exactly as a scope
        cancellation does. The watchdog is woken by the child's exit, so a budget
        needs no timer.
        """
        with self._stop_lock:
            if self._stop is None:
                self._limit = error.with_traceback(None)
                self._stop = (
                    self._stop_reason(running=not self._exited.is_set()) or "limit"
                )
        self.expired = True
        if self._wake is not None:
            self._wake.set()
            self._changed.set()
        kill_launch(self.process)

    def _charge(self, chunk: bytes, overflow: ObservationLimitError | None) -> bool:
        """Charge a caller-thread read to the response limit; the lock is held.

        The response limit counts every read, with or without a scope. Its
        overflow wins over the stream or aggregate ``overflow`` that read caused;
        the scope's own accounts were already charged by ``_read_charged``.

        Returns:
            Whether the read overflowed and the chunk must be discarded.
        """
        if not chunk:
            return False
        limit = self._response_limit
        if limit is not None:
            self._response_read += len(chunk)
            if self._response_read > limit:
                overflow = ObservationLimitError("response", limit, limit + 1)
        if overflow is None:
            return False
        self._exceed(overflow)
        return True

    def _send(self, pipe: IO[bytes], view: memoryview) -> int:
        """Write once, limited by and charged to the stdin accounts; lock held."""
        descriptor = pipe.fileno()
        if self._scope is None:
            return os.write(descriptor, view)
        return self._scope.write_stdin(
            len(view), lambda allowed: os.write(descriptor, view[:allowed])
        )

    def read(self, pipe: IO[bytes], size: int = 65536) -> bytes:
        if self.concurrent:
            self.check()
            chunk = self._read_concurrent(pipe, size)
            self.check()
            return chunk
        while True:
            self.check()
            settle = False
            with self.lock:
                if self.expired:
                    continue
                try:
                    chunk, overflow = self._read_charged(pipe, size)
                except BlockingIOError:
                    if self._abandoned.is_set():
                        return b""
                    settle = not self._wait(pipe, writable=False)
                except ObservationLimitError as error:
                    self._exceed(error)
                else:
                    if not self._charge(chunk, overflow):
                        return chunk
            if settle:
                self.released.wait()

    def chunks(self, pipe: IO[bytes]) -> Iterator[bytes]:
        """Yield 64 KiB blocks and a final short block from an unbounded archive.

        Each read requests only what the current block still needs, so output
        is never read ahead of the block being assembled and counted bytes
        match what was read for it.
        """
        block = bytearray()
        while chunk := self.read(pipe, _CHUNK_BYTES - len(block)):
            block += chunk
            if len(block) == _CHUNK_BYTES:
                yield bytes(block)
                block.clear()
        if block:
            yield bytes(block)

    def write(self, pipe: IO[bytes], data: bytes) -> None:
        self.check()
        if self.concurrent:
            try:
                self._write_concurrent(pipe, data)
            except BrokenPipeError:
                self.check()
                raise
            self.check()
            return
        offset = 0
        view = memoryview(data)
        while offset < len(data):
            self.check()
            settle = False
            with self.lock:
                if self.expired:
                    continue
                try:
                    end = offset + 4096 if os.name == "nt" else len(view)
                    written = self._send(pipe, view[offset:end])
                except BlockingIOError:
                    settle = not self._wait(pipe, writable=True)
                except ObservationLimitError as error:
                    self._exceed(error)
                else:
                    assert self.stdin_bytes is not None
                    self.stdin_bytes += written
                    offset += written
            if settle:
                self.released.wait()

    def early_exit(self) -> int | None:
        """Return the CLI's own failure status after ``write()`` met a closed pipe.

        A pipe write fails when the CLI stopped reading, normally because it
        exited. This waits up to one grace period for that exit, and with the
        archive stderr allowance up to one more for stderr to reach EOF, so a
        descendant that still holds a pipe costs at most that wait and leaves
        ``stderr`` unset. It signals and reaps nothing: ``close()`` does.

        A stop that already holds is raised first, as ``check()`` raises it after
        any other write, so a child this owner ended, or a stderr overflow that
        came with the exit, is never reported as the CLI's failure.

        Returns:
            The CLI's exit status, negative for a signal that ended it, or
            ``None`` when it exited with status zero or was still running when
            the wait ended.

        Raises:
            DockerTimeout: The command deadline expired and the child was reaped.
            ObservationTimeout: The observation deadline passed first.
            ObservationCancelled: An observation token was set.
            ObservationLimitError: A budget or the stderr allowance stopped the
                transfer.
        """
        exited = self._exited.wait(_EXIT_GRACE)
        if exited and self.concurrent:
            self._stderr_done.wait(_EXIT_GRACE)
        if self._stop_reason(running=not exited) is not None:
            self.released.wait()
        self.check()
        if not exited:
            return None
        return await_exit(self.process) or None
