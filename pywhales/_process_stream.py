"""Process-backed output iteration, deadlines, and local CLI cleanup.

Reader threads, a child-exit watcher, and a watchdog keep running independently
of stream consumption. On POSIX they wait on readiness: no timer runs while idle,
and every stop path wakes the readers through the stop latch. Cleanup controls
only the local CLI, together with its process group when the launch has one,
not daemon-managed resources. The threads reference an
internal core rather than the public handle, so a handle dropped without
closing can be collected and its core closed by the shared reclaimer.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from contextlib import suppress
from functools import partial
from subprocess import Popen
from threading import Event, Thread
from time import monotonic
from types import TracebackType
from typing import IO, TYPE_CHECKING, Any, Self, override

from pywhales._readiness import (
    CANCEL_CHECK,
    WakeLatch,
    bounded_wait,
    kill_launch,
    leader_status,
    read_ready_now,
    reap_launch,
    unwind_launch,
    wait_ready,
    watch_leader,
)
from pywhales._reclaim import watch
from pywhales._stream_buffer import StreamBuffer
from pywhales.exceptions import (
    DockerException,
    DockerTimeout,
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
    StderrClassifier,
    StreamBufferCategory,
    StreamBufferLimitError,
    get_docker_exception_type,
)
from pywhales.telemetry import Outcome, StopReason
from pywhales.telemetry._lifecycle import ExecutionTelemetry, outcome_of, stop_reason_of

if TYPE_CHECKING:
    from pywhales._observation import ObservationState, _ChildReservation


class _ProcessCore:
    """Internal state of one `ProcessStream`, shared with its worker threads.

    Reader, reaper and watchdog threads and failure callbacks reference only
    this core, never the public handle, so an abandoned handle can be collected
    while the child still runs. The shared reclaimer then calls ``close()``.
    """

    def __init__(
        self,
        process: Popen[bytes],
        full_cmd: list[str],
        *,
        deadline: float | None = None,
        buffer_bytes: int | None = None,
        raw_diagnostics: bool = False,
        strict_workload_errors: bool = False,
        telemetry: ExecutionTelemetry | None = None,
        observation: ObservationState | None = None,
        reservation: _ChildReservation | None = None,
        post_exit_drain_idle_timeout: float | None = None,
        stream_stderr_retention_bytes: int | None = None,
        response_limit: int | None = None,
    ) -> None:
        """Take ownership of a launched process and start readers and a watchdog.

        Args:
            process: Running child with stdout and stderr pipes already open.
            full_cmd: Launched arguments retained for exception attributes.
            deadline: Absolute monotonic deadline in seconds, or ``None`` for no
                deadline. The caller computes it from launch time.
            buffer_bytes: Positive byte budget, or ``None`` for unbounded output.
                Queued payload, each unfinished record, and stderr history are
                bounded separately; this is not a total-memory cap.
            raw_diagnostics: Whether exception text may expose command and
                captured-output values. Raw exception attributes remain available
                regardless and must be treated as confidential.
            strict_workload_errors: Keep this workload's failures generic.
            telemetry: Optional launch state completed by consumption or closure.
            observation: Scope snapshotted at launch, or ``None`` outside one. Its
                deadline, cancel tokens, and stream accounts are enforced for the
                stream's whole life, whether or not the scope is still active.
            reservation: Child capacity released at reap, before output drains.
            post_exit_drain_idle_timeout: Positive finite seconds, or ``None`` to
                drain until EOF. After the leader exits, silence this long on the
                pipes while the consumer waits for the next record ends the drain
                with the leader's own status. Time spent blocked on a full queue
                or between the consumer's pulls never counts.
            stream_stderr_retention_bytes: Positive byte budget, or ``None`` to
                keep all stderr history. Otherwise only the newest bytes, at most
                this and ``buffer_bytes``, are kept for exception ``stderr``; each
                record is classified as it arrives, so the raised type is the one
                the full history gives.
            response_limit: Positive byte limit on the combined raw stdout and
                stderr this launch may read, or ``None`` for no limit. The read that
                passes it, by one detection byte, stops the stream like a scope
                stop and delivers ``ObservationLimitError("response", limit,
                limit + 1)`` once, before any record holding that byte is
                assembled.
        """
        self._process = process
        self._reservation = reservation
        self._full_cmd = full_cmd
        self.stdin = process.stdin
        self._deadline = deadline
        self._buffer_bytes = buffer_bytes
        self._raw_diagnostics = raw_diagnostics
        self._strict_workload_errors = strict_workload_errors
        self._telemetry = telemetry
        self._telemetry_outcome: Outcome | None = None
        self._telemetry_stop_reason: StopReason | None = None
        self._observation = (
            observation
            if observation is not None and observation.binds_launches
            else None
        )
        self._scope_error: (
            ObservationCancelled | ObservationTimeout | ObservationLimitError | None
        ) = None
        self._read_bytes = {"stdout": 0, "stderr": 0}
        self._response_limit = response_limit
        self._response_read = 0
        self._queue = StreamBuffer(buffer_bytes)
        self._released = Event()
        self._closed = False
        self._expired = False
        self._exited = False
        self._error: OSError | BufferError | DockerException | None = None
        self._failure_callback: (
            Callable[[OSError | BufferError | DockerException], None] | None
        ) = None
        self._timeout_stdout: bytes | None = None
        self._remaining_readers = 2
        self._live_readers = 2
        self._drained_pipes = 0
        self._stderr = bytearray()
        self._stderr_cap = (
            stream_stderr_retention_bytes
            if buffer_bytes is None or stream_stderr_retention_bytes is None
            else min(stream_stderr_retention_bytes, buffer_bytes)
        )
        self._stderr_kinds = (
            None if stream_stderr_retention_bytes is None else StderrClassifier()
        )
        self._stderr_done = False
        self._idle_timeout = post_exit_drain_idle_timeout
        self._idle_since = 0.0
        self._pulls = 0
        self._waiting: dict[str, tuple[int, float]] = {}
        self._abandon: WakeLatch | None = None
        self._cancel_tokens = (
            () if self._observation is None else self._observation.cancel_tokens
        )
        self._poll_cancel = False
        self._monitor_wake: Event | None = None
        if self._cancel_tokens:
            from pywhales._observation import needs_cancel_poll

            self._poll_cancel = needs_cancel_poll(self._cancel_tokens)
            if not self._poll_cancel:
                self._monitor_wake = Event()
        self._pending = {"stdout": bytearray(), "stderr": bytearray()}
        self._pending_bytes = {"stdout": 0, "stderr": 0}
        self._inflight = {"stdout": b"", "stderr": b""}
        assert process.stdout is not None
        assert process.stderr is not None
        stop: WakeLatch | None = None
        started: list[Thread] = []
        try:
            stop = self._stop = WakeLatch()
            if post_exit_drain_idle_timeout is not None:
                self._abandon = WakeLatch()
            self._threads = tuple(
                Thread(target=self._read_pipe, args=(pipe, name), daemon=True)
                for pipe, name in (
                    (process.stdout, "stdout"),
                    (process.stderr, "stderr"),
                )
            )
            self._reaper = Thread(
                target=watch_leader, args=(process, self._publish_exit), daemon=True
            )
            self._watchdog = Thread(target=self._monitor, daemon=True)
            for thread in (*self._threads, self._reaper, self._watchdog):
                thread.start()
                started.append(thread)
        except BaseException:
            self._queue.close()
            unwind_launch(process, stop, started)
            if self._abandon is not None:
                self._abandon.close()
            if reservation is not None:
                reservation.release()
            raise

    def _publish_exit(self) -> None:
        """Record child exit and wake the watchdog and any waiting consumer."""
        if self._reservation is not None:
            self._reservation.release()
        with self._queue.condition:
            self._exited = True
            if self._idle_timeout is not None:
                self._idle_since = monotonic()
            self._queue.condition.notify_all()
            self._signal()

    def _on_failure(
        self, callback: Callable[[OSError | BufferError | DockerException], None]
    ) -> None:
        """Register an owner callback, replaying any already recorded failure.

        Notification does not join reader threads and may happen on a worker
        thread. A newly observed nonzero child exit can also trigger it.

        Args:
            callback: Failure notification that must not wait for reader cleanup.
        """
        with self._queue.condition:
            error = self._error
            if error is None:
                self._failure_callback = callback
        if error is not None:
            callback(error)
        else:
            self._notify_exit_failure()

    def _fail(self, error: OSError | BufferError | DockerException) -> None:
        """Record the first failure, wake blocked workers, and notify the owner.

        Args:
            error: Terminal error retained for later delivery to the consumer.
        """
        with self._queue.condition:
            if self._stop.is_set():
                return
            self._error = error.with_traceback(None)
            callback = self._failure_callback
            self._failure_callback = None
            self._halt()
        if callback is not None:
            callback(error)

    def _notify_exit_failure(self) -> None:
        """Notify a registered owner if the child has exited unsuccessfully.

        With stderr retention the exception type and its retained ``stderr``
        depend on all of stderr, so the notice waits until the stderr reader
        finishes, which then repeats this call. Otherwise it fires at leader
        exit, before the readers finish.
        """
        with self._queue.condition:
            exit_code = leader_status(self._process) if self._exited else None
            if exit_code is None or exit_code == 0 or self._failure_callback is None:
                return
            if self._stderr_kinds is not None and not self._stderr_done:
                return
            stderr = bytes(self._stderr)
            exception_type = self._failure_type()
        self._fail(
            exception_type(
                self._full_cmd,
                exit_code,
                stderr=stderr,
                raw_diagnostics=self._raw_diagnostics,
            )
        )

    def _failure_type(self) -> type[DockerException]:
        """Return the class of a nonzero exit, once all of stderr was read."""
        if self._strict_workload_errors:
            return DockerException
        if self._stderr_kinds is not None:
            return self._stderr_kinds.kind
        return get_docker_exception_type(bytes(self._stderr))

    def _read_pipe(self, pipe: IO[bytes], name: str) -> None:
        """Read newline-delimited records and publish completion for one pipe.

        Retain a final unterminated record at EOF. Record read or size failures
        outside the payload queue so queue saturation cannot hide them.

        Args:
            pipe: Owned stdout or stderr pipe, closed when this reader finishes.
            name: ``stdout`` or ``stderr`` source label used for accounting.
        """
        pending = self._pending[name]
        chunk = b""
        offset = 0
        drained = False
        wait_started = None
        try:
            with pipe:
                os.set_blocking(pipe.fileno(), False)
                while not self._stop.is_set() and not self._abandoned():
                    try:
                        with self._queue.condition:
                            if self._stop.is_set():
                                return
                            try:
                                chunk, overflow = self._read(pipe)
                            except ObservationLimitError as error:
                                self._charge_stream(0, error)
                                return
                            if self._telemetry is not None:
                                self._read_bytes[name] += len(chunk)
                            if self._idle_timeout is not None:
                                self._idle_since = monotonic()
                            wait_started = None
                            offset = 0
                            if self._charge_stream(len(chunk), overflow):
                                return
                    except BlockingIOError:
                        wait_started = self._wait_for_data(pipe, name, wait_started)
                        continue
                    if not chunk:
                        self._flush_partial(name, pending)
                        drained = True
                        break
                    if name == "stderr":
                        with self._queue.condition:
                            self._retain_stderr(chunk)
                    while offset < len(chunk) and not self._stop.is_set():
                        newline = chunk.find(b"\n", offset)
                        end = len(chunk) if newline < 0 else newline + 1
                        self._check_size(len(pending) + end - offset, "output_record")
                        with self._queue.condition:
                            if self._stop.is_set():
                                return
                            pending.extend(chunk[offset:end])
                            offset = end
                            self._pending_bytes[name] = len(pending)
                            self._queue.condition.notify_all()
                            if newline >= 0:
                                record = bytes(pending)
                                pending.clear()
                                self._pending_bytes[name] = 0
                                if not self._publish(name, record):
                                    return
                if not drained and not self._stop.is_set():
                    # The idle bound ended the drain: the pipe's last record is
                    # whatever was read, as at EOF.
                    self._flush_partial(name, pending)
        except (OSError, BufferError) as error:
            self._fail(error)
        finally:
            with self._queue.condition:
                if self._expired and name == "stdout":
                    assert self._timeout_stdout is not None
                    self._timeout_stdout += chunk[offset:]
                pending.clear()
                self._pending_bytes[name] = 0
                self._live_readers -= 1
                self._drained_pipes += drained
                self._stderr_done |= name == "stderr"
                self._signal()
            if (
                name == "stderr"
                and self._stderr_kinds is not None
                and not self._stop.is_set()
            ):
                self._notify_exit_failure()
            self._queue.finish()

    def _abandoned(self) -> bool:
        """Whether the idle bound ended the post-exit drain."""
        return self._abandon is not None and self._abandon.is_set()

    def _wait_for_data(
        self, pipe: IO[bytes], name: str, started: float | None
    ) -> float | None:
        """Block until the pipe is readable or the stream stops or abandons its drain.

        With an idle bound the reader is recorded as waiting for data while it
        blocks, so the bound never counts a reader that is doing anything else.
        Return the start time of this idle interval for the next attempt if a
        Windows slice or other wait expires without a read.
        """
        if self._abandon is None:
            wait_ready(pipe.fileno(), latch=self._stop)
            return None
        with self._queue.condition:
            if started is None:
                started = monotonic()
            self._waiting[name] = (pipe.fileno(), started)
            self._queue.condition.notify_all()
            self._signal()
        try:
            wait_ready(pipe.fileno(), latch=self._stop, wake=self._abandon)
        finally:
            with self._queue.condition:
                del self._waiting[name]
        return started

    def _flush_partial(self, name: str, pending: bytearray) -> None:
        """Publish the unterminated record a pipe ended with, if there is one."""
        if pending:
            with self._queue.condition:
                record = bytes(pending)
                pending.clear()
                self._pending_bytes[name] = 0
                self._publish(name, record)

    def _retain_stderr(self, chunk: bytes) -> None:
        """Add a stderr chunk to the history; the queue lock must be held.

        Without retention the history is whole and bounded by ``buffer_bytes``.
        With it the history is the newest bytes up to its cap, never exceeded.
        """
        cap = self._stderr_cap
        if cap is None:
            self._check_size(len(self._stderr) + len(chunk), "stderr_history")
            self._stderr.extend(chunk)
        elif len(chunk) >= cap:
            self._stderr[:] = chunk[-cap:]
        else:
            del self._stderr[: max(0, len(self._stderr) + len(chunk) - cap)]
            self._stderr.extend(chunk)

    def _read(self, pipe: IO[bytes]) -> tuple[bytes, ObservationLimitError | None]:
        """Read one chunk of a nonblocking pipe; the queue lock must be held.

        The read is cut so the response limit and a stream budget flag their
        overflow at the first excess byte, and the scope's aggregate accounts
        allow and charge it in one step.

        Returns:
            The raw bytes, empty at end of file, and the ``total_io`` error this
            read caused, if any.

        Raises:
            ObservationLimitError: An aggregate account was already overflowed;
                nothing was read.
        """
        request = 65536
        if self._response_limit is not None:
            request = min(request, self._response_limit - self._response_read + 1)
        scope = self._observation
        if scope is None:
            return os.read(pipe.fileno(), request), None
        return scope.read_io(
            scope.stream_allowance(request), partial(os.read, pipe.fileno())
        )

    def _charge_stream(
        self, size: int, overflow: ObservationLimitError | None = None
    ) -> bool:
        """Charge bytes just read from a pipe; the queue lock must be held.

        An overflow is recorded as the scope error and stops the stream like any
        scope stop, so the watchdog kills and reaps the child and delivery raises
        it once. Nothing is raised on the reader thread. The response limit counts
        both pipes, with or without a scope. Its overflow wins over the same
        read's stream budget one, and both win over the aggregate one.

        Args:
            size: Raw bytes the pipe read returned; zero at end of file.
            overflow: The aggregate error that read caused, if any.

        Returns:
            Whether the charge overflowed and stopped the stream.
        """
        scope = self._observation
        limit = self._response_limit
        if scope is None and limit is None:
            return False
        if size:
            if scope is not None:
                try:
                    scope.charge_stream(size)
                except ObservationLimitError as error:
                    overflow = error
            if limit is not None:
                self._response_read += size
                if self._response_read > limit:
                    overflow = ObservationLimitError("response", limit, limit + 1)
        if overflow is None:
            return False
        self._scope_error = overflow.with_traceback(None)
        self._halt()
        return True

    def _publish(self, name: str, record: bytes) -> bool:
        """Publish a record while tracking bytes waiting for queue capacity.

        Args:
            name: Output source label.
            record: Complete record that already satisfies the record-size bound.

        Returns:
            Whether the record was queued; false if cleanup closed the queue.
        """
        with self._queue.condition:
            if name == "stderr" and self._stderr_kinds is not None:
                self._stderr_kinds.add(record)
            self._inflight[name] = record
            try:
                return self._queue.put((name, record))
            finally:
                self._inflight[name] = b""

    def _check_size(self, size: int, category: StreamBufferCategory) -> None:
        """Enforce an individual record or stderr-history byte limit.

        Args:
            size: Proposed retained byte count, including any newline.
            category: Exceeded bound, carried by the error and named in its message.

        Raises:
            StreamBufferLimitError: If the proposed count exceeds a configured
                budget.
        """
        if self._buffer_bytes is not None and size > self._buffer_bytes:
            raise StreamBufferLimitError(
                f"{category.replace('_', ' ')} exceeds buffer_bytes={self._buffer_bytes}",
                category,
            )

    def _expire(self) -> None:
        """Record the first stop of a running stream while the queue lock is held.

        Mirror the captured path's precedence: a set cancel token, then a
        command deadline strictly earlier than the scope's (only while the child
        runs), then the scope deadline. Capture queued and unfinished stdout
        before closing the queue for a command deadline. Natural child exit is
        not converted into a command timeout during post-exit draining, but a
        scope keeps applying until the stream is delivered.
        """
        if self._stop.is_set():
            return
        scope = self._observation
        now = monotonic()
        if scope is not None and any(token.is_set() for token in scope.cancel_tokens):
            self._scope_error = ObservationCancelled()
        elif (
            self._deadline is not None
            and now >= self._deadline
            and not self._exited
            and (
                scope is None
                or scope.deadline is None
                or self._deadline < scope.deadline
            )
        ):
            self._expired = True
            self._timeout_stdout = (
                self._queue.stdout()
                + self._inflight["stdout"]
                + self._pending["stdout"]
            )
        elif scope is not None and scope.deadline is not None and now >= scope.deadline:
            self._scope_error = ObservationTimeout()
        else:
            return
        self._halt()

    def _check_scope(self) -> None:
        """Stop the stream now if its observation was cancelled or has expired."""
        if self._observation is not None:
            with self._queue.condition:
                self._expire()

    def _wake_in(self) -> float | None:
        """Return the wait until the next deadline or cancel check, if any.

        A real deadline is the only timer besides the bounded cancel-token check;
        without either, wait for a notification from the queue.
        """
        ends = []
        if self._deadline is not None and not self._exited:
            ends.append(self._deadline)
        scope = self._observation
        if scope is not None and scope.deadline is not None:
            ends.append(scope.deadline)
        if (idle_end := self._idle_end()) is not None:
            ends.append(idle_end)
        wait = bounded_wait(min(ends) - monotonic()) if ends else None
        if self._poll_cancel:
            wait = CANCEL_CHECK if wait is None else min(wait, CANCEL_CHECK)
        return wait

    def _idle_end(self) -> float | None:
        """Return when the idle bound ends the drain, or ``None`` while it is not running.

        The bound runs only after the leader exited, while the consumer waits
        on an empty queue and every unfinished reader waits for pipe data. A
        queued record, a reader assembling or publishing one, including one
        blocked on a full queue, and a consumer between pulls never count.
        The clock starts no earlier than the last of these conditions to become
        true. The queue lock must be held.
        """
        if (
            self._idle_timeout is None
            or not self._exited
            or not self._pulls
            or self._abandoned()
            or not self._live_readers
            or len(self._waiting) < self._live_readers
            or self._queue.has_items()
        ):
            return None
        return max(
            self._idle_since, *(start for _, start in self._waiting.values())
        ) + (self._idle_timeout)

    def _abandon_idle(self) -> None:
        """End the drain if the idle bound has elapsed and no pipe has data to take.

        Wake the readers to finish their pipes, and kill the launch at once,
        before any reader flush can block on the queue, so descendants holding
        the pipes die while the exited leader is still unreaped. The queue lock
        must be held. Neither the stop latch nor the queue is touched, so queued
        records and the child's own status are still delivered.
        """
        idle_end = self._idle_end()
        if idle_end is None or self._abandon is None or monotonic() < idle_end:
            return
        if read_ready_now(fd for fd, _ in self._waiting.values()):
            self._idle_since = monotonic()
            return
        self._abandon.set()
        kill_launch(self._process)

    def _signal(self) -> None:
        """Tell a wake-capable launch's watchdog that state it waits on changed.

        Every state change the watchdog's wait depends on calls this after the
        change: leader exit, a finished reader, a stop, a consumer pull. It only
        sets an event, so it is safe under the queue lock. Other launches wait
        on the queue condition, which those changes already notify.
        """
        if self._monitor_wake is not None:
            self._monitor_wake.set()

    def _halt(self) -> None:
        """Stop the stream and wake everything waiting; the queue lock must be held."""
        self._stop.set()
        self._queue.close()
        self._signal()

    def _pull(self) -> tuple[str, bytes] | None:
        """Take the next queue item, counting the wait as a pending pull for the idle bound."""
        if self._idle_timeout is None:
            return self._queue.get()
        with self._queue.condition:
            self._pulls += 1
            self._idle_since = monotonic()
            self._queue.condition.notify_all()
            self._signal()
        try:
            return self._queue.get()
        finally:
            with self._queue.condition:
                self._pulls -= 1

    def _monitor(self) -> None:
        """Run the supervisor, with cancel-token wakeups if it can use them.

        Only a launch whose tokens all wake it registers: the registration lasts
        for the supervision and is removed before owned resources are reported
        released. The token callback only sets the watchdog's own event.
        """
        try:
            if self._monitor_wake is None:
                self._supervise()
            else:
                from pywhales._observation import cancel_wakeups

                with cancel_wakeups(self._cancel_tokens, self._monitor_wake.set):
                    self._supervise()
        finally:
            self._released.set()

    def _watch(self, done: Callable[[], bool]) -> None:
        """Enforce deadlines, scope and the idle bound until a stop or ``done()``.

        Wait for a notification of the queue condition, or the next timer. A
        wake-capable launch waits on its own event outside the queue lock: that
        event is cleared before the state is rechecked, so a token set or state
        change after the recheck ends the next wait instead of being lost.
        """
        wake = self._monitor_wake
        while True:
            with self._queue.condition:
                if wake is not None:
                    wake.clear()
                if self._stop.is_set() or done():
                    return
                self._expire()
                self._abandon_idle()
                if self._stop.is_set():
                    return
                timeout = self._wake_in()
                if wake is None:
                    self._queue.condition.wait(timeout)
                    continue
            wake.wait(timeout)

    def _supervise(self) -> None:
        """Enforce deadlines and scope, and reap the child independently of iteration.

        Sleep until stop, child exit, or the next deadline, idle end or poll
        of a plain cancel token, never on a fixed interval. Kill a running child
        when stopped, join the exit watcher, and then, for a stream with a scope
        or an idle bound, keep both in force until the readers finish. Join the
        readers; if a stop left a pipe short of EOF, kill the launch so descendants
        holding it die while the exited leader is still unreaped. An idle drain was
        already killed at abandonment. Reap the leader, close piped stdin, then
        close the wake descriptors, which no thread waits on any longer.
        """
        self._watch(lambda: self._exited)
        with self._queue.condition:
            exited = self._exited
        if self._stop.is_set() and not exited:
            kill_launch(self._process)
        self._reaper.join()
        self._notify_exit_failure()
        if self._observation is not None or self._abandon is not None:
            self._watch(lambda: not self._live_readers)
        for thread in self._threads:
            thread.join()
        if self._abandon is not None:
            self._abandon.close()
        if self._drained_pipes < len(self._threads) and not self._abandoned():
            kill_launch(self._process)
        reap_launch(self._process)
        if self.stdin is not None and not self.stdin.closed:
            os.set_blocking(self.stdin.fileno(), False)
            with suppress(BrokenPipeError, BlockingIOError):
                self.stdin.close()
        self._stop.close()

    def _stop_outcome(self) -> tuple[Outcome | None, StopReason | None]:
        """Return the outcome and reason of the error delivery would raise next.

        The one rule behind terminal delivery and ``close()``. It follows the
        order ``_raise_error`` delivers in: a launch deadline, then a scope stop,
        then a reader or budget error. The queue lock must be held.
        """
        if self._expired:
            return "timeout", "command_timeout"
        if self._scope_error is not None:
            return outcome_of(type(self._scope_error)), stop_reason_of(
                self._scope_error
            )
        if self._error is not None:
            return outcome_of(type(self._error)), stop_reason_of(self._error)
        return None, None

    def _raise_error(self) -> None:
        """Wait for cleanup and deliver a recorded terminal error at most once.

        Raises:
            DockerTimeout: If the launch deadline expired while the child ran.
            ObservationCancelled: If an observation token was set.
            ObservationTimeout: If the observation deadline expired.
            ObservationLimitError: If a scope stream budget was exceeded.
            DockerException: If a subprocess failure was recorded.
            StreamBufferLimitError: If retained output exceeded an individual
                byte limit.
            OSError: If a pipe reader recorded an operating-system failure.
        """
        self._watchdog.join()
        with self._queue.condition:
            if self._telemetry_outcome is None:
                self._telemetry_outcome, self._telemetry_stop_reason = (
                    self._stop_outcome()
                )
            error = self._error
            self._error = None
            expired = self._expired
            self._expired = False
            scope_error = self._scope_error
            self._scope_error = None
        self._complete_telemetry()
        if expired:
            raise DockerTimeout(
                self._full_cmd,
                self._process.returncode,
                self._timeout_stdout,
                bytes(self._stderr),
                raw_diagnostics=self._raw_diagnostics,
            )
        if scope_error is not None:
            raise scope_error
        if error is not None:
            raise error

    def _complete_telemetry(self) -> None:
        """Publish the selected outcome after cleanup, outside stream locks."""
        if self._telemetry is not None and self._telemetry_outcome is not None:
            self._telemetry.stdout_bytes = self._read_bytes["stdout"]
            self._telemetry.stderr_bytes = self._read_bytes["stderr"]
            self._telemetry.return_code = self._process.returncode
            self._telemetry.finish(
                self._telemetry_outcome, stop_reason=self._telemetry_stop_reason
            )

    def next(self) -> tuple[str, bytes]:
        """Wait for the next record or deliver terminal status for the handle."""
        while True:
            self._check_scope()
            if self._stop.is_set():
                self._raise_error()
                raise StopIteration
            item = self._pull()
            if self._stop.is_set():
                self._raise_error()
                raise StopIteration
            if item is not None:
                return item
            self._remaining_readers -= 1
            if not self._remaining_readers:
                break
        self._check_scope()
        self._raise_error()
        with self._queue.condition:
            if self._stop.is_set():
                raise StopIteration
            exit_code = self._process.returncode
            self._closed = True
            self._halt()
            self._telemetry_outcome = "success" if exit_code == 0 else "failure"
        self._complete_telemetry()
        if exit_code != 0:
            raise self._failure_type()(
                self._full_cmd,
                exit_code,
                stderr=bytes(self._stderr),
                raw_diagnostics=self._raw_diagnostics,
            )
        raise StopIteration

    def close(self) -> None:
        """Cancel the local CLI and wait for process and reader cleanup.

        Repeated calls are safe. Discard queued payloads but leave recorded
        errors for one later iteration or clean context-exit delivery. This does
        not cancel containers, services, or other daemon-side work.
        """
        with self._queue.condition:
            self._expire()
            if self._telemetry_outcome is None:
                outcome, self._telemetry_stop_reason = self._stop_outcome()
                self._telemetry_outcome = outcome or "closed"
            self._closed = True
            self._halt()
        self._watchdog.join()
        self._complete_telemetry()


class ProcessStream(Iterator[tuple[str, bytes]]):
    """Owned CLI process with output readers and an independent watchdog.

    Iteration blocks for stdout/stderr records and drains output after natural
    child exit. A launch-based deadline keeps advancing even when iteration
    pauses or never starts. Use a context manager or call close() when stopping
    early; a bare loop break does not close the stream. A stream dropped without
    closing is closed by a shared background reclaimer once it is garbage
    collected, which may be later and isn't guaranteed before interpreter exit.
    Closing kills a running local CLI and waits for cleanup, never removing
    daemon-managed resources. On POSIX, when inherited stdin is not a terminal,
    the CLI runs in its own process group and every stop, including closure,
    deadlines, scope stops and reclamation, SIGKILLs the group while its leader
    is unreaped, so plugins holding the pipes die even after the CLI exited.
    An interpreter-exit hook does the same for streams still unclosed then.
    Terminal-facing launches and Windows kill only the CLI process. A stream
    that ends with EOF on both pipes signals nothing. Recorded terminal errors
    are delivered once through iteration or clean context exit, without
    replacing an exception from the context body.

    A stream launched inside an observation keeps that scope's deadline and
    cancel tokens after the scope exits. When one trips first, the local CLI is
    killed and reaped and iteration raises ``ObservationTimeout`` or
    ``ObservationCancelled``. A command deadline wins only when it is strictly
    earlier than the scope's, and a cancel token wins over both.

    The snapshot also carries the scope's stream accounts, whether or not it has
    a deadline or token. Each pipe read charges its stdout or stderr bytes to
    every enclosing account; the first read past a limit stops the stream like a
    scope stop, killing and reaping the local CLI, and iteration raises
    ``ObservationLimitError`` (reason ``total_stream``) once. The scope's
    aggregate I/O accounts are charged by the same reads, so a retained scope
    with only that budget still stops the stream with reason ``total_io``; a
    stream budget wins a same-read tie, and a read never starts on an account
    another operation already overflowed.

    A launch given a response limit also counts the raw bytes of both pipes
    against it, scope or not. The read that passes it by one detection byte
    stops the stream the same way and iteration raises
    ``ObservationLimitError`` (reason ``response``, limit, limit + 1) once, even
    when the bytes are a single unterminated record; the limit wins a same-read
    tie with a stream or aggregate budget.

    Attributes:
        stdin: Writable child input pipe when launch requested one; otherwise
            ``None``. Cleanup closes this pipe along with the owned process.
    """

    def __init__(
        self,
        process: Popen[bytes],
        full_cmd: list[str],
        *,
        deadline: float | None = None,
        buffer_bytes: int | None = None,
        raw_diagnostics: bool = False,
        strict_workload_errors: bool = False,
        telemetry: ExecutionTelemetry | None = None,
        observation: ObservationState | None = None,
        reservation: _ChildReservation | None = None,
        post_exit_drain_idle_timeout: float | None = None,
        stream_stderr_retention_bytes: int | None = None,
        response_limit: int | None = None,
    ) -> None:
        """Take ownership of a launched process and start readers and a watchdog.

        Args:
            process: Running child with stdout and stderr pipes already open.
            full_cmd: Launched arguments retained for exception attributes.
            deadline: Absolute monotonic deadline in seconds, or ``None`` for no
                deadline. The caller computes it from launch time.
            buffer_bytes: Positive byte budget, or ``None`` for unbounded output.
                Queued payload, each unfinished record, and stderr history are
                bounded separately; this is not a total-memory cap.
            raw_diagnostics: Whether exception text may expose command and
                captured-output values. Raw exception attributes remain available
                regardless and must be treated as confidential.
            strict_workload_errors: Keep this workload's failures generic.
            telemetry: Optional launch state completed by consumption or closure.
            observation: Scope snapshotted at launch, or ``None`` outside one. Its
                deadline, cancel tokens, and stream accounts are enforced for the
                stream's whole life, whether or not the scope is still active.
            reservation: Child capacity released at reap, before output drains.
            post_exit_drain_idle_timeout: Positive finite seconds, or ``None`` to
                drain until EOF. After the leader exits, silence this long on the
                pipes while the consumer waits for the next record ends the drain
                with the leader's own status. Time spent blocked on a full queue
                or between the consumer's pulls never counts.
            stream_stderr_retention_bytes: Positive byte budget, or ``None`` to
                keep all stderr history. Otherwise only the newest bytes, at most
                this and ``buffer_bytes``, are kept for exception ``stderr``; each
                record is classified as it arrives, so the raised type is the one
                the full history gives.
            response_limit: Positive byte limit on the combined raw stdout and
                stderr this launch may read, or ``None`` for no limit. Passing it by
                one detection byte stops the stream and raises
                ``ObservationLimitError("response", limit, limit + 1)`` once.
        """
        self._core = _ProcessCore(
            process,
            full_cmd,
            deadline=deadline,
            buffer_bytes=buffer_bytes,
            raw_diagnostics=raw_diagnostics,
            strict_workload_errors=strict_workload_errors,
            telemetry=telemetry,
            observation=observation,
            reservation=reservation,
            post_exit_drain_idle_timeout=post_exit_drain_idle_timeout,
            stream_stderr_retention_bytes=stream_stderr_retention_bytes,
            response_limit=response_limit,
        )
        self.stdin = self._core.stdin
        watch(self, self._core)

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401
        """Read internal state from the core for white-box inspection.

        Assign or patch internal state on ``_core``; this only forwards reads.

        Raises:
            AttributeError: If the core is unset or lacks the attribute.
        """
        if name == "_core" or name.startswith("__"):
            raise AttributeError(name)
        return getattr(self._core, name)

    def _on_failure(
        self, callback: Callable[[OSError | BufferError | DockerException], None]
    ) -> None:
        """Register an owner callback, replaying any already recorded failure.

        Notification does not join reader threads and may happen on a worker
        thread. A newly observed nonzero child exit can also trigger it.

        Args:
            callback: Failure notification that must not wait for reader cleanup.
                It is retained by the core, so it must not reference this handle.
        """
        self._core._on_failure(callback)

    @override
    def __iter__(self) -> Self:
        """Return this owned output iterator."""
        return self

    @override
    def __next__(self) -> tuple[str, bytes]:
        """Wait for the next output record or deliver terminal status.

        Returns:
            A ``(source, payload)`` pair labelled ``stdout`` or ``stderr``.
            Records include their newline, except an unterminated final record.

        Raises:
            StopIteration: After successful exhaustion or explicit closure with
                no remaining recorded failure.
            DockerException: If the child exits unsuccessfully.
            DockerTimeout: If the running child exceeded its launch deadline.
            ObservationCancelled: If the launch-time observation was cancelled.
            ObservationTimeout: If the launch-time observation deadline expired.
            ObservationLimitError: If the launch-time observation's stream budget
                was exceeded, with reason ``total_stream``, or the launch's
                response limit was, with reason ``response``.
            StreamBufferLimitError: If a record or retained stderr exceeded its
                byte limit.
            OSError: If a pipe read failed.
        """
        return self._core.next()

    def close(self) -> None:
        """Cancel the local CLI and wait for process and reader cleanup.

        Repeated calls are safe. Discard queued payloads but leave recorded
        errors for one later iteration or clean context-exit delivery. This does
        not cancel containers, services, or other daemon-side work.
        """
        self._core.close()

    def __enter__(self) -> Self:
        """Return the already-running stream without launching another process."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the stream and surface recorded errors only on clean exit.

        Args:
            exc_type: Active context-body exception type, or ``None``.
            exc_value: Active context-body exception, preserved by this method.
            traceback: Context-body traceback supplied by the context protocol.
        """
        self._core.close()
        if exc_type is None:
            self._core._raise_error()
