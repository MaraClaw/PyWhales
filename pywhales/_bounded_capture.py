"""Bounded, interruptible capture of a single local subprocess."""

import os
import subprocess
from collections.abc import Iterable, Mapping, Sequence
from contextlib import ExitStack
from functools import partial
from time import monotonic

from pywhales._capture_pipes import CapturePipes
from pywhales._execution_policy import ExecutionPolicy
from pywhales._observation import (
    ObservationState,
    cancel_wakeups,
    check_observation,
    needs_cancel_poll,
)
from pywhales._readiness import (
    CANCEL_CHECK,
    WakeLatch,
    await_exit,
    isolates,
    kill_launch,
    reap_launch,
    track,
    watch_exit,
)
from pywhales._scoped_launch import check_scoped_launch, native_argv_limit
from pywhales._stdin_pump import StdinPump
from pywhales.exceptions import (
    DockerTimeout,
    ObservationCancelled,
    ObservationLimitError,
)
from pywhales.telemetry._lifecycle import ExecutionTelemetry


def _launch(
    args: list[str],
    env: Mapping[str, str],
    pass_fds: Sequence[int],
    *,
    piped_stdin: bool,
) -> subprocess.Popen[bytes]:
    """Start the child with piped output, and piped stdin only for supplied input.

    The child gets its own process group unless the stdin it inherits is a
    terminal, so stops reach the plugins it spawns.
    """
    isolated = isolates(*(() if piped_stdin else (0,)))
    with native_argv_limit(args):
        if piped_stdin:
            process = subprocess.Popen(
                args,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env,
                pass_fds=pass_fds,
                start_new_session=isolated,
            )
        else:
            process = subprocess.Popen(
                args,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env,
                pass_fds=pass_fds,
                start_new_session=isolated,
            )
    track(process, isolated)
    return process


def bounded_capture(
    args: list[str],
    env: Mapping[str, str],
    pass_fds: Sequence[int],
    timeout: float | None,
    policy: ExecutionPolicy,
    observation: ObservationState,
    *,
    telemetry: ExecutionTelemetry,
    input: bytes | Iterable[bytes] | None = None,
) -> subprocess.CompletedProcess[bytes]:
    """Launch, capture within the observation budget, and reap the local child.

    Output is drained while ``input`` is uploaded by a writer thread, so a child
    that fills stdout or stderr before reading stdin cannot deadlock the call.
    Uploaded bytes are charged to the scope's stdin accounts; the caller supplies
    ``input`` only under such a budget. Each output read and upload write is also
    allowed by and charged to the scope's aggregate I/O accounts in one locked
    step, so concurrent launches never overspend them; a source limit wins a tie
    with ``total_io`` on the same read.

    The child's exit is detected without reaping it. Any stop before both pipes
    reach EOF, even after the child exited, SIGKILLs its process group when it
    has one, so plugins holding the pipes die too; a natural end signals nothing.

    Args:
        args: Complete stringified command.
        env: Effective child environment.
        pass_fds: Descriptors kept open in the child.
        timeout: Positive finite seconds from launch, or ``None``.
        policy: Snapshot of the client response limit and diagnostics settings.
        observation: Scope whose bounds and tokens apply to this launch.
        telemetry: Measurements for this launch.
        input: Bytes, or an iterable of byte chunks pulled lazily on the writer
            thread, sent to child stdin. ``None`` inherits stdin. A deadline or
            cancellation cannot interrupt the iterator's own code, so cleanup
            waits for a chunk in flight.

    Returns:
        The reaped child's return code with all captured output.

    Raises:
        ObservationLimitError: Output, argv, or environment exceeded a limit, or
            the input exceeded a stdin budget (reason ``total_stdin``) or the
            aggregate I/O budget (reason ``total_io``).
        DockerTimeout: The selected timeout expired first.
        ObservationTimeout: The scope deadline expired.
        ObservationCancelled: A cancellation token was set.
    """
    with telemetry.preflight():
        reservation = check_scoped_launch(args, env, observation)
    try:
        telemetry.start()
        deadline = None if timeout is None else monotonic() + timeout
        process = _launch(args, env, pass_fds, piped_stdin=input is not None)
    except BaseException:
        reservation.release()
        raise

    assert process.stdout is not None and process.stderr is not None
    response_limit = observation.policy.max_response_bytes
    if policy.max_captured_output_bytes is not None:
        response_limit = min(response_limit, policy.max_captured_output_bytes)
    stdout = bytearray()
    stderr = bytearray()
    read_bytes = {process.stdout.fileno(): 0, process.stderr.fileno(): 0}
    cancel_tokens = observation.cancel_tokens
    poll_cancel = needs_cancel_poll(cancel_tokens)
    idle_timeout = policy.post_exit_drain_idle_timeout
    completed = False
    try:
        buffers = {process.stdout.fileno(): stdout, process.stderr.fileno(): stderr}
        with (
            watch_exit(process, reservation.release) as exited,
            ExitStack() as wait_resources,
        ):
            cancel_wake = None
            if cancel_tokens and not poll_cancel and os.name != "nt":
                cancel_wake = WakeLatch()
                wait_resources.callback(cancel_wake.close)
                wait_resources.enter_context(
                    cancel_wakeups(cancel_tokens, cancel_wake.set)
                )
            pipes = wait_resources.enter_context(
                CapturePipes((process.stdout, process.stderr), exited, cancel_wake)
            )
            wait_resources.enter_context(
                StdinPump(process, input, telemetry, observation=observation)
            )
            while True:
                if cancel_wake is not None and cancel_wake.is_set():
                    cancel_wake.clear()
                if any(token.is_set() for token in cancel_tokens):
                    raise ObservationCancelled()
                now = monotonic()
                post_exit = exited.is_set()
                if post_exit:
                    # A natural exit ends the selected timeout; scopes still apply.
                    deadline = None
                if (
                    deadline is not None
                    and now >= deadline
                    and (
                        observation.deadline is None or deadline < observation.deadline
                    )
                ):
                    kill_launch(process)
                    raise DockerTimeout(
                        args,
                        await_exit(process),
                        bytes(stdout),
                        bytes(stderr),
                        raw_diagnostics=policy.raw_diagnostics,
                    ) from None
                check_observation(observation)
                if not pipes and post_exit:
                    break
                wait = None
                idle_expired = False
                if idle_timeout is not None and post_exit:
                    wait = max(0.0, pipes.idle_remaining(now, idle_timeout))
                    idle_expired = wait == 0
                # Only deadlines, idle draining, and plain events need timers.
                for end in (deadline, observation.deadline):
                    if end is not None:
                        remaining = max(0, end - now)
                        wait = remaining if wait is None else min(wait, remaining)
                if poll_cancel:
                    wait = CANCEL_CHECK if wait is None else min(wait, CANCEL_CHECK)
                reads = pipes.ready(wait)
                if idle_expired and not reads:
                    # Give pending bytes and EOF a chance before signalling.
                    kill_launch(process)
                    break
                for fd, available in reads:
                    if available == 0:
                        pipes.discard(fd)
                        continue
                    remaining = response_limit - len(stdout) - len(stderr)
                    chunk, overflow = observation.read_response(
                        min(available, remaining + 1, 65536),
                        partial(os.read, fd),
                        fd=fd,
                    )
                    read_bytes[fd] += len(chunk)
                    if chunk and idle_timeout is not None:
                        pipes.note_data()
                    if not chunk:
                        pipes.discard(fd)
                    elif overflow is not None and overflow.reason == "total_response":
                        raise overflow
                    elif len(chunk) > remaining:
                        raise ObservationLimitError(
                            "response",
                            response_limit,
                            response_limit + 1,
                        )
                    elif overflow is not None:
                        raise overflow
                    else:
                        buffers[fd].extend(chunk)
        completed = True
        check_observation(observation)
        return subprocess.CompletedProcess(
            args, reap_launch(process), bytes(stdout), bytes(stderr)
        )
    finally:
        if not completed:
            kill_launch(process)
        if process.stdin is not None:
            process.stdin.close()
        process.stdout.close()
        process.stderr.close()
        reap_launch(process)
        reservation.release()
        telemetry.return_code = process.returncode
        telemetry.stdout_bytes, telemetry.stderr_bytes = read_bytes.values()
