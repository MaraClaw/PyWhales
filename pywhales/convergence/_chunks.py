"""Decide how many IDs each inspect chunk holds from the limits and past overflows."""

from collections.abc import Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from functools import partial

from pywhales._environment import finalize_environment, resolve_environment
from pywhales._execution_policy import get_execution_policy
from pywhales._launch_limits import LaunchPlanner
from pywhales._observation import get_observation
from pywhales.client_config import ClientConfig

_hints: ContextVar[dict[tuple[int, tuple[str, ...]], int] | None] = ContextVar(
    "size_hints", default=None
)


@contextmanager
def size_hints() -> Generator[None]:
    """Remember, for one wait, which chunk sizes already overflowed a response.

    While entered, a multi-ID inspect chunk whose reply exceeds the per-response
    limit halves the largest chunk that later chunks of the same walk and every
    later walk may hold, down to single probes. A hint belongs to one inspect
    command and one client configuration object, so other kinds and clients keep
    their own. Only that size is kept, never an ID or a reply, and it is forgotten
    on exit, so nothing carries over to another wait. Outside the scope nothing is
    remembered and chunks keep the policy's ``max_references``.
    """
    token = _hints.set({})
    try:
        yield
    finally:
        _hints.reset(token)


def _chunk_limit(config: ClientConfig, command: tuple[str, ...], limit: int) -> int:
    """Return the most IDs a chunk may hold: ``limit``, or less after an overflow."""
    hints = _hints.get()
    return limit if hints is None else hints.get((id(config), command), limit)


def note_overflow(config: ClientConfig, command: tuple[str, ...], size: int) -> None:
    """Halve the chunk size that overflowed a response, when a wait is remembering."""
    hints = _hints.get()
    if hints is not None:
        hints[(id(config), command)] = size // 2


def plan_chunks(
    config: ClientConfig, command: tuple[str, ...], identities: Sequence[str]
) -> tuple[Mapping[str, str] | None, Iterator[slice]]:
    """Plan a walk's chunks and the environment that each of its launches uses.

    Outside an observation, or with fewer than two IDs or a chunk limit below two,
    every chunk holds one ID and nothing is frozen. That limit is ``max_references``,
    or less once this wait has seen a chunk overflow the response limit, see
    ``size_hints``. Otherwise the launch environment is resolved once, as ``run``
    resolves it, and chunks are the longest runs of at most that limit, read again
    before each chunk, whose launch with that environment fits ``max_argv_bytes``
    and the native limits. If the command or environment cannot be resolved, every
    chunk holds one ID again, so each probe raises that failure itself, as in a
    single-ID walk.

    Args:
        config: Client settings for every launch in the walk.
        command: Inspect subcommand between the Docker globals and the IDs.
        identities: IDs to inspect, in walk order.

    Returns:
        The environment to freeze around each launch, or ``None`` to freeze
        nothing, and a lazy iterator of slices that cover ``identities`` in order.
    """
    singles = (slice(index, index + 1) for index in range(len(identities)))
    state = get_observation()
    if state is None or len(identities) < 2:
        return None, singles
    ceiling = partial(_chunk_limit, config, command, state.policy.max_references)
    if ceiling() < 2:
        return None, singles
    try:
        docker_cmd = config.docker_cmd
        execution_policy = get_execution_policy(docker_cmd)
        environment = resolve_environment(
            execution_policy.environment, frozen=execution_policy.frozen_environment
        )
        prefix = [*(str(argument) for argument in docker_cmd), *command]
        environment = finalize_environment(environment, prefix)
    except Exception:
        # Every single probe meets this failure again and raises it in walk order.
        return None, singles
    measurement = LaunchPlanner(state.policy).measure(prefix, environment)
    return environment, measurement.fitting(identities, ceiling)
