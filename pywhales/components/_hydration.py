"""Bounded batch inspection behind the opt-in hydrated resource listings.

A hydrated listing costs one listing launch plus one inspect launch per chunk of
identities. Snapshots are matched by exact stored identity and pinned on the
returned handles. Resources that vanish between the listing and the inspect
are dropped by re-probing only the chunk whose inspect reported them missing.
A listing that prints truncated IDs first resolves them to full identities the
same way. Inside an observation a chunk is also bounded by the active policy:
`max_references`, then the longest run whose complete launch, measured with the
environment it will use, fits the argv and native limits.
"""

from collections.abc import Callable, Iterable, Iterator, Sequence
from typing import Any, cast

from pywhales._environment import (
    finalize_environment,
    frozen_environment_scope,
    resolve_environment,
)
from pywhales._execution_policy import PolicyExecutable, get_execution_policy
from pywhales._launch_limits import LaunchPlanner
from pywhales._observation import get_observation
from pywhales.client_config import (
    ParsingError,
    ReloadableObject,
    ReloadableObjectFromJson,
)
from pywhales.exceptions import DockerException

HYDRATION_CHUNK_SIZE = 100
"""Most identities sent to one batch inspect launch."""

_ID_FORMAT = ("--format", "{{.ID}}")


def hydrate_handles[HandleT: ReloadableObjectFromJson[Any]](
    handles: Sequence[HandleT],
    command: Sequence[object],
    inspect_json: Callable[[Sequence[str]], str],
    missing: type[DockerException],
) -> list[HandleT]:
    """Pin an inspected snapshot on each handle that still exists.

    Only `missing` re-probes a chunk; observation limits, cancellation and
    deadlines propagate. `command` stays apart from `inspect_json` because each
    wrapper module keeps its own `run` for tests to patch, so only the wrapper
    can launch, while this module needs the argv to size chunks.

    Args:
        handles: Distinct handles in listing order, each holding its full
            immutable identity without a snapshot.
        command: Argv of one inspect launch before its identities, starting with
            the executable of `ClientConfig.docker_cmd`.
        inspect_json: Run one batch inspect launch of `command` for the given
            identities and return its captured JSON text.
        missing: Exception class the inspect raises when an identity no longer
            exists.

    Returns:
        The handles that still exist, in their original order, each with a
        pinned snapshot from its own chunk's inspect.

    Raises:
        ParsingError: A chunk's response is malformed or its identities are not
            exactly the requested ones.
        DockerException: An inspect fails for a reason other than `missing`.
        ObservationLimitError: An identity cannot launch alone within the active
            observation's limits, or one of its aggregate limits is exhausted.
    """
    identities = [handle._get_immutable_id() for handle in handles]
    launch, spans = _plan(command, identities, inspect_json)
    hydrated: list[HandleT] = []
    for span in spans:
        hydrated.extend(_hydrate_chunk(handles[span], launch, missing))
    return hydrated


def _hydrate_chunk[HandleT: ReloadableObjectFromJson[Any]](
    chunk: Sequence[HandleT],
    inspect_json: Callable[[Sequence[str]], str],
    missing: type[DockerException],
) -> list[HandleT]:
    """Inspect one chunk, bisecting only after a missing-resource failure.

    Args:
        chunk: Distinct handles to inspect together.
        inspect_json: Run one batch inspect launch for the given identities.
        missing: Exception class signaling that an identity no longer exists.

    Returns:
        The surviving handles in order, pinned only after their chunk's whole
        response validated.
    """
    identities = [handle._get_immutable_id() for handle in chunk]
    try:
        json_str = inspect_json(identities)
    except missing:
        if len(chunk) == 1:
            return []
        middle = len(chunk) // 2
        return [
            *_hydrate_chunk(chunk[:middle], inspect_json, missing),
            *_hydrate_chunk(chunk[middle:], inspect_json, missing),
        ]
    snapshots = chunk[0]._parse_inspect_results(json_str, identities)
    id_attribute = chunk[0]._id_in_inspect
    by_identity = {getattr(snapshot, id_attribute): snapshot for snapshot in snapshots}
    if by_identity.keys() != set(identities):
        raise ParsingError("Hydrated inspect identities do not match the listing")
    for handle, identity in zip(chunk, identities, strict=True):
        handle._set_pinned_inspect_result(by_identity[identity])
    return list(chunk)


def resolve_identities(
    references: Sequence[str],
    command: Sequence[object],
    resolve_output: Callable[[Sequence[str]], str],
    missing: type[DockerException],
) -> list[str]:
    """Expand abbreviated references to full identities, dropping vanished ones.

    For a listing that prints truncated IDs. References go out in chunks of at
    most `HYDRATION_CHUNK_SIZE`, fewer inside an observation (see `_plan`); a
    chunk whose launch raises `missing` is bisected, so only its own members
    are probed again. Every launch ends with `--format {{.ID}}`, which counts
    toward the chunk's size. `command` stays apart from `resolve_output` for the
    reason given at `hydrate_handles`.

    Args:
        references: Distinct abbreviated identities in listing order.
        command: Argv of one launch before its references, starting with the
            executable of `ClientConfig.docker_cmd`.
        resolve_output: Run one launch of `command` followed by the given
            arguments, the references and then `--format {{.ID}}`, and return
            the full identity of each reference on its own line, in request
            order.
        missing: Exception class the launch raises when a reference no longer
            exists.

    Returns:
        The full identities of the references that still exist, in listing order.

    Raises:
        ParsingError: A response does not hold exactly one identity per requested
            reference, each beginning with that reference.
        DockerException: A launch fails for a reason other than `missing`.
        ObservationLimitError: A reference cannot launch alone within the active
            observation's limits, or one of its aggregate limits is exhausted.
    """

    def resolve(chunk: Sequence[str]) -> str:
        return resolve_output([*chunk, *_ID_FORMAT])

    launch, spans = _plan([*command, *_ID_FORMAT], references, resolve)
    resolved: list[str] = []
    for span in spans:
        resolved.extend(_resolve_chunk(references[span], launch, missing))
    return resolved


def _resolve_chunk(
    chunk: Sequence[str],
    resolve_output: Callable[[Sequence[str]], str],
    missing: type[DockerException],
) -> list[str]:
    """Resolve one chunk, bisecting only after a missing-resource failure.

    Args:
        chunk: Distinct abbreviated identities to resolve together.
        resolve_output: Run one launch printing a full identity per reference.
        missing: Exception class signaling that a reference no longer exists.

    Returns:
        The surviving full identities in order, accepted only when the whole
        response matched the chunk.
    """
    try:
        output = resolve_output(chunk)
    except missing:
        if len(chunk) == 1:
            return []
        middle = len(chunk) // 2
        return [
            *_resolve_chunk(chunk[:middle], resolve_output, missing),
            *_resolve_chunk(chunk[middle:], resolve_output, missing),
        ]
    identities = output.splitlines()
    if len(identities) != len(chunk) or not all(
        identity.startswith(reference)
        for identity, reference in zip(identities, chunk, strict=True)
    ):
        raise ParsingError("Resolved identities do not match the listing")
    return identities


def _plan(
    command: Sequence[object],
    references: Sequence[str],
    launch: Callable[[Sequence[str]], str],
) -> tuple[Callable[[Sequence[str]], str], Iterator[slice]]:
    """Plan the chunks of one walk and the launch that runs each of them.

    Outside an observation the chunks are consecutive runs of at most
    `HYDRATION_CHUNK_SIZE` references and `launch` is returned as it is. Inside
    one, `max_references` bounds them when it is smaller. When a chunk can hold
    two or more references, the launch environment is resolved once, as `run`
    resolves it, and each chunk is the longest run whose launch with that
    environment fits `max_argv_bytes` and the native limits, so a fitting chunk
    is never refused for size. The returned launch freezes that environment
    around every call, a bisected half included, so a later change to the
    process environment cannot alter the walk. A reference that cannot launch
    alone becomes a chunk of its own, and its launch raises the refusal and
    records its telemetry.

    Args:
        command: Argv of one launch before its references, starting with the
            executable of `ClientConfig.docker_cmd`, which carries the policy
            source whose environment the launches use.
        references: Arguments to launch, in walk order.
        launch: Run one launch of `command` with a chunk of references appended.

    Returns:
        The launch to run each chunk with and a lazy iterator of slices that
        cover `references` in order.

    Raises:
        TypeError: The client's environment holds a non-string name or value.
        ValueError: The client's environment or execution limits are invalid.
            Both are what the first launch would raise.
    """
    size = HYDRATION_CHUNK_SIZE
    state = get_observation()
    if state is not None:
        size = min(size, state.policy.max_references)
    if state is None or size < 2 or len(references) < 2:
        return launch, _consecutive(len(references), size)
    policy = get_execution_policy(command)
    prefix = [str(argument) for argument in command]
    environment = finalize_environment(
        resolve_environment(policy.environment, frozen=policy.frozen_environment),
        prefix,
    )
    measurement = LaunchPlanner(state.policy).measure(prefix, environment)
    source = cast(PolicyExecutable, command[0]).policy_source

    def frozen_launch(chunk: Sequence[str]) -> str:
        with frozen_environment_scope(source, environment):
            return launch(chunk)

    return frozen_launch, measurement.fitting(references, lambda: size)


def _consecutive(count: int, size: int) -> Iterator[slice]:
    """Return slices of at most `size` items that cover `count` items in order."""
    return (slice(start, start + size) for start in range(0, count, size))


def release_pins(resources: Iterable[object]) -> None:
    """Expire the pinned snapshot of every resource handle among `resources`.

    Called after a mutating command, whether or not it succeeded, so no later
    read mistakes the pre-mutation listing for current state. Plain names and
    unpinned handles are left as they are.

    Args:
        resources: Command targets; strings and other non-handles are ignored.
    """
    for resource in resources:
        if isinstance(resource, ReloadableObject):
            resource._release_pin()
