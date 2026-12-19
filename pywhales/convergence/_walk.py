"""Walk inspect chunks in order, probing singly whatever a batch fails to deliver."""

from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from itertools import groupby

from pydantic import BaseModel, ValidationError

from pywhales._environment import frozen_environment_scope
from pywhales._observation import check_observation
from pywhales.client_config import ClientConfig
from pywhales.convergence._chunks import note_overflow, plan_chunks
from pywhales.convergence._inspect import (
    CONTAINERS,
    NODES,
    SERVICES,
    STANDALONES,
    TASKS,
    Kind,
    batch_items,
)
from pywhales.convergence._types import ServiceTarget
from pywhales.convergence._wire import (
    ContainerWire,
    NodeWire,
    ServiceWire,
    StandaloneContainerWire,
    TaskMissing,
    TaskWire,
)
from pywhales.exceptions import (
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)


def _batch_prefix[Wire: BaseModel](
    config: ClientConfig,
    kind: Kind[Wire],
    chunk: Sequence[str],
    environment: Mapping[str, str] | None,
) -> Iterator[Wire]:
    """Yield one batch's validated items in request order, stopping at any failure.

    The launch uses the planned ``environment`` when one is given. A failed launch
    or reply yields nothing. A malformed item ends the iteration before itself, so
    earlier items are still delivered and the caller re-probes the rest singly.
    A reply over the per-response limit also halves the chunk size that later chunks
    of this wait may hold, see ``size_hints``; aggregate budgets and every other
    failure leave it alone. Cancellation and deadline propagate; they would recur
    on re-probe.
    """
    try:
        with _frozen(config, environment):
            items = batch_items(config, kind, chunk)
    except ObservationCancelled, ObservationTimeout:
        raise
    except ObservationLimitError as error:
        if error.reason == "response":
            note_overflow(config, kind.command, len(chunk))
        return
    except Exception:
        return
    for item in items:
        try:
            wire = kind.model.model_validate(item)
        except ValidationError:
            return
        yield wire


def _frozen(
    config: ClientConfig, environment: Mapping[str, str] | None
) -> AbstractContextManager[None]:
    """Return a scope that freezes a planned environment for one launch.

    Args:
        config: Client settings whose next launch consumes the frozen environment.
        environment: Planned launch environment, or ``None`` to freeze nothing so
            the launch resolves its own.

    Returns:
        A context manager to enter around exactly one launch from ``config``.
    """
    if environment is None:
        return nullcontext()
    return frozen_environment_scope(config, environment)


def _inspect_many[Wire: BaseModel](
    config: ClientConfig, kind: Kind[Wire], identities: Sequence[str]
) -> Iterator[Wire]:
    """Inspect exact IDs in planned chunks, yielding wires in request order.

    A chunk is one multi-ID launch preceded by an observation checkpoint. Under an
    observation it holds at most the active policy's ``max_references`` IDs, fewer
    once ``size_hints`` has seen a chunk overflow the response limit, and is as
    long as fits ``max_argv_bytes`` and the native limits, measured with the
    environment resolved once for the walk and frozen around each of its launches.
    An ID that cannot launch even alone is probed singly, so it is refused exactly
    as in a single-ID walk. Outside an observation every chunk holds one ID. The
    batch never explains its own failure: whatever the batch does not deliver,
    including everything after a failure, is re-probed one ID at a time in order,
    so the first failure, its type and its cause match a purely single-ID walk.
    A single probe raising ``TaskMissing`` skips that ID and the walk continues.
    Nothing is resolved or launched before iteration, and unread chunks never launch.
    """
    environment, parts = plan_chunks(config, kind.command, identities)
    for part in parts:
        chunk = identities[part]
        delivered = 0
        if len(chunk) > 1:
            check_observation()
            for wire in _batch_prefix(config, kind, chunk, environment):
                delivered += 1
                yield wire
        for identity in chunk[delivered:]:
            check_observation()
            try:
                with _frozen(config, environment):
                    wire = kind.single(config, identity)
            except TaskMissing:
                continue
            yield wire


def inspect_tasks(config: ClientConfig, task_ids: Sequence[str]) -> Iterator[TaskWire]:
    """Return a lazy iterator over exact task IDs, inspected in chunks.

    Args:
        config: Client settings for the manager.
        task_ids: Distinct full task IDs, in listing order.

    Returns:
        An iterator yielding each task in ``task_ids`` order. Launches happen as it
        is consumed, and it raises what single-ID inspection would raise. A task
        whose single probe reports exactly that it is not found, such as one
        pruned after listing, is skipped for this walk; batch stderr never is.
    """
    return _inspect_many(config, TASKS, task_ids)


def inspect_containers(
    config: ClientConfig, container_ids: Sequence[str]
) -> Iterator[ContainerWire]:
    """Return a lazy iterator over exact Compose container IDs, inspected in chunks.

    Args:
        config: Client settings for the Docker daemon.
        container_ids: Distinct full container IDs, in listing order.

    Returns:
        An iterator yielding each container in ``container_ids`` order, raising what
        single-ID inspection would raise.
    """
    return _inspect_many(config, CONTAINERS, container_ids)


def inspect_standalones(
    config: ClientConfig, container_ids: Sequence[str]
) -> Iterator[StandaloneContainerWire]:
    """Return a lazy iterator over fixed standalone container IDs, in chunks.

    Args:
        config: Client settings for the Docker daemon.
        container_ids: Distinct full container IDs, in target order.

    Returns:
        An iterator yielding each container in ``container_ids`` order, raising what
        single-ID inspection would raise. A single probe may return a different
        ID, which the caller must compare.
    """
    return _inspect_many(config, STANDALONES, container_ids)


def inspect_services(targets: Sequence[ServiceTarget]) -> Iterator[ServiceWire]:
    """Inspect each captured service in chunks, yielding wires in target order.

    A chunk never spans two ``client_config`` objects, compared by identity: a run of
    consecutive targets sharing one object is chunked together, so order is kept even
    when a stack mixes configs. Nothing launches before iteration, and a failed batch
    re-probes singly as ``inspect_tasks`` does.

    Args:
        targets: Captured services with distinct IDs, in evaluation order.

    Yields:
        Each target's current service, raising what single-ID inspection would raise.
    """
    for _, run_ in groupby(targets, key=lambda target: id(target.client_config)):
        members = list(run_)
        yield from _inspect_many(
            members[0].client_config,
            SERVICES,
            [member.service_id for member in members],
        )


def inspect_nodes(config: ClientConfig, node_ids: Sequence[str]) -> Iterator[NodeWire]:
    """Return a lazy iterator over fixed node IDs, inspected in chunks.

    Args:
        config: Client settings for the manager.
        node_ids: Distinct exact node IDs, in target order.

    Returns:
        An iterator yielding each node in ``node_ids`` order. It raises what
        single-ID inspection would raise, so ``NodeMissing`` comes only from a
        single probe's exact missing-node response, never from a batch.
    """
    return _inspect_many(config, NODES, node_ids)
