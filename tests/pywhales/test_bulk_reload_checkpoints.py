from collections import Counter
from collections.abc import Callable, Sequence
from threading import Event
from unittest.mock import patch

import pytest

from pywhales import Context, InspectionPolicy, ObservationCancelled, observation
from pywhales.client_config import ClientConfig, ParsingError, bulk_reload
from pywhales.components.context.models import ContextInspectResult
from pywhales.inventory import InventoryResource
from tests.pywhales.bulk_reload_fakes import inspect_contexts


def _cached_contexts(config: ClientConfig, *names: str) -> list[Context]:
    """Return handles holding, in turn, a pinned, an unpinned and no snapshot."""
    handles = [Context(config, name, is_immutable_id=True) for name in names]
    for index, (handle, name) in enumerate(zip(handles, names, strict=True)):
        snapshot = ContextInspectResult(name=name, metadata={"old": index})
        if index % 3 == 0:
            handle._set_pinned_inspect_result(snapshot)
        elif index % 3 == 1:
            handle._set_inspect_result(snapshot)
    return handles


def _caches(handles: Sequence[Context]) -> list[tuple[object, object, object, bool]]:
    """Return everything a cache publication would change on each handle."""
    return [
        (
            handle._inspect_result,
            handle._last_refreshed_time,
            handle._refreshed_at,
            handle._pinned,
        )
        for handle in handles
    ]


def _inspect_numbered(
    consistent: bool,
) -> Callable[[Sequence[InventoryResource]], list[InventoryResource]]:
    """Return a staging inspection that versions each repeat of an identity.

    Every occurrence carries version 1 when `consistent`; otherwise the nth
    occurrence of an identity carries version n.
    """
    seen: Counter[str] = Counter()

    def inspect(resources: Sequence[InventoryResource]) -> list[InventoryResource]:
        staged: list[InventoryResource] = []
        for resource in resources:
            identity = str(resource)
            seen[identity] += 1
            handle = Context(resource.client_config, identity, is_immutable_id=True)
            handle._set_inspect_result(
                ContextInspectResult(
                    name=identity,
                    metadata={"version": 1 if consistent else seen[identity]},
                )
            )
            staged.append(handle)
        return staged

    return inspect


def test_failure_at_the_final_checkpoint_preserves_every_cache() -> None:
    first = ClientConfig(_client_call_with_path=["docker-test"])
    second = ClientConfig(_client_call_with_path=["docker-test"])
    handles = [
        *_cached_contexts(first, "a", "b", "c"),
        *_cached_contexts(second, "d", "e", "f"),
    ]
    policy = InspectionPolicy(
        max_references=1, max_argv_bytes=10000, max_response_bytes=10000
    )
    cancel = Event()
    before = _caches(handles)
    inspections = 0

    def inspect(resources: Sequence[InventoryResource]) -> list[InventoryResource]:
        nonlocal inspections
        inspections += 1
        if inspections == len(handles):
            cancel.set()
        return inspect_contexts(resources)

    with (
        patch("pywhales._bulk_reload._prepare_publication") as prepare,
        pytest.raises(ObservationCancelled),
        observation(policy, cancel=cancel),
        patch("pywhales._inventory_staging.inspect_group", side_effect=inspect),
    ):
        bulk_reload(handles, policy=policy)

    assert inspections == len(handles)
    prepare.assert_not_called()
    assert _caches(handles) == before


def test_conflicting_duplicates_across_chunks_preserve_every_cache() -> None:
    first = ClientConfig(_client_call_with_path=["docker-test"])
    second = ClientConfig(_client_call_with_path=["docker-test"])
    handles = [
        *_cached_contexts(first, "a", "b", "c"),
        *_cached_contexts(second, "same", "same", "same"),
    ]
    policy = InspectionPolicy(
        max_references=1, max_argv_bytes=10000, max_response_bytes=10000
    )
    before = _caches(handles)

    with (
        patch(
            "pywhales._inventory_staging.inspect_group",
            side_effect=_inspect_numbered(consistent=False),
        ),
        patch("pywhales._bulk_reload._prepare_publication") as prepare,
        pytest.raises(ParsingError),
    ):
        bulk_reload(handles, policy=policy)

    prepare.assert_not_called()
    assert _caches(handles) == before


def test_consistent_duplicates_across_chunks_publish_independent_snapshots() -> None:
    first = ClientConfig(_client_call_with_path=["docker-test"])
    second = ClientConfig(_client_call_with_path=["docker-test"])
    handles = [
        *_cached_contexts(first, "a", "b", "c"),
        *_cached_contexts(second, "same", "same", "same"),
    ]
    policy = InspectionPolicy(
        max_references=1, max_argv_bytes=10000, max_response_bytes=10000
    )

    with patch(
        "pywhales._inventory_staging.inspect_group",
        side_effect=_inspect_numbered(consistent=True),
    ):
        bulk_reload(handles, policy=policy)

    snapshots = [handle._inspect_result for handle in handles]
    assert all(
        snapshot is not None and snapshot.metadata == {"version": 1}
        for snapshot in snapshots
    )
    assert not any(handle._pinned for handle in handles)
    assert len({id(snapshot) for snapshot in snapshots}) == len(handles)
    duplicate, sibling = snapshots[3], snapshots[4]
    assert duplicate is not None and duplicate.metadata is not None
    assert sibling is not None and sibling.metadata is not None
    duplicate.metadata["version"] = 2
    assert sibling.metadata == {"version": 1}
