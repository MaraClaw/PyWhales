"""Live owned identities of one simulation run, in acquisition order."""

from collections import OrderedDict, defaultdict
from collections.abc import Iterator
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .records import OwnedResource


class Inventory:
    """Live owned identities in acquisition order, indexed by slot and endpoint.

    Membership, removal and `latest` take constant time, so a long run never
    rescans the inventory. Identities compare by value, as the list this
    replaces did; each is unique per launch (`fake-<submission>`).
    """

    def __init__(self) -> None:
        """Start empty."""
        self.order: OrderedDict[OwnedResource, None] = OrderedDict()
        self.by_slot: defaultdict[tuple[str, str], OrderedDict[OwnedResource, None]] = (
            defaultdict(OrderedDict)
        )

    def __contains__(self, resource: object) -> bool:
        """Report whether this exact identity is live."""
        return resource in self.order

    def __iter__(self) -> Iterator[OwnedResource]:
        """Yield the live identities, oldest acquisition first."""
        return iter(self.order)

    def __len__(self) -> int:
        """Return the number of live identities."""
        return len(self.order)

    def add(self, resource: OwnedResource) -> None:
        """Record an acquisition as the newest of its slot and endpoint."""
        self.order[resource] = None
        self.by_slot[resource.slot, resource.endpoint][resource] = None

    def remove(self, resource: OwnedResource) -> None:
        """Forget a live identity; the previous one of its slot becomes the latest."""
        del self.order[resource]
        del self.by_slot[resource.slot, resource.endpoint][resource]

    def latest(self, slot: str, endpoint: str) -> OwnedResource | None:
        """Return the newest live identity of the slot at the effective endpoint."""
        group = self.by_slot.get((slot, endpoint))
        return None if group is None else next(reversed(group), None)

    def newest_first(self) -> tuple[OwnedResource, ...]:
        """Snapshot the live identities, newest first, to remove while walking."""
        return tuple(reversed(self.order))
