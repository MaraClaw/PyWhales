"""Live owned identities: the driver's inventory and its replay from a report."""

import heapq
import math
from collections import OrderedDict, defaultdict
from collections.abc import Iterator
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .records import OwnedResource, RunReport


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


def admissions(report: RunReport) -> list[tuple[int, float, float]]:
    """Return (submission, admission, terminal) of each launch, in admission order.

    Sequential launches never overlap, so their numbers stand in for the times.
    Scheduled ones leave one FIFO queue, ordered by the enqueue time of the final
    attempt, with arrivals before retries and then by submission.
    """
    if report.schedule is None:
        return sorted(
            (sample.submission, sample.submission, sample.submission)
            for sample in report.samples
            if sample.boundary == "selected_cli"
        )
    queued: list[tuple[float, bool, int, float, float]] = []
    for receipt in report.schedule.receipts:
        if receipt.admitted_seconds is None:
            continue
        spans = receipt.attempts or ()
        queued.append(
            (
                spans[-1].enqueued_seconds if spans else receipt.arrival_seconds,
                len(spans) > 1,
                receipt.submission,
                receipt.admitted_seconds,
                receipt.terminal_seconds,
            )
        )
    return [
        (number, admitted, terminal)
        for _, _, number, admitted, terminal in sorted(queued)
    ]


def release(
    live: Inventory, removals: list[tuple[float, int, OwnedResource]], until: float
) -> bool:
    """Apply the removals that took effect by `until`; False if one was not live."""
    while removals and removals[0][0] <= until:
        _, _, resource = heapq.heappop(removals)
        if resource not in live:
            return False
        live.remove(resource)
    return True


def live_after_load(report: RunReport) -> Inventory | None:
    """Rebuild what the load left live, or return None if the ledger contradicts it.

    Every launched creation acquired the next ledger entry, whatever its outcome.
    A removal took the generation that was the latest at its admission, and only a
    succeeded one released it, at its terminal time: before the admissions of that
    instant that follow it.
    """
    steps = report.steps
    if report.submitted > len(steps) * report.repetitions:
        return None
    endpoints = {
        alias.name: alias.effective_endpoint
        for alias in report.environment.platform.aliases
    }
    outcomes = {sample.submission: sample.outcome for sample in report.samples}
    live, ledger = Inventory(), iter(report.ledger)
    removals: list[tuple[float, int, OwnedResource]] = []
    for number, admitted, terminal in admissions(report):
        if not release(live, removals, admitted):
            return None
        step = steps[(number - 1) % len(steps)]
        if step.asset is None:
            continue
        endpoint = endpoints.get(step.endpoint, "")
        if step.action in {"create", "pull", "build"}:
            resource = next(ledger, None)
            if resource is None or (
                resource.identity,
                resource.slot,
                resource.endpoint,
            ) != (f"fake-{number}", step.asset, endpoint):
                return None
            live.add(resource)
        elif step.action == "remove" and outcomes[number] == "succeeded":
            resource = live.latest(step.asset, endpoint)
            if resource is None:
                return None
            heapq.heappush(removals, (terminal, number, resource))
    if not release(live, removals, math.inf) or next(ledger, None) is not None:
        return None
    return live


def reconciled(report: RunReport) -> bool:
    """Check the cleanup receipt against the live inventory the load left behind.

    Cleanup walks that inventory newest first, may fail to remove an attempted
    resource, and may leave the oldest ones unattempted only when it times out.
    Entries compare by complete identity, so a stale generation, a changed owner
    field or a repeated entry never matches. This says nothing about resources
    outside the simulation.
    """
    ledger, cleanup = report.ledger, report.cleanup
    live = live_after_load(report)
    if (
        live is None
        or len({(item.namespace, item.marker) for item in ledger}) > 1
        or len({(item.slot, item.kind) for item in ledger})
        != len({item.slot for item in ledger})
    ):
        return False
    attempted, removed = cleanup.attempted, set(cleanup.removed)
    return (
        attempted == live.newest_first()[: len(attempted)]
        and cleanup.removed == tuple(item for item in attempted if item in removed)
        and cleanup.residual == tuple(item for item in live if item not in removed)
        and (cleanup.timed_out or len(attempted) == len(live))
        and (bool(cleanup.residual) or not cleanup.timed_out)
        and ("cleanup_residual" in report.reasons) == bool(cleanup.residual)
    )
