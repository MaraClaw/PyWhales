"""Queue grant policy: which pending head may proceed now, and whom to wake."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._owner import AdmissionOwner
    from ._state import Bucket, Ticket


def _reserved_by_older_heads(
    owner: AdmissionOwner, bucket: Bucket, ticket: Ticket
) -> int:
    """Sum demand that older class-ready heads of other classes still need.

    Only ``fair_owner_demand`` reserves anything. A head blocked on its own class
    limits or demand capacity isn't waiting for owner demand, so it reserves nothing.
    """
    if not owner._fair_owner_demand:
        return 0
    reserved = 0
    for other in owner._buckets.values():
        head = other.head
        if (
            other is not bucket
            and head is not None
            and head.arrival < ticket.arrival
            and other.admits(head.demand)
        ):
            reserved += head.demand
    return reserved


def owner_room(owner: AdmissionOwner, bucket: Bucket, ticket: Ticket) -> bool:
    """Check owner-wide demand for ``ticket``; the caller owns the admission lock."""
    return owner._owner_fits(
        ticket.demand + _reserved_by_older_heads(owner, bucket, ticket)
    )


def can_grant(owner: AdmissionOwner, bucket: Bucket, ticket: Ticket) -> bool:
    """Check class and owner capacity for the head ``ticket`` of ``bucket``."""
    return bucket.admits(ticket.demand) and owner_room(owner, bucket, ticket)


def wake_heads(owner: AdmissionOwner) -> None:
    """Wake the class heads that can be granted now; the caller owns the lock.

    Followers are never woken: only a head can proceed, and its departure wakes
    the next one. Each ticket waits on its own condition, so every notification
    is targeted and nothing is broadcast. Classes sharing owner demand compete for
    one pool, so only the oldest grantable head is woken: its grant or departure
    calls this again for the next, and a woken head that lost the capacity to a
    fast-path request passes the baton on. Without an owner demand capacity the
    classes are independent and every grantable head is woken.
    """
    ready = [
        head
        for bucket in owner._buckets.values()
        if (head := bucket.head) is not None and can_grant(owner, bucket, head)
    ]
    if owner._owner_demand_capacity is not None and ready:
        ready = [min(ready, key=lambda head: head.arrival)]
    for head in ready:
        head.wake.notify()
