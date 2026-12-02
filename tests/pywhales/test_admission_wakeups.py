from collections.abc import Callable, Generator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, field
from threading import Condition, Event
from unittest.mock import patch

import pytest

from pywhales.admission import (
    AdmissionCancelled,
    AdmissionOwner,
    AdmissionQueueTimeout,
    AdmissionRejected,
    AdmissionRequest,
    ClassLimit,
    DemandSnapshot,
    EndpointIdentity,
    PressureClass,
    RejectionReason,
)
from pywhales.admission._grants import wake_heads
from pywhales.admission._state import Bucket, Ticket

READ = PressureClass("read")
QUEUE = 24
CLASSES = 12


@dataclass
class WaitLog:
    """Which queued requests started waiting, how often each woke, and who ran."""

    queued: list[Event]
    wakes: list[int]
    order: list[int] = field(default_factory=list)


@contextmanager
def counted_waits(requests: Sequence[AdmissionRequest]) -> Generator[WaitLog]:
    log = WaitLog([Event() for _ in requests], [0] * len(requests))
    with ExitStack() as patches:
        for index, request in enumerate(requests):

            def counting_wait(
                timeout: float | None = None,
                index: int = index,
                wait_for: Callable[[float | None], bool] = request._ticket.wake.wait,
            ) -> bool:
                log.queued[index].set()
                woken = wait_for(timeout)
                log.wakes[index] += 1
                return woken

            patches.enter_context(
                patch.object(request._ticket.wake, "wait", side_effect=counting_wait)
            )
        yield log


def queue_in_order(
    executor: ThreadPoolExecutor, requests: Sequence[AdmissionRequest], log: WaitLog
) -> list[Future[None]]:
    futures: list[Future[None]] = []
    for index, request in enumerate(requests):
        futures.append(
            executor.submit(request.call, lambda index=index: log.order.append(index))
        )
        assert log.queued[index].wait(3)
    return futures


def owner_with(limit: ClassLimit) -> AdmissionOwner:
    return AdmissionOwner(EndpointIdentity("local"), {READ: limit})


def test_release_chain_wakes_each_waiter_once_in_fifo_order() -> None:
    owner = owner_with(ClassLimit(1, QUEUE))
    holder = owner.request(READ).stream(lambda: nullcontext(iter(())))
    requests = [owner.request(READ) for _ in range(QUEUE)]
    with ThreadPoolExecutor(QUEUE) as executor, counted_waits(requests) as log:
        try:
            futures = queue_in_order(executor, requests, log)
            assert log.wakes == [0] * QUEUE
            holder.close()
            for future in futures:
                future.result(3)
        finally:
            holder.close()
    assert log.order == list(range(QUEUE))
    assert log.wakes == [1] * QUEUE
    assert owner.wait_drained(timeout=1)


def test_non_head_cancel_wakes_only_that_waiter_and_keeps_counts_exact() -> None:
    owner = owner_with(ClassLimit(1, 3))
    holder = owner.request(READ).stream(lambda: nullcontext(iter(())))
    requests = [owner.request(READ, demand=index + 1) for index in range(3)]
    with ThreadPoolExecutor(3) as executor, counted_waits(requests) as log:
        try:
            futures = queue_in_order(executor, requests, log)
            assert requests[1].cancel()
            with pytest.raises(AdmissionCancelled):
                futures[1].result(3)
            assert log.wakes == [0, 1, 0]
            snapshot = owner.snapshot().classes[0]
            assert (snapshot.pending, snapshot.pending_high_water) == (2, 3)
            assert snapshot.demand == DemandSnapshot(1, 4, 1, 6)
            assert requests[0].cancel()
            with pytest.raises(AdmissionCancelled):
                futures[0].result(3)
            assert log.wakes == [1, 1, 0]
            holder.close()
            futures[2].result(3)
        finally:
            holder.close()
    assert log.order == [2]
    assert log.wakes == [1, 1, 1]
    assert owner.snapshot().classes[0].demand == DemandSnapshot(0, 0, 3, 6)


@pytest.mark.parametrize("departure", ["cancel", "timeout"])
def test_departing_head_wakes_and_grants_the_next_head_that_fits(
    departure: str,
) -> None:
    owner = owner_with(ClassLimit(2, 2, demand_capacity=4))
    holder = owner.request(READ, demand=3).stream(lambda: nullcontext(iter(())))
    head = owner.request(READ, 1 if departure == "timeout" else None, demand=2)
    follower = owner.request(READ, demand=1)
    now = [100.0]
    with (
        ThreadPoolExecutor(2) as executor,
        patch("pywhales.admission._owner.monotonic", side_effect=lambda: now[0]),
        counted_waits([head, follower]) as log,
    ):
        try:
            futures = queue_in_order(executor, [head, follower], log)
            assert log.order == [] and log.wakes == [0, 0]
            if departure == "cancel":
                assert head.cancel()
                with pytest.raises(AdmissionCancelled):
                    futures[0].result(3)
            else:
                with owner._condition:
                    now[0] = 102.0
                    head._ticket.wake.notify()
                with pytest.raises(AdmissionQueueTimeout):
                    futures[0].result(3)
            futures[1].result(3)
        finally:
            holder.close()
    assert log.order == [1]
    assert log.wakes == [1, 1]


def test_shrink_wakes_only_the_head_it_can_grant() -> None:
    owner = owner_with(ClassLimit(2, 2, demand_capacity=4))
    holder = owner.request(READ, demand=3).stream(lambda: nullcontext(iter(())))
    requests = [owner.request(READ, demand=2), owner.request(READ, demand=1)]
    with ThreadPoolExecutor(2) as executor, counted_waits(requests) as log:
        try:
            futures = queue_in_order(executor, requests, log)
            assert holder.try_resize(2)
            for future in futures:
                future.result(3)
        finally:
            holder.close()
    assert log.order == [0, 1]
    assert log.wakes == [1, 1]


def test_close_wakes_each_waiter_once_without_an_owner_broadcast() -> None:
    owner = owner_with(ClassLimit(1, QUEUE))
    holder = owner.request(READ).stream(lambda: nullcontext(iter(())))
    requests = [owner.request(READ) for _ in range(QUEUE)]
    with ThreadPoolExecutor(QUEUE) as executor, counted_waits(requests) as log:
        try:
            futures = queue_in_order(executor, requests, log)
            with patch.object(owner._condition, "notify_all") as broadcast:
                owner.close()
            for future in futures:
                with pytest.raises(AdmissionRejected) as raised:
                    future.result(3)
                assert raised.value.reason is RejectionReason.CLOSED
        finally:
            holder.close()
    broadcast.assert_not_called()
    assert log.order == []
    assert log.wakes == [1] * QUEUE


@pytest.mark.parametrize("fair", [False, True])
def test_classes_competing_for_owner_demand_wake_one_head_per_grant(
    fair: bool,
) -> None:
    held = PressureClass("held")
    classes = [PressureClass(f"class-{index}") for index in range(CLASSES)]
    owner = AdmissionOwner(
        EndpointIdentity("local"),
        {held: ClassLimit(1, 0), **{item: ClassLimit(1, 1) for item in classes}},
        owner_demand_capacity=1,
        fair_owner_demand=fair,
    )
    holder = owner.request(held).stream(lambda: nullcontext(iter(())))
    requests = [owner.request(item) for item in classes]
    with ThreadPoolExecutor(CLASSES) as executor, counted_waits(requests) as log:
        try:
            futures = queue_in_order(executor, requests, log)
            assert log.wakes == [0] * CLASSES
            holder.close()
            for future in futures:
                future.result(3)
        finally:
            holder.close()
    assert log.order == list(range(CLASSES))
    assert log.wakes == [1] * CLASSES
    assert owner.wait_drained(timeout=1)


@pytest.mark.parametrize(("capacity", "woken"), [(None, [0, 1, 2]), (4, [1])])
def test_only_coupled_classes_share_one_wake_for_the_oldest_grantable_head(
    capacity: int | None, woken: list[int]
) -> None:
    classes = [PressureClass(f"class-{index}") for index in range(3)]
    owner = AdmissionOwner(
        EndpointIdentity("local"),
        {item: ClassLimit(1, 1) for item in classes},
        owner_demand_capacity=capacity,
    )
    tickets = [Ticket(Condition(owner._lock), arrival=arrival) for arrival in (2, 0, 1)]
    for item, ticket in zip(classes, tickets, strict=True):
        owner._buckets[item].enqueue(ticket)
    with ExitStack() as patches, owner._condition:
        notified = [
            patches.enter_context(patch.object(ticket.wake, "notify"))
            for ticket in tickets
        ]
        wake_heads(owner)
    assert [index for index, mock in enumerate(notified) if mock.called] == woken


def test_head_that_loses_the_capacity_race_wakes_the_next_grantable_head() -> None:
    held, older, younger, rival = (
        PressureClass(name) for name in ("held", "older", "younger", "rival")
    )
    owner = AdmissionOwner(
        EndpointIdentity("local"),
        {
            held: ClassLimit(1, 0),
            older: ClassLimit(1, 1),
            younger: ClassLimit(1, 1),
            rival: ClassLimit(1, 0),
        },
        owner_demand_capacity=4,
    )
    requests = [owner.request(older, demand=3), owner.request(younger, demand=1)]
    with (
        ThreadPoolExecutor(2) as executor,
        counted_waits(requests) as log,
        ExitStack() as streams,
    ):
        holder = streams.enter_context(
            owner.request(held, demand=4).stream(lambda: nullcontext(iter(())))
        )
        futures = queue_in_order(executor, requests, log)
        with owner._condition:
            holder.close()
            seized = streams.enter_context(
                owner.request(rival, demand=2).stream(lambda: nullcontext(iter(())))
            )
        futures[1].result(3)
        assert (log.order, log.wakes) == ([1], [1, 1])
        seized.close()
        futures[0].result(3)
    assert (log.order, log.wakes) == ([1, 0], [2, 1])


def test_bucket_removes_non_head_idempotently_with_exact_accounting() -> None:
    bucket = Bucket(ClassLimit(1, 3))
    tickets = [Ticket(Condition(), demand=demand) for demand in (1, 2, 3)]
    for ticket in tickets:
        bucket.enqueue(ticket)
    assert not bucket.dequeue(tickets[1])
    assert not bucket.dequeue(tickets[1])
    assert bucket.head is tickets[0]
    assert (bucket.pending_demand, bucket.pending_demand_high_water) == (4, 6)
    assert bucket.dequeue(tickets[0])
    assert bucket.head is tickets[2]
    assert bucket.dequeue(tickets[2])
    assert bucket.head is None
    snapshot = bucket.snapshot(READ)
    assert (snapshot.pending, snapshot.pending_high_water) == (0, 3)
    assert snapshot.demand == DemandSnapshot(0, 0, 0, 6)
