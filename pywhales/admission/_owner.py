"""Bounded synchronous FIFO admission independent of SDK execution."""

from collections.abc import Callable, Iterable, Iterator, Mapping
from itertools import count
from sys import float_info
from threading import TIMEOUT_MAX, Condition, RLock
from time import monotonic
from typing import assert_never

from pywhales.telemetry import TelemetryObserver
from pywhales.telemetry._lifecycle import deliver

from ._contracts import (
    AdmissionSnapshot,
    ClassLimit,
    EndpointIdentity,
    PressureClass,
    SaturationPolicy,
    validate_demand,
    validate_drain_timeout,
    validate_queue_timeout,
)
from ._errors import (
    AdmissionCancelled,
    AdmissionQueueTimeout,
    AdmissionReentryError,
    AdmissionRejected,
    RejectionReason,
)
from ._grants import can_grant, owner_room, wake_heads
from ._guard import check_reentry
from ._request import AdmissionRequest
from ._state import Bucket, Outcome
from ._telemetry import acquisition, close_pending, commit


class AdmissionOwner:
    """Application-shared, in-process admission state for one logical endpoint.

    Share this exact owner to share limits; equal endpoint aliases do not merge
    owners. Only pending tickets are registered, never dormant handles or user
    callables. Same-owner nesting in one context fails immediately. Cross-thread
    nested admission is unsupported and may deadlock if the outer work waits.
    """

    def __init__(
        self,
        endpoint: EndpointIdentity,
        limits: Mapping[PressureClass, ClassLimit],
        *,
        telemetry_observer: TelemetryObserver | None = None,
        owner_pending_demand_capacity: int | None = None,
        owner_demand_capacity: int | None = None,
        fair_owner_demand: bool = False,
    ) -> None:
        """Copy limits and optionally observe payload-free admission decisions.

        Args:
            endpoint: Application alias retained only by snapshots, never records.
            limits: Nonempty mapping of immutable per-class limits.
            telemetry_observer: Optional caller-thread callback, invoked outside
                owner and stream locks. Ordinary callback errors are isolated.
                None adds no admission identifiers or telemetry clock reads.
                Keep it nonblocking; do not synchronously reenter admitted work
                or streams whose completion it can block.
            owner_pending_demand_capacity: Optional nonnegative limit on the sum
                of queued demand across classes. Immediate grants bypass it.
            owner_demand_capacity: Optional positive limit on the sum of active
                declared demand across classes, enforced with each class's own
                limits for grants, queued grants and resize growth. While it is
                set, growth also yields to pending work in any class. Requests
                with demand above it are rejected up front. None is unbounded.
            fair_owner_demand: With owner_demand_capacity set, grant owner demand,
                on the fast path or to a queued head, only if every older head of
                another class that is waiting just for owner demand still fits
                afterwards. A refused request follows its saturation policy
                (REJECT reports owner_demand_full) and heads blocked on their own
                class reserve nothing. Off by default, and without effect while
                owner_demand_capacity is None.

        Raises:
            ValueError: If limits is empty or an owner capacity is invalid.
        """
        if not limits:
            raise ValueError("limits must not be empty")
        if owner_demand_capacity is not None and (
            type(owner_demand_capacity) is not int or owner_demand_capacity <= 0
        ):
            raise ValueError("owner_demand_capacity must be a positive integer")
        if owner_pending_demand_capacity is not None and (
            type(owner_pending_demand_capacity) is not int
            or owner_pending_demand_capacity < 0
        ):
            raise ValueError(
                "owner_pending_demand_capacity must be a nonnegative integer"
            )
        self._endpoint = endpoint
        self._buckets = {pressure: Bucket(limit) for pressure, limit in limits.items()}
        self._lock = RLock()
        self._condition = Condition(self._lock)
        self._arrivals = count()
        self._closed = False
        self._telemetry_observer = telemetry_observer
        self._owner_pending_demand_capacity = owner_pending_demand_capacity
        self._owner_demand_capacity = owner_demand_capacity
        self._fair_owner_demand = (
            fair_owner_demand and owner_demand_capacity is not None
        )

    def close(self) -> None:
        """Permanently reject new admission and wake all pending callers.

        Closure is idempotent and serialized with cancellation and grants. Active
        work keeps its permits; streams still require consumption or explicit
        cleanup. Dormant requests remain unregistered and reject on activation.
        """
        close_pending(self)

    def wait_drained(self, *, timeout: float) -> bool:
        """Wait for all active permits without closing or cancelling work.

        An open owner may accept more work after this returns. Close it first for
        terminal draining. Streams retain permits through source cleanup and
        in-flight reads, even after their local child processes exit.

        Args:
            timeout: Positive finite seconds from this call, including time spent
                awaiting the admission lock. Individual waits respect platform limits.

        Returns:
            True if no active permits remain, or False if the deadline expires
            while active work remains.

        Raises:
            ValueError: If timeout is boolean, nonpositive, or nonfinite.
            AdmissionReentryError: If an active callback on this owner would wait
                for its own permit. Cross-thread nesting remains unsupported.
        """
        validate_drain_timeout(timeout)
        check_reentry(id(self))
        deadline = monotonic() + min(timeout, float_info.max)
        with self._condition:
            while any(bucket.active for bucket in self._buckets.values()):
                remaining = deadline - monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(min(remaining, TIMEOUT_MAX))
            return True

    def request(
        self,
        pressure_class: PressureClass,
        queue_timeout: float | None = None,
        *,
        demand: int = 1,
    ) -> AdmissionRequest:
        """Return an inert single-use request without occupying pending capacity.

        A closed owner still returns inert handles; activation rejects without
        invoking user work unless cancellation was already terminal before close.

        Args:
            pressure_class: A configured application-defined pressure class.
            queue_timeout: Positive finite seconds spent awaiting admission, or
                None for no queue deadline. Timing starts at call() or stream().
            demand: Positive integer initial reservation, defaulting to one. It
                must not exceed the class demand_capacity or the owner
                owner_demand_capacity when configured.

        Raises:
            ValueError: If the class, queue timeout, or demand is invalid.
        """
        validate_queue_timeout(queue_timeout)
        if pressure_class not in self._buckets:
            raise ValueError("pressure class is not configured")
        bucket = self._buckets[pressure_class]
        request = AdmissionRequest(self, bucket, queue_timeout, demand=demand)
        self._validate_owner_demand(demand)
        return request

    def iter_calls[T](
        self,
        pressure_class: PressureClass,
        operations: Iterable[Callable[[], T]],
        queue_timeout: float | None = None,
    ) -> Iterator[T]:
        """Return a sequential pull-driven iterator with no prefetch or backlog.

        Each next() pulls one callable and admits it. Construction never advances
        the input; producer and operation failures propagate without consuming
        later work. This does not add an executor or change SDK child scheduling.
        """
        self.request(pressure_class, queue_timeout)

        def consume() -> Iterator[T]:
            for operation in operations:
                yield self.request(pressure_class, queue_timeout).call(operation)

        return consume()

    def snapshot(self) -> AdmissionSnapshot:
        """Return an immutable, bounded snapshot under the admission lock."""
        with self._condition:
            return AdmissionSnapshot(
                self._endpoint,
                tuple(
                    bucket.snapshot(pressure)
                    for pressure, bucket in self._buckets.items()
                ),
                self._closed,
            )

    def _validate_owner_demand(self, demand: int) -> None:
        """Reject validated demand that can never fit the owner allowance."""
        capacity = self._owner_demand_capacity
        if capacity is not None and demand > capacity:
            raise ValueError("demand exceeds the owner demand capacity")

    def _owner_fits(self, demand: int) -> bool:
        """Check owner-wide active demand; the caller owns the admission lock."""
        capacity = self._owner_demand_capacity
        return capacity is None or (
            sum(item.active_demand for item in self._buckets.values()) + demand
            <= capacity
        )

    def _acquire(self, request: AdmissionRequest) -> None:
        ticket, bucket = request._ticket, request._bucket
        deadline = None if request._timeout is None else monotonic() + request._timeout
        with acquisition(self, ticket):
            ticket.arrival = next(self._arrivals)
            if self._closed:
                ticket.done = True
                bucket.record(Outcome.REJECTED_CLOSED)
                raise AdmissionRejected(RejectionReason.CLOSED)
            try:
                check_reentry(id(self))
            except AdmissionReentryError:
                ticket.done = True
                bucket.record(Outcome.FAILED)
                raise
            class_ready = not bucket.pending and bucket.admits(ticket.demand)
            if class_ready and owner_room(self, bucket, ticket):
                if deadline is not None and monotonic() >= deadline:
                    ticket.done = True
                    bucket.record(Outcome.QUEUE_TIMED_OUT)
                    raise AdmissionQueueTimeout()
                bucket.reserve(ticket)
                return
            match bucket.limit.policy:
                case SaturationPolicy.REJECT:
                    ticket.done = True
                    if class_ready:
                        bucket.record(Outcome.REJECTED_OWNER_DEMAND_FULL)
                        raise AdmissionRejected(RejectionReason.OWNER_DEMAND_FULL)
                    bucket.record(Outcome.REJECTED_BUSY)
                    raise AdmissionRejected(RejectionReason.BUSY)
                case SaturationPolicy.WAIT:
                    if len(bucket.pending) >= bucket.limit.pending:
                        ticket.done = True
                        bucket.record(Outcome.REJECTED_FULL)
                        raise AdmissionRejected(RejectionReason.QUEUE_FULL)
                    capacity = bucket.limit.pending_demand_capacity
                    if (
                        capacity is not None
                        and bucket.pending_demand + ticket.demand > capacity
                    ):
                        ticket.done = True
                        bucket.record(Outcome.REJECTED_PENDING_DEMAND_FULL)
                        raise AdmissionRejected(RejectionReason.PENDING_DEMAND_FULL)
                    owner_capacity = self._owner_pending_demand_capacity
                    if owner_capacity is not None and (
                        sum(item.pending_demand for item in self._buckets.values())
                        + ticket.demand
                        > owner_capacity
                    ):
                        ticket.done = True
                        bucket.record(Outcome.REJECTED_OWNER_PENDING_DEMAND_FULL)
                        raise AdmissionRejected(
                            RejectionReason.OWNER_PENDING_DEMAND_FULL
                        )
                case unreachable:
                    assert_never(unreachable)
            bucket.enqueue(ticket)
            waited = False
            try:
                while True:
                    if ticket.cancelled:
                        raise AdmissionCancelled()
                    if self._closed:
                        raise AdmissionRejected(RejectionReason.CLOSED)
                    remaining = None if deadline is None else deadline - monotonic()
                    if remaining is not None and remaining <= 0:
                        ticket.done = True
                        bucket.record(Outcome.QUEUE_TIMED_OUT)
                        raise AdmissionQueueTimeout()
                    if bucket.head is ticket and can_grant(self, bucket, ticket):
                        bucket.reserve(ticket)
                        return
                    if waited:
                        wake_heads(self)
                    ticket.wake.wait(
                        None if remaining is None else min(remaining, TIMEOUT_MAX)
                    )
                    waited = True
            except BaseException:
                if not ticket.done:
                    ticket.done = True
                    bucket.record(Outcome.FAILED)
                raise
            finally:
                if bucket.dequeue(ticket):
                    wake_heads(self)

    def _try_resize(self, request: AdmissionRequest, demand: int) -> bool:
        with self._condition:
            ticket, bucket = request._ticket, request._bucket
            validate_demand(demand, bucket.limit.demand_capacity)
            self._validate_owner_demand(demand)
            if not ticket.active or ticket.closing:
                raise RuntimeError("admission reservation is not active")
            delta = demand - ticket.demand
            pending = (
                bucket.pending
                if self._owner_demand_capacity is None
                else any(item.pending for item in self._buckets.values())
            )
            if delta > 0 and (
                pending or not bucket.fits(delta) or not self._owner_fits(delta)
            ):
                return False
            bucket.resize(ticket, demand)
            if delta < 0:
                wake_heads(self)
            return True

    def _begin_close(self, request: AdmissionRequest) -> None:
        """End resize eligibility before source cleanup, retaining the reservation."""
        with self._condition:
            request._ticket.closing = True

    def _cancel(self, request: AdmissionRequest) -> bool:
        with self._condition:
            ticket, bucket = request._ticket, request._bucket
            if self._closed or ticket.cancelled or ticket.active or ticket.done:
                return False
            ticket.cancelled = True
            ticket.done = True
            bucket.record(Outcome.CANCELLED)
            record = commit(ticket, "cancelled")
            was_head = bucket.dequeue(ticket)
            ticket.wake.notify()
            if was_head:
                wake_heads(self)
        if self._telemetry_observer is not None and record is not None:
            deliver(self._telemetry_observer, record)
        return True

    def _release(self, request: AdmissionRequest, outcome: Outcome) -> None:
        with self._condition:
            request._ticket.active = False
            request._ticket.done = True
            request._bucket.active -= 1
            request._bucket.active_demand -= request._ticket.demand
            request._bucket.record(outcome)
            wake_heads(self)
            self._condition.notify_all()
