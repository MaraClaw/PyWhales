from dataclasses import replace
from typing import override

import pytest

from pywhales.convergence import Deadline, DeadlineDetail, Outcome
from pywhales.reconciliation import (
    ActionContext,
    AttemptState,
    JournalEntry,
    LeaseRequest,
    MemoryJournalStore,
    ResourceIdentity,
    StoreConflict,
    StoreUnavailable,
    Transition,
)
from tests.pywhales.reconciliation_fakes import FaultStore
from tests.pywhales.test_reconciliation import Clock, Endpoint, controller, spec


def test_superseded_generation_cannot_publish_old_deadline_detail() -> None:
    clock = Clock()
    store = MemoryJournalStore(clock)
    newer = DeadlineDetail(2, ongoing_updates=2)

    class SupersedingEndpoint(Endpoint):
        @override
        def observe(
            self, context: ActionContext, resources: tuple[ResourceIdentity, ...]
        ) -> Outcome:
            super().observe(context, resources)
            clock.now += 10
            current = store.read(context.spec.key)
            assert current is not None
            claimed = store.claim(current, LeaseRequest("worker-b", 5))
            store.compare_and_swap(
                claimed,
                Transition(
                    replace(
                        claimed.progress, convergence="deadline", deadline_detail=newer
                    ),
                    release=True,
                ),
            )
            return Deadline(DeadlineDetail(1, missing_ready_slots=1))

    endpoint = SupersedingEndpoint()
    owner = controller(store, endpoint)
    with pytest.raises(StoreConflict):
        owner.reconcile(owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 5)))
    current = store.read(spec().key)
    assert current is not None
    assert current.generation == 2 and current.progress.deadline_detail == newer
    assert endpoint.trace == ["inventory", "mutate", "inventory", "observe"]


@pytest.mark.parametrize("commit_then_fail", [False, True])
def test_deadline_write_outage_stops_pass_and_recovers_without_replay(
    commit_then_fail: bool,
) -> None:
    clock = Clock()
    store = FaultStore(clock)
    detail = DeadlineDetail(1, missing_ready_slots=1)

    class OutageEndpoint(Endpoint):
        fail = False

        @override
        def observe(
            self, context: ActionContext, resources: tuple[ResourceIdentity, ...]
        ) -> Outcome:
            super().observe(context, resources)
            current = store.read(context.spec.key)
            assert current is not None and current.progress.deadline_detail is None
            if self.fail:
                store.fail_write = not commit_then_fail
                store.commit_then_fail = commit_then_fail
            return self.outcome

    endpoint = OutageEndpoint()
    endpoint.outcome = Deadline(detail)
    owner = controller(store, endpoint)
    pending = owner.reconcile(
        owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30))
    )
    endpoint.fail = True
    endpoint.trace.clear()
    with pytest.raises(StoreUnavailable):
        owner.reconcile(owner.claim(pending, LeaseRequest("worker-b", 30)))
    current = store.read(spec().key)
    assert current is not None
    assert current.progress.deadline_detail == (detail if commit_then_fail else None)
    assert endpoint.trace == ["inventory", "observe"]
    endpoint.fail = store.fail_write = store.commit_then_fail = False
    clock.now += 30
    endpoint.trace.clear()
    recovered = owner.reconcile(owner.claim(current, LeaseRequest("worker-c", 30)))
    assert recovered.progress.deadline_detail == detail
    assert recovered.progress.attempts == 1
    assert endpoint.trace == ["inventory", "observe"]


@pytest.mark.parametrize("fault", [StoreConflict, StoreUnavailable])
def test_failed_clearing_write_stops_before_further_observation(
    fault: type[Exception],
) -> None:
    class ClearingStore(MemoryJournalStore):
        fail = False

        @override
        def compare_and_swap(
            self, expected: JournalEntry, change: Transition
        ) -> JournalEntry:
            if self.fail:
                raise fault()
            return super().compare_and_swap(expected, change)

    store, endpoint = ClearingStore(), Endpoint()
    endpoint.outcome = Deadline(DeadlineDetail(1, ongoing_updates=1))
    owner = controller(store, endpoint)
    pending = owner.reconcile(
        owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30))
    )
    claimed = owner.claim(pending, LeaseRequest("worker-b", 30))
    store.fail = True
    endpoint.trace.clear()
    with pytest.raises(fault):
        owner.reconcile(claimed)
    assert endpoint.trace == ["inventory"]
    assert store.read(spec().key) == claimed


@pytest.mark.parametrize("swallowed", [False, True])
@pytest.mark.parametrize("commit_then_fail", [False, True])
def test_renewal_outage_halts_without_outcome_commit_and_recovers_without_replay(
    commit_then_fail: bool, swallowed: bool
) -> None:
    clock = Clock()
    store = FaultStore(clock)

    class OutageEndpoint(Endpoint):
        fail = True
        seen: JournalEntry | None = None

        @override
        def observe(
            self, context: ActionContext, resources: tuple[ResourceIdentity, ...]
        ) -> Outcome:
            super().observe(context, resources)
            if self.fail:
                self.seen = store.read(context.spec.key)
                store.fail_renew = not commit_then_fail
                store.renew_then_fail = commit_then_fail
                try:
                    context.renew_lease(30)
                except StoreUnavailable:
                    if not swallowed:
                        raise
            context.check_current()
            self.trace.append("further-action")
            return self.outcome

    endpoint = OutageEndpoint()
    owner = controller(store, endpoint)
    with pytest.raises(StoreUnavailable):
        owner.reconcile(owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30)))
    current, seen = store.read(spec().key), endpoint.seen
    assert current is not None and seen is not None
    assert endpoint.trace == ["inventory", "mutate", "inventory", "observe"]
    assert current.progress == seen.progress
    assert current.progress.state is AttemptState.OBSERVING
    assert current.lease is not None
    assert current.version == seen.version + int(commit_then_fail)
    endpoint.fail = store.fail_renew = store.renew_then_fail = False
    clock.now += 30
    endpoint.trace.clear()
    recovered = owner.reconcile(owner.claim(current, LeaseRequest("worker-b", 30)))
    assert recovered.progress.state is AttemptState.SUCCEEDED
    assert recovered.progress.attempts == 1
    assert endpoint.trace == ["inventory", "observe", "further-action"]


@pytest.mark.parametrize("late_renewal", [False, True])
def test_observer_that_stops_renewing_loses_its_lease_to_a_later_claimer(
    late_renewal: bool,
) -> None:
    clock = Clock()
    store = MemoryJournalStore(clock)

    class WedgedEndpoint(Endpoint):
        @override
        def observe(
            self, context: ActionContext, resources: tuple[ResourceIdentity, ...]
        ) -> Outcome:
            super().observe(context, resources)
            clock.now += 3
            context.renew_lease(5)
            clock.now += 6
            current = store.read(context.spec.key)
            assert current is not None
            store.claim(current, LeaseRequest("worker-b", 5))
            if late_renewal:
                context.renew_lease(5)
            return self.outcome

    endpoint = WedgedEndpoint()
    owner = controller(store, endpoint)
    with pytest.raises(StoreConflict):
        owner.reconcile(owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 5)))
    current = store.read(spec().key)
    assert current is not None and current.lease is not None
    assert current.generation == 2 and current.lease.worker == "worker-b"
    assert current.progress.state is AttemptState.OBSERVING
    assert current.progress.convergence is None
    assert endpoint.trace == ["inventory", "mutate", "inventory", "observe"]
