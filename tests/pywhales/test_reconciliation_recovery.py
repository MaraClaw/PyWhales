from threading import Event, Thread
from typing import override
from unittest.mock import patch

import pytest

from pywhales.admission import AdmissionOwner, ClassLimit, PressureClass
from pywhales.reconciliation import (
    ActionContext,
    AdmittedReconciliation,
    AttemptState,
    Controller,
    InventoryEvidence,
    LeaseRequest,
    MemoryJournalStore,
    StoreConflict,
    StoreUnavailable,
)
from tests.pywhales.reconciliation_fakes import FaultStore
from tests.pywhales.test_admission_calls import _spawn
from tests.pywhales.test_reconciliation import Clock, Endpoint, controller, spec


def test_store_unavailable_before_observation_halts_all_adapters() -> None:
    store, endpoint = FaultStore(), Endpoint()
    owner = controller(store, endpoint)
    claimed = owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30))
    store.outage = True
    with pytest.raises(StoreUnavailable):
        owner.reconcile(claimed)
    assert endpoint.trace == []


@pytest.mark.parametrize("commit_then_fail", [False, True])
def test_failed_prelaunch_unknown_write_never_launches(commit_then_fail: bool) -> None:
    store, endpoint = FaultStore(), Endpoint()
    owner = controller(store, endpoint)
    claimed = owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30))
    store.fail_write, store.commit_then_fail = not commit_then_fail, commit_then_fail
    with pytest.raises(StoreUnavailable):
        owner.reconcile(claimed)
    assert endpoint.trace == ["inventory"]
    current = store.read(spec().key)
    assert current is not None
    assert current.progress.attempts == int(commit_then_fail)


def test_outage_after_launch_leaves_unknown_and_recovery_inventories() -> None:
    clock = Clock()
    store = FaultStore(clock)

    class OutageEndpoint(Endpoint):
        @override
        def apply(self, context: ActionContext) -> None:
            super().apply(context)
            store.outage = True

    endpoint = OutageEndpoint()
    first = controller(store, endpoint)
    with pytest.raises(StoreUnavailable):
        first.reconcile(first.claim(first.submit(spec()), LeaseRequest("worker-a", 30)))
    current = store.read(spec().key)
    assert current is not None
    assert current.progress.state is AttemptState.UNKNOWN
    store.outage = False
    clock.now += 30
    restarted = controller(store, endpoint)
    result = restarted.reconcile(restarted.claim(current, LeaseRequest("worker-b", 30)))
    assert result.progress.state is AttemptState.SUCCEEDED
    assert endpoint.trace == ["inventory", "mutate", "inventory", "observe"]


def test_expired_worker_cannot_launch_after_inventory() -> None:
    clock = Clock()
    store = MemoryJournalStore(clock)

    class ExpiringEndpoint(Endpoint):
        @override
        def inventory(self, context: ActionContext) -> InventoryEvidence:
            evidence = super().inventory(context)
            clock.now += 10
            return evidence

    endpoint = ExpiringEndpoint()
    owner = controller(store, endpoint)
    with pytest.raises(StoreConflict):
        owner.reconcile(owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 5)))
    assert endpoint.trace == ["inventory"]


def test_superseded_worker_cannot_launch_additional_adapter_action() -> None:
    clock = Clock()
    store = MemoryJournalStore(clock)

    class MultiActionEndpoint(Endpoint):
        @override
        def apply(self, context: ActionContext) -> None:
            super().apply(context)
            clock.now += 10
            current = store.read(context.spec.key)
            assert current is not None
            store.claim(current, LeaseRequest("worker-b", 5))
            context.check_current()
            self.trace.append("second-mutation")

    endpoint = MultiActionEndpoint()
    owner = controller(store, endpoint)
    with pytest.raises(StoreConflict):
        owner.reconcile(owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 5)))
    assert endpoint.trace == ["inventory", "mutate"]


def test_queued_reconciliation_checks_lease_after_admission() -> None:
    clock = Clock()
    store, endpoint = MemoryJournalStore(clock), Endpoint()
    pressure = PressureClass("reconcile")
    admission = AdmissionOwner(spec().key.endpoint, {pressure: ClassLimit(1, 1)})
    plain = controller(store, endpoint)
    owner = Controller(
        store, plain.adapters, admission=AdmittedReconciliation(admission, pressure)
    )
    claimed = owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 5))
    active, release, queued = Event(), Event(), Event()

    def hold() -> None:
        active.set()
        assert release.wait(3)

    first, first_result = _spawn(lambda: admission.request(pressure).call(hold))
    request = admission.request(pressure)
    wait = request._ticket.wake.wait

    def signal(timeout: float | None = None) -> bool:
        queued.set()
        return wait(timeout)

    workers: list[Thread] = []
    try:
        assert active.wait(3)
        with (
            patch.object(
                admission, "request", return_value=request
            ) as admission_request,
            patch.object(request._ticket.wake, "wait", side_effect=signal),
        ):
            worker, result = _spawn(lambda: owner.reconcile(claimed))
            workers.append(worker)
            assert queued.wait(3)
            clock.now += 10
            release.set()
            worker.join(3)
        admission_request.assert_called_once_with(pressure, None)
        assert isinstance(result.get(timeout=3), StoreConflict)
        assert endpoint.trace == []
    finally:
        release.set()
        first.join(3)
        for worker in workers:
            worker.join(3)
    assert not first.is_alive()
    assert workers and all(not worker.is_alive() for worker in workers)
    assert first_result.get(timeout=3) is None
    assert admission.snapshot().classes[0].active == 0
