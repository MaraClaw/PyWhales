import math
import traceback
from dataclasses import replace
from threading import Event
from typing import override
from unittest.mock import call, patch

import pytest

from pywhales.admission import (
    AdmissionOwner,
    AdmissionRejected,
    ClassLimit,
    EndpointIdentity,
    PressureClass,
    SaturationPolicy,
)
from pywhales.reconciliation import (
    ActionContext,
    AdapterUnavailable,
    AdmittedReconciliation,
    AttemptState,
    Controller,
    IdentityConflict,
    InventoryEvidence,
    LeaseRequest,
    MemoryJournalStore,
)
from tests.pywhales.test_admission_calls import _spawn
from tests.pywhales.test_reconciliation import Endpoint, controller, spec

INVALID_ADMISSION = [
    pytest.param(PressureClass("typo"), None, id="unconfigured-class"),
    pytest.param(PressureClass("reconcile"), 0, id="zero-timeout"),
    pytest.param(PressureClass("reconcile"), -1.0, id="negative-timeout"),
    pytest.param(PressureClass("reconcile"), math.inf, id="infinite-timeout"),
    pytest.param(PressureClass("reconcile"), math.nan, id="nan-timeout"),
    pytest.param(PressureClass("reconcile"), True, id="boolean-timeout"),
]


@pytest.mark.parametrize("pressure,timeout", INVALID_ADMISSION)
def test_invalid_admission_settings_fail_at_construction_before_any_claim(
    pressure: PressureClass, timeout: float | None
) -> None:
    store, endpoint = MemoryJournalStore(), Endpoint()
    plain = controller(store, endpoint)
    submitted = plain.submit(spec())
    admission = AdmissionOwner(
        spec().key.endpoint, {PressureClass("reconcile"): ClassLimit(1, 1)}
    )
    idle = admission.snapshot()
    with pytest.raises(ValueError):
        Controller(
            store,
            plain.adapters,
            admission=AdmittedReconciliation(admission, pressure, timeout),
        )
    assert admission.snapshot() == idle
    assert store.read(spec().key) == submitted
    assert endpoint.trace == []
    claimed = plain.claim(submitted, LeaseRequest("worker-b", 30))
    assert claimed.lease is not None and claimed.lease.worker == "worker-b"


def test_admission_endpoint_conflict_is_reported_before_invalid_settings() -> None:
    plain = controller(MemoryJournalStore(), Endpoint())
    other = AdmissionOwner(
        EndpointIdentity("manager-b"), {PressureClass("reconcile"): ClassLimit(1, 1)}
    )
    with pytest.raises(IdentityConflict):
        Controller(
            plain.store,
            plain.adapters,
            admission=AdmittedReconciliation(other, PressureClass("typo"), 0),
        )


def test_construction_validates_inertly_and_every_pass_requests_afresh() -> None:
    store, endpoint = MemoryJournalStore(), Endpoint()
    pressure = PressureClass("reconcile")
    admission = AdmissionOwner(spec().key.endpoint, {pressure: ClassLimit(1, 1)})
    plain = controller(store, endpoint)
    idle = admission.snapshot()
    with patch.object(admission, "request", wraps=admission.request) as requested:
        owner = Controller(
            store,
            plain.adapters,
            admission=AdmittedReconciliation(admission, pressure, 5),
        )
        assert requested.call_args_list == [call(pressure, 5)]
        assert admission.snapshot() == idle
        assert store.read(spec().key) is None and endpoint.trace == []
        for worker in ("worker-a", "worker-b"):
            result = owner.reconcile(
                owner.claim(owner.submit(spec()), LeaseRequest(worker, 30))
            )
            assert result.progress.state is AttemptState.SUCCEEDED
        assert requested.call_args_list == [call(pressure, 5)] * 3
    counts = admission.snapshot().classes[0]
    assert (counts.active, counts.pending, counts.outcomes.completed) == (0, 0, 2)
    assert endpoint.trace == [
        "inventory",
        "mutate",
        "inventory",
        "observe",
        "inventory",
        "observe",
    ]


def test_refused_admission_launches_nothing_and_keeps_the_claim() -> None:
    store, endpoint = MemoryJournalStore(), Endpoint()
    pressure = PressureClass("reconcile")
    admission = AdmissionOwner(
        spec().key.endpoint,
        {pressure: ClassLimit(1, 0, SaturationPolicy.REJECT)},
    )
    plain = controller(store, endpoint)
    owner = Controller(
        store, plain.adapters, admission=AdmittedReconciliation(admission, pressure)
    )
    claimed = owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30))
    active, release = Event(), Event()

    def hold() -> None:
        active.set()
        assert release.wait(3)

    first, first_result = _spawn(lambda: admission.request(pressure).call(hold))
    try:
        assert active.wait(3)
        with pytest.raises(AdmissionRejected):
            owner.reconcile(claimed)
    finally:
        release.set()
        first.join(3)
    assert not first.is_alive() and first_result.get(timeout=3) is None
    assert endpoint.trace == []
    assert store.read(spec().key) == claimed
    counts = admission.snapshot().classes[0]
    assert (counts.active, counts.outcomes.rejected_busy) == (0, 1)


def test_admitted_repeat_pass_after_a_lost_response_never_replays_the_mutation() -> (
    None
):
    store, endpoint = MemoryJournalStore(), Endpoint()
    endpoint.lost_response = True
    pressure = PressureClass("reconcile")
    admission = AdmissionOwner(spec().key.endpoint, {pressure: ClassLimit(1, 1)})
    plain = controller(store, endpoint)
    owner = Controller(
        store, plain.adapters, admission=AdmittedReconciliation(admission, pressure)
    )
    first = owner.reconcile(
        owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30))
    )
    assert first.progress.state is AttemptState.UNKNOWN
    endpoint.resources = ()
    second = owner.reconcile(owner.claim(first, LeaseRequest("worker-b", 30)))
    assert second.progress.state is AttemptState.UNKNOWN
    assert second.progress.attempts == 1
    assert endpoint.trace == ["inventory", "mutate", "inventory"]
    assert admission.snapshot().classes[0].active == 0


def test_observation_error_has_no_confidential_cause_in_rendered_error() -> None:
    class FailingEndpoint(Endpoint):
        @override
        def inventory(self, context: ActionContext) -> InventoryEvidence:
            raise OSError("credential-payload")

    store, endpoint = MemoryJournalStore(), FailingEndpoint()
    owner = controller(store, endpoint)
    with pytest.raises(AdapterUnavailable) as raised:
        owner.reconcile(owner.claim(owner.submit(spec()), LeaseRequest("worker-a", 30)))
    rendered = "".join(traceback.format_exception(raised.value))
    assert "credential-payload" not in rendered
    assert "credential-payload" not in repr(raised.value)


def test_endpoint_mismatch_fails_before_claim_or_admission() -> None:
    store, endpoint = MemoryJournalStore(), Endpoint()
    owner = controller(store, endpoint)
    other = replace(
        spec(), key=replace(spec().key, endpoint=EndpointIdentity("manager-b"))
    )
    with pytest.raises(IdentityConflict):
        owner.submit(other)
    assert endpoint.trace == []
