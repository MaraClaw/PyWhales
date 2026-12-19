from collections.abc import Callable
from concurrent.futures import Future
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from queue import SimpleQueue
from threading import Event, Lock, Thread
from unittest.mock import Mock, patch

import pytest

from pywhales.admission import (
    AdmissionOwner,
    AdmissionRequest,
    ClassLimit,
    EndpointIdentity,
    PressureClass,
)
from pywhales.storage import (
    Headroom,
    MissingPressurePolicy,
    PressureContext,
    PressureGate,
    PressurePolicy,
    PressureReason,
    ProviderStatus,
    StorageError,
    StoragePressureRejected,
    Threshold,
    assess_pressure,
)

NOW = datetime(2026, 1, 1, tzinfo=UTC)
ENDPOINT = EndpointIdentity("offline")
POLICY = PressurePolicy(
    endpoint=ENDPOINT,
    provider="filesystem",
    max_age=timedelta(seconds=10),
    bytes_threshold=Threshold(100, 200),
    inodes_threshold=Threshold(10, 20),
    missing=MissingPressurePolicy.REJECT,
)
HEALTHY = Headroom(ENDPOINT, "filesystem", NOW, ProviderStatus.OK, 300, 30)
LOW = replace(HEALTHY, free_bytes=100)
BETWEEN = replace(HEALTHY, free_bytes=150)


class Provider:
    def __init__(self, sample: Headroom | None) -> None:
        self.sample = sample
        self.error: Exception | None = None

    def read(self) -> Headroom | None:
        if self.error is not None:
            raise self.error
        return self.sample


class Clock:
    # Holds its next reading until the test sets `resume`, after setting `reading`.
    def __init__(self) -> None:
        self.now = NOW
        self.hold = False
        self.reading, self.resume = Event(), Event()

    def __call__(self) -> datetime:
        if self.hold:
            self.hold = False
            self.reading.set()
            assert self.resume.wait(3)
        return self.now


class WatchedLock:
    # Reports each acquire attempt before it can block.
    def __init__(self) -> None:
        self.attempts: SimpleQueue[None] = SimpleQueue()
        self._lock = Lock()

    def __enter__(self) -> None:
        self.attempts.put(None)
        self._lock.acquire()

    def __exit__(self, *exc_info: object) -> None:
        self._lock.release()


def spawn[T](operation: Callable[[], T]) -> Future[T]:
    # A daemon thread, so a leaked gate lock fails `result(3)` instead of hanging.
    future: Future[T] = Future()

    def run() -> None:
        try:
            future.set_result(operation())
        except BaseException as error:
            future.set_exception(error)

    Thread(target=run, daemon=True).start()
    return future


@pytest.mark.parametrize(
    "sample,reason",
    [
        (None, PressureReason.MISSING),
        (replace(HEALTHY, status=ProviderStatus.FAILED), PressureReason.MISSING),
        (replace(HEALTHY, free_inodes=None), PressureReason.MISSING),
        (
            replace(HEALTHY, observed_at=NOW - timedelta(seconds=11)),
            PressureReason.STALE,
        ),
        (
            replace(HEALTHY, observed_at=NOW + timedelta(seconds=1)),
            PressureReason.STALE,
        ),
    ],
)
def test_missing_or_stale_pressure_rejects_before_deferred_admission(
    sample: Headroom | None, reason: PressureReason
) -> None:
    gate = PressureGate(POLICY, Provider(sample), lambda: NOW)
    factory, work = Mock(), Mock()
    with pytest.raises(StoragePressureRejected) as error:
        gate.call(factory, work)
    assert error.value.decision.reason is reason
    factory.assert_not_called()
    work.assert_not_called()


def test_operator_degraded_policy_is_explicit() -> None:
    degraded = replace(POLICY, missing=MissingPressurePolicy.DEGRADED)
    result = assess_pressure(degraded, None, PressureContext(NOW, False))
    assert result.allowed
    assert result.reason is PressureReason.DEGRADED


def test_missing_data_cannot_clear_existing_pressure_latch() -> None:
    degraded = replace(POLICY, missing=MissingPressurePolicy.DEGRADED)
    assert not assess_pressure(degraded, None, PressureContext(NOW, True)).allowed


def test_wrong_scope_never_degrades() -> None:
    degraded = replace(POLICY, missing=MissingPressurePolicy.DEGRADED)
    result = assess_pressure(
        degraded,
        replace(HEALTHY, provider="other", status=ProviderStatus.FAILED),
        PressureContext(NOW, False),
    )
    assert not result.allowed
    assert result.reason is PressureReason.SCOPE


def test_both_measurements_must_cross_recovery_thresholds() -> None:
    provider = Provider(replace(HEALTHY, free_bytes=100))
    gate = PressureGate(POLICY, provider, lambda: NOW)
    assert gate.check().reason is PressureReason.LOW
    provider.sample = replace(HEALTHY, free_bytes=199)
    assert gate.check().reason is PressureReason.RECOVERING
    provider.sample = replace(HEALTHY, free_bytes=200, free_inodes=19)
    assert gate.check().reason is PressureReason.RECOVERING
    provider.sample = replace(HEALTHY, free_bytes=200, free_inodes=20)
    assert gate.check().allowed


def test_pressure_is_checked_again_after_admission_and_releases_permit() -> None:
    provider = Provider(HEALTHY)
    gate = PressureGate(POLICY, provider, lambda: NOW)
    pressure_class = PressureClass("create")
    owner = AdmissionOwner(ENDPOINT, {pressure_class: ClassLimit(1, 0)})

    def changed_while_waiting() -> AdmissionRequest:
        provider.sample = replace(HEALTHY, free_inodes=10)
        return owner.request(pressure_class)

    work = Mock()
    with pytest.raises(StoragePressureRejected):
        gate.call(changed_while_waiting, work)
    work.assert_not_called()
    snapshot = owner.snapshot().classes[0]
    assert snapshot.active == 0
    assert snapshot.outcomes.failed == 1


def test_ready_pressure_admits_deferred_work_once() -> None:
    owner = AdmissionOwner(ENDPOINT, {PressureClass("create"): ClassLimit(1, 0)})
    gate = PressureGate(POLICY, Provider(HEALTHY), lambda: NOW)
    work = Mock(return_value="created")
    assert gate.call(lambda: owner.request(PressureClass("create")), work) == "created"
    work.assert_called_once_with()
    assert owner.snapshot().classes[0].outcomes.completed == 1


@pytest.mark.parametrize("low,recovery", [(0, 0), (-1, 1), (100, 99), (True, 200)])
def test_invalid_thresholds_fail_closed(low: int, recovery: int) -> None:
    with pytest.raises(StorageError):
        Threshold(low, recovery)


def test_provider_exceptions_do_not_admit() -> None:
    provider = Mock()
    provider.read.side_effect = OSError("confidential provider detail")
    factory, work = Mock(), Mock()
    with pytest.raises(OSError):
        PressureGate(POLICY, provider, lambda: NOW).call(factory, work)
    factory.assert_not_called()
    work.assert_not_called()


def test_a_stale_decision_cannot_overwrite_a_newer_low_reading(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider, clock, lock = Provider(HEALTHY), Clock(), WatchedLock()
    gate = PressureGate(POLICY, provider, clock)
    monkeypatch.setattr(gate, "_lock", lock)
    clock.hold = True
    first = spawn(gate.check)
    try:
        assert clock.reading.wait(3)
        provider.sample = LOW
        second = spawn(gate.check)
        for _ in range(2):
            lock.attempts.get(timeout=3)
    finally:
        clock.resume.set()
    assert first.result(3).allowed
    assert second.result(3).reason is PressureReason.LOW
    provider.sample = BETWEEN
    assert gate.check().reason is PressureReason.RECOVERING
    provider.sample = replace(HEALTHY, free_bytes=200)
    assert gate.check().reason is PressureReason.READY


@pytest.mark.parametrize("fault", ["sampling", "assessment"])
def test_a_failed_check_keeps_the_latch_and_releases_the_gate(fault: str) -> None:
    provider, clock = Provider(LOW), Clock()
    gate = PressureGate(POLICY, provider, clock)
    assert gate.check().reason is PressureReason.LOW
    provider.sample = BETWEEN
    if fault == "sampling":
        provider.error = OSError("provider")
    else:
        clock.now = NOW.replace(tzinfo=None)
    with pytest.raises(OSError if fault == "sampling" else StorageError):
        spawn(gate.check).result(3)
    provider.error, clock.now = None, NOW
    assert spawn(gate.check).result(3).reason is PressureReason.RECOVERING


def test_checks_proceed_while_a_call_is_queued_and_its_grant_rechecks() -> None:
    provider = Provider(HEALTHY)
    gate = PressureGate(POLICY, provider, Clock())
    pressure_class = PressureClass("create")
    owner = AdmissionOwner(ENDPOINT, {pressure_class: ClassLimit(1, 1)})
    holder = owner.request(pressure_class).stream(lambda: nullcontext(iter(())))
    request, queued, work = owner.request(pressure_class), Event(), Mock()
    wait = request._ticket.wake.wait

    def requesting() -> AdmissionRequest:
        assert spawn(gate.check).result(3).allowed
        return request

    def signal_wait(timeout: float | None = None) -> bool:
        queued.set()
        return wait(timeout)

    with patch.object(request._ticket.wake, "wait", side_effect=signal_wait):
        waiting = spawn(lambda: gate.call(requesting, work))
        try:
            assert queued.wait(3)
            provider.sample = LOW
            assert spawn(gate.check).result(3).reason is PressureReason.LOW
        finally:
            holder.close()
        with pytest.raises(StoragePressureRejected) as rejected:
            waiting.result(3)
    assert rejected.value.decision.reason is PressureReason.LOW
    work.assert_not_called()
    counts = owner.snapshot().classes[0].outcomes
    assert (counts.failed, counts.rejected_full, counts.rejected_busy) == (1, 0, 0)


def test_call_holds_no_gate_lock_while_running_work() -> None:
    gate = PressureGate(POLICY, Provider(HEALTHY), Clock())
    owner = AdmissionOwner(ENDPOINT, {PressureClass("create"): ClassLimit(1, 0)})

    def work() -> PressureReason:
        return spawn(gate.check).result(3).reason

    result = gate.call(lambda: owner.request(PressureClass("create")), work)
    assert result is PressureReason.READY


def test_gates_do_not_share_a_lock_or_a_latch() -> None:
    clock = Clock()
    busy = PressureGate(POLICY, Provider(LOW), clock)
    other = PressureGate(POLICY, Provider(HEALTHY), Clock())
    clock.hold = True
    held = spawn(busy.check)
    try:
        assert clock.reading.wait(3)
        assert spawn(other.check).result(3).allowed
    finally:
        clock.resume.set()
    assert held.result(3).reason is PressureReason.LOW
    assert other.check().allowed
