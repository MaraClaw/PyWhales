from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from threading import Event
from unittest.mock import patch

import pytest

from pywhales.admission import (
    AdmissionOwner,
    AdmissionRejected,
    AdmissionRequest,
    ClassLimit,
    EndpointIdentity,
    PressureClass,
    RejectionReason,
    SaturationPolicy,
)

HELD, WAITER, NEWCOMER = (
    PressureClass("held"),
    PressureClass("waiter"),
    PressureClass("newcomer"),
)
REJECT, WAIT = SaturationPolicy.REJECT, SaturationPolicy.WAIT


@contextmanager
def queued_signal(request: AdmissionRequest) -> Generator[Event]:
    queued = Event()
    wait = request._ticket.wake.wait

    def signal_wait(timeout: float | None = None) -> bool:
        queued.set()
        return wait(timeout)

    with patch.object(request._ticket.wake, "wait", side_effect=signal_wait):
        yield queued


def owner_of(*, fair: bool, newcomer: SaturationPolicy) -> AdmissionOwner:
    return AdmissionOwner(
        EndpointIdentity("local"),
        {
            HELD: ClassLimit(1, 0, REJECT),
            WAITER: ClassLimit(1, 2),
            NEWCOMER: ClassLimit(2, 2, newcomer),
        },
        owner_demand_capacity=4,
        fair_owner_demand=fair,
    )


@pytest.mark.parametrize("fair", [False, True])
def test_fast_path_overtakes_an_owner_blocked_head_only_without_the_guard(
    fair: bool,
) -> None:
    owner = owner_of(fair=fair, newcomer=REJECT)
    holder = owner.request(HELD, demand=3).stream(lambda: nullcontext(iter(())))
    head, newcomer = owner.request(WAITER, demand=3), owner.request(NEWCOMER)
    with ThreadPoolExecutor(1) as executor, queued_signal(head) as queued:
        try:
            pending = executor.submit(head.call, lambda: "head")
            assert queued.wait(3)
            if fair:
                with pytest.raises(AdmissionRejected) as raised:
                    newcomer.call(lambda: pytest.fail("guarded work ran"))
                assert raised.value.reason is RejectionReason.OWNER_DEMAND_FULL
                outcomes = owner.snapshot().classes[2].outcomes
                assert outcomes.rejected_owner_demand_full == 1
                assert outcomes.rejected_busy == 0
            else:
                assert newcomer.call(lambda: "overtook") == "overtook"
        finally:
            holder.close()
        assert pending.result(3) == "head"
    assert owner.wait_drained(timeout=1)


@pytest.mark.parametrize("fair", [False, True])
def test_wait_class_queues_behind_the_older_head_only_under_the_guard(
    fair: bool,
) -> None:
    owner = owner_of(fair=fair, newcomer=WAIT)
    holder = owner.request(HELD, demand=2).stream(lambda: nullcontext(iter(())))
    head, newcomer = owner.request(WAITER, demand=3), owner.request(NEWCOMER, demand=2)
    order: list[str] = []
    with (
        ThreadPoolExecutor(2) as executor,
        queued_signal(head) as head_queued,
        queued_signal(newcomer) as newcomer_queued,
    ):
        try:
            first = executor.submit(head.call, lambda: order.append("head"))
            assert head_queued.wait(3)
            second = executor.submit(newcomer.call, lambda: order.append("newcomer"))
            if fair:
                assert newcomer_queued.wait(3)
            else:
                second.result(3)
                assert order == ["newcomer"]
        finally:
            holder.close()
        first.result(3)
        second.result(3)
    assert order == (["head", "newcomer"] if fair else ["newcomer", "head"])


@pytest.mark.parametrize("fair", [False, True])
def test_head_that_became_grantable_is_not_overtaken_before_it_wakes(
    fair: bool,
) -> None:
    owner = owner_of(fair=fair, newcomer=REJECT)
    holder = owner.request(HELD, demand=3).stream(lambda: nullcontext(iter(())))
    head, newcomer = owner.request(WAITER, demand=3), owner.request(NEWCOMER, demand=2)
    order: list[str] = []
    with ThreadPoolExecutor(1) as executor, queued_signal(head) as queued:
        try:
            pending = executor.submit(head.call, lambda: order.append("head"))
            assert queued.wait(3)
            with owner._condition:
                assert holder.try_resize(1)
                if fair:
                    with pytest.raises(AdmissionRejected) as raised:
                        newcomer.call(lambda: order.append("newcomer"))
                    assert raised.value.reason is RejectionReason.OWNER_DEMAND_FULL
                else:
                    newcomer.call(lambda: order.append("newcomer"))
        finally:
            holder.close()
        pending.result(3)
    assert order == (["head"] if fair else ["newcomer", "head"])


def test_head_blocked_on_its_own_class_does_not_hold_back_other_classes() -> None:
    owner = owner_of(fair=True, newcomer=REJECT)
    holder = owner.request(WAITER).stream(lambda: nullcontext(iter(())))
    head = owner.request(WAITER, demand=3)
    with ThreadPoolExecutor(1) as executor, queued_signal(head) as queued:
        try:
            pending = executor.submit(head.call, lambda: "head")
            assert queued.wait(3)
            newcomer = owner.request(NEWCOMER, demand=3)
            assert newcomer.call(lambda: "granted") == "granted"
        finally:
            holder.close()
        assert pending.result(3) == "head"


def test_queued_heads_of_different_classes_are_granted_in_arrival_order() -> None:
    owner = owner_of(fair=True, newcomer=WAIT)
    holder = owner.request(HELD, demand=3).stream(lambda: nullcontext(iter(())))
    older, newer = owner.request(WAITER, demand=3), owner.request(NEWCOMER, demand=2)
    order: list[str] = []
    with (
        ThreadPoolExecutor(2) as executor,
        queued_signal(older) as older_queued,
        queued_signal(newer) as newer_queued,
    ):
        try:
            first = executor.submit(older.call, lambda: order.append("older"))
            assert older_queued.wait(3)
            second = executor.submit(newer.call, lambda: order.append("newer"))
            assert newer_queued.wait(3)
        finally:
            holder.close()
        first.result(3)
        second.result(3)
    assert order == ["older", "newer"]
