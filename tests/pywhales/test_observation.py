import sys
import time
from collections.abc import Callable, Generator
from contextvars import Context, copy_context
from dataclasses import dataclass, replace
from threading import Barrier, Event, Thread
from typing import NoReturn, override

import pytest

from pywhales._observation import (
    ObservationState,
    _IoAccount,
    _ResponseAccount,
    _StreamAccount,
    check_observation,
    get_observation,
    observation,
)
from pywhales._scoped_launch import check_scoped_launch
from pywhales.exceptions import (
    ObservationCancelled,
    ObservationLimitError,
    ObservationTimeout,
)
from pywhales.inventory import InspectionPolicy


def policy(references: int, argv: int, response: int) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=references, max_argv_bytes=argv, max_response_bytes=response
    )


def test_nested_scope_intersects_limits_and_restores_parent() -> None:
    outer_cancel, inner_cancel = Event(), Event()
    deadline = time.monotonic() + 60
    with observation(
        policy(5, 100, 30), deadline=deadline, cancel=outer_cancel
    ) as outer:
        with observation(
            policy(8, 40, 20), deadline=deadline + 5, cancel=inner_cancel
        ) as inner:
            assert inner.policy == policy(5, 40, 20)
            assert inner.deadline == deadline
            assert inner.cancel_tokens == (outer_cancel, inner_cancel)
            assert get_observation() is inner
            assert Context().run(get_observation) is None
        assert get_observation() is outer
    assert get_observation() is None


def test_cancellation_after_body_raises_and_restores_parent() -> None:
    cancel = Event()
    with observation(policy(1, 1, 1)) as outer:
        with (
            pytest.raises(ObservationCancelled),
            observation(policy(1, 1, 1), cancel=cancel),
        ):
            cancel.set()
        assert get_observation() is outer


def test_parent_cancellation_is_checked_in_nested_scope() -> None:
    cancel = Event()
    with (
        pytest.raises(ObservationCancelled),
        observation(policy(1, 1, 1), cancel=cancel),
    ):
        cancel.set()
        with observation(policy(1, 1, 1)):
            pytest.fail("cancelled scope was entered")
    assert get_observation() is None


def test_expired_deadline_rejects_entry_and_restores_scope() -> None:
    with pytest.raises(ObservationTimeout), observation(policy(1, 1, 1), deadline=0):
        pytest.fail("expired scope was entered")
    assert get_observation() is None


def test_explicit_state_checkpoint_works_outside_context() -> None:
    cancel = Event()
    with observation(policy(1, 1, 1), cancel=cancel) as state:
        pass
    cancel.set()
    with pytest.raises(ObservationCancelled):
        check_observation(state)


def test_body_error_is_preserved_when_cancellation_is_set() -> None:
    cancel = Event()
    with pytest.raises(RuntimeError), observation(policy(1, 1, 1), cancel=cancel):
        cancel.set()
        raise RuntimeError("body error")
    assert get_observation() is None


@pytest.mark.parametrize("deadline", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_deadline_is_rejected(deadline: float) -> None:
    with pytest.raises(ValueError), observation(policy(1, 1, 1), deadline=deadline):
        pytest.fail("invalid scope was entered")


def charge_from_threads(
    charge: Callable[[int], None], threads: int, charges: int
) -> list[ObservationLimitError]:
    """Charge one byte per call from many threads, each in its own context copy."""
    start = Barrier(threads)
    overflows: list[list[ObservationLimitError]] = [[] for _ in range(threads)]

    def run(mine: list[ObservationLimitError]) -> None:
        start.wait(timeout=3)
        for _ in range(charges):
            try:
                charge(1)
            except ObservationLimitError as error:
                mine.append(error)

    workers = [
        Thread(target=copy_context().run, args=(run, mine)) for mine in overflows
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=30)
        assert not worker.is_alive()
    return [error for mine in overflows for error in mine]


@pytest.fixture
def switch_often() -> Generator[None]:
    """Make the interpreter switch threads as often as it can during a test."""
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        yield
    finally:
        sys.setswitchinterval(interval)


@pytest.mark.usefixtures("switch_often")
def test_concurrent_charges_are_never_lost_across_nested_accounts() -> None:
    threads, charges = 8, 4000
    total = threads * charges
    outer_policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_response_bytes=total,
    )
    inner_policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_response_bytes=total,
    )
    with observation(outer_policy), observation(inner_policy) as state:
        assert charge_from_threads(state.charge_response, threads, charges) == []
        assert [account.consumed for account in state.response_accounts] == [total] * 2


@pytest.mark.usefixtures("switch_often")
def test_concurrent_overflow_reports_each_charge_beyond_the_limit_once() -> None:
    threads, charges, limit = 8, 1500, 1000
    total_policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_response_bytes=limit,
    )
    with observation(total_policy) as state:
        overflows = charge_from_threads(state.charge_response, threads, charges)

        # Every charge saw its own running total, so no total is skipped or repeated.
        assert sorted(error.measured or 0 for error in overflows) == list(
            range(limit + 1, threads * charges + 1)
        )
        assert {(error.reason, error.limit) for error in overflows} == {
            ("total_response", limit)
        }
        assert state.response_accounts[0].consumed == threads * charges


def charge_current(size: int) -> None:
    current = get_observation()
    assert current is not None
    current.charge_response(size)


def test_contexts_copied_for_workers_share_the_same_accounts() -> None:
    total_policy = InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_response_bytes=10,
    )
    with observation(total_policy) as state:
        for context in [copy_context() for _ in range(3)]:
            context.run(charge_current, 2)

        assert get_observation() is state
        assert state.response_accounts[0].consumed == 6


class GuardedAccount(_ResponseAccount):
    """An account that fails any update made without holding its lock."""

    armed = False

    @override
    def __setattr__(self, name: str, value: object) -> None:
        assert name != "consumed" or not self.armed or self.lock.locked(), (
            "unlocked update"
        )
        super().__setattr__(name, value)


def test_every_response_charge_updates_its_account_under_the_account_lock() -> None:
    accounts = tuple(GuardedAccount(limit) for limit in (10, 3))
    for account in accounts:
        account.armed = True
    state = ObservationState(
        policy=policy(1, 1, 1),
        deadline=None,
        cancel_tokens=(),
        response_accounts=accounts,
    )

    state.charge_response(2)
    with pytest.raises(ObservationLimitError) as failure:
        state.charge_response(2)

    assert [account.consumed for account in accounts] == [4, 4]
    assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
        "total_response",
        3,
        4,
    )


def stream_policy(
    limit: int | None, *, response: int | None = None
) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_response_bytes=response,
        max_total_stream_bytes=limit,
    )


def test_nested_stream_totals_take_the_smallest_set_value() -> None:
    with observation(stream_policy(10)):
        with observation(stream_policy(25)) as wider:
            assert wider.policy.max_total_stream_bytes == 10
        with observation(stream_policy(4)) as tighter:
            assert tighter.policy.max_total_stream_bytes == 4
        with observation(stream_policy(None)) as inherited:
            assert inherited.policy.max_total_stream_bytes == 10
    with observation(stream_policy(None)) as unset:
        assert unset.policy.max_total_stream_bytes is None


def test_each_scope_that_sets_a_stream_total_gets_its_own_account() -> None:
    with observation(stream_policy(10)) as outer:
        with observation(stream_policy(25)) as wider:
            assert [account.limit for account in wider.stream_accounts] == [10, 25]
        with observation(stream_policy(None)) as inherited:
            assert inherited.stream_accounts == outer.stream_accounts
        assert [account.limit for account in outer.stream_accounts] == [10]


def test_stream_charges_hit_every_enclosing_account_and_report_the_first_overflow() -> (
    None
):
    with (
        observation(stream_policy(10)) as outer,
        observation(stream_policy(4)) as inner,
    ):
        inner.charge_stream(3)
        with pytest.raises(ObservationLimitError) as failure:
            inner.charge_stream(2)

        assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
            "total_stream",
            4,
            5,
        )
        assert [account.consumed for account in inner.stream_accounts] == [5, 5]
        assert outer.stream_accounts[0].consumed == 5


def test_stream_and_response_charges_use_separate_accounts() -> None:
    with observation(stream_policy(3, response=3)) as state:
        state.charge_stream(2)
        state.charge_response(3)

        with pytest.raises(ObservationLimitError) as stream:
            state.charge_stream(2)
        with pytest.raises(ObservationLimitError) as response:
            state.charge_response(1)

        assert (stream.value.reason, stream.value.measured) == ("total_stream", 4)
        assert (response.value.reason, response.value.measured) == ("total_response", 4)


def test_state_built_without_stream_accounts_charges_nothing_and_binds_nothing() -> (
    None
):
    state = ObservationState(
        policy=policy(1, 1, 1),
        deadline=None,
        cancel_tokens=(),
        response_accounts=(),
    )

    state.charge_stream(10**9)

    assert state.stream_accounts == ()
    assert state.stream_allowance(65536) == 65536
    assert not state.binds_launches


def test_launches_keep_a_scope_only_when_something_outlives_the_with_block() -> None:
    with observation(policy(1, 1, 1)) as plain:
        assert not plain.binds_launches
    with observation(stream_policy(1)) as budgeted:
        assert budgeted.binds_launches
    with observation(policy(1, 1, 1), deadline=time.monotonic() + 60) as timed:
        assert timed.binds_launches
    with observation(policy(1, 1, 1), cancel=Event()) as cancellable:
        assert cancellable.binds_launches
    with observation(stdin_policy(1)) as uploading:
        assert uploading.binds_launches
    with observation(io_policy(1)) as aggregate:
        assert aggregate.binds_launches


def test_stream_allowance_cuts_a_read_to_flag_overflow_at_its_first_excess_byte() -> (
    None
):
    with observation(stream_policy(10)), observation(stream_policy(6)) as state:
        assert state.stream_allowance(3) == 3
        assert state.stream_allowance(65536) == 7
        state.charge_stream(4)
        assert state.stream_allowance(65536) == 3
        with pytest.raises(ObservationLimitError):
            state.charge_stream(6)
        assert state.stream_allowance(65536) == 1


@pytest.mark.usefixtures("switch_often")
def test_concurrent_stream_charges_are_never_lost_across_nested_accounts() -> None:
    threads, charges = 8, 4000
    total = threads * charges
    with observation(stream_policy(total)), observation(stream_policy(total)) as state:
        assert charge_from_threads(state.charge_stream, threads, charges) == []
        assert [account.consumed for account in state.stream_accounts] == [total] * 2
        assert state.response_accounts == ()


@pytest.mark.usefixtures("switch_often")
def test_concurrent_stream_overflow_reports_each_charge_beyond_the_limit_once() -> None:
    threads, charges, limit = 8, 1500, 1000
    with observation(stream_policy(limit)) as state:
        overflows = charge_from_threads(state.charge_stream, threads, charges)

        assert sorted(error.measured or 0 for error in overflows) == list(
            range(limit + 1, threads * charges + 1)
        )
        assert {(error.reason, error.limit) for error in overflows} == {
            ("total_stream", limit)
        }


class GuardedStreamAccount(_StreamAccount):
    """A stream account that fails any update made without holding its lock."""

    armed = False

    @override
    def __setattr__(self, name: str, value: object) -> None:
        assert name != "consumed" or not self.armed or self.lock.locked(), (
            "unlocked update"
        )
        super().__setattr__(name, value)


def test_every_stream_charge_updates_its_account_under_the_account_lock() -> None:
    accounts = tuple(GuardedStreamAccount(limit) for limit in (10, 3))
    for account in accounts:
        account.armed = True
    state = ObservationState(
        policy=policy(1, 1, 1),
        deadline=None,
        cancel_tokens=(),
        response_accounts=(),
        stream_accounts=accounts,
    )

    state.charge_stream(2)
    with pytest.raises(ObservationLimitError):
        state.charge_stream(2)

    assert [account.consumed for account in accounts] == [4, 4]


def stdin_policy(limit: int | None) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_stdin_bytes=limit,
    )


def accept_all(allowed: int) -> int:
    return allowed


def test_nested_stdin_totals_take_the_smallest_set_value() -> None:
    with observation(stdin_policy(10)):
        with observation(stdin_policy(25)) as wider:
            assert wider.policy.max_total_stdin_bytes == 10
        with observation(stdin_policy(4)) as tighter:
            assert tighter.policy.max_total_stdin_bytes == 4
        with observation(stdin_policy(None)) as inherited:
            assert inherited.policy.max_total_stdin_bytes == 10
    with observation(stdin_policy(None)) as unset:
        assert unset.policy.max_total_stdin_bytes is None
        assert unset.stdin_accounts == ()


def test_each_scope_that_sets_a_stdin_total_gets_its_own_account() -> None:
    with observation(stdin_policy(10)) as outer:
        with observation(stdin_policy(25)) as wider:
            assert [account.limit for account in wider.stdin_accounts] == [10, 25]
        with observation(stdin_policy(None)) as inherited:
            assert inherited.stdin_accounts == outer.stdin_accounts
        assert [account.limit for account in outer.stdin_accounts] == [10]


def test_stdin_write_charges_only_the_bytes_the_pipe_accepted() -> None:
    asked: list[int] = []

    def partial(allowed: int) -> int:
        asked.append(allowed)
        return 3

    def refuse(allowed: int) -> int:
        raise BlockingIOError

    with observation(stdin_policy(10)) as state:
        assert state.write_stdin(8, partial) == 3
        with pytest.raises(BlockingIOError):
            state.write_stdin(8, refuse)

        assert asked == [8]
        assert state.stdin_accounts[0].consumed == 3


def test_stdin_write_is_cut_to_the_tightest_allowance_and_the_next_one_overflows() -> (
    None
):
    asked: list[int] = []

    def record(allowed: int) -> int:
        asked.append(allowed)
        return allowed

    with observation(stdin_policy(10)) as outer, observation(stdin_policy(4)) as inner:
        assert inner.write_stdin(9, record) == 4
        with pytest.raises(ObservationLimitError) as failure:
            inner.write_stdin(1, record)

        assert asked == [4]
        assert (failure.value.reason, failure.value.limit, failure.value.measured) == (
            "total_stdin",
            4,
            5,
        )
        assert [account.consumed for account in inner.stdin_accounts] == [4, 4]
        assert outer.stdin_accounts[0].consumed == 4


def test_stdin_write_ending_exactly_at_the_limit_does_not_overflow() -> None:
    with observation(stdin_policy(10)) as state:
        assert state.write_stdin(6, accept_all) == 6
        assert state.write_stdin(4, accept_all) == 4
        assert state.stdin_accounts[0].consumed == 10


def test_stdin_write_holds_every_enclosing_account_lock_while_it_writes() -> None:
    def locked(allowed: int) -> int:
        assert all(account.lock.locked() for account in state.stdin_accounts)
        return allowed

    with observation(stdin_policy(10)), observation(stdin_policy(20)) as state:
        state.write_stdin(5, locked)

        assert not any(account.lock.locked() for account in state.stdin_accounts)


def test_stdin_charges_do_not_touch_response_or_stream_accounts_and_back() -> None:
    all_three = InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_response_bytes=3,
        max_total_stream_bytes=3,
        max_total_stdin_bytes=3,
    )
    with observation(all_three) as state:
        state.write_stdin(3, accept_all)
        state.charge_response(3)
        state.charge_stream(3)

        with pytest.raises(ObservationLimitError) as failure:
            state.write_stdin(1, accept_all)

        assert failure.value.reason == "total_stdin"
        assert state.stdin_accounts[0].consumed == 3
        assert state.response_accounts[0].consumed == 3
        assert state.stream_accounts[0].consumed == 3


def test_state_built_without_stdin_accounts_writes_unbounded_and_binds_nothing() -> (
    None
):
    state = ObservationState(
        policy=policy(1, 1, 1),
        deadline=None,
        cancel_tokens=(),
        response_accounts=(),
    )

    assert state.write_stdin(10**9, accept_all) == 10**9
    assert state.stdin_accounts == ()
    assert not state.binds_launches


def test_a_partial_write_strands_no_capacity_for_a_competing_writer() -> None:
    entered, release = Event(), Event()
    order: list[str] = []
    results: dict[str, int] = {}

    def slow_partial(allowed: int) -> int:
        order.append("first")
        entered.set()
        assert release.wait(timeout=3)
        return 3

    def rest(allowed: int) -> int:
        order.append(f"second:{allowed}")
        return allowed

    def send(name: str, size: int, write: Callable[[int], int]) -> None:
        results[name] = state.write_stdin(size, write)

    with observation(stdin_policy(10)) as state:
        first = Thread(target=send, args=("first", 10, slow_partial))
        second = Thread(target=send, args=("second", 7, rest))
        first.start()
        try:
            assert entered.wait(timeout=3)
            second.start()
        finally:
            release.set()
        for worker in (first, second):
            worker.join(timeout=3)
            assert not worker.is_alive()

        # The first writer's unused capacity was never reserved from the second.
        assert order == ["first", "second:7"]
        assert results == {"first": 3, "second": 7}
        assert state.stdin_accounts[0].consumed == 10


def send_one(state: ObservationState) -> Callable[[int], None]:
    def send(size: int) -> None:
        state.write_stdin(size, accept_all)

    return send


@pytest.mark.usefixtures("switch_often")
def test_concurrent_stdin_writes_are_never_lost_across_nested_accounts() -> None:
    threads, charges = 8, 4000
    total = threads * charges
    with observation(stdin_policy(total)), observation(stdin_policy(total)) as state:
        assert charge_from_threads(send_one(state), threads, charges) == []
        assert [account.consumed for account in state.stdin_accounts] == [total] * 2
        assert state.response_accounts == () and state.stream_accounts == ()


@pytest.mark.usefixtures("switch_often")
def test_concurrent_stdin_writes_never_pass_the_limit_and_every_excess_fails() -> None:
    threads, charges, limit = 8, 1500, 1000
    with observation(stdin_policy(limit)) as state:
        overflows = charge_from_threads(send_one(state), threads, charges)

        assert state.stdin_accounts[0].consumed == limit
        assert len(overflows) == threads * charges - limit
        assert {(error.reason, error.limit, error.measured) for error in overflows} == {
            ("total_stdin", limit, limit + 1)
        }


def io_policy(limit: int | None, *, stdin: int | None = None) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1,
        max_argv_bytes=1,
        max_response_bytes=1,
        max_total_stdin_bytes=stdin,
        max_total_io_bytes=limit,
    )


def fill(allowed: int) -> bytes:
    return b"x" * allowed


def never(allowed: int) -> NoReturn:
    raise AssertionError("an overflowed account allowed a pipe operation")


def test_nested_io_totals_take_the_smallest_set_value() -> None:
    with observation(io_policy(10)) as outer:
        with observation(io_policy(25)) as wider:
            assert wider.policy.max_total_io_bytes == 10
            assert [account.limit for account in wider.io_accounts] == [10, 25]
        with observation(io_policy(4)) as tighter:
            assert tighter.policy.max_total_io_bytes == 4
        with observation(io_policy(None)) as inherited:
            assert inherited.policy.max_total_io_bytes == 10
            assert inherited.io_accounts == outer.io_accounts
    with observation(io_policy(None)) as unset:
        assert unset.policy.max_total_io_bytes is None
        assert unset.io_accounts == ()


def test_io_read_takes_one_detection_byte_and_then_nothing_spends_the_account() -> None:
    asked: list[int] = []

    def read(allowed: int) -> bytes:
        asked.append(allowed)
        return fill(allowed)

    with observation(io_policy(10)) as outer, observation(io_policy(4)) as inner:
        chunk, overflow = inner.read_io(65536, read)

        assert (len(chunk), asked) == (5, [5])
        assert overflow is not None
        assert (overflow.reason, overflow.limit, overflow.measured) == (
            "total_io",
            4,
            5,
        )
        assert [account.consumed for account in inner.io_accounts] == [5, 5]
        assert outer.io_accounts[0].consumed == 5
        with pytest.raises(ObservationLimitError) as stopped:
            inner.read_io(1, read)
        with pytest.raises(ObservationLimitError) as refused:
            inner.write_stdin(1, never)

        assert asked == [5]
        for failure in (stopped, refused):
            assert (
                failure.value.reason,
                failure.value.limit,
                failure.value.measured,
            ) == ("total_io", 4, 5)
        assert outer.io_accounts[0].consumed == 5


def test_io_read_ending_exactly_at_the_limit_reaches_end_of_file_without_overflow() -> (
    None
):
    asked: list[int] = []

    def end_of_file(allowed: int) -> bytes:
        asked.append(allowed)
        return b""

    with observation(io_policy(4)) as state:
        assert state.read_io(65536, lambda allowed: fill(min(allowed, 4))) == (
            b"xxxx",
            None,
        )
        assert state.read_io(65536, end_of_file) == (b"", None)

        assert asked == [1]
        assert state.io_accounts[0].consumed == 4


def test_io_read_charges_only_returned_bytes_and_nothing_when_it_would_block() -> None:
    def blocked(allowed: int) -> bytes:
        raise BlockingIOError

    with observation(io_policy(10)) as state:
        with pytest.raises(BlockingIOError):
            state.read_io(8, blocked)
        assert state.io_accounts[0].consumed == 0
        assert state.read_io(8, lambda allowed: b"abc") == (b"abc", None)

        assert state.io_accounts[0].consumed == 3
        assert not state.io_accounts[0].lock.locked()


def test_io_write_is_cut_to_the_allowance_left_after_reads_and_then_overflows() -> None:
    asked: list[int] = []

    def accept(allowed: int) -> int:
        asked.append(allowed)
        return allowed

    with observation(io_policy(10)) as state:
        state.read_io(4, fill)

        assert state.write_stdin(20, accept) == 6
        with pytest.raises(ObservationLimitError) as refused:
            state.write_stdin(1, never)

        assert asked == [6]
        assert (refused.value.reason, refused.value.limit, refused.value.measured) == (
            "total_io",
            10,
            11,
        )
        # A spent account still lets a read take its one detection byte.
        _, overflow = state.read_io(5, fill)
        assert overflow is not None and overflow.measured == 11


def test_a_write_reports_the_stdin_limit_before_the_aggregate_one_on_a_tie() -> None:
    with observation(io_policy(3, stdin=3)) as tied:
        tied.write_stdin(3, accept_all)
        with pytest.raises(ObservationLimitError) as both:
            tied.write_stdin(1, never)
    with observation(io_policy(3, stdin=10)) as aggregate:
        aggregate.write_stdin(3, accept_all)
        with pytest.raises(ObservationLimitError) as only:
            aggregate.write_stdin(1, never)
        assert [account.consumed for account in aggregate.stdin_accounts] == [3]

    assert both.value.reason == "total_stdin"
    assert only.value.reason == "total_io"


def test_stdin_writes_and_io_reads_charge_the_same_aggregate_without_other_accounts() -> (
    None
):
    scope = replace(io_policy(8), max_total_response_bytes=8, max_total_stream_bytes=8)
    with observation(scope) as state:
        state.write_stdin(3, accept_all)
        state.read_io(2, fill)

        assert state.io_accounts[0].consumed == 5
        assert state.response_accounts[0].consumed == 0
        assert state.stream_accounts[0].consumed == 0
        assert state.stdin_accounts == ()


def test_state_built_without_io_accounts_reads_unchanged_and_binds_nothing() -> None:
    asked: list[int] = []

    def read(allowed: int) -> bytes:
        asked.append(allowed)
        return b"data"

    state = ObservationState(
        policy=policy(1, 1, 1),
        deadline=None,
        cancel_tokens=(),
        response_accounts=(),
    )

    assert state.read_io(65536, read) == (b"data", None)
    assert asked == [65536]
    assert state.io_accounts == ()
    assert not state.binds_launches


class GuardedIoAccount(_IoAccount):
    """An aggregate account that fails any update made without holding its lock."""

    armed = False

    @override
    def __setattr__(self, name: str, value: object) -> None:
        assert name != "consumed" or not self.armed or self.lock.locked(), (
            "unlocked update"
        )
        super().__setattr__(name, value)


def test_every_io_read_and_write_updates_its_account_under_the_account_lock() -> None:
    accounts = tuple(GuardedIoAccount(limit) for limit in (10, 3))
    for account in accounts:
        account.armed = True
    state = ObservationState(
        policy=policy(1, 1, 1),
        deadline=None,
        cancel_tokens=(),
        response_accounts=(),
        io_accounts=accounts,
    )

    state.read_io(2, fill)
    state.write_stdin(1, accept_all)
    _, overflow = state.read_io(5, fill)

    assert [account.consumed for account in accounts] == [4, 4]
    assert overflow is not None and (overflow.limit, overflow.measured) == (3, 4)


@pytest.mark.usefixtures("switch_often")
def test_concurrent_reads_and_writes_never_overspend_the_shared_accounts() -> None:
    threads, operations, limit = 8, 1500, 1000
    start = Barrier(threads)
    spent = [0] * threads
    detections: list[list[ObservationLimitError]] = [[] for _ in range(threads)]
    refusals: list[list[ObservationLimitError]] = [[] for _ in range(threads)]

    def compete(index: int, state: ObservationState) -> None:
        start.wait(timeout=3)
        for _ in range(operations):
            try:
                if index % 2:
                    spent[index] += state.write_stdin(1, accept_all)
                else:
                    chunk, overflow = state.read_io(1, fill)
                    spent[index] += len(chunk)
                    if overflow is not None:
                        detections[index].append(overflow)
            except ObservationLimitError as error:
                refusals[index].append(error)

    with (
        observation(io_policy(limit, stdin=threads * operations)),
        observation(io_policy(limit, stdin=threads * operations)) as state,
    ):
        workers = [
            Thread(target=copy_context().run, args=(compete, index, state))
            for index in range(threads)
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
            assert not worker.is_alive()

        # Readers alone outnumber the limit, so exactly one detection byte is taken.
        assert sum(spent) == limit + 1
        assert [account.consumed for account in state.io_accounts] == [limit + 1] * 2
        assert sum(map(len, detections)) == 1
        refused = [error for group in refusals for error in group]
        assert len(refused) == threads * operations - sum(spent)
        assert {(error.reason, error.limit) for error in refused} == {
            ("total_io", limit)
        }
        written = sum(spent[index] for index in range(1, threads, 2))
        assert [account.consumed for account in state.stdin_accounts] == [written] * 2


@dataclass(frozen=True, slots=True)
class Source:
    """One kind of output, its own total limit, and the read charged to it."""

    reason: str
    scope: Callable[[int | None], InspectionPolicy]
    accounts: Callable[[ObservationState], tuple[_ResponseAccount, ...]]
    read: Callable[
        [ObservationState, int, Callable[[int], bytes]],
        tuple[bytes, ObservationLimitError | None],
    ]

    def policy(self, limit: int | None, *, io: int | None = None) -> InspectionPolicy:
        return replace(self.scope(limit), max_total_io_bytes=io)


RESPONSE = Source(
    "total_response",
    lambda limit: stream_policy(None, response=limit),
    lambda state: state.response_accounts,
    lambda state, request, read: state.read_response(request, read),
)
STREAM = Source(
    "total_stream",
    stream_policy,
    lambda state: state.stream_accounts,
    lambda state, request, read: state.read_stream(request, read),
)
SOURCES = pytest.mark.parametrize("source", [RESPONSE, STREAM], ids=lambda s: s.reason)


@SOURCES
def test_source_read_takes_one_detection_byte_and_then_nothing_spends_the_accounts(
    source: Source,
) -> None:
    asked: list[int] = []

    def read(allowed: int) -> bytes:
        asked.append(allowed)
        return fill(allowed)

    with (
        observation(source.policy(10)) as outer,
        observation(source.policy(4)) as inner,
    ):
        chunk, overflow = source.read(inner, 65536, read)

        assert (len(chunk), asked) == (5, [5])
        assert overflow is not None
        assert (overflow.reason, overflow.limit, overflow.measured) == (
            source.reason,
            4,
            5,
        )
        assert [account.consumed for account in source.accounts(inner)] == [5, 5]
        with pytest.raises(ObservationLimitError) as refused:
            source.read(inner, 1, never)

        assert asked == [5]
        assert (
            refused.value.reason,
            refused.value.limit,
            refused.value.measured,
        ) == (source.reason, 4, 5)
        assert [account.consumed for account in source.accounts(outer)] == [5]


@SOURCES
def test_source_read_ending_exactly_at_the_limit_reaches_end_of_file_without_overflow(
    source: Source,
) -> None:
    asked: list[int] = []

    def end_of_file(allowed: int) -> bytes:
        asked.append(allowed)
        return b""

    with observation(source.policy(4, io=4)) as state:
        accounts = (*source.accounts(state), *state.io_accounts)

        assert source.read(state, 65536, lambda allowed: fill(min(allowed, 4))) == (
            b"xxxx",
            None,
        )
        assert source.read(state, 65536, end_of_file) == (b"", None)

        assert asked == [1]
        assert [account.consumed for account in accounts] == [4, 4]


@SOURCES
def test_source_read_charges_only_returned_bytes_and_nothing_when_it_would_block(
    source: Source,
) -> None:
    asked: list[int] = []

    def blocked(allowed: int) -> bytes:
        raise BlockingIOError

    def short(allowed: int) -> bytes:
        asked.append(allowed)
        return b"abc"

    with observation(source.policy(10, io=10)) as state:
        accounts = (*source.accounts(state), *state.io_accounts)
        with pytest.raises(BlockingIOError):
            source.read(state, 8, blocked)
        assert [account.consumed for account in accounts] == [0, 0]
        assert not any(account.lock.locked() for account in accounts)

        # The next reader is cut by what was returned, not by what was asked.
        assert source.read(state, 9, short) == (b"abc", None)
        assert source.read(state, 65536, short) == (b"abc", None)

        assert asked == [9, 8]
        assert [account.consumed for account in accounts] == [6, 6]
        assert not any(account.lock.locked() for account in accounts)


@SOURCES
def test_a_source_read_reports_the_source_limit_before_the_aggregate_one_on_a_tie(
    source: Source,
) -> None:
    with observation(source.policy(3, io=3)) as tied:
        _, both = source.read(tied, 10, fill)
        with pytest.raises(ObservationLimitError) as both_again:
            source.read(tied, 1, never)
    with observation(source.policy(10, io=3)) as aggregate:
        _, only = source.read(aggregate, 10, fill)
        with pytest.raises(ObservationLimitError) as only_again:
            source.read(aggregate, 1, never)

    for error, reason in (
        (both, source.reason),
        (both_again.value, source.reason),
        (only, "total_io"),
        (only_again.value, "total_io"),
    ):
        assert error is not None
        assert (error.reason, error.limit, error.measured) == (reason, 3, 4)


@SOURCES
def test_a_source_read_holds_every_enclosing_account_lock_only_while_it_reads(
    source: Source,
) -> None:
    held: list[list[bool]] = []

    def read(allowed: int) -> bytes:
        held.append([account.lock.locked() for account in accounts])
        return b"ab"

    with (
        observation(source.policy(10, io=10)),
        observation(source.policy(5, io=5)) as state,
    ):
        accounts = (*source.accounts(state), *state.io_accounts)
        source.read(state, 2, read)

        assert held == [[True] * 4]
        assert not any(account.lock.locked() for account in accounts)


@SOURCES
def test_a_source_read_charges_its_own_family_and_the_aggregate_exactly_once(
    source: Source,
) -> None:
    scope = replace(io_policy(8), max_total_response_bytes=8, max_total_stream_bytes=8)
    with observation(scope) as state:
        source.read(state, 3, fill)

        consumed = (
            state.response_accounts[0].consumed,
            state.stream_accounts[0].consumed,
            state.io_accounts[0].consumed,
        )
        assert (
            consumed
            == {"total_response": (3, 0, 3), "total_stream": (0, 3, 3)}[source.reason]
        )


@SOURCES
def test_state_built_without_source_accounts_reads_through_the_aggregate_alone(
    source: Source,
) -> None:
    asked: list[int] = []

    def read(allowed: int) -> bytes:
        asked.append(allowed)
        return b"data"

    bare = ObservationState(
        policy=policy(1, 1, 1), deadline=None, cancel_tokens=(), response_accounts=()
    )
    with observation(io_policy(10)) as aggregate:
        assert source.read(aggregate, 65536, read) == (b"data", None)
    assert source.read(bare, 65536, read) == (b"data", None)

    assert asked == [11, 65536]
    assert source.accounts(aggregate) == ()
    assert aggregate.io_accounts[0].consumed == 4


def test_every_source_read_updates_its_accounts_under_their_locks() -> None:
    response = tuple(GuardedAccount(limit) for limit in (10, 3))
    stream = tuple(GuardedStreamAccount(limit) for limit in (10, 3))
    io = tuple(GuardedIoAccount(limit) for limit in (20, 9))
    for account in (*response, *stream, *io):
        account.armed = True
    state = ObservationState(
        policy=policy(1, 1, 1),
        deadline=None,
        cancel_tokens=(),
        response_accounts=response,
        stream_accounts=stream,
        io_accounts=io,
    )

    state.read_response(2, fill)
    _, overflow = state.read_stream(5, fill)

    assert [account.consumed for account in response] == [2, 2]
    assert [account.consumed for account in stream] == [4, 4]
    assert [account.consumed for account in io] == [6, 6]
    assert overflow is not None
    assert (overflow.reason, overflow.limit, overflow.measured) == (
        "total_stream",
        3,
        4,
    )


@pytest.mark.usefixtures("switch_often")
@SOURCES
def test_concurrent_source_reads_share_one_detection_byte_and_never_overspend(
    source: Source,
) -> None:
    threads, operations, limit, spare = 8, 1500, 1000, 100_000
    start = Barrier(threads)
    spent = [0] * threads
    detections: list[list[ObservationLimitError]] = [[] for _ in range(threads)]
    refusals: list[list[ObservationLimitError]] = [[] for _ in range(threads)]

    def compete(index: int, state: ObservationState) -> None:
        start.wait(timeout=3)
        for _ in range(operations):
            try:
                if index % 2:
                    spent[index] += state.write_stdin(1, accept_all)
                else:
                    chunk, overflow = source.read(state, 1, fill)
                    spent[index] += len(chunk)
                    if overflow is not None:
                        detections[index].append(overflow)
            except ObservationLimitError as error:
                refusals[index].append(error)

    scope = replace(source.policy(limit, io=spare), max_total_stdin_bytes=spare)
    with observation(scope), observation(scope) as state:
        workers = [
            Thread(target=copy_context().run, args=(compete, index, state))
            for index in range(threads)
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
            assert not worker.is_alive()

        # Readers alone outnumber the limit, so exactly one detection byte is taken.
        taken = sum(spent[index] for index in range(0, threads, 2))
        written = sum(spent[index] for index in range(1, threads, 2))
        refused = [error for group in refusals for error in group]
        assert (taken, written) == (limit + 1, threads // 2 * operations)
        assert sum(map(len, detections)) == 1
        assert len(refused) == threads // 2 * operations - taken
        assert {(error.reason, error.limit, error.measured) for error in refused} == {
            (source.reason, limit, limit + 1)
        }
        assert [a.consumed for a in source.accounts(state)] == [limit + 1] * 2
        assert [a.consumed for a in state.io_accounts] == [taken + written] * 2
        assert [a.consumed for a in state.stdin_accounts] == [written] * 2


def launch_policy(limit: int | None) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1,
        max_argv_bytes=65536,
        max_response_bytes=1024,
        max_total_launch_attempts=limit,
    )


def test_nested_launch_reservations_are_all_or_none() -> None:
    with observation(launch_policy(3)) as outer:
        with observation(launch_policy(1)) as inner:
            assert inner.policy.max_total_launch_attempts == 1
            check_scoped_launch(["cli"], {}, inner)
            with pytest.raises(ObservationLimitError) as refused:
                check_scoped_launch(["cli"], {}, inner)
            assert (
                refused.value.reason,
                refused.value.limit,
                refused.value.measured,
            ) == ("total_launch_attempts", 1, 2)
            assert [account.consumed for account in inner.launch_accounts] == [1, 1]
        with observation(launch_policy(None)) as inherited:
            assert inherited.launch_accounts == outer.launch_accounts
            assert inherited.policy.max_total_launch_attempts == 3
        with observation(launch_policy(5)) as fresh:
            assert fresh.policy.max_total_launch_attempts == 3
            check_scoped_launch(["cli"], {}, fresh)
            check_scoped_launch(["cli"], {}, fresh)
            with pytest.raises(ObservationLimitError):
                check_scoped_launch(["cli"], {}, fresh)
            assert [account.consumed for account in fresh.launch_accounts] == [3, 2]


def test_unbounded_launch_policy_has_no_account_or_postlaunch_binding() -> None:
    with observation(launch_policy(None)) as state:
        state.check_launch_attempts(10**9, reserve=True)
        assert state.launch_accounts == ()
        assert not state.binds_launches
    with observation(launch_policy(1)) as limited:
        assert not limited.binds_launches


def test_copied_contexts_reserve_exactly_the_shared_outer_capacity() -> None:
    workers_count, outer_limit, inner_limit = 8, 31, 11
    start = Barrier(workers_count)
    accepted = [0] * workers_count
    inner_consumed = [0] * workers_count
    failures: list[list[ObservationLimitError]] = [[] for _ in range(workers_count)]

    def compete(index: int) -> None:
        with observation(launch_policy(inner_limit)) as state:
            start.wait(timeout=3)
            for _ in range(20):
                try:
                    current = get_observation()
                    assert current is not None
                    assert current is state
                    check_scoped_launch(["cli"], {}, current)
                except ObservationLimitError as error:
                    failures[index].append(error)
                else:
                    accepted[index] += 1
            inner_consumed[index] = state.launch_accounts[-1].consumed

    with observation(launch_policy(outer_limit)) as outer:
        workers = [
            Thread(target=copy_context().run, args=(compete, index))
            for index in range(workers_count)
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=10)
            assert not worker.is_alive()
        assert outer.launch_accounts[0].consumed == outer_limit

    assert sum(accepted) == outer_limit
    assert inner_consumed == accepted
    assert all(count <= inner_limit for count in accepted)
    assert sum(map(len, failures)) == workers_count * 20 - outer_limit
    assert {error.reason for group in failures for error in group} == {
        "total_launch_attempts"
    }


@pytest.mark.parametrize("failure", ["cancelled", "deadline", "argv", "environment"])
def test_ordinary_preflight_failure_never_consumes_launch_capacity(
    failure: str,
) -> None:
    cancel = Event()
    cancel.set()
    with observation(launch_policy(1)) as state:
        checked = replace(
            state,
            cancel_tokens=(cancel,) if failure == "cancelled" else (),
            deadline=0 if failure == "deadline" else None,
        )
        expected = {
            "cancelled": ObservationCancelled,
            "deadline": ObservationTimeout,
            "argv": ObservationLimitError,
            "environment": ObservationLimitError,
        }[failure]
        with pytest.raises(expected):
            check_scoped_launch(
                ["x" * 65537] if failure == "argv" else ["cli"],
                {"PRIVATE": "value\0"} if failure == "environment" else {},
                checked,
            )
        assert state.launch_accounts[0].consumed == 0
        check_scoped_launch(["cli"], {}, state)
        assert state.launch_accounts[0].consumed == 1


@pytest.mark.parametrize("value", [0, -1, True, 1.0, "1"])
def test_child_limit_requires_a_positive_exact_integer(value: int) -> None:
    with pytest.raises(ValueError):
        InspectionPolicy(
            max_references=1,
            max_argv_bytes=100,
            max_response_bytes=100,
            max_concurrent_children=value,
        )


def test_child_reservations_check_nested_attempts_and_capacity_atomically() -> None:
    outer_policy = replace(launch_policy(3), max_concurrent_children=2)
    with observation(outer_policy) as outer:
        with observation(replace(outer_policy, max_concurrent_children=1)) as inner:
            first = check_scoped_launch(["cli"], {}, inner)
            with pytest.raises(ObservationLimitError) as refused:
                check_scoped_launch(["cli"], {}, inner)
            assert (
                refused.value.reason,
                refused.value.limit,
                refused.value.measured,
            ) == ("concurrent_children", 1, 2)
            assert [account.consumed for account in inner.launch_accounts] == [1, 1]
            assert [account.consumed for account in inner.child_accounts] == [1, 1]
        with observation(replace(outer_policy, max_concurrent_children=4)) as wider:
            assert wider.policy.max_concurrent_children == 2
            second = check_scoped_launch(["cli"], {}, wider)
            with pytest.raises(ObservationLimitError):
                check_scoped_launch(["cli"], {}, wider)
            assert [account.consumed for account in wider.launch_accounts] == [2, 1]
        first.release()
        first.release()
        assert outer.child_accounts[0].consumed == 1
        with observation(replace(launch_policy(1), max_concurrent_children=1)) as inner:
            third = check_scoped_launch(["cli"], {}, inner)
            second.release()
            with pytest.raises(ObservationLimitError) as refused:
                check_scoped_launch(["cli"], {}, inner)
            assert refused.value.reason == "total_launch_attempts"
            assert [account.consumed for account in inner.child_accounts] == [1, 1]
            third.release()
        assert outer.child_accounts[0].consumed == 0
        assert outer.launch_accounts[0].consumed == 3


def test_child_limit_rejects_integer_subclasses() -> None:
    class IntegerSubclass(int):
        pass

    with pytest.raises(ValueError):
        replace(policy(1, 100, 100), max_concurrent_children=IntegerSubclass(1))


def test_child_allowance_is_the_tightest_remaining_across_nested_and_copied_accounts() -> (
    None
):
    outer_policy = replace(launch_policy(None), max_concurrent_children=3)
    with observation(outer_policy) as outer:
        assert outer.child_allowance() == 3
        held = check_scoped_launch(["cli"], {}, outer)
        with observation(replace(outer_policy, max_concurrent_children=1)) as inner:
            assert inner.child_allowance() == 1
            inner_held = check_scoped_launch(["cli"], {}, inner)
            assert (inner.child_allowance(), outer.child_allowance()) == (0, 1)
            assert copy_context().run(inner.child_allowance) == 0
            inner_held.release()
            assert inner.child_allowance() == 1
        with observation(replace(outer_policy, max_concurrent_children=5)) as wider:
            assert wider.child_allowance() == 2
        held.release()
        assert outer.child_allowance() == 3


def test_child_allowance_is_unbounded_without_a_child_limit() -> None:
    with observation(launch_policy(1)) as state:
        assert state.child_allowance() is None
        check_scoped_launch(["cli"], {}, state)
        assert state.child_allowance() is None


def archive_stderr_policy(limit: int | None) -> InspectionPolicy:
    return replace(policy(1, 65536, 1024), max_total_archive_stderr_bytes=limit)


def test_nested_archive_diagnostics_intersect_and_retain_only_explicit_accounts() -> (
    None
):
    with observation(archive_stderr_policy(10)) as outer:
        assert outer.binds_launches
        with observation(archive_stderr_policy(25)) as wider:
            assert wider.policy.max_total_archive_stderr_bytes == 10
            assert [a.limit for a in wider.archive_stderr_accounts] == [10, 25]
        with observation(archive_stderr_policy(None)) as inherited:
            assert inherited.policy.max_total_archive_stderr_bytes == 10
            assert inherited.archive_stderr_accounts == outer.archive_stderr_accounts
        with observation(archive_stderr_policy(4)) as inner:
            assert inner.policy.max_total_archive_stderr_bytes == 4
            assert inner.read_archive_stderr(65536, fill)[0] == b"x" * 5
            assert [a.consumed for a in inner.archive_stderr_accounts] == [5, 5]
            with pytest.raises(ObservationLimitError) as failure:
                inner.read_archive_stderr(1, fill)
            assert (
                failure.value.reason,
                failure.value.limit,
                failure.value.measured,
            ) == ("total_archive_stderr", 4, 5)
            assert [a.consumed for a in inner.archive_stderr_accounts] == [5, 5]
    with observation(archive_stderr_policy(None)) as unset:
        assert unset.archive_stderr_accounts == () and not unset.binds_launches


def test_archive_diagnostic_reads_charge_actual_bytes_and_allow_exact_eof() -> None:
    def blocked(allowed: int) -> bytes:
        assert all(a.lock.locked() for a in state.archive_stderr_accounts)
        raise BlockingIOError

    with observation(archive_stderr_policy(4)) as state:
        with pytest.raises(BlockingIOError):
            state.read_archive_stderr(65536, blocked)
        assert state.archive_stderr_accounts[0].consumed == 0
        assert state.read_archive_stderr(65536, lambda size: b"xxxx") == (b"xxxx", None)
        asked: list[int] = []

        def eof(size: int) -> bytes:
            asked.append(size)
            return b""

        assert state.read_archive_stderr(65536, eof) == (b"", None)
        assert asked == [1]
        assert state.archive_stderr_accounts[0].consumed == 4
        assert not state.archive_stderr_accounts[0].lock.locked()


def test_copied_archive_diagnostic_accounts_share_one_detection_byte() -> None:
    start = Barrier(8)
    reads = [0] * 8
    overflows = [0] * 8

    def compete(index: int) -> None:
        state = get_observation()
        assert state is not None
        start.wait(timeout=3)
        for _ in range(100):
            try:
                chunk, overflow = state.read_archive_stderr(16, fill)
                reads[index] += len(chunk)
                overflows[index] += int(overflow is not None)
            except ObservationLimitError as failure:
                assert failure.reason == "total_archive_stderr"

    with (
        observation(archive_stderr_policy(100)),
        observation(archive_stderr_policy(100)) as state,
    ):
        workers = [
            Thread(target=copy_context().run, args=(compete, i)) for i in range(8)
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=3)
            assert not worker.is_alive()
        assert sum(reads) == 101 and sum(overflows) == 1
        assert [a.consumed for a in state.archive_stderr_accounts] == [101, 101]
