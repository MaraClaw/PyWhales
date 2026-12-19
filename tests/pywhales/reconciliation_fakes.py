"""A store that fails on demand, shared by the reconciliation recovery tests."""

from collections.abc import Callable
from time import monotonic
from typing import override

from pywhales.reconciliation import (
    JournalEntry,
    LeaseRequest,
    MemoryJournalStore,
    StoreUnavailable,
    Transition,
)


class FaultStore(MemoryJournalStore):
    def __init__(self, clock: Callable[[], float] = monotonic) -> None:
        super().__init__(clock)
        self.outage = False
        self.fail_write = False
        self.commit_then_fail = False
        self.fail_renew = False
        self.renew_then_fail = False

    @override
    def verify(self, expected: JournalEntry) -> None:
        if self.outage:
            raise StoreUnavailable()
        return super().verify(expected)

    @override
    def renew(self, expected: JournalEntry, request: LeaseRequest) -> JournalEntry:
        if self.fail_renew:
            raise StoreUnavailable()
        renewed = super().renew(expected, request)
        if self.renew_then_fail:
            raise StoreUnavailable()
        return renewed

    @override
    def compare_and_swap(
        self, expected: JournalEntry, change: Transition
    ) -> JournalEntry:
        if self.fail_write:
            raise StoreUnavailable()
        committed = super().compare_and_swap(expected, change)
        if self.commit_then_fail:
            raise StoreUnavailable()
        return committed
