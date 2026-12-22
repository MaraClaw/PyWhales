"""Deterministic delayed retry histories and independent import contracts."""

import hashlib
import json
import math
import os
import random
import socket
import subprocess
import sys
from collections.abc import Iterable
from itertools import product
from pathlib import Path
from typing import Final, Literal, assert_never, override
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from scripts.fleet_harness.experiment import Comparison, Experiment, decide
from scripts.fleet_harness.models import (
    QUEUE_RECORD_CEILING,
    Plan,
    QueueRetryExponential,
    RetryJitter,
    Step,
)
from scripts.fleet_harness.records import Receipt, RunReport, Schedule
from scripts.fleet_harness.runner import run
from scripts.fleet_harness.scheduler import Kind, Simulation
from scripts.fleet_harness.timeline import lineage
from tests.pywhales.test_fleet_harness import (
    at,
    manifest,
    overlap_manifest,
    overlap_plan,
    plan,
    receipts,
    schedule,
)
from tests.pywhales.transport_fakes import semantics

POLICY = {
    "queue_lease_seconds": 1.0,
    "max_queue_attempts": 4,
    "queue_retry_backoff_seconds": 1.0,
}


def test_backoff_ties_preserve_phase_arrival_and_submission_order() -> None:
    with (
        patch.object(subprocess, "Popen", side_effect=AssertionError("process")),
        patch.object(socket, "socket", side_effect=AssertionError("socket")),
        patch.object(socket, "getaddrinfo", side_effect=AssertionError("dns")),
    ):
        report = run(
            overlap_manifest(1, "operation_count", 4),
            overlap_plan(
                at(0.0, 2.0),
                at(0.0, 0.25) | POLICY,
                at(0.0, 0.25) | POLICY,
                at(2.0, 0.25),
            ),
        )
    assert receipts(report) == [
        (0.0, 0.0, 2.0, "succeeded"),
        (0.0, 2.25, 2.5, "succeeded"),
        (0.0, 2.5, 2.75, "succeeded"),
        (2.0, 2.0, 2.25, "succeeded"),
    ]
    rows = schedule(report).receipts
    assert rows[1].model_dump()["backoffs"] == (
        {"started_seconds": 1.0, "ended_seconds": 2.0},
    )
    assert rows[1].model_dump()["attempts"] == (
        {"enqueued_seconds": 0.0, "ended_seconds": 1.0},
        {"enqueued_seconds": 2.0, "ended_seconds": 2.25},
    )
    assert schedule(report).peaks.model_dump() == {
        "active": 1,
        "queued": 2,
        "per_action": (("inspect", 1),),
    }
    assert [s.seconds for s in report.samples if s.boundary == "queue_wait"] == [
        0.0,
        2.25,
        2.5,
        0.0,
    ]
    assert report.submitted == report.command_count == report.outcomes.succeeded == 4
    assert report.connections == 0 and report.qualification == "unqualified"
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_backoff_is_outside_capacity_and_does_not_block_later_arrivals() -> None:
    report = run(
        overlap_manifest(1, "operation_count", 3),
        overlap_plan(
            at(0.0, 1.5),
            at(0.0) | POLICY | {"queue_retry_backoff_seconds": 2.0},
            at(1.25, 0.5),
        ),
    )
    assert receipts(report) == [
        (0.0, 0.0, 1.5, "succeeded"),
        (0.0, 3.0, 4.0, "succeeded"),
        (1.25, 1.5, 2.0, "succeeded"),
    ]
    assert schedule(report).peaks.queued == schedule(report).peaks.active == 1


@pytest.mark.parametrize(
    ("delay", "attempts", "timeout", "end", "spans", "backoffs"),
    [
        (0.5, 2, 10.0, 2.5, [(0.1, 1.1), (1.6, 2.6)], [(1.1, 1.6)]),
        (2.0, 5, 3.0, 3.0, [(0.1, 1.1)], [(1.1, 3.1)]),
        (8.0, 5, 3.0, 3.0, [(0.1, 1.1)], [(1.1, 3.1)]),
        (0.5, 5, 2.0, 2.0, [(0.1, 1.1), (1.6, 2.1)], [(1.1, 1.6)]),
    ],
)
def test_backoff_deadlines_and_final_attempt_exhaustion(
    delay: float,
    attempts: int,
    timeout: float,
    end: float,
    spans: list[tuple[float, float]],
    backoffs: list[tuple[float, float]],
) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 3, error_fraction=1.0),
        overlap_plan(
            at(0.0, 0.1),
            at(0.1, 9.0),
            at(0.1)
            | POLICY
            | {"max_queue_attempts": attempts, "queue_retry_backoff_seconds": delay},
            timeout=timeout,
        ),
    )
    row = schedule(report).receipts[2]
    assert row.admitted_seconds is None and row.outcome == "timed_out"
    assert row.terminal_seconds == end + 0.1
    assert row.attempts is not None and row.backoffs is not None
    assert [(s.enqueued_seconds, s.ended_seconds) for s in row.attempts] == spans
    assert [(s.started_seconds, s.ended_seconds) for s in row.backoffs] == backoffs
    assert report.submitted == 3 and report.command_count == 2


def test_backoff_load_deadline_does_not_reset_at_retry() -> None:
    report = run(
        overlap_manifest(1),
        overlap_plan(
            at(18.0, 2.0),
            at(18.0) | POLICY | {"queue_retry_backoff_seconds": 3.0},
        ),
    )
    row = schedule(report).receipts[1]
    assert row.admitted_seconds is None and row.terminal_seconds == 20.0
    assert row.model_dump()["backoffs"] == (
        {"started_seconds": 19.0, "ended_seconds": 20.0},
    )


def test_pending_deadline_expires_before_same_time_original_arrival() -> None:
    report = run(
        overlap_manifest(1, "operation_count", 3, error_fraction=0.5),
        overlap_plan(
            at(0.0, 2.0),
            at(0.0) | POLICY | {"queue_retry_backoff_seconds": 8.0},
            at(3.0),
            timeout=3.0,
        ),
    )
    assert report.submitted == 2 and report.command_count == 1
    assert receipts(report) == [
        (0.0, 0.0, 2.0, "succeeded"),
        (0.0, None, 3.0, "timed_out"),
    ]
    assert report.reasons == ("failure_limit",)


@pytest.mark.parametrize(
    ("outcome", "end", "deadline", "valid"),
    [
        ("timed_out", 1.5, 1.5, True),
        ("timed_out", 2.0, 2.0, True),
        ("timed_out", 1.5, 3.0, False),
        ("timed_out", 2.0, 3.0, False),
        ("cancelled", 1.0, 3.0, True),
        ("cancelled", 1.5, 3.0, True),
        ("cancelled", 2.5, 3.0, False),
        ("cancelled", 2.0, 1.5, False),
        ("failed", 1.5, 3.0, False),
    ],
)
def test_independent_pending_terminal_intervals(
    outcome: str, end: float, deadline: float, valid: bool
) -> None:
    row = Receipt.model_validate_json(
        json.dumps(
            {
                "submission": 1,
                "action": "inspect",
                "arrival_seconds": 0.0,
                "admitted_seconds": None,
                "terminal_seconds": end,
                "outcome": outcome,
                "attempts": [{"enqueued_seconds": 0.0, "ended_seconds": 1.0}],
                "backoffs": [{"started_seconds": 1.0, "ended_seconds": end}],
            }
        )
    )
    step = Step.model_validate_json(json.dumps(at(0.0) | POLICY))
    assert lineage(row, step, deadline) is valid


@pytest.mark.parametrize("stop", [1.0, 2.0, 4.0])
def test_stop_cancels_pending_backoff_immediately_then_drains_owned_work(
    stop: float,
) -> None:
    report = run(
        overlap_manifest(2, "operation_count", 5),
        overlap_plan(
            at(0.0, stop, outcome="failed"),
            at(0.0, 5.0, "create"),
            at(0.0) | POLICY | {"queue_retry_backoff_seconds": 3.0},
            at(0.0) | POLICY,
            at(6.0),
        ),
    )
    assert report.status == "stopped" and report.reasons == ("failure_limit",)
    assert report.submitted == 4 and report.command_count == 2
    row = schedule(report).receipts[2]
    assert row.outcome == "cancelled" and row.terminal_seconds == stop
    assert row.backoffs is not None
    assert [(s.started_seconds, s.ended_seconds) for s in row.backoffs] == (
        [] if stop == 1.0 else [(1.0, stop)]
    )
    assert report.load_elapsed_seconds == 5.0
    assert report.cleanup.attempted == report.cleanup.removed == report.ledger
    assert len(report.ledger) == 1 and not report.cleanup.residual
    assert RunReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize("outcome", ["succeeded", "failed", "unknown"])
def test_launched_work_with_backoff_never_retries(outcome: str) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 1),
        overlap_plan(at(0.0, 3.0, outcome=outcome) | POLICY),
    )
    row = schedule(report).receipts[0]
    assert row.backoffs == () and row.outcome == outcome
    assert row.model_dump()["attempts"] == (
        {"enqueued_seconds": 0.0, "ended_seconds": 0.0},
    )
    assert report.command_count == 1


def test_import_rejects_pending_backoff_surviving_another_cancellation() -> None:
    report = run(
        overlap_manifest(2, "operation_count", 4),
        overlap_plan(
            at(0.0, 2.0, outcome="failed"),
            at(0.0, 5.0),
            at(0.0) | POLICY | {"queue_retry_backoff_seconds": 8.0},
            at(0.0) | POLICY | {"queue_retry_backoff_seconds": 8.0},
            timeout=3.0,
        ),
    )
    assert receipts(report) == [
        (0.0, 0.0, 2.0, "failed"),
        (0.0, 0.0, 3.0, "timed_out"),
        (0.0, None, 2.0, "cancelled"),
        (0.0, None, 2.0, "cancelled"),
    ]
    assert RunReport.model_validate_json(report.model_dump_json()) == report
    raw = json.loads(report.model_dump_json())
    row = raw["schedule"]["receipts"][2]
    row.update(outcome="timed_out", terminal_seconds=3.0)
    row["backoffs"][-1]["ended_seconds"] = 3.0
    sample = next(s for s in raw["samples"] if s["submission"] == 3)
    sample.update(outcome="timed_out", seconds=3.0, ended_at_seconds=3.0)
    raw["outcomes"]["cancelled"] -= 1
    raw["outcomes"]["timed_out"] += 1

    with pytest.raises(ValidationError) as caught:
        RunReport.model_validate_json(json.dumps(raw))
    assert "schedule_times" in {error["type"] for error in caught.value.errors()}


@pytest.mark.parametrize(
    "value", [0, -1, True, "1", float("nan"), float("inf"), -float("inf")]
)
def test_backoff_requires_positive_finite_number(value: object) -> None:
    with pytest.raises(ValidationError):
        overlap_plan(at(0.0) | POLICY | {"queue_retry_backoff_seconds": value})


@pytest.mark.parametrize(
    "fields",
    [
        {"queue_retry_backoff_seconds": 1.0},
        {"queue_retry_backoff_seconds": 1.0, "queue_lease_seconds": 1.0},
        {
            "queue_retry_backoff_seconds": 1.0,
            "queue_lease_seconds": 1.0,
            "max_queue_attempts": 1,
        },
    ],
)
def test_backoff_requires_scheduled_lease_and_multiple_attempts(
    fields: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        overlap_plan(at(0.0) | fields)
    raw = json.loads(plan().model_dump_json())
    raw["steps"][0].update(POLICY)
    with pytest.raises(ValidationError):
        Plan.model_validate_json(json.dumps(raw))


def test_independently_authored_history_validates_without_scheduler_replay() -> None:
    history = Schedule.model_validate_json(
        json.dumps(
            {
                "version": 2,
                "peaks": {"active": 1, "queued": 1, "per_action": [["inspect", 1]]},
                "receipts": [
                    {
                        "submission": 1,
                        "action": "inspect",
                        "arrival_seconds": 0.0,
                        "admitted_seconds": 0.0,
                        "terminal_seconds": 2.0,
                        "outcome": "succeeded",
                    },
                    {
                        "submission": 2,
                        "action": "inspect",
                        "arrival_seconds": 0.0,
                        "admitted_seconds": 2.5,
                        "terminal_seconds": 3.0,
                        "outcome": "succeeded",
                        "attempts": [
                            {"enqueued_seconds": 0.0, "ended_seconds": 1.0},
                            {"enqueued_seconds": 2.0, "ended_seconds": 2.5},
                        ],
                        "backoffs": [{"started_seconds": 1.0, "ended_seconds": 2.0}],
                    },
                    {
                        "submission": 3,
                        "action": "inspect",
                        "arrival_seconds": 2.0,
                        "admitted_seconds": 2.0,
                        "terminal_seconds": 2.5,
                        "outcome": "succeeded",
                    },
                ],
            }
        )
    )
    step = Step.model_validate_json(json.dumps(at(0.0, 0.5) | POLICY))
    with patch(
        "scripts.fleet_harness.scheduler.Simulation.run",
        side_effect=AssertionError("replay"),
    ):
        assert lineage(history.receipts[1], step, 10.0)
        assert not lineage(history.receipts[1], step, 2.0)
        assert not lineage(
            history.receipts[1],
            step.model_copy(update={"queue_retry_backoff_seconds": 0.5}),
            10.0,
        )
    malformed = json.loads(history.model_dump_json())
    malformed["receipts"][1]["admitted_seconds"] = 1.5
    with pytest.raises(ValidationError):
        Schedule.model_validate_json(json.dumps(malformed))


@pytest.mark.parametrize(
    "defect",
    [
        "missing",
        "gap",
        "overlap",
        "delay",
        "deadline",
        "exhausted",
        "version",
        "downgrade",
        "upgrade",
        "peaks",
        "queue_sample",
        "terminal",
    ],
)
def test_backoff_report_rejects_tampered_imports(
    defect: Literal[
        "missing",
        "gap",
        "overlap",
        "delay",
        "deadline",
        "exhausted",
        "version",
        "downgrade",
        "upgrade",
        "peaks",
        "queue_sample",
        "terminal",
    ],
) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 2),
        overlap_plan(at(0.0, 2.5), at(0.0, 0.5) | POLICY),
    )
    raw = json.loads(report.model_dump_json())
    row = raw["schedule"]["receipts"][1]
    match defect:
        case "missing":
            del row["backoffs"]
        case "gap":
            row["backoffs"][0]["started_seconds"] = 1.1
        case "overlap":
            row["backoffs"][0]["ended_seconds"] = 2.1
        case "delay":
            raw["steps"][1]["queue_retry_backoff_seconds"] = 0.5
        case "deadline":
            raw["operation_timeout_seconds"] = 2.0
        case "exhausted":
            raw["steps"][1]["max_queue_attempts"] = 1
        case "version":
            raw["schedule"]["version"] = 3
        case "downgrade":
            del raw["schedule"]["version"]
        case "upgrade":
            del raw["steps"][1]["queue_retry_backoff_seconds"]
            del row["backoffs"]
        case "peaks":
            raw["schedule"]["peaks"]["queued"] = 2
        case "queue_sample":
            next(
                s
                for s in raw["samples"]
                if s["submission"] == 2 and s["boundary"] == "queue_wait"
            )["seconds"] = 0.5
        case "terminal":
            row["backoffs"].append({"started_seconds": 2.5, "ended_seconds": 3.0})
        case unreachable:
            assert_never(unreachable)
    with pytest.raises(ValidationError):
        RunReport.model_validate_json(json.dumps(raw))


def test_backoff_digest_binds_comparison_without_changing_binding() -> None:
    declaration = overlap_manifest(1, "operation_count", 1)
    reports = [
        run(
            declaration,
            overlap_plan(at(0.0) | POLICY | {"queue_retry_backoff_seconds": delay}),
        )
        for delay in (0.5, 1.0)
    ]
    operations = [
        {
            "scenario": "load",
            "endpoint": "example-local",
            "action": "inspect",
            "asset": None,
            "fault": None,
            "arrival_seconds": 0.0,
            **POLICY,
        }
    ]
    assert (
        reports[1].operation_digest
        == "sha256:"
        + hashlib.sha256(json.dumps(operations, sort_keys=True).encode()).hexdigest()
    )
    assert reports[0].operation_digest != reports[1].operation_digest
    assert reports[0].binding == reports[1].binding
    assert reports[1].binding is not None and reports[1].binding.version == 1
    assert schedule(reports[1]).model_dump()["version"] == 2
    decision = decide(
        Experiment(
            comparison=Comparison(
                cli=reports[0],
                candidate=reports[1],
                cli_contract=semantics(),
                candidate_contract=semantics(),
            )
        )
    )
    assert "scope.operation_digest" in decision.mismatches
    assert (
        decision.decision == "no_go"
        and decision.connections == decision.candidate_launches == 0
    )


def exponential(initial: float, cap: float, attempts: int = 4) -> dict[str, object]:
    """Return a one-second lease that retries with capped doubling delays."""
    return {
        "queue_lease_seconds": 1.0,
        "max_queue_attempts": attempts,
        "queue_retry_exponential": {"initial_seconds": initial, "max_seconds": cap},
    }


def jittered(
    initial: float,
    cap: float,
    attempts: int = 4,
    seed: int = 7,
    fraction: float = 0.5,
) -> dict[str, object]:
    """Return `exponential` with seeded downward jitter on the capped delay."""
    return {
        "queue_lease_seconds": 1.0,
        "max_queue_attempts": attempts,
        "queue_retry_exponential": {
            "initial_seconds": initial,
            "max_seconds": cap,
            "jitter": {"seed": seed, "fraction": fraction},
        },
    }


def jitter_unit(seed: int, submission: int, attempt: int) -> float:
    """Recompute the documented unit: top 53 bits of SHA-256 over three big-endian u64."""
    digest = hashlib.sha256(
        b"".join(n.to_bytes(8, "big") for n in (seed, submission, attempt))
    ).digest()
    return (int.from_bytes(digest[:8], "big") >> 11) / 2**53


def spans(items: Iterable[tuple[float, float]]) -> list[object]:
    """Compare fake-clock interval pairs within float noise."""
    return [pytest.approx(item) for item in items]


def test_exponential_delays_double_then_cap_and_retry_ties_after_phase_end() -> None:
    with (
        patch.object(subprocess, "Popen", side_effect=AssertionError("process")),
        patch.object(socket, "socket", side_effect=AssertionError("socket")),
        patch.object(socket, "getaddrinfo", side_effect=AssertionError("dns")),
    ):
        report = run(
            overlap_manifest(1, "operation_count", 2),
            overlap_plan(at(0.0, 6.0), at(0.0, 0.5) | exponential(0.5, 1.5)),
        )
    row = schedule(report).receipts[1]
    assert receipts(report) == [
        (0.0, 0.0, 6.0, "succeeded"),
        (0.0, 6.0, 6.5, "succeeded"),
    ]
    assert row.attempts is not None and row.backoffs is not None
    assert [(a.enqueued_seconds, a.ended_seconds) for a in row.attempts] == [
        (0.0, 1.0),
        (1.5, 2.5),
        (3.5, 4.5),
        (6.0, 6.0),
    ]
    assert [(b.started_seconds, b.ended_seconds) for b in row.backoffs] == [
        (1.0, 1.5),
        (2.5, 3.5),
        (4.5, 6.0),
    ]
    assert schedule(report).model_dump()["version"] == 3
    assert schedule(report).peaks.model_dump() == {
        "active": 1,
        "queued": 1,
        "per_action": (("inspect", 1),),
    }
    assert [s.seconds for s in report.samples if s.boundary == "queue_wait"] == [
        0.0,
        6.0,
    ]
    assert report.connections == 0 and report.qualification == "unqualified"
    assert RunReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize(
    ("policy", "attempts", "timeout", "end", "queued", "waits"),
    [
        (
            (0.25, 0.5),
            4,
            10.0,
            5.35,
            [(0.1, 1.1), (1.35, 2.35), (2.85, 3.85), (4.35, 5.35)],
            [(1.1, 1.35), (2.35, 2.85), (3.85, 4.35)],
        ),
        ((2.0, 8.0), 5, 3.0, 3.1, [(0.1, 1.1)], [(1.1, 3.1)]),
        ((1.5, 8.0), 5, 3.0, 3.1, [(0.1, 1.1), (2.6, 3.1)], [(1.1, 2.6)]),
        ((8.0, 8.0), 5, 3.0, 3.1, [(0.1, 1.1)], [(1.1, 3.1)]),
        ((1e308, 1.7e308), 5, 3.0, 3.1, [(0.1, 1.1)], [(1.1, 3.1)]),
        ((1.7e308, 1.7e308), 5, 3.0, 3.1, [(0.1, 1.1)], [(1.1, 3.1)]),
    ],
)
def test_exponential_terminates_without_another_attempt_at_cap_deadline_or_exhaustion(
    policy: tuple[float, float],
    attempts: int,
    timeout: float,
    end: float,
    queued: list[tuple[float, float]],
    waits: list[tuple[float, float]],
) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 3, error_fraction=1.0),
        overlap_plan(
            at(0.0, 0.1),
            at(0.1, 9.0),
            at(0.1) | exponential(*policy, attempts=attempts),
            timeout=timeout,
        ),
    )
    row = schedule(report).receipts[2]
    assert row.admitted_seconds is None and row.outcome == "timed_out"
    assert row.terminal_seconds == pytest.approx(end)
    assert row.attempts is not None and row.backoffs is not None
    assert [(a.enqueued_seconds, a.ended_seconds) for a in row.attempts] == spans(
        queued
    )
    assert [(b.started_seconds, b.ended_seconds) for b in row.backoffs] == spans(waits)
    assert report.submitted == 3 and report.command_count == 2
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_exponential_delay_never_overflows_and_follows_the_closed_form() -> None:
    huge = QueueRetryExponential(initial_seconds=1e308, max_seconds=1.7e308)
    assert [huge.delay(n) for n in (1, 2, 3, 10**12)] == [1e308] + [1.7e308] * 3
    tiny = QueueRetryExponential(initial_seconds=5e-324, max_seconds=1.7e308)
    assert tiny.delay(1) == 5e-324 and tiny.delay(2) == 1e-323
    assert tiny.delay(10**12) == 1.7e308
    subnormal = QueueRetryExponential(initial_seconds=1e-323, max_seconds=2.5e-323)
    assert [subnormal.delay(n) for n in (1, 2, 3)] == [1e-323, 2e-323, 2.5e-323]
    plain = QueueRetryExponential(initial_seconds=0.375, max_seconds=100.0)
    assert [plain.delay(n) for n in range(1, 12)] == [
        min(100.0, 0.375 * 2 ** (n - 1)) for n in range(1, 12)
    ]


@pytest.mark.parametrize("opt_in", [True, False])
@pytest.mark.parametrize(
    ("policies", "version"),
    [
        ([], None),
        ([POLICY], 2),
        ([exponential(0.5, 1.0)], 3),
        ([POLICY, exponential(0.5, 1.0)], 3),
        ([jittered(0.5, 1.0)], 4),
        ([POLICY, exponential(0.5, 1.0), jittered(0.5, 1.0)], 4),
    ],
)
def test_schedule_version_follows_the_policies_of_the_plan(
    policies: list[dict[str, object]], version: int | None, opt_in: bool
) -> None:
    recipe = overlap_plan(at(0.0, 1.0), *(at(0.0) | item for item in policies))
    report = run(
        overlap_manifest(1, "operation_count", len(recipe.steps)),
        recipe.model_copy(update={"opt_in": opt_in}),
    )
    assert schedule(report).model_dump().get("version") == version
    assert report.status == ("completed" if opt_in else "rejected")
    if not opt_in:
        assert schedule(report).receipts == ()
        assert report.provider_calls == report.command_count == report.submitted == 0
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_exponential_and_fixed_steps_mix_in_one_plan_with_independent_delays() -> None:
    report = run(
        overlap_manifest(1, "operation_count", 3, error_fraction=1.0),
        overlap_plan(
            at(0.0, 9.0),
            at(0.0) | exponential(0.5, 4.0, attempts=3),
            at(0.0) | POLICY | {"max_queue_attempts": 3},
            timeout=20.0,
        ),
    )
    exp_row, fixed_row = schedule(report).receipts[1:]
    assert exp_row.backoffs is not None and fixed_row.backoffs is not None
    assert [
        round(b.ended_seconds - b.started_seconds, 6) for b in exp_row.backoffs
    ] == [
        0.5,
        1.0,
    ]
    assert [
        round(b.ended_seconds - b.started_seconds, 6) for b in fixed_row.backoffs
    ] == [
        1.0,
        1.0,
    ]
    assert schedule(report).model_dump()["version"] == 3


@pytest.mark.parametrize("stop", [1.0, 2.0, 4.0])
def test_stop_cancels_pending_exponential_retry_then_drains_owned_work(
    stop: float,
) -> None:
    report = run(
        overlap_manifest(2, "operation_count", 5),
        overlap_plan(
            at(0.0, stop, outcome="failed"),
            at(0.0, 5.0, "create"),
            at(0.0) | exponential(3.0, 3.0, attempts=2),
            at(0.0) | POLICY,
            at(6.0),
        ),
    )
    assert report.status == "stopped" and report.reasons == ("failure_limit",)
    assert report.submitted == 4 and report.command_count == 2
    row = schedule(report).receipts[2]
    assert row.outcome == "cancelled" and row.terminal_seconds == stop
    assert row.backoffs is not None
    assert [(b.started_seconds, b.ended_seconds) for b in row.backoffs] == (
        [] if stop == 1.0 else [(1.0, stop)]
    )
    assert report.load_elapsed_seconds == 5.0
    assert report.cleanup.attempted == report.cleanup.removed == report.ledger
    assert len(report.ledger) == 1 and not report.cleanup.residual
    assert RunReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize("outcome", ["succeeded", "failed", "unknown"])
def test_launched_work_with_exponential_policy_never_retries(outcome: str) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 1),
        overlap_plan(at(0.0, 3.0, outcome=outcome) | exponential(0.5, 2.0)),
    )
    row = schedule(report).receipts[0]
    assert row.backoffs == () and row.outcome == outcome
    assert len(row.attempts or ()) == 1 and report.command_count == 1


@pytest.mark.parametrize(
    "value", [0, -1, True, "1", float("nan"), float("inf"), -float("inf")]
)
@pytest.mark.parametrize("field", ["initial_seconds", "max_seconds"])
def test_exponential_requires_positive_finite_numbers(
    field: str, value: object
) -> None:
    policy = {"initial_seconds": 1.0, "max_seconds": 4.0} | {field: value}
    with pytest.raises(ValidationError):
        overlap_plan(
            at(0.0) | exponential(1.0, 4.0) | {"queue_retry_exponential": policy}
        )


@pytest.mark.parametrize(
    "policy",
    [
        {"initial_seconds": 2.0, "max_seconds": 1.0},
        {"initial_seconds": 1.0},
        {"max_seconds": 1.0},
        {"initial_seconds": 1.0, "max_seconds": 2.0, "factor": 2.0},
    ],
)
def test_exponential_rejects_inverted_cap_missing_and_unknown_fields(
    policy: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        overlap_plan(
            at(0.0) | exponential(1.0, 4.0) | {"queue_retry_exponential": policy}
        )


@pytest.mark.parametrize(
    "fields",
    [
        {"queue_retry_backoff_seconds": 1.0},
        {"queue_lease_seconds": None},
        {"max_queue_attempts": 1},
    ],
)
def test_exponential_is_exclusive_and_requires_scheduled_lease_and_retries(
    fields: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        overlap_plan(at(0.0) | exponential(1.0, 4.0) | fields)
    raw = json.loads(plan().model_dump_json())
    raw["steps"][0].update(exponential(1.0, 4.0))
    with pytest.raises(ValidationError):
        Plan.model_validate_json(json.dumps(raw))


def test_exponential_policy_is_normalized_and_omitted_when_unset() -> None:
    declared = overlap_plan(at(0.0) | exponential(1, 4)).steps[0]
    assert declared.model_dump()["queue_retry_exponential"] == {
        "initial_seconds": 1.0,
        "max_seconds": 4.0,
    }
    assert "queue_retry_exponential" not in overlap_plan(at(0.0)).steps[0].model_dump()


def test_independently_authored_capped_history_validates_without_scheduler_replay() -> (
    None
):
    history = Schedule.model_validate_json(
        json.dumps(
            {
                "version": 3,
                "peaks": {"active": 1, "queued": 1, "per_action": [["inspect", 1]]},
                "receipts": [
                    {
                        "submission": 1,
                        "action": "inspect",
                        "arrival_seconds": 0.0,
                        "admitted_seconds": 0.0,
                        "terminal_seconds": 6.0,
                        "outcome": "succeeded",
                    },
                    {
                        "submission": 2,
                        "action": "inspect",
                        "arrival_seconds": 0.0,
                        "admitted_seconds": 6.0,
                        "terminal_seconds": 6.5,
                        "outcome": "succeeded",
                        "attempts": [
                            {"enqueued_seconds": 0.0, "ended_seconds": 1.0},
                            {"enqueued_seconds": 1.5, "ended_seconds": 2.5},
                            {"enqueued_seconds": 3.5, "ended_seconds": 4.5},
                            {"enqueued_seconds": 6.0, "ended_seconds": 6.0},
                        ],
                        "backoffs": [
                            {"started_seconds": 1.0, "ended_seconds": 1.5},
                            {"started_seconds": 2.5, "ended_seconds": 3.5},
                            {"started_seconds": 4.5, "ended_seconds": 6.0},
                        ],
                    },
                ],
            }
        )
    )
    step = Step.model_validate_json(json.dumps(at(0.0, 0.5) | exponential(0.5, 1.5)))
    row = history.receipts[1]
    with patch(
        "scripts.fleet_harness.scheduler.Simulation.run",
        side_effect=AssertionError("replay"),
    ):
        assert lineage(row, step, 10.0)
        for update in (
            {"queue_retry_exponential": {"initial_seconds": 0.5, "max_seconds": 1.0}},
            {"queue_retry_exponential": {"initial_seconds": 0.25, "max_seconds": 1.5}},
            {"queue_retry_exponential": {"initial_seconds": 1.0, "max_seconds": 1.5}},
            {"queue_retry_exponential": None, "queue_retry_backoff_seconds": 1.5},
            {"queue_retry_exponential": None},
        ):
            other = Step.model_validate_json(
                json.dumps({**json.loads(step.model_dump_json()), **update})
            )
            assert not lineage(row, other, 10.0)
        assert not lineage(row, step, 6.0)
    assert history.version == 3
    assert (
        Schedule.model_validate_json(
            history.model_dump_json().replace('"version":3', '"version":4')
        ).version
        == 4
    )
    with pytest.raises(ValidationError):
        Schedule.model_validate_json(
            history.model_dump_json().replace('"version":3', '"version":5')
        )


@pytest.mark.parametrize(
    "defect",
    [
        "cap",
        "initial",
        "delay",
        "deadline",
        "exhausted",
        "version_two",
        "version_one",
        "version_four",
        "policy_removed",
        "fixed_swapped",
        "both_policies",
        "missing",
        "extra",
        "peaks",
        "queue_sample",
    ],
)
def test_exponential_report_rejects_tampered_imports(defect: str) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 2),
        overlap_plan(at(0.0, 2.5), at(0.0, 0.5) | exponential(0.25, 0.5, attempts=3)),
    )
    assert schedule(report).receipts[1].admitted_seconds == pytest.approx(2.75)
    assert RunReport.model_validate_json(report.model_dump_json()) == report
    raw = json.loads(report.model_dump_json())
    row = raw["schedule"]["receipts"][1]
    policy = raw["steps"][1]["queue_retry_exponential"]
    match defect:
        case "cap":
            policy["max_seconds"] = 0.25
        case "initial":
            policy["initial_seconds"] = 0.5
        case "delay":
            row["backoffs"][1]["ended_seconds"] = 2.7
            row["attempts"][2]["enqueued_seconds"] = 2.7
        case "deadline":
            raw["operation_timeout_seconds"] = 2.0
        case "exhausted":
            raw["steps"][1]["max_queue_attempts"] = 2
        case "version_two":
            raw["schedule"]["version"] = 2
        case "version_one":
            del raw["schedule"]["version"]
        case "version_four":
            raw["schedule"]["version"] = 4
        case "policy_removed":
            del raw["steps"][1]["queue_retry_exponential"]
        case "fixed_swapped":
            del raw["steps"][1]["queue_retry_exponential"]
            raw["steps"][1]["queue_retry_backoff_seconds"] = 0.25
        case "both_policies":
            raw["steps"][1]["queue_retry_backoff_seconds"] = 0.25
        case "missing":
            del row["backoffs"]
        case "extra":
            row["backoffs"].append({"started_seconds": 2.75, "ended_seconds": 3.0})
        case "peaks":
            raw["schedule"]["peaks"]["queued"] = 2
        case "queue_sample":
            next(
                s
                for s in raw["samples"]
                if s["submission"] == 2 and s["boundary"] == "queue_wait"
            )["seconds"] = 0.5
        case _:
            raise AssertionError(defect)
    with pytest.raises(ValidationError):
        RunReport.model_validate_json(json.dumps(raw))


def test_exponential_pending_terminal_cannot_outlive_another_cancellation() -> None:
    report = run(
        overlap_manifest(2, "operation_count", 4),
        overlap_plan(
            at(0.0, 2.0, outcome="failed"),
            at(0.0, 5.0),
            at(0.0) | exponential(8.0, 8.0, attempts=2),
            at(0.0) | exponential(8.0, 8.0, attempts=2),
            timeout=3.0,
        ),
    )
    assert receipts(report)[2:] == [(0.0, None, 2.0, "cancelled")] * 2
    raw = json.loads(report.model_dump_json())
    row = raw["schedule"]["receipts"][2]
    row.update(outcome="timed_out", terminal_seconds=3.0)
    row["backoffs"][-1]["ended_seconds"] = 3.0
    sample = next(s for s in raw["samples"] if s["submission"] == 3)
    sample.update(outcome="timed_out", seconds=3.0, ended_at_seconds=3.0)
    raw["outcomes"]["cancelled"] -= 1
    raw["outcomes"]["timed_out"] += 1
    with pytest.raises(ValidationError) as caught:
        RunReport.model_validate_json(json.dumps(raw))
    assert "schedule_times" in {error["type"] for error in caught.value.errors()}


def legacy_digest(steps: Plan) -> str:
    """Hash the pre-exponential operation keys independently of the runner."""
    keys = (
        "scenario",
        "endpoint",
        "action",
        "asset",
        "fault",
        "arrival_seconds",
        "queue_lease_seconds",
        "max_queue_attempts",
        "queue_retry_backoff_seconds",
    )
    kept = set(keys) - (set() if steps.scheduled else {"arrival_seconds"})
    dumped = [step.model_dump(include=kept) for step in steps.steps]
    return (
        "sha256:"
        + hashlib.sha256(json.dumps(dumped, sort_keys=True).encode()).hexdigest()
    )


def test_exponential_digest_is_distinct_and_legacy_digests_are_unchanged() -> None:
    declaration = overlap_manifest(1, "operation_count", 1)
    legacy = (
        overlap_plan(at(0.0)),
        overlap_plan(at(0.0) | POLICY),
        overlap_plan(at(0.0) | POLICY | {"queue_retry_backoff_seconds": 2.0}),
    )
    for recipe in legacy:
        assert run(declaration, recipe).operation_digest == legacy_digest(recipe)
    sequential = plan()
    assert run(manifest(), sequential).operation_digest == legacy_digest(sequential)

    reports = [
        run(declaration, overlap_plan(at(0.0) | exponential(*policy)))
        for policy in ((0.5, 2.0), (0.5, 4.0), (1.0, 4.0))
    ]
    fixed = run(declaration, overlap_plan(at(0.0) | POLICY))
    operations = [
        {
            "scenario": "load",
            "endpoint": "example-local",
            "action": "inspect",
            "asset": None,
            "fault": None,
            "arrival_seconds": 0.0,
            **exponential(0.5, 2.0),
        }
    ]
    assert reports[0].operation_digest == (
        "sha256:"
        + hashlib.sha256(json.dumps(operations, sort_keys=True).encode()).hexdigest()
    )
    digests = {report.operation_digest for report in (*reports, fixed)}
    assert len(digests) == 4
    assert len({report.binding for report in (*reports, fixed)}) == 1
    decision = decide(
        Experiment(
            comparison=Comparison(
                cli=reports[0],
                candidate=reports[1],
                cli_contract=semantics(),
                candidate_contract=semantics(),
            )
        )
    )
    assert "scope.operation_digest" in decision.mismatches
    assert (
        decision.decision == "no_go"
        and decision.connections == decision.candidate_launches == 0
    )


ROOT: Final = Path(__file__).resolve().parents[2]


def capped_delay(initial: float, cap: float, attempt: int) -> float:
    """Return the closed-form capped doubling delay for ordinary magnitudes."""
    return min(cap, initial * 2.0 ** (attempt - 1))


def seeded(seed: int = 7, fraction: float = 0.5) -> QueueRetryExponential:
    return QueueRetryExponential(
        initial_seconds=0.5,
        max_seconds=4.0,
        jitter=RetryJitter(seed=seed, fraction=fraction),
    )


def test_jitter_delay_is_sha256_scaled_downward_after_the_cap() -> None:
    policy = seeded()
    assert jitter_unit(7, 2, 3) == 0.3411779377232852
    assert policy.delay(3, 2) == pytest.approx(1.6588220622767147)
    for submission, attempt in product(range(1, 9), range(1, 12)):
        capped = capped_delay(0.5, 4.0, attempt)
        expected = capped * (1 - 0.5 * jitter_unit(7, submission, attempt))
        delay = policy.delay(attempt, submission)
        assert delay == expected
        assert capped * 0.5 < delay <= capped


def test_jitter_is_applied_after_the_cap_so_saturated_attempts_stay_spread() -> None:
    policy = QueueRetryExponential(
        initial_seconds=2.0,
        max_seconds=2.0,
        jitter=RetryJitter(seed=3, fraction=0.9),
    )
    delays = [policy.delay(attempt, 1) for attempt in range(1, 60)]
    assert all(0.2 < delay <= 2.0 for delay in delays)
    assert len(set(delays)) == len(delays)
    huge = QueueRetryExponential(
        initial_seconds=1e308,
        max_seconds=1.7e308,
        jitter=RetryJitter(seed=1, fraction=0.5),
    )
    assert 0 < huge.delay(10**12, 1) <= 1.7e308


def test_subnormal_jitter_falls_back_to_the_capped_delay() -> None:
    tiny = 5e-324
    policy = QueueRetryExponential(
        initial_seconds=tiny,
        max_seconds=tiny,
        jitter=RetryJitter(seed=0, fraction=0.999999),
    )
    rounded_to_zero = 0
    for submission, attempt in product(range(1, 65), range(1, 4)):
        raw = tiny * (1 - 0.999999 * jitter_unit(0, submission, attempt))
        rounded_to_zero += raw == 0.0
        assert policy.delay(attempt, submission) == tiny
    assert rounded_to_zero > 0


def test_unjittered_delays_ignore_the_submission_number() -> None:
    fixed = Step.model_validate_json(json.dumps(at(0.0) | POLICY))
    capped = Step.model_validate_json(json.dumps(at(0.0) | exponential(0.5, 4.0)))
    for step, expected in ((fixed, 1.0), (capped, 2.0)):
        assert all(step.retry_delay(3, number) == expected for number in range(1, 40))
    jitter = Step.model_validate_json(json.dumps(at(0.0) | jittered(0.5, 4.0)))
    assert len({jitter.retry_delay(3, number) for number in range(1, 40)}) > 1


def test_jitter_is_identical_across_interpreter_runs_and_hash_seeds() -> None:
    snippet = (
        "import json\n"
        "from scripts.fleet_harness.models import QueueRetryExponential as Q\n"
        "q = Q.model_validate({'initial_seconds': 0.5, 'max_seconds': 4.0,"
        " 'jitter': {'seed': 2**63 - 1, 'fraction': 0.75}})\n"
        "print(json.dumps([q.delay(a, s) for s in range(1, 6) for a in range(1, 9)]))\n"
    )
    policy = QueueRetryExponential(
        initial_seconds=0.5,
        max_seconds=4.0,
        jitter=RetryJitter(seed=2**63 - 1, fraction=0.75),
    )
    expected = [
        policy.delay(attempt, submission)
        for submission, attempt in product(range(1, 6), range(1, 9))
    ]
    for hash_seed in ("0", "1", "random"):
        child = subprocess.run(
            [sys.executable, "-c", snippet],
            cwd=ROOT,
            env={**os.environ, "PYTHONHASHSEED": hash_seed},
            text=True,
            capture_output=True,
            timeout=60,
            check=True,
        )
        assert json.loads(child.stdout) == expected


def declared(jitter: object) -> dict[str, object]:
    base = jittered(1.0, 4.0)
    return base | {
        "queue_retry_exponential": {
            "initial_seconds": 1.0,
            "max_seconds": 4.0,
            "jitter": jitter,
        }
    }


@pytest.mark.parametrize(
    "jitter",
    [
        {"seed": 0, "fraction": 1e-9},
        {"seed": 2**63 - 1, "fraction": 0.999999},
        None,
    ],
)
def test_jitter_accepts_the_seed_and_fraction_ranges(jitter: object) -> None:
    step = overlap_plan(at(0.0) | declared(jitter)).steps[0]
    dumped = step.model_dump()["queue_retry_exponential"]
    assert ("jitter" in dumped) is (jitter is not None)


@pytest.mark.parametrize(
    "jitter",
    [
        {"seed": -1, "fraction": 0.5},
        {"seed": 2**63, "fraction": 0.5},
        {"seed": True, "fraction": 0.5},
        {"seed": "1", "fraction": 0.5},
        {"seed": 1.0, "fraction": 0.5},
        {"seed": None, "fraction": 0.5},
        {"fraction": 0.5},
        {"seed": 1},
        {"seed": 1, "fraction": 0},
        {"seed": 1, "fraction": 1},
        {"seed": 1, "fraction": -0.1},
        {"seed": 1, "fraction": 1.5},
        {"seed": 1, "fraction": float("nan")},
        {"seed": 1, "fraction": float("inf")},
        {"seed": 1, "fraction": True},
        {"seed": 1, "fraction": "0.5"},
        {"seed": 1, "fraction": 0.5, "direction": "up"},
        {},
    ],
)
def test_jitter_rejects_out_of_range_and_malformed_values(jitter: object) -> None:
    with pytest.raises(ValidationError):
        overlap_plan(at(0.0) | declared(jitter))


def test_jitter_is_omitted_from_unjittered_policies_and_normalized_when_set() -> None:
    assert (
        "jitter"
        not in overlap_plan(at(0.0) | exponential(1, 4))
        .steps[0]
        .model_dump()["queue_retry_exponential"]
    )
    step = overlap_plan(at(0.0) | declared({"seed": 5, "fraction": 0.25})).steps[0]
    assert step.model_dump()["queue_retry_exponential"]["jitter"] == {
        "seed": 5,
        "fraction": 0.25,
    }


@pytest.mark.parametrize("defect", ["seed", "fraction", "version"])
def test_jittered_report_validates_without_replay_and_rejects_tampering(
    defect: str,
) -> None:
    with (
        patch.object(subprocess, "Popen", side_effect=AssertionError("process")),
        patch.object(socket, "socket", side_effect=AssertionError("socket")),
        patch.object(socket, "getaddrinfo", side_effect=AssertionError("dns")),
    ):
        report = run(
            overlap_manifest(1, "operation_count", 3),
            overlap_plan(
                at(0.0, 2.5),
                at(0.0, 0.5) | jittered(0.5, 1.0),
                at(0.0, 0.5) | jittered(0.5, 1.0),
            ),
        )
    assert schedule(report).version == 4
    with patch(
        "scripts.fleet_harness.scheduler.Simulation.run",
        side_effect=AssertionError("replay"),
    ):
        assert RunReport.model_validate_json(report.model_dump_json()) == report
        raw = json.loads(report.model_dump_json())
        if defect == "version":
            raw["schedule"]["version"] = 3
        else:
            raw["steps"][1]["queue_retry_exponential"]["jitter"][defect] = (
                8 if defect == "seed" else 0.75
            )
        with pytest.raises(ValidationError) as caught:
            RunReport.model_validate_json(json.dumps(raw))
    assert any(error["type"].startswith("schedule_") for error in caught.value.errors())


def capped(limit: int | None, *steps: dict[str, object]) -> Plan:
    """Return a validated plan declaring a `maximum_queue_records` of `limit`."""
    raw = json.loads(overlap_plan(*steps).model_dump_json())
    if limit is not None:
        raw["maximum_queue_records"] = limit
    return Plan.model_validate_json(json.dumps(raw))


@pytest.mark.parametrize(
    ("fields", "records"),
    [
        ({}, 0),
        ({"queue_lease_seconds": 1.0}, 1),
        ({"queue_lease_seconds": 1.0, "max_queue_attempts": 3}, 3),
        (POLICY, 7),
        (exponential(0.5, 2.0, 5), 9),
    ],
)
def test_worst_case_queue_records_are_attempts_plus_one_fewer_backoffs(
    fields: dict[str, object], records: int
) -> None:
    assert overlap_plan(at(0.0) | fields).steps[0].queue_records == records


@pytest.mark.parametrize(("limit", "accepted"), [(15, True), (14, True), (13, False)])
def test_plan_accepts_queue_records_below_and_at_the_cap_and_rejects_above(
    limit: int, accepted: bool
) -> None:
    # Given two steps whose worst cases are seven records each, and one unleased.
    steps = (at(0.0) | POLICY, at(0.0) | exponential(0.5, 2.0), at(0.0))

    # When the plan declares a cap around their fourteen records.
    if accepted:
        assert capped(limit, *steps).maximum_queue_records == limit
        return

    # Then one record above the cap fails with one fixed payload-free error.
    with pytest.raises(ValidationError) as caught:
        capped(limit, *steps)
    [error] = caught.value.errors(include_input=False)
    assert (error["type"], error["msg"], error["loc"]) == (
        "queue_record_cap",
        "queue_record_cap",
        (),
    )
    assert "ctx" not in error


@pytest.mark.parametrize("value", [1, QUEUE_RECORD_CEILING])
def test_queue_record_cap_accepts_its_schema_bounds(value: int) -> None:
    assert capped(value, at(0.0)).maximum_queue_records == value


@pytest.mark.parametrize(
    "value", [0, -1, QUEUE_RECORD_CEILING + 1, 1.5, True, "7", [7]]
)
def test_queue_record_cap_rejects_values_outside_its_schema(value: object) -> None:
    raw = json.loads(overlap_plan(at(0.0)).model_dump_json())
    raw["maximum_queue_records"] = value
    with pytest.raises(ValidationError):
        Plan.model_validate_json(json.dumps(raw))


def test_unset_queue_record_cap_is_omitted_and_the_cap_leaves_reports_unchanged() -> (
    None
):
    # Given the same plan with and without a cap that it exactly meets.
    steps = (at(0.0, 2.5), at(0.0, 0.5) | POLICY)
    free, bound = capped(None, *steps), capped(7, *steps)

    # Then only the declared cap serializes, and it round-trips.
    assert "maximum_queue_records" not in free.model_dump()
    assert "maximum_queue_records" not in json.loads(free.model_dump_json())
    assert json.loads(bound.model_dump_json())["maximum_queue_records"] == 7
    assert Plan.model_validate_json(bound.model_dump_json()) == bound

    # And a run reports identically, digest included.
    declared = overlap_manifest(1, "operation_count", 2)
    assert (
        run(declared, bound).model_dump_json() == run(declared, free).model_dump_json()
    )


def test_worst_case_queue_records_are_attained_and_never_exceeded() -> None:
    # Given a waiter that expires on each of its four leases behind a blocker.
    recipe = capped(7, at(0.0, 0.1), at(0.0, 30.0), at(0.0) | POLICY)

    # When it runs to its final lease expiry.
    report = run(overlap_manifest(1, "operation_count", 3, error_fraction=1.0), recipe)

    # Then it retained exactly its worst case, and no receipt exceeds its step's.
    waiter = schedule(report).receipts[2]
    assert waiter.outcome == "timed_out" and waiter.admitted_seconds is None
    assert len(waiter.attempts or ()) == 4 and len(waiter.backoffs or ()) == 3
    for receipt, step in zip(schedule(report).receipts, recipe.steps, strict=True):
        retained = len(receipt.attempts or ()) + len(receipt.backoffs or ())
        assert retained <= step.queue_records
    assert sum(step.queue_records for step in recipe.steps) == 7


def doubled(initial: float, cap: float, attempt: int) -> float:
    """Return the capped delay by doubling once per expired attempt, up to the cap."""
    delay = initial
    for _ in range(attempt - 1):
        if delay >= cap - delay:
            return cap
        delay *= 2
    return delay


@pytest.mark.parametrize("jitter", [None, RetryJitter(seed=11, fraction=0.75)])
def test_delay_equals_bounded_doubling_for_subnormal_near_cap_and_late_attempts(
    jitter: RetryJitter | None,
) -> None:
    # Given delays across the whole float range, subnormal ones included, and caps on,
    # one step below and one step above a power-of-two multiple, or unrelated to it.
    rng = random.Random(35)
    smallest, largest = math.ulp(0.0), sys.float_info.max
    pairs = [(smallest, smallest), (smallest, largest), (largest, largest)]
    for _ in range(300):
        initial = math.ldexp(rng.uniform(0.5, 1.0), rng.randrange(-1073, 1000))
        multiple = math.ldexp(initial, rng.randrange(20))
        pairs += [
            (initial, multiple),
            (initial, max(initial, math.nextafter(multiple, 0.0))),
            (initial, math.nextafter(multiple, math.inf)),
            (initial, max(initial, rng.uniform(0.5, 1.0) * largest)),
        ]

    for initial, cap in pairs:
        policy = QueueRetryExponential(
            initial_seconds=initial, max_seconds=cap, jitter=jitter
        )
        reached = math.frexp(cap)[1] - math.frexp(initial)[1]
        for attempt in {1, 2, 3, max(1, reached), reached + 1, reached + 2, 10**15}:
            # When a delay is computed, then it is exactly the doubled one, and the
            # declared jitter only ever lowers the capped value.
            expected = doubled(initial, cap, attempt)
            if jitter is not None:
                unit = jitter_unit(11, 3, attempt)
                expected = expected * (1 - 0.75 * unit) or expected
            assert policy.delay(attempt, 3) == expected
    assert QueueRetryExponential(initial_seconds=1.0, max_seconds=9.0).delay(
        10**400
    ) == pytest.approx(9.0, abs=0)


def test_late_attempts_do_no_more_arithmetic_than_the_first() -> None:
    # Given the widest finite range, 2,098 doublings, in floats that count their use.
    class Counting(float):
        touched = 0

        def counted(self, value: float) -> Counting:
            Counting.touched += 1
            return Counting(value)

        @override
        def __mul__(self, other: float) -> Counting:
            return self.counted(float(self) * other)

        @override
        def __add__(self, other: float) -> Counting:
            return self.counted(float(self) + other)

        @override
        def __sub__(self, other: float) -> Counting:
            return self.counted(float(self) - other)

        @override
        def __ge__(self, other: float) -> bool:
            Counting.touched += 1
            return float(self) >= other

        @override
        def __gt__(self, other: float) -> bool:
            Counting.touched += 1
            return float(self) > other

    policy = QueueRetryExponential.model_construct(
        initial_seconds=Counting(math.ulp(0.0)),
        max_seconds=Counting(sys.float_info.max),
        jitter=None,
    )

    # When the attempts just before, at and long after the cap are asked repeatedly.
    work: list[int] = []
    for attempt in (1, 1000, 2098, 2099, 2100, 10**12) * 3:
        Counting.touched = 0
        assert policy.delay(attempt) == doubled(
            math.ulp(0.0), sys.float_info.max, attempt
        )
        work.append(Counting.touched)

    # Then no attempt repeats the doublings before it.
    assert max(work) <= 4


def test_long_capped_history_matches_the_reference_and_still_validates() -> None:
    # Given a waiter whose sixty retries reach a one-second cap at the fourth.
    policy = {
        "queue_lease_seconds": 0.0625,
        "max_queue_attempts": 60,
        "queue_retry_exponential": {"initial_seconds": 0.125, "max_seconds": 1.0},
    }
    report = run(
        overlap_manifest(1, error_fraction=1.0),
        overlap_plan(at(0.0, 0.5), at(0.0, 20.0), at(0.0) | policy, timeout=20.0),
    )

    # Then each recorded wait is the reference delay, and the import accepts them.
    row = schedule(report).receipts[2]
    assert row.backoffs is not None and len(row.backoffs) > 15
    waits = [b.ended_seconds - b.started_seconds for b in row.backoffs[:-1]]
    assert waits == [doubled(0.125, 1.0, n) for n in range(1, len(waits) + 1)]
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def pushes() -> tuple[type[Simulation], list[tuple[Kind, int]]]:
    """Return a simulation type that logs every event it queues, and that log."""
    log: list[tuple[Kind, int]] = []

    class Logged(Simulation):
        @override
        def push(self, time: float, kind: Kind, number: int = 0) -> None:
            log.append((kind, number))
            super().push(time, kind, number)

    return Logged, log


def attempted(report: RunReport, submission: int) -> list[tuple[float, float]]:
    """Return the (enqueued, ended) seconds of each queue attempt of a submission."""
    attempts = schedule(report).receipts[submission - 1].attempts
    assert attempts is not None
    return [(span.enqueued_seconds, span.ended_seconds) for span in attempts]


@pytest.mark.parametrize("limit", [1, 2])
@pytest.mark.parametrize(
    ("delay", "version"),
    [
        ({}, 1),
        ({"queue_retry_backoff_seconds": 0.5}, 2),
        ({"queue_retry_exponential": {"initial_seconds": 0.5, "max_seconds": 1.0}}, 3),
    ],
)
def test_lease_below_clock_resolution_ends_retries_at_the_first_enqueue(
    delay: dict[str, object], version: int, limit: int
) -> None:
    # Given 16.0 + 1e-15 rounds to 16.0, and that lease may be retried 50,000 times
    # while an earlier creation is active, with or without a slot left over.
    lease = {"queue_lease_seconds": 1e-15, "max_queue_attempts": 50_000}
    recipe = overlap_plan(
        at(0.0, 0.5),
        at(8.0, 9.0, "create"),
        at(16.0) | lease | delay,
        at(17.5, 0.25),
    )
    logged, log = pushes()

    # When the plan runs.
    with patch("scripts.fleet_harness.runner.Simulation", logged):
        report = run(overlap_manifest(limit, "operation_count", 4, 1.0), recipe)

    # Then the stalled submission arrives and expires once, unlaunched, with no
    # retry, backoff or invented time, and the run around it is unaffected.
    assert [event for event in log if event[1] == 3] == [("arrive", 3), ("expire", 3)]
    assert len(log) <= 16
    assert receipts(report) == [
        (0.0, 0.0, 0.5, "succeeded"),
        (8.0, 8.0, 17.0, "succeeded"),
        (16.0, None, 16.0, "timed_out"),
        (17.5, 17.5, 17.75, "succeeded"),
    ]
    assert attempted(report, 3) == [(16.0, 16.0)]
    assert schedule(report).receipts[2].backoffs == (() if delay else None)
    assert schedule(report).version == version
    assert report.status == "completed" and report.cleanup.removed == report.ledger
    assert len(report.ledger) == 1
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_lease_that_stalls_on_a_later_attempt_ends_retries_there() -> None:
    # Given a lease of one clock step below 16.0, which is half a step from 16.0 on.
    lease = 2.0**-49
    start = 16.0 - 3 * lease
    recipe = overlap_plan(
        at(8.0, 9.0),
        at(start) | {"queue_lease_seconds": lease, "max_queue_attempts": 1000},
    )

    # When its attempts expire across that boundary.
    report = run(overlap_manifest(1, "operation_count", 2, 1.0), recipe)

    # Then three attempts elapse and the first one that cannot is the last.
    assert attempted(report, 2) == [
        (start, start + lease),
        (start + lease, start + 2 * lease),
        (start + 2 * lease, 16.0),
        (16.0, 16.0),
    ]
    assert receipts(report)[1] == (start, None, 16.0, "timed_out")
    assert RunReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize(
    ("lease", "timeout", "steps"),
    [
        # One clock step at 16.0, and the least lease that rounds up to it.
        (2.0**-48, 10.0, 5),
        (math.nextafter(2.0**-49, 1.0), 10.0, 5),
        # The logical deadline, two steps after arrival, clips the third attempt.
        (2.0**-48, 2.0**-47, 2),
    ],
)
def test_representable_lease_keeps_every_attempt_and_the_deadline(
    lease: float, timeout: float, steps: int
) -> None:
    # Given a slot taken at 16.0 and a waiter whose lease moves the clock one step.
    recipe = overlap_plan(
        at(0.0, 0.0),
        at(16.0, 1.0),
        at(16.0) | {"queue_lease_seconds": lease, "max_queue_attempts": 5},
        timeout=timeout,
    )

    report = run(overlap_manifest(1, error_fraction=1.0), recipe)

    # Then each attempt lasts one step, back to back, up to the cap or deadline.
    step = 2.0**-48
    assert attempted(report, 3) == [
        (16.0 + n * step, 16.0 + (n + 1) * step) for n in range(steps)
    ]
    assert receipts(report)[2] == (16.0, None, 16.0 + steps * step, "timed_out")
    assert RunReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize(
    ("lease", "delay", "outcome", "admitted", "ends", "waits", "valid"),
    [
        # A stalled lease has one honest history: one empty attempt, timed out.
        (1e-15, None, "timed_out", None, [16.0], [], True),
        (1e-15, 0.5, "timed_out", None, [16.0], [], True),
        (1e-15, None, "timed_out", None, [16.0, 16.0], [], False),
        (1e-15, None, "timed_out", None, [16.0 + 2.0**-48], [], False),
        (1e-15, None, "cancelled", None, [16.0], [], False),
        (1e-15, None, "succeeded", 16.0, [16.0], [], False),
        (1e-15, 10.0, "timed_out", None, [16.0], [26.0], False),
        (1e-15, 0.5, "cancelled", None, [16.0], [16.25], False),
        # A lease that does elapse cannot be retried without elapsing either.
        (1e-10, None, "timed_out", None, [16.0, 16.0, 16.0], [], False),
        (1.0, None, "timed_out", None, [16.0], [], False),
        (1.0, None, "timed_out", None, [17.0, 18.0, 19.0], [], True),
    ],
)
def test_imported_lineage_applies_the_same_precision_boundary(
    lease: float,
    delay: float | None,
    outcome: str,
    admitted: float | None,
    ends: list[float],
    waits: list[float],
    valid: bool,
) -> None:
    # Given a receipt whose attempts follow each other from its arrival at 16.0.
    step = Step.model_validate_json(
        json.dumps(
            at(16.0)
            | {
                "queue_lease_seconds": lease,
                "max_queue_attempts": 3,
                "queue_retry_backoff_seconds": delay,
            }
        )
    )
    receipt = Receipt.model_validate_json(
        json.dumps(
            {
                "submission": 1,
                "action": "inspect",
                "arrival_seconds": 16.0,
                "admitted_seconds": admitted,
                "terminal_seconds": (ends + waits)[-1] + (admitted is not None),
                "outcome": outcome,
                "attempts": [
                    {"enqueued_seconds": start, "ended_seconds": end}
                    for start, end in zip([16.0, *ends], ends, strict=False)
                ],
                "backoffs": None
                if delay is None
                else [
                    {"started_seconds": start, "ended_seconds": end}
                    for start, end in zip(ends, waits, strict=False)
                ],
            }
        )
    )

    assert lineage(receipt, step, 26.0) is valid


def test_report_import_rejects_a_repeated_attempt_of_a_stalled_lease() -> None:
    recipe = overlap_plan(
        at(0.0, 0.5),
        at(16.0) | {"queue_lease_seconds": 1e-15, "max_queue_attempts": 4},
    )
    raw = json.loads(
        run(overlap_manifest(1, error_fraction=1.0), recipe).model_dump_json()
    )
    row = raw["schedule"]["receipts"][1]
    row["attempts"] = row["attempts"] * 4

    with pytest.raises(ValidationError) as caught:
        RunReport.model_validate_json(json.dumps(raw))

    assert [error["type"] for error in caught.value.errors()] == ["schedule_times"]
