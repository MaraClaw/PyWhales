"""Offline execution, declaration gates, exact ownership and stop behavior."""

import json
import random
import socket
import subprocess
from itertools import product
from pathlib import Path
from typing import ClassVar, Final, Literal, assert_never, override
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from scripts.fleet_harness import scheduler, slots
from scripts.fleet_harness.fake import FakeDriver, Inventory, Launch, Operation
from scripts.fleet_harness.models import Plan, RunnableManifest, Step
from scripts.fleet_harness.records import (
    Cleanup,
    Observation,
    OwnedResource,
    Peaks,
    RunReport,
    Schedule,
    operation_digest,
)
from scripts.fleet_harness.runner import run

FIXTURES: Final = Path(__file__).resolve().parents[2] / "scripts/fleet_harness/fixtures"


def manifest() -> RunnableManifest:
    return RunnableManifest.model_validate_json(
        (FIXTURES / "manifest.json").read_text()
    )


def plan() -> Plan:
    return Plan.model_validate_json((FIXTURES / "plan.json").read_text())


def duration_manifest() -> RunnableManifest:
    """Return a validated duration variant with the fixture's 20-second bound."""
    raw = json.loads(manifest().model_dump_json())
    raw["workload"].update(termination="duration", termination_operations=None)
    return RunnableManifest.model_validate_json(json.dumps(raw))


def duration_plan(local_seconds: float = 10.0, repetitions: int = 3) -> Plan:
    """Return validated slow inspections whose operation deadline exceeds duration."""
    raw = json.loads(plan().model_dump_json())
    raw["steps"] = [raw["steps"][1]]
    raw["steps"][0].update(local_seconds=local_seconds, readiness_seconds=None)
    raw.update(operation_timeout_seconds=30.0, repetitions=repetitions)
    return Plan.model_validate_json(json.dumps(raw))


def overlap_manifest(
    limit: int = 2,
    termination: str = "duration",
    operations: int | None = None,
    error_fraction: float = 0.5,
    assets: int = 2,
) -> RunnableManifest:
    """Return a validated manifest that admits `limit` submissions at once."""
    raw = json.loads(manifest().model_dump_json())
    raw["workload"].update(
        inflight_operations=max(2, limit),
        concurrent_submissions=limit,
        termination=termination,
        termination_operations=operations,
        operation_mix=[
            {"action": action, "fraction": 0.25, "concurrency": limit}
            for action in ("create", "inspect", "start", "remove")
        ],
    )
    raw["authorization"].update(
        allowed_actions=["create", "inspect", "start", "remove", "cleanup"],
        maximum_created_assets=assets,
    )
    raw["ownership"]["maximum_created_assets"] = assets
    raw["budgets"]["early_stop_error_fraction"] = error_fraction
    return RunnableManifest.model_validate_json(json.dumps(raw))


def at(
    arrival: float, local: float = 1.0, action: str = "inspect", **step: object
) -> dict[str, object]:
    """Return one scripted step that arrives at `arrival` on the fake clock."""
    asset = (
        {"asset": "example-container"}
        if action in {"create", "remove", "start"}
        else {}
    )
    return {
        "scenario": "load",
        "endpoint": "example-local",
        "action": action,
        "arrival_seconds": arrival,
        "local_seconds": local,
        "readiness_seconds": None,
        **asset,
        **step,
    }


def overlap_plan(*steps: dict[str, object], timeout: float = 10.0) -> Plan:
    """Return a validated one-repetition plan whose steps all carry offsets."""
    raw = json.loads(plan().model_dump_json())
    raw.update(
        steps=list(steps),
        repetitions=1,
        operation_timeout_seconds=timeout,
        maximum_samples=4 * len(steps),
    )
    return Plan.model_validate_json(json.dumps(raw))


def schedule(report: RunReport) -> Schedule:
    """Return the receipts of a report that must have run overlapping."""
    assert report.schedule is not None
    return report.schedule


def receipts(report: RunReport) -> list[tuple[float, float | None, float, str]]:
    """Return (arrival, admission, terminal, outcome) of each submission in order."""
    return [
        (r.arrival_seconds, r.admitted_seconds, r.terminal_seconds, r.outcome)
        for r in schedule(report).receipts
    ]


def spied() -> tuple[type[FakeDriver], list[tuple[str, int, float]]]:
    """Return a driver type that logs each launch and settlement, and that log."""
    log: list[tuple[str, int, float]] = []

    class Spy(FakeDriver):
        @override
        def begin(self, step: Step, launch: Launch) -> Operation:
            log.append(("begin", launch.submission, self.now))
            return super().begin(step, launch)

        @override
        def finish(self, operation: Operation) -> tuple[Observation, ...]:
            log.append(("finish", operation.launch.submission, self.now))
            return super().finish(operation)

    return Spy, log


def overlapped() -> RunReport:
    """Return a completed scheduled run with overlap and one queued waiter."""
    return run(
        overlap_manifest(2, "operation_count", 3),
        overlap_plan(at(0.0, 1.0, readiness_seconds=1.0), at(0.5, 3.0), at(1.0, 1.0)),
    )


def stopped() -> RunReport:
    """Return a scheduled run stopped by a failure while one creation was active."""
    return run(
        overlap_manifest(2),
        overlap_plan(
            at(0.0, 1.0, outcome="failed"),
            at(0.0, 3.0, "create"),
            at(0.5, 1.0),
            at(2.0, 1.0),
        ),
    )


def test_authorized_simulation_when_external_contact_is_denied() -> None:
    with (
        patch.object(subprocess, "Popen", side_effect=AssertionError("process")),
        patch.object(socket, "socket", side_effect=AssertionError("socket")),
        patch.object(socket, "getaddrinfo", side_effect=AssertionError("dns")),
    ):
        report = run(manifest(), plan())

    assert report.status == "completed" and report.submitted == 3
    assert report.command_count == 3 and report.connections == 0
    assert (
        report.provider_calls
        == 4
        == report.command_count + len(report.cleanup.attempted)
    )
    assert report.cleanup.removed == report.ledger and not report.cleanup.residual
    assert report.ledger[0].endpoint == "example-daemon"
    assert report.ledger[0].namespace == "synthetic-offline-run"
    assert report.ledger[0].marker == "synthetic-owner-marker"
    assert len(report.samples) == 10
    assert report.simulation and report.qualification == "unqualified"
    assert report.environment.python and report.environment.library
    assert report.environment.docker_engine is None
    assert report.environment.platform.endpoints[0].connection_ref == "withheld"
    assert {metric.name for metric in report.metrics if metric.value is None} == {
        "network_bytes",
        "daemon_cpu_cores",
        "daemon_memory_bytes",
    }


@pytest.mark.parametrize("change", ["opt_in", "provider", "endpoint", "fault", "asset"])
def test_rejection_when_authority_is_missing_precedes_driver_creation(
    change: str,
) -> None:
    recipe = plan()
    match change:
        case "opt_in":
            recipe = recipe.model_copy(update={"opt_in": False})
        case "provider":
            recipe = recipe.model_copy(update={"provider": "real"})
        case "endpoint":
            recipe = recipe.model_copy(
                update={
                    "steps": (
                        recipe.steps[0].model_copy(update={"endpoint": "not-allowed"}),
                    )
                }
            )
        case "fault":
            recipe = recipe.model_copy(
                update={
                    "steps": (
                        recipe.steps[2].model_copy(
                            update={"fault": "unauthorized-fault"}
                        ),
                    )
                }
            )
        case "asset":
            recipe = recipe.model_copy(
                update={
                    "steps": (
                        recipe.steps[0].model_copy(
                            update={"asset": "example-rollback"}
                        ),
                    )
                }
            )
    with patch(
        "scripts.fleet_harness.runner.FakeDriver",
        side_effect=AssertionError("preflight called adapter"),
    ):
        report = run(manifest(), recipe)

    assert report.status == "rejected" and report.reasons
    assert report.provider_calls == report.command_count == report.submitted == 0
    assert report.cleanup.attempted == report.ledger == ()


@pytest.mark.parametrize(
    "outcome", ["failed", "timed_out", "unknown", "cancelled", "rejected"]
)
def test_failed_samples_when_load_stops_are_not_dropped(outcome: str) -> None:
    raw = json.loads((FIXTURES / "plan.json").read_text())
    raw["steps"][0]["outcome"] = outcome
    recipe = Plan.model_validate_json(json.dumps(raw))

    report = run(manifest(), recipe)

    assert report.status == "stopped" and report.submitted == 1
    assert {sample.outcome for sample in report.samples} == {outcome}
    assert report.distributions[1].values_seconds == (0.1,)
    assert report.cleanup.removed == report.ledger


def test_deadline_when_creation_response_is_lost_retains_owned_identity() -> None:
    recipe = plan()
    recipe = recipe.model_copy(
        update={"steps": (recipe.steps[0].model_copy(update={"local_seconds": 100.0}),)}
    )

    report = run(manifest(), recipe)

    assert report.submitted == 1 and report.command_count == 1
    assert {sample.outcome for sample in report.samples} == {"timed_out"}
    assert report.distributions[1].values_seconds == (4.0,)
    assert report.elapsed_seconds == pytest.approx(4.1)
    assert report.cleanup.removed == report.ledger


def test_queue_timeout_when_never_launched_has_no_local_population() -> None:
    recipe = plan()
    recipe = recipe.model_copy(
        update={"steps": (recipe.steps[0].model_copy(update={"queue_seconds": 100.0}),)}
    )

    report = run(manifest(), recipe)

    assert report.command_count == 0 and len(report.samples) == 1
    assert report.samples[0].boundary == "queue_wait"
    assert report.samples[0].outcome == "timed_out"
    assert report.ledger == ()
    assert report.provider_calls == 0 and report.cleanup.attempted == ()


@pytest.mark.parametrize("timeout", [False, True])
def test_cleanup_failure_when_stop_occurs_reports_exact_residual(timeout: bool) -> None:
    recipe = plan().model_copy(
        update={"cleanup_seconds_per_asset": 100.0}
        if timeout
        else {"cleanup_fail_assets": ("example-container",)}
    )

    report = run(manifest(), recipe)

    assert report.cleanup.residual == report.ledger
    assert report.cleanup.attempted == report.ledger
    assert report.cleanup.removed == ()
    assert report.cleanup.timed_out is timeout
    assert report.cleanup.elapsed_seconds <= manifest().budgets.cleanup_timeout_seconds
    assert "cleanup_residual" in report.reasons
    assert (
        report.provider_calls
        == 4
        == report.command_count + len(report.cleanup.attempted)
    )
    assert all(item.slot != "example-rollback" for item in report.cleanup.attempted)


@pytest.mark.parametrize("missing", [False, True])
def test_resource_stop_when_threshold_or_collection_failure_occurs(
    missing: bool,
) -> None:
    recipe = plan()
    metrics = tuple(
        metric.model_copy(update={"value": None if missing else 2.0})
        if metric.name == "cpu_cores"
        else metric
        for metric in recipe.metrics
    )

    report = run(manifest(), recipe.model_copy(update={"metrics": metrics}))

    assert report.submitted == 1
    assert (
        "resource_metrics_unavailable" if missing else "resource_limit"
    ) in report.reasons
    assert report.cleanup.removed == report.ledger


def test_asset_cap_when_repetitions_create_more_than_authorized() -> None:
    recipe = plan()
    recipe = recipe.model_copy(update={"steps": (recipe.steps[0],), "repetitions": 3})

    report = run(manifest(), recipe)

    assert report.submitted == 2 and "asset_limit" in report.reasons
    assert len({item.identity for item in report.ledger}) == 2
    assert report.cleanup.attempted == tuple(reversed(report.ledger))


@pytest.mark.parametrize("field", ["authorization", "budgets", "ownership", "topology"])
def test_manifest_rejects_missing_safety_groups(field: str) -> None:
    raw = json.loads((FIXTURES / "manifest.json").read_text())
    del raw[field]

    with pytest.raises(ValidationError):
        RunnableManifest.model_validate_json(json.dumps(raw))


@pytest.mark.parametrize("value", [float("inf"), float("nan"), 0.0, -1.0, True])
def test_plan_rejects_nonfinite_or_invalid_deadline(value: float | bool) -> None:
    raw = json.loads((FIXTURES / "plan.json").read_text())
    raw["operation_timeout_seconds"] = value

    with pytest.raises(ValidationError):
        Plan.model_validate_json(json.dumps(raw))


def test_unavailable_readiness_when_collection_is_omitted_is_not_zero() -> None:
    recipe = plan()
    recipe = recipe.model_copy(
        update={
            "steps": (recipe.steps[0].model_copy(update={"readiness_seconds": None}),)
        }
    )

    report = run(manifest(), recipe)

    assert report.distributions[2].recorded == report.distributions[2].unavailable == 1
    assert report.distributions[2].values_seconds == ()
    assert report.distributions[2].p95_seconds is None


def test_fake_clock_bounds_when_cleanup_has_multiple_owned_resources() -> None:
    driver = FakeDriver()

    elapsed = driver.advance(100.0, 2.0)

    assert elapsed == driver.now == 2.0


@pytest.mark.parametrize("local_seconds", [10.0, 12.0])
@pytest.mark.parametrize("repetitions", [2, 3])
def test_duration_completes_when_final_submission_reaches_boundary(
    local_seconds: float, repetitions: int
) -> None:
    # Given exact/clipped final work and a failure fraction of 1/2 at the boundary.
    recipe = duration_plan(local_seconds, repetitions)

    # When the full declared duration elapses.
    report = run(duration_manifest(), recipe)

    # Then completion retains the timeout without adding a failure/duration reason.
    assert report.status == "completed" and report.reasons == ()
    assert report.load_elapsed_seconds == 20.0
    assert report.submitted == report.command_count == report.provider_calls == 2
    assert report.outcomes.succeeded == report.outcomes.timed_out == 1
    assert report.distributions[1].values_seconds == tuple(
        sorted((local_seconds, 20.0 - local_seconds))
    )
    assert {sample.outcome for sample in report.samples[3:]} == {"timed_out"}


def test_duration_stops_when_plan_exhausts_before_cleanup_reaches_boundary() -> None:
    # Given a creation that ends just before the duration and cleanup that fills it.
    recipe = plan()
    recipe = recipe.model_copy(
        update={
            "operation_timeout_seconds": 30.0,
            "steps": (
                recipe.steps[0].model_copy(
                    update={"local_seconds": 19.9, "readiness_seconds": None}
                ),
            ),
        }
    )

    # When the short plan is run.
    report = run(duration_manifest(), recipe)

    # Then cleanup time cannot make an exhausted load plan complete.
    assert report.status == "stopped" and report.reasons == ("plan_exhausted",)
    assert report.load_elapsed_seconds == pytest.approx(19.9)
    assert report.elapsed_seconds == pytest.approx(20.0)
    assert report.cleanup.removed == report.ledger


@pytest.mark.parametrize("target", [2, 3])
def test_operation_count_stops_when_deadline_precedes_or_matches_target(
    target: int,
) -> None:
    # Given a validated operation target on or beyond the second submission.
    raw = json.loads(manifest().model_dump_json())
    raw["workload"]["termination_operations"] = target
    declaration = RunnableManifest.model_validate_json(json.dumps(raw))

    # When the second submission reaches the duration limit.
    report = run(declaration, duration_plan())

    # Then the deadline wins over both failure fraction and target completion.
    assert report.status == "stopped" and report.reasons == ("duration_limit",)
    assert report.submitted == report.command_count == report.provider_calls == 2
    assert report.load_elapsed_seconds == 20.0 and report.outcomes.timed_out == 1


def test_duration_stops_when_operation_times_out_before_workload_deadline() -> None:
    # Given an operation deadline shorter than the declared workload duration.
    recipe = duration_plan().model_copy(update={"operation_timeout_seconds": 4.0})

    # When the first operation times out before the run deadline.
    report = run(duration_manifest(), recipe)

    # Then the original failure threshold still stops the workload early.
    assert report.status == "stopped" and report.reasons == ("failure_limit",)
    assert report.load_elapsed_seconds == 4.0 and report.outcomes.timed_out == 1


@pytest.mark.parametrize("value", [2.0, None])
def test_duration_keeps_resource_stop_when_submission_reaches_boundary(
    value: float | None,
) -> None:
    # Given a resource threshold violation or unavailable measurement.
    recipe = duration_plan(local_seconds=20.0)
    recipe = recipe.model_copy(
        update={
            "metrics": tuple(
                metric.model_copy(update={"value": value})
                if metric.name == "cpu_cores"
                else metric
                for metric in recipe.metrics
            )
        }
    )

    # When load reaches the declared duration with independent safety evidence.
    report = run(duration_manifest(), recipe)

    # Then duration completion does not erase that safety reason.
    reason = "resource_metrics_unavailable" if value is None else "resource_limit"
    assert report.status == "stopped" and report.reasons == (reason,)
    assert report.load_elapsed_seconds == 20.0


def test_duration_keeps_cleanup_residual_when_load_reaches_boundary() -> None:
    # Given an owned creation clipped at duration and a failing cleanup attempt.
    recipe = plan()
    recipe = recipe.model_copy(
        update={
            "operation_timeout_seconds": 30.0,
            "steps": (recipe.steps[0].model_copy(update={"local_seconds": 30.0}),),
            "cleanup_fail_assets": ("example-container",),
        }
    )

    # When the load completes its duration but cleanup fails.
    report = run(duration_manifest(), recipe)

    # Then only cleanup stops the report, and its failed attempt counts once.
    assert report.status == "stopped" and report.reasons == ("cleanup_residual",)
    assert (
        report.provider_calls
        == 2
        == report.command_count + len(report.cleanup.attempted)
    )
    assert report.cleanup.residual == report.ledger


@pytest.mark.parametrize("status", ["completed", "stopped", "rejected"])
@pytest.mark.parametrize("provider_calls", [3, 5])
def test_report_rejects_when_provider_calls_disagree_with_attempts(
    status: str, provider_calls: int
) -> None:
    # Given internally consistent populations and status but under/overcounted calls.
    raw = json.loads(run(manifest(), plan()).model_dump_json())
    raw.update(
        status=status,
        reasons=[] if status == "completed" else ["test_stop"],
        provider_calls=provider_calls,
    )

    # When a report crosses the validation boundary.
    with pytest.raises(ValidationError) as caught:
        RunReport.model_validate_json(json.dumps(raw))

    # Then the fixed accounting error identifies the contradiction.
    assert {error["type"] for error in caught.value.errors()} == {
        "provider_call_accounting"
    }


@pytest.mark.parametrize("status", ["completed", "stopped", "rejected"])
def test_report_rejects_when_status_disagrees_with_reasons(status: str) -> None:
    # Given exact call accounting but a contradictory status/reason pair.
    raw = json.loads(run(manifest(), plan()).model_dump_json())
    raw.update(
        provider_calls=4,
        status=status,
        reasons=["test_stop"] if status == "completed" else [],
    )

    # When a report crosses the validation boundary.
    with pytest.raises(ValidationError) as caught:
        RunReport.model_validate_json(json.dumps(raw))

    # Then the fixed status error identifies the contradiction.
    assert {error["type"] for error in caught.value.errors()} == {"status_reasons"}


@pytest.mark.parametrize(
    ("defect", "code"),
    [
        ("partial", "arrival_incomplete"),
        ("decreasing", "arrival_order"),
        ("repetitions", "arrival_repetitions"),
        ("queue", "scheduled_queue"),
        ("negative", "greater_than_equal"),
        ("infinite", "finite_number"),
    ],
)
def test_plan_rejects_when_arrival_offsets_are_inconsistent(
    defect: Literal[
        "partial", "decreasing", "repetitions", "queue", "negative", "infinite"
    ],
    code: str,
) -> None:
    # Given a valid scheduled plan with one inconsistent offset declaration.
    raw = json.loads(overlap_plan(at(0.0), at(1.0)).model_dump_json())
    match defect:
        case "partial":
            raw["steps"][1]["arrival_seconds"] = None
        case "decreasing":
            raw["steps"][0]["arrival_seconds"] = 2.0
        case "repetitions":
            raw.update(repetitions=2, maximum_samples=16)
        case "queue":
            raw["steps"][0]["queue_seconds"] = 1.0
        case "negative":
            raw["steps"][0]["arrival_seconds"] = -1.0
        case "infinite":
            raw["steps"][0]["arrival_seconds"] = float("inf")
        case unreachable:
            assert_never(unreachable)

    # When the plan crosses the validation boundary.
    with pytest.raises(ValidationError) as caught:
        Plan.model_validate_json(json.dumps(raw))

    # Then a fixed error names the contradiction and nothing else.
    assert {error["type"] for error in caught.value.errors()} == {code}


def test_scheduled_simulation_when_external_contact_is_denied() -> None:
    # Given overlapping work that creates, inspects and queues behind a limit of two.
    recipe = overlap_plan(at(0.0, 1.0, "create"), at(0.0, 2.0), at(0.5, 1.0))

    # When it runs with every process and socket entry point refused.
    with (
        patch.object(subprocess, "Popen", side_effect=AssertionError("process")),
        patch.object(socket, "socket", side_effect=AssertionError("socket")),
        patch.object(socket, "getaddrinfo", side_effect=AssertionError("dns")),
    ):
        report = run(overlap_manifest(2, "operation_count", 3), recipe)

    # Then it stays a fake, unqualified simulation with exact call accounting.
    assert report.status == "completed" and report.submitted == 3
    assert report.connections == 0 and report.simulation
    assert report.qualification == "unqualified"
    assert report.provider_calls == report.command_count + len(report.cleanup.attempted)
    assert report.environment.platform.endpoints[0].connection_ref == "withheld"
    assert report.cleanup.removed == report.ledger and not report.cleanup.residual


def test_simultaneous_arrivals_when_limit_is_one_wait_in_fifo_order() -> None:
    # Given three submissions arriving together at a global limit of one.
    recipe = overlap_plan(at(0.0), at(0.0), at(0.0))

    # When the scheduled plan runs.
    report = run(overlap_manifest(1, "operation_count", 3), recipe)

    # Then each waits for its predecessor in plan order and the peaks show the queue.
    assert report.status == "completed" and report.reasons == ()
    assert receipts(report) == [
        (0.0, 0.0, 1.0, "succeeded"),
        (0.0, 1.0, 2.0, "succeeded"),
        (0.0, 2.0, 3.0, "succeeded"),
    ]
    assert [s.seconds for s in report.samples if s.boundary == "queue_wait"] == [
        0.0,
        1.0,
        2.0,
    ]
    assert schedule(report).peaks == Peaks(
        active=1, queued=2, per_action=(("inspect", 1),)
    )
    assert report.provider_calls == report.command_count == 3


def test_action_cap_serializes_same_action_with_global_capacity_available() -> None:
    declaration = overlap_manifest(2, "operation_count", 3)
    operations = tuple(
        op.model_copy(update={"concurrency": 1}) if op.action == "inspect" else op
        for op in declaration.workload.operation_mix
    )
    declaration = declaration.model_copy(
        update={
            "workload": declaration.workload.model_copy(
                update={"operation_mix": operations}
            )
        }
    )

    report = run(declaration, overlap_plan(at(0.0), at(0.0), at(0.0)))

    assert receipts(report) == [
        (0.0, 0.0, 1.0, "succeeded"),
        (0.0, 1.0, 2.0, "succeeded"),
        (0.0, 2.0, 3.0, "succeeded"),
    ]
    assert schedule(report).peaks == Peaks(
        active=1, queued=2, per_action=(("inspect", 1),)
    )


def test_action_cap_blocks_later_other_action_until_head_can_launch() -> None:
    declaration = overlap_manifest(2, "operation_count", 3)
    operations = tuple(
        op.model_copy(update={"concurrency": 1}) if op.action == "inspect" else op
        for op in declaration.workload.operation_mix
    )
    declaration = declaration.model_copy(
        update={
            "workload": declaration.workload.model_copy(
                update={"operation_mix": operations}
            )
        }
    )

    report = run(
        declaration, overlap_plan(at(0.0, 2.0), at(0.0), at(0.0, 1.0, "create"))
    )

    assert receipts(report) == [
        (0.0, 0.0, 2.0, "succeeded"),
        (0.0, 2.0, 3.0, "succeeded"),
        (0.0, 2.0, 3.0, "succeeded"),
    ]
    assert schedule(report).peaks == Peaks(
        active=2, queued=2, per_action=(("create", 1), ("inspect", 1))
    )


def test_action_cap_queue_expiry_excludes_unlaunched_action_from_peaks() -> None:
    declaration = overlap_manifest(2, "operation_count", 4, error_fraction=1.0)
    operations = tuple(
        op.model_copy(update={"concurrency": 1}) if op.action == "inspect" else op
        for op in declaration.workload.operation_mix
    )
    declaration = declaration.model_copy(
        update={
            "workload": declaration.workload.model_copy(
                update={"operation_mix": operations}
            )
        }
    )

    report = run(
        declaration,
        overlap_plan(
            at(0.0, 1.0), at(0.0, 2.0), at(0.0), at(0.0, 1.0, "create"), timeout=2.0
        ),
    )

    assert receipts(report) == [
        (0.0, 0.0, 1.0, "succeeded"),
        (0.0, 1.0, 2.0, "timed_out"),
        (0.0, None, 2.0, "timed_out"),
        (0.0, None, 2.0, "timed_out"),
    ]
    assert [receipt.action for receipt in schedule(report).receipts] == [
        "inspect",
        "inspect",
        "inspect",
        "create",
    ]
    assert schedule(report).peaks == Peaks(
        active=1, queued=3, per_action=(("inspect", 1),)
    )
    assert report.command_count == 2 and not report.ledger
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_overlap_when_limit_allows_starts_next_operation_before_first_settles() -> None:
    # Given a limit of two, a two-phase first operation and a third that must wait.
    driver, log = spied()
    recipe = overlap_plan(
        at(0.0, 1.0, readiness_seconds=1.0), at(0.5, 3.0), at(1.0, 1.0)
    )

    # When the plan runs through a driver that logs launches and settlements.
    with patch("scripts.fleet_harness.runner.FakeDriver", driver):
        report = run(overlap_manifest(2), recipe)

    # Then events follow the fake clock: the second launches before the first settles.
    assert log == [
        ("begin", 1, 0.0),
        ("begin", 2, 0.5),
        ("finish", 1, 2.0),
        ("begin", 3, 2.0),
        ("finish", 3, 3.0),
        ("finish", 2, 3.5),
    ]
    assert receipts(report) == [
        (0.0, 0.0, 2.0, "succeeded"),
        (0.5, 0.5, 3.5, "succeeded"),
        (1.0, 2.0, 3.0, "succeeded"),
    ]
    assert schedule(report).peaks == Peaks(
        active=2, queued=1, per_action=(("inspect", 2),)
    )
    assert [
        (s.boundary, s.started_at_seconds, s.ended_at_seconds)
        for s in report.samples
        if s.submission == 1
    ] == [("queue_wait", 0.0, 0.0), ("selected_cli", 0.0, 1.0), ("readiness", 0.0, 2.0)]
    assert [s.seconds for s in report.samples if s.boundary == "queue_wait"] == [
        0.0,
        0.0,
        1.0,
    ]
    assert report.provider_calls == report.command_count == 3


@pytest.mark.parametrize(
    ("fraction", "outcome", "reasons"),
    [(0.5, "cancelled", ("failure_limit",)), (1.0, "timed_out", ())],
)
def test_queue_expiry_when_blocker_settles_at_the_same_instant(
    fraction: float, outcome: str, reasons: tuple[str, ...]
) -> None:
    # Given a queued creation whose arrival-based deadline equals its blocker's,
    # and a blocker that started late enough to run out of its own deadline.
    recipe = overlap_plan(
        at(0.0, 2.0), at(0.0, 1.5), at(0.0, 1.0, "create"), timeout=3.0
    )

    # When the blocker times out at the very instant the queued submission expires.
    report = run(overlap_manifest(1, "operation_count", 3, fraction), recipe)

    # Then the slot is not handed over: the waiter ends unlaunched, owning nothing.
    assert report.reasons == reasons
    assert receipts(report) == [
        (0.0, 0.0, 2.0, "succeeded"),
        (0.0, 2.0, 3.0, "timed_out"),
        (0.0, None, 3.0, outcome),
    ]
    assert [s.boundary for s in report.samples if s.submission == 3] == ["queue_wait"]
    assert [s.seconds for s in report.samples if s.submission == 2] == [2.0, 1.0, None]
    assert report.command_count == report.provider_calls == 2
    assert report.ledger == () and report.cleanup.attempted == ()
    assert report.outcomes.timed_out == (outcome == "timed_out") + 1
    assert report.outcomes.cancelled == (outcome == "cancelled")


def test_lifecycle_when_remove_and_start_overlap_follows_chronological_state() -> None:
    # Given a slow removal of the one created asset overlapped by two later starts.
    recipe = overlap_plan(
        at(0.0, 1.0, "create"),
        at(2.0, 2.0, "remove"),
        at(3.0, 0.5, "start"),
        at(4.0, 0.5, "start"),
    )

    # When the plan runs with room for every submission at once.
    report = run(overlap_manifest(3, "operation_count", 4), recipe)

    # Then the first start sees the asset while the removal is in flight,
    # and the second runs after the removal committed at its own arrival.
    assert receipts(report) == [
        (0.0, 0.0, 1.0, "succeeded"),
        (2.0, 2.0, 4.0, "succeeded"),
        (3.0, 3.0, 3.5, "succeeded"),
        (4.0, 4.0, 4.5, "failed"),
    ]
    assert report.status == "completed" and report.reasons == ()
    assert schedule(report).peaks == Peaks(
        active=2, queued=0, per_action=(("create", 1), ("remove", 1), ("start", 1))
    )
    assert [item.identity for item in report.ledger] == ["fake-1"]
    assert report.cleanup.attempted == () and not report.cleanup.residual
    assert report.provider_calls == report.command_count == 4


def test_early_stop_when_terminal_failure_cancels_queue_and_drains_active() -> None:
    # Given a fast failure and a slow creation, then a waiter and a later arrival.
    # When the failure stops the load while the creation is still running.
    report = stopped()

    # Then the waiter is cancelled, the creation drains to its end, and the
    # arrival after the stop never happens.
    assert report.status == "stopped" and report.reasons == ("failure_limit",)
    assert report.submitted == 3
    assert receipts(report) == [
        (0.0, 0.0, 1.0, "failed"),
        (0.0, 0.0, 3.0, "succeeded"),
        (0.5, None, 1.0, "cancelled"),
    ]
    assert schedule(report).peaks == Peaks(
        active=2, queued=1, per_action=(("create", 1), ("inspect", 1))
    )
    assert report.load_elapsed_seconds == 3.0
    assert report.elapsed_seconds == pytest.approx(3.1)
    assert [item.identity for item in report.ledger] == ["fake-2"]
    assert report.cleanup.removed == report.ledger
    assert report.command_count == 2 and report.provider_calls == 3
    assert report.outcomes.cancelled == 1 and report.outcomes.failed == 1


def test_deadline_when_arrivals_reach_load_end_excludes_them() -> None:
    # Given arrivals before, just before, exactly at, and after the 20-second end.
    recipe = overlap_plan(at(0.0), at(19.5, 2.0), at(20.0), at(25.0))

    # When the plan runs.
    report = run(overlap_manifest(2), recipe)

    # Then the last two are never submitted and the second is cut at the end.
    assert report.status == "completed" and report.reasons == ()
    assert report.submitted == 2
    assert receipts(report) == [
        (0.0, 0.0, 1.0, "succeeded"),
        (19.5, 19.5, 20.0, "timed_out"),
    ]
    assert report.load_elapsed_seconds == 20.0


def test_operation_count_when_target_is_reached_excludes_later_steps() -> None:
    # Given three scripted arrivals and a termination target of two operations.
    recipe = overlap_plan(at(0.0), at(1.0), at(2.0))

    # When the plan runs.
    report = run(overlap_manifest(2, "operation_count", 2), recipe)

    # Then the third step never arrives.
    assert report.status == "completed" and report.submitted == 2
    assert [item.arrival_seconds for item in schedule(report).receipts] == [0.0, 1.0]
    assert report.load_elapsed_seconds == 2.0


def test_zero_duration_when_operations_share_an_instant_settles_peaks() -> None:
    # Given instantaneous operations arriving together at a limit of one.
    recipe = overlap_plan(at(0.0, 0.0), at(0.0, 0.0), at(0.0, 0.0))

    # When the plan runs.
    report = run(overlap_manifest(1, "operation_count", 3), recipe)

    # Then nothing stays queued or active once the instant settles.
    assert receipts(report) == [(0.0, 0.0, 0.0, "succeeded")] * 3
    assert schedule(report).peaks == Peaks(
        active=0, queued=0, per_action=(("inspect", 0),)
    )
    assert report.status == "completed"


def test_asset_cap_when_admission_would_exceed_it_cancels_the_waiter() -> None:
    # Given three creations arriving together against a cap of two assets.
    recipe = overlap_plan(
        at(0.0, 2.0, "create"), at(0.0, 2.0, "create"), at(0.0, 2.0, "create")
    )

    # When the third reaches admission.
    report = run(overlap_manifest(3, assets=2), recipe)

    # Then the stop cancels it without an asset and the two active ones drain.
    assert report.status == "stopped" and report.reasons == ("asset_limit",)
    assert receipts(report) == [
        (0.0, 0.0, 2.0, "succeeded"),
        (0.0, 0.0, 2.0, "succeeded"),
        (0.0, None, 0.0, "cancelled"),
    ]
    assert [item.identity for item in report.ledger] == ["fake-1", "fake-2"]
    assert report.cleanup.attempted == tuple(reversed(report.ledger))
    assert report.command_count == 2 and report.provider_calls == 4


@pytest.mark.parametrize("change", ["opt_in", "provider", "endpoint", "asset"])
def test_scheduled_plan_when_authority_is_missing_is_rejected_before_driver(
    change: str,
) -> None:
    # Given a scheduled plan under a manifest whose limit permits overlap.
    recipe = overlap_plan(at(0.0, 1.0, "create"), at(0.0))
    match change:
        case "opt_in":
            recipe = recipe.model_copy(update={"opt_in": False})
        case "provider":
            recipe = recipe.model_copy(update={"provider": "real"})
        case "endpoint":
            recipe = recipe.model_copy(
                update={
                    "steps": (
                        recipe.steps[0].model_copy(update={"endpoint": "not-allowed"}),
                        recipe.steps[1],
                    )
                }
            )
        case "asset":
            recipe = recipe.model_copy(
                update={
                    "steps": (
                        recipe.steps[0].model_copy(
                            update={"asset": "example-rollback"}
                        ),
                        recipe.steps[1],
                    )
                }
            )

    # When it is run with driver and scheduler construction forbidden.
    with (
        patch(
            "scripts.fleet_harness.runner.FakeDriver",
            side_effect=AssertionError("preflight called adapter"),
        ),
        patch(
            "scripts.fleet_harness.runner.Simulation",
            side_effect=AssertionError("preflight scheduled"),
        ),
    ):
        report = run(overlap_manifest(2), recipe)

    # Then declared concurrency grants nothing and an empty receipt set remains.
    assert report.status == "rejected" and report.reasons
    assert report.provider_calls == report.command_count == report.submitted == 0
    assert report.cleanup.attempted == report.ledger == ()
    assert report.schedule == Schedule(peaks=Peaks(active=0, queued=0), receipts=())


def test_failure_when_scheduled_operation_raises_still_runs_exact_cleanup() -> None:
    # Given two creations in flight and a driver whose first settlement raises.
    cleaned: list[Cleanup] = []

    class Failing(FakeDriver):
        @override
        def finish(self, operation: Operation) -> tuple[Observation, ...]:
            raise RuntimeError(f"injected {operation.launch.submission}")

        @override
        def cleanup(self, plan: Plan, seconds: float) -> Cleanup:
            cleaned.append(result := super().cleanup(plan, seconds))
            return result

    recipe = overlap_plan(at(0.0, 1.0, "create"), at(0.5, 3.0, "create"))

    # When the exception escapes the load loop.
    with (
        patch("scripts.fleet_harness.runner.FakeDriver", Failing),
        pytest.raises(RuntimeError, match="injected 1"),
    ):
        run(overlap_manifest(2), recipe)

    # Then every acquired identity is still removed once, newest first.
    assert len(cleaned) == 1
    assert [item.identity for item in cleaned[0].attempted] == ["fake-2", "fake-1"]
    assert cleaned[0].removed == cleaned[0].attempted and not cleaned[0].residual


@pytest.mark.parametrize("timeout", [False, True])
def test_cleanup_failure_when_scheduled_run_ends_reports_exact_residual(
    timeout: bool,
) -> None:
    # Given an otherwise clean overlapping run whose cleanup fails or runs out of time.
    recipe = overlap_plan(at(0.0, 1.0, "create"), at(0.0)).model_copy(
        update={"cleanup_seconds_per_asset": 100.0}
        if timeout
        else {"cleanup_fail_assets": ("example-container",)}
    )

    # When it runs.
    report = run(overlap_manifest(2, "operation_count", 2), recipe)

    # Then residuals, call accounting and receipts all stay visible.
    assert report.status == "stopped" and report.reasons == ("cleanup_residual",)
    assert report.cleanup.residual == report.ledger == report.cleanup.attempted
    assert report.cleanup.timed_out is timeout
    assert report.provider_calls == report.command_count + len(report.cleanup.attempted)
    assert {item[3] for item in receipts(report)} == {"succeeded"}
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_report_when_scheduled_round_trips_and_old_sequential_json_imports() -> None:
    # Given a scheduled report and a sequential one in the pre-schedule JSON shape.
    scheduled = overlapped()
    old = json.loads(run(manifest(), plan()).model_dump_json())
    del old["schedule"]
    for step in old["steps"]:
        del step["arrival_seconds"]

    # When both cross the validation boundary.
    imported = RunReport.model_validate_json(json.dumps(old))

    # Then the schedule survives exactly and the old report is simply sequential.
    assert RunReport.model_validate_json(scheduled.model_dump_json()) == scheduled
    assert imported.schedule is None
    assert all(step.arrival_seconds is None for step in imported.steps)


@pytest.mark.parametrize(
    ("defect", "code"),
    [
        ("swap", "schedule_order"),
        ("fifo", "schedule_order"),
        ("peaks", "schedule_peaks"),
        ("action_peaks", "schedule_peaks"),
        ("action_limit", "schedule_concurrency"),
        ("action_mismatch", "schedule_binding"),
        ("action_undeclared", "schedule_binding"),
        ("limit", "schedule_concurrency"),
        ("sample_time", "schedule_times"),
        ("sample_order", "schedule_times"),
        ("deadline", "schedule_times"),
        ("window", "schedule_times"),
        ("outcome", "schedule_times"),
        ("offset", "schedule_binding"),
        ("repetitions", "schedule_binding"),
        ("removed", "schedule_binding"),
        ("cancelled", "schedule_binding"),
        ("sequential", "schedule_binding"),
    ],
)
def test_report_rejects_when_scheduled_import_is_contradictory(
    defect: Literal[
        "swap",
        "fifo",
        "peaks",
        "action_peaks",
        "action_limit",
        "action_mismatch",
        "action_undeclared",
        "limit",
        "sample_time",
        "sample_order",
        "deadline",
        "window",
        "outcome",
        "offset",
        "repetitions",
        "removed",
        "cancelled",
        "sequential",
    ],
    code: str,
) -> None:
    # Given the JSON form of a sound overlapping report and one contradiction.
    raw = json.loads(overlapped().model_dump_json())
    rows = raw["schedule"]["receipts"]
    match defect:
        case "swap":
            rows[0], rows[1] = rows[1], rows[0]
        case "fifo":
            rows[1]["admitted_seconds"] = 2.5
        case "peaks":
            raw["schedule"]["peaks"]["active"] = 1
        case "action_peaks":
            raw["schedule"]["peaks"]["per_action"][0][1] = 1
        case "action_limit":
            next(
                op
                for op in raw["workload"]["operation_mix"]
                if op["action"] == "inspect"
            )["concurrency"] = 1
        case "action_mismatch" | "action_undeclared":
            action = "create" if defect == "action_mismatch" else "pull"
            rows[0]["action"] = action
            raw["schedule"]["peaks"]["per_action"] = (
                [[action, 1], ["inspect", 2]]
                if action == "create"
                else [["inspect", 2], [action, 1]]
            )
        case "limit":
            raw["workload"]["concurrent_submissions"] = 1
            for operation in raw["workload"]["operation_mix"]:
                operation["concurrency"] = 1
        case "sample_time":
            sample = next(
                s
                for s in raw["samples"]
                if s["submission"] == 3 and s["boundary"] == "selected_cli"
            )
            sample["started_at_seconds"] = 2.5
        case "sample_order":
            first = next(
                i
                for i, s in enumerate(raw["samples"])
                if s["submission"] == 1 and s["boundary"] == "selected_cli"
            )
            raw["samples"][first : first + 2] = raw["samples"][first : first + 2][::-1]
        case "deadline":
            raw["operation_timeout_seconds"] = 1.0
        case "window":
            raw["workload"]["duration_seconds"] = 1.0
        case "outcome":
            rows[0]["outcome"] = "failed"
        case "offset":
            raw["steps"][1]["arrival_seconds"] = 0.6
        case "repetitions":
            raw["repetitions"] = 2
        case "removed":
            raw["schedule"] = None
        case "cancelled":
            raw = json.loads(stopped().model_dump_json())
            raw.update(status="completed", reasons=[])
        case "sequential":
            raw = json.loads(run(manifest(), plan()).model_dump_json())
            raw["schedule"] = {"peaks": {"active": 0, "queued": 0}, "receipts": []}
        case unreachable:
            assert_never(unreachable)

    # When the report crosses the validation boundary.
    with pytest.raises(ValidationError) as caught:
        RunReport.model_validate_json(json.dumps(raw))

    # Then one fixed code names the first contradiction.
    assert {error["type"] for error in caught.value.errors()} == {code}


def test_queue_lease_retry_rejoins_after_simultaneous_arrival() -> None:
    recipe = overlap_plan(
        at(0.0, 2.5),
        at(0.0, 0.5, queue_lease_seconds=1.0, max_queue_attempts=4),
        at(1.0, 0.5),
    )
    report = run(overlap_manifest(1, "operation_count", 3), recipe)

    assert receipts(report) == [
        (0.0, 0.0, 2.5, "succeeded"),
        (0.0, 3.0, 3.5, "succeeded"),
        (1.0, 2.5, 3.0, "succeeded"),
    ]
    attempt_rows = schedule(report).receipts[1].attempts
    assert attempt_rows is not None
    assert [(a.enqueued_seconds, a.ended_seconds) for a in attempt_rows] == [
        (0.0, 1.0),
        (1.0, 2.0),
        (2.0, 3.0),
        (3.0, 3.0),
    ]
    assert [s.seconds for s in report.samples if s.boundary == "queue_wait"] == [
        0.0,
        3.0,
        1.5,
    ]
    assert report.submitted == report.command_count == report.outcomes.succeeded == 3
    assert RunReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize(
    ("attempts", "timeout", "end"), [(2, 10.0, 2.0), (10, 2.5, 2.5)]
)
def test_queue_lease_exhaustion_or_original_deadline_ends_unlaunched(
    attempts: int, timeout: float, end: float
) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 3, error_fraction=1.0),
        overlap_plan(
            at(0.0, 0.1),
            at(0.1, 9.0),
            at(0.1, queue_lease_seconds=1.0, max_queue_attempts=attempts),
            timeout=timeout,
        ),
    )
    row = schedule(report).receipts[2]
    assert row.admitted_seconds is None
    assert row.terminal_seconds == end + 0.1
    assert row.outcome == "timed_out"
    assert report.command_count == 2 and report.submitted == 3


def test_launched_lease_submission_never_retries() -> None:
    report = run(
        overlap_manifest(1, "operation_count", 1),
        overlap_plan(at(0.0, 3.0, queue_lease_seconds=0.5, max_queue_attempts=5)),
    )
    row = schedule(report).receipts[0]
    assert row.attempts is not None
    assert [(a.enqueued_seconds, a.ended_seconds) for a in row.attempts] == [(0.0, 0.0)]
    assert row.outcome == "succeeded" and report.command_count == 1


@pytest.mark.parametrize("backoff", [None, 1.0])
def test_early_stop_cancels_retry_pending_at_same_instant(
    backoff: float | None,
) -> None:
    report = run(
        overlap_manifest(2, "operation_count", 4),
        overlap_plan(
            at(0.0, 5.0),
            at(0.0, 5.0),
            at(
                0.0,
                queue_lease_seconds=1.0,
                max_queue_attempts=3,
                queue_retry_backoff_seconds=backoff,
            ),
            at(0.0, queue_lease_seconds=1.0, max_queue_attempts=1),
        ),
    )
    assert [r.outcome for r in schedule(report).receipts] == [
        "succeeded",
        "succeeded",
        "cancelled",
        "timed_out",
    ]
    assert schedule(report).receipts[2].terminal_seconds == 1.0
    if backoff is not None:
        assert schedule(report).receipts[2].model_dump()["backoffs"] == (
            {"started_seconds": 1.0, "ended_seconds": 1.0},
        )


@pytest.mark.parametrize("defect", ["missing", "gap", "overlap", "lease", "count"])
def test_retry_report_rejects_tampered_lineage(defect: str) -> None:
    report = run(
        overlap_manifest(1, "operation_count", 2),
        overlap_plan(
            at(0.0, 1.5), at(0.0, queue_lease_seconds=1.0, max_queue_attempts=2)
        ),
    )
    raw = json.loads(report.model_dump_json())
    row = raw["schedule"]["receipts"][1]
    if defect == "missing":
        del row["attempts"]
    elif defect == "gap":
        row["attempts"][1]["enqueued_seconds"] = 1.1
    elif defect == "overlap":
        row["attempts"][1]["enqueued_seconds"] = 0.9
    elif defect == "lease":
        raw["steps"][1]["queue_lease_seconds"] = 0.75
    else:
        raw["steps"][1]["max_queue_attempts"] = 1
    with pytest.raises(ValidationError):
        RunReport.model_validate_json(json.dumps(raw))


@pytest.mark.parametrize(
    "fields",
    [
        {"queue_lease_seconds": 0},
        {"queue_lease_seconds": -1},
        {"queue_lease_seconds": float("inf")},
        {"queue_lease_seconds": True},
        {"max_queue_attempts": 0},
        {"max_queue_attempts": True},
        {"max_queue_attempts": 2},
    ],
)
def test_step_rejects_invalid_lease_declarations(fields: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        overlap_plan(at(0.0) | fields)


@pytest.mark.parametrize("field", ["queue_lease_seconds", "max_queue_attempts"])
def test_unscheduled_step_rejects_lease_fields(field: str) -> None:
    raw = json.loads(plan().model_dump_json())
    raw["steps"][0][field] = 1
    with pytest.raises(ValidationError):
        Plan.model_validate_json(json.dumps(raw))


def test_legacy_digests_and_report_shapes_remain_unchanged() -> None:
    sequential = run(manifest(), plan())
    scheduled = overlapped()
    assert (
        sequential.operation_digest
        == "sha256:f3e241c7fc5af586e20ffd9295ddbdbb2b0ce25c3e4550336643ec6b05fe3e6f"
    )
    assert (
        scheduled.operation_digest
        == "sha256:db9fac335b961217aa419cb33f2af1a1dc3de2471af9fae4ab731d16dfb7425f"
    )
    assert "queue_lease_seconds" not in sequential.steps[0].model_dump()
    assert "max_queue_attempts" not in sequential.steps[0].model_dump()
    assert "attempts" not in schedule(scheduled).receipts[0].model_dump()
    assert "backoffs" not in schedule(scheduled).receipts[0].model_dump()
    assert "version" not in schedule(scheduled).model_dump()
    assert "queue_retry_backoff_seconds" not in sequential.steps[0].model_dump()


def test_lease_declaration_changes_operation_digest() -> None:
    declaration = overlap_manifest(1, "operation_count", 1)
    baseline = run(declaration, overlap_plan(at(0.0)))
    leased = run(
        declaration,
        overlap_plan(at(0.0, queue_lease_seconds=1.0, max_queue_attempts=2)),
    )
    assert baseline.operation_digest != leased.operation_digest


def test_expiry_from_a_deep_queue_never_rescans_the_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Given a blocker and many waiters whose leases expire newest first, with
    # every comparison, hash and submission-number read counted.
    waiters = 400

    class Counting(scheduler.Submission):
        __slots__ = ()
        touched = 0

        @override
        def __eq__(self, other: object) -> bool:
            Counting.touched += 1
            return self is other

        @override
        def __hash__(self) -> int:
            Counting.touched += 1
            return id(self)

        @override
        def __getattribute__(self, name: str) -> object:
            if name == "number":
                Counting.touched += 1
            return super().__getattribute__(name)

    monkeypatch.setattr(scheduler, "Submission", Counting)
    recipe = overlap_plan(
        at(0.0, 0.1),
        at(0.0, 9.0),
        *(
            at(0.0, 0.25, queue_lease_seconds=4.0 - 3.0 * n / waiters)
            for n in range(waiters)
        ),
    )

    # When one submission runs at a time.
    report = run(overlap_manifest(1, error_fraction=1.0), recipe)

    # Then every waiter times out unlaunched, newest first, and no departure
    # compared the departing waiter with the ones queued around it.
    ends = [receipt.terminal_seconds for receipt in schedule(report).receipts[2:]]
    assert report.outcomes.succeeded == 2 and report.outcomes.timed_out == waiters
    assert ends == sorted(ends, reverse=True)
    assert schedule(report).peaks.queued == waiters + 1
    assert Counting.touched <= 10 * waiters


def test_inventory_operations_stay_constant_time_as_the_inventory_grows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Given identities that count each comparison, hash and slot or endpoint read.
    count = 400

    class Counting(OwnedResource):
        touched: ClassVar[int] = 0

        @override
        def __eq__(self, other: object) -> bool:
            Counting.touched += 1
            return super().__eq__(other)

        @override
        def __hash__(self) -> int:
            Counting.touched += 1
            return super().__hash__()

        @override
        def __getattribute__(self, name: str) -> object:
            if name in {"slot", "endpoint"}:
                Counting.touched += 1
            return super().__getattribute__(name)

    monkeypatch.setattr(slots, "OwnedResource", Counting)
    driver, lookup = FakeDriver(), slots.Slots(overlap_manifest(assets=count))
    aliases = ("example-local", "example-context")

    def launch(action: Literal["create", "start", "remove"], number: int) -> Operation:
        step = Step(
            scenario="load",
            endpoint=aliases[number % 2],
            action=action,
            asset="example-container",
        )
        resource = lookup.resolve(step, number, driver)
        return driver.begin(step, Launch(number, 1e9, resource, 0.0, 0.0))

    # When many creations through two aliases of one endpoint are looked up by
    # starts, the newest are removed one by one, and cleanup removes the rest.
    for number in range(1, count + 1):
        launch("create", number)
    for number in range(count + 1, 2 * count + 1):
        launch("start", number)
    removed: list[OwnedResource | None] = []
    for number in range(2 * count + 1, 2 * count + count // 2 + 1):
        operation = launch("remove", number)
        driver.finish(operation)
        removed.append(operation.launch.resource)
    cleanup = driver.cleanup(plan(), 1000.0)
    touched = Counting.touched

    # Then work stayed bounded per operation, each removal fell back to the
    # next newest identity of the shared endpoint, and cleanup went newest first.
    assert touched <= 30 * count
    assert removed == list(reversed(driver.ledger))[: count // 2]
    survivors = tuple(driver.ledger[: count - count // 2])
    assert cleanup.attempted == cleanup.removed == tuple(reversed(survivors))
    assert not cleanup.residual and not driver.live


def test_inventory_matches_a_list_scan_under_random_acquire_and_release() -> None:
    # Given a naive list of acquisitions over two slots and two endpoints.
    rng = random.Random(7)
    kinds = (
        ("example-container", "example-rollback"),
        ("example-daemon", "other-daemon"),
    )
    inventory, oracle = Inventory(), list[OwnedResource]()

    for number in range(600):
        # When identities are acquired and released in random order.
        if oracle and rng.random() < 0.4:
            gone = rng.choice(oracle)
            oracle.remove(gone)
            inventory.remove(gone)
        else:
            item = OwnedResource(
                endpoint=rng.choice(kinds[1]),
                kind="container",
                identity=f"fake-{number}",
                slot=rng.choice(kinds[0]),
                namespace="synthetic-offline-run",
                marker="synthetic-owner-marker",
            )
            oracle.append(item)
            inventory.add(item)

        # Then order, snapshots, membership and the latest per key all agree.
        assert list(inventory) == oracle and len(inventory) == len(oracle)
        assert inventory.newest_first() == tuple(reversed(oracle))
        assert all(item in inventory for item in oracle)
        for slot, endpoint in product(*kinds):
            expected = next(
                (
                    i
                    for i in reversed(oracle)
                    if (i.slot, i.endpoint) == (slot, endpoint)
                ),
                None,
            )
            assert inventory.latest(slot, endpoint) == expected


def test_aliases_of_one_endpoint_share_the_latest_identity_through_removals() -> None:
    # Given two creations through different aliases of one effective endpoint.
    recipe = overlap_plan(
        at(0.0, 0.1, "create", endpoint="example-local"),
        at(0.2, 0.1, "create", endpoint="example-context"),
        at(0.4, 0.1, "remove", endpoint="example-local"),
        at(0.6, 0.1, "remove", endpoint="example-context"),
        at(0.8, 0.1, "start", endpoint="example-local"),
    )

    # When each removal and a later start look the slot up through the other alias.
    report = run(overlap_manifest(1, "operation_count", 5), recipe)

    # Then both identities are removed newest first, the start finds none, and
    # nothing remains for cleanup.
    assert [item.identity for item in report.ledger] == ["fake-1", "fake-2"]
    assert [outcome for *_, outcome in receipts(report)] == [
        "succeeded",
        "succeeded",
        "succeeded",
        "succeeded",
        "failed",
    ]
    assert report.cleanup.attempted == () and not report.cleanup.residual


@pytest.mark.parametrize("scheduled", [False, True])
@pytest.mark.parametrize("borrowed_first", [False, True])
def test_ambiguous_ownership_is_rejected_in_either_order_before_the_driver(
    borrowed_first: bool, scheduled: bool
) -> None:
    # Given a removable and a borrowed asset under one ID, built past validation.
    declaration = overlap_manifest(2) if scheduled else manifest()
    removable, borrowed = declaration.ownership.assets
    pair = (removable, borrowed.model_copy(update={"id": removable.id}))
    ambiguous = declaration.model_copy(
        update={
            "ownership": declaration.ownership.model_copy(
                update={"assets": pair[::-1] if borrowed_first else pair}
            )
        }
    )
    recipe = overlap_plan(at(0.0, 1.0, "create")) if scheduled else plan()

    # When it is run with driver, slot lookup and scheduler construction forbidden.
    with (
        patch(
            "scripts.fleet_harness.runner.FakeDriver",
            side_effect=AssertionError("preflight called adapter"),
        ),
        patch(
            "scripts.fleet_harness.runner.Slots",
            side_effect=AssertionError("preflight resolved a slot"),
        ),
        patch(
            "scripts.fleet_harness.runner.Simulation",
            side_effect=AssertionError("preflight scheduled"),
        ),
    ):
        report = run(ambiguous, recipe)

    # Then the order changes nothing: the run is refused with no call or asset.
    assert report.status == "rejected" and report.reasons == ("asset_ambiguous",)
    assert report.provider_calls == report.command_count == report.submitted == 0
    assert report.ledger == report.cleanup.attempted == ()
    with pytest.raises(ValidationError):
        RunnableManifest.model_validate_json(ambiguous.model_dump_json())


def lasting(declaration: RunnableManifest, seconds: float) -> RunnableManifest:
    """Return the manifest with this load duration, its later bounds raised to fit."""
    raw = json.loads(declaration.model_dump_json())
    raw["workload"]["duration_seconds"] = seconds
    raw["budgets"]["sustained_duration_seconds"] = seconds
    for group, field in (
        ("budgets", "early_stop_duration_seconds"),
        ("authorization", "maximum_run_seconds"),
        ("authorization", "expires_after_seconds"),
    ):
        raw[group][field] = max(raw[group][field], seconds)
    return RunnableManifest.model_validate_json(json.dumps(raw))


def fractional_manifest(seconds: float, cleanup: float) -> RunnableManifest:
    """Return a duration manifest ending at `seconds` with this cleanup budget."""
    raw = json.loads(lasting(duration_manifest(), seconds).model_dump_json())
    raw["budgets"]["cleanup_timeout_seconds"] = cleanup
    raw["ownership"]["teardown_timeout_seconds"] = cleanup
    return RunnableManifest.model_validate_json(json.dumps(raw))


@pytest.mark.parametrize(
    ("arrival", "local", "phase", "duration"),
    [
        (0.1, 1e8, {"recovery_seconds": 0.1}, 4e8),
        (70000000.1, 3e8, {"readiness_seconds": 0.3}, 1e9),
        # Cut at the deadline, which the remaining time added to the clock misses.
        (40000000.3, 1e9, {}, 200000000.1),
    ],
)
def test_scheduled_run_at_a_large_offset_passes_its_own_checks(
    arrival: float, local: float, phase: dict[str, object], duration: float
) -> None:
    # Given times whose float spacing exceeds the tolerance of an import.
    step = at(arrival, local, "fault", fault="synthetic-fault-not-authority", **phase)

    report = run(
        lasting(duration_manifest(), duration), overlap_plan(step, timeout=duration)
    )

    # Then every sample starts and ends exactly at a clock reading of its receipt.
    (receipt,) = schedule(report).receipts
    ends = {sample.ended_at_seconds for sample in report.samples}
    assert max(ends) == receipt.terminal_seconds == report.load_elapsed_seconds
    assert {sample.started_at_seconds for sample in report.samples} <= ends | {arrival}
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_operation_cut_at_its_deadline_times_out_exactly_there() -> None:
    # Given a removal from 1.1 seconds, cut by a deadline that rounding just misses.
    assert 1.1 + (5.2 - 1.1) < 5.2
    recipe = overlap_plan(at(0.0, 0.1, "create"), at(1.1, 9.0, "remove"))

    report = run(lasting(overlap_manifest(error_fraction=1.0), 5.2), recipe)

    # Then it neither succeeds an instant early nor removes the resource.
    assert receipts(report)[1] == (1.1, 1.1, 5.2, "timed_out")
    assert generations(report.cleanup.attempted) == ["fake-1"]
    assert report.status == "completed"


def test_sequential_wait_cut_at_its_deadline_launches_nothing() -> None:
    # Given a second submission whose wait outlasts the same kind of deadline.
    recipe = sequence(at(0.0, 1.1), at(0.0, 1.0, queue_seconds=9.0))

    report = run(lasting(overlap_manifest(error_fraction=1.0), 5.2), recipe)

    assert (report.submitted, report.command_count) == (2, 1)
    assert report.outcomes.timed_out == 1
    assert report.load_elapsed_seconds == 5.2


@pytest.mark.parametrize("cleanup", [0.0, 0.1, 7.7, 1e6, 1e9])
@pytest.mark.parametrize("scheduled", [False, True])
@pytest.mark.parametrize(("local", "status"), [(19.7, "completed"), (19.6, "stopped")])
def test_load_time_is_the_clock_before_cleanup_whatever_cleanup_takes(
    local: float, status: str, scheduled: bool, cleanup: float
) -> None:
    # Given a creation ending at, or short of, a fractional duration target.
    readings: list[float] = []

    class Reading(FakeDriver):
        @override
        def cleanup(self, plan: Plan, seconds: float) -> Cleanup:
            readings.append(self.now)
            return super().cleanup(plan, seconds)

    step = at(0.0, local, "create") | (
        {} if scheduled else {"arrival_seconds": None, "asset": "example-container"}
    )
    recipe = overlap_plan(step, timeout=30.0).model_copy(
        update={"cleanup_seconds_per_asset": cleanup}
    )

    # When only the time that cleanup takes varies.
    with patch("scripts.fleet_harness.runner.FakeDriver", Reading):
        report = run(fractional_manifest(19.7, 1e9), recipe)

    # Then the load endpoint is exactly the reading taken before cleanup, and the
    # total and the measured cleanup interval still include it.
    assert readings == [local] and report.load_elapsed_seconds == local
    assert report.status == status
    assert report.elapsed_seconds == local + cleanup
    assert report.cleanup.elapsed_seconds == report.elapsed_seconds - local
    assert RunReport.model_validate_json(report.model_dump_json()) == report


@pytest.mark.parametrize("scheduled", [False, True])
def test_load_time_of_a_rejected_run_is_zero(scheduled: bool) -> None:
    recipe = overlap_plan(at(0.0), at(25.0)) if scheduled else plan()
    declaration = overlap_manifest(2) if scheduled else manifest()

    report = run(declaration, recipe.model_copy(update={"opt_in": False}))

    assert report.status == "rejected"
    assert report.load_elapsed_seconds == report.elapsed_seconds == 0.0
    assert report.cleanup.elapsed_seconds == 0.0


def test_load_time_after_an_early_stop_ends_with_the_drain() -> None:
    # Given a failure at one second while a creation runs on until 3.3 seconds.
    recipe = overlap_plan(
        at(0.0, 1.0, outcome="failed"), at(0.0, 3.3, "create"), at(2.0)
    ).model_copy(update={"cleanup_seconds_per_asset": 1e6})
    raw = json.loads(overlap_manifest(2).model_dump_json())
    raw["budgets"]["cleanup_timeout_seconds"] = 1e6
    raw["ownership"]["teardown_timeout_seconds"] = 1e6

    # When the load stops early and cleanup then takes much longer than the load.
    report = run(RunnableManifest.model_validate_json(json.dumps(raw)), recipe)

    # Then the load ends exactly where the active work drained.
    assert report.reasons == ("failure_limit",)
    assert report.load_elapsed_seconds == 3.3


def sequence(*steps: dict[str, object], repetitions: int = 1) -> Plan:
    """Return a sequential plan of `at` steps, their arrival offsets removed."""
    recipe = overlap_plan(*(step | {"arrival_seconds": None} for step in steps))
    return Plan.model_validate_json(
        json.dumps(
            json.loads(recipe.model_dump_json())
            | {"repetitions": repetitions, "maximum_samples": 1000}
        )
    )


def imported(raw: object) -> list[str]:
    """Return the error codes of importing this report JSON; empty when it is valid."""
    try:
        RunReport.model_validate_json(json.dumps(raw))
    except ValidationError as error:
        return [item["type"] for item in error.errors()]
    return []


def timing_reports() -> dict[str, RunReport]:
    """Return one valid report for each way a load can end."""
    refused = {"opt_in": False}
    late = overlap_plan(at(0.0), at(25.0))
    return {
        "sequential": run(manifest(), plan()),
        "sequential_duration": run(duration_manifest(), duration_plan(7.0, 3)),
        "sequential_short": run(duration_manifest(), duration_plan(7.0, 2)),
        "sequential_asset_limit": run(
            overlap_manifest(assets=1),
            sequence(at(0.0, 1.0, "create"), at(0.0, 1.0, "create")),
        ),
        "sequential_failure": run(
            overlap_manifest(), sequence(at(0.0, 1.5, outcome="failed"), at(0.0))
        ),
        "sequential_rejected": run(manifest(), plan().model_copy(update=refused)),
        "scheduled": overlapped(),
        "scheduled_stopped": stopped(),
        "scheduled_short": run(overlap_manifest(), overlap_plan(at(0.0), at(3.0))),
        # An arrival past the deadline means that the load waited for the deadline.
        "scheduled_duration": run(overlap_manifest(), late),
        "scheduled_no_arrival": run(overlap_manifest(), overlap_plan(at(25.0))),
        "scheduled_duration_limit": run(
            overlap_manifest(2, "operation_count", 2), late
        ),
        # A reached operation count ends the load before that arrival is looked at.
        "scheduled_count": run(overlap_manifest(2, "operation_count", 1), late),
        "scheduled_count_short": run(
            overlap_manifest(2, "operation_count", 5), overlap_plan(at(0.0), at(3.0))
        ),
        "scheduled_rejected": run(overlap_manifest(), late.model_copy(update=refused)),
    }


def test_reports_of_every_load_ending_import_unchanged() -> None:
    reports = timing_reports()

    for name, report in reports.items():
        assert RunReport.model_validate_json(report.model_dump_json()) == report, name

    # The endings really differ: a load may equal, miss or never start its duration.
    assert {
        name: (report.status, report.load_elapsed_seconds, report.reasons)
        for name, report in reports.items()
        if name not in {"sequential", "scheduled"}
    } == {
        "sequential_duration": ("completed", 20.0, ()),
        "sequential_short": ("stopped", 14.0, ("plan_exhausted",)),
        "sequential_asset_limit": ("stopped", 1.0, ("asset_limit",)),
        "sequential_failure": ("stopped", 1.5, ("failure_limit",)),
        "sequential_rejected": ("rejected", 0.0, ("opt_in_required",)),
        "scheduled_stopped": ("stopped", 3.0, ("failure_limit",)),
        "scheduled_short": ("stopped", 4.0, ("plan_exhausted",)),
        "scheduled_duration": ("completed", 20.0, ()),
        "scheduled_no_arrival": ("completed", 20.0, ()),
        "scheduled_duration_limit": ("stopped", 20.0, ("duration_limit",)),
        "scheduled_count": ("completed", 1.0, ()),
        "scheduled_count_short": ("stopped", 4.0, ("plan_exhausted",)),
        "scheduled_rejected": ("rejected", 0.0, ("opt_in_required",)),
    }


@pytest.mark.parametrize("cleanup", [0.1, 1e6, 1e9, 1e16])
def test_report_whose_load_was_derived_from_the_total_still_imports(
    cleanup: float,
) -> None:
    # Given a report saved before the load time was read from the clock directly.
    recipe = overlap_plan(at(0.0, 19.7, "create"), timeout=30.0).model_copy(
        update={"cleanup_seconds_per_asset": cleanup}
    )
    raw = json.loads(run(fractional_manifest(19.7, 1e16), recipe).model_dump_json())
    raw["load_elapsed_seconds"] = (
        raw["elapsed_seconds"] - raw["cleanup"]["elapsed_seconds"]
    )

    # Then its rounding, at the scale of the total, isn't taken for a contradiction.
    assert imported(raw) == []


def test_long_cleanup_does_not_hide_an_edited_load_time() -> None:
    # Given a cleanup so long that the total can't resolve single seconds.
    recipe = overlap_plan(at(0.0, 19.7, "create"), timeout=30.0).model_copy(
        update={"cleanup_seconds_per_asset": 1e16}
    )
    raw = json.loads(run(fractional_manifest(19.7, 1e16), recipe).model_dump_json())
    assert raw["load_elapsed_seconds"] == 19.7

    raw["load_elapsed_seconds"] = 18.5

    assert imported(raw) == ["elapsed_times"]


@pytest.mark.parametrize("boundary", range(4))
@pytest.mark.parametrize(
    "field",
    [
        "recorded",
        "unavailable",
        "values_seconds",
        "p50_seconds",
        "p95_seconds",
        "maximum_seconds",
    ],
)
@pytest.mark.parametrize("scheduled", [False, True])
def test_report_rejects_a_distribution_its_samples_do_not_give(
    scheduled: bool, field: str, boundary: int
) -> None:
    # Given a failure, an unmeasured readiness and, without faults, an empty recovery.
    raw = json.loads((stopped() if scheduled else mixed()).model_dump_json())
    summary = raw["distributions"][boundary]

    # When one summary value of one boundary is altered.
    match field:
        case "recorded" | "unavailable":
            summary[field] += 1
        case "values_seconds":
            summary[field] = [*summary[field], 9.0]
        case _:
            summary[field] = 0.125 if summary[field] is None else summary[field] + 0.125

    # Then the import names the contradiction.
    assert imported(raw) == ["distribution_samples"]


def mixed() -> RunReport:
    """Return a sequential run with a failure, a null readiness and no fault."""
    return run(
        overlap_manifest(error_fraction=1.0),
        sequence(
            at(0.0, 3.0),
            at(0.0, 2.0, outcome="failed", readiness_seconds=1.0),
            at(0.0, 1.0, readiness_seconds=0.5),
        ),
    )


@pytest.mark.parametrize("change", ["unsorted", "successes", "missing", "swapped"])
def test_report_rejects_distributions_that_break_the_summary_rules(change: str) -> None:
    raw = json.loads(mixed().model_dump_json())
    summaries = raw["distributions"]
    local = summaries[1]
    assert local["values_seconds"] == [1.0, 2.0, 3.0]
    match change:
        case "unsorted":
            local["values_seconds"] = [3.0, 2.0, 1.0]
        case "successes":
            local.update(recorded=2, values_seconds=[1.0, 3.0], p50_seconds=1.0)
        case "missing":
            del summaries[3]
        case _:
            summaries[0], summaries[1] = summaries[1], summaries[0]

    assert imported(raw) == ["distribution_samples"]


@pytest.mark.parametrize("offset", [-0.25, 0.25])
@pytest.mark.parametrize(
    "path",
    [("load_elapsed_seconds",), ("elapsed_seconds",), ("cleanup", "elapsed_seconds")],
)
def test_report_rejects_an_elapsed_time_its_samples_do_not_give(
    path: tuple[str, ...], offset: float
) -> None:
    # Given every kind of ending, each with one elapsed time altered.
    for name, report in timing_reports().items():
        raw = json.loads(report.model_dump_json())
        target = raw if len(path) == 1 else raw[path[0]]
        target[path[-1]] += offset
        if target[path[-1]] < 0:
            continue

        # Then no ending hides it, whether the load overlapped, stopped or never ran.
        assert imported(raw) == ["elapsed_times"], name


def test_report_rejects_load_and_total_moved_together() -> None:
    # Given a load and total that agree with each other but not with the samples.
    for name, report in timing_reports().items():
        for offset in (-0.25, 0.25):
            raw = json.loads(report.model_dump_json())
            raw["load_elapsed_seconds"] += offset
            raw["elapsed_seconds"] += offset
            if raw["load_elapsed_seconds"] >= 0:
                assert imported(raw) == ["elapsed_times"], (name, offset)


@pytest.mark.parametrize(
    "change",
    [
        "outside_window",
        "interval",
        "reversed",
        "overlap",
        "gap",
        "finished_early",
        "duration_limit",
        "rejected_samples",
    ],
)
def test_report_rejects_sequential_times_that_contradict_each_other(
    change: str,
) -> None:
    # Given three sequential inspections; the first has no readiness observation.
    raw = json.loads(mixed().model_dump_json())
    samples = raw["samples"]
    assert [sample["submission"] for sample in samples] == [1, 1, 1, 2, 2, 2, 3, 3, 3]
    match change:
        case "outside_window":
            # The last CLI interval keeps its length but leaves the load window.
            samples[7].update(started_at_seconds=18.0, ended_at_seconds=19.0)
        case "interval":
            samples[4]["ended_at_seconds"] += 0.25
        case "reversed":
            assert samples[2]["seconds"] is None
            samples[2]["started_at_seconds"] = samples[2]["ended_at_seconds"] + 0.25
        case "overlap" | "gap":
            # The last submission moves as a whole, and so does the reported load.
            offset = -0.25 if change == "overlap" else 0.25
            for sample in samples[6:]:
                sample["started_at_seconds"] += offset
                sample["ended_at_seconds"] += offset
            raw["load_elapsed_seconds"] += offset
            raw["elapsed_seconds"] += offset
        case "finished_early":
            # A duration run that ended at 7.5 of 20 seconds can't have completed.
            raw.update(status="completed", reasons=[])
        case "duration_limit":
            raw["reasons"] = ["duration_limit"]
        case _:
            raw.update(status="rejected", reasons=["opt_in_required"])

    assert imported(raw) == ["elapsed_times"]


def faulted() -> RunReport:
    """Return a run whose first fault recovers and whose second never reports it."""
    raw = json.loads(plan().model_dump_json())
    fault = raw["steps"][-1] | {"local_seconds": 1.0}
    raw.update(
        maximum_samples=20,
        steps=[
            fault | {"readiness_seconds": 0.5, "recovery_seconds": 0.75},
            fault | {"readiness_seconds": None, "recovery_seconds": None},
            fault | {"readiness_seconds": 0.5, "recovery_seconds": None},
        ],
    )
    return run(manifest(), Plan.model_validate_json(json.dumps(raw)))


@pytest.mark.parametrize("offset", [-0.25, 0.25])
@pytest.mark.parametrize(
    "fields",
    [
        ("seconds",),
        ("started_at_seconds",),
        ("ended_at_seconds",),
        ("started_at_seconds", "ended_at_seconds"),
    ],
)
def test_report_rejects_any_sample_time_that_moves_on_its_own(
    fields: tuple[str, ...], offset: float
) -> None:
    # Given every boundary, measured and unavailable, of overlapping or serial runs.
    reports = timing_reports() | {"mixed": mixed(), "faulted": faulted()}
    assert {
        (sample.boundary, sample.seconds is None)
        for sample in reports["faulted"].samples
    } >= {("readiness", True), ("recovery", True), ("recovery", False)}

    # When one duration, edge or whole interval of one sample moves.
    moved = 0
    for name, report in reports.items():
        for index in range(len(report.samples)):
            raw = json.loads(report.model_dump_json())
            sample = raw["samples"][index]
            if any(sample[field] is None for field in fields) or any(
                sample[field] + offset < 0 for field in fields
            ):
                continue
            for field in fields:
                sample[field] += offset
            moved += 1

            # Then the rest of its submission still tells that it moved.
            assert len(codes := imported(raw)) == 1, (name, index)
            assert codes[0] in {
                "distribution_samples",
                "elapsed_times",
                "schedule_times",
            }, (name, index)
    assert moved > 10


@pytest.mark.parametrize(
    ("name", "status", "reasons"),
    [
        # The load reached its duration, by working or by waiting for an arrival.
        ("sequential_duration", "stopped", ["plan_exhausted"]),
        ("scheduled_duration", "stopped", ["plan_exhausted"]),
        # It submitted its one operation, or two of five.
        ("scheduled_count", "stopped", ["plan_exhausted"]),
        ("scheduled_count_short", "completed", []),
        # A script only counts as exhausted when nothing else stopped the load.
        ("scheduled_short", "stopped", ["failure_limit", "plan_exhausted"]),
    ],
)
def test_report_rejects_an_ending_that_its_load_contradicts(
    name: str, status: str, reasons: list[str]
) -> None:
    raw = json.loads(timing_reports()[name].model_dump_json())

    raw.update(status=status, reasons=reasons)

    assert imported(raw) == ["elapsed_times"]


def reused(cleanup: float = 0.1, fail: bool = False) -> RunReport:
    """Return a run that acquired one slot three times and removed the second.

    `fake-1` and `fake-4` are live when cleanup starts; `fake-2` is stale.
    """
    recipe = sequence(
        at(0.0, 1.0, "create"),
        at(0.0, 1.0, "create"),
        at(0.0, 1.0, "remove"),
        at(0.0, 1.0, "create"),
    ).model_copy(
        update={
            "cleanup_seconds_per_asset": cleanup,
            "cleanup_fail_assets": ("example-container",) if fail else (),
        }
    )
    return run(overlap_manifest(1, "operation_count", 4, assets=3), recipe)


def generations(resources: tuple[OwnedResource, ...]) -> list[str]:
    """Return the identity of each resource, in order."""
    return [resource.identity for resource in resources]


@pytest.mark.parametrize(
    ("report", "attempted", "removed", "residual", "timed_out"),
    [
        (reused(), ["fake-4", "fake-1"], ["fake-4", "fake-1"], [], False),
        (reused(fail=True), ["fake-4", "fake-1"], [], ["fake-1", "fake-4"], False),
        # The budget runs out during the second removal, or right after the first.
        (reused(3.0), ["fake-4", "fake-1"], ["fake-4"], ["fake-1"], True),
        (reused(5.0), ["fake-4"], ["fake-4"], ["fake-1"], True),
        (reused(6.0), ["fake-4"], [], ["fake-1", "fake-4"], True),
        (stopped(), ["fake-2"], ["fake-2"], [], False),
        (overlapped(), [], [], [], False),
    ],
    ids=["full", "failed", "clipped", "unattempted", "none", "stopped", "empty"],
)
def test_valid_cleanup_receipts_round_trip(
    report: RunReport,
    attempted: list[str],
    removed: list[str],
    residual: list[str],
    timed_out: bool,
) -> None:
    # Given a full, failed, partial or empty cleanup of a reused slot.
    cleanup = report.cleanup
    assert generations(cleanup.attempted) == attempted
    assert generations(cleanup.removed) == removed
    assert generations(cleanup.residual) == residual
    assert cleanup.timed_out is timed_out

    # Then it imports unchanged, with one provider call for each attempt.
    assert RunReport.model_validate_json(report.model_dump_json()) == report
    assert report.provider_calls == report.command_count + len(attempted)


@pytest.mark.parametrize("entry", ["attempted", "removed", "residual", "ledger"])
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("endpoint", "other-daemon"),
        ("namespace", "other-run"),
        ("marker", "other-marker"),
        ("kind", "volume"),
        ("slot", "other-slot"),
        ("identity", "fake-3"),
    ],
)
def test_report_rejects_a_cleanup_owner_field_the_ledger_does_not_have(
    entry: str, field: str, value: str
) -> None:
    # Given a partial cleanup with one attempt removed and one left behind.
    raw = json.loads(reused(3.0).model_dump_json())
    rows = raw["ledger"] if entry == "ledger" else raw["cleanup"][entry]

    # When one owner field of one entry changes and every count stays the same.
    # In the ledger it is the generation that the workload itself removed.
    rows[1 if entry == "ledger" else 0][field] = value

    assert imported(raw) == ["cleanup_receipts"]


@pytest.mark.parametrize(
    "change",
    [
        "stale_attempt",
        "stale_residual",
        "repeated_attempt",
        "repeated_removal",
        "unattempted_removal",
        "removed_and_residual",
        "oldest_first",
        "residual_dropped",
        "residual_reordered",
        "not_timed_out",
        "timed_out_when_empty",
        "residual_reason",
        "unearned_removal",
        "ledger_reordered",
        "ledger_extended",
    ],
)
def test_report_rejects_cleanup_receipts_that_contradict_the_inventory(
    change: str,
) -> None:
    # Given one valid cleanup per contradiction; provider calls always still add up.
    base = {
        "repeated_removal": reused(),
        "oldest_first": reused(),
        "timed_out_when_empty": reused(),
        "unattempted_removal": reused(5.0),
        "not_timed_out": reused(5.0),
        "residual_reordered": reused(fail=True),
    }.get(change, reused(3.0))
    raw = json.loads(base.model_dump_json())
    cleanup, ledger = raw["cleanup"], raw["ledger"]
    first, stale, last = ledger
    match change:
        case "stale_attempt":
            cleanup["attempted"] = [last, stale]
        case "stale_residual":
            cleanup["residual"] = [stale]
        case "repeated_attempt":
            cleanup["attempted"] = [last, last]
        case "repeated_removal":
            cleanup["removed"] = [last, last]
        case "unattempted_removal":
            cleanup.update(removed=[last, first], residual=[], timed_out=False)
            raw.update(status="completed", reasons=[])
        case "removed_and_residual":
            cleanup["residual"] = [first, last]
        case "oldest_first":
            cleanup.update(attempted=[first, last], removed=[first, last])
        case "residual_dropped":
            cleanup.update(residual=[], timed_out=False)
            raw.update(status="completed", reasons=[])
        case "residual_reordered":
            cleanup["residual"] = [last, first]
        case "not_timed_out":
            cleanup["timed_out"] = False
        case "timed_out_when_empty":
            cleanup["timed_out"] = True
        case "residual_reason":
            raw.update(status="completed", reasons=[])
        case "unearned_removal":
            # The workload's own removal is relabelled as a failure.
            for sample in raw["samples"]:
                if sample["submission"] == 3:
                    sample.update(outcome="failed", reason="operation_failed")
            raw["outcomes"].update(succeeded=3, failed=1)
        case "ledger_reordered":
            ledger[0], ledger[1] = ledger[1], ledger[0]
        case _:
            ledger.append(last | {"identity": "fake-5"})

    assert imported(raw) == ["cleanup_receipts"]


def test_overlapping_removal_receipts_follow_the_generation_live_at_admission() -> None:
    # Given a removal admitted while the first generation was the latest, and a
    # second generation created before that removal took effect.
    report = run(
        overlap_manifest(2, "operation_count", 3),
        overlap_plan(
            at(0.0, 1.0, "create"), at(1.0, 2.0, "remove"), at(1.5, 1.0, "create")
        ),
    )
    first, second = report.ledger

    # Then cleanup removes the second one, and a receipt naming the first is stale.
    assert report.cleanup.attempted == report.cleanup.removed == (second,)
    raw = json.loads(report.model_dump_json())
    assert imported(raw) == []
    raw["cleanup"].update(
        attempted=[json.loads(first.model_dump_json())],
        removed=[json.loads(first.model_dump_json())],
    )
    assert imported(raw) == ["cleanup_receipts"]


@pytest.mark.parametrize("limit", [1, 2, 3])
def test_instant_removals_of_one_slot_import_under_every_concurrency(
    limit: int,
) -> None:
    # Given two live generations, then removals and a creation in one instant.
    report = run(
        overlap_manifest(limit, error_fraction=1.0, assets=3),
        overlap_plan(
            at(0.0, 0.0, "create"),
            at(0.5, 0.0, "create"),
            at(1.0, 0.0, "remove"),
            at(1.0, 0.0, "remove"),
            at(1.0, 0.0, "create"),
            at(1.0, 0.5, "remove"),
        ),
    )

    # Then the outcome depends on what was admitted together, and always imports.
    outcomes = [row[3] for row in receipts(report)]
    assert outcomes[2] == "succeeded"
    assert outcomes[3] == ("succeeded" if limit == 1 else "failed")
    assert RunReport.model_validate_json(report.model_dump_json()) == report


def test_report_without_steps_for_its_submissions_is_rejected() -> None:
    raw = json.loads(run(manifest(), plan()).model_dump_json())
    raw.update(steps=[], operation_digest=operation_digest(()))

    assert imported(raw) == ["cleanup_receipts"]


def test_scripted_cancellation_that_stops_the_load_is_reported() -> None:
    # Given an operation that is launched, ends cancelled and so stops the load.
    report = run(
        overlap_manifest(1), overlap_plan(at(0.0, 1.0, outcome="cancelled"), at(0.5))
    )

    # Then the waiter is cancelled at that instant and the report still validates.
    assert report.reasons == ("failure_limit",)
    assert receipts(report) == [
        (0.0, 0.0, 1.0, "cancelled"),
        (0.5, None, 1.0, "cancelled"),
    ]
    assert RunReport.model_validate_json(report.model_dump_json()) == report
