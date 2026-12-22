"""Evidence completeness is independent of qualification or claimed provenance."""

import json
import math
from pathlib import Path
from typing import Final

import pytest
from pydantic import JsonValue, TypeAdapter

from scripts.fleet_contract.manifest import Manifest
from scripts.fleet_contract.report import Evidence, classify
from scripts.fleet_contract.results import RunResult
from scripts.fleet_contract.support import SupportMatrix
from scripts.fleet_harness.export import export_result
from scripts.fleet_harness.models import RunnableManifest
from scripts.fleet_harness.records import RunReport
from scripts.fleet_harness.runner import run
from tests.pywhales.test_fleet_harness import (
    at,
    fractional_manifest,
    overlap_manifest,
    overlap_plan,
)

FIXTURES: Final = (
    Path(__file__).resolve().parents[2] / "scripts/fleet_contract/fixtures"
)
JSON_OBJECT: Final = TypeAdapter(dict[str, JsonValue])


def evidence(result: RunResult) -> Evidence:
    """Bind fixture observations to the actual typed manifest and support matrix."""
    return Evidence(
        manifest=Manifest.model_validate_json(
            (FIXTURES / "synthetic-runnable.json").read_text()
        ),
        support=SupportMatrix.model_validate_json(
            (FIXTURES / "support-matrix.json").read_text()
        ),
        result=result,
    )


def test_complete_example_when_synthetic_never_qualifies() -> None:
    result = RunResult.model_validate_json(
        (FIXTURES / "synthetic-result.json").read_text()
    )

    report = classify(evidence(result))

    assert report.schema_valid and report.evidence_complete
    assert report.qualification == "unqualified"
    assert report.criteria == "passed"
    assert {
        "synthetic_non_authorizing",
        "support_unapproved",
        "independent_review_required",
    } <= set(report.flags)
    assert report.distributions[0].measured_count == 2
    assert report.distributions[0].percentiles[-1].seconds == 0.2


def test_incomplete_fixture_when_failures_are_retained() -> None:
    result = RunResult.model_validate_json(
        (FIXTURES / "incomplete-result.json").read_text()
    )

    report = classify(evidence(result))

    assert not report.evidence_complete
    assert report.qualification == "unqualified" and report.criteria == "unknown"
    assert report.evidence.result.outcomes.accounted == 7
    assert (
        result.outcomes.failed,
        result.outcomes.rejected,
        result.outcomes.cancelled,
        result.outcomes.unknown,
        result.outcomes.timed_out,
    ) == (1, 1, 1, 1, 1)
    assert {
        "latency_missing",
        "latency_excluded",
        "cleanup_incomplete",
        "declared_missing_evidence",
        "declared_excluded_evidence",
        "high_water_missing",
    } <= set(report.flags)
    assert report.distributions[0].expected_count == 7
    assert report.distributions[0].measured_count == 5


@pytest.mark.parametrize(
    ("field", "value", "flag"),
    [
        ("latency", [], "latency_missing"),
        ("high_water", [], "high_water_missing"),
        ("elapsed_seconds", None, "duration_stability_missing"),
        ("authorization_record", None, "authorization_record_mismatch"),
        ("observed_versions", None, "environment_missing_or_mismatched"),
        ("cleanup_receipt_ref", None, "receipts_missing"),
        ("excluded_evidence", ["failed-samples"], "declared_excluded_evidence"),
        (
            "outcomes",
            {
                "succeeded": 1,
                "failed": 0,
                "rejected": 0,
                "cancelled": 0,
                "unknown": 0,
                "timed_out": 0,
            },
            "outcome_accounting_incomplete",
        ),
        ("endpoint_aliases", ["unknown"], "endpoint_alias_mismatch"),
        ("early_stopped", True, "early_stopped"),
    ],
)
def test_unqualified_when_required_evidence_is_missing(
    field: str, value: JsonValue, flag: str
) -> None:
    data = JSON_OBJECT.validate_json((FIXTURES / "synthetic-result.json").read_text())
    data[field] = value
    result = RunResult.model_validate_json(json.dumps(data))

    report = classify(evidence(result))

    assert not report.evidence_complete
    assert report.qualification == "unqualified"
    assert flag in report.flags


def test_omitted_failure_when_denominator_is_preserved() -> None:
    data = JSON_OBJECT.validate_json((FIXTURES / "synthetic-result.json").read_text())
    data["outcomes"] = {
        "succeeded": 1,
        "failed": 1,
        "rejected": 0,
        "cancelled": 0,
        "unknown": 0,
        "timed_out": 0,
    }
    result = RunResult.model_validate_json(json.dumps(data))

    report = classify(evidence(result))

    assert report.qualification == "unqualified"
    assert not report.evidence_complete
    assert "outcome_samples_mismatch" in report.flags


def test_failed_criteria_when_complete_evidence_exceeds_latency_budget() -> None:
    data = JSON_OBJECT.validate_json((FIXTURES / "synthetic-result.json").read_text())
    latencies = data["latency"]
    assert isinstance(latencies, list) and isinstance(latencies[0], dict)
    samples = latencies[0]["samples"]
    assert isinstance(samples, list) and isinstance(samples[0], dict)
    samples[0]["seconds"] = 9.0

    report = classify(evidence(RunResult.model_validate_json(json.dumps(data))))

    assert report.evidence_complete
    assert report.criteria == "failed" and report.qualification == "unqualified"


def test_operator_claim_when_all_evidence_is_self_declared() -> None:
    original = evidence(
        RunResult.model_validate_json((FIXTURES / "synthetic-result.json").read_text())
    )
    data = JSON_OBJECT.validate_json(original.model_dump_json())
    manifest, result = data["manifest"], data["result"]
    assert isinstance(manifest, dict) and isinstance(result, dict)
    manifest["provenance"] = result["provenance"] = "operator_declared"
    auth = manifest["authorization"]
    assert isinstance(auth, dict)
    auth["purpose"] = "operator_declared"

    report = classify(Evidence.model_validate_json(json.dumps(data)))

    assert report.evidence_complete
    assert report.qualification == "unqualified"
    assert report.review_required == "independent_maintainer_and_operator"


def test_supported_claim_when_review_references_are_not_authentication() -> None:
    original = evidence(
        RunResult.model_validate_json((FIXTURES / "synthetic-result.json").read_text())
    )
    data = JSON_OBJECT.validate_json(original.model_dump_json())
    matrix = data["support"]
    assert isinstance(matrix, dict)
    rows = matrix["rows"]
    assert isinstance(rows, list) and isinstance(rows[2], dict)
    rows[2].update(
        {
            "status": "supported",
            "provenance": "operator_declared",
            "approval_ref": "claimed-review",
            "evidence_refs": ["claimed-receipt"],
        }
    )

    report = classify(Evidence.model_validate_json(json.dumps(data)))

    assert report.evidence_complete
    assert report.qualification == "unqualified"
    assert "independent_review_required" in report.flags


def settle(data: dict[str, JsonValue], boundaries: set[str], submission: int) -> None:
    """Fail one submission at the named latency boundaries of a fixture result."""
    latencies = data["latency"]
    assert isinstance(latencies, list)
    for item in latencies:
        assert isinstance(item, dict) and isinstance(item["samples"], list)
        for sample in item["samples"]:
            assert isinstance(sample, dict)
            if item["boundary"] in boundaries and sample["submission"] == submission:
                sample.update({"outcome": "failed", "seconds": 9.0})


def test_consistent_failure_timings_when_the_full_distribution_is_retained() -> None:
    data = JSON_OBJECT.validate_json((FIXTURES / "synthetic-result.json").read_text())
    data["outcomes"] = {
        "succeeded": 1,
        "failed": 1,
        "rejected": 0,
        "cancelled": 0,
        "unknown": 0,
        "timed_out": 0,
    }
    settle(data, {"queue_wait", "selected_cli", "readiness"}, 1)

    report = classify(evidence(RunResult.model_validate_json(json.dumps(data))))

    assert report.evidence_complete
    assert report.criteria == "failed"
    assert report.distributions[0].percentiles[-1].seconds == 9.0


def test_failure_timings_when_the_full_distribution_is_retained() -> None:
    data = JSON_OBJECT.validate_json((FIXTURES / "synthetic-result.json").read_text())
    data["outcomes"] = {
        "succeeded": 1,
        "failed": 1,
        "rejected": 0,
        "cancelled": 0,
        "unknown": 0,
        "timed_out": 0,
    }
    settle(data, {"queue_wait"}, 1)

    report = classify(evidence(RunResult.model_validate_json(json.dumps(data))))

    assert not report.evidence_complete and report.criteria == "unknown"
    assert report.qualification == "unqualified"
    assert "submission_outcome_conflict" in report.flags
    assert report.distributions[0].percentiles[-1].seconds == 9.0


def test_submission_outcome_when_other_boundaries_disagree_with_aggregate() -> None:
    data = JSON_OBJECT.validate_json((FIXTURES / "synthetic-result.json").read_text())
    settle(data, {"selected_cli"}, 2)

    report = classify(evidence(RunResult.model_validate_json(json.dumps(data))))

    assert not report.evidence_complete
    assert {"submission_outcome_conflict", "outcome_samples_mismatch"} <= set(
        report.flags
    )


def exported(report: RunReport, declaration: RunnableManifest) -> Evidence:
    """Bind a harness export to the contract manifest and the unapproved matrix."""
    return Evidence(
        manifest=Manifest.model_validate_json(declaration.model_dump_json()),
        support=SupportMatrix.model_validate_json(
            (FIXTURES / "support-matrix.json").read_text()
        ),
        result=export_result(report, declaration),
    )


def test_overlapping_export_when_synthetic_never_qualifies() -> None:
    # Given a completed overlapping simulation with a queued waiter.
    declaration = overlap_manifest(2, "operation_count", 3)
    simulation = run(
        declaration,
        overlap_plan(at(0.0, 1.0, readiness_seconds=0.5), at(0.0, 2.0), at(0.5, 1.0)),
    )

    # When its synthetic export is classified against the unapproved matrix.
    report = classify(exported(simulation, declaration))

    # Then overlap never turns simulation into permission or qualification.
    assert simulation.status == "completed" and simulation.schedule is not None
    assert report.qualification == "unqualified" and not report.evidence_complete
    assert report.evidence.result.provenance == "synthetic"
    assert report.evidence.result.authorization_record is None
    assert {
        "synthetic_non_authorizing",
        "support_unapproved",
        "receipts_missing",
        "authorization_record_mismatch",
    } <= set(report.flags)


@pytest.mark.parametrize(
    ("fraction", "outcome"), [(0.5, "cancelled"), (1.0, "timed_out")]
)
def test_unlaunched_submission_when_exported_is_counted_once(
    fraction: float, outcome: str
) -> None:
    # Given a queued creation that never launches: cancelled by the stop, or expired.
    declaration = overlap_manifest(1, "operation_count", 3, fraction)
    simulation = run(
        declaration,
        overlap_plan(
            at(0.0, 1.0, readiness_seconds=0.5),
            at(0.0, 1.0, readiness_seconds=1.0),
            at(0.0, 1.0, "create"),
            timeout=3.0,
        ),
    )

    # When the simulation is exported and classified.
    report = classify(exported(simulation, declaration))

    # Then the third is one all-submissions outcome with no launch evidence.
    result = report.evidence.result
    assert result.populations.all_submissions == result.outcomes.accounted == 3
    assert result.populations.launched_cli == 2
    assert result.outcomes.cancelled == (outcome == "cancelled")
    assert result.outcomes.timed_out == 1 + (outcome == "timed_out")
    assert report.qualification == "unqualified"
    assert not {
        "outcome_samples_mismatch",
        "submission_outcome_conflict",
        "latency_excluded",
        "latency_missing",
    } & set(report.flags)


@pytest.mark.parametrize("backoff", [None, 1.0, "exponential", "jitter"])
def test_retry_export_counts_logical_submissions_and_queue_samples_once(
    backoff: float | str | None,
) -> None:
    declaration = overlap_manifest(1, "operation_count", 2)
    simulation = run(
        declaration,
        overlap_plan(
            at(0.0, 1.5),
            at(
                0.0,
                queue_lease_seconds=1.0,
                max_queue_attempts=2,
                queue_retry_backoff_seconds=backoff
                if isinstance(backoff, float)
                else None,
                queue_retry_exponential={
                    "initial_seconds": 1.0,
                    "max_seconds": 2.0,
                    **(
                        {"jitter": {"seed": 7, "fraction": 0.25}}
                        if backoff == "jitter"
                        else {}
                    ),
                }
                if backoff in ("exponential", "jitter")
                else None,
            ),
        ),
    )
    result = export_result(simulation, declaration)
    queue = next(item for item in result.latency if item.boundary == "queue_wait")
    assert result.populations.all_submissions == result.outcomes.accounted == 2
    expected = 1.5 if backoff is None else 2.0
    if backoff == "jitter":
        # Independently recorded SHA-256 unit for (seed=7, submission=2, attempt=1).
        expected = 1.0 + 1.0 * (1 - 0.25 * 0.30873262866772744)
    assert [(sample.submission, sample.seconds) for sample in queue.samples] == [
        (1, 0.0),
        (2, expected),
    ]
    assert result.populations.launched_cli == 2


@pytest.mark.parametrize(
    ("fraction", "outcome"), [(0.5, "cancelled"), (1.0, "timed_out")]
)
def test_backoff_terminal_export_counts_no_extra_launch(
    fraction: float, outcome: str
) -> None:
    declaration = overlap_manifest(1, "operation_count", 3, fraction)
    simulation = run(
        declaration,
        overlap_plan(
            at(0.0, 0.1),
            at(0.1, 9.0),
            at(
                0.1,
                queue_lease_seconds=1.0,
                max_queue_attempts=4,
                queue_retry_backoff_seconds=8.0,
            ),
            timeout=3.0,
        ),
    )
    report = classify(exported(simulation, declaration))
    result = report.evidence.result
    assert result.populations.all_submissions == result.outcomes.accounted == 3
    assert result.populations.launched_cli == 2
    assert simulation.schedule is not None
    assert simulation.schedule.receipts[2].outcome == outcome
    assert report.qualification == "unqualified"
    assert not {
        "outcome_samples_mismatch",
        "submission_outcome_conflict",
        "latency_excluded",
        "latency_missing",
    } & set(report.flags)


def hundred(percentile: float, maximum: float, unmeasured: int = 0) -> Evidence:
    """Return complete evidence for 100 queue waits of 0.01 to 1.00 seconds."""
    declaration = json.loads((FIXTURES / "synthetic-runnable.json").read_text())
    for item in declaration["measurements"]["latency"]:
        if item["boundary"] == "queue_wait":
            item["percentiles"] = [0.0, percentile, 1.0]
    for budget in declaration["budgets"]["latency"]:
        if budget["boundary"] == "queue_wait":
            budget.update(percentile=percentile, maximum_seconds=maximum)
    data = json.loads((FIXTURES / "synthetic-result.json").read_text())
    data["populations"].update(all_submissions=100)
    data["outcomes"].update(succeeded=100)
    data["latency"][0]["samples"] = [
        {
            "submission": number,
            "outcome": "succeeded",
            "seconds": None if number <= unmeasured else (101 - number) / 100,
            "excluded": False,
            "reason": "unavailable" if number <= unmeasured else "observed",
        }
        for number in range(1, 101)
    ]
    return Evidence(
        manifest=Manifest.model_validate_json(json.dumps(declaration)),
        support=SupportMatrix.model_validate_json(
            (FIXTURES / "support-matrix.json").read_text()
        ),
        result=RunResult.model_validate_json(json.dumps(data)),
    )


@pytest.mark.parametrize(
    ("percentile", "seconds", "criteria"),
    [
        (math.nextafter(0.55, 0.0), 0.55, "passed"),
        (0.55, 0.55, "passed"),
        (math.nextafter(0.55, 1.0), 0.56, "failed"),
        (0.5500001, 0.56, "failed"),
    ],
)
def test_nearest_rank_follows_the_decimal_fraction_at_an_exact_budget(
    percentile: float, seconds: float, criteria: str
) -> None:
    # Given 100 distinct waits and a budget maximum equal to the 55th of them.
    report = classify(hundred(percentile, 0.55))

    # Then only a fraction above 0.55 reads the 56th wait and breaks the budget,
    # the ends stay minimum and maximum, and neither outcome qualifies anything.
    assert report.evidence_complete and report.criteria == criteria
    assert [point.seconds for point in report.distributions[0].percentiles] == [
        0.01,
        seconds,
        1.0,
    ]
    assert report.qualification == "unqualified"


def test_nearest_rank_over_incomplete_waits_keeps_criteria_unknown() -> None:
    # Given one wait of the hundred, the longest, was never measured.
    report = classify(hundred(0.55, 0.54, unmeasured=1))

    # Then the rank comes from the 99 measured waits, and no verdict is given.
    assert report.distributions[0].measured_count == 99
    assert report.distributions[0].percentiles[1].seconds == 0.55
    assert not report.evidence_complete and report.criteria == "unknown"
    assert "latency_population_incomplete" in report.flags

    # And a population without any measurement reports no percentile at all.
    empty = classify(hundred(0.55, 0.54, unmeasured=100))
    assert empty.distributions[0].percentiles == () and empty.criteria == "unknown"


@pytest.mark.parametrize("fraction", [0.07, 0.14, 0.28, 0.55, 0.56])
def test_nearest_rank_is_exact_wherever_the_float_product_overshoots(
    fraction: float,
) -> None:
    report = classify(hundred(fraction, 1.0))

    assert report.distributions[0].percentiles[1].seconds == fraction


@pytest.mark.parametrize("cleanup", [0.1, 1e9])
@pytest.mark.parametrize(("local", "short"), [(19.7, False), (19.6, True)])
def test_exported_load_time_separates_an_exact_fit_from_a_short_run(
    local: float, short: bool, cleanup: float
) -> None:
    # Given a creation that ends exactly at, or just before, the duration target.
    declaration = fractional_manifest(19.7, 1e9)
    recipe = overlap_plan(at(0.0, local, "create"), timeout=30.0).model_copy(
        update={"cleanup_seconds_per_asset": cleanup}
    )

    # When the simulation is exported and classified, however long cleanup took.
    report = classify(exported(run(declaration, recipe), declaration))

    # Then only the short run misses its declared termination threshold.
    assert report.evidence.result.elapsed_seconds == local
    assert ("termination_incomplete" in report.flags) is short
    assert ("early_stopped" in report.flags) is short
    assert report.qualification == "unqualified"
