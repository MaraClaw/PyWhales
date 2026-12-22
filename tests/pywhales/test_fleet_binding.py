"""Report content binding across offline import, export and comparison."""

import hashlib
import json

import pytest
from pydantic import ValidationError

from scripts.fleet_harness.experiment import Baseline, Comparison, Experiment, decide
from scripts.fleet_harness.export import ExportRefused, export_result
from scripts.fleet_harness.models import RunnableManifest
from scripts.fleet_harness.records import RunReport
from scripts.fleet_harness.runner import run
from tests.pywhales.test_fleet_harness import (
    at,
    manifest,
    overlap_manifest,
    overlap_plan,
    plan,
)
from tests.pywhales.transport_fakes import semantics


def test_binding_uses_canonical_json_for_completed_and_rejected_runs() -> None:
    raw = json.loads(manifest().model_dump_json())
    raw["identity"]["owners"]["maintainer"] = "maintainer-é"
    declaration = RunnableManifest.model_validate_json(json.dumps(raw))
    for recipe in (plan(), plan().model_copy(update={"opt_in": False})):
        report = run(declaration, recipe)
        assert report.binding is not None
        for model, digest in (
            (declaration, report.binding.manifest_digest),
            (report.environment, report.binding.environment_digest),
        ):
            payload = json.loads(model.model_dump_json())
            encoded = json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
                allow_nan=False,
            ).encode("utf-8")
            assert digest == "sha256:" + hashlib.sha256(encoded).hexdigest()
        assert RunReport.model_validate_json(report.model_dump_json()) == report
        assert report.environment.platform.endpoints[0].connection_ref == "withheld"


@pytest.mark.parametrize(
    ("group", "field", "value"),
    [
        ("authorization", "record_id", "other-record"),
        ("budgets", "readiness_definition", "other-definition"),
        ("ownership", "teardown_owner", "other-owner"),
        ("topology", "dns_expectation", "other-dns"),
        ("identity", "profile", "other-profile"),
        ("platform", "required_features", ["other-feature"]),
        ("root", "support_row", "other-row"),
        ("connection", "connection_ref", "other-reference"),
        ("artifact", "destination", "other-destination"),
    ],
)
def test_export_refuses_changed_declaration_under_same_revision(
    group: str, field: str, value: str | list[str]
) -> None:
    declaration = manifest()
    report = run(declaration, plan())
    raw = json.loads(declaration.model_dump_json())
    target = {
        "root": raw,
        "connection": raw["platform"]["endpoints"][0],
        "artifact": raw["identity"]["artifacts"][0],
    }.get(group, raw.get(group))
    target[field] = value
    changed = RunnableManifest.model_validate_json(json.dumps(raw))

    with pytest.raises(ExportRefused):
        export_result(report, changed)


@pytest.mark.parametrize("field", ["namespace", "marker", "kind"])
def test_export_refuses_resources_that_the_manifest_does_not_own(field: str) -> None:
    # Given a report whose ledger and cleanup were edited alike, so they agree.
    raw = json.loads(run(manifest(), plan()).model_dump_json())
    cleanup = raw["cleanup"]
    entries = [*raw["ledger"], *cleanup["attempted"], *cleanup["removed"]]
    assert len(entries) == 3
    for resource in entries:
        resource[field] = "volume" if field == "kind" else "someone-else"
    report = RunReport.model_validate_json(json.dumps(raw))

    # Then only the manifest shows that this run could not have acquired them.
    with pytest.raises(ExportRefused):
        export_result(report, manifest())


def test_export_accepts_normalized_equivalent_and_preserves_array_order() -> None:
    declaration = manifest()
    raw = json.loads(declaration.model_dump_json())
    reordered_keys = json.dumps(raw, sort_keys=True, indent=4)
    equivalent = RunnableManifest.model_validate_json(reordered_keys)
    report = run(declaration, plan())
    assert export_result(report, equivalent).provenance == "synthetic"

    raw["workload"]["endpoint_aliases"].reverse()
    changed = RunnableManifest.model_validate_json(json.dumps(raw))
    with pytest.raises(ExportRefused):
        export_result(report, changed)


@pytest.mark.parametrize(
    "defect", ["environment", "digest", "partial", "version", "bool", "null"]
)
def test_report_import_rejects_invalid_binding(defect: str) -> None:
    raw = json.loads(run(manifest(), plan()).model_dump_json())
    if defect == "environment":
        raw["environment"]["python"] = "altered"
    elif defect == "digest":
        raw["binding"]["environment_digest"] = "sha256:" + "f" * 64
    elif defect == "partial":
        del raw["binding"]["manifest_digest"]
    elif defect == "version":
        raw["binding"]["version"] = 2
    elif defect == "bool":
        raw["binding"]["version"] = True
    else:
        raw["binding"] = None
    with pytest.raises(ValidationError):
        RunReport.model_validate_json(json.dumps(raw))


def test_legacy_unbound_report_imports_but_cannot_export_or_match() -> None:
    declaration = manifest()
    raw = json.loads(run(declaration, plan()).model_dump_json())
    del raw["binding"]
    legacy = RunReport.model_validate_json(json.dumps(raw))
    assert legacy.binding is None
    assert RunReport.model_validate_json(legacy.model_dump_json()).binding is None
    with pytest.raises(ExportRefused):
        export_result(legacy, declaration)
    comparison = Comparison(
        cli=legacy,
        candidate=legacy,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    decision = decide(Experiment(comparison=comparison))
    assert decision.comparison_status == "rejected"
    assert "scope.binding_missing" in decision.mismatches
    assert (
        decision.decision == "no_go"
        and decision.candidate_launches == decision.connections == 0
    )


def test_comparison_rejects_same_revision_when_manifest_policy_changes() -> None:
    declaration = manifest()
    raw = json.loads(declaration.model_dump_json())
    raw["authorization"]["record_id"] = "other-record"
    changed = RunnableManifest.model_validate_json(json.dumps(raw))
    comparison = Comparison(
        cli=run(declaration, plan()),
        candidate=run(changed, plan()),
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    decision = decide(Experiment(comparison=comparison))
    assert decision.comparison_status == "rejected"
    assert "scope.manifest_digest" in decision.mismatches


def test_comparison_rejects_independently_bound_environment_change() -> None:
    report = run(manifest(), plan())
    raw = json.loads(report.model_dump_json())
    raw["environment"]["python"] = "another-interpreter"
    encoded = json.dumps(
        raw["environment"], sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("utf-8")
    raw["binding"]["environment_digest"] = (
        "sha256:" + hashlib.sha256(encoded).hexdigest()
    )
    candidate = RunReport.model_validate_json(json.dumps(raw))
    comparison = Comparison(
        cli=report,
        candidate=candidate,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    decision = decide(Experiment(comparison=comparison))
    assert decision.comparison_status == "rejected"
    assert "scope.environment_digest" in decision.mismatches


@pytest.mark.parametrize("mismatch", ["none", "workload", "environment"])
def test_baseline_must_match_cli_workload_and_environment(mismatch: str) -> None:
    report = run(manifest(), plan())
    assert report.binding is not None
    baseline = Baseline(
        provenance="real",
        representative=True,
        independent_review_ref="review",
        operator_objective_ref="objective",
        workload_digest="sha256:" + "f" * 64
        if mismatch == "workload"
        else report.workload_digest,
        environment_digest="sha256:" + "f" * 64
        if mismatch == "environment"
        else report.binding.environment_digest,
        transport_seconds=(2.0,),
        material_overhead_seconds=1.0,
    )
    comparison = Comparison(
        cli=report,
        candidate=report,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    decision = decide(Experiment(baseline=baseline, comparison=comparison))
    if mismatch == "none":
        assert (
            decision.comparison_status == "matched_simulation"
            and not decision.mismatches
        )
    else:
        assert decision.comparison_status == "rejected"
        assert f"baseline.{mismatch}_digest" in decision.mismatches
    assert decision.decision == "no_go" and decision.selected_route == "cli"


EXPONENTIAL = {
    "queue_lease_seconds": 1.0,
    "max_queue_attempts": 3,
    "queue_retry_exponential": {"initial_seconds": 0.5, "max_seconds": 1.0},
}


def test_exponential_policy_keeps_binding_version_and_declaration_digests() -> None:
    declaration = overlap_manifest(1, "operation_count", 2)
    reports = [
        run(declaration, overlap_plan(at(0.0, 1.5), at(0.0) | policy))
        for policy in ({}, EXPONENTIAL)
    ]
    rejected = run(
        declaration,
        overlap_plan(at(0.0, 1.5), at(0.0) | EXPONENTIAL).model_copy(
            update={"opt_in": False}
        ),
    )
    for report in (*reports, rejected):
        assert report.binding is not None and report.binding.version == 1
        assert report.binding == reports[0].binding
        assert RunReport.model_validate_json(report.model_dump_json()) == report
    assert len({report.operation_digest for report in (*reports, rejected)}) == 2
    assert reports[-1].schedule is not None
    assert reports[-1].schedule.model_dump()["version"] == 3
    assert export_result(reports[-1], declaration).provenance == "synthetic"


def test_exponential_report_cannot_export_under_changed_declaration() -> None:
    declaration = overlap_manifest(1, "operation_count", 2)
    report = run(declaration, overlap_plan(at(0.0, 1.5), at(0.0) | EXPONENTIAL))
    raw = json.loads(declaration.model_dump_json())
    raw["authorization"]["record_id"] = "other-record"
    with pytest.raises(ExportRefused):
        export_result(report, RunnableManifest.model_validate_json(json.dumps(raw)))


@pytest.mark.parametrize("change", ["cap", "seed", "fraction"])
def test_comparison_rejects_exponential_candidate_with_changed_policy(
    change: str,
) -> None:
    declaration = overlap_manifest(1, "operation_count", 2)
    reports = [
        run(
            declaration,
            overlap_plan(
                at(0.0, 1.5),
                at(0.0)
                | EXPONENTIAL
                | {
                    "queue_retry_exponential": {
                        "initial_seconds": 0.5,
                        "max_seconds": cap,
                        **(
                            {
                                "jitter": {
                                    "seed": int(cap) if change == "seed" else 7,
                                    "fraction": cap / 4
                                    if change == "fraction"
                                    else 0.5,
                                }
                            }
                            if change != "cap"
                            else {}
                        ),
                    }
                },
            ),
        )
        for cap in (1.0, 2.0)
    ]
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
    assert decision.decision == "no_go" and decision.candidate_launches == 0


def policies() -> RunReport:
    """Return a run whose steps, all launched at once, carry every retry policy."""
    lease = {"queue_lease_seconds": 1.0, "max_queue_attempts": 3}
    return run(
        overlap_manifest(4, "operation_count", 4),
        overlap_plan(
            at(0.0),
            at(0.0) | lease,
            at(0.0) | lease | {"queue_retry_backoff_seconds": 1.0},
            at(0.0)
            | lease
            | {
                "queue_retry_exponential": {
                    "initial_seconds": 1.0,
                    "max_seconds": 4.0,
                    "jitter": {"seed": 7, "fraction": 0.5},
                }
            },
        ),
    )


@pytest.mark.parametrize(
    ("scheduled", "step", "field", "value"),
    [
        (False, 0, "scenario", "other"),
        (False, 0, "endpoint", "example-context"),
        (False, 0, "action", "pull"),
        (False, 0, "asset", "other"),
        (False, 2, "fault", "other"),
        (True, 0, "scenario", "other"),
        (True, 1, "queue_lease_seconds", 2.0),
        (True, 1, "max_queue_attempts", 4),
        (True, 2, "queue_retry_backoff_seconds", 2.0),
        (
            True,
            3,
            "queue_retry_exponential",
            {
                "initial_seconds": 1.0,
                "max_seconds": 4.0,
                "jitter": {"seed": 8, "fraction": 0.5},
            },
        ),
        (False, None, "operation_digest", "sha256:" + "f" * 64),
        (True, None, "operation_digest", "sha256:" + "f" * 64),
    ],
)
def test_report_import_rejects_a_digest_its_steps_do_not_give(
    scheduled: bool, step: int | None, field: str, value: object
) -> None:
    # Given a report in which one digested step field, or only the digest, changed.
    report = policies() if scheduled else run(manifest(), plan())
    raw = json.loads(report.model_dump_json())
    (raw if step is None else raw["steps"][step])[field] = value

    # When it is imported, then the digest check names the contradiction.
    with pytest.raises(ValidationError) as caught:
        RunReport.model_validate_json(json.dumps(raw))
    assert [error["type"] for error in caught.value.errors()] == ["operation_digest"]


@pytest.mark.parametrize("scheduled", [False, True])
def test_operation_digest_survives_omitted_fields_and_ignores_scripted_timings(
    scheduled: bool,
) -> None:
    # Given a valid report, saved without the step fields that hold their defaults.
    report = policies() if scheduled else run(manifest(), plan())
    raw = json.loads(report.model_dump_json())
    for item, step in zip(raw["steps"], report.steps, strict=True):
        for name in item.keys() - step.model_dump(exclude_defaults=True).keys():
            del item[name]

    # When it is imported, then it is the same report under the same digest.
    assert RunReport.model_validate_json(json.dumps(raw)) == report

    # And a retained timing, which the digest excludes, changes nothing about it.
    for item in raw["steps"]:
        item.update(local_seconds=0.75, readiness_seconds=0.75)
    timed = RunReport.model_validate_json(json.dumps(raw))
    assert timed.steps != report.steps
    assert timed.operation_digest == report.operation_digest


def test_operation_digest_is_checked_apart_from_the_content_binding() -> None:
    raw = json.loads(run(manifest(), plan()).model_dump_json())
    raw["steps"][0]["scenario"] = "other"
    del raw["binding"]

    with pytest.raises(ValidationError) as unbound:
        RunReport.model_validate_json(json.dumps(raw))

    assert [error["type"] for error in unbound.value.errors()] == ["operation_digest"]
