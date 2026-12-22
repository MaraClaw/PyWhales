"""Conditional no-go and semantic comparison behavior with no candidate launches."""

import json
import socket
import subprocess
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from scripts.fleet_harness.experiment import Baseline, Comparison, Experiment, decide
from scripts.fleet_harness.runner import run
from tests.pywhales.test_fleet_harness import (
    duration_manifest,
    duration_plan,
    manifest,
    plan,
)
from tests.pywhales.transport_fakes import semantics


def test_no_go_when_baseline_is_absent_contacts_nothing() -> None:
    with (
        patch.object(subprocess, "Popen", side_effect=AssertionError("process")),
        patch.object(socket, "socket", side_effect=AssertionError("socket")),
    ):
        decision = decide(Experiment())

    assert decision.decision == "no_go"
    assert "real_material_overhead_baseline_missing" in decision.reasons
    assert decision.candidate_launches == decision.connections == 0
    assert decision.selected_route == "cli"


def test_matched_simulation_when_contracts_agree_does_not_authorize_adoption() -> None:
    result = run(manifest(), plan())
    comparison = Comparison(
        cli=result,
        candidate=result,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )

    decision = decide(Experiment(comparison=comparison))

    assert (
        decision.comparison_status == "matched_simulation" and not decision.mismatches
    )
    assert decision.decision == "no_go" and decision.simulation
    assert decision.evidence.comparison == comparison
    assert decision.candidate_launches == 0


@pytest.mark.parametrize(
    "field",
    [
        "cancellation",
        "stream_ordering",
        "backpressure",
        "byte_accounting",
        "early_close",
        "timeout",
        "permissions",
        "authentication",
        "endpoint_verification",
        "result_shape",
        "ownership",
        "errors",
        "api_versions",
        "ambiguous_mutation",
        "confidentiality",
    ],
)
def test_semantic_mismatch_when_candidate_is_faster_rejects(field: str) -> None:
    # Given a candidate whose operations take a tenth of the scripted CLI time.
    recipe = plan()
    faster = tuple(
        step.model_copy(update={"local_seconds": step.local_seconds / 10})
        for step in recipe.steps
    )
    contract = semantics()
    candidate = contract.model_copy(
        update={field: ("v2.0",) if field == "api_versions" else "incompatible"}
    )
    comparison = Comparison(
        cli=run(manifest(), recipe),
        candidate=run(manifest(), recipe.model_copy(update={"steps": faster})),
        cli_contract=contract,
        candidate_contract=candidate,
    )
    assert comparison.candidate.elapsed_seconds < comparison.cli.elapsed_seconds

    decision = decide(Experiment(comparison=comparison))

    assert decision.comparison_status == "rejected"
    assert f"contract.{field}" in decision.mismatches
    assert (
        decision.selected_route == "cli"
        and decision.compose_buildx_route == "cli_unchanged"
    )


def test_scope_mismatch_when_operation_inputs_change_rejects() -> None:
    recipe = plan()
    first = recipe.steps[0].model_copy(update={"scenario": "other"})
    changed = recipe.model_copy(update={"steps": (first, *recipe.steps[1:])})
    comparison = Comparison(
        cli=run(manifest(), recipe),
        candidate=run(manifest(), changed),
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )

    decision = decide(Experiment(comparison=comparison))

    assert decision.comparison_status == "rejected"
    assert "scope.operation_digest" in decision.mismatches


def test_outcome_mismatch_when_candidate_fails_below_stop_threshold_rejects() -> None:
    recipe = plan()
    candidate_recipe = recipe.model_copy(
        update={
            "steps": (
                *recipe.steps[:2],
                recipe.steps[2].model_copy(update={"outcome": "failed"}),
            )
        }
    )
    cli = run(manifest(), recipe)
    candidate = run(manifest(), candidate_recipe)
    comparison = Comparison(
        cli=cli,
        candidate=candidate,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )

    decision = decide(Experiment(comparison=comparison))

    assert candidate.status == "completed"
    assert (
        decision.comparison_status == "rejected"
        and "observed_outcomes" in decision.mismatches
    )


@pytest.mark.parametrize(
    "provenance,seconds,reason",
    [
        ("simulation", (2.0,), "real_material_overhead_baseline_unqualified"),
        ("real", (), "material_overhead_entry_unmet"),
        ("real", (0.1,), "material_overhead_entry_unmet"),
        ("real", (2.0,), "real_binding_and_deadline_adapter_unqualified"),
    ],
)
def test_entry_gate_when_baseline_is_declared_never_launches(
    provenance: str, seconds: tuple[float, ...], reason: str
) -> None:
    baseline = Baseline.model_validate(
        {
            "provenance": provenance,
            "representative": True,
            "independent_review_ref": "declaration-only",
            "operator_objective_ref": "declaration-only",
            "workload_digest": "sha256:" + "b" * 64,
            "environment_digest": "sha256:" + "c" * 64,
            "transport_seconds": seconds,
            "material_overhead_seconds": 1.0,
        }
    )

    decision = decide(Experiment(baseline=baseline))

    assert reason in decision.reasons
    assert decision.decision == "no_go" and decision.candidate_launches == 0


def test_matched_simulation_when_duration_finishes_is_not_incomplete() -> None:
    # Given equal full-duration runs with a final boundary timeout observation.
    result = run(duration_manifest(), duration_plan(12.0, 2))
    comparison = Comparison(
        cli=result,
        candidate=result,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )

    # When prerecorded simulations are compared.
    decision = decide(Experiment(comparison=comparison))

    # Then completion is usable for comparison, never authorization to adopt.
    assert decision.comparison_status == "matched_simulation"
    assert decision.mismatches == () and decision.decision == "no_go"
    assert decision.candidate_launches == 0


@pytest.mark.parametrize("route", ["cli", "candidate"])
@pytest.mark.parametrize("defect", ["step", "digest"])
def test_experiment_rejects_an_operation_digest_copied_between_routes(
    route: str, defect: str
) -> None:
    # Given two valid runs of one manifest that differ in one operation.
    recipe = plan()
    first = recipe.steps[0].model_copy(update={"scenario": "other"})
    changed = recipe.model_copy(update={"steps": (first, *recipe.steps[1:])})
    experiment = Experiment(
        comparison=Comparison(
            cli=run(manifest(), recipe),
            candidate=run(manifest(), changed),
            cli_contract=semantics(),
            candidate_contract=semantics(),
        )
    )

    # When one side is made to look like the other by copying its digest or steps.
    raw = json.loads(experiment.model_dump_json())
    sides = raw["comparison"]
    other = sides["candidate" if route == "cli" else "cli"]
    name = "operation_digest" if defect == "digest" else "steps"
    sides[route][name] = other[name]

    # Then the import fails on that side, before anything is compared.
    with pytest.raises(ValidationError) as caught:
        Experiment.model_validate_json(json.dumps(raw))
    assert [(error["type"], error["loc"]) for error in caught.value.errors()] == [
        ("operation_digest", ("comparison", route))
    ]
