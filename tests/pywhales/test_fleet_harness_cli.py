"""Actual offline CLI reports, failure receipts and safe input errors."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.fleet_harness.__main__ import main
from scripts.fleet_harness.experiment import Comparison, Experiment
from scripts.fleet_harness.records import RunReport
from scripts.fleet_harness.runner import run
from tests.pywhales.test_fleet_harness import (
    FIXTURES,
    at,
    duration_manifest,
    duration_plan,
    manifest,
    overlap_manifest,
    overlap_plan,
    overlapped,
    plan,
)
from tests.pywhales.test_transport_experiment import Population, malformed, semantics


def invoke(arguments: list[str], tmp_path: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "scripts.fleet_harness", *arguments],
        env={**os.environ, "PATH": str(tmp_path)},
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )


def test_export_cli_when_simulation_is_reported_without_docker(tmp_path: Path) -> None:
    simulation = tmp_path / "simulation.json"
    simulation.write_text(run(manifest(), plan()).model_dump_json())
    exported = invoke(
        [
            "export",
            "--manifest",
            str(FIXTURES / "manifest.json"),
            "--input",
            str(simulation),
        ],
        tmp_path,
    )
    assert exported.returncode == 0
    result = json.loads(exported.stdout)
    assert result["provenance"] == "synthetic"
    assert result["authorization_record"] is None
    assert all(
        result[name] is None
        for name in (
            "isolation_evidence_ref",
            "artifact_receipt_ref",
            "cleanup_receipt_ref",
        )
    )
    assert [s["submission"] for s in result["latency"][0]["samples"]] == [1, 2, 3]
    result_path = tmp_path / "result.json"
    result_path.write_text(exported.stdout)
    contract = subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.fleet_contract",
            "report",
            "--manifest",
            str(FIXTURES / "manifest.json"),
            "--support",
            str(FIXTURES.parent.parent / "fleet_contract/fixtures/support-matrix.json"),
            "--input",
            str(result_path),
        ],
        env={**os.environ, "PATH": str(tmp_path)},
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert contract.returncode == 0, contract.stderr
    assessed = json.loads(contract.stdout)
    assert (
        not assessed["evidence_complete"] and assessed["qualification"] == "unqualified"
    )
    assert {"receipts_missing", "authorization_record_mismatch"} <= set(
        assessed["flags"]
    )


@pytest.mark.parametrize("defect", ["rejected", "non_synthetic", "invalid"])
def test_export_cli_when_input_is_refused_is_safe(defect: str, tmp_path: Path) -> None:
    declaration = json.loads(manifest().model_dump_json())
    simulation = json.loads(run(manifest(), plan()).model_dump_json())
    if defect == "rejected":
        simulation.update(status="rejected", reasons=["refused"])
    elif defect == "non_synthetic":
        declaration["provenance"] = "operator_declared"
        declaration["authorization"]["purpose"] = "operator_declared"
    else:
        simulation["private-secret"] = "private-secret"
    manifest_path, report_path = tmp_path / "manifest.json", tmp_path / "report.json"
    manifest_path.write_text(json.dumps(declaration))
    report_path.write_text(json.dumps(simulation))
    output = invoke(
        ["export", "--manifest", str(manifest_path), "--input", str(report_path)],
        tmp_path,
    )
    assert output.returncode == 2
    assert json.loads(output.stderr)["errors"]
    assert "private-secret" not in output.stderr


@pytest.mark.parametrize("command", ["export", "decide"])
def test_cli_rejects_tampered_environment_without_exposing_input(
    command: str, tmp_path: Path
) -> None:
    report = run(manifest(), plan())
    raw = json.loads(report.model_dump_json())
    raw["environment"]["python"] = "private-canary"
    input_path = tmp_path / "input.json"
    if command == "decide":
        comparison = Comparison(
            cli=report,
            candidate=report,
            cli_contract=semantics(),
            candidate_contract=semantics(),
        )
        experiment = json.loads(Experiment(comparison=comparison).model_dump_json())
        experiment["comparison"]["candidate"] = raw
        input_path.write_text(json.dumps(experiment))
        args = ["decide", "--input", str(input_path)]
    else:
        input_path.write_text(json.dumps(raw))
        args = [
            "export",
            "--manifest",
            str(FIXTURES / "manifest.json"),
            "--input",
            str(input_path),
        ]

    result = invoke(args, tmp_path)

    assert result.returncode == 2
    assert json.loads(result.stderr)["errors"]
    assert "private-canary" not in result.stdout + result.stderr
    if command == "decide":
        assert json.loads(result.stdout)["candidate_launches"] == 0
    else:
        assert not result.stdout


def test_run_cli_when_docker_is_absent_writes_simulated_cleanup_report(
    tmp_path: Path,
) -> None:
    result = invoke(
        [
            "run",
            "--manifest",
            str(FIXTURES / "manifest.json"),
            "--input",
            str(FIXTURES / "plan.json"),
        ],
        tmp_path,
    )

    report = json.loads(result.stdout)
    assert result.returncode == 0 and report["simulation"] is True
    assert report["status"] == "completed" and report["outcomes"]["succeeded"] == 3
    assert report["cleanup"]["removed"] == report["ledger"]
    assert (
        report["provider_calls"]
        == 4
        == report["command_count"] + len(report["cleanup"]["attempted"])
    )
    assert report["environment"]["docker_engine"] is None
    assert "private-example-connection" not in result.stdout


@pytest.mark.parametrize("field,value", [("opt_in", False), ("provider", "real")])
def test_run_cli_when_unapproved_returns_zero_call_receipt(
    field: str, value: str | bool, tmp_path: Path
) -> None:
    raw = json.loads((FIXTURES / "plan.json").read_text())
    raw[field] = value
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(raw))

    result = invoke(
        ["run", "--manifest", str(FIXTURES / "manifest.json"), "--input", str(path)],
        tmp_path,
    )

    report = json.loads(result.stdout)
    assert result.returncode == 2 and report["status"] == "rejected"
    assert (
        report["provider_calls"]
        == report["connections"]
        == report["command_count"]
        == 0
    )


@pytest.mark.parametrize(
    "field",
    [
        "ownership_marker",
        "isolation_evidence_ref",
        "effective_endpoint_allowlist",
        "maximum_run_seconds",
        "cleanup_surface_ref",
    ],
)
def test_run_cli_when_authorization_fields_are_missing_never_starts(
    field: str, tmp_path: Path
) -> None:
    raw = json.loads((FIXTURES / "manifest.json").read_text())
    del raw["authorization"][field]
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(raw))

    result = invoke(
        ["run", "--manifest", str(path), "--input", str(FIXTURES / "plan.json")],
        tmp_path,
    )

    report = json.loads(result.stdout)
    assert result.returncode == 2 and report["provider_calls"] == 0
    assert json.loads(result.stderr)["errors"]


def test_decision_cli_when_baseline_is_absent_emits_no_go(tmp_path: Path) -> None:
    result = invoke(["decide", "--input", str(FIXTURES / "no-baseline.json")], tmp_path)

    report = json.loads(result.stdout)
    assert result.returncode == 0
    assert report["decision"] == "no_go" and report["candidate_launches"] == 0
    assert report["selected_route"] == "cli" and report["simulation"] is True


@pytest.mark.parametrize(
    "raw",
    [
        '{"credential-secret":"payload-secret"}',
        "secret-invalid-json",
        '{"operation_timeout_seconds":NaN}',
    ],
)
def test_cli_errors_when_input_contains_private_values_are_fixed_codes(
    raw: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "secret-path.json"
    path.write_text(raw)

    status = main(
        ["run", "--manifest", str(FIXTURES / "manifest.json"), "--input", str(path)]
    )

    output = capsys.readouterr()
    assert status == 2 and json.loads(output.out)["provider_calls"] == 0
    assert "secret" not in output.err
    assert {item["code"] for item in json.loads(output.err)["errors"]} <= {
        "invalid",
        "missing",
    }


def test_decision_cli_when_aggregate_outcomes_disagree_rejects_input(
    tmp_path: Path,
) -> None:
    result = run(manifest(), plan())
    comparison = Comparison(
        cli=result,
        candidate=result,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    raw = json.loads(Experiment(comparison=comparison).model_dump_json())
    raw["comparison"]["candidate"]["outcomes"].update(succeeded=2, failed=1)
    path = tmp_path / "inconsistent.json"
    path.write_text(json.dumps(raw))

    output = invoke(["decide", "--input", str(path)], tmp_path)

    assert output.returncode == 2
    assert json.loads(output.stdout)["candidate_launches"] == 0


def test_decision_cli_when_private_connection_reference_is_imported_withholds_it(
    tmp_path: Path,
) -> None:
    result = run(manifest(), plan())
    comparison = Comparison(
        cli=result,
        candidate=result,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    raw = json.loads(Experiment(comparison=comparison).model_dump_json())
    raw["comparison"]["candidate"]["environment"]["platform"]["endpoints"][0][
        "connection_ref"
    ] = "private-connection-secret"
    path = tmp_path / "private.json"
    path.write_text(json.dumps(raw))

    output = invoke(["decide", "--input", str(path)], tmp_path)

    assert output.returncode == 0
    assert "private-connection-secret" not in output.stdout + output.stderr
    evidence = json.loads(output.stdout)["evidence"]["comparison"]["candidate"]
    assert (
        evidence["environment"]["platform"]["endpoints"][0]["connection_ref"]
        == "withheld"
    )


def test_run_cli_when_duration_finishes_reports_completed_without_docker(
    tmp_path: Path,
) -> None:
    # Given validated duration input and a clipped final submission.
    declaration = tmp_path / "duration.json"
    declaration.write_text(duration_manifest().model_dump_json())
    recipe = tmp_path / "plan.json"
    recipe.write_text(duration_plan(12.0, 2).model_dump_json())

    # When the actual CLI executes with Docker absent from PATH.
    output = invoke(
        ["run", "--manifest", str(declaration), "--input", str(recipe)], tmp_path
    )

    # Then the JSON artifact reports a full duration without hiding its timeout.
    report = json.loads(output.stdout)
    assert output.returncode == 0 and report["status"] == "completed"
    assert report["reasons"] == [] and report["load_elapsed_seconds"] == 20.0
    assert report["outcomes"]["timed_out"] == 1
    assert report["provider_calls"] == report["command_count"] == 2


@pytest.mark.parametrize("route", ["cli", "candidate"])
@pytest.mark.parametrize("defect", ["provider_calls", "status"])
def test_decision_cli_when_imported_report_is_incoherent_rejects_without_launches(
    route: str, defect: str, tmp_path: Path
) -> None:
    # Given an imported comparison with incorrect accounting or status reasons.
    result = run(manifest(), plan())
    comparison = Comparison(
        cli=result,
        candidate=result,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    raw = json.loads(Experiment(comparison=comparison).model_dump_json())
    for report in (raw["comparison"]["cli"], raw["comparison"]["candidate"]):
        report["provider_calls"] = 4
    raw["comparison"][route][defect] = 5 if defect == "provider_calls" else "stopped"
    path = tmp_path / "incoherent.json"
    path.write_text(json.dumps(raw))

    # When the actual decide CLI loads the nested report.
    output = invoke(["decide", "--input", str(path)], tmp_path)

    # Then validation rejects before any candidate launch and emits safe errors.
    assert output.returncode == 2
    assert json.loads(output.stdout)["candidate_launches"] == 0
    assert {error["code"] for error in json.loads(output.stderr)["errors"]} == {
        "invalid"
    }


@pytest.mark.parametrize("defect", ["count", "gap", "repeated", "reordered"])
def test_export_cli_when_submission_numbers_are_malformed_rejects_safely(
    defect: Population, tmp_path: Path
) -> None:
    # Given a tiny report claiming a count beyond any range, or with malformed numbers.
    raw = json.loads(run(manifest(), plan()).model_dump_json())
    malformed(raw, defect)
    report_path = tmp_path / "report.json"
    report_path.write_text(json.dumps(raw))

    # When the actual export command imports it.
    output = invoke(
        [
            "export",
            "--manifest",
            str(FIXTURES / "manifest.json"),
            "--input",
            str(report_path),
        ],
        tmp_path,
    )

    # Then nothing is exported and one fixed error names no field.
    assert output.returncode == 2 and output.stdout == ""
    assert json.loads(output.stderr) == {"errors": [{"code": "invalid", "path": "$"}]}


@pytest.mark.parametrize("route", ["cli", "candidate"])
@pytest.mark.parametrize("defect", ["count", "gap", "repeated", "reordered"])
def test_decision_cli_when_submission_numbers_are_malformed_rejects_without_launches(
    route: str, defect: Population, tmp_path: Path
) -> None:
    # Given a matched comparison whose one route carries a malformed population.
    result = run(manifest(), plan())
    comparison = Comparison(
        cli=result,
        candidate=result,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    raw = json.loads(Experiment(comparison=comparison).model_dump_json())
    malformed(raw["comparison"][route], defect)
    path = tmp_path / "malformed.json"
    path.write_text(json.dumps(raw))

    # When the actual decide command loads it.
    output = invoke(["decide", "--input", str(path)], tmp_path)

    # Then validation rejects it before any decision, naming only that route.
    assert output.returncode == 2
    assert json.loads(output.stdout)["candidate_launches"] == 0
    assert json.loads(output.stderr) == {
        "errors": [{"code": "invalid", "path": f"$.comparison.{route}"}]
    }


@pytest.mark.parametrize("command", ["run", "export"])
def test_cli_when_stable_observations_overflow_float_rejects_before_any_call(
    command: str, tmp_path: Path
) -> None:
    # Given a runnable manifest whose stability count is the decimal value of 2**1024.
    raw = json.loads((FIXTURES / "manifest.json").read_text())
    raw["budgets"]["stable_observations"] = 2**1024
    declaration = tmp_path / "secret-manifest.json"
    declaration.write_text(json.dumps(raw))
    report_path = tmp_path / "report.json"
    report_path.write_text(run(manifest(), plan()).model_dump_json())
    recipe = FIXTURES / "plan.json" if command == "run" else report_path

    # When the actual command loads it with Docker absent from PATH.
    output = invoke(
        [command, "--manifest", str(declaration), "--input", str(recipe)], tmp_path
    )

    # Then the fixed budget error replaces the arithmetic one, before any provider call.
    assert output.returncode == 2
    assert json.loads(output.stderr) == {
        "errors": [{"code": "invalid", "path": "$.budgets"}]
    }
    if command == "run":
        assert json.loads(output.stdout) == {
            "provider_calls": 0,
            "connections": 0,
            "status": "rejected",
            "simulation": True,
        }
    else:
        assert output.stdout == ""
    assert "secret" not in output.stderr
    assert str(2**1024) not in output.stdout + output.stderr


def scheduled_inputs(tmp_path: Path) -> tuple[Path, Path]:
    """Write a fictional overlapping manifest and plan for the actual CLI."""
    declaration, recipe = tmp_path / "manifest.json", tmp_path / "plan.json"
    declaration.write_text(overlap_manifest(2, "operation_count", 3).model_dump_json())
    recipe.write_text(
        overlap_plan(
            at(0.0, 1.0, "create"), at(0.0, 2.0), at(0.5, 1.0)
        ).model_dump_json()
    )
    return declaration, recipe


def test_scheduled_run_export_and_report_when_docker_is_absent_stay_unqualified(
    tmp_path: Path,
) -> None:
    # Given fictional overlapping inputs and a PATH that holds no Docker executable.
    declaration, recipe = scheduled_inputs(tmp_path)

    # When the actual run, export and contract report commands execute in turn.
    ran = invoke(
        ["run", "--manifest", str(declaration), "--input", str(recipe)], tmp_path
    )
    report = json.loads(ran.stdout)
    report_path = tmp_path / "report.json"
    report_path.write_text(ran.stdout)
    exported = invoke(
        ["export", "--manifest", str(declaration), "--input", str(report_path)],
        tmp_path,
    )
    result_path = tmp_path / "result.json"
    result_path.write_text(exported.stdout)
    contract = subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.fleet_contract",
            "report",
            "--manifest",
            str(declaration),
            "--support",
            str(FIXTURES.parent.parent / "fleet_contract/fixtures/support-matrix.json"),
            "--input",
            str(result_path),
        ],
        env={**os.environ, "PATH": str(tmp_path)},
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )

    # Then overlap was simulated with zero connections and nothing was qualified.
    assert ran.returncode == 0 and report["status"] == "completed"
    assert report["connections"] == 0 and report["simulation"] is True
    assert report["schedule"]["peaks"] == {
        "active": 2,
        "queued": 1,
        "per_action": [["create", 1], ["inspect", 2]],
    }
    assert [
        (r["arrival_seconds"], r["admitted_seconds"], r["terminal_seconds"])
        for r in report["schedule"]["receipts"]
    ] == [(0.0, 0.0, 1.0), (0.0, 0.0, 2.0), (0.5, 1.0, 2.0)]
    assert report["provider_calls"] == report["command_count"] + len(
        report["cleanup"]["attempted"]
    )
    assert exported.returncode == 0 and "schedule" not in exported.stdout
    result = json.loads(exported.stdout)
    assert (
        result["provenance"] == "synthetic" and result["authorization_record"] is None
    )
    assert result["populations"]["all_submissions"] == 3
    assert contract.returncode == 0, contract.stderr
    assessed = json.loads(contract.stdout)
    assert (
        not assessed["evidence_complete"] and assessed["qualification"] == "unqualified"
    )
    assert {"receipts_missing", "authorization_record_mismatch"} <= set(
        assessed["flags"]
    )


def test_scheduled_run_cli_when_unapproved_returns_empty_zero_call_receipt(
    tmp_path: Path,
) -> None:
    # Given an overlapping plan that lacks the explicit opt-in.
    declaration, recipe = scheduled_inputs(tmp_path)
    raw = json.loads(recipe.read_text())
    raw["opt_in"] = False
    recipe.write_text(json.dumps(raw))

    # When the actual CLI runs it.
    output = invoke(
        ["run", "--manifest", str(declaration), "--input", str(recipe)], tmp_path
    )

    # Then declared concurrency grants nothing: a rejected, call-free, empty schedule.
    report = json.loads(output.stdout)
    assert output.returncode == 2 and report["status"] == "rejected"
    assert report["provider_calls"] == report["connections"] == 0
    assert report["command_count"] == report["submitted"] == 0
    assert report["schedule"] == {
        "peaks": {"active": 0, "queued": 0, "per_action": []},
        "receipts": [],
    }


def test_export_cli_when_scheduled_report_is_tampered_is_refused_safely(
    tmp_path: Path,
) -> None:
    # Given a scheduled report whose recorded peaks contradict its receipts.
    declaration, _ = scheduled_inputs(tmp_path)
    raw = json.loads(overlapped().model_dump_json())
    raw["schedule"]["peaks"]["active"] = 1
    report_path = tmp_path / "tampered.json"
    report_path.write_text(json.dumps(raw))

    # When the actual export command imports it.
    output = invoke(
        ["export", "--manifest", str(declaration), "--input", str(report_path)],
        tmp_path,
    )

    # Then nothing is exported and one fixed error names only the schedule field.
    assert output.returncode == 2 and output.stdout == ""
    assert json.loads(output.stderr) == {
        "errors": [{"code": "invalid", "path": "$.schedule"}]
    }


def test_decision_cli_when_scheduled_candidate_is_tampered_rejects_without_launches(
    tmp_path: Path,
) -> None:
    # Given a matched scheduled comparison whose candidate misreports its peaks.
    result = overlapped()
    comparison = Comparison(
        cli=result,
        candidate=result,
        cli_contract=semantics(),
        candidate_contract=semantics(),
    )
    raw = json.loads(Experiment(comparison=comparison).model_dump_json())
    raw["comparison"]["candidate"]["schedule"]["peaks"]["queued"] = 0
    path = tmp_path / "tampered-experiment.json"
    path.write_text(json.dumps(raw))

    # When the actual decide command loads it.
    output = invoke(["decide", "--input", str(path)], tmp_path)

    # Then validation rejects it before any decision with zero candidate launches.
    assert output.returncode == 2
    assert json.loads(output.stdout)["candidate_launches"] == 0
    assert {error["code"] for error in json.loads(output.stderr)["errors"]} == {
        "invalid"
    }


@pytest.mark.parametrize("backoff", [None, 1.0, "exponential", "jitter"])
@pytest.mark.parametrize("command", ["export", "decide"])
def test_lease_retry_cli_runs_and_rejects_tampered_lineage(
    tmp_path: Path, backoff: float | str | None, command: str
) -> None:
    declaration = tmp_path / "manifest.json"
    declaration.write_text(overlap_manifest(1, "operation_count", 2).model_dump_json())
    recipe = tmp_path / "plan.json"
    recipe.write_text(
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
        ).model_dump_json()
    )
    result = invoke(
        ["run", "--manifest", str(declaration), "--input", str(recipe)], tmp_path
    )
    assert result.returncode == 0
    report = json.loads(result.stdout)
    assert report["submitted"] == 2 and report["command_count"] == 2
    assert report["connections"] == 0 and report["qualification"] == "unqualified"
    if backoff in ("exponential", "jitter"):
        assert report["schedule"]["version"] == (4 if backoff == "jitter" else 3)
        valid = tmp_path / "valid-report.json"
        valid.write_text(result.stdout)
        exported = invoke(
            ["export", "--manifest", str(declaration), "--input", str(valid)], tmp_path
        )
        assert exported.returncode == 0
        assert json.loads(exported.stdout)["provenance"] == "synthetic"
    assert len(report["schedule"]["receipts"][1]["attempts"]) == 2
    imported = RunReport.model_validate_json(result.stdout)
    if backoff == "jitter":
        report["steps"][1]["queue_retry_exponential"]["jitter"]["seed"] = 8
    else:
        report["schedule"]["receipts"][1]["attempts"][1]["enqueued_seconds"] = 0.9
    path = tmp_path / "tampered.json"
    if command == "decide":
        experiment = json.loads(
            Experiment(
                comparison=Comparison(
                    cli=imported,
                    candidate=imported,
                    cli_contract=semantics(),
                    candidate_contract=semantics(),
                )
            ).model_dump_json()
        )
        valid_path = tmp_path / "valid-experiment.json"
        valid_path.write_text(json.dumps(experiment))
        decision = invoke(["decide", "--input", str(valid_path)], tmp_path)
        assert decision.returncode == 0
        decided = json.loads(decision.stdout)
        assert (
            decided["decision"] == "no_go"
            and decided["connections"] == decided["candidate_launches"] == 0
        )
        experiment["comparison"]["candidate"] = report
        path.write_text(json.dumps(experiment))
        args = ["decide", "--input", str(path)]
    else:
        path.write_text(json.dumps(report))
        args = ["export", "--manifest", str(declaration), "--input", str(path)]
    exported = invoke(args, tmp_path)
    assert exported.returncode == 2
    if command == "export":
        assert exported.stdout == ""
    else:
        refused = json.loads(exported.stdout)
        assert (
            refused["status"] == "rejected"
            and refused["connections"] == refused["candidate_launches"] == 0
        )
    assert json.loads(exported.stderr) == {
        "errors": [
            {
                "code": "invalid",
                "path": ("$" if command == "export" else "$.comparison.candidate")
                + ("" if backoff == "jitter" else ".schedule"),
            }
        ]
    }
