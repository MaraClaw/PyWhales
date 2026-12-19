"""Scheduled runs of the offline fleet harness CLI stay unqualified without Docker."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.fleet_harness.experiment import Comparison, Experiment
from scripts.fleet_harness.records import RunReport
from tests.pywhales.fleet_cli_fakes import invoke
from tests.pywhales.test_fleet_harness import (
    FIXTURES,
    at,
    overlap_manifest,
    overlap_plan,
    overlapped,
)
from tests.pywhales.transport_fakes import semantics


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
