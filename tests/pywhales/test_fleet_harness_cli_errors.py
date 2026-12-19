"""Safe input errors and fixed failure codes of the offline fleet harness CLI."""

import json
from pathlib import Path

import pytest

from scripts.fleet_harness.__main__ import main
from scripts.fleet_harness.experiment import Comparison, Experiment
from scripts.fleet_harness.runner import run
from tests.pywhales.fleet_cli_fakes import invoke
from tests.pywhales.test_fleet_harness import (
    FIXTURES,
    duration_manifest,
    duration_plan,
    manifest,
    plan,
)
from tests.pywhales.transport_fakes import Population, malformed, semantics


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
