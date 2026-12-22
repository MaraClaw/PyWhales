"""Actual offline CLI reports, failure receipts and safe input errors."""

import json
import os
import socket
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from scripts.fleet_harness.__main__ import main
from scripts.fleet_harness.experiment import Comparison, Experiment
from scripts.fleet_harness.runner import run
from tests.pywhales.fleet_cli_fakes import invoke
from tests.pywhales.test_fleet_harness import (
    FIXTURES,
    at,
    manifest,
    overlap_manifest,
    overlap_plan,
    plan,
    reused,
)
from tests.pywhales.transport_fakes import semantics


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
    recipe = plan().model_copy(update={"opt_in": defect != "rejected"})
    simulation = json.loads(run(manifest(), recipe).model_dump_json())
    if defect == "rejected":
        assert simulation["status"] == "rejected"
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


@pytest.mark.parametrize("borrowed_first", [False, True])
def test_run_cli_when_an_asset_id_repeats_rejects_before_simulation(
    borrowed_first: bool, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Given a removable and a borrowed asset that share one private-looking ID.
    declaration = json.loads((FIXTURES / "manifest.json").read_text())
    assets = declaration["ownership"]["assets"]
    for asset in assets:
        asset["id"] = "private-canary"
    if borrowed_first:
        assets.reverse()
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(declaration))

    # When the command loads it with every simulation entry point forbidden.
    with patch(
        "scripts.fleet_harness.__main__.run", side_effect=AssertionError("simulated")
    ):
        status = main(
            ["run", "--manifest", str(path), "--input", str(FIXTURES / "plan.json")]
        )

    # Then a fixed code names the ledger, never the ID, and nothing was called.
    output = capsys.readouterr()
    assert status == 2
    assert json.loads(output.out) == {
        "provider_calls": 0,
        "connections": 0,
        "status": "rejected",
        "simulation": True,
    }
    assert json.loads(output.err) == {
        "errors": [{"code": "invalid", "path": "$.ownership"}]
    }


@pytest.mark.parametrize("command", ["export", "decide"])
@pytest.mark.parametrize(
    "defect",
    [
        "step",
        "digest",
        "summary",
        "sample",
        "load",
        "cleanup_time",
        "owner",
        "stale",
        "removal",
        "retry",
    ],
)
def test_import_cli_refuses_a_contradictory_report_before_using_it(
    defect: str,
    command: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Given a report of a partial cleanup, or of a lease too short for the clock.
    if defect == "retry":
        declaration = overlap_manifest(1, error_fraction=1.0)
        lease = {"queue_lease_seconds": 1e-15, "max_queue_attempts": 1_000_000}
        report = run(declaration, overlap_plan(at(0.0, 0.5), at(16.0) | lease))
    else:
        declaration = overlap_manifest(1, "operation_count", 4, assets=3)
        report = reused(3.0)
    manifest_path, input_path = tmp_path / "manifest.json", tmp_path / "input.json"
    manifest_path.write_text(declaration.model_dump_json())
    arguments = [command, "--input", str(input_path)]
    if command == "export":
        arguments += ["--manifest", str(manifest_path)]
    experiment = json.loads(
        Experiment(
            comparison=Comparison(
                cli=report,
                candidate=report,
                cli_contract=semantics(),
                candidate_contract=semantics(),
            )
        ).model_dump_json()
    )
    raw = json.loads(report.model_dump_json())

    def invoked() -> int:
        experiment["comparison"]["candidate"] = raw
        input_path.write_text(json.dumps(experiment if command == "decide" else raw))
        with (
            patch(
                "scripts.fleet_harness.runner.FakeDriver",
                side_effect=AssertionError("provider"),
            ),
            patch(
                "scripts.fleet_harness.__main__.run",
                side_effect=AssertionError("simulated"),
            ),
            patch.object(subprocess, "Popen", side_effect=AssertionError("process")),
            patch.object(socket, "socket", side_effect=AssertionError("socket")),
        ):
            return main(arguments)

    assert invoked() == 0
    capsys.readouterr()

    # When one retained value contradicts the others, and every count still agrees.
    stale = raw["ledger"][1:2]
    match defect:
        case "step":
            raw["steps"][0]["scenario"] = "private-canary"
        case "digest":
            raw["operation_digest"] = "sha256:" + "f" * 64
        case "summary":
            raw["distributions"][1]["p95_seconds"] = 987.125
        case "sample":
            raw["samples"][0]["ended_at_seconds"] = 987.125
        case "load":
            raw["load_elapsed_seconds"] = 987.125
        case "cleanup_time":
            raw["cleanup"]["elapsed_seconds"] = 987.125
        case "owner":
            raw["cleanup"]["residual"][0]["marker"] = "private-canary"
        case "stale":
            raw["cleanup"]["residual"] = stale
        case "removal":
            raw["cleanup"]["removed"] = raw["cleanup"]["attempted"]
        case _:
            row = raw["schedule"]["receipts"][1]
            assert len(row["attempts"]) == 1
            row["attempts"] *= 3
    status = invoked()

    # Then the command fails without a result, provider call or echo of the input.
    output = capsys.readouterr()
    assert status == 2
    path = "$.comparison.candidate" if command == "decide" else "$"
    assert json.loads(output.err) == {"errors": [{"code": "invalid", "path": path}]}
    assert "private-canary" not in output.out and "987.125" not in output.out
    if command == "decide":
        assert json.loads(output.out) == {
            "provider_calls": 0,
            "connections": 0,
            "candidate_launches": 0,
            "status": "rejected",
            "simulation": True,
        }
    else:
        assert not output.out
