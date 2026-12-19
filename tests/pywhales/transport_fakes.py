"""Shared builders for the offline transport experiment tests."""

import sys
from typing import Any, Literal, assert_never

from scripts.fleet_harness.experiment import Semantics


def semantics() -> Semantics:
    return Semantics(
        authentication="declared",
        endpoint_verification="declared",
        api_versions=("v1.0",),
        errors="typed",
        permissions="equivalent",
        result_shape="inventory",
        stream_ordering="ordered",
        backpressure="bounded",
        byte_accounting="bytes",
        ownership="owned",
        early_close="local_only",
        cancellation="local_only",
        timeout="bounded_local",
        ambiguous_mutation="unknown_no_retry_no_rollback",
        confidentiality="no_credentials_argv_or_payloads",
    )


type Population = Literal["count", "gap", "repeated", "reordered"]


def malformed(raw: dict[str, Any], defect: Population) -> None:
    """Break the claimed count or the submission numbers of a three-submission report.

    Renumbered samples keep agreeing with the rest of their submission, so only the
    ordered-number check can notice. The count exceeds every `range` length.
    """
    samples = raw["samples"]
    match defect:
        case "count":
            raw["submitted"] = sys.maxsize + 1
        case "gap":
            for sample in samples:
                if sample["submission"] == 3:
                    sample["submission"] = 4
        case "repeated":
            for sample in samples:
                if sample["submission"] == 2:
                    sample.update(submission=1, scenario="lifecycle")
        case "reordered":
            for sample in samples:
                if sample["submission"] in (1, 2):
                    sample["submission"] = 3 - sample["submission"]
        case unreachable:
            assert_never(unreachable)
