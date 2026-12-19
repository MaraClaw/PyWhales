import gc
import json
import os
from collections import Counter
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from typing import Any
from unittest.mock import patch

import pytest
from pydantic import BaseModel

from pywhales._observation import ObservationState, check_observation
from pywhales.client_config import ClientConfig
from pywhales.components.buildx.models import BuilderInspectResult
from pywhales.components.config.models import ConfigInspectResult
from pywhales.inventory import InspectionPolicy, capture_inventory
from tests.pywhales.inventory_fakes import (
    APIS,
    CONTEXTS,
    POLICY,
    REPEATED,
    StagingCase,
    builder_line,
    listing,
    request,
    run_contexts,
    staged_payloads,
)


@pytest.mark.skipif(os.name == "nt", reason="POSIX filesystem encoding")
@pytest.mark.parametrize("max_references", [1, 7, 64])
def test_planning_encodes_each_reference_and_environment_once(
    max_references: int,
) -> None:
    config = ClientConfig(
        _client_call_with_path=["mock-docker"],
        environment={"PYWHALES_TEST_COUNT": "sentinel"},
    )
    references = [f"reference-{index:02d}" for index in range(64)]
    policy = InspectionPolicy(
        max_references=max_references, max_argv_bytes=100000, max_response_bytes=100000
    )
    encoded: Counter[str] = Counter()
    fsencode = os.fsencode

    def counting_fsencode(value: str) -> bytes:
        encoded[value] += 1
        return fsencode(value)

    with (
        patch("pywhales._launch_limits.os.fsencode", side_effect=counting_fsencode),
        patch(
            "pywhales.components.context.cli_wrapper.run", side_effect=run_contexts
        ) as run,
    ):
        snapshot = capture_inventory(
            [request("context", config, *references)], policy=policy
        )
    assert [record.id for record in snapshot.records] == references
    assert run.call_count == -(-len(references) // max_references)
    assert {reference: encoded[reference] for reference in references} == (
        dict.fromkeys(references, 1)
    )
    assert encoded["PYWHALES_TEST_COUNT=sentinel"] == 1


@pytest.mark.skipif(os.name == "nt", reason="POSIX native limits")
def test_capture_reads_native_limits_once_per_planning_call() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    other = ClientConfig(_client_call_with_path=["mock-docker"])
    with (
        patch("pywhales._launch_limits.sys.platform", "linux"),
        patch(
            "pywhales._launch_limits.os.sysconf",
            side_effect=lambda name: 100000 if name == "SC_ARG_MAX" else 4096,
        ) as sysconf,
        patch("pywhales.components.context.cli_wrapper.run", side_effect=run_contexts),
    ):
        capture_inventory(
            [request("context", config, "a", "b", "c"), request("context", other, "d")],
            policy=POLICY,
        )
        assert [call.args for call in sysconf.call_args_list] == [
            ("SC_ARG_MAX",),
            ("SC_PAGESIZE",),
        ]
        capture_inventory([request("context", config, "a")], policy=POLICY)
    assert sysconf.call_count == 4


def test_capture_does_not_copy_the_handles_it_discards() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    response = json.dumps([{"Name": "same", "Metadata": {"value": 1}}] * 2)
    with (
        patch("pywhales._inventory_staging.deepcopy", side_effect=AssertionError),
        patch("pywhales.components.context.cli_wrapper.run", return_value=response),
    ):
        snapshot = capture_inventory(
            [request("context", config, "same", "same")], policy=POLICY
        )
    first, second = (record.payload for record in snapshot.records)
    assert first == second and first is not second


def config_values(payload: object) -> dict[str, Any]:
    assert isinstance(payload, ConfigInspectResult) and payload.spec is not None
    assert payload.spec.labels is not None
    return payload.spec.labels


def builder_values(payload: object) -> dict[str, Any]:
    assert isinstance(payload, BuilderInspectResult) and payload.nodes is not None
    assert payload.nodes[0].labels is not None
    return payload.nodes[0].labels


def respond_configs(args: Sequence[str]) -> str:
    return json.dumps(
        [
            {"ID": name, "Spec": {"Name": name, "Labels": {"value": "0"}}}
            for name in args[3:]
        ]
    )


def respond_builders(args: Sequence[str]) -> str:
    nodes = [{"Name": "node", "Labels": {"value": "0"}}]
    return listing(*(builder_line(name, Nodes=nodes) for name in "abcde"))


CONFIGS = StagingCase(
    "config",
    "pywhales.components.config.cli_wrapper.run",
    ConfigInspectResult,
    respond_configs,
    config_values,
)


BUILDERS = StagingCase(
    "builder",
    "pywhales.components.buildx.cli_wrapper.run",
    BuilderInspectResult,
    respond_builders,
    builder_values,
)


DISTINCT = ("a", "b", "c", "d", "e")


@contextmanager
def deep_copies(model: type[BaseModel]) -> Generator[list[BaseModel]]:
    copied: list[BaseModel] = []
    original = model.__deepcopy__

    def spy(self: BaseModel, memo: dict[int, Any] | None = None) -> BaseModel:
        copied.append(self)
        return original(self, memo)

    with patch.object(model, "__deepcopy__", spy):
        yield copied


def live_models(model: type[BaseModel]) -> int:
    gc.collect()
    return sum(type(item) is model for item in gc.get_objects())


@pytest.mark.parametrize("api", APIS)
@pytest.mark.parametrize("case", [CONTEXTS, CONFIGS], ids=["context", "config"])
@pytest.mark.parametrize(
    ("references", "copied"),
    [(DISTINCT, 0), (REPEATED, 3)],
    ids=["distinct", "repeated"],
)
def test_staging_copies_only_repeated_identities(
    api: str, case: StagingCase, references: tuple[str, ...], copied: int
) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    with (
        patch(case.target, side_effect=case.respond) as run,
        deep_copies(case.model) as copies,
    ):
        payloads = staged_payloads(api, case, config, references)
    assert len(payloads) == len(references)
    assert len(copies) == copied
    assert run.call_count == 3


@pytest.mark.parametrize("api", APIS)
@pytest.mark.parametrize("case", [CONTEXTS, CONFIGS], ids=["context", "config"])
def test_staging_holds_no_payload_beyond_its_results(
    api: str, case: StagingCase
) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    live: list[int] = []

    def checkpoint(state: ObservationState | None = None) -> None:
        live.append(live_models(case.model))
        check_observation(state)

    before = live_models(case.model)
    with (
        patch(case.target, side_effect=case.respond),
        patch("pywhales._inventory_staging.check_observation", side_effect=checkpoint),
    ):
        payloads = staged_payloads(api, case, config, DISTINCT)
    assert max(live) - before == len(payloads) == len(DISTINCT)


@pytest.mark.parametrize("api", APIS)
@pytest.mark.parametrize(
    "case", [CONTEXTS, CONFIGS, BUILDERS], ids=["context", "config", "builder"]
)
@pytest.mark.parametrize(
    "references", [DISTINCT, REPEATED], ids=["distinct", "repeated"]
)
def test_staged_snapshots_are_independent_for_every_occurrence(
    api: str, case: StagingCase, references: tuple[str, ...]
) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    with patch(case.target, side_effect=case.respond):
        payloads = staged_payloads(api, case, config, references)
    values = [case.nested(payload) for payload in payloads]
    assert len({id(value) for value in values}) == len(references)
    for index, value in enumerate(values):
        value["value"] = index
    assert [value["value"] for value in values] == list(range(len(references)))
