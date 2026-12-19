from collections.abc import Sequence
from datetime import datetime
from unittest.mock import patch

import pytest

from pywhales._inventory_dispatch import make_resource
from pywhales._inventory_staging import _Group, _handle, _record, stage_resources
from pywhales.client_config import ClientConfig, ParsingError
from pywhales.components.context.cli_wrapper import Context
from pywhales.components.context.models import ContextInspectResult
from pywhales.exceptions import DockerException
from pywhales.inventory import InspectionPolicy, InventoryResource, capture_inventory
from tests.pywhales.inventory_fakes import (
    APIS,
    CONTEXTS,
    POLICY,
    REPEATED,
    context_values,
    request,
    run_contexts,
    staged_payloads,
)


@pytest.mark.parametrize("api", APIS)
def test_aliased_inspect_results_still_stage_independent_snapshots(api: str) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    shared: dict[str | None, ContextInspectResult] = {}

    def inspect(resources: Sequence[InventoryResource]) -> list[InventoryResource]:
        staged: list[InventoryResource] = []
        for resource in resources:
            identity = resource._get_immutable_id()
            handle = Context(resource.client_config, identity, is_immutable_id=True)
            handle._set_inspect_result(
                shared.setdefault(
                    identity, ContextInspectResult(name=identity, metadata={"value": 0})
                )
            )
            staged.append(handle)
        return staged

    with patch("pywhales._inventory_staging.inspect_group", side_effect=inspect):
        payloads = staged_payloads(api, CONTEXTS, config, REPEATED)
    values = [context_values(payload) for payload in payloads]
    assert len({id(value) for value in values}) == len(REPEATED)
    for index, value in enumerate(values):
        value["value"] = index
    assert [value["value"] for value in values] == list(range(len(REPEATED)))


def test_record_and_handle_detach_a_directly_supplied_source() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    group = _Group("context", config, [])
    payload = ContextInspectResult(name="same", metadata={"value": 0})
    source = Context(config, "same", is_immutable_id=True)
    source._set_pinned_inspect_result(payload)
    with patch("pywhales._inventory_staging.deepcopy", side_effect=AssertionError):
        record = _record(group, "same", source, payload)
    detached = _handle(group, "same", source, payload)
    assert isinstance(detached, Context)
    assert detached is not source and detached.client_config is config
    assert (
        detached._last_refreshed_time,
        detached._refreshed_at,
        detached._pinned,
    ) == (datetime.min, None, False)
    assert source._pinned and source._inspect_result is payload
    values = [
        context_values(payload),
        context_values(record.payload),
        context_values(detached._inspect_result),
    ]
    assert len({id(value) for value in values}) == len(values)
    for index, value in enumerate(values):
        value["value"] = index + 1
    assert [value["value"] for value in values] == [1, 2, 3]


def test_staged_handles_keep_their_config_and_drop_freshness_and_pin() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    original = Context(config, "same", is_immutable_id=True)
    original._set_pinned_inspect_result(ContextInspectResult(name="same"))
    with patch("pywhales.components.context.cli_wrapper.run", side_effect=run_contexts):
        (staged,) = stage_resources([original], POLICY)
    assert staged.client_config is config
    assert (staged._last_refreshed_time, staged._refreshed_at, staged._pinned) == (
        datetime.min,
        None,
        False,
    )
    assert original._pinned


def test_empty_and_invalid_inputs_never_look_up_executable() -> None:
    config = ClientConfig()
    invalid = make_resource("context", config, "")
    with patch("shutil.which") as lookup:
        assert capture_inventory([], policy=POLICY).records == ()
        with pytest.raises(ParsingError):
            capture_inventory(
                [request("context", config, "valid"), invalid], policy=POLICY
            )
    lookup.assert_not_called()


def test_handle_identity_is_exact_even_for_positional_aliases() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    handle = make_resource("plugin", config, "abc")
    with (
        patch(
            "pywhales.components.plugin.cli_wrapper.run",
            return_value='[{"Id":"abcdef"}]',
        ),
        pytest.raises(ParsingError),
    ):
        capture_inventory([handle], policy=POLICY)
    assert handle._inspect_result is None


@pytest.mark.parametrize("response", ["{}", "[]", '[{"Name": []}]'])
def test_invalid_batch_response_preserves_original(response: str) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    handle = make_resource("context", config, "name")
    with (
        patch("pywhales.components.context.cli_wrapper.run", return_value=response),
        pytest.raises(ParsingError),
    ):
        capture_inventory([handle], policy=POLICY)
    assert handle._inspect_result is None
    assert handle._last_refreshed_time == datetime.min


def test_later_cli_failure_preserves_earlier_handle() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    handle = Context(config, "first", is_immutable_id=True)
    error = DockerException(["mock-docker"], 1)
    with (
        patch(
            "pywhales.components.context.cli_wrapper.run",
            side_effect=['[{"Name":"first"}]', error],
        ),
        pytest.raises(DockerException),
    ):
        capture_inventory(
            [handle, request("context", config, "second")],
            policy=InspectionPolicy(
                max_references=1, max_argv_bytes=10000, max_response_bytes=10000
            ),
        )
    assert handle._inspect_result is None
    assert handle._last_refreshed_time == datetime.min
