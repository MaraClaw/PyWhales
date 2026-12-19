from datetime import datetime
from unittest.mock import patch

import pytest

from pywhales._inventory_dispatch import make_resource
from pywhales.client_config import ClientConfig, ParsingError
from pywhales.components.buildx.models import BuilderInspectResult
from pywhales.components.context.cli_wrapper import Context
from pywhales.inventory import InspectionPolicy, capture_inventory
from tests.pywhales.inventory_fakes import (
    LISTING_ARGV,
    POLICY,
    builder_line,
    listing,
    request,
    run_builders,
)


def test_builder_capture_lists_once_per_config_and_keeps_order_and_duplicates() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    equal_config = ClientConfig(_client_call_with_path=["mock-docker"])
    policy = InspectionPolicy(
        max_references=1, max_argv_bytes=10000, max_response_bytes=10000
    )
    output = listing(builder_line("a"), builder_line("b"), builder_line("c"))
    with run_builders(output) as run:
        snapshot = capture_inventory(
            [
                request("builder", config, "b", "a"),
                request("builder", equal_config, "c"),
                request("builder", config, "b"),
            ],
            policy=policy,
        )
    assert [record.id for record in snapshot.records] == ["b", "a", "c", "b"]
    assert [call.args[0] for call in run.call_args_list] == [LISTING_ARGV] * 2
    assert snapshot.records[0].payload is not snapshot.records[3].payload
    assert snapshot.records[0].payload == snapshot.records[3].payload


def test_builder_names_never_reach_argv_or_argv_limit() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    name = "n" * 2000
    handle = make_resource("builder", config, name)
    policy = InspectionPolicy(
        max_references=5, max_argv_bytes=200, max_response_bytes=10000
    )
    with run_builders(listing(builder_line(name))) as run:
        snapshot = capture_inventory([handle], policy=policy)
    assert snapshot.records[0].id == name
    assert all(name not in part for part in run.call_args.args[0])


def test_builder_listing_accepts_real_buildx_field_shapes() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    line = builder_line(
        "default",
        LastActivity="0001-01-01T00:00:00Z",
        Dynamic=False,
        Nodes=[
            {
                "Name": "default",
                "Endpoint": "default",
                "Flags": None,
                "Status": "running",
                "Version": "v0.12.1",
                "IDs": ["abc"],
                "Platforms": ["linux/amd64"],
                "Labels": {"k": "v"},
            }
        ],
    )
    with run_builders(listing(line)):
        snapshot = capture_inventory(
            [request("builder", config, "default")], policy=POLICY
        )
    payload = snapshot.records[0].payload
    assert isinstance(payload, BuilderInspectResult)
    assert payload.dynamic is False
    assert payload.nodes is not None and payload.nodes[0].ids == ["abc"]


def test_builder_repeated_byte_identical_lines_collapse() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    line = builder_line("same", Nodes=[{"Name": "same0"}])
    with run_builders(listing(line, line, builder_line("other"), line)):
        snapshot = capture_inventory(
            [request("builder", config, "same", "same")], policy=POLICY
        )
    assert [record.id for record in snapshot.records] == ["same", "same"]


@pytest.mark.parametrize(
    "output",
    [
        listing(builder_line("same"), builder_line("same", Dynamic=True)),
        listing(builder_line("same"), builder_line("same", Driver="other")),
        listing(builder_line("same"), '{"Driver": "docker"}'),
        listing(builder_line("same"), builder_line(None)),
        listing(builder_line("same"), builder_line("")),
        listing(builder_line("same"), "{not json"),
        listing(builder_line("same"), "[]"),
        listing(builder_line("same"), ""),
        listing(builder_line("same"), '{"Name": ["same"]}'),
        listing(builder_line("same", Dynamic="true")),
        listing(builder_line("same", Dynamic=1)),
        listing(builder_line("same", LastActivity=5)),
        listing(builder_line("same", Nodes={"Name": "same0"})),
        listing(builder_line("same", Nodes=[{"Name": "same0", "Flags": "--x"}])),
        listing(builder_line("same", Nodes=[{"Name": "same0", "Labels": {"k": 1}}])),
        listing(builder_line("other")),
        listing(builder_line("Same")),
        listing(builder_line("same-longer")),
        "",
    ],
)
def test_builder_listing_failure_fails_whole_capture_and_preserves_handles(
    output: str,
) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    handle = make_resource("builder", config, "same")
    with run_builders(output), pytest.raises(ParsingError):
        capture_inventory([handle, request("builder", config, "same")], policy=POLICY)
    assert handle._inspect_result is None
    assert handle._last_refreshed_time == datetime.min


@pytest.mark.parametrize(
    "output", [listing("{not json"), listing(builder_line(""), builder_line("x"))]
)
@pytest.mark.parametrize("raw", [False, True])
def test_builder_listing_errors_are_safe_unless_raw_is_opted_in(
    output: str, raw: bool
) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"], raw_diagnostics=raw)
    with run_builders(output), pytest.raises(ParsingError) as error:
        capture_inventory([request("builder", config, "secret-builder")], policy=POLICY)
    assert "secret-builder" not in str(error.value)
    if not raw:
        assert error.value.__cause__ is None
        assert error.value.__context__ is None or error.value.__suppress_context__
    elif "not json" in output:
        assert error.value.__cause__ is not None


@pytest.mark.parametrize("raw", [False, True])
def test_builder_missing_name_hides_name_unless_raw(raw: bool) -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"], raw_diagnostics=raw)
    with run_builders(listing(builder_line("other"))), pytest.raises(ParsingError) as e:
        capture_inventory([request("builder", config, "secret-builder")], policy=POLICY)
    assert ("secret-builder" in str(e.value)) is raw


def test_builder_conflict_hides_name_unless_raw() -> None:
    output = listing(
        builder_line("secret-builder"), builder_line("secret-builder", A=1)
    )
    safe = ClientConfig(_client_call_with_path=["mock-docker"])
    raw = ClientConfig(_client_call_with_path=["mock-docker"], raw_diagnostics=True)
    with run_builders(output):
        with pytest.raises(ParsingError) as safe_error:
            capture_inventory(
                [request("builder", safe, "secret-builder")], policy=POLICY
            )
        with pytest.raises(ParsingError) as raw_error:
            capture_inventory(
                [request("builder", raw, "secret-builder")], policy=POLICY
            )
    assert "secret-builder" not in str(safe_error.value)
    assert "secret-builder" in str(raw_error.value)


def test_builder_failure_after_earlier_kind_preserves_every_handle() -> None:
    config = ClientConfig(_client_call_with_path=["mock-docker"])
    context = Context(config, "first", is_immutable_id=True)
    builder = make_resource("builder", config, "gone")
    with (
        patch(
            "pywhales.components.context.cli_wrapper.run",
            return_value='[{"Name":"first"}]',
        ),
        run_builders(listing(builder_line("other"))),
        pytest.raises(ParsingError),
    ):
        capture_inventory([context, builder], policy=POLICY)
    assert context._inspect_result is None and builder._inspect_result is None
