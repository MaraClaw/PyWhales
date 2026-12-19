"""Shared inspection fakes for the bounded bulk reload tests."""

from collections.abc import Sequence

from pywhales import Context
from pywhales.inventory import InventoryResource


def inspect_contexts(
    resources: Sequence[InventoryResource],
) -> list[InventoryResource]:
    result: list[InventoryResource] = []
    for resource in resources:
        assert isinstance(resource, Context)
        staged = Context(
            resource.client_config, resource._get_immutable_id(), is_immutable_id=True
        )
        staged._set_inspect_result(
            staged._parse_inspect_result({"Name": resource._get_immutable_id()})
        )
        result.append(staged)
    return result
