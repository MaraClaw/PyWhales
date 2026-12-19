"""Request, response and staging builders shared by the inventory capture tests."""

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any
from unittest.mock import patch

from pydantic import BaseModel

from pywhales._inventory_dispatch import make_resource
from pywhales._inventory_staging import stage_resources
from pywhales.client_config import ClientConfig
from pywhales.components.context.models import ContextInspectResult
from pywhales.inventory import (
    InspectionPolicy,
    InventoryKind,
    InventoryPayload,
    InventoryRequest,
    capture_inventory,
)

MANIFEST_RESPONSE = json.dumps(
    {
        "schemaVersion": 2,
        "mediaType": "application/vnd.docker.distribution.manifest.list.v2+json",
        "manifests": [{"digest": "sha256:abc", "platform": {"os": "linux"}}],
    }
)


LISTING_ARGV = ["mock-docker", "buildx", "ls", "--format", "{{json . }}"]


POLICY = InspectionPolicy(
    max_references=2, max_argv_bytes=10000, max_response_bytes=10000
)


def request(
    kind: InventoryKind, config: ClientConfig, *references: str
) -> InventoryRequest:
    return InventoryRequest(kind=kind, references=references, client_config=config)


def builder_line(name: str | None, **fields: object) -> str:
    return json.dumps({"Name": name, "Driver": "docker-container", **fields})


def listing(*lines: str) -> str:
    return "\n".join(lines) + "\n"


def run_contexts(args: Sequence[str]) -> str:
    return json.dumps([{"Name": reference} for reference in args[3:]])


@dataclass(frozen=True, slots=True)
class StagingCase:
    kind: InventoryKind
    target: str
    model: type[BaseModel]
    respond: Callable[[Sequence[str]], str]
    nested: Callable[[object], dict[str, Any]]


def context_values(payload: object) -> dict[str, Any]:
    assert isinstance(payload, ContextInspectResult) and payload.metadata is not None
    return payload.metadata


def respond_contexts(args: Sequence[str]) -> str:
    return json.dumps([{"Name": name, "Metadata": {"value": 0}} for name in args[3:]])


CONTEXTS = StagingCase(
    "context",
    "pywhales.components.context.cli_wrapper.run",
    ContextInspectResult,
    respond_contexts,
    context_values,
)


APIS = ("records", "handles")


REPEATED = ("a", "b", "a", "b", "a")


def staged_payloads(
    api: str, case: StagingCase, config: ClientConfig, references: Sequence[str]
) -> list[InventoryPayload]:
    if api == "records":
        snapshot = capture_inventory(
            [request(case.kind, config, *references)], policy=POLICY
        )
        return [record.payload for record in snapshot.records]
    handles = stage_resources(
        [make_resource(case.kind, config, reference) for reference in references],
        POLICY,
    )
    return [
        payload for handle in handles if (payload := handle._inspect_result) is not None
    ]


def run_builders(output: str):  # noqa: ANN201
    return patch("pywhales.components.buildx.cli_wrapper.run", return_value=output)
