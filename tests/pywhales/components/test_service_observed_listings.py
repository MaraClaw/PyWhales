import json
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

import pytest

from pywhales import DockerClient, Service, observation
from pywhales.exceptions import ObservationLimitError
from pywhales.telemetry import RefusalRecord, TelemetryRecord
from tests.pywhales.components.argv_fakes import Rule, calls
from tests.pywhales.components.hydration_fakes import identity_of
from tests.pywhales.components.observed_fakes import (
    SENTINEL,
    Reply,
    after_completions,
    argv_bytes,
    inspected,
    listing,
    observed_client,
    policy_of,
    sentinels,
    service_ids,
    snapshots,
    spans,
    truncated_ids,
    window_rules,
)
from tests.pywhales.components.test_gpu_service_preflight import discrete, node_json

SERVICE_INSPECT = ("service", "inspect")


ID_FORMAT = ["--format", "{{.ID}}"]


type Listed = Callable[[DockerClient, bool], Sequence[Service]]


_SERVICE_LISTINGS: dict[str, tuple[tuple[str, str], Listed]] = {
    "service-list": (
        ("service", "list"),
        lambda client, hydrate: client.service.list(hydrate=hydrate),
    ),
    "stack-services": (
        ("stack", "services"),
        lambda client, hydrate: client.stack.services("web", hydrate=hydrate),
    ),
}


def resolutions(
    full: Mapping[str, str], gone: Mapping[str, str] | None = None
) -> Reply:
    """Answer a resolver launch with each reference's full ID, or fail on a gone one."""
    failures = gone or {}

    def reply(window: Sequence[str]) -> Rule:
        for reference in window:
            if reference in failures:
                return Rule(stderr=failures[reference], exit_code=1)
        return Rule(stdout="".join(f"{full[reference]}\n" for reference in window))

    return reply


def resolver_rules(
    references: Sequence[str], chosen: Sequence[tuple[int, int]], reply: Reply
) -> list[Rule]:
    """Return rules answering the chosen `service inspect --format` launches.

    The span of every reference is answered too, so an unplanned launch naming
    them all fails on its launch list instead of on a parse error.
    """
    return window_rules(
        (*SERVICE_INSPECT, *ID_FORMAT),
        references,
        [(0, len(references)), *chosen],
        reply,
    )


def hydrate_rules(ids: Sequence[str], chosen: Sequence[tuple[int, int]]) -> list[Rule]:
    """Return rules answering the chosen plain `service inspect` launches."""
    return window_rules(
        SERVICE_INSPECT, ids, [(0, len(ids)), *chosen], snapshots("service")
    )


def resolver_launches(log: Path) -> list[list[str]]:
    """Return the references of every `service inspect --format` launch."""
    return [
        args[:-2] for args in inspected(log, SERVICE_INSPECT) if args[-2:] == ID_FORMAT
    ]


def hydrate_launches(log: Path) -> list[list[str]]:
    """Return the IDs of every plain `service inspect` launch."""
    return [args for args in inspected(log, SERVICE_INSPECT) if args[-2:] != ID_FORMAT]


@pytest.mark.parametrize("listed", list(_SERVICE_LISTINGS))
@pytest.mark.parametrize(
    ("hydrate", "shortfall", "resolver_sizes", "inspect_sizes"),
    [
        (False, 0, (2, 1), ()),
        (False, 1, (1, 1, 1), ()),
        (True, 0, (2, 1), (2, 1)),
        (True, 1, (2, 1), (1, 1, 1)),
    ],
    ids=["lazy-exact", "lazy-short", "hydrated-exact", "hydrated-short"],
)
def test_observed_service_listings_size_each_launch_kind_by_its_own_argv(
    tmp_path: Path,
    listed: str,
    hydrate: bool,
    shortfall: int,
    resolver_sizes: tuple[int, ...],
    inspect_sizes: tuple[int, ...],
) -> None:
    tokens, list_services = _SERVICE_LISTINGS[listed]
    ids = service_ids(3)
    references = truncated_ids(ids)
    full = dict(zip(references, ids, strict=True))
    rules = [
        listing(tokens, references),
        *resolver_rules(references, spans(*resolver_sizes), resolutions(full)),
        *hydrate_rules(ids, spans(*inspect_sizes)),
    ]
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(tmp_path, rules, telemetry.append)
    bound = (
        argv_bytes(client, SERVICE_INSPECT, ids[:2])
        if hydrate
        else argv_bytes(client, SERVICE_INSPECT, [*references[:2], *ID_FORMAT])
    )
    with observation(policy_of(argv=bound - shortfall)):
        services = list_services(client, hydrate)
    assert [service.id for service in services] == ids
    assert resolver_launches(log) == [
        references[a:b] for a, b in spans(*resolver_sizes)
    ]
    assert hydrate_launches(log) == [ids[a:b] for a, b in spans(*inspect_sizes)]
    assert not any(isinstance(record, RefusalRecord) for record in telemetry)


def test_observed_service_listing_bounds_both_launch_kinds_by_max_references(
    tmp_path: Path,
) -> None:
    ids = service_ids(5)
    references = truncated_ids(ids)
    sizes = spans(2, 2, 1)
    full = dict(zip(references, ids, strict=True))
    rules = [
        listing(("service", "list"), references),
        *resolver_rules(references, sizes, resolutions(full)),
        *hydrate_rules(ids, sizes),
    ]
    client, log = observed_client(tmp_path, rules)
    with observation(policy_of(references=2)):
        services = client.service.list(hydrate=True)
    assert [service.id for service in services] == ids
    assert resolver_launches(log) == [references[a:b] for a, b in sizes]
    assert hydrate_launches(log) == [ids[a:b] for a, b in sizes]


def test_observed_service_listing_refuses_a_reference_that_cannot_launch_alone(
    tmp_path: Path,
) -> None:
    references = ["a" * 12, "b" * 12, "c" * 300, "d" * 12]
    full = {reference: reference + "k" * 13 for reference in references}
    rules = [
        listing(("service", "list"), references),
        *resolver_rules(references, [(0, 2)], resolutions(full)),
    ]
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(tmp_path, rules, telemetry.append)
    limit = argv_bytes(client, SERVICE_INSPECT, [references[2], *ID_FORMAT]) - 1
    with (
        observation(policy_of(argv=limit)),
        pytest.raises(ObservationLimitError) as caught,
    ):
        client.service.list()
    refusal = caught.value
    assert (refusal.reason, refusal.limit, refusal.measured) == (
        "argv",
        limit,
        limit + 1,
    )
    assert resolver_launches(log) == [references[:2]]
    assert sum(isinstance(record, RefusalRecord) for record in telemetry) == 1


def test_observed_service_resolution_reprobes_a_vanished_service_in_the_planned_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = service_ids(4)
    references = truncated_ids(ids)
    full = dict(zip(references, ids, strict=True))
    gone = {
        references[2]: f"Error response from daemon: service {references[2]} not found"
    }
    telemetry: list[TelemetryRecord] = []
    observer = after_completions(
        2, lambda: monkeypatch.setenv(SENTINEL, "changed"), telemetry
    )
    rules = [
        listing(("service", "list"), references),
        *resolver_rules(
            references,
            [(0, 2), (2, 4), (2, 3), (3, 4)],
            resolutions(full, gone),
        ),
    ]
    client, log = observed_client(tmp_path, rules, observer)
    monkeypatch.setenv(SENTINEL, "planned")
    with observation(policy_of(references=4)):
        services = client.service.list()
    assert [service.id for service in services] == [ids[0], ids[1], ids[3]]
    assert resolver_launches(log) == [
        references,
        references[:2],
        references[2:],
        references[2:3],
        references[3:],
    ]
    assert sentinels(log) == ["planned"] * 6


def test_observed_gpu_preflight_inspects_nodes_in_argv_sized_batches(
    tmp_path: Path,
) -> None:
    nodes = [identity_of("node", index) for index in range(4)]

    def reply(window: Sequence[str]) -> Rule:
        return Rule(
            stdout=json.dumps(
                [node_json(identity, discrete("gpu", 2)) for identity in window]
            )
        )

    rules = [
        listing(("node", "list"), nodes),
        *window_rules(("node", "inspect"), nodes, [(0, 4), *spans(2, 2)], reply),
        Rule(match=("service", "create"), stdout="svc0123456789\n"),
    ]
    client, log = observed_client(tmp_path, rules)
    limit = argv_bytes(client, ("node", "inspect"), nodes[:2])
    with observation(policy_of(argv=limit)):
        service = client.service.create(
            "img", None, generic_resources=["gpu=2"], require_gpu=True
        )
    assert service.id == "svc0123456789"
    assert calls(log) == [
        ["node", "list", "--quiet"],
        ["node", "inspect", *nodes[:2]],
        ["node", "inspect", *nodes[2:]],
        ["service", "create", "--quiet", "--generic-resource", "gpu=2", "img"],
    ]
