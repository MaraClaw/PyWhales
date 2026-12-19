import inspect

import pytest

from tests.pywhales.components.hydration_fakes import FakeCli, fake_daemon
from tests.pywhales.components.observed_fakes import service_ids, truncated_ids


def test_hydrated_service_list_resolves_truncated_ids_then_inspects_per_chunk() -> None:
    ids = service_ids(5)
    cli = FakeCli("service", ids)
    with fake_daemon(cli, chunk_size=2) as client:
        services = client.service.list(hydrate=True)
        launches = len(cli.launches)
        assert [service.id for service in services] == ids
        for service in services:
            assert service._inspect_result is not None
            assert service._inspect_result.id == service.id
        assert [
            service.spec.name for service in services if service.spec is not None
        ] == [f"ser-{index:04d}" for index in range(5)]
    assert launches == 7
    assert cli.lists() == [["docker-test", "service", "list", "--quiet"]]
    truncated = truncated_ids(ids)
    assert cli.resolves() == [truncated[:2], truncated[2:4], truncated[4:]]
    assert cli.inspects() == [ids[:2], ids[2:4], ids[4:]]
    assert len(cli.launches) == launches


@pytest.mark.parametrize("hydrate", [False, True], ids=["lazy", "hydrated"])
@pytest.mark.parametrize(
    ("count", "chunks"), [(0, []), (100, [100]), (101, [100, 1])], ids=str
)
def test_service_list_resolves_and_inspects_at_most_one_chunk_bound(
    count: int, chunks: list[int], hydrate: bool
) -> None:
    ids = service_ids(count)
    cli = FakeCli("service", ids)
    with fake_daemon(cli) as client:
        services = client.service.list(hydrate=hydrate)
    assert [service.id for service in services] == ids
    assert [len(batch) for batch in cli.resolves()] == chunks
    assert [len(batch) for batch in cli.inspects()] == (chunks if hydrate else [])
    assert len(cli.launches) == 1 + len(chunks) * (2 if hydrate else 1)


@pytest.mark.parametrize(
    ("validity", "reads"), [(0.0, 2), (3600.0, 1)], ids=["expired", "fresh"]
)
def test_default_service_list_stays_lazy_unpinned_and_expiring(
    validity: float, reads: int
) -> None:
    ids = service_ids(3)
    cli = FakeCli("service", ids)
    with fake_daemon(cli, validity=validity) as client:
        services = client.service.list([("name", "svc")])
        assert [service.id for service in services] == ids
        assert all(s.client_config is client.client_config for s in services)
        assert all(s._inspect_result is None and not s._pinned for s in services)
        assert cli.inspects() == []
        assert services[0].spec is not None
        assert services[0].spec is not None
        assert not services[0]._pinned
        hydrate = inspect.signature(client.service.list).parameters["hydrate"]
        assert hydrate.kind is inspect.Parameter.KEYWORD_ONLY
        assert hydrate.default is False
    assert cli.launches[:2] == [
        ["docker-test", "service", "list", "--quiet", "--filter", "name=svc"],
        [
            "docker-test",
            "service",
            "inspect",
            *truncated_ids(ids),
            "--format",
            "{{.ID}}",
        ],
    ]
    assert cli.inspects() == [[ids[0]]] * reads
    assert len(cli.launches) == 2 + reads


def test_hydrated_service_list_keeps_filters() -> None:
    ids = service_ids(2)
    cli = FakeCli("service", ids)
    with fake_daemon(cli) as client:
        client.service.list([("label", "tier=web"), ("name", "svc")], hydrate=True)
    assert cli.lists() == [
        [
            "docker-test",
            "service",
            "list",
            "--quiet",
            "--filter",
            "label=tier=web",
            "--filter",
            "name=svc",
        ]
    ]


@pytest.mark.parametrize("hydrate", [False, True], ids=["lazy", "hydrated"])
def test_services_removed_before_resolution_reprobe_only_the_affected_chunk(
    hydrate: bool,
) -> None:
    ids = service_ids(6)
    truncated = truncated_ids(ids)
    cli = FakeCli("service", ids)
    cli.vanish_on_list = {ids[4]}
    with fake_daemon(cli, chunk_size=3) as client:
        services = client.service.list(hydrate=hydrate)
        launches = len(cli.launches)
        assert [service.id for service in services] == [
            identity for identity in ids if identity != ids[4]
        ]
        if hydrate:
            assert all(service.spec is not None for service in services)
        else:
            assert all(service._inspect_result is None for service in services)
    assert len(cli.launches) == launches
    assert cli.resolves() == [
        truncated[:3],
        truncated[3:],
        truncated[3:4],
        truncated[4:],
        truncated[4:5],
        truncated[5:],
    ]
    assert cli.inspects() == ([ids[:3], [ids[3], ids[5]]] if hydrate else [])


def test_services_removed_before_inspection_reprobe_only_the_affected_chunk() -> None:
    ids = service_ids(6)
    cli = FakeCli("service", ids)
    cli.vanish_on_resolve = {ids[1]}
    with fake_daemon(cli, chunk_size=3) as client:
        services = client.service.list(hydrate=True)
        launches = len(cli.launches)
        assert [service.id for service in services] == [ids[0], *ids[2:]]
        assert all(service.spec is not None for service in services)
    assert len(cli.launches) == launches
    assert len(cli.resolves()) == 2
    assert cli.inspects() == [
        ids[:3],
        ids[:1],
        ids[1:3],
        ids[1:2],
        ids[2:3],
        ids[3:],
    ]
