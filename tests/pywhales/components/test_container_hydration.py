import inspect
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

from pywhales.client_config import ParsingError
from pywhales.exceptions import DockerException
from tests.pywhales.components.hydration_fakes import FakeCli, fake_daemon, identity_of
from tests.pywhales.components.observed_fakes import container_ids


def test_hydrated_container_list_costs_one_listing_plus_one_launch_per_chunk() -> None:
    ids = container_ids(5)
    cli = FakeCli("container", ids)
    with fake_daemon(cli, chunk_size=2) as client:
        containers = client.container.list(hydrate=True)
        assert [container.id for container in containers] == ids
        launches = len(cli.launches)
        assert [container.name for container in containers] == [
            f"c-{identity[:6]}" for identity in ids
        ]
        assert all(
            container.state is not None and container.state.running is False
            for container in containers
        )
    assert launches == 4
    assert cli.lists() == [["docker-test", "container", "list", "-q", "--no-trunc"]]
    assert cli.inspects() == [ids[:2], ids[2:4], ids[4:]]
    assert len(cli.launches) == launches


def test_hydrated_container_list_keeps_filters_and_alias() -> None:
    ids = container_ids(2)
    cli = FakeCli("container", ids)
    with fake_daemon(cli) as client:
        containers = client.ps(True, [("status", "exited")], hydrate=True)
        assert [container.id for container in containers] == ids
        hydrate = inspect.signature(client.container.list).parameters["hydrate"]
        assert hydrate.kind is inspect.Parameter.KEYWORD_ONLY
        assert hydrate.default is False
    assert cli.lists()[0] == [
        "docker-test",
        "container",
        "list",
        "-q",
        "--no-trunc",
        "--all",
        "--filter",
        "status=exited",
    ]


def test_default_container_list_stays_lazy_and_expiring() -> None:
    ids = container_ids(3)
    cli = FakeCli("container", ids)
    with fake_daemon(cli) as client:
        containers = client.container.list()
        assert [container.id for container in containers] == ids
        assert cli.inspects() == []
        assert containers[0].state is not None
        assert containers[0].state is not None
    assert cli.inspects() == [[ids[0]], [ids[0]]]


def test_hydrated_container_list_without_containers_launches_no_inspect() -> None:
    cli = FakeCli("container", [])
    with fake_daemon(cli) as client:
        assert client.container.list(hydrate=True) == []
    assert cli.inspects() == []
    assert len(cli.launches) == 1


def test_vanished_container_reprobes_only_the_affected_chunk() -> None:
    ids = container_ids(6)
    cli = FakeCli("container", ids)
    cli.vanish_on_list = {ids[4]}
    with fake_daemon(cli, chunk_size=3) as client:
        containers = client.container.list(hydrate=True)
        launches = len(cli.launches)
        assert [container.id for container in containers] == [
            identity for identity in ids if identity != ids[4]
        ]
        assert all(container.state is not None for container in containers)
    assert len(cli.launches) == launches
    assert cli.inspects() == [
        ids[:3],
        ids[3:],
        [ids[3]],
        ids[4:],
        [ids[4]],
        [ids[5]],
    ]


def test_hydrated_container_list_is_empty_when_every_container_vanished() -> None:
    ids = container_ids(3)
    cli = FakeCli("container", ids)
    cli.vanish_on_list = set(ids)
    with fake_daemon(cli) as client:
        assert client.container.list(hydrate=True) == []
    assert [len(batch) for batch in cli.inspects()] == [3, 1, 2, 1, 1]


def test_hydrated_container_list_does_not_hide_other_inspect_failures() -> None:
    ids = container_ids(4)
    cli = FakeCli("container", ids)

    def fail_inspect(argv: list[str], *args: object, **kwargs: object) -> object:
        if argv[1:3] == ["container", "inspect"]:
            return CompletedProcess(argv, 1, b"", b"Error response from daemon: boom")
        return cli(argv, *args, **kwargs)

    with (
        fake_daemon(cli) as client,
        patch("subprocess.run", side_effect=fail_inspect),
        pytest.raises(DockerException) as caught,
    ):
        client.container.list(hydrate=True)
    assert type(caught.value) is DockerException
    assert len(cli.launches) == 1


def test_hydrated_container_list_matches_results_by_exact_identity() -> None:
    ids = container_ids(3)
    cli = FakeCli("container", ids)
    cli.reorder = True
    with fake_daemon(cli) as client:
        containers = client.container.list(hydrate=True)
        for container in containers:
            assert container._inspect_result is not None
            assert container._inspect_result.id == container.id
        cli.corrupt = {ids[1]: identity_of("container", 99)}
        with pytest.raises(ParsingError):
            client.container.list(hydrate=True)


def test_reload_ends_the_pin_of_a_hydrated_container() -> None:
    ids = container_ids(2)
    cli = FakeCli("container", ids)
    with fake_daemon(cli) as client:
        first, second = client.container.list(hydrate=True)
        before = len(cli.launches)
        assert first.state is not None
        assert len(cli.launches) == before
        first.reload()
        assert len(cli.launches) == before + 1
        assert first.state is not None
        assert len(cli.launches) == before + 2
        assert second.state is not None
        assert len(cli.launches) == before + 2
