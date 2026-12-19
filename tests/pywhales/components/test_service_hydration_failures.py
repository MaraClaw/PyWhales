from collections.abc import Callable
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

from pywhales.client_config import ParsingError
from tests.pywhales.components.hydration_fakes import (
    INSPECT_FAILURES,
    FakeCli,
    fake_daemon,
    identity_of,
)
from tests.pywhales.components.observed_fakes import service_ids


@pytest.mark.parametrize("hydrate", [False, True], ids=["lazy", "hydrated"])
def test_service_list_is_empty_when_every_service_vanished(hydrate: bool) -> None:
    ids = service_ids(3)
    cli = FakeCli("service", ids)
    cli.vanish_on_list = set(ids)
    with fake_daemon(cli) as client:
        assert client.service.list(hydrate=hydrate) == []
    assert [len(batch) for batch in cli.resolves()] == [3, 1, 2, 1, 1]
    assert cli.inspects() == []


def test_lazy_service_list_hands_surviving_full_ids_to_task_list() -> None:
    ids = service_ids(3)
    cli = FakeCli("service", ids)
    cli.vanish_on_list = {ids[1]}
    with fake_daemon(cli) as client:
        client.task.list()
    (ps,) = [launch for launch in cli.launches if launch[1:3] == ["service", "ps"]]
    assert ps[3:] == ["--quiet", "--no-trunc", ids[0], ids[2]]
    assert [len(batch) for batch in cli.resolves()] == [3, 1, 2, 1, 1]


@pytest.mark.parametrize(
    ("hydrate", "formatted"),
    [(False, True), (True, True), (True, False)],
    ids=["lazy-resolution", "resolution", "inspection"],
)
@pytest.mark.parametrize("failure", list(INSPECT_FAILURES))
def test_service_list_does_not_hide_other_failures(
    failure: str, hydrate: bool, formatted: bool
) -> None:
    ids = service_ids(4)
    cli = FakeCli("service", ids)
    expected = INSPECT_FAILURES[failure]
    with (
        fake_daemon(cli) as client,
        patch(
            "subprocess.run",
            side_effect=cli.failing({"inspect"}, failure, formatted=formatted),
        ),
        pytest.raises(expected) as caught,
    ):
        client.service.list(hydrate=hydrate)
    assert type(caught.value) is expected
    assert len(cli.resolves()) == 1
    assert len(cli.inspects()) == (0 if formatted else 1)


_MALFORMED_ROWS: dict[str, Callable[[list[str]], list[str]]] = {
    "missing": lambda rows: rows[:-1],
    "extra": lambda rows: [*rows, rows[0]],
    "mismatched": lambda rows: rows[::-1],
}


@pytest.mark.parametrize("hydrate", [False, True], ids=["lazy", "hydrated"])
@pytest.mark.parametrize("rows", list(_MALFORMED_ROWS))
def test_service_list_rejects_malformed_resolution_rows(
    rows: str, hydrate: bool
) -> None:
    cli = FakeCli("service", service_ids(3))

    def answer(
        argv: list[object], *args: object, **kwargs: object
    ) -> CompletedProcess[bytes]:
        response = cli(argv, *args, **kwargs)
        if "--format" not in argv:
            return response
        resolved = _MALFORMED_ROWS[rows](response.stdout.decode().splitlines())
        return CompletedProcess([], 0, "\n".join(resolved).encode(), b"")

    with (
        fake_daemon(cli) as client,
        patch("subprocess.run", side_effect=answer),
        pytest.raises(ParsingError),
    ):
        client.service.list(hydrate=hydrate)
    assert len(cli.resolves()) == 1
    assert cli.inspects() == []


def test_hydrated_service_list_matches_results_by_exact_identity() -> None:
    ids = service_ids(3)
    cli = FakeCli("service", ids)
    cli.reorder = True
    with fake_daemon(cli) as client:
        for service in client.service.list(hydrate=True):
            assert service._inspect_result is not None
            assert service._inspect_result.id == service.id
        cli.corrupt = {ids[1]: identity_of("service", 99)}
        with pytest.raises(ParsingError):
            client.service.list(hydrate=True)
    assert len(cli.inspects()) == 1
