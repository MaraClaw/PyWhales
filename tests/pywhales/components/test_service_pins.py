import copy
import json
import pickle
from collections.abc import Callable
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

from pywhales import DockerClient, Service
from pywhales.client_config import ClientConfig, ParsingError
from pywhales.exceptions import DockerException
from tests.pywhales.components.hydration_fakes import FakeCli, fake_daemon
from tests.pywhales.components.observed_fakes import service_ids

_SERVICE_MUTATIONS: dict[str, Callable[[DockerClient, Service], object]] = {
    "handle-update": lambda client, service: service.update(replicas=2),
    "handle-scale": lambda client, service: service.scale(2),
    "handle-remove": lambda client, service: service.remove(),
    "cli-update": lambda client, service: client.service.update(service, force=True),
    "cli-scale": lambda client, service: client.service.scale({service: 2}),
    "cli-rollback": lambda client, service: client.service.rollback(service),
    "cli-remove": lambda client, service: client.service.remove([service]),
}


@pytest.mark.parametrize("mutation", list(_SERVICE_MUTATIONS))
def test_mutating_call_releases_only_that_services_pin(mutation: str) -> None:
    ids = service_ids(2)
    cli = FakeCli("service", ids)
    with fake_daemon(cli) as client:
        mutated, untouched = client.service.list(hydrate=True)
        _SERVICE_MUTATIONS[mutation](client, mutated)
        before = len(cli.inspects())
        assert untouched.spec is not None
        assert len(cli.inspects()) == before
        assert mutated.spec is not None
        assert len(cli.inspects()) == before + 1


@pytest.mark.parametrize("mutation", list(_SERVICE_MUTATIONS))
def test_failed_mutation_still_releases_the_services_pin(mutation: str) -> None:
    ids = service_ids(1)
    cli = FakeCli("service", ids)
    failing = cli.failing({"update", "scale", "rollback", "remove"}, "command")
    with fake_daemon(cli) as client:
        (service,) = client.service.list(hydrate=True)
        with (
            patch("subprocess.run", side_effect=failing),
            pytest.raises(DockerException),
        ):
            _SERVICE_MUTATIONS[mutation](client, service)
        before = len(cli.inspects())
        assert service.spec is not None
    assert len(cli.inspects()) == before + 1


def test_copied_hydrated_service_and_batch_inspected_service_hold_no_pin() -> None:
    ids = service_ids(1)
    cli = FakeCli("service", ids)
    with fake_daemon(cli) as client:
        (service,) = client.service.list(hydrate=True)
        assert service._pinned is True
        assert copy.copy(service)._pinned is False
        assert pickle.loads(pickle.dumps(service))._pinned is False
        (inspected,) = client.service.inspect(ids)
        assert inspected._pinned is False


type _Call = Callable[[DockerClient], object]


_REJECTED: list[tuple[str, _Call]] = [
    ("create-image", lambda c: c.service.create("--bad", None)),
    ("inspect", lambda c: c.service.inspect("--bad")),
    ("inspect-list", lambda c: c.service.inspect(["web", "--bad"])),
    ("inspect-pretty", lambda c: c.service.inspect("--bad", pretty=True)),
    ("logs", lambda c: c.service.logs("--bad")),
    ("ps", lambda c: c.service.ps("--bad")),
    ("ps-list", lambda c: c.service.ps(["web", "--bad"])),
    ("remove", lambda c: c.service.remove("--bad")),
    ("remove-list", lambda c: c.service.remove(["web", "--bad"])),
    ("rollback", lambda c: c.service.rollback("--bad")),
    ("scale", lambda c: c.service.scale({"--bad": 1})),
    ("scale-later", lambda c: c.service.scale({"web": 1, "--bad": 2})),
    ("update", lambda c: c.service.update("--bad")),
]


@pytest.mark.parametrize(
    "call", [call for _, call in _REJECTED], ids=[name for name, _ in _REJECTED]
)
def test_flag_like_operands_are_rejected_before_lookup(call: _Call) -> None:
    client = DockerClient()
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        patch.object(
            ClientConfig,
            "get_client_call_with_path",
            side_effect=AssertionError("command lookup"),
        ),
        patch(
            "pywhales.components.service.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        pytest.raises(ValueError) as rejected,
    ):
        call(client)

    assert "--bad" not in str(rejected.value)
    assert "--bad" not in repr(rejected.value.args)


def _service_record(identity: str, name: str, **labels: str) -> dict[str, object]:
    return {"ID": identity * 27, "Spec": {"Name": name, "Labels": labels}}


def _service_labels(service: Service) -> dict[str, str]:
    snapshot = service._inspect_result
    assert snapshot is not None
    assert snapshot.spec is not None
    assert snapshot.spec.labels is not None
    return snapshot.spec.labels


def test_batch_inspect_gives_every_service_reference_its_own_snapshot() -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    alpha = _service_record("a", "alpha", tier="web")
    bravo = _service_record("b", "bravo", tier="db")
    references = ["alpha", "a" * 27, "a" * 8, "bravo"]
    response = json.dumps([bravo, alpha, alpha, alpha]).encode()
    with patch(
        "subprocess.run", return_value=CompletedProcess([], 0, response, b"")
    ) as command:
        services = client.service.inspect(references)
    command.assert_called_once()
    assert [service._get_immutable_id() for service in services] == [
        "a" * 27,
        "a" * 27,
        "a" * 27,
        "b" * 27,
    ]
    for index, service in enumerate(services):
        _service_labels(service)["seen"] = str(index)
    assert [_service_labels(service)["seen"] for service in services] == [
        "0",
        "1",
        "2",
        "3",
    ]


@pytest.mark.parametrize(
    ("references", "records"),
    [
        (
            ["alpha", "a" * 27],
            [_service_record("a", "alpha"), _service_record("a", "alpha", tier="db")],
        ),
        (
            ["alpha", "alpha"],
            [_service_record("a", "alpha"), _service_record("b", "bravo")],
        ),
    ],
    ids=["conflicting-payloads", "wrong-multiplicity"],
)
def test_batch_inspect_service_rejects_inconsistent_duplicate_identities(
    references: list[str], records: list[dict[str, object]]
) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    response = json.dumps(records).encode()
    with (
        patch("subprocess.run", return_value=CompletedProcess([], 0, response, b"")),
        patch.object(Service, "_set_inspect_result") as hydrate,
        pytest.raises(ParsingError),
    ):
        client.service.inspect(references)
    hydrate.assert_not_called()
