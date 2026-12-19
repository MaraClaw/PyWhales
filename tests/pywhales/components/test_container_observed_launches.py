import json
import os
import struct
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from pywhales import DockerClient, observation
from pywhales.client_config import ParsingError, ReloadableObject
from pywhales.telemetry import RefusalRecord, TelemetryRecord
from tests.pywhales.components.argv_fakes import Rule, calls, fake_cli_call
from tests.pywhales.components.hydration_fakes import identity_of, snapshot_of
from tests.pywhales.components.observed_fakes import (
    CONTAINER_INSPECT,
    argv_bytes,
    container_ids,
    container_rules,
    inspected,
    listing,
    observed_client,
    policy_of,
    snapshots,
    spans,
    window_rules,
)

type Lister = Callable[[DockerClient], Sequence[ReloadableObject[Any]]]


@pytest.mark.parametrize("fault", ["malformed", "mismatched"])
def test_observed_hydration_rejects_a_bad_chunk_without_retrying(
    tmp_path: Path, fault: str
) -> None:
    ids = container_ids(5)
    stranger = snapshot_of("container", identity_of("container", 99))
    bad = {
        "malformed": Rule(stdout="not json"),
        "mismatched": Rule(
            stdout=json.dumps([snapshot_of("container", ids[0]), stranger])
        ),
    }[fault]
    healthy = snapshots("container")

    def reply(window: Sequence[str]) -> Rule:
        return bad if list(window) == ids[:2] else healthy(window)

    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(
        tmp_path, container_rules(ids, spans(2, 2, 1), reply), telemetry.append
    )
    with observation(policy_of(references=2)), pytest.raises(ParsingError):
        client.container.list(hydrate=True)
    assert inspected(log, CONTAINER_INSPECT) == [ids[:2]]


def test_observed_hydration_pins_by_identity_and_pinned_reads_launch_nothing(
    tmp_path: Path,
) -> None:
    ids = container_ids(5)
    healthy = snapshots("container")
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(
        tmp_path,
        container_rules(ids, spans(2, 2, 1), lambda window: healthy(window[::-1])),
        telemetry.append,
    )
    with patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 0.0):
        with observation(policy_of(references=2)):
            containers = client.container.list(hydrate=True)
        launched = len(calls(log))
        names = [container.name for container in containers]
    assert [container.id for container in containers] == ids
    assert names == [f"c-{identity[:6]}" for identity in ids]
    assert len(calls(log)) == launched
    assert inspected(log, CONTAINER_INSPECT) == [ids[:2], ids[2:4], ids[4:]]


def test_observed_default_list_launches_only_the_listing(tmp_path: Path) -> None:
    ids = container_ids(3)
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(
        tmp_path, container_rules(ids, spans(3)), telemetry.append
    )
    with observation(policy_of(references=2)):
        containers = client.container.list()
    assert [container.id for container in containers] == ids
    assert all(container._inspect_result is None for container in containers)
    assert calls(log) == [["container", "list", "-q", "--no-trunc"]]


_OTHER_PRODUCERS: dict[str, tuple[Sequence[str], Lister]] = {
    "image": (("image", "list"), lambda client: client.image.list(hydrate=True)),
    "network": (("network", "ls"), lambda client: client.network.list(hydrate=True)),
    "volume": (("volume", "list"), lambda client: client.volume.list(hydrate=True)),
    "config": (("config", "list"), lambda client: client.config.list(hydrate=True)),
    "secret": (("secret", "list"), lambda client: client.secret.list(hydrate=True)),
    "node": (("node", "list"), lambda client: client.node.list(hydrate=True)),
}


@pytest.mark.parametrize("kind", list(_OTHER_PRODUCERS))
def test_observed_hydration_uses_each_producers_inspect_command(
    tmp_path: Path, kind: str
) -> None:
    list_tokens, hydrate = _OTHER_PRODUCERS[kind]
    ids = [identity_of(kind, index) for index in range(5)]
    command = (kind, "inspect")
    rules = [
        listing(list_tokens, ids),
        *window_rules(command, ids, [(0, 5), *spans(2, 2, 1)], snapshots(kind)),
    ]
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(tmp_path, rules, telemetry.append)
    limit = argv_bytes(client, command, ids[:2])
    with observation(policy_of(argv=limit)):
        resources = hydrate(client)
    assert [resource._get_immutable_id() for resource in resources] == ids
    assert all(resource._pinned for resource in resources)
    assert inspected(log, command) == [ids[:2], ids[2:4], ids[4:]]
    assert not any(isinstance(record, RefusalRecord) for record in telemetry)


@pytest.mark.skipif(os.name == "nt", reason="POSIX native argv and environment budget")
@pytest.mark.parametrize(
    ("shortfall", "sizes"),
    [(0, (2, 1)), (1, (1, 1, 1))],
    ids=["exact-fit", "one-byte-short"],
)
def test_observed_hydration_counts_the_launch_environment_against_the_native_limit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    shortfall: int,
    sizes: tuple[int, ...],
) -> None:
    ids = container_ids(3)
    client_call, log = fake_cli_call(tmp_path, container_rules(ids, spans(*sizes)))
    padding = {"PYWHALES_TEST_PAD": "x" * 1000}
    client = DockerClient(
        client_call=client_call, environment=padding, inherited_environment_names=()
    )
    argv = [str(part) for part in client.client_config.docker_cmd]
    argv += [*CONTAINER_INSPECT, *ids[:2]]
    strings = [*argv, *(f"{key}={value}" for key, value in padding.items())]
    native_total = sum(len(os.fsencode(text)) + 1 for text in strings)
    native_total += (len(argv) + len(padding) + 2) * struct.calcsize("P")
    real_sysconf = os.sysconf
    monkeypatch.setattr(
        os,
        "sysconf",
        lambda name: (
            native_total - shortfall if name == "SC_ARG_MAX" else real_sysconf(name)
        ),
    )
    with observation(policy_of()):
        containers = client.container.list(hydrate=True)
    assert [container.id for container in containers] == ids
    assert inspected(log, CONTAINER_INSPECT) == [ids[a:b] for a, b in spans(*sizes)]
