from pathlib import Path

import pytest

from pywhales import CancelToken, observation
from pywhales.exceptions import ObservationCancelled, ObservationLimitError
from pywhales.telemetry import LaunchRecord, RefusalRecord, TelemetryRecord
from tests.pywhales.components.observed_fakes import (
    CONTAINER_INSPECT,
    SENTINEL,
    after_completions,
    argv_bytes,
    container_ids,
    container_rules,
    inspected,
    observed_client,
    policy_of,
    sentinels,
    snapshots,
    spans,
)


@pytest.mark.parametrize(
    ("fit", "shortfall", "sizes"),
    [(3, 0, (3, 2)), (3, 1, (2, 2, 1)), (2, 1, (1, 1, 1, 1, 1))],
    ids=["exact-fit", "one-byte-short", "one-argument-per-launch"],
)
def test_observed_hydration_chunks_fit_the_argv_limit(
    tmp_path: Path, fit: int, shortfall: int, sizes: tuple[int, ...]
) -> None:
    ids = container_ids(5)
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(
        tmp_path, container_rules(ids, spans(*sizes)), telemetry.append
    )
    limit = argv_bytes(client, CONTAINER_INSPECT, ids[:fit]) - shortfall
    with observation(policy_of(argv=limit)):
        containers = client.container.list(hydrate=True)
    assert [container.id for container in containers] == ids
    assert inspected(log, CONTAINER_INSPECT) == [ids[a:b] for a, b in spans(*sizes)]
    assert not any(isinstance(record, RefusalRecord) for record in telemetry)
    launched = [record for record in telemetry if isinstance(record, LaunchRecord)]
    assert len(launched) == 1 + len(sizes)


@pytest.mark.parametrize(
    ("count", "references", "sizes"),
    [(5, 2, (2, 2, 1)), (5, 1, (1, 1, 1, 1, 1)), (101, 1000, (100, 1))],
    ids=["two", "one", "ceiling"],
)
def test_observed_hydration_chunks_respect_max_references_and_the_ceiling(
    tmp_path: Path, count: int, references: int, sizes: tuple[int, ...]
) -> None:
    ids = container_ids(count)
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(
        tmp_path, container_rules(ids, spans(*sizes)), telemetry.append
    )
    with observation(policy_of(references=references)):
        containers = client.container.list(hydrate=True)
    assert [container.id for container in containers] == ids
    assert inspected(log, CONTAINER_INSPECT) == [ids[a:b] for a, b in spans(*sizes)]


def test_observed_hydration_refuses_a_reference_that_cannot_launch_alone(
    tmp_path: Path,
) -> None:
    ids = ["a" * 64, "b" * 64, "c" * 400, "d" * 64]
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(
        tmp_path, container_rules(ids, [(0, 2)]), telemetry.append
    )
    limit = argv_bytes(client, CONTAINER_INSPECT, ids[2:3]) - 1
    with (
        observation(policy_of(argv=limit)),
        pytest.raises(ObservationLimitError) as caught,
    ):
        client.container.list(hydrate=True)
    refusal = caught.value
    assert (refusal.reason, refusal.limit, refusal.measured) == (
        "argv",
        limit,
        limit + 1,
    )
    assert inspected(log, CONTAINER_INSPECT) == [ids[:2]]
    assert sum(isinstance(record, RefusalRecord) for record in telemetry) == 1


def test_observed_hydration_reprobes_a_vanished_container_in_the_planned_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = container_ids(4)
    gone = {ids[2]: f"Error: No such container: {ids[2]}"}
    telemetry: list[TelemetryRecord] = []
    observer = after_completions(
        2, lambda: monkeypatch.setenv(SENTINEL, "changed"), telemetry
    )
    rules = container_rules(
        ids, [*spans(2, 2), (2, 3), (3, 4)], snapshots("container", gone)
    )
    client, log = observed_client(tmp_path, rules, observer)
    monkeypatch.setenv(SENTINEL, "planned")
    with observation(policy_of(references=4)):
        containers = client.container.list(hydrate=True)
    assert [container.id for container in containers] == [ids[0], ids[1], ids[3]]
    assert inspected(log, CONTAINER_INSPECT) == [
        ids,
        ids[:2],
        ids[2:],
        ids[2:3],
        ids[3:],
    ]
    assert sentinels(log) == ["planned"] * 6


def test_observed_hydration_does_not_reprobe_a_cancelled_chunk(tmp_path: Path) -> None:
    ids = container_ids(5)
    token = CancelToken()
    telemetry: list[TelemetryRecord] = []
    observer = after_completions(2, token.set, telemetry)
    client, log = observed_client(
        tmp_path, container_rules(ids, spans(2, 2, 1)), observer
    )
    with observation(policy_of(references=2), cancel=token):
        with pytest.raises(ObservationCancelled):
            client.container.list(hydrate=True)
        token.clear()
    assert inspected(log, CONTAINER_INSPECT) == [ids[:2]]
    refusals = [record for record in telemetry if isinstance(record, RefusalRecord)]
    assert [refusal.outcome for refusal in refusals] == ["cancelled"]


def test_observed_hydration_does_not_reprobe_spent_launch_attempts(
    tmp_path: Path,
) -> None:
    ids = container_ids(5)
    telemetry: list[TelemetryRecord] = []
    client, log = observed_client(
        tmp_path, container_rules(ids, spans(2, 2, 1)), telemetry.append
    )
    with (
        observation(policy_of(references=2, attempts=2)),
        pytest.raises(ObservationLimitError) as caught,
    ):
        client.container.list(hydrate=True)
    assert caught.value.reason == "total_launch_attempts"
    assert inspected(log, CONTAINER_INSPECT) == [ids[:2]]
    assert sum(isinstance(record, RefusalRecord) for record in telemetry) == 1
