"""Recording launch helpers shared by the observed hydration tests.

The container, service and task tests size hydration batches against an active
observation with real recording Python children; nothing here reaches Docker.
"""

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from itertools import accumulate, pairwise
from pathlib import Path

from pywhales import DockerClient, InspectionPolicy
from pywhales._launch_limits import argv_size
from pywhales.telemetry import CompletionRecord, TelemetryRecord
from tests.pywhales.components.argv_fakes import Rule, calls, fake_cli_call
from tests.pywhales.components.hydration_fakes import identity_of, snapshot_of


def container_ids(count: int) -> list[str]:
    return [identity_of("container", index) for index in range(count)]


SENTINEL = "PYWHALES_TEST_SENTINEL"


CONTAINER_INSPECT = ("container", "inspect")


type Observer = Callable[[TelemetryRecord], None]


type Reply = Callable[[Sequence[str]], Rule]


def spans(*sizes: int) -> list[tuple[int, int]]:
    """Return the `(start, stop)` spans of consecutive chunks of the given sizes."""
    return list(pairwise(accumulate(sizes, initial=0)))


def window_rules(
    prefix: Sequence[str],
    identities: Sequence[str],
    chosen: Sequence[tuple[int, int]],
    reply: Reply,
) -> list[Rule]:
    """Return a rule per chosen span answering a launch of exactly its identities.

    A rule matches every launch that holds all of its tokens, so the longest spans
    come first and the rule of a launch's own identities precedes those of its
    subsets. Every rule records `SENTINEL`, the value the child inherited. The four
    inputs vary independently from test to test.

    Args:
        prefix: Tokens every launch of the kind holds, such as its command words.
        identities: Every identity the test may launch, in listing order.
        chosen: `(start, stop)` spans of `identities`, one per expected launch.
        reply: Builds the response for the identities of one span.

    Returns:
        The rules, longest span first.
    """
    ordered = sorted(chosen, key=lambda span: span[0] - span[1])
    return [
        replace(
            reply(identities[start:stop]),
            match=(*prefix, *identities[start:stop]),
            env=(SENTINEL,),
        )
        for start, stop in ordered
    ]


def snapshots(kind: str, gone: Mapping[str, str] | None = None) -> Reply:
    """Answer with the inspect objects of the identities, or fail on a gone one."""
    failures = gone or {}

    def reply(window: Sequence[str]) -> Rule:
        for identity in window:
            if identity in failures:
                return Rule(stderr=failures[identity], exit_code=1)
        return Rule(
            stdout=json.dumps([snapshot_of(kind, identity) for identity in window])
        )

    return reply


def listing(tokens: Sequence[str], printed: Sequence[str]) -> Rule:
    """Answer a listing launch with one printed identity per line."""
    return Rule(
        match=tuple(tokens),
        stdout="".join(f"{identity}\n" for identity in printed),
        env=(SENTINEL,),
    )


def observed_client(
    tmp_path: Path, rules: Sequence[Rule], observer: Observer | None = None
) -> tuple[DockerClient, Path]:
    """Return a client whose launches are real children of the recording fake CLI.

    Args:
        tmp_path: Directory receiving the fake CLI's script, rules and call log.
        rules: Ordered responses of the fake CLI.
        observer: Receives every launch, completion and refusal record, if given.

    Returns:
        The client and the path of the call log.
    """
    client_call, log = fake_cli_call(tmp_path, rules)
    return DockerClient(client_call=client_call, telemetry_observer=observer), log


def after_completions(
    count: int, action: Callable[[], None], telemetry: list[TelemetryRecord]
) -> Observer:
    """Return an observer that stores each record and acts on one completion.

    Args:
        count: Which completion, counting from one, triggers `action`.
        action: Runs inside the observer, on the launching thread.
        telemetry: Receives every record.
    """

    def observe(record: TelemetryRecord) -> None:
        telemetry.append(record)
        done = sum(isinstance(kept, CompletionRecord) for kept in telemetry)
        if isinstance(record, CompletionRecord) and done == count:
            action()

    return observe


def policy_of(
    references: int = 100, argv: int = 1 << 20, attempts: int | None = None
) -> InspectionPolicy:
    """Return limits that bind only the chosen references, argv bytes or attempts."""
    return InspectionPolicy(
        max_references=references,
        max_argv_bytes=argv,
        max_response_bytes=1 << 20,
        max_total_launch_attempts=attempts,
    )


def argv_bytes(
    client: DockerClient, command: Sequence[str], arguments: Sequence[str]
) -> int:
    """Return the argv bytes of one launch of `command` followed by `arguments`."""
    prefix = [str(argument) for argument in client.client_config.docker_cmd]
    return argv_size([*prefix, *command, *arguments])


def inspected(log: Path, command: Sequence[str]) -> list[list[str]]:
    """Return the arguments after `command` of every launch that began with it."""
    width = len(command)
    return [call[width:] for call in calls(log) if call[:width] == list(command)]


def sentinels(log: Path) -> list[str]:
    """Return the `SENTINEL` value each launch inherited, in launch order."""
    return [json.loads(line)["env"][SENTINEL] for line in log.read_text().splitlines()]


def container_rules(
    ids: Sequence[str],
    chosen: Sequence[tuple[int, int]],
    reply: Reply | None = None,
) -> list[Rule]:
    """Return rules listing `ids` and answering the chosen container inspects.

    The span of every container is answered too, so an unplanned launch naming
    them all fails on its launch list instead of on a parse error.
    """
    return [
        listing(("container", "list"), ids),
        *window_rules(
            CONTAINER_INSPECT,
            ids,
            [(0, len(ids)), *chosen],
            reply or snapshots("container"),
        ),
    ]


def service_ids(count: int) -> list[str]:
    return [identity_of("service", index) for index in range(count)]


def truncated_ids(ids: list[str]) -> list[str]:
    return [identity[:12] for identity in ids]
