import sys
from collections.abc import Callable
from operator import attrgetter
from pathlib import Path
from unittest.mock import patch

import pytest

import pywhales
from pywhales import DockerClient
from pywhales.client_config import ClientConfig
from pywhales.exceptions import DockerException, DockerTimeout
from tests.pywhales.components.argv_fakes import Rule, calls, make_fake_cli
from tests.pywhales.components.line_breaks import NON_LF_BREAK_IDS, NON_LF_BREAKS

FLAG_LIKE = "--volumes"


CONTAINER_OPERAND_CALLS = {
    "attach": lambda c: c.container.attach(FLAG_LIKE),
    "commit_container": lambda c: c.container.commit(FLAG_LIKE),
    "commit_tag": lambda c: c.container.commit("web", FLAG_LIKE),
    "copy_source": lambda c: c.container.copy((FLAG_LIKE, "/etc"), "/dest"),
    "copy_destination": lambda c: c.container.copy("/src", (FLAG_LIKE, "/etc")),
    "create_image": lambda c: c.container.create(FLAG_LIKE, ["ls"]),
    "run_image": lambda c: c.container.run(FLAG_LIKE, ["ls"]),
    "run_image_never_pull": lambda c: c.container.run(FLAG_LIKE, pull="never"),
    "diff": lambda c: c.container.diff(FLAG_LIKE),
    "execute": lambda c: c.container.execute(FLAG_LIKE, ["ls"]),
    "export": lambda c: c.container.export(FLAG_LIKE, "/out.tar"),
    "inspect_scalar": lambda c: c.container.inspect(FLAG_LIKE),
    "inspect_sized": lambda c: c.container.inspect(FLAG_LIKE, size=True),
    "inspect_list": lambda c: c.container.inspect(["web", FLAG_LIKE]),
    "kill": lambda c: c.container.kill(FLAG_LIKE),
    "kill_list": lambda c: c.container.kill(["web", FLAG_LIKE]),
    "logs": lambda c: c.container.logs(FLAG_LIKE),
    "pause": lambda c: c.container.pause(["web", FLAG_LIKE]),
    "port_container": lambda c: c.container.port(FLAG_LIKE),
    "port_spec": lambda c: c.container.port("web", FLAG_LIKE),
    "rename_container": lambda c: c.container.rename(FLAG_LIKE, "new"),
    "rename_new_name": lambda c: c.container.rename("web", FLAG_LIKE),
    "restart_list": lambda c: c.container.restart(["web", FLAG_LIKE]),
    "remove": lambda c: c.container.remove(FLAG_LIKE),
    "remove_list": lambda c: c.container.remove(["web", FLAG_LIKE]),
    "start": lambda c: c.container.start(FLAG_LIKE),
    "start_list": lambda c: c.container.start(["web", FLAG_LIKE]),
    "stats": lambda c: c.container.stats(["web", FLAG_LIKE]),
    "stop": lambda c: c.container.stop(FLAG_LIKE),
    "stop_list": lambda c: c.container.stop(["web", FLAG_LIKE]),
    "top": lambda c: c.container.top(FLAG_LIKE),
    "unpause": lambda c: c.container.unpause(["web", FLAG_LIKE]),
    "update": lambda c: c.container.update(["web", FLAG_LIKE], cpus=1),
    "wait": lambda c: c.container.wait(FLAG_LIKE),
    "wait_list": lambda c: c.container.wait(["web", FLAG_LIKE]),
}


@pytest.mark.parametrize(
    "call", CONTAINER_OPERAND_CALLS.values(), ids=list(CONTAINER_OPERAND_CALLS)
)
def test_container_rejects_flag_like_operands_before_lookup(
    call: Callable[[DockerClient], object],
) -> None:
    client = DockerClient()
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        patch.object(
            ClientConfig,
            "get_client_call_with_path",
            side_effect=AssertionError("command lookup"),
        ),
        patch(
            "pywhales.components.container.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        patch(
            "pywhales.components.container.cli_wrapper.stream_stdout_and_stderr",
            side_effect=AssertionError("launch"),
        ),
        patch(
            "pywhales.components.image.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        pytest.raises(ValueError) as rejected,
    ):
        call(client)

    assert FLAG_LIKE not in str(rejected.value)
    assert FLAG_LIKE not in repr(rejected.value.args)


@pytest.mark.parametrize("char", NON_LF_BREAKS, ids=NON_LF_BREAK_IDS)
def test_diff_maps_one_path_per_lf_record(tmp_path: Path, char: str) -> None:
    spoofed = f"/tmp/a{char}C /etc/passwd"
    client, log = make_fake_cli(
        tmp_path,
        [Rule(match=("diff",), stdout=f"C /etc\r\nA {spoofed}\nD /old\n")],
    )
    handle = pywhales.Container(client.client_config, "ctr", is_immutable_id=True)

    expected = {"/etc": "C", spoofed: "A", "/old": "D"}
    assert client.container.diff("ctr") == expected
    assert handle.diff() == expected
    assert "/etc/passwd" not in expected
    assert calls(log) == [["diff", "ctr"], ["diff", "ctr"]]


SYSTEM_INFO = ["system", "info", "--format", "{{json .}}"]


IMAGE_INSPECT = ["image", "inspect", "app"]


IMAGE_PULL = ["image", "pull", "app"]


PREFLIGHT_RULES = [
    Rule(
        match=("system", "info"),
        stdout='{"OSType": "linux", "Runtimes": {"nvidia": {}}}',
    ),
    Rule(match=("image", "inspect"), stdout='[{"Id": "sha256:app"}]'),
]


IMAGE_SELECTION = {
    "missing": [IMAGE_INSPECT],
    "always": [IMAGE_PULL, IMAGE_INSPECT],
    "never": [],
}


CREATE_INVALID: dict[str, dict[str, object]] = {
    "port": {"publish": [(80, 80, "tcp", "extra")]},
    "signal": {"stop_signal": 999},
}


RUN_INVALID = {**CREATE_INVALID, "detach_with_stream": {"detach": True, "stream": True}}


INVALID_LAUNCHES = [
    pytest.param(entry, options, id=f"{entry}-{name}")
    for entry, invalid in (
        ("create", CREATE_INVALID),
        ("container.create", CREATE_INVALID),
        ("run", RUN_INVALID),
        ("container.run", RUN_INVALID),
    )
    for name, options in invalid.items()
]


@pytest.mark.parametrize("gpu", [False, True], ids=["plain", "require-gpu"])
@pytest.mark.parametrize("pull", ["missing", "always"])
@pytest.mark.parametrize(("entry", "options"), INVALID_LAUNCHES)
def test_invalid_options_launch_nothing(
    entry: str, options: dict[str, object], pull: str, gpu: bool, tmp_path: Path
) -> None:
    client, log = make_fake_cli(tmp_path, PREFLIGHT_RULES)
    gpu_options = {"gpus": "all", "require_gpu": True} if gpu else {}

    with pytest.raises(ValueError):
        attrgetter(entry)(client)("app", pull=pull, **gpu_options, **options)

    assert calls(log) == []


@pytest.mark.parametrize("pull", IMAGE_SELECTION)
@pytest.mark.parametrize(
    "entry", ["create", "container.create", "run", "container.run"]
)
def test_valid_launch_selects_the_image_after_the_gpu_probe(
    entry: str, pull: str, tmp_path: Path
) -> None:
    client, log = make_fake_cli(tmp_path, PREFLIGHT_RULES)

    attrgetter(entry)(client)(
        "app",
        pull=pull,
        gpus="all",
        require_gpu=True,
        publish=iter([(8080, 80)]),
        stop_signal=15,
    )

    final = [
        *(["create"] if entry.endswith("create") else ["container", "run"]),
        *["--gpus", "all", "-p", "8080:80"],
        *(["--pull", "never"] if pull == "never" else []),
        *["--stop-signal", "SIGTERM", "app"],
    ]
    assert calls(log) == [SYSTEM_INFO, *IMAGE_SELECTION[pull], final]


LOOKUP_DRIVER = """\
import json, sys, time
from pathlib import Path

log, outcome, pulled, *argv = sys.argv[1:]
with open(log, "a") as output:
    output.write(json.dumps({"argv": argv}) + "\\n")
if argv[:2] == ["image", "inspect"]:
    if outcome == "timeout":
        time.sleep(30)
    if outcome == "generic":
        sys.exit("Cannot connect to the Docker daemon. Is the docker daemon running?")
    if outcome == "miss" and not Path(pulled).exists():
        sys.exit("Error response from daemon: No such image: app")
    print('[{"Id": "sha256:app"}]')
elif argv[:2] == ["image", "pull"]:
    Path(pulled).write_text("pulled")
elif argv[:2] == ["container", "inspect"]:
    print('[{"Id": "container-id", "State": {"Running": false}, "HostConfig": {"AutoRemove": false}}]')
else:
    print("container-id")
"""


type Launch = Callable[[DockerClient, Path], object]


MISSING_POLICY_LAUNCHES: dict[str, tuple[Launch, list[str]]] = {
    "create": (lambda client, _: client.container.create("app"), ["create", "app"]),
    "run": (lambda client, _: client.container.run("app"), ["container", "run", "app"]),
    "copy_from": (
        lambda client, tmp_path: client.image.copy_from("app", "/src", tmp_path),
        ["create", "app"],
    ),
}


MISSING_POLICY_SELECTION = {
    "hit": [IMAGE_INSPECT],
    "miss": [IMAGE_INSPECT, IMAGE_PULL, IMAGE_INSPECT],
}


def lookup_cli(tmp_path: Path, outcome: str) -> tuple[DockerClient, Path]:
    script = tmp_path / "lookup_cli.py"
    script.write_text(LOOKUP_DRIVER)
    log = tmp_path / "calls.jsonl"
    client = DockerClient(
        client_call=[
            sys.executable,
            str(script),
            str(log),
            outcome,
            str(tmp_path / "pulled"),
        ],
        default_timeout=1.0 if outcome == "timeout" else None,
    )
    return client, log


@pytest.mark.parametrize("outcome", ["hit", "miss"])
@pytest.mark.parametrize("entry", MISSING_POLICY_LAUNCHES)
def test_missing_policy_pulls_once_only_after_a_confirmed_miss(
    entry: str, outcome: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, log = lookup_cli(tmp_path, outcome)
    launch, container_command = MISSING_POLICY_LAUNCHES[entry]
    # Keep the cleanup snapshot fresh between the host_config and state reads.
    monkeypatch.setattr("pywhales.client_config.CACHE_VALIDITY_PERIOD", 60.0)

    launch(client, tmp_path)

    expected = [*MISSING_POLICY_SELECTION[outcome], container_command]
    if entry == "copy_from":
        expected.extend(
            [
                ["container", "cp", "container-id:/src", str(tmp_path)],
                ["container", "inspect", "container-id"],
                ["container", "rm", "--volumes", "container-id"],
            ]
        )
    assert calls(log) == expected


@pytest.mark.parametrize(
    ("outcome", "failure"), [("timeout", DockerTimeout), ("generic", DockerException)]
)
@pytest.mark.parametrize("entry", MISSING_POLICY_LAUNCHES)
def test_unconfirmed_inspection_failure_stops_before_pull_and_container_commands(
    entry: str, outcome: str, failure: type[DockerException], tmp_path: Path
) -> None:
    client, log = lookup_cli(tmp_path, outcome)
    launch, _ = MISSING_POLICY_LAUNCHES[entry]

    with pytest.raises(failure) as raised:
        launch(client, tmp_path)

    assert type(raised.value) is failure
    assert calls(log) == [IMAGE_INSPECT]
