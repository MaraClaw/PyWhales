import json
import sys
import time
from collections.abc import Callable, Generator, Iterable
from functools import partial
from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest

from pywhales import DockerClient, Service
from pywhales.client_config import ClientConfig
from pywhales.components.stack.cli_wrapper import Stack
from pywhales.components.system.models import SystemInfo
from pywhales.exceptions import DockerException, NotASwarmManager
from pywhales.utils import PROJECT_ROOT
from tests import conftest
from tests.conftest import FakeClock, wait_until
from tests.pywhales.components.hydration_fakes import (
    INSPECT_FAILURES,
    FakeCli,
    fake_daemon,
    identity_of,
)

pytest_plugins = ["pytester"]


def _remove_stack(docker_client: DockerClient, stack: Stack, limit: float = 60) -> None:
    """Remove a deployed stack and wait for its containers and networks to go.

    `stack remove` returns first, and a force-leave with attached task
    containers leaves a stale network that the next deploy reuses instead of
    creating.

    Args:
        docker_client: Client targeting the daemon that runs the stack.
        stack: Handle returned by the successful deploy.
        limit: Seconds allowed for the removal and the whole wait.

    Raises:
        AssertionError: Something remained, or a Docker call didn't finish in time.
    """
    namespace = ("label", f"com.docker.stack.namespace={stack.name}")

    def leftovers() -> str | None:
        containers = docker_client.container.list(
            all=True, filters=[namespace], hydrate=True
        )
        networks = docker_client.network.list(filters=[namespace], hydrate=True)
        if not containers and not networks:
            return None
        return (
            f"containers {[container.name for container in containers]}, "
            f"networks {[network.name for network in networks]}"
        )

    wait_until(
        leftovers,
        action=stack.remove,
        deadline=time.monotonic() + limit,
        failure=f"stack {stack.name} not removed after {limit:g} seconds",
    )


@pytest.fixture
def stack(
    docker_client: DockerClient, swarm_mode: None, tmp_path: Path
) -> Generator[Stack]:
    """Deploy the fixed some_stack project inside the fixture-owned Swarm.

    Requires a disposable daemon and its Swarm setup. Use small multi-platform
    services and let the scale CLI wait for convergence before listing tasks.

    Yields:
        The converged stack handle, removed during teardown even on failure.
    """
    yield from _some_stack(docker_client, tmp_path)


def _some_stack(docker_client: DockerClient, tmp_path: Path) -> Generator[Stack]:
    """Yield a converged some_stack and remove it; a failed deploy cleans nothing."""
    compose_file = tmp_path / "stack.yml"
    compose_file.write_text(
        "services:\n"
        + "".join(
            f"  {name}:\n    image: busybox:1.37.0\n    command: [sleep, '3600']\n"
            "    init: true\n"
            for name in ("app", "db", "influxdb", "agent")
        )
    )
    docker_client.image.pull("busybox:1.37.0")
    some_stack = docker_client.stack.deploy(
        "some_stack", [compose_file], resolve_image="never"
    )
    try:
        docker_client.service.scale(
            dict.fromkeys(some_stack.services(), 1), detach=False, timeout=60
        )
        yield some_stack
    finally:
        _remove_stack(docker_client, some_stack)


@pytest.mark.usefixtures("stack")
def test_services_inspect(docker_client: DockerClient) -> None:
    all_services = docker_client.service.list()
    assert len(all_services) == 4
    assert set(all_services) == set(docker_client.stack.services("some_stack"))
    assert "name='some_stack'" in repr(docker_client.stack.list())


@pytest.mark.parametrize(
    "make_empty",
    [
        pytest.param(list, id="list"),
        pytest.param(tuple, id="tuple"),
        pytest.param(lambda: (item for item in ()), id="generator"),
    ],
)
def test_remove_empty_stack_list(make_empty: Callable[[], Iterable[str]]) -> None:
    client = DockerClient(client_call=["not-installed"])
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        patch("subprocess.run", side_effect=AssertionError("subprocess")),
    ):
        client.stack.remove(make_empty())


def test_stack_ps_and_services(docker_client: DockerClient, stack: Stack) -> None:
    all_services = docker_client.service.list()

    assert set(all_services) == set(stack.services())

    stack_tasks = set(docker_client.stack.ps("some_stack"))
    assert stack_tasks == set(stack.ps())

    services_to_inspect: list[str | Service] = [*all_services]
    services_tasks = set(docker_client.service.ps(services_to_inspect))
    assert stack_tasks == services_tasks
    assert len(stack_tasks) > 0
    for task in stack_tasks:
        assert task.desired_state == "running"
        assert task.status is not None
        assert task.status.state == "running"


@pytest.mark.usefixtures("swarm_mode")
def test_stack_variables(
    docker_client: DockerClient, request: pytest.FixtureRequest
) -> None:
    other_stack = docker_client.stack.deploy(
        "other_stack",
        [PROJECT_ROOT / "tests/pywhales/components/test-stack-file.yml"],
        variables={"SOME_VARIABLE": "hello-world"},
    )
    request.addfinalizer(partial(_remove_stack, docker_client, other_stack))

    agent_service = docker_client.service.inspect("other_stack_agent")
    expected = "SOME_OTHER_VARIABLE=hello-world"
    assert agent_service.spec is not None
    assert agent_service.spec.task_template is not None
    assert agent_service.spec.task_template.container_spec is not None
    assert agent_service.spec.task_template.container_spec.env is not None
    assert expected in agent_service.spec.task_template.container_spec.env


@pytest.mark.usefixtures("swarm_mode")
def test_stack_env_files(
    docker_client: DockerClient, tmp_path: Path, request: pytest.FixtureRequest
) -> None:
    env_file = tmp_path / "some.env"
    env_file.write_text('SOME_VARIABLE="--tls=true" # some var \n # some comment')
    third_stack = docker_client.stack.deploy(
        "third_stack",
        [PROJECT_ROOT / "tests/pywhales/components/test-stack-file.yml"],
        env_files=[env_file],
    )
    request.addfinalizer(partial(_remove_stack, docker_client, third_stack))

    agent_service = docker_client.service.inspect("third_stack_agent")
    expected = 'SOME_OTHER_VARIABLE="--tls=true"'
    assert agent_service.spec is not None
    assert agent_service.spec.task_template is not None
    assert agent_service.spec.task_template.container_spec is not None
    assert agent_service.spec.task_template.container_spec.env is not None
    assert expected in agent_service.spec.task_template.container_spec.env

    assert docker_client.stack.list() == [third_stack]


@pytest.mark.parametrize("raw_diagnostics", [False, True])
@pytest.mark.parametrize("name", ["ld_preload", "DYLD_LIBRARY_PATH"])
@pytest.mark.parametrize("from_file", [False, True], ids=["mapping", "file"])
def test_stack_rejects_loader_overlay_before_lookup(
    tmp_path: Path, raw_diagnostics: bool, name: str, from_file: bool
) -> None:
    value = "stack-interpolation-secret"
    env_file = tmp_path / "stack.env"
    if from_file:
        env_file.write_text(f"# deployment variables\n{name}={value}\n")
    client = DockerClient(raw_diagnostics=raw_diagnostics)
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        patch.object(
            ClientConfig,
            "get_client_call_with_path",
            side_effect=AssertionError("command lookup"),
        ),
        patch(
            "pywhales.components.stack.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        pytest.raises(ValueError) as rejected,
    ):
        client.stack.deploy(
            "web",
            env_files=[env_file] if from_file else [],
            variables={} if from_file else {name: value},
        )

    for private in (name, name.upper(), value):
        assert private not in str(rejected.value)
        assert private not in repr(rejected.value.args)
    assert rejected.value.__cause__ is None
    assert rejected.value.__context__ is None


def test_deploy_not_swarm_manager(docker_client: DockerClient) -> None:
    with pytest.raises(NotASwarmManager) as e:
        docker_client.stack.deploy(
            "some_stack",
            [PROJECT_ROOT / "tests/pywhales/components/test-stack-file.yml"],
        )

    assert e.value.stderr is not None
    assert "not a swarm manager" in e.value.stderr.lower()


def test_ps_not_swarm_manager(docker_client: DockerClient) -> None:
    with pytest.raises(NotASwarmManager) as e:
        docker_client.stack.ps("dodo")

    assert e.value.stderr is not None
    assert "not a swarm manager" in e.value.stderr.lower()


def test_list_not_swarm_manager(docker_client: DockerClient) -> None:
    with pytest.raises(NotASwarmManager) as e:
        docker_client.stack.list()

    assert e.value.stderr is not None
    assert "not a swarm manager" in e.value.stderr.lower()


def test_remove_not_swarm_manager(docker_client: DockerClient) -> None:
    with pytest.raises(NotASwarmManager) as e:
        docker_client.stack.remove("dodo")

    assert e.value.stderr is not None
    assert "not a swarm manager" in e.value.stderr.lower()


def test_services_not_swarm_manager(docker_client: DockerClient) -> None:
    with pytest.raises(NotASwarmManager) as e:
        docker_client.stack.services("dodo")

    assert e.value.stderr is not None
    assert "not a swarm manager" in e.value.stderr.lower()


SINGLE_SELECTIONS = [
    pytest.param(lambda: "alpha", id="str"),
    pytest.param(lambda: ["alpha"], id="list"),
    pytest.param(lambda: (item for item in ["alpha"]), id="generator"),
]


@pytest.mark.parametrize("make_selection", SINGLE_SELECTIONS)
def test_stack_remove_single_selection_builds_argv_once(
    make_selection: Callable[[], str | Iterable[str]],
) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    with patch(
        "subprocess.run", return_value=CompletedProcess([], 0, b"", b"")
    ) as command:
        client.stack.remove(make_selection())
    command.assert_called_once()
    assert command.call_args.args[0] == ["docker-test", "stack", "remove", "alpha"]


def test_default_stack_services_resolves_ids_in_batches_and_stays_lazy() -> None:
    ids = [identity_of("service", index) for index in range(101)]
    cli = FakeCli("service", ids)
    with fake_daemon(cli) as client:
        services = client.stack.services("alpha")
        assert [service.id for service in services] == ids
        assert cli.inspects() == []
        spec = services[0].spec
        assert spec is not None and spec.name == "ser-0000"

    truncated = [identity[:12] for identity in ids]
    assert cli.lists() == [["docker-test", "stack", "services", "--quiet", "alpha"]]
    assert cli.resolves() == [truncated[:100], truncated[100:]]
    assert cli.inspects() == [[ids[0]]]
    assert len(cli.launches) == 4


@pytest.mark.parametrize("stage", ["resolution", "inspection"])
def test_stack_services_skips_vanished_services_in_the_affected_chunk(
    stage: str,
) -> None:
    ids = [identity_of("service", index) for index in range(6)]
    cli = FakeCli("service", ids)
    cli.reorder = True
    if stage == "resolution":
        cli.vanish_on_list = {ids[4]}
    else:
        cli.vanish_on_resolve = {ids[4]}

    with fake_daemon(cli, chunk_size=3) as client:
        stack = Stack(client.client_config, "alpha")
        services = stack.services(filters={"mode": "global"}, hydrate=True)
        assert [service.id for service in services] == [*ids[:4], ids[5]]
        assert [
            service.spec.name for service in services if service.spec is not None
        ] == ["ser-0000", "ser-0001", "ser-0002", "ser-0003", "ser-0005"]

    truncated = [identity[:12] for identity in ids]
    if stage == "resolution":
        assert cli.resolves() == [
            truncated[:3],
            truncated[3:],
            truncated[3:4],
            truncated[4:],
            truncated[4:5],
            truncated[5:],
        ]
        assert cli.inspects() == [ids[:3], [ids[3], ids[5]]]
    else:
        assert cli.resolves() == [truncated[:3], truncated[3:]]
        assert cli.inspects() == [
            ids[:3],
            ids[3:],
            ids[3:4],
            ids[4:],
            ids[4:5],
            ids[5:],
        ]
    assert cli.lists() == [
        [
            "docker-test",
            "stack",
            "services",
            "--quiet",
            "--filter",
            "mode=global",
            "alpha",
        ]
    ]
    assert len(cli.launches) == 9


@pytest.mark.parametrize("formatted", [True, False], ids=["resolution", "inspection"])
@pytest.mark.parametrize("failure", list(INSPECT_FAILURES))
def test_stack_services_propagates_other_failures(
    failure: str, formatted: bool
) -> None:
    ids = [identity_of("service", index) for index in range(3)]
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
        client.stack.services("alpha", hydrate=not formatted)

    assert type(caught.value) is expected
    assert cli.resolves() == [[identity[:12] for identity in ids]]
    assert cli.inspects() == ([] if formatted else [ids])


type _Call = Callable[[DockerClient], object]

_REJECTED: list[tuple[str, _Call]] = [
    ("deploy", lambda c: c.stack.deploy("--bad")),
    ("ps", lambda c: c.stack.ps("--bad")),
    ("remove", lambda c: c.stack.remove("--bad")),
    ("remove-list", lambda c: c.stack.remove(["web", "--bad"])),
    ("services", lambda c: c.stack.services("--bad")),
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
            "pywhales.components.stack.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        pytest.raises(ValueError) as rejected,
    ):
        call(client)

    assert "--bad" not in str(rejected.value)
    assert "--bad" not in repr(rejected.value.args)


def test_stack_deploy_rejects_operand_before_reading_env_files(tmp_path: Path) -> None:
    client = DockerClient()
    with (
        patch.object(
            ClientConfig,
            "get_client_call_with_path",
            side_effect=AssertionError("command lookup"),
        ),
        pytest.raises(ValueError) as rejected,
    ):
        client.stack.deploy("--bad", env_files=[tmp_path / "missing.env"])

    assert "--bad" not in str(rejected.value)
    assert "--bad" not in repr(rejected.value.args)


# Runs one real deployment test under pytest against a recording client, with
# the real swarm_mode fixture, and writes what the client was asked to do.
_DEPLOYMENT_SESSION = """
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from pywhales.components.system.models import SystemInfo
from pywhales.exceptions import DockerException
from tests.pywhales.components.test_stack import __TEST__

SCENARIO = "__SCENARIO__"


@pytest.fixture
def docker_client():
    client = MagicMock()
    deployed = client.stack.deploy.return_value
    deployed.name = "__NAME__"
    environment = [
        "SOME_OTHER_VARIABLE=hello-world",
        'SOME_OTHER_VARIABLE="--tls=true"',
    ]
    client.service.inspect.return_value.spec.task_template.container_spec.env = (
        [] if SCENARIO == "assertion" else environment
    )
    if SCENARIO == "inspect":
        client.service.inspect.side_effect = DockerException(["docker"], 1)
    if SCENARIO == "deploy":
        client.stack.deploy.side_effect = DockerException(["docker"], 1)
    client.stack.list.return_value = [deployed]
    client.container.list.return_value = []
    client.network.list.return_value = []
    client.system.info.return_value = SystemInfo.model_validate(
        {"Swarm": {"LocalNodeState": "inactive"}}
    )
    yield client
    calls = [name for name, *_ in client.mock_calls]
    queries = client.container.list.call_args_list
    listed = [query.kwargs["filters"][0][1] for query in queries]
    Path("session.json").write_text(json.dumps({"calls": calls, "listed": listed}))
"""


@pytest.mark.parametrize("scenario", ["success", "assertion", "inspect", "deploy"])
@pytest.mark.parametrize(
    ("deployment", "name"),
    [("test_stack_variables", "other_stack"), ("test_stack_env_files", "third_stack")],
)
def test_deployment_tests_remove_their_stack_before_leaving_the_swarm(
    pytester: pytest.Pytester, deployment: str, name: str, scenario: str
) -> None:
    source = _DEPLOYMENT_SESSION.replace("__TEST__", deployment)
    pytester.makepyfile(
        source.replace("__SCENARIO__", scenario).replace("__NAME__", name)
    )

    result = pytester.runpytest_inprocess("-p", "tests.conftest", "-p", "no:asyncio")

    result.assert_outcomes(
        passed=int(scenario == "success"), failed=int(scenario != "success")
    )
    session = json.loads((pytester.path / "session.json").read_text())
    teardown = ["swarm.leave", "system.info"]
    removal = ["stack.deploy().remove", "container.list", "network.list"]
    listed = [f"com.docker.stack.namespace={name}"]
    if scenario == "deploy":
        removal, listed = [], []
    assert session["calls"][-len(removal + teardown) :] == removal + teardown
    assert session["calls"].count("stack.deploy().remove") == len(listed)
    assert session["listed"] == listed


def _named(*names: str) -> list[SimpleNamespace]:
    return [SimpleNamespace(name=name) for name in names]


def _stack_named(name: str) -> MagicMock:
    stack = MagicMock()
    stack.name = name
    return stack


def _empty_namespace_client() -> MagicMock:
    client = MagicMock()
    client.container.list.return_value = []
    client.network.list.return_value = []
    return client


@pytest.mark.parametrize("failing", [None, "deploy", "scale"])
def test_some_stack_is_removed_only_once_it_was_deployed(
    tmp_path: Path, failing: str | None
) -> None:
    client = _empty_namespace_client()
    deployed = client.stack.deploy.return_value
    deployed.name = "some_stack"
    if failing == "deploy":
        client.stack.deploy.side_effect = DockerException(["docker"], 1)
    if failing == "scale":
        client.service.scale.side_effect = DockerException(["docker"], 1)
    fixture = _some_stack(client, tmp_path)

    if failing is None:
        assert next(fixture) is deployed
        deployed.remove.assert_not_called()
        assert next(fixture, None) is None
    else:
        with pytest.raises(DockerException):
            next(fixture)

    assert deployed.remove.call_args_list == ([] if failing == "deploy" else [call()])
    queries = client.container.list.call_args_list
    assert [query.kwargs["filters"] for query in queries] == (
        []
        if failing == "deploy"
        else [[("label", "com.docker.stack.namespace=some_stack")]]
    )


@pytest.mark.parametrize(
    ("containers", "networks"),
    [
        pytest.param([[]], [[]], id="immediate"),
        pytest.param(
            [["a.1"], [], []], [["a_default"], ["a_default"], []], id="delayed"
        ),
    ],
)
def test_stack_teardown_finishes_as_soon_as_the_namespace_is_empty(
    fake_clock: FakeClock, containers: list[list[str]], networks: list[list[str]]
) -> None:
    client = MagicMock()
    client.container.list.side_effect = [_named(*names) for names in containers]
    client.network.list.side_effect = [_named(*names) for names in networks]
    stack = _stack_named("a")

    _remove_stack(client, stack)

    stack.remove.assert_called_once_with()
    namespace = ("label", "com.docker.stack.namespace=a")
    listing = call(all=True, filters=[namespace], hydrate=True)
    assert client.container.list.call_args_list == [listing] * len(containers)
    listing = call(filters=[namespace], hydrate=True)
    assert client.network.list.call_args_list == [listing] * len(networks)
    assert fake_clock.pauses == [0.25] * (len(containers) - 1)


def test_stack_teardown_expiry_names_what_remains(fake_clock: FakeClock) -> None:
    client = MagicMock()
    client.container.list.return_value = _named("a_web.1")
    client.network.list.return_value = _named("a_default")
    started = fake_clock.now

    with pytest.raises(AssertionError) as expired:
        _remove_stack(client, _stack_named("a"), limit=1)

    assert str(expired.value) == (
        "stack a not removed after 1 seconds: "
        "containers ['a_web.1'], networks ['a_default']"
    )
    assert fake_clock.now - started == 1


def _hanging_cli(hung: list[str], finished: Path) -> DockerClient:
    """Return a client whose CLI sleeps on one command and succeeds on the others.

    The sleeping child touches `finished` if nothing kills it first.
    """
    code = (
        "import pathlib, sys, time\n"
        f"if sys.argv[1:3] == {hung!r}:\n"
        "    time.sleep(60)\n"
        f"    pathlib.Path({str(finished)!r}).touch()\n"
        "elif sys.argv[1:3] == ['system', 'info']:\n"
        """    print('{"Swarm": {"LocalNodeState": "inactive"}}')\n"""
    )
    return DockerClient(client_call=[sys.executable, "-c", code])


@pytest.mark.parametrize("hung", [["stack", "remove"], ["container", "list"]])
def test_stack_teardown_deadline_cuts_off_a_hung_docker_call(
    tmp_path: Path, hung: list[str]
) -> None:
    finished = tmp_path / "finished"
    client = _hanging_cli(hung, finished)

    with pytest.raises(AssertionError, match="cut off by the deadline"):
        _remove_stack(client, Stack(client.client_config, "a"), limit=1)

    assert not finished.exists()


def _membership(state: str | None) -> SystemInfo:
    swarm = {} if state is None else {"Swarm": {"LocalNodeState": state}}
    return SystemInfo.model_validate(swarm)


def test_consecutive_swarm_fixtures_each_confirm_inactive_membership(
    fake_clock: FakeClock,
) -> None:
    client = MagicMock()
    client.system.info.side_effect = [
        DockerException(["docker"], 1),
        _membership("pending"),
        _membership("inactive"),
        _membership("inactive"),
    ]

    for _ in range(2):
        fixture = conftest._swarm_mode(client)
        next(fixture)
        assert next(fixture, None) is None

    assert [name for name, *_ in client.mock_calls] == [
        "swarm.init",
        "swarm.leave",
        "system.info",
        "system.info",
        "system.info",
        "swarm.init",
        "swarm.leave",
        "system.info",
    ]
    assert client.swarm.leave.call_args_list == [call(force=True)] * 2
    assert fake_clock.pauses == [0.25, 0.25]


@pytest.mark.parametrize(
    ("status", "report"),
    [
        (DockerException(["docker"], 1), "state unknown, system info failed"),
        (_membership(""), "state unknown"),
        (_membership(None), "state unknown"),
        (_membership("active"), "local node state 'active'"),
    ],
    ids=["unreachable", "no-state", "no-swarm", "active"],
)
def test_swarm_teardown_expiry_does_not_take_that_for_inactive(
    fake_clock: FakeClock, status: DockerException | SystemInfo, report: str
) -> None:
    client = MagicMock()
    if isinstance(status, DockerException):
        client.system.info.side_effect = status
    else:
        client.system.info.return_value = status
    fixture = conftest._swarm_mode(client, limit=1)
    next(fixture)

    with pytest.raises(AssertionError) as expired:
        next(fixture)

    assert str(expired.value).startswith(
        f"Swarm membership not confirmed inactive after 1 seconds: {report}"
    )
    assert sum(fake_clock.pauses) == 1


def test_failed_swarm_init_leaves_nothing() -> None:
    client = MagicMock()
    client.swarm.init.side_effect = DockerException(["docker"], 1)

    with pytest.raises(DockerException):
        next(conftest._swarm_mode(client))

    client.swarm.leave.assert_not_called()
    client.system.info.assert_not_called()


_FAILING_BODY_SESSION = """
from unittest.mock import MagicMock

import pytest

from pywhales.components.system.models import SystemInfo


@pytest.fixture
def docker_client(fake_clock):
    client = MagicMock()
    client.system.info.return_value = SystemInfo.model_validate(
        {"Swarm": {"LocalNodeState": "__STATE__"}}
    )
    yield client
    client.swarm.leave.assert_called_once_with(force=True)


@pytest.mark.usefixtures("swarm_mode")
def test_body():
    raise AssertionError("body failed")
"""


@pytest.mark.parametrize("state", ["inactive", "active"])
def test_swarm_teardown_keeps_a_test_body_error_primary(
    pytester: pytest.Pytester, state: str
) -> None:
    pytester.makepyfile(_FAILING_BODY_SESSION.replace("__STATE__", state))

    result = pytester.runpytest_inprocess("-p", "tests.conftest", "-p", "no:asyncio")

    result.assert_outcomes(failed=1, errors=int(state == "active"))
    result.stdout.fnmatch_lines(["E *AssertionError: body failed"])
    if state == "active":
        result.stdout.fnmatch_lines(
            ["E *not confirmed inactive after 60 seconds: local node state 'active'"]
        )


@pytest.mark.parametrize("hung", [["swarm", "leave"], ["system", "info"]])
def test_swarm_teardown_deadline_cuts_off_a_hung_docker_call(
    tmp_path: Path, hung: list[str]
) -> None:
    finished = tmp_path / "finished"
    fixture = conftest._swarm_mode(_hanging_cli(hung, finished), limit=1)
    next(fixture)

    with pytest.raises(
        AssertionError, match="state unknown; the last call was cut off"
    ):
        next(fixture)

    assert not finished.exists()
