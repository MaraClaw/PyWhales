import json
import re
import select
import shutil
import socket
import socketserver
import struct
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Generator
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from typing import override
from unittest.mock import MagicMock, Mock, call, patch
from uuid import uuid4

import pytest

from pywhales import DockerClient, Image
from pywhales.client_config import ClientConfig
from pywhales.components.container.models import PortBinding
from pywhales.components.top import ContainerTopResult
from pywhales.docker_client import Version
from pywhales.exceptions import DockerException
from tests import conftest
from tests.conftest import FakeClock

pytest_plugins = ["pytester"]

# A nested session with two consumers of the runtime fixture and one other test.
RUNTIME_CONSUMERS = """
clients = []


def test_first_consumer(docker_client):
    assert docker_client.client_config.client_call == ["chosen-docker"]
    clients.append(docker_client)


def test_second_consumer(docker_client):
    assert clients == [docker_client]


def test_without_a_runtime():
    pass
"""


@pytest.mark.parametrize("budget", [True, False, 0, -1, 1.5, "8", b"8"])
def test_general_stream_budget_rejects_invalid_client_option_before_lookup(
    budget: int | None,
) -> None:
    with patch("shutil.which") as lookup, pytest.raises(ValueError):
        DockerClient(stream_buffer_bytes=budget)

    lookup.assert_not_called()


def test_execution_policy_uses_supplied_config_without_constructor_overrides() -> None:
    config = ClientConfig(stream_buffer_bytes=17, raw_diagnostics=True)

    client = DockerClient(
        client_config=config, stream_buffer_bytes=0, raw_diagnostics=False
    )

    assert client.client_config is config
    assert client.client_config.stream_buffer_bytes == 17
    assert client.client_config.raw_diagnostics is True


def test_client_forwards_drain_and_stderr_retention_options() -> None:
    client = DockerClient(
        post_exit_drain_idle_timeout=1.25, stream_stderr_retention_bytes=128
    )
    config = client.client_config
    assert config.post_exit_drain_idle_timeout == 1.25
    assert config.stream_stderr_retention_bytes == 128

    supplied = DockerClient(
        client_config=config,
        post_exit_drain_idle_timeout=0,
        stream_stderr_retention_bytes=0,
    )
    assert supplied.client_config is config


def test_execution_policy_is_isolated_when_clients_are_constructed() -> None:
    safe = DockerClient(stream_buffer_bytes=31)
    raw = DockerClient(stream_buffer_bytes=17, raw_diagnostics=True)
    default = DockerClient()

    safe.client_config.stream_buffer_bytes = 23

    assert raw.client_config.stream_buffer_bytes == 17
    assert raw.client_config.raw_diagnostics is True
    assert safe.client_config.raw_diagnostics is False
    assert default.client_config.stream_buffer_bytes is None
    assert default.client_config.raw_diagnostics is False


@pytest.mark.parametrize("budget", [True, False, 0, -1, 1.5, "8", b"8"])
def test_image_stream_budget_rejects_invalid_client_option_before_lookup(
    budget: int | None,
) -> None:
    with patch("shutil.which") as lookup, pytest.raises(ValueError):
        DockerClient(image_stream_buffer_bytes=budget)

    lookup.assert_not_called()


@pytest.mark.parametrize("budget", [None, 17])
@pytest.mark.parametrize("ignored_budget", [0, 31])
def test_image_stream_budget_keeps_supplied_config_precedence(
    budget: int | None, ignored_budget: int
) -> None:
    config = ClientConfig(image_stream_buffer_bytes=budget, host="selected")

    client = DockerClient(
        client_config=config, image_stream_buffer_bytes=ignored_budget, host="ignored"
    )

    assert client.client_config is config
    assert client.client_config.image_stream_buffer_bytes == budget
    assert client.client_config.host == "selected"


def test_image_stream_budget_keeps_clients_and_mutable_options_isolated() -> None:
    files = [Path("compose.yml")]
    call = [sys.executable, "engine"]
    first = DockerClient(
        image_stream_buffer_bytes=17, compose_files=files, client_call=call
    )
    second = DockerClient(
        image_stream_buffer_bytes=31, compose_files=files, client_call=call
    )
    default = DockerClient()

    first.client_config.compose_files.append(Path("extra.yml"))
    first.client_config.client_call.append("--debug")
    first.client_config.image_stream_buffer_bytes = 23

    assert second.client_config.image_stream_buffer_bytes == 31
    assert default.client_config.image_stream_buffer_bytes is None
    assert second.client_config.compose_files == files == [Path("compose.yml")]
    assert second.client_config.client_call == call == [sys.executable, "engine"]
    assert default.client_config.compose_files == []
    assert default.client_config.client_call == ["docker"]


@patch(
    "pywhales.components.container.cli_wrapper.run", return_value="PID CMD\n1 sleep 60"
)
def test_top_dispatches_process_listing_when_root_alias_is_used(run_mock: Mock) -> None:
    client = DockerClient(client_call=[sys.executable, "engine"], context="remote")

    result = client.top("workload")

    assert isinstance(result, ContainerTopResult)
    assert result.rows == (("1", "sleep 60"),)
    run_mock.assert_called_once_with(
        [
            sys.executable,
            "engine",
            "--context",
            "remote",
            "container",
            "top",
            "workload",
        ]
    )


@patch("pywhales.components.container.cli_wrapper.run", return_value="")
def test_stop_dispatch_is_unchanged_when_root_and_component_are_used(
    run_mock: Mock,
) -> None:
    client = DockerClient(client_call=[sys.executable, "engine"])

    client.stop("first", time=0)
    client.container.stop("second", time=1)

    assert run_mock.call_args_list == [
        call([sys.executable, "engine", "container", "stop", "--timeout", 0, "first"]),
        call([sys.executable, "engine", "container", "stop", "--timeout", 1, "second"]),
    ]


@pytest.mark.parametrize("component_stop", [False, True])
def test_top_leaves_running_then_stop_stops_when_inspecting_live_container(
    docker_client: DockerClient, component_stop: bool
) -> None:
    container = docker_client.run(
        "python:3.14.10-slim-trixie", ["sleep", "300"], detach=True
    )
    try:
        result = docker_client.top(container)

        assert result.rows
        assert any("sleep 300" in row[-1] for row in result.rows)
        container.reload()
        assert container.state is not None
        assert container.state.running is True
        stop = docker_client.container.stop if component_stop else docker_client.stop
        stop(container, time=0)
        container.reload()
        assert container.state is not None
        assert container.state.running is False
    finally:
        docker_client.remove(container, force=True)


def test_version(ctr_client: DockerClient) -> None:
    version_info = ctr_client.version()
    assert version_info.client is not None
    assert version_info.client.version is not None
    assert re.match(r"\d+\.\d+", version_info.client.version)
    assert version_info.server is not None
    assert version_info.server.version is not None
    assert re.match(r"\d+\.\d+", version_info.server.version)


def test_version_parses_client_and_server_with_compatible_aliases() -> None:
    client = DockerClient(client_call=[sys.executable, "engine"])
    output = (
        '{"Client":{"Version":"29.9.3","ApiVersion":"1.54","BuiltTime":"client-time"},'
        '"Server":{"Version":"29.9.2","APIVersion":"1.53","BuildTime":"server-time"}}'
    )
    with patch("pywhales.docker_client.run", return_value=output):
        result = client.version()

    assert isinstance(result, Version)
    assert result.client is not None
    assert result.server is not None
    assert (
        result.client.version,
        result.client.api_version,
        result.client.build_time,
    ) == ("29.9.3", "1.54", "client-time")
    assert (
        result.server.version,
        result.server.api_version,
        result.server.build_time,
    ) == ("29.9.2", "1.53", "server-time")


def _isolated_auth_client(
    docker_client: DockerClient, config_dir: Path, registry: str
) -> DockerClient:
    """Create separate auth storage while retaining the selected Docker context.

    Inspect the source context, link its disk-backed metadata when present, and
    write a fresh config.json without copied credentials. In-memory contexts
    need no metadata symlink; the remaining client configuration is retained.

    Args:
        docker_client: Source client used for context inspection and options.
        config_dir: Existing writable directory for new local auth configuration.
        registry: Registry key initialized with empty authentication settings.

    Returns:
        A client using config_dir; the caller owns that directory's cleanup.
    """
    current_context = docker_client.context.inspect()
    storage = current_context.storage
    assert storage is not None
    assert storage.metadata_path is not None
    if storage.metadata_path != "<IN MEMORY>":
        (config_dir / "contexts").symlink_to(
            Path(storage.metadata_path).parent.parent, target_is_directory=True
        )
    (config_dir / "config.json").write_text(
        json.dumps({"currentContext": current_context.name, "auths": {registry: {}}})
    )
    return DockerClient(
        client_config=replace(docker_client.client_config, config=config_dir)
    )


@patch("pywhales.components.context.cli_wrapper.run")
def test_auth_config_preserves_selected_context_without_credentials(
    run_mock: Mock, tmp_path: Path
) -> None:
    source = tmp_path / "source"
    metadata_path = source / "contexts" / "meta" / "context-id"
    metadata_path.mkdir(parents=True)
    source_config = json.dumps(
        {"currentContext": "remote", "auths": {"private.invalid": {"auth": "secret"}}}
    )
    (source / "config.json").write_text(source_config)
    run_mock.return_value = json.dumps(
        [{"Name": "remote", "Storage": {"MetadataPath": str(metadata_path)}}]
    )
    client = DockerClient(config=source, client_call=[sys.executable, "engine"])
    auth_dir = tmp_path / "auth"
    auth_dir.mkdir()

    auth_client = _isolated_auth_client(client, auth_dir, "registry.invalid")

    assert json.loads((auth_dir / "config.json").read_text()) == {
        "currentContext": "remote",
        "auths": {"registry.invalid": {}},
    }
    assert (auth_dir / "contexts").resolve() == source / "contexts"
    assert auth_client.client_config.config == auth_dir
    assert client.client_config.config == source
    assert (source / "config.json").read_text() == source_config


@patch("pywhales.components.context.cli_wrapper.run")
def test_auth_config_preserves_explicit_endpoint_options_when_context_is_in_memory(
    run_mock: Mock, tmp_path: Path
) -> None:
    run_mock.return_value = json.dumps(
        [{"Name": "default", "Storage": {"MetadataPath": "<IN MEMORY>"}}]
    )
    client = DockerClient(
        config=tmp_path / "source",
        client_call=[sys.executable, "engine"],
        host="tcp://remote.invalid:2376",
        tls=True,
        tlsverify=True,
        tlscacert=tmp_path / "ca.pem",
        tlscert=tmp_path / "cert.pem",
        tlskey=tmp_path / "key.pem",
    )
    auth_dir = tmp_path / "auth"
    auth_dir.mkdir()

    auth_client = _isolated_auth_client(client, auth_dir, "registry.invalid")

    assert auth_client.client_config == replace(client.client_config, config=auth_dir)
    assert client.client_config.config == tmp_path / "source"
    assert not (auth_dir / "contexts").exists()


def test_login_logout(
    docker_client: DockerClient, docker_registry_without_login: str, tmp_path: Path
) -> None:
    auth_client = _isolated_auth_client(
        docker_client, tmp_path, docker_registry_without_login
    )
    config_path = tmp_path / "config.json"
    busybox_image = docker_client.pull("busybox")
    assert isinstance(busybox_image, Image)
    busybox_image.tag(f"{docker_registry_without_login}/my_busybox")
    with pytest.raises(DockerException):
        auth_client.push(f"{docker_registry_without_login}/my_busybox")
    try:
        auth_client.login(
            docker_registry_without_login, username="my_user", password="my_password"
        )
        assert docker_registry_without_login in config_path.read_text()
        auth_client.push(f"{docker_registry_without_login}/my_busybox")
        auth_client.push(
            [f"{docker_registry_without_login}/my_busybox" for _ in range(2)]
        )
        auth_client.pull(f"{docker_registry_without_login}/my_busybox")
    finally:
        auth_client.logout(docker_registry_without_login)
    assert docker_registry_without_login not in config_path.read_text()


def test_docker_client_options(docker_client: DockerClient) -> None:
    engine = docker_client.container.create(
        "docker:29-dind",
        ["dockerd", "--host=tcp://0.0.0.0:2375", "--tls=false"],
        envs={"DOCKER_TLS_CERTDIR": ""},
        privileged=True,
        publish=[("127.0.0.1::2375",)],
        name=f"pywhales-options-{uuid4().hex}",
    )
    try:
        engine.start()
        network_settings = engine.network_settings
        assert network_settings is not None
        assert network_settings.ports is not None
        bindings = network_settings.ports["2375/tcp"]
        assert isinstance(bindings, list)
        binding = PortBinding.model_validate(bindings[0])
        assert binding.host_ip == "127.0.0.1"
        assert binding.host_port is not None
        endpoint = f"tcp://127.0.0.1:{binding.host_port}"
        client_call = docker_client.client_config.client_call
        dind_client = DockerClient(host=endpoint, client_call=client_call)
        deadline = time.monotonic() + 60
        while True:
            try:
                subprocess.run(
                    [*(str(arg) for arg in dind_client.docker_cmd), "version"],
                    capture_output=True,
                    check=True,
                    timeout=2,
                )
            except subprocess.CalledProcessError, subprocess.TimeoutExpired:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.25)
            else:
                break
        version_info = dind_client.version()
        assert version_info.server is not None
        assert version_info.server.version is not None
        assert version_info.server.version.startswith("29.")
        assert dind_client.image.list() == []
        caller_client = DockerClient(client_call=[*client_call, f"--host={endpoint}"])
        assert caller_client.image.list() == []
        assert "Hello from Docker!" in dind_client.run("hello-world", remove=True)
        assert "Hello from Docker!" in caller_client.run("hello-world", remove=True)
    finally:
        engine.remove(force=True, volumes=True)


DASH_OPERAND = "-private-operand"


@pytest.fixture
def no_launch(monkeypatch: pytest.MonkeyPatch) -> None:
    lookup = Mock(side_effect=AssertionError("executable lookup"))
    monkeypatch.setattr(ClientConfig, "get_client_call_with_path", lookup)
    monkeypatch.setattr(shutil, "which", lookup)
    launch = Mock(side_effect=AssertionError("launch"))
    monkeypatch.setattr(subprocess, "Popen", launch)
    monkeypatch.setattr(subprocess, "run", launch)


LOGIN_DASH_OPERAND_CALLS = [
    pytest.param(lambda client: client.login(DASH_OPERAND), id="login"),
    pytest.param(lambda client: client.logout(DASH_OPERAND), id="logout"),
]


@pytest.mark.usefixtures("no_launch")
@pytest.mark.parametrize("call", LOGIN_DASH_OPERAND_CALLS)
def test_login_and_logout_reject_dash_server_before_lookup(
    call: Callable[[DockerClient], object],
) -> None:
    with pytest.raises(ValueError) as rejected:
        call(DockerClient())

    assert DASH_OPERAND not in str(rejected.value)
    assert DASH_OPERAND not in repr(rejected.value.args)


def runtime_session(pytester: pytest.Pytester, strict: bool) -> pytest.RunResult:
    """Run the consumers in a nested session that selects `chosen-docker`."""
    pytester.makepyfile(RUNTIME_CONSUMERS)
    options = ["-p", "tests.conftest", "-p", "no:asyncio", "-ra"]
    if strict:
        options.append("--no-runtime-skip")
    return pytester.runpytest_inprocess(*options, "--docker-exe=chosen-docker")


def probe_exit() -> subprocess.CalledProcessError:
    """Return a version probe that ran and failed, as an unreachable daemon does."""
    return subprocess.CalledProcessError(
        1, ["chosen-docker", "version"], output="", stderr="no daemon answered\n"
    )


@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        (
            PermissionError(13, "Permission denied"),
            "could not start: Permission denied",
        ),
        (NotADirectoryError(20, "Not a directory"), "could not start: Not a directory"),
        (OSError(8, "Exec format error"), "could not start: Exec format error"),
        (FileNotFoundError(2, "No such file"), "executable not found"),
        (probe_exit(), "exited with status 1: no daemon answered"),
        (
            subprocess.TimeoutExpired(["chosen-docker", "version"], 10),
            "timed out after 10 seconds",
        ),
    ],
    ids=["permission", "directory", "format", "missing", "exit", "timeout"],
)
def test_runtime_fixture_skips_or_fails_its_consumers_with_the_probe_failure(
    failure: Exception, reason: str, strict: bool, pytester: pytest.Pytester
) -> None:
    # Given two consumers of the session fixture, one other test and a failing probe.
    with patch("subprocess.run", side_effect=failure) as launch:
        # When a nested session selects an executable.
        result = runtime_session(pytester, strict)

    # Then only the consumers skip or fail, both say why, and one probe ran.
    result.assert_outcomes(
        passed=1, skipped=0 if strict else 2, errors=2 if strict else 0
    )
    assert f"docker unavailable: 'chosen-docker' {reason}" in result.stdout.str()
    assert launch.call_args_list == [
        call(
            ["chosen-docker", "version"],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
    ]


@pytest.mark.parametrize("strict", [False, True])
def test_runtime_fixture_returns_one_client_for_the_selected_executable(
    strict: bool, pytester: pytest.Pytester
) -> None:
    with patch("subprocess.run") as launch:
        result = runtime_session(pytester, strict)

    result.assert_outcomes(passed=3)
    assert [args.args[0] for args in launch.call_args_list] == [
        ["chosen-docker", "version"]
    ]


@pytest.mark.parametrize("strict", [False, True])
def test_runtime_fixture_leaves_a_programming_error_visible(
    strict: bool, pytester: pytest.Pytester
) -> None:
    with patch("subprocess.run", side_effect=TypeError("bad probe argument")):
        result = runtime_session(pytester, strict)

    result.assert_outcomes(passed=1, errors=2)
    assert "TypeError: bad probe argument" in result.stdout.str()
    assert "docker unavailable" not in result.stdout.str()


_CHALLENGE = (
    b"HTTP/1.1 401 Unauthorized\r\n"
    b'WWW-Authenticate: Basic realm="Registry Realm"\r\n'
    b"Content-Length: 0\r\nConnection: close\r\n\r\n"
)

type _Answer = Callable[[socket.socket], None]


def _reply(payload: bytes) -> _Answer:
    return lambda peer: peer.sendall(payload)


def _close(peer: socket.socket) -> None:
    """Send nothing, so the server closes the connection."""


def _reset(peer: socket.socket) -> None:
    peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    peer.close()


def _hangs_up(peer: socket.socket, wait: float) -> bool:
    if not select.select([peer], [], [], wait)[0]:
        return False
    try:
        return not peer.recv(1)
    except ConnectionError:
        return True


def _silent(hung_up: threading.Event) -> _Answer:
    def answer(peer: socket.socket) -> None:
        if _hangs_up(peer, 10):
            hung_up.set()

    return answer


def _trickle(hung_up: threading.Event) -> _Answer:
    """Send a challenge-less reply one byte at a time until the client hangs up."""
    reply = b"HTTP/1.1 401 Unauthorized\r\n" + b"X-Filler: 0\r\n" * 40

    def answer(peer: socket.socket) -> None:
        for byte in reply:
            try:
                peer.sendall(bytes([byte]))
            except ConnectionError:
                break
            if _hangs_up(peer, 0.02):
                break
        else:
            return
        hung_up.set()

    return answer


@contextmanager
def _registry_stand_in(
    *answers: _Answer, port: int = 0
) -> Generator[tuple[int, list[bytes]]]:
    """Serve loopback connections, answering the nth with the nth or last answer.

    Yields:
        The listening port and the requests received so far.
    """
    requests: list[bytes] = []

    class Handler(socketserver.BaseRequestHandler):
        @override
        def handle(self) -> None:
            peer = self.request
            assert isinstance(peer, socket.socket)
            request = b""
            while b"\r\n\r\n" not in request and (data := peer.recv(65536)):
                request += data
            requests.append(request)
            answers[min(len(requests), len(answers)) - 1](peer)

    class Server(socketserver.ThreadingTCPServer):
        allow_reuse_address = True

    with Server(("127.0.0.1", port), Handler) as server:
        serving = threading.Thread(target=server.serve_forever, args=(0.01,))
        serving.start()
        try:
            yield server.server_address[1], requests
        finally:
            server.shutdown()
            serving.join()


def _closed_port() -> int:
    """Return a loopback port with nothing listening on it."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    assert isinstance(port, int)
    return port


def _forbid_pauses(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "sleep", Mock(side_effect=AssertionError("pause")))


def test_registry_wait_returns_once_the_registry_asks_for_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    _forbid_pauses(monkeypatch)
    with _registry_stand_in(_reply(_CHALLENGE)) as (port, requests):
        conftest._wait_for_registry(port, limit=10)

    (request,) = requests
    assert request.startswith(b"GET /v2/ HTTP/1.1\r\n")
    assert b"authorization" not in request.lower()


@pytest.mark.parametrize(
    ("reply", "problem"),
    [
        (b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", "answered 200"),
        (b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n", "answered 503"),
        (
            b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n",
            "answered 401 with challenge ''",
        ),
        (
            b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Bearer x\r\n\r\n",
            "answered 401 with challenge 'Bearer x'",
        ),
        (b"SSH-2.0-OpenSSH_9.9\r\n", "probe failed: BadStatusLine"),
    ],
    ids=["ok", "unavailable", "no-challenge", "bearer", "not-http"],
)
def test_registry_wait_rejects_any_other_reply_at_once(
    monkeypatch: pytest.MonkeyPatch, reply: bytes, problem: str
) -> None:
    _forbid_pauses(monkeypatch)
    with (
        _registry_stand_in(_reply(reply)) as (port, requests),
        pytest.raises(AssertionError, match=re.escape(problem)),
    ):
        conftest._wait_for_registry(port, limit=10)
    assert len(requests) == 1


def test_registry_wait_fails_at_once_on_another_socket_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect = Mock(side_effect=PermissionError(1, "blocked"))
    monkeypatch.setattr(socket, "create_connection", connect)
    _forbid_pauses(monkeypatch)
    with pytest.raises(AssertionError, match="probe failed: PermissionError"):
        conftest._wait_for_registry(9, limit=10)
    connect.assert_called_once()


def test_registry_wait_retries_a_refused_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = _closed_port()
    pauses: list[float] = []
    with ExitStack() as registry:

        def start_registry(seconds: float) -> None:
            if not pauses:
                registry.enter_context(
                    _registry_stand_in(_reply(_CHALLENGE), port=port)
                )
            pauses.append(seconds)

        monkeypatch.setattr(time, "sleep", start_registry)
        conftest._wait_for_registry(port, limit=10)

    assert len(pauses) == 1


@pytest.mark.parametrize("dropped", [_close, _reset], ids=["closed", "reset"])
def test_registry_wait_retries_a_connection_dropped_before_any_reply(
    dropped: _Answer,
) -> None:
    with _registry_stand_in(dropped, _reply(_CHALLENGE)) as (port, requests):
        conftest._wait_for_registry(port, limit=10)
    assert len(requests) == 2


@pytest.mark.parametrize("left", [0, -1], ids=["none", "overdue"])
def test_registry_probe_with_no_time_left_times_out_without_connecting(
    monkeypatch: pytest.MonkeyPatch, fake_clock: FakeClock, left: int
) -> None:
    connect = Mock(side_effect=AssertionError("connected"))
    monkeypatch.setattr(socket, "create_connection", connect)
    with pytest.raises(TimeoutError):
        conftest._ask_registry(9, deadline=fake_clock.now + left)
    connect.assert_not_called()


@pytest.mark.parametrize("stall", [_silent, _trickle], ids=["silent", "trickle"])
def test_registry_wait_deadline_cuts_off_a_stalled_peer(
    stall: Callable[[threading.Event], _Answer],
) -> None:
    hung_up = threading.Event()
    with _registry_stand_in(stall(hung_up)) as (port, _):
        with pytest.raises(AssertionError, match="cut off"):
            conftest._wait_for_registry(port, limit=0.5)
        assert hung_up.wait(10)


def test_registry_wait_expires_while_connections_are_refused(
    fake_clock: FakeClock,
) -> None:
    port = _closed_port()
    started = fake_clock.now
    with pytest.raises(
        AssertionError, match=r"not ready after 1 seconds: no reply.*Refused"
    ):
        conftest._wait_for_registry(port, limit=1)

    assert fake_clock.now - started == pytest.approx(1)
    assert len(fake_clock.pauses) > 1
    assert max(fake_clock.pauses) <= 0.1


def _fake_registry_client(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Return a client for _docker_registry that also records the readiness wait."""
    client = MagicMock()
    client.run.return_value = "my_user:hash"
    monkeypatch.setattr(conftest, "_wait_for_registry", client.ready)
    return client


def _steps(client: MagicMock) -> list[str]:
    return [name.removeprefix("container.create().") for name, *_ in client.mock_calls]


def _password_file(client: MagicMock) -> Path:
    path = client.container.create.return_value.copy_to.call_args.args[0]
    assert isinstance(path, Path)
    return path


_SETUP_STEPS = ["run", "container.create", "__enter__", "copy_to", "start", "ready"]


@pytest.mark.parametrize("login", [True, False])
def test_registry_fixture_waits_for_the_registry_before_yielding(
    monkeypatch: pytest.MonkeyPatch, login: bool
) -> None:
    client = _fake_registry_client(monkeypatch)
    contents: list[str] = []
    client.container.create.return_value.copy_to.side_effect = lambda source, _: (
        contents.append(Path(source).read_text())
    )
    fixture = conftest._docker_registry(client, login=login)

    assert next(fixture) == "localhost:5000"
    assert _steps(client) == [*_SETUP_STEPS, *(["login"] if login else [])]
    assert next(fixture, None) is None

    assert _steps(client)[len(_SETUP_STEPS) :] == [
        *(["login", "logout"] if login else []),
        "__exit__",
    ]
    client.ready.assert_called_once_with(5000, limit=30)
    assert client.container.create.call_args.kwargs["publish"] == [(5000, 5000)]
    assert contents == ["my_user:hash"]
    assert not _password_file(client).parent.exists()
    if login:
        client.login.assert_called_once_with(
            "localhost:5000", username="my_user", password="my_password"
        )
        client.logout.assert_called_once_with("localhost:5000")


@pytest.mark.parametrize("login", [True, False])
def test_registry_fixture_releases_everything_when_the_registry_is_not_ready(
    monkeypatch: pytest.MonkeyPatch, login: bool
) -> None:
    client = _fake_registry_client(monkeypatch)
    client.ready.side_effect = AssertionError("not ready")

    with pytest.raises(AssertionError, match="not ready"):
        next(conftest._docker_registry(client, login=login))

    assert _steps(client) == [*_SETUP_STEPS, "__exit__"]
    assert not _password_file(client).parent.exists()


def test_registry_fixture_still_logs_out_after_a_failed_login(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _fake_registry_client(monkeypatch)
    client.login.side_effect = RuntimeError("login refused")

    with pytest.raises(RuntimeError, match="login refused"):
        next(conftest._docker_registry(client))

    assert _steps(client)[-3:] == ["login", "logout", "__exit__"]
    assert not _password_file(client).parent.exists()


@pytest.mark.parametrize("login", [True, False])
def test_registry_fixture_cleans_up_after_a_failed_consumer(
    monkeypatch: pytest.MonkeyPatch, login: bool
) -> None:
    client = _fake_registry_client(monkeypatch)
    fixture = conftest._docker_registry(client, login=login)
    next(fixture)

    with pytest.raises(RuntimeError, match="consumer failed"):
        fixture.throw(RuntimeError("consumer failed"))

    assert client.logout.called is login
    assert _steps(client)[-1] == "__exit__"
    assert not _password_file(client).parent.exists()
