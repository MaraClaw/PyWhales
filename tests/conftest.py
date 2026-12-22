"""Shared pytest runtime selection and destructive Docker integration fixtures.

Use a disposable daemon colocated with the runner: registry fixtures bind port
5000 and change local login state, while Swarm fixtures change daemon membership.
The docker marker follows fixture dependencies, not every possible Docker call.
"""

import http.client
import logging
import socket
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import suppress
from functools import partial
from pathlib import Path
from typing import assert_never

import pytest

import pywhales.utils
from pywhales import DockerClient, InspectionPolicy, observation
from pywhales._reclaim import _ensure_worker
from pywhales.exceptions import DockerException
from pywhales.telemetry._lifecycle import ExecutionTelemetry

_STDLIB_RUN = subprocess.run
_DOCKER_POLICY = InspectionPolicy(
    max_references=100, max_argv_bytes=64 * 1024, max_response_bytes=8 * 1024 * 1024
)

logger = logging.getLogger(__name__)

#
# -----------------------------------------------------------------------------
# Fixtures


@pytest.fixture(scope="session", autouse=True)
def stream_reclaimer() -> None:
    """Start the process-lifetime stream reclaimer before any test runs.

    Streams start it lazily on first construction. Tests that compare
    ``threading.enumerate()`` around a launch would otherwise count that
    one-time start as a leaked worker thread.
    """
    _ensure_worker()


@pytest.fixture(autouse=True)
def plain_launch_fakes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Send isolated plain launches to a test's ``subprocess.run`` replacement.

    CLI fakes and launch guards in this suite replace ``subprocess.run``, which
    ``run()`` calls only for terminal-facing launches; a launch with its own
    process group starts an owned ``Popen`` instead. While a test has replaced
    ``subprocess.run``, a launch without timeout or input goes to the
    replacement with the arguments the plain branch passes it, so no fake is
    bypassed. Unpatched tests keep the real group-owning launch.

    Args:
        monkeypatch: Wraps the isolated launch for this test only.
    """
    isolated = pywhales.utils._run_isolated

    def route(
        args: list[str],
        env: Mapping[str, str],
        pass_fds: Sequence[int],
        input: bytes | Iterable[bytes] | None,
        deadline: float | None,
        telemetry: ExecutionTelemetry,
        *,
        capture_stdout: bool,
        capture_stderr: bool,
        raw_diagnostics: bool,
    ) -> subprocess.CompletedProcess[bytes]:
        if subprocess.run is _STDLIB_RUN or deadline is not None or input is not None:
            return isolated(
                args,
                env,
                pass_fds,
                input,
                deadline,
                telemetry,
                capture_stdout=capture_stdout,
                capture_stderr=capture_stderr,
                raw_diagnostics=raw_diagnostics,
            )
        return subprocess.run(
            args,
            input=input,
            stdout=subprocess.PIPE if capture_stdout else None,
            stderr=subprocess.PIPE if capture_stderr else None,
            env=env,
            pass_fds=pass_fds,
        )

    monkeypatch.setattr(pywhales.utils, "_run_isolated", route)


class FakeClock:
    """A monotonic clock that moves only when something sleeps."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.pauses: list[float] = []

    def monotonic(self) -> float:
        """Return the current fake time."""
        return self.now

    def sleep(self, seconds: float) -> None:
        """Record the pause and advance the fake time by it."""
        self.pauses.append(seconds)
        self.now += seconds


@pytest.fixture
def fake_clock(monkeypatch: pytest.MonkeyPatch) -> FakeClock:
    """Replace time.monotonic and time.sleep so waits run without real delays."""
    clock = FakeClock()
    monkeypatch.setattr(time, "monotonic", clock.monotonic)
    monkeypatch.setattr(time, "sleep", clock.sleep)
    return clock


@pytest.fixture(scope="session")
def docker_client(pytestconfig: pytest.Config) -> DockerClient:
    """Return the session client after a ten-second Docker version probe.

    An executable that is missing or cannot start, an unsuccessful probe, or a
    timeout skips runtime-dependent tests, with the reason, unless
    --no-runtime-skip requests failure. This does not gate separately constructed
    clients, global clients, or every plugin requirement.

    Args:
        pytestconfig: Supplies --docker-exe and --no-runtime-skip selections.

    Returns:
        The shared client using the selected executable and daemon environment.
    """
    ctr_exe = pytestconfig.getoption("--docker-exe")
    assert isinstance(ctr_exe, str)
    client = DockerClient(client_call=[ctr_exe])
    try:
        # TODO: Implement 'DockerClient.version' and use that instead.
        subprocess.run(
            [ctr_exe, "version"],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
    except (
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
        OSError,
    ) as exc:
        match exc:
            case subprocess.CalledProcessError():
                reason = f"exited with status {exc.returncode}: {exc.stderr.strip()}"
            case subprocess.TimeoutExpired():
                reason = f"timed out after {exc.timeout} seconds"
            case FileNotFoundError():
                reason = "executable not found"
            case OSError():
                reason = f"could not start: {exc.strerror or exc}"
            case unreachable:
                assert_never(unreachable)
        logger.warning(
            "Unable to get Docker version with command '%s version': %s",
            ctr_exe,
            reason,
        )
        if pytestconfig.getoption("--no-runtime-skip"):
            pytest.fail(f"docker unavailable: '{ctr_exe}' {reason}")
        else:
            pytest.skip(f"docker unavailable: '{ctr_exe}' {reason}")

    return client


@pytest.fixture(scope="function")
def ctr_client(docker_client: DockerClient) -> DockerClient:
    """Return the session client without isolating or resetting daemon state."""
    return docker_client


@pytest.fixture(scope="function")
def docker_registry(docker_client: DockerClient) -> Generator[str]:
    """Yield a port-5000 registry after login, then log out and remove it.

    Requires a colocated disposable Docker daemon, available host port 5000,
    and access to the helper and registry images. Changes local login state.

    Yields:
        The authenticated test registry address, localhost:5000.
    """
    yield from _docker_registry(docker_client)


@pytest.fixture(scope="function")
def docker_registry_without_login(
    docker_client: DockerClient,
) -> Generator[str]:
    """Yield a temporary authenticated registry without changing login state.

    Uses the same port-5000 container setup as docker_registry but performs
    neither login nor logout. Requires a colocated disposable Docker daemon.

    Yields:
        The test registry address, localhost:5000, without client credentials.
    """
    yield from _docker_registry(docker_client, login=False)


def wait_until(
    check: Callable[[], str | None],
    *,
    deadline: float,
    failure: str,
    action: Callable[[], None] | None = None,
    pending: str = "no check finished",
    pause: float = 0.25,
) -> None:
    """Call check until it returns None, failing once the deadline passes.

    Each check runs in an observation ending at the same deadline, which stops a
    Docker CLI still running then. No check starts after the deadline.

    Args:
        check: Return None when done, otherwise what is still being waited for.
        deadline: time.monotonic() value ending the whole wait.
        failure: Start of the message raised when the deadline passes.
        action: Run once before the first check, under the same deadline.
        pending: Description to report if no check returns in time.
        pause: Seconds between checks, cut to the time left.

    Raises:
        AssertionError: The deadline passed. The message ends with the last
            description and says so if a call was cut off.
    """
    while time.monotonic() < deadline:
        try:
            with observation(_DOCKER_POLICY, deadline=deadline):
                if action is not None:
                    action()
                    action = None
                found = check()
        except TimeoutError:
            pending += "; the last call was cut off by the deadline"
            break
        if found is None:
            return
        pending = found
        time.sleep(max(0.0, min(pause, deadline - time.monotonic())))
    raise AssertionError(f"{failure}: {pending}")


def _shut_down(sock: socket.socket) -> None:
    with suppress(OSError):  # the peer may have closed it already
        sock.shutdown(socket.SHUT_RDWR)


def _ask_registry(port: int, deadline: float) -> tuple[int, str]:
    """Send one anonymous GET /v2/ and return the status and challenge header.

    http.client ignores proxy settings. The socket is connected here because
    HTTPConnection.connect fails with EINVAL on macOS if the peer already reset.

    Raises:
        TimeoutError: The deadline passed before the whole reply arrived.
        OSError: The connection or the request failed.
        http.client.HTTPException: The reply was not HTTP.
    """
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError("no time left to probe")
    # One address, because create_connection grants the full timeout to each.
    sock = socket.create_connection(("127.0.0.1", port), left)
    connection = http.client.HTTPConnection("localhost", port)
    connection.sock = sock
    # The socket timeout bounds one read, so a trickled reply needs a shutdown.
    cut_off = threading.Timer(deadline - time.monotonic(), _shut_down, [sock])
    cut_off.start()
    try:
        connection.request("GET", "/v2/")
        with connection.getresponse() as response:
            return response.status, response.getheader("WWW-Authenticate", "")
    finally:
        cut_off.cancel()
        cut_off.join()
        connection.close()
        # A shutdown can leave a shortened reply or an error of its own.
        if time.monotonic() >= deadline:
            raise TimeoutError("the reply did not arrive in time")


def _wait_for_registry(port: int, limit: float) -> None:
    """Wait until the registry on localhost:port asks for Basic credentials.

    A refused connection, or one closed or reset before a reply, is retried
    because Docker's userland proxy listens before the registry does.

    Args:
        port: Loopback port the registry is published on.
        limit: Seconds allowed for the whole wait.

    Raises:
        AssertionError: Something other than a 401 with a Basic challenge came
            back, the probe failed another way, or limit passed.
    """
    deadline = time.monotonic() + limit

    def unready() -> str | None:
        try:
            status, challenge = _ask_registry(port, deadline)
        except TimeoutError:
            raise
        except ConnectionError as error:
            return f"no reply: {error!r}"
        except (OSError, http.client.HTTPException) as error:
            raise AssertionError(f"registry probe failed: {error!r}") from error
        if status == 401 and challenge.partition(" ")[0].lower() == "basic":
            return None
        raise AssertionError(f"registry answered {status} with challenge {challenge!r}")

    wait_until(
        unready,
        deadline=deadline,
        failure=f"registry on port {port} not ready after {limit:g} seconds",
        pause=0.1,
    )


def _docker_registry(docker_client: DockerClient, login: bool = True) -> Generator[str]:
    """Start a local test registry and release its container during teardown.

    Setup can pull helper and registry images and binds daemon host port 5000.
    It waits up to 30 seconds for the registry to ask for credentials. The
    container and temporary authentication files are released even when that
    wait fails, before any login. Optional logout runs once login was attempted,
    even if the login or the consuming test raises.

    Args:
        docker_client: Client targeting a disposable daemon colocated with pytest.
        login: Log in before yielding and log out afterward when true.

    Yields:
        The registry address localhost:5000 once it accepts requests.
    """
    encrypted_password = docker_client.run(
        "mhenry07/apache2-utils",
        ["htpasswd", "-Bbn", "my_user", "my_password"],
        remove=True,
    )
    with tempfile.TemporaryDirectory() as tmp_path:
        tmp_path = Path(tmp_path)
        htpasswd_file = tmp_path / "htpasswd"
        htpasswd_file.write_text(encrypted_password)
        registry = docker_client.container.create(
            "registry:2",
            remove=True,
            envs={
                "REGISTRY_AUTH": "htpasswd",
                "REGISTRY_AUTH_HTPASSWD_REALM": "Registry Realm",
                "REGISTRY_AUTH_HTPASSWD_PATH": "/tmp/htpasswd",
            },
            publish=[(5000, 5000)],
        )
        with registry:
            registry.copy_to(htpasswd_file, "/tmp/htpasswd")
            registry.start()
            _wait_for_registry(5000, limit=30)
            try:
                if login:
                    docker_client.login(
                        "localhost:5000", username="my_user", password="my_password"
                    )
                yield "localhost:5000"
            finally:
                if login:
                    docker_client.logout("localhost:5000")


@pytest.fixture(scope="function")
def swarm_mode(docker_client: DockerClient) -> Generator[None]:
    """Initialize Swarm and force-leave it during fixture teardown.

    Uses the fixed advertise address 172.31.155.129 and changes daemon membership.
    Requires an eligible disposable daemon rather than an existing valued Swarm.

    Yields:
        Control while tests operate on the initialized Swarm.
    """
    yield from _swarm_mode(docker_client)


def _swarm_mode(docker_client: DockerClient, limit: float = 60) -> Generator[None]:
    """Initialize Swarm, then force-leave it and wait until the node is out.

    A failed init leaves nothing. The leave and every status read share one
    deadline, and a daemon error doesn't count as having left. pytest reports a
    failure here as a teardown error, so a failing test keeps its own.

    Args:
        docker_client: Client targeting an eligible disposable daemon.
        limit: Seconds allowed to leave and see the node report inactive.

    Yields:
        Control while the initialized Swarm is in use.

    Raises:
        AssertionError: The node didn't report the inactive state in time.
    """
    docker_client.swarm.init(advertise_address="172.31.155.129")
    yield

    def membership() -> str | None:
        try:
            swarm = docker_client.system.info().swarm
        except DockerException as error:
            return f"state unknown, system info failed: {error}"
        state = None if swarm is None else swarm.local_node_state
        if state == "inactive":
            return None
        if state in (None, ""):
            return "state unknown"
        return f"local node state '{state}'"

    wait_until(
        membership,
        action=partial(docker_client.swarm.leave, force=True),
        deadline=time.monotonic() + limit,
        failure=f"Swarm membership not confirmed inactive after {limit:g} seconds",
        pending="state unknown",
    )


#
# -----------------------------------------------------------------------------
# Pytest hooks


def pytest_addoption(parser: pytest.Parser) -> None:
    """Register executable selection and strict runtime-availability options."""

    pywhales_group = parser.getgroup("pywhales")
    pywhales_group.addoption(
        "--docker-exe",
        metavar="EXE",
        default="docker",
        help="Path to the docker executable to use in the unit tests."
        "Defaults to docker.",
    )
    pywhales_group.addoption(
        "--no-runtime-skip",
        action="store_true",
        help="Do not skip tests corresponding to a container runtime that is not available",
    )


def pytest_configure(config: pytest.Config) -> None:
    """Treat Pydantic 2 deprecation warnings as test failures."""
    # Filter warnings
    config.addinivalue_line(
        "filterwarnings", "error::pydantic.PydanticDeprecatedSince20"
    )


def pytest_collection_modifyitems(
    session: pytest.Session, config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Mark tests whose fixture dependency closure includes docker_client.

    This does not identify global-client calls or prevent import-time probes.
    """
    # Apply marks to testcases.
    for item in items:
        assert isinstance(item, pytest.Function)
        if "docker_client" in item.fixturenames:
            item.add_marker("docker")
