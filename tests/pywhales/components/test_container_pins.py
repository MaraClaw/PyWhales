from collections.abc import Callable
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

import pywhales
from pywhales import DockerClient
from pywhales.exceptions import NoSuchContainer
from tests.pywhales.components.hydration_fakes import FakeCli, fake_daemon
from tests.pywhales.components.observed_fakes import container_ids

_MUTATIONS: dict[str, Callable[[DockerClient, pywhales.Container], object]] = {
    "handle-stop": lambda client, container: container.stop(),
    "handle-kill": lambda client, container: container.kill(),
    "handle-pause": lambda client, container: container.pause(),
    "handle-unpause": lambda client, container: container.unpause(),
    "handle-restart": lambda client, container: container.restart(),
    "handle-rename": lambda client, container: container.rename("other"),
    "handle-start": lambda client, container: container.start(),
    "handle-start-attached": lambda client, container: container.start(attach=True),
    "handle-execute": lambda client, container: container.execute(["true"]),
    "handle-execute-detached": lambda client, container: container.execute(
        ["true"], detach=True
    ),
    "handle-execute-stream": lambda client, container: container.execute(
        ["true"], stream=True
    ).close(),
    "handle-copy-to": lambda client, container: container.copy_to("source", "/target"),
    "handle-copy-to-dash": lambda client, container: container.copy_to(
        "-source", "/target"
    ),
    "cli-copy-to": lambda client, container: client.container.copy(
        "source", (container, "/target")
    ),
    "root-execute": lambda client, container: client.execute(container, ["true"]),
    "cli-stop": lambda client, container: client.container.stop([container]),
    "cli-start": lambda client, container: client.container.start(container),
    "cli-update": lambda client, container: client.container.update(
        container, memory=1
    ),
    "root-restart": lambda client, container: client.restart(container),
}


@pytest.mark.parametrize("mutation", list(_MUTATIONS))
def test_mutating_call_releases_only_that_handles_pin(mutation: str) -> None:
    ids = container_ids(2)
    cli = FakeCli("container", ids)
    with (
        fake_daemon(cli) as client,
        patch("pywhales.components.container.cli_wrapper.stream_stdout_and_stderr"),
    ):
        mutated, untouched = client.container.list(hydrate=True)
        _MUTATIONS[mutation](client, mutated)
        before = len(cli.inspects())
        assert untouched.state is not None
        assert len(cli.inspects()) == before
        assert mutated.state is not None
        assert len(cli.inspects()) == before + 1


@pytest.mark.parametrize(
    "mutation",
    [
        "handle-stop",
        "handle-execute",
        "handle-execute-detached",
        "handle-copy-to",
        "handle-copy-to-dash",
    ],
)
def test_failed_mutation_still_releases_the_pin(mutation: str) -> None:
    ids = container_ids(1)
    cli = FakeCli("container", ids)

    def fail_mutation(argv: list[str], *args: object, **kwargs: object) -> object:
        if argv[1] == "exec" or argv[1:3] in [
            ["container", "stop"],
            ["container", "cp"],
        ]:
            return CompletedProcess(argv, 1, b"", b"Error: No such container: gone")
        return cli(argv, *args, **kwargs)

    with fake_daemon(cli) as client:
        (container,) = client.container.list(hydrate=True)
        with (
            patch("subprocess.run", side_effect=fail_mutation),
            pytest.raises(NoSuchContainer),
        ):
            _MUTATIONS[mutation](client, container)
        before = len(cli.inspects())
        assert container.state is not None
    assert len(cli.inspects()) == before + 1


def test_removed_hydrated_container_no_longer_reads_from_its_listing() -> None:
    ids = container_ids(1)
    cli = FakeCli("container", ids)
    with fake_daemon(cli) as client:
        (container,) = client.container.list(hydrate=True)
        container.remove()
        with pytest.raises(NoSuchContainer):
            _ = container.state


@pytest.mark.parametrize(
    ("listed_running", "daemon_running"), [(False, True), (True, False)]
)
def test_context_exit_refreshes_a_pinned_snapshot_before_choosing_stop(
    listed_running: bool, daemon_running: bool
) -> None:
    (identity,) = container_ids(1)
    cli = FakeCli("container", [identity])
    cli.running(identity, listed_running)
    with fake_daemon(cli, validity=3600) as client:
        (container,) = client.container.list(hydrate=True)
        assert container.state is not None
        assert container.state.running is listed_running
        cli.running(identity, daemon_running)
        launched = len(cli.launches)
        with container:
            pass
    verbs = [launch[2] for launch in cli.launches[launched:]]
    assert verbs == ["inspect", *(["stop"] if daemon_running else []), "rm"]
    assert identity not in cli.present
