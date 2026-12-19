import json
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

import pywhales
from pywhales import DockerClient
from pywhales.exceptions import DockerException, NoSuchImage


@pytest.mark.parametrize("running", [False, True, None])
@pytest.mark.parametrize("auto_remove", [False, True, None])
@pytest.mark.parametrize("body_error_type", [None, ValueError])
def test_container_cleanup_preserves_stop_and_removal(
    running: bool | None,
    auto_remove: bool | None,
    body_error_type: type[ValueError] | None,
) -> None:
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    container = pywhales.Container(
        client.client_config, "resource", is_immutable_id=True
    )
    snapshot = {
        "Id": "resource",
        "HostConfig": {} if auto_remove is None else {"AutoRemove": auto_remove},
        "State": {} if running is None else {"Running": running},
    }
    body_error = body_error_type("body") if body_error_type is not None else None

    def use_container() -> None:
        with container:
            if body_error is not None:
                raise body_error

    with (
        patch(
            "subprocess.run",
            side_effect=[
                CompletedProcess([], 0, json.dumps([snapshot]).encode(), b""),
                CompletedProcess([], 0, b"resource", b""),
                CompletedProcess([], 0, b"resource", b""),
            ],
        ) as command,
        patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 3600),
    ):
        if body_error is None:
            use_container()
        else:
            with pytest.raises(ValueError) as raised:
                use_container()
            assert raised.value is body_error
    expected = [["docker-test", "container", "inspect", "resource"]]
    if running is True:
        expected.append(["docker-test", "container", "stop", "resource"])
    if auto_remove is not True:
        expected.append(["docker-test", "container", "rm", "--volumes", "resource"])
    assert [call.args[0] for call in command.call_args_list] == expected


@pytest.mark.parametrize(
    "failure_phase",
    [
        pytest.param(("inspect", False), id="inspect-explicit-remove"),
        pytest.param(("stop", False), id="stop-explicit-remove"),
        pytest.param(("rm", False), id="remove"),
        pytest.param(("inspect", True), id="inspect-auto-remove"),
        pytest.param(("stop", True), id="stop-auto-remove"),
    ],
)
@pytest.mark.parametrize(
    "cleanup_outcome", ["missing", "error", "wrong-missing", "interrupt", "exit"]
)
@pytest.mark.parametrize("body_outcome", ["success", "error", "interrupt", "exit"])
def test_container_cleanup_disappearance_races(
    failure_phase: tuple[str, bool], cleanup_outcome: str, body_outcome: str
) -> None:
    phase, auto_remove = failure_phase
    client = DockerClient()
    client.client_config._client_call_with_path = ["docker-test"]
    container = pywhales.Container(
        client.client_config, "resource", is_immutable_id=True
    )
    body_error = {
        "success": None,
        "error": ValueError("body"),
        "interrupt": KeyboardInterrupt("body"),
        "exit": SystemExit("body"),
    }[body_outcome]
    cleanup_error = {
        "interrupt": KeyboardInterrupt("cleanup"),
        "exit": SystemExit("cleanup"),
    }.get(cleanup_outcome)
    stderr = {
        "missing": b"No such container: resource",
        "error": b"permission denied",
        "wrong-missing": b"No such image: resource",
        "interrupt": b"",
        "exit": b"",
    }[cleanup_outcome]
    missing = cleanup_outcome == "missing"
    snapshot = json.dumps(
        [
            {
                "Id": "resource",
                "HostConfig": {"AutoRemove": auto_remove},
                "State": {"Running": True},
            }
        ]
    ).encode()

    def response(command: list[str], **kwargs: object) -> CompletedProcess[bytes]:
        if command[2] == phase:
            if cleanup_error is not None:
                raise cleanup_error
            return CompletedProcess(command, 1, b"", stderr)
        return CompletedProcess(command, 0, snapshot, b"")

    def use_resource() -> None:
        with container:
            if body_error is not None:
                raise body_error

    with (
        patch("subprocess.run", side_effect=response) as command,
        patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 3600),
    ):
        if missing and body_error is None:
            use_resource()
        else:
            with pytest.raises(BaseException) as raised:
                use_resource()
            if missing:
                assert raised.value is body_error
            else:
                if body_error is None:
                    cleanup_failure = raised.value
                else:
                    assert isinstance(raised.value, BaseExceptionGroup)
                    assert (
                        raised.value.message == "Container body and cleanup both failed"
                    )
                    assert len(raised.value.exceptions) == 2
                    assert raised.value.exceptions[0] is body_error
                    assert raised.value.__cause__ is None
                    assert raised.value.__suppress_context__ is True
                    cleanup_failure = raised.value.exceptions[1]
                if cleanup_error is not None:
                    assert cleanup_failure is cleanup_error
                else:
                    expected_type = (
                        NoSuchImage
                        if cleanup_outcome == "wrong-missing"
                        else DockerException
                    )
                    assert isinstance(cleanup_failure, DockerException)
                    assert type(cleanup_failure) is expected_type
                    assert cleanup_failure.stderr == stderr.decode()
                    assert cleanup_failure.return_code == 1
                    assert cleanup_failure.docker_command == command.call_args.args[0]
        phases = [call.args[0][2] for call in command.call_args_list]
        assert (
            phases
            == ["inspect", "stop", "rm"][: ["inspect", "stop", "rm"].index(phase) + 1]
        )
