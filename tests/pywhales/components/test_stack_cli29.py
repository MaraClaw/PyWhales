"""Argv tests for Docker CLI 29 stack config, deploy, remove, ps and services.

A recording fake CLI stands in for Docker, so nothing here touches a daemon or a
Swarm.
"""

import inspect
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType
from unittest.mock import patch

import pytest

from pywhales import DockerClient, Stack
from pywhales.components.service.cli_wrapper import ServiceListFilter
from pywhales.components.stack.cli_wrapper import StackCLI, StackPsFilter
from tests.pywhales.components.argv_fakes import Rule, calls, make_fake_cli, records
from tests.pywhales.components.line_breaks import NON_LF_BREAK_IDS, NON_LF_BREAKS

MERGED_YAML = "services:\n  web:\n    image: busybox\n"


def test_config_returns_the_cli_text_for_one_file(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("config",), stdout=MERGED_YAML)])
    assert client.stack.config("a.yml") == MERGED_YAML.rstrip("\n")
    assert calls(log) == [["stack", "config", "--compose-file", "a.yml"]]


def test_config_repeats_the_compose_file_option_in_order(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.config([Path("base.yml"), "override.yml", "-"])
    assert calls(log) == [
        [
            "stack",
            "config",
            "--compose-file",
            "base.yml",
            "--compose-file",
            "override.yml",
            "--compose-file",
            "-",
        ]
    ]


def test_config_skip_interpolation_is_a_valueless_flag(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.config("a.yml", skip_interpolation=True)
    client.stack.config("a.yml", skip_interpolation=False)
    assert calls(log) == [
        ["stack", "config", "--compose-file", "a.yml", "--skip-interpolation"],
        ["stack", "config", "--compose-file", "a.yml"],
    ]


def test_config_skip_interpolation_is_keyword_only() -> None:
    parameters = inspect.signature(StackCLI.config).parameters
    assert list(parameters)[1:] == ["compose_files", "skip_interpolation"]
    assert parameters["skip_interpolation"].kind is inspect.Parameter.KEYWORD_ONLY
    assert parameters["skip_interpolation"].default is False


@pytest.mark.parametrize(
    ("detach", "expected"),
    [(None, []), (True, ["--detach"]), (False, ["--detach=false"])],
)
def test_deploy_detach_is_tristate(
    tmp_path: Path, detach: bool | None, expected: list[str]
) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.deploy("web", "a.yml", detach=detach)
    assert calls(log) == [
        [
            "stack",
            "deploy",
            "--compose-file",
            "a.yml",
            "--resolve-image",
            "always",
            *expected,
            "web",
        ]
    ]


def test_deploy_quiet_is_a_valueless_flag(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.deploy("web", "a.yml", quiet=True)
    client.stack.deploy("web", "a.yml", quiet=False)
    assert calls(log) == [
        [
            "stack",
            "deploy",
            "--compose-file",
            "a.yml",
            "--resolve-image",
            "always",
            "--quiet",
            "web",
        ],
        [
            "stack",
            "deploy",
            "--compose-file",
            "a.yml",
            "--resolve-image",
            "always",
            "web",
        ],
    ]


def test_deploy_forwards_every_option_together(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    stack = client.stack.deploy(
        "web",
        ["a.yml", "b.yml"],
        True,
        "never",
        True,
        detach=False,
        quiet=True,
    )
    assert stack == Stack(client.client_config, "web")
    assert calls(log) == [
        [
            "stack",
            "deploy",
            "--compose-file",
            "a.yml",
            "--compose-file",
            "b.yml",
            "--prune",
            "--resolve-image",
            "never",
            "--with-registry-auth",
            "--detach=false",
            "--quiet",
            "web",
        ]
    ]


def test_deploy_preserves_interpolation_environment(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path, [Rule(env=("DOCKER_REGISTRY", "FILE_ONLY", "MAPPING_ONLY"))]
    )
    env_file = tmp_path / "stack.env"
    env_file.write_text(
        'DOCKER_REGISTRY=file-registry\nFILE_ONLY="literal" # comment\n'
    )
    client.stack.deploy(
        "web",
        "a.yml",
        env_files=[env_file],
        variables={"DOCKER_REGISTRY": "map-registry", "MAPPING_ONLY": ""},
    )
    assert records(log) == [
        {
            "argv": [
                "stack",
                "deploy",
                "--compose-file",
                "a.yml",
                "--resolve-image",
                "always",
                "web",
            ],
            "env": {
                "DOCKER_REGISTRY": "map-registry",
                "FILE_ONLY": '"literal"',
                "MAPPING_ONLY": "",
            },
        }
    ]


def test_deploy_strict_interpolation_rejects_reserved_env_file_name(
    tmp_path: Path,
) -> None:
    client = DockerClient(strict_interpolation_environment=True)
    env_file = tmp_path / "stack.env"
    env_file.write_text("docker_host=env-file-endpoint\n")
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        patch(
            "pywhales.components.stack.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        pytest.raises(ValueError),
    ):
        client.stack.deploy("web", env_files=[env_file])


def test_deploy_timeout_then_env_file_errors_precede_lookup(tmp_path: Path) -> None:
    client = DockerClient()
    env_file = tmp_path / "missing.env"
    with patch("shutil.which", side_effect=AssertionError("executable lookup")):
        with pytest.raises(ValueError, match="timeout"):
            client.stack.deploy("web", env_files=[env_file], timeout=0)
        with pytest.raises(FileNotFoundError):
            client.stack.deploy("web", env_files=[env_file], timeout=5)


def test_deploy_keeps_its_positionals_and_adds_keyword_only_options() -> None:
    parameters = inspect.signature(StackCLI.deploy).parameters
    assert list(parameters)[1:] == [
        "name",
        "compose_files",
        "prune",
        "resolve_image",
        "with_registry_auth",
        "env_files",
        "variables",
        "detach",
        "quiet",
        "timeout",
    ]
    for name in ("detach", "quiet", "timeout"):
        assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY
    assert parameters["detach"].default is None
    assert parameters["quiet"].default is False


@pytest.mark.parametrize(
    ("detach", "expected"),
    [(None, []), (True, ["--detach"]), (False, ["--detach=false"])],
)
def test_remove_detach_is_tristate(
    tmp_path: Path, detach: bool | None, expected: list[str]
) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.remove(["alpha", "beta"], detach=detach)
    assert calls(log) == [["stack", "remove", *expected, "alpha", "beta"]]


def test_remove_empty_selection_launches_nothing_with_detach(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.remove([], detach=False)
    assert calls(log) == []


def test_remove_detach_is_keyword_only() -> None:
    parameters = inspect.signature(StackCLI.remove).parameters
    assert list(parameters)[1:] == ["x", "detach"]
    assert parameters["detach"].kind is inspect.Parameter.KEYWORD_ONLY
    assert parameters["detach"].default is None


def test_handle_remove_forwards_detach(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    Stack(client.client_config, "alpha").remove(detach=False)
    Stack(client.client_config, "alpha").remove()
    assert calls(log) == [
        ["stack", "remove", "--detach=false", "alpha"],
        ["stack", "remove", "alpha"],
    ]


def test_ps_forwards_filter_pairs_before_the_stack(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("ps",), stdout="t1\nt2\n")])
    tasks = client.stack.ps(
        "alpha",
        filters=[("desired-state", "running"), ("node", "n1"), ("node", "n2")],
    )
    assert [task.id for task in tasks] == ["t1", "t2"]
    assert calls(log) == [
        [
            "stack",
            "ps",
            "--quiet",
            "--no-trunc",
            "--filter",
            "desired-state=running",
            "--filter",
            "node=n1",
            "--filter",
            "node=n2",
            "alpha",
        ]
    ]


@pytest.mark.parametrize(
    "filters", [{"name": "alpha_web"}, MappingProxyType({"name": "alpha_web"})]
)
def test_ps_accepts_a_mapping_of_filters(
    tmp_path: Path, filters: dict[str, str] | MappingProxyType[str, str]
) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.ps("alpha", filters=filters)
    assert calls(log) == [
        [
            "stack",
            "ps",
            "--quiet",
            "--no-trunc",
            "--filter",
            "name=alpha_web",
            "alpha",
        ]
    ]


def test_ps_reads_a_filter_generator_once(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    filters: list[StackPsFilter] = [("id", "a"), ("id", "b")]
    client.stack.ps("alpha", filters=(pair for pair in filters))
    assert calls(log) == [
        [
            "stack",
            "ps",
            "--quiet",
            "--no-trunc",
            "--filter",
            "id=a",
            "--filter",
            "id=b",
            "alpha",
        ]
    ]


def test_ps_without_filters_keeps_its_argv(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.ps("alpha")
    client.stack.ps(Stack(client.client_config, "beta"), filters=None)
    client.stack.ps("gamma", filters=())
    assert calls(log) == [
        ["stack", "ps", "--quiet", "--no-trunc", "alpha"],
        ["stack", "ps", "--quiet", "--no-trunc", "beta"],
        ["stack", "ps", "--quiet", "--no-trunc", "gamma"],
    ]


def test_handle_ps_forwards_filters(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    Stack(client.client_config, "alpha").ps(filters=[("name", "alpha_web")])
    assert calls(log) == [
        [
            "stack",
            "ps",
            "--quiet",
            "--no-trunc",
            "--filter",
            "name=alpha_web",
            "alpha",
        ]
    ]


@pytest.mark.parametrize("as_handle", [False, True], ids=["cli", "handle"])
def test_stack_ps_hydrates_tasks_with_one_additional_launch(
    tmp_path: Path, as_handle: bool
) -> None:
    client, log = make_fake_cli(
        tmp_path,
        [
            Rule(match=("ps",), stdout="t2\nt1\n"),
            Rule(
                match=("inspect", "--type", "task"),
                stdout='[{"ID":"t1","Slot":1},{"ID":"t2","Slot":2}]',
            ),
        ],
    )
    with patch("pywhales.client_config.CACHE_VALIDITY_PERIOD", 0):
        if as_handle:
            tasks = Stack(client.client_config, "alpha").ps(hydrate=True)
        else:
            tasks = client.stack.ps("alpha", hydrate=True)
        assert [(task.id, task.slot) for task in tasks] == [("t2", 2), ("t1", 1)]
    assert calls(log) == [
        ["stack", "ps", "--quiet", "--no-trunc", "alpha"],
        ["inspect", "--type", "task", "t2", "t1"],
    ]


def test_services_forward_filter_pairs_before_the_stack(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    assert (
        client.stack.services(
            "alpha", filters=[("mode", "replicated"), ("label", "tier=web")]
        )
        == []
    )
    assert calls(log) == [
        [
            "stack",
            "services",
            "--quiet",
            "--filter",
            "mode=replicated",
            "--filter",
            "label=tier=web",
            "alpha",
        ]
    ]


def test_services_accept_a_mapping_and_a_generator(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    pairs: list[ServiceListFilter] = [("name", "alpha_web"), ("name", "alpha_db")]
    client.stack.services("alpha", filters={"id": "x"})
    client.stack.services("alpha", filters=(pair for pair in pairs))
    assert calls(log) == [
        ["stack", "services", "--quiet", "--filter", "id=x", "alpha"],
        [
            "stack",
            "services",
            "--quiet",
            "--filter",
            "name=alpha_web",
            "--filter",
            "name=alpha_db",
            "alpha",
        ],
    ]


def test_services_without_filters_keep_their_argv(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.services("alpha")
    client.stack.services(Stack(client.client_config, "beta"), filters=None)
    assert calls(log) == [
        ["stack", "services", "--quiet", "alpha"],
        ["stack", "services", "--quiet", "beta"],
    ]


def test_handle_services_forward_filters(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    Stack(client.client_config, "alpha").services(filters=[("mode", "global")])
    assert calls(log) == [
        ["stack", "services", "--quiet", "--filter", "mode=global", "alpha"]
    ]


@pytest.mark.parametrize("method", ["ps", "services"])
@pytest.mark.parametrize("bad", ["name=web", b"name=web", [("name",)], [("a", 1)]])
def test_listing_filters_are_validated_before_any_launch(
    tmp_path: Path, method: str, bad: object
) -> None:
    client, log = make_fake_cli(tmp_path)
    listing: Callable[..., object] = getattr(client.stack, method)
    with pytest.raises(TypeError):
        listing("alpha", filters=bad)
    assert calls(log) == []


@pytest.mark.parametrize("method", [StackCLI.ps, StackCLI.services])
def test_listing_filters_are_keyword_only_with_a_none_default(
    method: Callable[..., object],
) -> None:
    parameter = inspect.signature(method).parameters["filters"]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is None


@pytest.mark.parametrize(
    "method", [StackCLI.ps, StackCLI.services, Stack.ps, Stack.services]
)
def test_stack_listing_hydration_is_keyword_only_and_opt_in(
    method: Callable[..., object],
) -> None:
    parameter = inspect.signature(method).parameters["hydrate"]
    assert parameter.kind is inspect.Parameter.KEYWORD_ONLY
    assert parameter.default is False


_REJECTED: list[tuple[str, Callable[[DockerClient], object]]] = [
    ("deploy", lambda c: c.stack.deploy("--bad", env_files=["missing.env"])),
    ("remove-list", lambda c: c.stack.remove(["web", "--bad"])),
    ("services", lambda c: c.stack.services("--bad")),
]


@pytest.mark.parametrize(
    "call", [call for _, call in _REJECTED], ids=[name for name, _ in _REJECTED]
)
def test_flag_like_operands_launch_nothing(
    tmp_path: Path, call: Callable[[DockerClient], object]
) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        call(client)

    assert calls(log) == []


def test_inner_dash_in_a_stack_name_is_forwarded(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.stack.remove(["web-1"])

    assert calls(log) == [["stack", "remove", "web-1"]]


@pytest.mark.parametrize("char", NON_LF_BREAKS, ids=NON_LF_BREAK_IDS)
def test_deploy_env_file_ends_assignments_at_lf_only(tmp_path: Path, char: str) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(env=("SAFE", "LD_PYWHALES_SPOOF"))])
    env_file = tmp_path / "stack.env"
    env_file.write_bytes(f"SAFE=a{char}LD_PYWHALES_SPOOF=x.so\r\n".encode())

    client.stack.deploy("web", "a.yml", env_files=[env_file])

    assert records(log)[0]["env"] == {
        "SAFE": f"a{char}LD_PYWHALES_SPOOF=x.so",
        "LD_PYWHALES_SPOOF": None,
    }


def test_deploy_checks_crlf_env_file_names_before_lookup(tmp_path: Path) -> None:
    client = DockerClient()
    env_file = tmp_path / "stack.env"
    env_file.write_bytes(b"SAFE=a\r\nLD_PYWHALES_SPOOF=x.so\r\n")
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        pytest.raises(ValueError) as rejected,
    ):
        client.stack.deploy("web", env_files=[env_file])
    assert "LD_PYWHALES_SPOOF" not in str(rejected.value)
