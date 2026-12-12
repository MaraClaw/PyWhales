"""Buildx core options for the Docker CLI 29 plugin set through a fake CLI.

Every case runs a recording Python script as the Docker CLI, so no daemon is used.
"""

import csv
import io
import json
import shutil
import subprocess
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import timedelta
from pathlib import Path
from types import MappingProxyType
from unittest.mock import Mock, patch

import pytest

import pywhales.components.buildx.cli_wrapper as buildx_cli
from pywhales import DockerClient
from pywhales.client_config import ClientConfig, ParsingError
from pywhales.components.buildx.cli_wrapper import Builder
from pywhales.components.buildx.dap import BuildxDapCLI
from pywhales.components.buildx.history import BuildxHistoryCLI
from pywhales.components.buildx.models import BuildxDiskUsage
from pywhales.components.buildx.policy import BuildxPolicyCLI
from pywhales.components.buildx.replay import BuildxReplayCLI
from pywhales.exceptions import DockerTimeout
from pywhales.test_utils import get_all_jsons
from tests.pywhales.components.argv_fakes import (
    Rule,
    calls,
    fake_cli_call,
    make_fake_cli,
    records,
)
from tests.pywhales.components.line_breaks import (
    CONTROL_BREAK_IDS,
    CONTROL_BREAKS,
    JSON_BREAK_IDS,
    JSON_BREAKS,
    broken_value,
    json_line,
)

_BUILDER_LINE = json.dumps({"Name": "selected", "Driver": "docker"})


def _create_rules(name: str) -> list[Rule]:
    """Answer `create` with a builder name and the listing that resolves it."""
    return [
        Rule(match=("create",), stdout=f"{name}\n"),
        Rule(match=("ls",), stdout=json.dumps({"Name": name, "Driver": "docker"})),
    ]


def test_build_argv_snapshot_with_rich_arguments(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.build(
        "ctx",
        add_hosts={"a.example": "192.0.2.1", "b.example": "192.0.2.2"},
        allow=["network.host", "security.insecure"],
        attest={"type": "sbom", "generator": "image"},
        build_args={"VERSION": "3", "NAME": "x"},
        build_contexts={"deps": "../deps", "base": "docker-image://alpine"},
        builder="selected",
        cache=False,
        cache_from=[
            {"type": "local", "src": "in"},
            {"type": "registry", "ref": "r/app:cache"},
        ],
        cache_to={"type": "local", "dest": "out", "mode": "max"},
        file=Path("Containerfile"),
        labels={"k": "v", "l": "w"},
        metadata_file="meta.json",
        network="none",
        output={"type": "oci", "dest": "o.tar"},
        platforms=["linux/amd64", "linux/arm64"],
        progress="plain",
        provenance={"mode": "max"},
        pull=True,
        push=False,
        sbom=True,
        secrets=["id=a,src=./a", "id=b"],
        ssh="default",
        tags=["app:1", "app:2"],
        target="final",
        call="build",
        no_cache_filter=["deps", "build"],
        annotations=["a=1", "b=2"],
    )
    assert calls(log) == [
        [
            "buildx",
            "build",
            "--progress",
            "plain",
            "--add-host",
            "a.example:192.0.2.1",
            "--add-host",
            "b.example:192.0.2.2",
            "--allow",
            "network.host",
            "--allow",
            "security.insecure",
            "--attest",
            "type=sbom,generator=image",
            "--build-arg",
            "VERSION",
            "--build-arg",
            "NAME",
            "--build-context",
            "deps=../deps",
            "--build-context",
            "base=docker-image://alpine",
            "--builder",
            "selected",
            "--label",
            "k=v",
            "--label",
            "l=w",
            "--ssh",
            "default",
            "--provenance",
            "mode=max",
            "--pull",
            "--sbom=true",
            "--metadata-file",
            "meta.json",
            "--file",
            "Containerfile",
            "--target",
            "final",
            "--cache-from",
            "type=local,src=in",
            "--cache-from",
            "type=registry,ref=r/app:cache",
            "--cache-to",
            "type=local,dest=out,mode=max",
            "--secret",
            "id=a,src=./a",
            "--secret",
            "id=b",
            "--output",
            "type=oci,dest=o.tar",
            "--platform",
            "linux/amd64,linux/arm64",
            "--network",
            "none",
            "--no-cache",
            "--tag",
            "app:1",
            "--tag",
            "app:2",
            "--call",
            "build",
            "--no-cache-filter",
            "deps",
            "--no-cache-filter",
            "build",
            "--annotation",
            "a=1",
            "--annotation",
            "b=2",
            "ctx",
        ]
    ]


def test_build_argv_snapshot_with_scalar_value_forms(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.build(
        ".",
        cache_from={"type": "gha"},
        cache_to="user/app:cache",
        load=True,
        progress=False,
        provenance=True,
        sbom={"generator": "image"},
        secrets="id=one",
        tags="solo",
        call="check",
        no_cache_filter="deps",
    )
    assert calls(log) == [
        [
            "buildx",
            "build",
            "--provenance=true",
            "--sbom",
            "generator=image",
            "--load",
            "--cache-from",
            "type=gha",
            "--cache-to",
            "user/app:cache",
            "--secret",
            "id=one",
            "--tag",
            "solo",
            "--call",
            "check",
            "--no-cache-filter",
            "deps",
            ".",
        ]
    ]


def test_build_forwards_new_options_after_existing_ones(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.build(
        ".",
        push=True,
        no_cache_filter="deps",
        cgroup_parent="/pyw",
        policies=["filename=a.rego,strict=true", "disabled=true"],
        quiet=True,
        resources={"memory": "2g", "cpu-quota": 50000},
        shm_size="64m",
        ulimits=["nofile=1024:2048", "nproc=10"],
        debug=True,
    )
    assert calls(log) == [
        [
            "buildx",
            "build",
            "--debug",
            "--push",
            "--no-cache-filter",
            "deps",
            "--cgroup-parent",
            "/pyw",
            "--policy",
            "filename=a.rego,strict=true",
            "--policy",
            "disabled=true",
            "--quiet",
            "--resource",
            "memory=2g",
            "--resource",
            "cpu-quota=50000",
            "--shm-size",
            "64m",
            "--ulimit",
            "nofile=1024:2048",
            "--ulimit",
            "nproc=10",
            ".",
        ]
    ]


def test_build_accepts_single_values_and_integer_shm_size(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.build(
        ".", push=True, policies="strict=true", ulimits="nofile=1:2", shm_size=0
    )
    assert calls(log) == [
        [
            "buildx",
            "build",
            "--push",
            "--policy",
            "strict=true",
            "--shm-size",
            "0",
            "--ulimit",
            "nofile=1:2",
            ".",
        ]
    ]


def test_build_quiet_with_streaming_is_rejected_before_any_launch(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        client.buildx.build(".", quiet=True, stream_logs=True, progress="plain")
    assert calls(log) == []


def test_build_validates_timeout_before_launch(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        client.buildx.build(".", quiet=True, timeout=0)
    assert calls(log) == []


def test_dap_build_uses_the_shared_assembler_with_inherited_stdio(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("dap",), env=("VERSION",))])
    result = client.buildx.dap.build(
        "ctx",
        build_args={"VERSION": "3"},
        builder="selected",
        cgroup_parent="/pyw",
        iidfile=tmp_path / "id",
        policies="strict=true",
        quiet=True,
        resources={"memory": "2g"},
        shm_size="64m",
        tags=["app:1"],
        ulimits="nofile=1:2",
        call="check",
        debug=True,
    )
    assert result is None
    assert calls(log) == [
        [
            "buildx",
            "dap",
            "build",
            "--debug",
            "--build-arg",
            "VERSION",
            "--builder",
            "selected",
            "--tag",
            "app:1",
            "--call",
            "check",
            "--cgroup-parent",
            "/pyw",
            "--policy",
            "strict=true",
            "--quiet",
            "--resource",
            "memory=2g",
            "--shm-size",
            "64m",
            "--ulimit",
            "nofile=1:2",
            "--iidfile",
            str(tmp_path / "id"),
            "ctx",
        ]
    ]
    assert records(log)[0]["env"] == {"VERSION": "3"}


def test_dap_build_validates_before_lookup(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        client.buildx.dap.build(".", timeout=-1)
    assert calls(log) == []


def test_dap_build_deadline_raises_docker_timeout(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("dap",), sleep=30)])
    with pytest.raises(DockerTimeout):
        client.buildx.dap.build(".", timeout=0.5)
    assert len(calls(log)) == 1


def test_sub_clis_are_wired_with_the_shared_config(tmp_path: Path) -> None:
    client, _ = make_fake_cli(tmp_path)
    buildx = client.buildx
    assert isinstance(buildx.dap, BuildxDapCLI)
    assert isinstance(buildx.history, BuildxHistoryCLI)
    assert isinstance(buildx.policy, BuildxPolicyCLI)
    assert isinstance(buildx.replay, BuildxReplayCLI)
    for sub_cli in (buildx.dap, buildx.history, buildx.policy, buildx.replay):
        assert sub_cli.client_config is client.client_config


def test_dial_stdio_argv_and_inherited_stdio(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    result = client.buildx.dial_stdio(
        builder="selected", platform="linux/arm64", progress="rawjson", debug=True
    )
    assert result is None
    assert calls(log) == [
        [
            "buildx",
            "dial-stdio",
            "--debug",
            "--builder",
            "selected",
            "--platform",
            "linux/arm64",
            "--progress",
            "rawjson",
        ]
    ]


def test_dial_stdio_defaults_add_no_options(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.dial_stdio()
    assert calls(log) == [["buildx", "dial-stdio"]]


def test_dial_stdio_validates_before_lookup(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        client.buildx.dial_stdio(timeout=0)
    assert calls(log) == []


def test_dial_stdio_deadline_raises_docker_timeout(tmp_path: Path) -> None:
    client, _ = make_fake_cli(tmp_path, [Rule(match=("dial-stdio",), sleep=30)])
    with pytest.raises(DockerTimeout):
        client.buildx.dial_stdio(timeout=0.5)


def test_bake_forwards_new_options(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path, [Rule(match=("--print",), stdout='{"target": {}}')]
    )
    client.buildx.bake(
        "app",
        allow=["network.host", "fs=/tmp"],
        policies=["strict=true", "log-level=warn"],
        provenance={"mode": "max"},
        sbom=False,
        variables_set={"TAG": "v1", "NAME": "x"},
        debug=True,
        return_config=False,
    )
    assert calls(log) == [
        [
            "buildx",
            "bake",
            "--debug",
            "--allow",
            "network.host",
            "--allow",
            "fs=/tmp",
            "--policy",
            "strict=true",
            "--policy",
            "log-level=warn",
            "--provenance",
            "mode=max",
            "--sbom=false",
            "--var",
            "TAG=v1",
            "--var",
            "NAME=x",
            "app",
        ]
    ]


def test_bake_boolean_attestations_use_equals_form(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.bake(provenance=True, sbom=True, return_config=False)
    assert calls(log) == [["buildx", "bake", "--provenance=true", "--sbom=true"]]


@pytest.mark.parametrize("strict", [False, True])
def test_bake_preserves_interpolation_environment_and_var_argv(
    tmp_path: Path, strict: bool
) -> None:
    name = "APP_REGISTRY" if strict else "DOCKER_REGISTRY"
    cli, log = fake_cli_call(
        tmp_path,
        [
            Rule(match=("--print",), stdout='{"target": {}}', env=(name,)),
            Rule(env=(name,)),
        ],
    )
    client = DockerClient(
        client_call=cli,
        strict_interpolation_environment=strict,
        strict_env_transport=True,
    )
    assert client.buildx.bake(
        "app", variables={name: "registry"}, variables_set={"LD_PRELOAD": "bake-only"}
    ) == {"target": {}}
    assert records(log) == [
        {
            "argv": [
                "buildx",
                "bake",
                "--var",
                "LD_PRELOAD=bake-only",
                *options,
                "app",
            ],
            "env": {name: "registry"},
        }
        for options in ([], ["--print"])
    ]


@pytest.mark.parametrize("name", ["PATH", "lc_messages", "python_version"])
def test_bake_strict_interpolation_rejects_reserved_names_before_lookup(
    name: str,
) -> None:
    client = DockerClient(strict_interpolation_environment=True)
    with (
        patch("shutil.which", side_effect=AssertionError("executable lookup")),
        patch(
            "pywhales.components.buildx.cli_wrapper.run",
            side_effect=AssertionError("launch"),
        ),
        pytest.raises(ValueError),
    ):
        client.buildx.bake(print=True, variables={name: "secret"})


def test_bake_list_is_one_launch_returning_the_table(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path, [Rule(match=("--list",), stdout="TARGET\tDESCRIPTION\napp\t\n")]
    )
    assert client.buildx.bake("app", list="targets") == "TARGET\tDESCRIPTION\napp\t"
    assert client.buildx.bake("app", list="variables") == "TARGET\tDESCRIPTION\napp\t"
    assert calls(log) == [
        ["buildx", "bake", "--list", "targets", "app"],
        ["buildx", "bake", "--list", "variables", "app"],
    ]


def test_bake_list_ignores_return_config_and_streams(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("--list",), stdout="out\n")])
    assert client.buildx.bake(list="targets", return_config=True) == "out"
    with client.buildx.bake(list="variables", stream_logs=True) as stream:
        assert "".join(stream) == "out\n"
    assert [argv[2:4] for argv in calls(log)] == [
        ["--list", "targets"],
        ["--list", "variables"],
    ]


def test_bake_list_conflicts_with_print_before_any_launch(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        client.buildx.bake(print=True, list="targets")
    assert calls(log) == []


def test_create_emits_the_canonical_buildkitd_config_flag(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, _create_rules("made"))
    builder = client.buildx.create(
        "ctx",
        bootstrap=True,
        buildkitd_flags="--debug",
        config=tmp_path / "buildkitd.toml",
        driver="docker-container",
        name="made",
    )
    assert isinstance(builder, Builder)
    assert builder.name == "made"
    assert calls(log)[0] == [
        "buildx",
        "create",
        "--bootstrap",
        "--buildkitd-flags",
        "--debug",
        "--buildkitd-config",
        str(tmp_path / "buildkitd.toml"),
        "--driver",
        "docker-container",
        "--name",
        "made",
        "ctx",
    ]
    assert "--config" not in calls(log)[0]


@pytest.mark.parametrize(
    ("status_timeout", "text"),
    [(5, "5s"), (timedelta(seconds=20), "20s"), (timedelta(milliseconds=2500), "2s")],
)
def test_create_node_and_status_timeout(
    tmp_path: Path, status_timeout: int | timedelta, text: str
) -> None:
    client, log = make_fake_cli(tmp_path, _create_rules("made"))
    builder = client.buildx.create(
        name="made", node="n2", append=True, status_timeout=status_timeout, debug=True
    )
    assert builder.name == "made"
    assert calls(log)[0] == [
        "buildx",
        "create",
        "--debug",
        "--append",
        "--name",
        "made",
        "--node",
        "n2",
        "--timeout",
        text,
    ]


def test_create_returns_the_printed_name_without_listing_builders(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path, _create_rules("made"))
    builder = client.buildx.create(name="made")
    assert isinstance(builder, Builder)
    assert builder.name == "made"
    assert "<not loaded>" in repr(builder)
    assert calls(log) == [["buildx", "create", "--name", "made"]]
    assert builder.driver == "docker"
    assert calls(log)[1:] == [["buildx", "ls", "--format", "{{json . }}"]]


def test_create_leave_returns_none_and_never_looks_a_builder_up(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path)
    assert client.buildx.create(name="made", node="n2", leave=True) is None
    assert calls(log) == [
        ["buildx", "create", "--name", "made", "--leave", "--node", "n2"]
    ]


def test_list_forwards_status_timeout_and_keeps_json_format(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("ls",), stdout=_BUILDER_LINE)])
    builders = client.buildx.list(status_timeout=7)
    assert [builder.name for builder in builders] == ["selected"]
    assert calls(log) == [
        ["buildx", "ls", "--format", "{{json . }}", "--timeout", "7s"]
    ]


def test_list_debug_returns_table_then_stderr_without_json_format(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(
        tmp_path,
        [Rule(match=("ls",), stdout="NAME/NODE  DRIVER\n", stderr="debug log\n")],
    )
    result = client.buildx.list(debug=True, status_timeout=3)
    assert result == "NAME/NODE  DRIVER\ndebug log"
    assert calls(log) == [["buildx", "ls", "--debug", "--timeout", "3s"]]


def test_inspect_forwards_status_timeout_to_both_launches(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path,
        [
            Rule(match=("inspect",), stdout="Name: selected\n"),
            Rule(match=("ls",), stdout=_BUILDER_LINE),
        ],
    )
    builder = client.buildx.inspect(
        "selected", True, status_timeout=timedelta(seconds=9)
    )
    assert isinstance(builder, Builder)
    assert calls(log) == [
        ["buildx", "inspect", "selected", "--bootstrap", "--timeout", "9s"],
        ["buildx", "ls", "--format", "{{json . }}", "--timeout", "9s"],
    ]


def test_inspect_debug_returns_text_without_a_listing(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path,
        [Rule(match=("inspect",), stdout="Name: selected\n", stderr="debug log\n")],
    )
    result = client.buildx.inspect("selected", debug=True)
    assert result == "Name: selected\ndebug log"
    assert calls(log) == [["buildx", "inspect", "--debug", "selected"]]


def test_prune_forwards_new_options_without_local_deadline_flag(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.prune(
        True,
        {"until": "24h"},
        max_used_space="10GB",
        min_free_space=2048,
        reserved_space="1GB",
        verbose=True,
        status_timeout=timedelta(seconds=30),
        debug=True,
        timeout=60,
    )
    assert calls(log) == [
        [
            "buildx",
            "prune",
            "--debug",
            "--force",
            "--all",
            "--filter",
            "until=24h",
            "--max-used-space",
            "10GB",
            "--min-free-space",
            "2048",
            "--reserved-space",
            "1GB",
            "--verbose",
            "--timeout",
            "30s",
        ]
    ]


def test_prune_defaults_keep_the_legacy_argv(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.prune(timeout=5)
    assert calls(log) == [["buildx", "prune", "--force"]]


def test_prune_streams_new_options(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("prune",), stdout="done\n")])
    with client.buildx.prune(
        stream_logs=True, reserved_space=1, verbose=True, status_timeout=4
    ) as stream:
        assert "".join(stream) == "done\n"
    assert calls(log) == [
        [
            "buildx",
            "prune",
            "--force",
            "--reserved-space",
            "1",
            "--verbose",
            "--timeout",
            "4s",
        ]
    ]


def test_remove_argv_for_a_named_the_current_and_inactive_builders(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.remove()
    client.buildx.remove("old")
    client.buildx.remove(
        "old",
        force=True,
        keep_daemon=True,
        keep_state=True,
        status_timeout=8,
        debug=True,
    )
    client.buildx.remove(all_inactive=True, force=True)
    assert calls(log) == [
        ["buildx", "rm"],
        ["buildx", "rm", "old"],
        [
            "buildx",
            "rm",
            "--debug",
            "--force",
            "--keep-daemon",
            "--keep-state",
            "--timeout",
            "8s",
            "old",
        ],
        ["buildx", "rm", "--all-inactive", "--force"],
    ]


def test_remove_rejects_all_inactive_with_a_builder_before_any_launch(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path)
    with pytest.raises(ValueError):
        client.buildx.remove("old", all_inactive=True)
    assert calls(log) == []


def test_builder_handle_remove_forwards_options(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    Builder(client.client_config, "old", is_immutable_id=True).remove(
        force=True, keep_state=True, status_timeout=2, debug=True
    )
    assert calls(log) == [
        [
            "buildx",
            "rm",
            "--debug",
            "--force",
            "--keep-state",
            "--timeout",
            "2s",
            "old",
        ]
    ]


def test_builder_context_exit_still_removes_without_options(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, _create_rules("tmp"))
    with client.buildx.create(name="tmp"):
        pass
    assert calls(log)[-1] == ["buildx", "rm", "tmp"]


def test_stop_use_and_version_forward_debug(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path, [Rule(match=("version",), stdout="v0.39.0\n")]
    )
    client.buildx.stop("b", debug=True)
    client.buildx.stop(None, debug=True)
    client.buildx.use("b", default=True, global_=True, debug=True)
    assert client.buildx.version(debug=True) == "v0.39.0"
    assert calls(log) == [
        ["buildx", "stop", "--debug", "b"],
        ["buildx", "stop", "--debug"],
        ["buildx", "use", "--debug", "--default", "--global", "b"],
        ["buildx", "version", "--debug"],
    ]


def _usage_lines() -> str:
    return "".join(
        json.dumps(json.loads(path.read_text())) + "\n"
        for path in get_all_jsons("buildx_du")
    )


def test_disk_usage_parses_json_records_from_the_real_cli_shape(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("du",), stdout=_usage_lines())])
    usage = client.buildx.disk_usage()
    assert calls(log) == [["buildx", "du", "--format", "json"]]
    assert all(isinstance(record, BuildxDiskUsage) for record in usage)
    assert [record.type for record in usage] == [
        "regular",
        "source.local",
        "frontend",
        "exec.cachemount",
    ]
    first, local, _, cache = usage
    assert first.id == "atkzke2v20olpo5qijm2b3icu"
    assert first.parents == ["81otmxnocubngk1equ4vi6f7n"]
    assert first.size == "4.128kB"
    assert first.last_used_at == "34 hours ago"
    assert first.created_at == "2026-11-13 01:36:32.85912105 +0000 UTC"
    assert (first.mutable, first.reclaimable, first.shared) == (False, True, True)
    assert first.usage_count == 1
    assert local.parents is None
    assert local.mutable is True
    assert cache.reclaimable is False


def test_disk_usage_forwards_filters_builder_and_status_timeout(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path)
    assert (
        client.buildx.disk_usage(
            filters=[("until", "24h"), ("type", "regular")],
            builder="selected",
            status_timeout=timedelta(seconds=11),
            timeout=30,
        )
        == []
    )
    assert calls(log) == [
        [
            "buildx",
            "du",
            "--format",
            "json",
            "--builder",
            "selected",
            "--filter",
            "until=24h",
            "--filter",
            "type=regular",
            "--timeout",
            "11s",
        ]
    ]


def test_disk_usage_verbose_returns_the_report_text(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path,
        [Rule(match=("du",), stdout="ID:           abc\nType:         regular\n")],
    )
    assert (
        client.buildx.disk_usage(verbose=True)
        == "ID:           abc\nType:         regular"
    )
    assert calls(log) == [["buildx", "du", "--verbose"]]


@pytest.mark.parametrize(
    ("verbose", "expected"),
    [
        (False, ["buildx", "du", "--debug"]),
        (True, ["buildx", "du", "--debug", "--verbose"]),
    ],
)
def test_disk_usage_debug_returns_text_then_stderr(
    tmp_path: Path, verbose: bool, expected: list[str]
) -> None:
    client, log = make_fake_cli(
        tmp_path, [Rule(match=("du",), stdout="ID  SIZE\n", stderr="debug log\n")]
    )
    assert (
        client.buildx.disk_usage(verbose=verbose, debug=True) == "ID  SIZE\ndebug log"
    )
    assert calls(log) == [expected]


def test_disk_usage_rejects_malformed_records(tmp_path: Path) -> None:
    client, _ = make_fake_cli(tmp_path, [Rule(match=("du",), stdout="not json\n")])
    with pytest.raises(ParsingError):
        client.buildx.disk_usage()


def test_disk_usage_validates_timeout_before_filters_and_launch(
    tmp_path: Path,
) -> None:
    client, log = make_fake_cli(tmp_path)
    consumed: list[str] = []

    def pairs() -> Iterator[tuple[str, str]]:
        consumed.append("started")
        yield ("until", "1h")

    with pytest.raises(ValueError):
        client.buildx.disk_usage(filters=pairs(), timeout=0)
    assert consumed == []
    assert calls(log) == []


def test_disk_usage_deadline_raises_docker_timeout(tmp_path: Path) -> None:
    client, _ = make_fake_cli(tmp_path, [Rule(match=("du",), sleep=30)])
    with pytest.raises(DockerTimeout):
        client.buildx.disk_usage(timeout=0.5)


def test_new_calls_inherit_non_default_client_settings(tmp_path: Path) -> None:
    client_call, log = fake_cli_call(tmp_path)
    client = DockerClient(client_call=client_call, context="remote", host="tcp://h:1")
    client.buildx.disk_usage(builder="b")
    assert calls(log) == [
        [
            "--context",
            "remote",
            "--host",
            "tcp://h:1",
            "buildx",
            "du",
            "--format",
            "json",
            "--builder",
            "b",
        ]
    ]


MISSING_CLI = ["missing-pywhales-test-executable"]


def _csv_fields(value: str) -> list[str]:
    return next(csv.reader(io.StringIO(value, newline=""), strict=True))


def test_build_quotes_csv_fields_in_every_structured_option(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.build(
        ".",
        attest={"type": "sbom", "generator": "img,x"},
        cache_from=[{"type": "local", "src": 'a"b'}, {"type": "gha"}],
        cache_to={"type": "local", "dest": "c,d"},
        output={"type": "local", "dest": "out,push=true"},
        provenance={"mode": "max", "builder-id": "x,y"},
        sbom={"generator": "g,h"},
    )
    argv = calls(log)
    assert argv == [
        [
            "buildx",
            "build",
            "--attest",
            'type=sbom,"generator=img,x"',
            "--provenance",
            'mode=max,"builder-id=x,y"',
            "--sbom",
            '"generator=g,h"',
            "--cache-from",
            'type=local,"src=a""b"',
            "--cache-from",
            "type=gha",
            "--cache-to",
            'type=local,"dest=c,d"',
            "--output",
            'type=local,"dest=out,push=true"',
            ".",
        ]
    ]
    output = argv[0][argv[0].index("--output") + 1]
    assert _csv_fields(output) == ["type=local", "dest=out,push=true"]


def test_bake_create_and_replay_quote_csv_fields(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, _create_rules("made"))
    client.buildx.bake(provenance={"builder-id": "x,y"}, return_config=False)
    client.buildx.create(driver_options={"network": "host,x"}, name="made")
    client.buildx.replay.build("subject", outputs={"type": "local", "dest": "a,b"})
    recorded = calls(log)
    assert recorded[0] == ["buildx", "bake", "--provenance", '"builder-id=x,y"']
    assert recorded[1] == [
        "buildx",
        "create",
        "--driver-opt",
        '"network=host,x"',
        "--name",
        "made",
    ]
    assert recorded[-1] == [
        "buildx",
        "replay",
        "build",
        "--output",
        'type=local,"dest=a,b"',
        "subject",
    ]


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.buildx.build(".", output={"ty=pe": "secret-value"}),
        lambda c: c.buildx.build(
            ".", cache_from=[{"type": "gha"}, {"a,b": "secret-value"}]
        ),
        lambda c: c.buildx.build(".", cache_to={'a"b': "secret-value"}),
        lambda c: c.buildx.build(".", attest={"a\nb": "secret-value"}),
        lambda c: c.buildx.build(".", provenance={"a=b": "secret-value"}),
        lambda c: c.buildx.dap.build(".", sbom={"a=b": "secret-value"}),
        lambda c: c.buildx.bake(provenance={"a=b": "secret-value"}),
        lambda c: c.buildx.create(driver_options={"a=b": "secret-value"}),
        lambda c: c.buildx.replay.build("subject", outputs={"a=b": "secret-value"}),
    ],
    ids=[
        "output",
        "cache-from",
        "cache-to",
        "attest",
        "provenance",
        "dap-sbom",
        "bake",
        "driver-opt",
        "replay-output",
    ],
)
def test_unrepresentable_csv_keys_are_rejected_before_lookup(
    call: Callable[[DockerClient], object],
) -> None:
    client = DockerClient(client_call=MISSING_CLI)
    with pytest.raises(ValueError) as raised:
        call(client)
    assert "secret-value" not in str(raised.value)


DASH_OPERAND = "-private-operand"


@pytest.fixture
def no_launch(monkeypatch: pytest.MonkeyPatch) -> None:
    lookup = Mock(side_effect=AssertionError("executable lookup"))
    monkeypatch.setattr(ClientConfig, "get_client_call_with_path", lookup)
    monkeypatch.setattr(shutil, "which", lookup)
    launch = Mock(side_effect=AssertionError("launch"))
    monkeypatch.setattr(subprocess, "Popen", launch)
    monkeypatch.setattr(subprocess, "run", launch)


BUILDX_DASH_OPERAND_CALLS = [
    pytest.param(lambda client: client.buildx.bake(DASH_OPERAND), id="bake-scalar"),
    pytest.param(
        lambda client: client.buildx.bake(["web", DASH_OPERAND]), id="bake-list"
    ),
    pytest.param(lambda client: client.buildx.create(DASH_OPERAND), id="create"),
    pytest.param(lambda client: client.buildx.inspect(DASH_OPERAND), id="inspect"),
    pytest.param(lambda client: client.buildx.remove(DASH_OPERAND), id="remove"),
    pytest.param(lambda client: client.buildx.stop(DASH_OPERAND), id="stop"),
    pytest.param(lambda client: client.buildx.use(DASH_OPERAND), id="use"),
]


@pytest.mark.usefixtures("no_launch")
@pytest.mark.parametrize("call", BUILDX_DASH_OPERAND_CALLS)
def test_buildx_rejects_dash_operands_before_lookup(
    call: Callable[[DockerClient], object],
) -> None:
    with pytest.raises(ValueError) as rejected:
        call(DockerClient())

    assert DASH_OPERAND not in str(rejected.value)
    assert DASH_OPERAND not in repr(rejected.value.args)


@pytest.mark.parametrize("char", JSON_BREAKS, ids=JSON_BREAK_IDS)
def test_disk_usage_frames_records_at_lf_only(tmp_path: Path, char: str) -> None:
    record = json.loads(get_all_jsons("buildx_du")[0].read_text())
    stdout = json_line(record, "Description", char) + "\n" + _usage_lines()
    client, _ = make_fake_cli(tmp_path, [Rule(match=("du",), stdout=stdout)])

    usage = client.buildx.disk_usage()

    assert len(usage) == 5
    assert usage[0].description == broken_value(record, "Description", char)


@pytest.mark.parametrize("char", JSON_BREAKS, ids=JSON_BREAK_IDS)
def test_builder_list_and_reload_frame_lines_at_lf_only(
    tmp_path: Path, char: str
) -> None:
    record = {"Name": "selected", "Driver": "docker"}
    line = json_line(record, "Driver", char)
    other = json.dumps({"Name": "other", "Driver": "docker"})
    client, log = make_fake_cli(
        tmp_path, [Rule(match=("ls",), stdout=f"{line}\n{line}\r\n{other}\n")]
    )
    handle = Builder(client.client_config, "selected", is_immutable_id=True)

    listed = client.buildx.list()

    assert sorted(builder.name for builder in listed) == ["other", "selected"]
    builders = {builder.name: builder for builder in listed}
    driver = broken_value(record, "Driver", char)
    held = builders["selected"]._held_inspect_result()
    assert held is not None
    assert held.driver == driver
    assert handle.driver == driver
    assert calls(log)[-1] == ["buildx", "ls", "--format", "{{json . }}"]


@pytest.mark.parametrize("char", CONTROL_BREAKS, ids=CONTROL_BREAK_IDS)
@pytest.mark.parametrize(
    "read",
    [
        pytest.param(lambda client: client.buildx.disk_usage(), id="disk-usage"),
        pytest.param(lambda client: client.buildx.list(), id="list"),
        pytest.param(
            lambda client: (
                Builder(client.client_config, "selected", is_immutable_id=True).driver
            ),
            id="reload",
        ),
    ],
)
def test_json_reads_keep_control_breaks_inside_a_record(
    tmp_path: Path, read: Callable[[DockerClient], object], char: str
) -> None:
    usage = _usage_lines().split("\n")[0]
    client, _ = make_fake_cli(
        tmp_path,
        [
            Rule(match=("du",), stdout=f"{usage}{char}{usage}\n"),
            Rule(match=("ls",), stdout=f"{_BUILDER_LINE}{char}{_BUILDER_LINE}\n"),
        ],
    )

    with pytest.raises(ParsingError):
        read(client)


DASH_CONTEXT = "-private-ctx"
_BUILT_ID = "sha256:" + "c" * 64


def test_build_encodes_a_dash_leading_context_in_every_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    builders = [
        json.dumps({"Name": "docker-builder", "Driver": "docker"}),
        json.dumps({"Name": "container-builder", "Driver": "docker-container"}),
    ]
    client, log = make_fake_cli(
        tmp_path,
        [
            Rule(
                match=("image", "inspect"),
                stdout=json.dumps([{"Id": _BUILT_ID, "RepoTags": ["app:1"]}]),
            ),
            Rule(
                match=("buildx", "inspect", "container-builder"),
                stdout="Name: container-builder\n",
            ),
            Rule(match=("buildx", "inspect"), stdout="Name: docker-builder\n"),
            Rule(match=("buildx", "ls"), stdout="\n".join(builders) + "\n"),
        ],
    )
    real_run = buildx_cli.run

    def run_writing_iidfile(
        command: Sequence[str | Path],
        *,
        env: Mapping[str, str] = MappingProxyType({}),
        capture_stderr: bool = True,
        timeout: float | None = None,
    ) -> str:
        output = real_run(
            command, env=env, capture_stderr=capture_stderr, timeout=timeout
        )
        argv = [str(part) for part in command]
        if "--iidfile" in argv:
            Path(argv[argv.index("--iidfile") + 1]).write_text(_BUILT_ID)
        return output

    monkeypatch.setattr(buildx_cli, "run", run_writing_iidfile)

    for _ in client.buildx.build(Path(DASH_CONTEXT), stream_logs=True):
        pass
    client.buildx.build(DASH_CONTEXT, call="check")
    client.buildx.build(DASH_CONTEXT, push=True)
    client.buildx.build(
        DASH_CONTEXT, builder="container-builder", load=True, tags="app:1"
    )
    client.buildx.build(DASH_CONTEXT, builder="docker-builder", load=True)

    builds = [argv for argv in calls(log) if argv[:2] == ["buildx", "build"]]
    assert len(builds) == 5
    assert [argv[-1] for argv in builds] == [f"./{DASH_CONTEXT}"] * 5
    assert all(DASH_CONTEXT not in argv for argv in builds)
    assert "--iidfile" in builds[-1]
    assert ["image", "inspect", "app:1"] in calls(log)
    assert ["image", "inspect", _BUILT_ID] in calls(log)


@pytest.mark.parametrize(
    "context",
    [
        "-",
        "https://github.com/example/app.git#main",
        "git@github.com:example/app.git",
        "/abs/-ctx",
        "ctx/-sub",
        "./-ctx",
    ],
    ids=["stdin", "url", "git", "absolute", "inner-dash", "already-prefixed"],
)
def test_build_forwards_other_contexts_unchanged(tmp_path: Path, context: str) -> None:
    client, log = make_fake_cli(tmp_path)

    client.buildx.build(context, push=True)

    assert calls(log) == [["buildx", "build", "--push", context]]


@pytest.mark.parametrize(
    "context", [DASH_CONTEXT, Path(DASH_CONTEXT)], ids=["str", "path"]
)
def test_dap_build_encodes_a_dash_leading_context(
    tmp_path: Path, context: str | Path
) -> None:
    client, log = make_fake_cli(tmp_path)

    client.buildx.dap.build(context)

    assert calls(log) == [["buildx", "dap", "build", f"./{DASH_CONTEXT}"]]


@pytest.mark.usefixtures("no_launch")
@pytest.mark.parametrize("stream", ["-", Path("-")], ids=["str", "path"])
def test_dap_build_rejects_a_standard_stream_context_before_lookup(
    stream: str | Path,
) -> None:
    with pytest.raises(ValueError):
        DockerClient().buildx.dap.build(stream)
