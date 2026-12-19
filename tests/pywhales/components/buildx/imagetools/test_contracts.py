import json
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from unittest.mock import Mock

import pytest

import pywhales.components.buildx.imagetools.cli_wrapper as imagetools
from pywhales import DockerClient
from pywhales.client_config import ClientConfig, Command
from pywhales.components.buildx.imagetools.models import Manifest
from tests.pywhales.components.argv_fakes import Rule, calls, make_fake_cli

INDEX = '{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json"}'
OCI_MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX_WITHOUT_TYPE = {
    "schemaVersion": 2,
    "manifests": [
        {
            "mediaType": OCI_MANIFEST,
            "digest": "sha256:" + "a" * 64,
            "size": 482,
            "platform": {"architecture": "amd64", "os": "linux"},
        },
        {
            "mediaType": OCI_MANIFEST,
            "digest": "sha256:" + "b" * 64,
            "size": 483,
            "platform": {"architecture": "arm64", "os": "linux", "variant": "v8"},
        },
    ],
}
IMAGE_WITHOUT_TYPE = {
    "schemaVersion": 2,
    "config": {
        "mediaType": "application/vnd.oci.image.config.v1+json",
        "digest": "sha256:" + "c" * 64,
        "size": 1470,
    },
    "layers": [
        {
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": "sha256:" + "d" * 64,
            "size": 3401613,
        },
        {
            "mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
            "digest": "sha256:" + "e" * 64,
            "size": 1234,
        },
    ],
}
MANIFEST_CALLS = [
    pytest.param(
        "inspect",
        lambda client: client.buildx.imagetools.inspect("alpine"),
        ["buildx", "imagetools", "inspect", "--raw", "alpine"],
        id="inspect",
    ),
    pytest.param(
        "create",
        lambda client: client.buildx.imagetools.create(["alpine"], dry_run=True),
        ["buildx", "imagetools", "create", "--dry-run", "alpine"],
        id="create-dry-run",
    ),
]


def test_create_accepts_default_collections(monkeypatch: pytest.MonkeyPatch) -> None:
    commands: list[Command] = []

    def run(command: Command) -> str:
        commands.append(command)
        return (
            '{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json"}'
        )

    monkeypatch.setattr(imagetools, "run", run)

    manifest = DockerClient().buildx.imagetools.create(["example:latest"], dry_run=True)

    assert manifest.schema_version == 2
    assert manifest.media_type == "application/vnd.oci.image.index.v1+json"
    assert len(commands) == 1
    assert commands[0][-1] == "example:latest"
    assert "--dry-run" in commands[0]
    assert "--tag" not in commands[0]
    assert "--annotation" not in commands[0]
    assert "--file" not in commands[0]


def test_create_adds_no_new_option_by_default(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("create",), stdout=INDEX)])
    client.buildx.imagetools.create(["alpine"], ["example:latest"], dry_run=True)
    assert calls(log) == [
        [
            "buildx",
            "imagetools",
            "create",
            "--tag",
            "example:latest",
            "--dry-run",
            "alpine",
        ]
    ]


def test_create_forwards_the_modern_options(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("create",), stdout=INDEX)])
    metadata = tmp_path / "metadata.json"
    manifest = client.buildx.imagetools.create(
        ["alpine"],
        ["example:latest"],
        dry_run=True,
        builder="b1",
        prefer_index=False,
        metadata_file=metadata,
        platforms=["linux/amd64", "linux/arm64"],
        progress="plain",
        debug=True,
    )
    client.buildx.imagetools.create(["alpine"], prefer_index=True)
    client.buildx.imagetools.create(["alpine"], prefer_index=None)
    assert manifest.schema_version == 2
    assert calls(log) == [
        [
            "buildx",
            "imagetools",
            "create",
            "--debug",
            "--tag",
            "example:latest",
            "--builder",
            "b1",
            "--dry-run",
            "--prefer-index=false",
            "--metadata-file",
            str(metadata),
            "--platform",
            "linux/amd64",
            "--platform",
            "linux/arm64",
            "--progress",
            "plain",
            "alpine",
        ],
        ["buildx", "imagetools", "create", "--prefer-index", "alpine"],
        ["buildx", "imagetools", "create", "alpine"],
    ]


def test_inspect_keeps_the_raw_manifest_argv(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path, [Rule(match=("inspect",), stdout=INDEX)])
    manifest = client.buildx.imagetools.inspect("alpine")
    client.buildx.imagetools.inspect("alpine", builder="b1")
    assert manifest.media_type == "application/vnd.oci.image.index.v1+json"
    assert calls(log) == [
        ["buildx", "imagetools", "inspect", "--raw", "alpine"],
        ["buildx", "imagetools", "inspect", "--builder", "b1", "--raw", "alpine"],
    ]


def test_inspect_debug_returns_human_text_and_the_debug_log(tmp_path: Path) -> None:
    client, log = make_fake_cli(
        tmp_path,
        [Rule(match=("inspect",), stdout="Name: alpine\n", stderr="debug log\n")],
    )
    text = client.buildx.imagetools.inspect("alpine", builder="b1", debug=True)
    assert text == "Name: alpine\ndebug log"
    assert calls(log) == [
        [
            "buildx",
            "imagetools",
            "inspect",
            "--debug",
            "--builder",
            "b1",
            "alpine",
        ]
    ]


@pytest.mark.parametrize(("verb", "call", "argv"), MANIFEST_CALLS)
def test_index_without_a_top_level_media_type_keeps_its_platforms(
    tmp_path: Path,
    verb: str,
    call: Callable[[DockerClient], Manifest],
    argv: list[str],
) -> None:
    client, log = make_fake_cli(
        tmp_path, [Rule(match=(verb,), stdout=json.dumps(INDEX_WITHOUT_TYPE))]
    )

    manifest = call(client)

    assert manifest.media_type is None
    assert manifest.schema_version == 2
    platforms: list[tuple[str | None, str | None, str | None]] = []
    for variant in manifest.manifests or []:
        assert variant.platform is not None
        platforms.append(
            (
                variant.platform.os,
                variant.platform.architecture,
                variant.platform.variant,
            )
        )
    assert platforms == [("linux", "amd64", None), ("linux", "arm64", "v8")]
    assert calls(log) == [argv]


@pytest.mark.parametrize(("verb", "call", "argv"), MANIFEST_CALLS)
def test_image_without_a_top_level_media_type_keeps_its_layers(
    tmp_path: Path,
    verb: str,
    call: Callable[[DockerClient], Manifest],
    argv: list[str],
) -> None:
    client, log = make_fake_cli(
        tmp_path, [Rule(match=(verb,), stdout=json.dumps(IMAGE_WITHOUT_TYPE))]
    )

    manifest = call(client)

    assert manifest.media_type is None
    assert manifest.schema_version == 2
    assert manifest.config is not None
    assert manifest.config.digest == "sha256:" + "c" * 64
    assert [(layer.digest, layer.size) for layer in manifest.layers or []] == [
        ("sha256:" + "d" * 64, 3401613),
        ("sha256:" + "e" * 64, 1234),
    ]
    assert calls(log) == [argv]


@pytest.mark.parametrize(
    "media_type",
    [OCI_MANIFEST, "application/vnd.docker.distribution.manifest.v2+json"],
)
def test_image_with_an_explicit_media_type_keeps_it_on_the_wire_alias(
    tmp_path: Path, media_type: str
) -> None:
    payload = {**IMAGE_WITHOUT_TYPE, "mediaType": media_type}
    client, _ = make_fake_cli(
        tmp_path, [Rule(match=("inspect",), stdout=json.dumps(payload))]
    )

    manifest = client.buildx.imagetools.inspect("alpine")

    assert manifest.media_type == media_type
    assert manifest.model_dump(by_alias=True)["mediaType"] == media_type
    assert len(manifest.layers or []) == 2


def test_create_forwards_annotations_files_and_append(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    client.buildx.imagetools.create(
        ["alpine"],
        ["example:latest"],
        append=True,
        annotations={"index:org.example.k": "v"},
        files=[tmp_path / "source.json"],
    )
    assert calls(log) == [
        [
            "buildx",
            "imagetools",
            "create",
            "--tag",
            "example:latest",
            "--annotation",
            "index:org.example.k=v",
            "--file",
            str(tmp_path / "source.json"),
            "--append",
            "alpine",
        ]
    ]


def test_create_rejects_a_bare_string_sequence_before_launch(tmp_path: Path) -> None:
    client, log = make_fake_cli(tmp_path)
    imagetools = client.buildx.imagetools
    with pytest.raises(TypeError):
        imagetools.create("alpine")
    with pytest.raises(TypeError):
        imagetools.create(["alpine"], tags="example:latest")
    with pytest.raises(TypeError):
        imagetools.create(["alpine"], files="source.json")
    with pytest.raises(TypeError):
        imagetools.create(["alpine"], platforms="linux/arm64")
    assert calls(log) == []


DASH_OPERAND = "-private-operand"


@pytest.fixture
def no_launch(monkeypatch: pytest.MonkeyPatch) -> None:
    lookup = Mock(side_effect=AssertionError("executable lookup"))
    monkeypatch.setattr(ClientConfig, "get_client_call_with_path", lookup)
    monkeypatch.setattr(shutil, "which", lookup)
    launch = Mock(side_effect=AssertionError("launch"))
    monkeypatch.setattr(subprocess, "Popen", launch)
    monkeypatch.setattr(subprocess, "run", launch)


IMAGETOOLS_DASH_OPERAND_CALLS = [
    pytest.param(
        lambda client: client.buildx.imagetools.inspect(DASH_OPERAND), id="inspect"
    ),
    pytest.param(
        lambda client: client.buildx.imagetools.create([DASH_OPERAND]),
        id="create-first",
    ),
    pytest.param(
        lambda client: client.buildx.imagetools.create(["alpine", DASH_OPERAND]),
        id="create-later",
    ),
]


@pytest.mark.usefixtures("no_launch")
@pytest.mark.parametrize("call", IMAGETOOLS_DASH_OPERAND_CALLS)
def test_imagetools_rejects_dash_operands_before_lookup(
    call: Callable[[DockerClient], object],
) -> None:
    with pytest.raises(ValueError) as rejected:
        call(DockerClient())

    assert DASH_OPERAND not in str(rejected.value)
    assert DASH_OPERAND not in repr(rejected.value.args)
