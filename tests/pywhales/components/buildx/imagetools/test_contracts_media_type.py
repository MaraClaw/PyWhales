"""Manifests whose top-level media type is absent or explicit."""

import json
from collections.abc import Callable
from pathlib import Path

import pytest

from pywhales import DockerClient
from pywhales.components.buildx.imagetools.models import Manifest
from tests.pywhales.components.argv_fakes import Rule, calls, make_fake_cli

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
