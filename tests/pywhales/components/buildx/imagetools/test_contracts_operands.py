"""Create option collections and operands refused before any launch."""

import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from unittest.mock import Mock

import pytest

from pywhales import DockerClient
from pywhales.client_config import ClientConfig
from tests.pywhales.components.argv_fakes import calls, make_fake_cli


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
