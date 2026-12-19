from pathlib import Path

import pytest

from pywhales import DockerClient
from pywhales.exceptions import DockerException


def test_create_never_pull_error(ctr_client: DockerClient) -> None:
    test_image = "alpine:latest"

    if ctr_client.image.exists(test_image):
        ctr_client.image.remove(test_image, force=True)

    with pytest.raises(DockerException):
        ctr_client.container.create(test_image, pull="never")


def test_run_never_pull_error(ctr_client: DockerClient) -> None:
    test_image = "alpine:latest"

    if ctr_client.image.exists(test_image):
        ctr_client.image.remove(test_image, force=True)

    with pytest.raises(DockerException):
        ctr_client.container.run(test_image, pull="never")


def test_create_missing_pull_nonexistent(ctr_client: DockerClient) -> None:
    base_image_name = "alpine:latest"

    if ctr_client.image.exists(base_image_name):
        ctr_client.image.remove(base_image_name, force=True)
    assert not ctr_client.image.exists(base_image_name)
    ctr_client.container.create(base_image_name, pull="missing")
    assert ctr_client.image.exists(base_image_name)


def test_create_missing_pull_existent(
    docker_client: DockerClient, tmp_path: Path, docker_registry: str
) -> None:
    base_image_name = "alpine:latest"
    test_image_name = f"{docker_registry}/{base_image_name}"

    base_image = docker_client.image.pull(base_image_name)
    base_image.tag(test_image_name)
    docker_client.push(test_image_name)
    remote_id = base_image.id

    (tmp_path / "dodo.txt").write_text("Hello world!")
    updated_image = base_image.copy_to(
        tmp_path / "dodo.txt", "/dada.txt", new_tag=test_image_name
    )
    local_id = updated_image.id

    assert remote_id != local_id
    docker_client.container.create(test_image_name, pull="missing")
    assert docker_client.image.inspect(test_image_name).id == local_id


def test_run_missing_pull_nonexistent(ctr_client: DockerClient) -> None:
    base_image_name = "alpine:latest"

    if ctr_client.image.exists(base_image_name):
        ctr_client.image.remove(base_image_name, force=True)
    assert not ctr_client.image.exists(base_image_name)
    ctr_client.container.run(base_image_name, pull="missing")
    assert ctr_client.image.exists(base_image_name)


def test_run_missing_pull_existent(
    docker_client: DockerClient, tmp_path: Path, docker_registry: str
) -> None:
    base_image_name = "alpine:latest"
    test_image_name = f"{docker_registry}/{base_image_name}"

    base_image = docker_client.image.pull(base_image_name)
    base_image.tag(test_image_name)
    docker_client.push(test_image_name)
    remote_id = base_image.id

    (tmp_path / "dodo.txt").write_text("Hello world!")
    updated_image = base_image.copy_to(
        tmp_path / "dodo.txt", "/dada.txt", new_tag=test_image_name
    )
    local_id = updated_image.id

    assert remote_id != local_id
    docker_client.container.run(test_image_name, pull="missing")
    assert docker_client.image.inspect(test_image_name).id == local_id


def test_create_always_pull_nonexistent(ctr_client: DockerClient) -> None:
    base_image_name = "alpine:latest"

    if ctr_client.image.exists(base_image_name):
        ctr_client.image.remove(base_image_name, force=True)
    assert not ctr_client.image.exists(base_image_name)
    ctr_client.container.create(base_image_name, pull="always")
    assert ctr_client.image.exists(base_image_name)


def test_create_always_pull_existent(
    docker_client: DockerClient, tmp_path: Path, docker_registry: str
) -> None:
    base_image_name = "alpine:latest"
    test_image_name = f"{docker_registry}/{base_image_name}"

    base_image = docker_client.image.pull(base_image_name)
    base_image.tag(test_image_name)
    docker_client.push(test_image_name)
    remote_id = docker_client.image.pull(test_image_name).id

    (tmp_path / "dodo.txt").write_text("Hello world!")
    updated_image = base_image.copy_to(
        tmp_path / "dodo.txt", "/dada.txt", new_tag=test_image_name
    )
    local_id = updated_image.id

    assert remote_id != local_id
    with docker_client.container.create(test_image_name, pull="always"):
        assert docker_client.image.inspect(test_image_name).id == remote_id


def test_run_always_pull_nonexistent(ctr_client: DockerClient) -> None:
    base_image_name = "alpine:latest"

    if ctr_client.image.exists(base_image_name):
        ctr_client.image.remove(base_image_name, force=True)
    assert not ctr_client.image.exists(base_image_name)
    ctr_client.container.run(base_image_name, pull="always")
    assert ctr_client.image.exists(base_image_name)


def test_run_always_pull_existent(
    docker_client: DockerClient, tmp_path: Path, docker_registry: str
) -> None:
    base_image_name = "alpine:latest"
    test_image_name = f"{docker_registry}/{base_image_name}"

    base_image = docker_client.image.pull(base_image_name)
    base_image.tag(test_image_name)
    docker_client.push(test_image_name)
    remote_id = docker_client.image.pull(test_image_name).id

    (tmp_path / "dodo.txt").write_text("Hello world!")
    updated_image = base_image.copy_to(
        tmp_path / "dodo.txt", "/dada.txt", new_tag=test_image_name
    )
    local_id = updated_image.id

    assert remote_id != local_id
    with docker_client.container.run(test_image_name, pull="always", detach=True):
        assert docker_client.image.inspect(test_image_name).id == remote_id


def test_non_unicode_output(ctr_client: DockerClient) -> None:
    """Decode invalid UTF-8 container output with a replacement character."""
    latin_char = "þ".encode("latin")
    with pytest.raises(UnicodeDecodeError):
        latin_char.decode(encoding="utf-8")
    byte_repr = rf"\x{ord(latin_char):x}"
    output = ctr_client.container.run(
        "ubuntu", ["bash", "-c", f"echo -n $'{byte_repr}'"], remove=True
    )
    assert output == "�"
