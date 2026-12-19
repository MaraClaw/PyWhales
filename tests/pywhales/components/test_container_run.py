import contextlib
import json
import sys
import tempfile
import time
from pathlib import Path

import pytest

from pywhales import DockerClient, Image
from pywhales.components.container.models import ContainerInspectResult
from pywhales.exceptions import DockerException
from pywhales.test_utils import get_all_jsons, random_name


def build_image(ctr_client: DockerClient, python_code: str) -> Image:
    """Build and load a fixed-tag Python image from temporary source files.

    Requires Docker and Buildx. The build context is deleted before return, but
    the loaded image and its some_image tag remain on the selected daemon.

    Args:
        ctr_client: Client targeting the disposable test daemon.
        python_code: Script copied into the image and run by its default command.

    Returns:
        The loaded image handle; this helper does not remove it.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        tmpdir = Path(tmpdir)
        (tmpdir / "file.py").write_text(python_code)
        (tmpdir / "Dockerfile").write_text(
            f"""
FROM python:{sys.version_info[0]}.{sys.version_info[1]}
COPY file.py /file.py
CMD python /file.py
        """
        )
        image = ctr_client.build(tmpdir, tags="some_image", load=True)
        assert image is not None
        return image


@pytest.mark.parametrize("json_file", get_all_jsons("containers"))
def test_load_json(json_file: Path) -> None:
    json_as_txt = json_file.read_text()
    ContainerInspectResult(**json.loads(json_as_txt))


def test_simple_command(ctr_client: DockerClient) -> None:
    output = ctr_client.run("hello-world", remove=True)
    assert "Hello from Docker!" in output


def test_simple_mistake_on_run(ctr_client: DockerClient) -> None:
    with pytest.raises(TypeError) as err:
        ctr_client.run("ubuntu", "ls")
    assert "docker.run('ubuntu', ['ls'], ...)" in str(err)
    ctr_client.run("ubuntu", ["ls"], remove=True)


def test_simple_command_create_start(ctr_client: DockerClient) -> None:
    output = ctr_client.container.create("hello-world", remove=True).start(attach=True)
    assert "Hello from Docker!" in output


def test_simple_stream(ctr_client: DockerClient) -> None:
    output = ctr_client.run("hello-world", remove=True, stream=True)

    assert ("stdout", b"Hello from Docker!\n") in list(output)


def test_simple_stream_create_start(ctr_client: DockerClient) -> None:
    container = ctr_client.container.create("hello-world", remove=True)
    output = container.start(attach=True, stream=True)
    assert ("stdout", b"Hello from Docker!\n") in list(output)


def test_same_output_run_create_start(ctr_client: DockerClient) -> None:
    python_code = """
import sys
sys.stdout.write("everything is fine\\n\\nhello world")
sys.stderr.write("Something is wrong!")
    """
    image = build_image(ctr_client, python_code)
    output_run = ctr_client.run(image, remove=True)
    output_create = ctr_client.container.create(image, remove=True).start(attach=True)
    assert output_run == output_create


def test_same_stream_run_create_start(ctr_client: DockerClient) -> None:
    python_code = """
import sys
sys.stdout.write("everything is fine\\n\\nhello world")
sys.stderr.write("Something is wrong!")
    """
    image = build_image(ctr_client, python_code)
    output_run = set(ctr_client.run(image, remove=True, stream=True))
    container = ctr_client.container.create(image, remove=True)
    output_create = set(container.start(attach=True, stream=True))
    assert output_run == output_create


def test_exact_output(ctr_client: DockerClient) -> None:
    with contextlib.suppress(DockerException):
        ctr_client.image.remove("busybox")
    assert ctr_client.run("busybox", ["echo", "dodo"], remove=True) == "dodo"


def test_fails_correctly(ctr_client: DockerClient) -> None:
    python_code = """
import sys
sys.stdout.write("everything is fine")
sys.stderr.write("Something is wrong!")
sys.exit(1)
"""
    image = build_image(ctr_client, python_code)
    with image:
        with pytest.raises(DockerException) as err:
            for _ in ctr_client.run(image, stream=True, remove=True):
                pass
        assert err.value.stderr is not None
        assert "Something is wrong!" in err.value.stderr


def test_container_repr(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "ubuntu",
        ["sleep", "infinity"],
        remove=True,
        detach=True,
        stop_timeout=1,
    ) as container:
        assert container.id[:12] in repr(ctr_client.container.list())


def test_run_with_random_port(ctr_client: DockerClient) -> None:
    with ctr_client.run(
        "ubuntu",
        ["sleep", "infinity"],
        publish=[(90,)],
        remove=True,
        detach=True,
        stop_timeout=1,
    ) as container:
        assert container.network_settings is not None
        ports = container.network_settings.ports
        assert ports is not None
        assert ports["90/tcp"] is not None
        bindings = ports["90/tcp"]
        assert isinstance(bindings, list)
        binding = bindings[0]
        assert isinstance(binding, dict)
        assert binding["HostPort"] is not None
        assert container.id[:12] in repr(ctr_client.container.list())


def test_create_with_random_ports(ctr_client: DockerClient) -> None:
    with ctr_client.container.create(
        "ubuntu", ["sleep", "infinity"], publish=[(90,)], stop_timeout=1
    ) as container:
        container.start()
        assert container.network_settings is not None
        ports = container.network_settings.ports
        assert ports is not None
        assert ports["90/tcp"] is not None
        bindings = ports["90/tcp"]
        assert isinstance(bindings, list)
        binding = bindings[0]
        assert isinstance(binding, dict)
        assert binding["HostPort"] is not None


def test_create_with_cgroupns(ctr_client: DockerClient) -> None:
    with ctr_client.container.run(
        "ubuntu", ["sleep", "infinity"], cgroupns="host", detach=True, stop_timeout=1
    ) as container:
        assert container.host_config is not None
        assert container.host_config.cgroupns_mode == "host"


def test_fails_correctly_create_start(ctr_client: DockerClient) -> None:
    python_code = """
import sys
sys.stdout.write("everything is fine")
sys.stderr.write("Something is wrong!")
sys.exit(1)
"""
    image = build_image(ctr_client, python_code)
    with image:
        container = ctr_client.container.create(image, remove=True)
        with pytest.raises(DockerException) as err:
            for _ in container.start(attach=True, stream=True):
                pass
        assert err.value.stderr is not None
        assert "Something is wrong!" in err.value.stderr


def test_remove_on_exit(ctr_client: DockerClient) -> None:
    output = ctr_client.run("hello-world", remove=True)
    assert "Hello from Docker!" in output


def test_cpus(ctr_client: DockerClient) -> None:
    output = ctr_client.run("hello-world", cpus=1.5, remove=True)
    assert "Hello from Docker!" in output


def test_run_volumes(ctr_client: DockerClient) -> None:
    volume_name = random_name()
    ctr_client.run(
        "busybox",
        ["touch", "/some/path/dodo"],
        volumes=[(volume_name, "/some/path")],
        remove=True,
    )
    ctr_client.volume.remove(volume_name)


def test_remove_manually(ctr_client: DockerClient) -> None:
    container = ctr_client.run("hello-world", detach=True)
    time.sleep(0.3)
    assert container in ctr_client.container.list(all=True)
    ctr_client.container.remove(container)
    assert container not in ctr_client.container.list(all=True)
