"""Public Docker CLI clients, resource handles, models, and enums.

Importing this package loads no command group, resource model or inventory
code and builds no client. A public name imports its module the first time it
is read, and the shared ``docker`` client is built on first access without
looking up the executable or contacting a daemon. Operations resolve their CLI
prerequisites when needed.
"""

from threading import Lock
from typing import TYPE_CHECKING, Final

from ._lazy import import_lazily

if TYPE_CHECKING:
    from . import docker_client as docker_client
    from . import enums
    from ._observation import CancelToken, observation
    from .client_config import ClientNotFoundError
    from .components.buildx.cli_wrapper import Builder
    from .components.config.cli_wrapper import Config
    from .components.container.cli_wrapper import Container, ContainerStats
    from .components.context.cli_wrapper import (
        Context,
        DockerContextConfig,
        DockerContextConfigDict,
        KubernetesContextConfig,
    )
    from .components.image.cli_wrapper import Image
    from .components.network.cli_wrapper import Network
    from .components.node.cli_wrapper import Node
    from .components.plugin.cli_wrapper import Plugin
    from .components.secret.cli_wrapper import Secret
    from .components.service.cli_wrapper import Service
    from .components.stack.cli_wrapper import Stack
    from .components.system.cli_wrapper import SystemInfo
    from .components.task.cli_wrapper import Task
    from .components.volume.cli_wrapper import Volume
    from .docker_client import DockerClient, Version
    from .exceptions import (
        DockerException,
        ObservationCancelled,
        ObservationLimitError,
        ObservationTimeout,
        StreamBufferLimitError,
    )
    from .inventory import (
        InspectionPolicy,
        InventoryKind,
        InventoryPayload,
        InventoryRecord,
        InventoryRequest,
        InventoryResource,
        InventorySnapshot,
        capture_inventory,
    )

    # alias
    docker = DockerClient(client_type="docker")

_EXPORTS: Final = {
    "Builder": "pywhales.components.buildx.cli_wrapper",
    "CancelToken": "pywhales._observation",
    "ClientNotFoundError": "pywhales.client_config",
    "Config": "pywhales.components.config.cli_wrapper",
    "Container": "pywhales.components.container.cli_wrapper",
    "ContainerStats": "pywhales.components.container.cli_wrapper",
    "Context": "pywhales.components.context.cli_wrapper",
    "DockerClient": "pywhales.docker_client",
    "DockerContextConfig": "pywhales.components.context.cli_wrapper",
    "DockerContextConfigDict": "pywhales.components.context.cli_wrapper",
    "DockerException": "pywhales.exceptions",
    "Image": "pywhales.components.image.cli_wrapper",
    "InspectionPolicy": "pywhales.inventory",
    "InventoryKind": "pywhales.inventory",
    "InventoryPayload": "pywhales.inventory",
    "InventoryRecord": "pywhales.inventory",
    "InventoryRequest": "pywhales.inventory",
    "InventoryResource": "pywhales.inventory",
    "InventorySnapshot": "pywhales.inventory",
    "KubernetesContextConfig": "pywhales.components.context.cli_wrapper",
    "Network": "pywhales.components.network.cli_wrapper",
    "Node": "pywhales.components.node.cli_wrapper",
    "ObservationCancelled": "pywhales.exceptions",
    "ObservationLimitError": "pywhales.exceptions",
    "ObservationTimeout": "pywhales.exceptions",
    "Plugin": "pywhales.components.plugin.cli_wrapper",
    "Secret": "pywhales.components.secret.cli_wrapper",
    "Service": "pywhales.components.service.cli_wrapper",
    "Stack": "pywhales.components.stack.cli_wrapper",
    "StreamBufferLimitError": "pywhales.exceptions",
    "SystemInfo": "pywhales.components.system.cli_wrapper",
    "Task": "pywhales.components.task.cli_wrapper",
    "Version": "pywhales.docker_client",
    "Volume": "pywhales.components.volume.cli_wrapper",
    "capture_inventory": "pywhales.inventory",
    "observation": "pywhales._observation",
}
"""Public names that are not submodules, with the module that defines each."""

_SUBMODULES: Final = frozenset({"docker_client", "enums"})
"""Public submodules, imported whole on first access."""

_DOCKER: Final = Lock()

__all__ = [
    "Builder",
    "CancelToken",
    "ClientNotFoundError",
    "Config",
    "Container",
    "ContainerStats",
    "Context",
    "DockerClient",
    "DockerContextConfig",
    "DockerContextConfigDict",
    "DockerException",
    "Image",
    "InspectionPolicy",
    "InventoryKind",
    "InventoryPayload",
    "InventoryRecord",
    "InventoryRequest",
    "InventoryResource",
    "InventorySnapshot",
    "KubernetesContextConfig",
    "Network",
    "Node",
    "ObservationCancelled",
    "ObservationLimitError",
    "ObservationTimeout",
    "Plugin",
    "Secret",
    "Service",
    "Stack",
    "StreamBufferLimitError",
    "SystemInfo",
    "Task",
    "Version",
    "Volume",
    "capture_inventory",
    "enums",
    "observation",
]


def __dir__() -> list[str]:
    """List the public names, including those not imported yet.

    Returns:
        Sorted module attributes, the public exports and the shared ``docker``
        client.
    """
    return sorted({*globals(), *_EXPORTS, *_SUBMODULES, "docker"})


if not TYPE_CHECKING:

    def __getattr__(name: str) -> object:
        """Import the module behind a public name, or build ``docker``, on first read.

        The value is stored on this module, so Python calls this once per name.
        Imports run one at a time, even when threads read different names, and
        building the shared client constructs it without looking up the
        executable or contacting a daemon, once even when threads race.

        Args:
            name: Attribute being read.

        Returns:
            The exported object, public submodule or shared client.

        Raises:
            AttributeError: If ``name`` is not a public name.
        """
        if name == "docker":
            client = import_lazily(f"{__name__}.docker_client").DockerClient
            with _DOCKER:
                if "docker" not in globals():
                    globals()["docker"] = client(client_type="docker")
                return globals()["docker"]
        if name in _SUBMODULES:
            value = import_lazily(f"{__name__}.{name}")
        elif (module := _EXPORTS.get(name)) is not None:
            value = getattr(import_lazily(module), name)
        else:
            raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
        globals()[name] = value
        return value
