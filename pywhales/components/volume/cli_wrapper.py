"""Daemon-volume handles and filesystem transfers using temporary Docker resources."""

from __future__ import annotations

import builtins
import posixpath
import tempfile
from collections.abc import Iterable, Mapping
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from types import MappingProxyType, TracebackType
from typing import (
    Final,
    Literal,
    Self,
    overload,
    override,
)

from pydantic import JsonValue

import pywhales.components.buildx.cli_wrapper
import pywhales.components.container.cli_wrapper
import pywhales.components.image.cli_wrapper
from pywhales._execution_policy import execution_timeout
from pywhales.client_config import (
    _NOT_LOADED,
    ClientConfig,
    Command,
    DockerCLICaller,
    ParsingError,
    ReloadableObjectFromJson,
)
from pywhales.components._cleanup import resource_cleanup
from pywhales.components._hydration import hydrate_handles, release_pins
from pywhales.components.volume.models import VolumeInspectResult
from pywhales.enums import ResourceScope, ResourceScopeInput
from pywhales.exceptions import NoSuchContainer, NoSuchImage, NoSuchVolume
from pywhales.test_utils import random_name
from pywhales.utils import (
    ValidPath,
    format_csv_fields_for_cli,
    run,
    to_list,
    validate_operands,
    validate_timeout,
)

type VolumeListFilter = (
    tuple[Literal["driver"], str]
    | tuple[Literal["opt"], str]
    | tuple[Literal["label"], str]
    | tuple[Literal["label!"], str]
    | tuple[Literal["name"], str]
    | tuple[Literal["scope"], ResourceScopeInput]
    | tuple[Literal["after", "since"], str]
    | tuple[Literal["until"], str]
    | tuple[Literal["dangling"], str]
)
type VolumeAvailability = Literal["active", "pause", "drain"]

_COPY_TARGET: Final = "/volume"


def _copy_mount(volume: Volume | str) -> str:
    """Return the helper's quoted `type=volume` mount for a volume name.

    Raises:
        ValueError: If the name is empty, starts with `/`, the form of a host
            path rather than a volume name, or starts with `-`.
    """
    name = str(volume)
    validate_operands(name)
    if not name or name.startswith("/"):
        raise ValueError("A volume copy endpoint must name a volume, not a path")
    return format_csv_fields_for_cli(
        {"type": "volume", "source": name, "target": _COPY_TARGET}
    )


def _path_in_volume(path: ValidPath) -> str:
    """Join a path below the helper's mount, keeping `''`, `.` and `/.` forms.

    Raises:
        ValueError: If the path normalizes outside the mounted volume.
    """
    joined = posixpath.join(
        _COPY_TARGET, path.as_posix() if isinstance(path, Path) else path
    )
    normalized = posixpath.normpath(joined)
    if normalized != _COPY_TARGET and not normalized.startswith(f"{_COPY_TARGET}/"):
        raise ValueError("A path inside a volume must stay within the volume")
    return joined


class Volume(ReloadableObjectFromJson[VolumeInspectResult]):
    """Reloadable Docker volume identified by name.

    Context-manager exit attempts removal, ignoring an already absent volume.
    Other cleanup failures are grouped with any active body exception.
    """

    def __init__(
        self, client_config: ClientConfig, reference: str, is_immutable_id: bool = False
    ) -> None:
        super().__init__(client_config, "name", reference, is_immutable_id)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        with resource_cleanup(exc_val, "Volume body and cleanup both failed"):
            try:
                self.remove()
            except NoSuchVolume:
                return

    @override
    def _fetch_inspect_result_json(self, reference: str) -> dict[str, JsonValue]:
        json_str = run([*self.docker_cmd, "volume", "inspect", reference])
        return self._parse_single_inspect_json(json_str)

    @override
    def _parse_json_object(
        self, json_object: dict[str, JsonValue]
    ) -> VolumeInspectResult:
        return VolumeInspectResult.model_validate(json_object)

    @property
    def name(self) -> str:
        return self._get_immutable_id()

    @property
    def driver(self) -> str | None:
        return self._get_inspect_result().driver

    @property
    def mountpoint(self) -> Path | None:
        return self._get_inspect_result().mountpoint

    @property
    def created_at(self) -> datetime | None:
        return self._get_inspect_result().created_at

    @property
    def status(self) -> dict[str, JsonValue] | None:
        return self._get_inspect_result().status

    @property
    def labels(self) -> dict[str, str] | None:
        return self._get_inspect_result().labels

    @property
    def scope(self) -> ResourceScope | str | None:
        return self._get_inspect_result().scope

    @property
    def options(self) -> dict[str, str] | None:
        return self._get_inspect_result().options

    @override
    def __repr__(self) -> str:
        name = getattr(self, "_immutable_id", None)
        snapshot = self._held_inspect_result()
        driver = snapshot.driver if snapshot is not None else _NOT_LOADED
        return f"pywhales.Volume(name='{name}', driver={driver})"

    def remove(self, *, force: bool = False) -> None:
        """Remove this volume through the configured Docker CLI.

        Args:
            force: Pass `--force` to Docker's removal command.
        """
        VolumeCLI(self.client_config).remove(self, force=force)

    def update(
        self,
        *,
        availability: VolumeAvailability,
        timeout: float | None = None,
    ) -> None:
        """Update this cluster volume.

        See [`docker.volume.update`](../sub-commands/volume.md#update) for
        information about the arguments.
        """
        VolumeCLI(self.client_config).update(
            self, availability=availability, timeout=timeout
        )

    def clone(
        self,
        new_volume_name: str | None = None,
        driver: str | None = None,
        labels: Mapping[str, str] = MappingProxyType({}),
        options: Mapping[str, str] = MappingProxyType({}),
        *,
        timeout: float | None = None,
    ) -> Volume:
        """Copy this volume's contents into a new or existing destination volume.

        See the [`docker.volume.clone`](../sub-commands/volume.md#clone) command for
        information about the arguments.
        """
        return VolumeCLI(self.client_config).clone(
            self, new_volume_name, driver, labels, options, timeout=timeout
        )

    def exists(self) -> bool:
        """Return whether this volume can still be inspected."""
        return VolumeCLI(self.client_config).exists(self.name)


ValidVolume = Volume | str
VolumePath = tuple[Volume | str, ValidPath]


class VolumeCLI(DockerCLICaller):
    """Volume commands whose copy helpers additionally require Buildx support."""

    def create(
        self,
        volume_name: str | None = None,
        driver: str | None = None,
        labels: Mapping[str, str] = MappingProxyType({}),
        options: Mapping[str, str] = MappingProxyType({}),
        *,
        type: Literal["mount", "block"] | None = None,
        scope: Literal["single", "multi"] | None = None,
        sharing: Literal["none", "readonly", "onewriter", "all"] | None = None,
        availability: VolumeAvailability | None = None,
        group: str | None = None,
        secrets: Mapping[str, str] = MappingProxyType({}),
        limit_bytes: int | str | None = None,
        required_bytes: int | str | None = None,
        topology_preferred: Iterable[str] = (),
        topology_required: Iterable[str] = (),
    ) -> Volume:
        """Create a Docker volume.

        Any of the keyword-only options makes Docker create a Swarm cluster
        volume, which needs a Swarm manager and a cluster volume plugin.

        Args:
            volume_name: Requested name, or None to let Docker generate one.
            driver: Volume driver, or None to use Docker's default.
            labels: Metadata labels; the default adds none.
            options: Driver-specific options; the default adds none.
            type: Cluster volume access type, `"mount"` or `"block"`.
            scope: Cluster volume access scope, `"single"` or `"multi"`.
            sharing: Cluster volume access sharing: `"none"`, `"readonly"`,
                `"onewriter"` or `"all"`.
            availability: Cluster volume availability: `"active"`, `"pause"` or
                `"drain"`.
            group: Cluster volume group.
            secrets: Cluster volume secrets, sent as repeated `--secret key=value`
                with the value naming a Swarm secret; the default adds none.
            limit_bytes: Minimum size in bytes, as an integer or a Docker size
                such as `"1g"`. Zero is sent; None omits the option.
            required_bytes: Maximum size in bytes, in the same forms as
                `limit_bytes`.
            topology_preferred: Topologies the volume is preferred in, one
                `segment=value[,segment=value]` string per repeated option; the
                default adds none.
            topology_required: Topologies the volume must be accessible from, in
                the same form as `topology_preferred`.

        Returns:
            A handle keyed by the volume name Docker printed, with no lookup:
            its first property read or `reload()` inspects the volume.

        Raises:
            ValueError: `volume_name` starts with `-`. Nothing is launched.
        """
        if volume_name is not None:
            validate_operands(volume_name)
        full_cmd = Command([*self.docker_cmd, "volume", "create"])

        full_cmd.add_simple_arg("--driver", driver)
        for key, value in labels.items():
            full_cmd += ["--label", f"{key}={value}"]
        for key, value in options.items():
            full_cmd += ["--opt", f"{key}={value}"]
        full_cmd.add_simple_arg("--availability", availability)
        full_cmd.add_simple_arg("--group", group)
        full_cmd.add_simple_arg("--limit-bytes", limit_bytes)
        full_cmd.add_simple_arg("--required-bytes", required_bytes)
        full_cmd.add_simple_arg("--scope", scope)
        full_cmd.add_args_mapping("--secret", secrets)
        full_cmd.add_simple_arg("--sharing", sharing)
        full_cmd.add_args_iterable_or_single("--topology-preferred", topology_preferred)
        full_cmd.add_args_iterable_or_single("--topology-required", topology_required)
        full_cmd.add_simple_arg("--type", type)

        if volume_name is not None:
            full_cmd.append(volume_name)

        return Volume(self.client_config, run(full_cmd), is_immutable_id=True)

    @overload
    def inspect(self, x: str) -> Volume: ...

    @overload
    def inspect(self, x: Iterable[str]) -> builtins.list[Volume]: ...

    def inspect(self, x: str | Iterable[str]) -> Volume | builtins.list[Volume]:
        """Inspect one or more Docker volumes by name.

        Args:
            x: One volume name or an iterable of names. An empty iterable returns
                without invoking the CLI.

        Returns:
            One handle for a string, otherwise handles in request order with
            duplicates retained as distinct handles.

        Raises:
            ValueError: A name starts with `-`. Nothing is launched.
            ParsingError: If a batch response has invalid shape, inconsistent
                duplicate snapshots, or names that do not match the requests.
        """
        if isinstance(x, str):
            validate_operands(x)
            return Volume(self.client_config, x)
        references = list(x)
        validate_operands(references)
        if not references:
            return []
        json_str = run([*self.docker_cmd, "volume", "inspect", *references])
        parser = Volume(self.client_config, references[0], is_immutable_id=True)
        snapshots = parser._parse_inspect_results(json_str, references)
        volumes = []
        for reference, snapshot in zip(references, snapshots, strict=True):
            if snapshot.name is None or snapshot.name != reference:
                raise ParsingError(
                    f"Volume inspect identity does not match {reference!r}"
                    if self.client_config.raw_diagnostics
                    else "Volume inspect identity does not match the requested reference"
                )
            volume = Volume(self.client_config, snapshot.name, is_immutable_id=True)
            volume._set_inspect_result(snapshot)
            volumes.append(volume)
        return volumes

    def exists(self, x: str) -> bool:
        """Return whether a volume can be inspected.

        Args:
            x: Volume name to inspect.

        Returns:
            False when Docker reports NoSuchVolume; True on successful inspection.
            Other inspection failures propagate.
        """
        try:
            self.inspect(x)
        except NoSuchVolume:
            return False
        else:
            return True

    def list(
        self,
        filters: Iterable[VolumeListFilter] = (),
        *,
        hydrate: bool = False,
        cluster: bool = False,
    ) -> builtins.list[Volume]:
        """List Docker volumes.

        Args:
            filters: See the [Docker documentation page about filtering
                ](https://docs.docker.com/engine/reference/commandline/volume_ls/#filtering).
                An example `filters=[("dangling", "true"), ("driver", "local")]`.
            hydrate: If `True`, inspect the listed names in bounded batches, so
                a listing costs one launch plus one per chunk and reading
                properties costs none. Snapshots stay pinned until `reload()`
                or a mutating call on the handle, and volumes that vanish
                before their inspect are omitted. If `False`, each handle
                inspects lazily on first property access.
            cluster: List only Swarm cluster volumes (`--cluster`).

        Returns:
            Volume handles in CLI output order.

        Raises:
            ParsingError: A hydration response is malformed or does not match
                the listed names.
        """
        if isinstance(filters, Mapping):
            raise TypeError("filters must be an iterable of pairs, not a mapping")
        full_cmd = Command([*self.docker_cmd, "volume", "list", "--quiet"])
        full_cmd.add_flag("--cluster", cluster)
        full_cmd.add_args_iterable(
            "--filter", (f"{key}={value}" for key, value in filters)
        )

        volumes_names = run(full_cmd).splitlines()

        volumes = [
            Volume(self.client_config, x, is_immutable_id=True) for x in volumes_names
        ]
        if not hydrate:
            return volumes
        command = [*self.docker_cmd, "volume", "inspect"]
        return hydrate_handles(
            volumes,
            command,
            lambda names: run([*command, *names]),
            NoSuchVolume,
        )

    def prune(
        self,
        filters: Iterable[VolumeListFilter] = (),
        all: bool = False,
        *,
        timeout: float | None = None,
    ) -> None:
        """Remove unused Docker volumes without a confirmation prompt.

        Args:
            filters: See the [Docker documentation page about filtering
                ](https://docs.docker.com/engine/reference/commandline/volume_ls/#filtering).
                An example `filters=[("dangling", "true"), ("driver", "local")]`.
            all: Remove all unused volumes, not just anonymous ones.
            timeout: Positive finite seconds from local CLI launch; `None` inherits
                the client default. Expiry cannot undo daemon-side removal.
        """
        validate_timeout(timeout)
        if isinstance(filters, Mapping):
            raise TypeError("filters must be an iterable of pairs, not a mapping")
        full_cmd = Command([*self.docker_cmd, "volume", "prune", "--force"])
        full_cmd.add_flag("--all", all)
        full_cmd.add_args_iterable(
            "--filter", (f"{key}={value}" for key, value in filters)
        )

        run(full_cmd, timeout=timeout)

    def remove(
        self, x: ValidVolume | Iterable[ValidVolume], *, force: bool = False
    ) -> None:
        """Remove one or more volumes.

        Args:
            x: A volume or an iterable of volumes. An empty selection means
                nothing is done.
            force: Pass `--force` to Docker's removal command.
        """
        volumes = to_list(x)
        validate_operands(volumes)
        if not volumes:
            return
        full_cmd = Command([*self.docker_cmd, "volume", "remove"])
        full_cmd.add_flag("--force", force)
        for v in volumes:
            full_cmd.append(str(v))

        try:
            run(full_cmd)
        finally:
            release_pins(volumes)

    def update(
        self,
        volume: ValidVolume,
        *,
        availability: VolumeAvailability,
        timeout: float | None = None,
    ) -> None:
        """Update a cluster volume.

        Docker accepts this only for Swarm cluster volumes. The call blocks until
        the CLI exits and any pin on a supplied handle is released afterwards,
        even on failure.

        Args:
            volume: Volume name or handle.
            availability: New availability: `"active"`, `"pause"` or `"drain"`.
            timeout: Positive finite seconds from local CLI launch; `None` inherits
                the client default. Expiry cannot undo a daemon-side update.

        Raises:
            ValueError: `timeout` is not positive and finite, or the volume
                starts with `-`.
            DockerTimeout: The local CLI exceeds its deadline.
        """
        validate_timeout(timeout)
        validate_operands(volume)
        full_cmd = Command([*self.docker_cmd, "volume", "update"])
        full_cmd.add_simple_arg("--availability", availability)
        full_cmd.append(str(volume))
        try:
            run(full_cmd, timeout=timeout)
        finally:
            release_pins([volume])

    def clone(
        self,
        source: ValidVolume,
        new_volume_name: str | None = None,
        driver: str | None = None,
        labels: Mapping[str, str] = MappingProxyType({}),
        options: Mapping[str, str] = MappingProxyType({}),
        *,
        timeout: float | None = None,
    ) -> Volume:
        """Copy a volume's data into a newly created or existing named volume.

        Data passes through a temporary directory on the Python host using two
        copy operations. Buildx and the selected Docker daemon are required.
        A failure does not remove the destination volume.

        Args:
            source: Source volume name or handle.
            new_volume_name: Destination name, or None to let Docker generate one.
            driver: Destination volume driver, or None to use Docker's default.
            labels: Destination metadata labels; the default adds none.
            options: Destination driver options; the default adds none.
            timeout: Positive finite seconds per local CLI launch across the
                destination creation and both copies, or `None` to inherit
                the configured default. Validated before any launch.

        Returns:
            The destination volume handle after both copies complete.

        Raises:
            ValueError: `timeout` is not positive and finite, or the source is
                empty or starts with `/` or `-`. Nothing is created.
            DockerTimeout: A local CLI launch exceeds its deadline.
        """
        validate_timeout(timeout)
        _copy_mount(source)
        with execution_timeout(self.client_config, timeout):
            new_volume = self.create(new_volume_name, driver, labels, options)
            with tempfile.TemporaryDirectory() as temp_dir:
                self.copy((source, "."), temp_dir, timeout=timeout)
                self.copy(str(temp_dir) + "/.", (new_volume, ""), timeout=timeout)
        return new_volume

    def copy(
        self,
        source: ValidPath | VolumePath,
        destination: ValidPath | VolumePath,
        *,
        timeout: float | None = None,
    ) -> None:
        """Copy files/folders between a volume and the local filesystem.

        This builds a temporary image with Buildx and creates a container mounting
        the volume with `--mount type=volume`, so the name is never a bind. The
        helper container and image are removed on success and on failure; if
        removal also fails, both errors are kept in a `BaseExceptionGroup`. Use
        one volume endpoint and one local endpoint, with the local path resolved
        on the Python host.

        Args:
            source: If `source` is a directory/file inside a Docker volume,
                a tuple `(my_volume, path_in_volume)` must be provided. The volume
                can be a `pywhales.Volume` or a volume name as `str`. The path
                can be a `pathlib.Path` or a `str`. If `source` is  a local directory,
                a `pathlib.Path` or `str` should be provided. End the source path with
                `/.` if you want to copy the directory content in another directory.
            destination: Destination path, using the same endpoint notation.
            timeout: Positive finite seconds per local CLI launch across the
                image build, helper container creation, copy, and removals, or
                `None` to inherit the configured default. Validated before any
                launch.

        Raises:
            ValueError: If neither endpoint is a volume/path tuple, `timeout` is
                not positive and finite, the volume name is empty or starts with
                `/` or `-`, or the path in the volume normalizes outside it. These are
                checked before the helper image is built.
            DockerTimeout: A local CLI launch exceeds its deadline.
        """
        validate_timeout(timeout)
        if isinstance(source, tuple):
            mount = _copy_mount(source[0])
            path_in_volume = _path_in_volume(source[1])
        elif isinstance(destination, tuple):
            mount = _copy_mount(destination[0])
            path_in_volume = _path_in_volume(destination[1])
        else:
            raise ValueError("source or destination should be a tuple.")

        images = pywhales.components.image.cli_wrapper.ImageCLI(self.client_config)
        containers = pywhales.components.container.cli_wrapper.ContainerCLI(
            self.client_config
        )
        buildx = pywhales.components.buildx.cli_wrapper.BuildxCLI(self.client_config)
        image_name = random_name()
        container_name = random_name()
        failure: BaseException | None = None
        with execution_timeout(self.client_config, timeout):
            try:
                with tempfile.TemporaryDirectory() as temp_dir:
                    temp_dir = Path(temp_dir)
                    content = "FROM scratch\nCOPY Dockerfile /\nCMD /Dockerfile"
                    (temp_dir / "Dockerfile").write_text(content)
                    dummy_image = buildx.build(
                        temp_dir,
                        tags=image_name,
                        progress=False,
                        load=True,
                        timeout=timeout,
                    )
                assert isinstance(
                    dummy_image, pywhales.components.image.cli_wrapper.Image
                )
                try:
                    dummy_container = containers.create(
                        dummy_image,
                        name=container_name,
                        mounts=[[mount]],
                    )
                    if isinstance(source, tuple):
                        target = (
                            (str(destination[0]), destination[1])
                            if isinstance(destination, tuple)
                            else destination
                        )
                        containers.copy(
                            (dummy_container, path_in_volume),
                            target,
                            timeout=timeout,
                        )
                    else:
                        containers.copy(
                            source,
                            (dummy_container, path_in_volume),
                            timeout=timeout,
                        )
                except BaseException as error:
                    failure = error
                    raise
                finally:
                    with (
                        resource_cleanup(
                            failure, "Volume copy and helper container cleanup failed"
                        ),
                        suppress(NoSuchContainer),
                    ):
                        containers.remove(container_name)
            except BaseException as error:
                failure = error
                raise
            finally:
                with (
                    resource_cleanup(
                        failure, "Volume copy and helper image cleanup failed"
                    ),
                    suppress(NoSuchImage),
                ):
                    images.remove(image_name)


VolumeDefinition = (
    tuple[Volume | ValidPath, ValidPath] | tuple[Volume | ValidPath, ValidPath, str]
)
