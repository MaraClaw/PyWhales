"""Network handles and Docker CLI operations against the selected daemon."""

from __future__ import annotations

import builtins
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from types import MappingProxyType, TracebackType
from typing import (
    Literal,
    Self,
    overload,
    override,
)

from pydantic import JsonValue

import pywhales.components.container.cli_wrapper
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
from pywhales.components.network._create_options import create_options
from pywhales.components.network.models import (
    NetworkContainer,
    NetworkInspectResult,
    NetworkIPAM,
    NetworkIPAMPool,
)
from pywhales.enums import ResourceScope, ResourceScopeInput
from pywhales.exceptions import NoSuchNetwork
from pywhales.utils import (
    format_mapping_for_cli,
    run,
    to_list,
    validate_operands,
    validate_timeout,
)

type NetworkListFilter = (
    tuple[Literal["driver"], str]
    | tuple[Literal["id"], str]
    | tuple[Literal["label"], str]
    | tuple[Literal["label!"], str]
    | tuple[Literal["name"], str]
    | tuple[Literal["scope"], ResourceScopeInput]
    | tuple[Literal["type"], Literal["custom", "builtin"]]
    | tuple[Literal["until"], str]
    | tuple[Literal["dangling"], str]
)


class Network(ReloadableObjectFromJson[NetworkInspectResult]):
    """Reloadable network handle retaining its originating client settings.

    Context-manager exit attempts removal, ignoring an already absent network.
    Other cleanup failures are grouped with any active body exception.
    """

    def __init__(
        self, client_config: ClientConfig, reference: str, is_immutable_id: bool = False
    ) -> None:
        super().__init__(client_config, "id", reference, is_immutable_id)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        with resource_cleanup(exc_val, "Network body and cleanup both failed"):
            try:
                self.remove()
            except NoSuchNetwork:
                return

    @override
    def _fetch_inspect_result_json(self, reference: str) -> dict[str, JsonValue]:
        json_str = run([*self.docker_cmd, "network", "inspect", reference])
        return self._parse_single_inspect_json(json_str)

    @override
    def _parse_json_object(
        self, json_object: dict[str, JsonValue]
    ) -> NetworkInspectResult:
        return NetworkInspectResult.model_validate(json_object)

    @property
    def name(self) -> str | None:
        return self._get_inspect_result().name

    @property
    def id(self) -> str:
        return self._get_immutable_id()

    @property
    def created(self) -> datetime | None:
        return self._get_inspect_result().created

    @property
    def scope(self) -> ResourceScope | str | None:
        return self._get_inspect_result().scope

    @property
    def driver(self) -> str | None:
        return self._get_inspect_result().driver

    @property
    def enable_ipv6(self) -> bool | None:
        return self._get_inspect_result().enable_ipv6

    @property
    def ipam(self) -> NetworkIPAM | None:
        return self._get_inspect_result().ipam

    @property
    def internal(self) -> bool | None:
        return self._get_inspect_result().internal

    @property
    def attachable(self) -> bool | None:
        return self._get_inspect_result().attachable

    @property
    def ingress(self) -> bool | None:
        return self._get_inspect_result().ingress

    @property
    def containers(self) -> dict[str, NetworkContainer] | None:
        return self._get_inspect_result().containers

    @property
    def options(self) -> dict[str, JsonValue] | None:
        return self._get_inspect_result().options

    @property
    def labels(self) -> dict[str, str] | None:
        return self._get_inspect_result().labels

    @property
    def config_from(self) -> dict[str, JsonValue] | None:
        return self._get_inspect_result().config_from

    @property
    def config_only(self) -> bool | None:
        return self._get_inspect_result().config_only

    @override
    def __repr__(self) -> str:
        identity = getattr(self, "_immutable_id", None)
        short_id = identity[:12] if isinstance(identity, str) else None
        snapshot = self._held_inspect_result()
        name = snapshot.name if snapshot is not None else _NOT_LOADED
        return f"pywhales.Network(id='{short_id}', name={name})"

    def exists(self) -> bool:
        """Return whether this network can still be inspected."""
        return NetworkCLI(self.client_config).exists(self.id)

    def remove(self, *, force: bool = False) -> None:
        """Remove this Docker network.

        A context manager attempts this removal even if its body raises.

        Args:
            force: Pass `--force`, so Docker doesn't report an error when the
                network doesn't exist.
        """
        NetworkCLI(self.client_config).remove(self, force=force)


ValidNetwork = Network | str


class NetworkCLI(DockerCLICaller):
    """Daemon network commands retaining the originating client configuration."""

    def connect(
        self,
        network: ValidNetwork,
        container: pywhales.components.container.cli_wrapper.ValidContainer,
        alias: str | None = None,
        driver_options: Sequence[str] = (),
        ip: str | None = None,
        ip6: str | None = None,
        links: Sequence[pywhales.components.container.cli_wrapper.ValidContainer] = (),
        *,
        gw_priority: int | None = None,
        link_local_ips: Iterable[str] = (),
    ) -> None:
        """Connect a container to a network.

        Args:
            network: The network to connect to
            container: The container to connect
            alias: Network-scoped alias, or None to omit it.
            driver_options: Driver options for the network
            ip: IPv4 address, or None to let Docker choose.
            ip6: IPv6 address, or None to let Docker choose.
            links: Add links to other containers
            gw_priority: Gateway priority for this attachment; the highest value
                provides the container's default gateway and negative values are
                allowed. None omits the option, while zero is sent.
            link_local_ips: Link-local addresses to add to the container; the
                default adds none.

        Raises:
            ValueError: The network or container starts with `-`. Nothing is
                launched.
        """
        validate_operands([network, container])
        full_cmd = Command([*self.docker_cmd, "network", "connect"])
        full_cmd.add_simple_arg("--alias", alias)
        full_cmd.add_args_iterable_or_single("--driver-opt", driver_options)
        full_cmd.add_simple_arg("--gw-priority", gw_priority)
        full_cmd.add_simple_arg("--ip", ip)
        full_cmd.add_simple_arg("--ip6", ip6)
        full_cmd.add_args_iterable_or_single("--link", links)
        full_cmd.add_args_iterable_or_single("--link-local-ip", link_local_ips)
        full_cmd += [network, container]
        try:
            run(full_cmd)
        finally:
            release_pins([network, container])

    def create(
        self,
        name: str,
        attachable: bool = False,
        driver: str | None = None,
        gateway: str | None = None,
        subnet: str | None = None,
        labels: Mapping[str, str] = MappingProxyType({}),
        options: Sequence[str] = (),
        *,
        internal: bool | None = None,
        enable_ipv6: bool | None = None,
        ipam_driver: str | None = None,
        ipam_options: Mapping[str, str | int] | None = None,
        ipam_pools: Sequence[NetworkIPAMPool] | None = None,
        config_from: str | None = None,
        config_only: bool = False,
        ingress: bool = False,
        ipv4: bool | None = None,
        scope: Literal["local", "swarm"] | None = None,
    ) -> Network:
        """Create a Docker network.

        Args:
            name: Name for the network.
            attachable: Allow manually started containers to attach.
            driver: Network driver, or None to use Docker's default.
            gateway: Gateway address, or None to let Docker choose.
            subnet: Subnet in CIDR notation, or None to let Docker choose.
            labels: Metadata labels; the default adds none.
            options: Driver-specific key=value options; the default adds none.
            internal: Set internal mode explicitly, or omit when None.
            enable_ipv6: Set IPv6 explicitly, or omit when None.
            ipam_driver: IPAM driver, or None for Docker's default.
            ipam_options: IPAM driver options; None adds none.
            ipam_pools: Ordered pools; cannot be combined with gateway or subnet.
            config_from: Name of the configuration-only network from which the
                new network copies its configuration; None adds none. Docker
                resolves only the name, not the ID or a handle.
            config_only: Create a configuration-only network.
            ingress: Create a Swarm routing-mesh network.
            ipv4: Enable IPv4 address assignment (`--ipv4`), disable it
                (`--ipv4=false`), or omit the option when None.
            scope: Network scope, `"local"` or `"swarm"`; None lets Docker choose.

        Returns:
            A handle to the created network without an initial inspect call.

        Raises:
            ValueError: For conflicting or ambiguous pool settings, invalid
                mapping keys, pool address values that expand as CSV, a scope
                other than `"local"` or `"swarm"`, or a name starting with `-`.
            TypeError: For malformed option structures or boolean values.
        """
        validate_operands(name)
        extra_options = create_options(
            gateway=gateway,
            subnet=subnet,
            internal=internal,
            ipv4=ipv4,
            enable_ipv6=enable_ipv6,
            scope=scope,
            ipam_driver=ipam_driver,
            ipam_options=ipam_options,
            ipam_pools=ipam_pools,
        )
        full_cmd = Command([*self.docker_cmd, "network", "create"])
        full_cmd.add_flag("--attachable", attachable)
        full_cmd.add_simple_arg("--config-from", config_from)
        full_cmd.add_flag("--config-only", config_only)
        full_cmd.add_simple_arg("--driver", driver)
        full_cmd.add_simple_arg("--gateway", gateway)
        full_cmd.add_flag("--ingress", ingress)
        full_cmd.add_simple_arg("--subnet", subnet)
        full_cmd.add_args_iterable_or_single("--label", format_mapping_for_cli(labels))
        full_cmd.add_args_iterable_or_single("--opt", options)
        full_cmd.extend(extra_options)
        full_cmd.append(name)
        return Network(self.client_config, run(full_cmd), is_immutable_id=True)

    def disconnect(
        self,
        network: ValidNetwork,
        container: pywhales.components.container.cli_wrapper.ValidContainer,
        force: bool = False,
    ) -> None:
        """Disconnect a container from a network.

        Args:
            network: The name of the network.
            container: The container to disconnect.
            force: Force Docker to disconnect the container when True.

        Raises:
            ValueError: The network or container starts with `-`. Nothing is
                launched.
        """
        validate_operands([network, container])
        full_cmd = Command([*self.docker_cmd, "network", "disconnect"])
        full_cmd.add_flag("--force", force)
        full_cmd += [network, container]
        try:
            run(full_cmd)
        finally:
            release_pins([network, container])

    def exists(
        self,
        network: ValidNetwork,
    ) -> bool:
        """Return whether a network can be inspected.

        Args:
            network: Network name, ID, or handle to inspect.

        Returns:
            False when Docker reports NoSuchNetwork; True on successful inspection.
            Other inspection failures propagate.
        """
        try:
            self.inspect(str(network))
        except NoSuchNetwork:
            return False
        else:
            return True

    @overload
    def inspect(self, x: str, *, verbose: Literal[False] = ...) -> Network: ...

    @overload
    def inspect(
        self, x: Iterable[str], *, verbose: Literal[False] = ...
    ) -> builtins.list[Network]: ...

    @overload
    def inspect(self, x: str | Iterable[str], *, verbose: Literal[True]) -> str: ...

    def inspect(
        self, x: str | Iterable[str], *, verbose: bool = False
    ) -> Network | builtins.list[Network] | str:
        """Inspect one or more networks by name or ID.

        Args:
            x: One name or ID, or an iterable of references. An empty iterable
                returns without invoking the CLI.
            verbose: Return the raw `--verbose` diagnostic text from one launch
                for every reference, instead of handles. The text is JSON and is
                returned unparsed; it never seeds or pins any handle's cache.

        Returns:
            With `verbose=True`, the CLI output as `str`, or `""` for an empty
            iterable. Otherwise one handle for a string, or handles in request
            order with duplicates retained as distinct handles.

        Raises:
            ValueError: A reference starts with `-`. Nothing is launched.
            ParsingError: If a batch response has invalid shape, inconsistent
                duplicate snapshots, or identities that do not match the requests.
        """
        if verbose:
            references = [x] if isinstance(x, str) else list(x)
            validate_operands(references)
            if not references:
                return ""
            return run(
                [*self.docker_cmd, "network", "inspect", "--verbose", *references]
            )
        if isinstance(x, str):
            validate_operands(x)
            return Network(self.client_config, x)
        references = list(x)
        validate_operands(references)
        if not references:
            return []
        json_str = run([*self.docker_cmd, "network", "inspect", *references])
        parser = Network(self.client_config, references[0], is_immutable_id=True)
        snapshots = parser._parse_inspect_results(json_str, references)
        networks = []
        for reference, snapshot in zip(references, snapshots, strict=True):
            if snapshot.id is None or not (
                reference
                and (snapshot.id.startswith(reference) or snapshot.name == reference)
            ):
                raise ParsingError(
                    f"Network inspect identity does not match {reference!r}"
                    if self.client_config.raw_diagnostics
                    else "Network inspect identity does not match the requested reference"
                )
            network = Network(self.client_config, snapshot.id, is_immutable_id=True)
            network._set_inspect_result(snapshot)
            networks.append(network)
        return networks

    def list(
        self, filters: Iterable[NetworkListFilter] = (), *, hydrate: bool = False
    ) -> builtins.list[Network]:
        """List all the networks available.

        Args:
            filters: Docker filter pairs; the default selects all networks.
            hydrate: If `True`, inspect the listed full IDs in bounded batches,
                so a listing costs one launch plus one per chunk and reading
                properties costs none. Snapshots stay pinned until `reload()`
                or a mutating call on the handle, and networks that vanish
                before their inspect are omitted. If `False`, each handle
                inspects lazily on first property access.

        Returns:
            Network handles in CLI output order.

        Raises:
            ParsingError: A hydration response is malformed or does not match
                the listed IDs.
        """
        if isinstance(filters, Mapping):
            raise TypeError("filters must be an iterable of pairs, not a mapping")
        full_cmd = Command([*self.docker_cmd, "network", "ls", "--no-trunc", "--quiet"])
        full_cmd.add_args_iterable(
            "--filter", (f"{key}={value}" for key, value in filters)
        )

        networks = [
            Network(self.client_config, id_, is_immutable_id=True)
            for id_ in run(full_cmd).splitlines()
        ]
        if not hydrate:
            return networks
        command = [*self.docker_cmd, "network", "inspect"]
        return hydrate_handles(
            networks,
            command,
            lambda ids: run([*command, *ids]),
            NoSuchNetwork,
        )

    def prune(
        self, filters: Iterable[NetworkListFilter] = (), *, timeout: float | None = None
    ) -> None:
        """Remove Docker networks which are not used by any containers.

        Docker's confirmation prompt is bypassed.

        Args:
            filters: Docker filter pairs restricting removal; the default adds no filters.
            timeout: Positive finite seconds from local CLI launch; `None` inherits
                the client default. Expiry cannot undo daemon-side removal.
        """
        validate_timeout(timeout)
        if isinstance(filters, Mapping):
            raise TypeError("filters must be an iterable of pairs, not a mapping")
        full_cmd = Command([*self.docker_cmd, "network", "prune", "--force"])
        full_cmd.add_args_iterable(
            "--filter", (f"{key}={value}" for key, value in filters)
        )
        run(full_cmd, timeout=timeout)

    def remove(
        self, networks: ValidNetwork | Iterable[ValidNetwork], *, force: bool = False
    ) -> None:
        """Remove one or more Docker networks.

        Args:
            networks: Network names, IDs, or handles. An empty selection is a no-op.
            force: Pass `--force`, so Docker doesn't report an error for a network
                that doesn't exist.
        """
        selected = to_list(networks)
        validate_operands(selected)
        if not selected:
            return
        full_cmd = Command([*self.docker_cmd, "network", "remove"])
        full_cmd.add_flag("--force", force)
        full_cmd += selected
        try:
            run(full_cmd)
        finally:
            release_pins(selected)
