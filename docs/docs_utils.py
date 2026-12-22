"""Documentation formatting and opt-in live Docker example providers.

Formatting and default example insertion need no Docker runtime. Calling live
providers requires the CLI and daemon; builders also require Buildx, and Swarm
examples need manager access or permission to initialize an inactive daemon.
Providers can create and remove resources or install a plugin. Use a disposable
daemon; cleanup preserves borrowed state rather than restoring arbitrary changes.
Every live CLI launch is limited to LIVE_COMMAND_TIMEOUT seconds, which doesn't
cancel work the daemon has already accepted.
"""

import tempfile
from collections.abc import Callable, Generator, Sequence
from contextlib import ExitStack, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import replace
from functools import cache, cached_property
from pathlib import Path
from typing import Final, Protocol, override
from uuid import uuid4

from pywhales import (
    Builder,
    Config,
    Container,
    DockerClient,
    Image,
    Network,
    Service,
    Volume,
    docker,
)
from pywhales.exceptions import NoSuchImage
from pywhales.utils import run

# Seconds each live CLI launch may take, a pull or plugin install included.
LIVE_COMMAND_TIMEOUT: Final = 300.0
_EXAMPLE_MARKER: Final = "@INSERT_GENERATED_CODE@"
_OWNER_LABEL: Final = "pywhales.docs.owner"


class DisplayValue(Protocol):
    """String-renderable value for a notebook-style documentation example."""

    @override
    def __str__(self) -> str: ...


class _LiveRun:
    """State the providers of one live run, or of one direct call, share.

    A shared prerequisite is acquired when a provider first asks for it and
    released when the run ends, latest first. Each provider releases whatever
    depends on it before that.

    Attributes:
        ubuntu: Return the run's Ubuntu image, borrowing or pulling it once.
        join_swarm: Ensure Swarm membership, initializing an inactive one once.
    """

    def __init__(self, shared: ExitStack) -> None:
        """Register the shared releases on the given exit stack."""
        self.ubuntu = cache(
            lambda: shared.enter_context(_example_image(self.client, "ubuntu"))
        )
        self.join_swarm = cache(
            lambda: shared.enter_context(_example_swarm(self.client))
        )

    @cached_property
    def client(self) -> DockerClient:
        """Copy of the shared client's settings that bounds every CLI launch."""
        return DockerClient(
            client_config=replace(
                docker.client_config, default_timeout=LIVE_COMMAND_TIMEOUT
            )
        )


_live_run: ContextVar[_LiveRun] = ContextVar("pywhales_docs_live_run")


@contextmanager
def _live_scope() -> Generator[None]:
    """Join the active live run, or own a new one until this block exits."""
    if _live_run.get(None) is not None:
        yield
        return
    with ExitStack() as shared:
        token = _live_run.set(_LiveRun(shared))
        try:
            yield
        finally:
            _live_run.reset(token)


@contextmanager
def _released(release: Callable[[], None]) -> Generator[None]:
    """Run a release on exit without replacing the error leaving the block.

    Args:
        release: Free what the block owns; it runs on success and on any error.

    Raises:
        Exception: Whatever release raises when the block succeeded. After a
            failed block that error propagates instead, with the release failure
            attached to it as a note.
    """
    try:
        yield
    except BaseException as error:
        try:
            release()
        except Exception as failure:
            error.add_note(f"Cleanup also failed: {type(failure).__name__}: {failure}")
        raise
    release()


@contextmanager
def _reclaiming[Resource](
    create: Callable[[], Resource],
    find: Callable[[], Resource | None],
    release: Callable[[Resource], None],
) -> Generator[Resource]:
    """Create a resource and release it on exit, searching if creation raised.

    Args:
        create: Acquire the resource.
        find: Return what a raised create left behind, or None.
        release: Remove the resource.

    Yields:
        The created resource, valid within the context.
    """
    created: list[Resource] = []

    def reclaim() -> None:
        resource = created[0] if created else find()
        if resource is not None:
            release(resource)

    with _released(reclaim):
        created.append(create())
        yield created[0]


def _example_names(client: DockerClient, command: Sequence[str]) -> list[str]:
    """Run a Docker inventory command and return its output lines."""
    return run([*client.docker_cmd, *command]).splitlines()


def _example_inventory[Resource](
    client: DockerClient,
    command: Sequence[str],
    reference: Callable[[str], Resource],
) -> list[tuple[str, Resource]]:
    """Pair tab-separated inventory names with resource handles.

    Args:
        client: Client of the live run.
        command: Docker subcommand producing one name and identifier per line.
        reference: Construct a handle from each identifier without acquiring it.

    Returns:
        Each reported name with its handle, repeated names included.
    """
    return [
        (name, reference(identifier))
        for name, identifier in (
            line.split("\t", 1) for line in _example_names(client, command)
        )
    ]


@contextmanager
def _created_example[Resource](
    create: Callable[[str], Resource],
    inventory: Callable[[], Sequence[tuple[str, Resource]]],
    release: Callable[[Resource], None],
) -> Generator[Resource]:
    """Borrow or acquire a uniquely named resource on context entry.

    Borrowed resources are left untouched. On exit, release the acquired handle;
    if creation raised before returning it, recheck the generated name and release
    a matching partial acquisition. Inventory and cleanup failures propagate
    unless another error is already leaving the context.

    Args:
        create: Acquire a resource using the generated name.
        inventory: Return current names and handles before acquisition and,
            when needed, after a failed acquisition.
        release: Remove a resource owned by this context.

    Yields:
        The borrowed or newly acquired resource, valid within the context.
    """
    name = f"pywhales-docs-{uuid4().hex}"
    borrowed = dict(inventory()).get(name)
    if borrowed is not None:
        yield borrowed
        return
    with _reclaiming(
        lambda: create(name), lambda: dict(inventory()).get(name), release
    ) as resource:
        yield resource


@contextmanager
def _labelled_example[Resource](
    client: DockerClient,
    listing: Sequence[str],
    reference: Callable[[str], Resource],
    create: Callable[[str, dict[str, str]], Resource],
    release: Callable[[Resource], None],
) -> Generator[Resource]:
    """Acquire a resource that stays attributable when its create fails.

    Every request gets a generated name and an ownership label holding a fresh
    token. If creation raises, one inventory lookup filtered by that label runs,
    and a match is released only if it is the only one and carries that name.
    Cleanup follows the rules of the other acquisitions: once per created
    resource, without replacing an error already leaving the context.

    Args:
        client: Client of the live run.
        listing: Docker subcommand listing resources of this kind.
        reference: Construct a handle from a listed identifier.
        create: Acquire a resource with the given name and labels.
        release: Remove a resource owned by this context.

    Yields:
        The created resource, valid within the context.
    """
    name = f"pywhales-docs-{uuid4().hex}"
    token = uuid4().hex

    def find() -> Resource | None:
        match _example_inventory(
            client,
            [
                *listing,
                "--filter",
                f"label={_OWNER_LABEL}={token}",
                "--format",
                "{{.Name}}\t{{.ID}}",
            ],
            reference,
        ):
            case [(found, resource)] if found == name:
                return resource
        return None

    with _reclaiming(
        lambda: create(name, {_OWNER_LABEL: token}), find, release
    ) as resource:
        yield resource


@contextmanager
def _example_image(client: DockerClient, name: str) -> Generator[Image]:
    """Borrow an image or pull it on context entry and clean up its tag.

    Existing images are not removed. After an attempted pull, remove the image
    forcibly without pruning if inventory contains its ``name:latest`` tag,
    including when metadata loading failed after the pull.

    Args:
        client: Client of the live run.
        name: Untagged image repository used by the example.

    Yields:
        The inspected or pulled image handle for use inside the context.
    """

    def remove_pulled() -> None:
        if f"{name}:latest" in _example_names(
            client, ["image", "ls", "--format", "{{.Repository}}:{{.Tag}}"]
        ):
            client.image.remove(name, force=True, prune=False)

    try:
        image = client.image.inspect(name)
    except NoSuchImage:
        with _released(remove_pulled):
            yield client.image.pull(name)
    else:
        yield image


@contextmanager
def _example_swarm(client: DockerClient) -> Generator[None]:
    """Initialize an inactive Swarm on entry and leave only that Swarm on exit.

    Existing membership and non-inactive states are preserved. A failed init
    registers no leave operation; successful initialization registers force-leave
    cleanup even if the example fails. Requires a disposable Docker daemon.

    Args:
        client: Client of the live run.

    Yields:
        Control while Swarm-dependent example operations run.
    """
    swarm = client.system.info().swarm
    if swarm is None or swarm.local_node_state != "inactive":
        yield
        return
    client.swarm.init()
    with _released(lambda: client.swarm.leave(force=True)):
        yield


def write_code(index: int, attribute_access: str, value: DisplayValue) -> str:
    """Format a notebook-style expression with its runtime type and value.

    Args:
        index: Displayed input-cell number.
        attribute_access: Expression text displayed without evaluating it here.
        value: Already evaluated value rendered through its string conversion.

    Returns:
        A cell header and type/value output ending in a newline.
    """
    string = f"""In [{index}]: super_print({attribute_access})
type = {type(value)}, value = {value}
"""
    return string


@_live_scope()
def generate_code_demo_networks() -> str:
    """Render live network properties using a temporary attached container.

    Requires Docker. Release the acquired container before its network. The
    Ubuntu image belongs to the live run and outlives both.

    Returns:
        Notebook-style property output captured before cleanup.
    """
    live = _live_run.get()
    client = live.client
    result = []

    live.ubuntu()
    with (
        _labelled_example(
            client,
            ["network", "ls", "--no-trunc"],
            lambda identifier: Network(
                client.client_config, identifier, is_immutable_id=True
            ),
            lambda name, labels: client.network.create(name, labels=labels),
            lambda network: network.remove(),
        ) as network,
        _created_example(
            lambda name: client.run(
                "ubuntu",
                ["sleep", "infinity"],
                name=name,
                detach=True,
                networks=[network],
                pull="never",
            ),
            lambda: _example_inventory(
                client,
                [
                    "container",
                    "list",
                    "--all",
                    "--no-trunc",
                    "--format",
                    "{{.Names}}\t{{.ID}}",
                ],
                lambda identifier: Container(
                    client.client_config, identifier, is_immutable_id=True
                ),
            ),
            lambda container: container.remove(force=True),
        ),
    ):
        to_evaluate = [
            "network.name",
            "network.id",
            "network.created",
            "network.scope",
            "network.driver",
            "network.enable_ipv6",
            "network.ipam.driver",
            "network.ipam.config",
            "network.ipam.options",
            "network.internal",
            "network.attachable",
            "network.ingress",
            "network.containers",
            "network.options",
            "network.labels",
            "network.config_from",
            "network.config_only",
        ]

        for i, attribute_access in enumerate(to_evaluate):
            value = eval(attribute_access)
            result.append(write_code(i + 5, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_nodes() -> str:
    """Render properties of the first live Swarm node.

    Requires manager access. Swarm membership belongs to the live run, which
    preserves an existing one. Print the node ID as progress output without
    removing the node.

    Returns:
        Notebook-style node property output.
    """
    live = _live_run.get()
    result = []

    live.join_swarm()
    node = live.client.node.list()[0]
    print(node.id)

    to_evaluate = [
        "node.id",
        "node.version.index",
        "node.created_at",
        "node.updated_at",
        "node.spec.name",
        "node.spec.labels",
        "node.spec.role",
        "node.spec.availability",
        "node.description.hostname",
        "node.description.platform.architecture",
        "node.description.platform.os",
        "node.description.resources.nano_cpus",
        "node.description.resources.memory_bytes",
        "node.description.resources.generic_resources",
        "node.description.engine.engine_version",
        "node.description.engine.labels",
        "node.description.engine.plugins",
        "node.description.tls_info.trust_root",
        "node.description.tls_info.cert_issuer_subject",
        "node.description.tls_info.cert_issuer_public_key",
        "node.status.state",
        "node.status.message",
        "node.status.addr",
        "node.manager_status.leader",
        "node.manager_status.reachability",
        "node.manager_status.addr",
    ]

    for i, attribute_access in enumerate(to_evaluate):
        value = eval(attribute_access)
        result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_services() -> str:
    """Render a temporary live Swarm service and release acquired resources.

    Requires Docker and manager access or an inactive disposable daemon. Remove
    the service before a newly pulled BusyBox image; Swarm membership belongs to
    the live run and outlives both. Existing images and membership are preserved.

    Returns:
        Notebook-style service property output; the service ID is also printed.
    """
    live = _live_run.get()
    client = live.client
    result = []

    live.join_swarm()
    with (
        _example_image(client, "busybox"),
        _labelled_example(
            client,
            ["service", "ls"],
            lambda identifier: Service(
                client.client_config, identifier, is_immutable_id=True
            ),
            lambda name, labels: client.service.create(
                "busybox", ["ping", "www.google.com"], name=name, labels=labels
            ),
            lambda service: service.remove(),
        ) as service,
    ):
        print(service.id)

        to_evaluate = [
            "service.id",
            "service.version",
            "service.created_at",
            "service.updated_at",
            "service.spec.name",
            "service.spec.labels",
            "service.spec.mode",
            "service.spec.update_config",
            "service.spec.rollback_config",
            "service.spec.task_template.container_spec.image",
            "service.spec.task_template.container_spec.labels",
            "service.spec.task_template.container_spec.privileges",
            "service.spec.task_template.container_spec.stop_grace_period",
            "service.spec.task_template.container_spec.isolation",
            "service.spec.task_template.container_spec.env",
            "service.spec.task_template.resources.limits",
            "service.spec.task_template.resources.reservations",
            "service.previous_spec",
            "service.endpoint.spec",
            "service.endpoint.ports",
            "service.endpoint.virtual_ips",
            "service.update_status",
        ]

        for i, attribute_access in enumerate(to_evaluate):
            value = eval(attribute_access)
            result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_configs() -> str:
    """Render a uniquely named live Swarm config from temporary file content.

    Requires Docker and manager access or an inactive disposable daemon. Remove
    the config after rendering; Swarm membership belongs to the live run and
    outlives it. The config ID is also printed.

    Returns:
        Notebook-style config property output captured before cleanup.
    """
    live = _live_run.get()
    client = live.client
    result = []

    live.join_swarm()
    with tempfile.TemporaryDirectory() as tmp_dir:
        config_file = Path(tmp_dir) / "file.conf"
        config_file.write_text("Hello world!")
        with _labelled_example(
            client,
            ["config", "ls"],
            lambda identifier: Config(
                client.client_config, identifier, is_immutable_id=True
            ),
            lambda name, labels: client.config.create(
                name, config_file, labels={"hello": "world", **labels}
            ),
            lambda config: config.remove(),
        ) as config:
            print(config.id)

            to_evaluate = [
                "config.id",
                "config.version.index",
                "config.created_at",
                "config.updated_at",
                "config.spec.name",
                "config.spec.labels",
                "config.spec.data",
                "config.spec.templating",
            ]
            for i, attribute_access in enumerate(to_evaluate):
                value = eval(attribute_access)
                result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_volumes() -> str:
    """Render live volume properties and release the example's acquisition.

    Requires Docker. Preserve a borrowed generated-name match, and recover a
    partial acquisition by its name if creation fails before returning a handle.

    Returns:
        Notebook-style volume property output captured before cleanup.
    """
    client = _live_run.get().client
    result = []

    with _created_example(
        lambda name: client.volume.create(name),
        lambda: _example_inventory(
            client,
            ["volume", "ls", "--format", "{{.Name}}\t{{.Name}}"],
            lambda identifier: Volume(
                client.client_config, identifier, is_immutable_id=True
            ),
        ),
        lambda volume: volume.remove(),
    ) as volume:
        to_evaluate = [
            "volume.name",
            "volume.driver",
            "volume.mountpoint",
            "volume.created_at",
            "volume.status",
            "volume.labels",
            "volume.scope",
            "volume.options",
        ]

        for i, attribute_access in enumerate(to_evaluate):
            value = eval(attribute_access, {}, {"volume": volume})
            result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_builders() -> str:
    """Render live builder properties and release the example's acquisition.

    Requires Docker and Buildx. Preserve a borrowed generated-name match, and
    recover partial acquisition by name if creation fails to return a handle.

    Returns:
        Notebook-style builder property output captured before cleanup.
    """
    client = _live_run.get().client
    result = []

    with _created_example(
        lambda name: client.buildx.create(name=name),
        lambda: _example_inventory(
            client,
            ["buildx", "ls", "--format", "{{.Name}}\t{{.Name}}"],
            lambda identifier: Builder(
                client.client_config, identifier, is_immutable_id=True
            ),
        ),
        lambda builder: builder.remove(),
    ) as builder:
        to_evaluate = [
            "builder.name",
            "builder.driver",
            "builder.last_activity",
            "builder.dynamic",
            "builder.nodes[0].name",
            "builder.nodes[0].endpoint",
            "builder.nodes[0].flags",
            "builder.nodes[0].status",
            "builder.nodes[0].version",
            "builder.nodes[0].ids",
            "builder.nodes[0].platforms",
            "builder.nodes[0].labels",
        ]

        for i, attribute_access in enumerate(to_evaluate):
            value = eval(attribute_access, {}, {"builder": builder})
            result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_images() -> str:
    """Render live Ubuntu image properties without removing a borrowed image.

    Requires Docker. The image belongs to the live run, which pulls a missing one
    and removes that latest tag when it ends. Image tags are also printed.

    Returns:
        Notebook-style image property output captured before cleanup.
    """
    result = []

    image = _live_run.get().ubuntu()
    print(f"Generating example for {image.repo_tags}")
    to_evaluate = [
        "image.id",
        "image.repo_tags",
        "image.repo_digests",
        "image.parent",
        "image.comment",
        "image.created",
        "image.container",
        "image.container_config",
        "image.docker_version",
        "image.author",
        "image.config",
        "image.architecture",
        "image.os",
        "image.os_version",
        "image.size",
        "image.virtual_size",
        "image.graph_driver.name",
        "image.graph_driver.data",
        "image.root_fs.type",
        "image.root_fs.layers",
        "image.root_fs.base_layer",
        "image.metadata",
    ]

    for i, attribute_access in enumerate(to_evaluate):
        value = eval(attribute_access)
        result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_plugins() -> str:
    """Render a live volume plugin, installing it only when not already present.

    Requires Docker plugin support and installation permissions. Preserve an
    existing named plugin; otherwise force-remove an acquired plugin, including
    one discovered by inventory after installation failed to return a handle.

    Returns:
        Notebook-style plugin property output captured before cleanup.
    """
    client = _live_run.get().client
    result = []

    name = "mochoa/s3fs-volume-plugin"
    borrowed = next(
        (
            plugin
            for plugin in client.plugin.list()
            if plugin.name in (name, f"{name}:latest")
        ),
        None,
    )
    acquired = []

    def release() -> None:
        if borrowed is None and (
            acquired
            or any(
                installed_name in (name, f"{name}:latest")
                for installed_name in _example_names(
                    client, ["plugin", "list", "--format", "{{.Name}}"]
                )
            )
        ):
            client.plugin.remove(name, force=True)

    with _released(release):
        if borrowed is None:
            plugin = client.plugin.install(name)
            acquired.append(plugin)
        else:
            plugin = borrowed
        print(f"Generating example for {plugin.name}")
        to_evaluate = [
            "plugin.id",
            "plugin.name",
            "plugin.enabled",
            "plugin.settings",
            "plugin.plugin_reference",
            "plugin.config",
        ]

        for i, attribute_access in enumerate(to_evaluate):
            value = eval(attribute_access)
            result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


@_live_scope()
def generate_code_demo_containers() -> str:
    """Render a live sleeping Ubuntu container and release acquired resources.

    Requires Docker. Remove the acquired container forcibly. The Ubuntu image
    belongs to the live run and outlives it. Borrowed state is preserved.

    Returns:
        Notebook-style container property output captured before cleanup.
    """
    live = _live_run.get()
    client = live.client
    result = []

    live.ubuntu()
    with _created_example(
        lambda name: client.run(
            "ubuntu", ["sleep", "infinity"], name=name, detach=True, pull="never"
        ),
        lambda: _example_inventory(
            client,
            [
                "container",
                "list",
                "--all",
                "--no-trunc",
                "--format",
                "{{.Names}}\t{{.ID}}",
            ],
            lambda identifier: Container(
                client.client_config, identifier, is_immutable_id=True
            ),
        ),
        lambda container: container.remove(force=True),
    ) as container:
        to_evaluate = [
            "container.id",
            "container.created",
            "container.path",
            "container.args",
            "container.state.status",
            "container.state.running",
            "container.state.paused",
            "container.state.restarting",
            "container.state.oom_killed",
            "container.state.dead",
            "container.state.pid",
            "container.state.exit_code",
            "container.state.error",
            "container.state.started_at",
            "container.state.finished_at",
            "container.state.health",
            "container.image",
            "container.resolv_conf_path",
            "container.hostname_path",
            "container.hosts_path",
            "container.log_path",
            "container.node",
            "container.name",
            "container.restart_count",
            "container.driver",
            "container.platform",
            "container.mount_label",
            "container.process_label",
            "container.app_armor_profile",
            "container.exec_ids",
            "container.host_config.cpu_shares",
            "container.host_config.memory",
            "container.host_config.cgroup_parent",
            "container.host_config.blkio_weight",
            "container.host_config.blkio_weight_device",
            "container.host_config.blkio_device_read_bps",
            "container.host_config.blkio_device_write_bps",
            "container.host_config.blkio_device_read_iops",
            "container.host_config.blkio_device_write_iops",
            "container.host_config.cpu_period",
            "container.host_config.cpu_quota",
            "container.host_config.cpu_realtime_period",
            "container.host_config.cpu_realtime_runtime",
            "container.host_config.cpuset_cpus",
            "container.host_config.cpuset_mems",
            "container.host_config.devices",
            "container.host_config.device_cgroup_rules",
            "container.host_config.device_requests",
            "container.host_config.kernel_memory",
            "container.host_config.kernel_memory_tcp",
            "container.host_config.memory_reservation",
            "container.host_config.memory_swap",
            "container.host_config.memory_swappiness",
            "container.host_config.nano_cpus",
            "container.host_config.oom_kill_disable",
            "container.host_config.init",
            "container.host_config.pids_limit",
            "container.host_config.ulimits",
            "container.host_config.cpu_count",
            "container.host_config.cpu_percent",
            "container.host_config.binds",
            "container.host_config.container_id_file",
            "container.host_config.log_config.type",
            "container.host_config.log_config.config",
            "container.host_config.network_mode",
            "container.host_config.port_bindings",
            "container.host_config.restart_policy.name",
            "container.host_config.restart_policy.maximum_retry_count",
            "container.host_config.auto_remove",
            "container.host_config.volume_driver",
            "container.host_config.volumes_from",
            "container.host_config.mounts",
            "container.host_config.capabilities",
            "container.host_config.cap_add",
            "container.host_config.cap_drop",
            "container.host_config.dns",
            "container.host_config.dns_options",
            "container.host_config.dns_search",
            "container.host_config.extra_hosts",
            "container.host_config.group_add",
            "container.host_config.ipc_mode",
            "container.host_config.cgroup",
            "container.host_config.links",
            "container.host_config.oom_score_adj",
            "container.host_config.pid_mode",
            "container.host_config.privileged",
            "container.host_config.publish_all_ports",
            "container.host_config.readonly_rootfs",
            "container.host_config.security_opt",
            "container.host_config.storage_opt",
            "container.host_config.tmpfs",
            "container.host_config.uts_mode",
            "container.host_config.userns_mode",
            "container.host_config.shm_size",
            "container.host_config.sysctls",
            "container.host_config.runtime",
            "container.host_config.console_size",
            "container.host_config.isolation",
            "container.host_config.masked_paths",
            "container.host_config.readonly_paths",
            "container.graph_driver.name",
            "container.graph_driver.data",
            "container.size_rw",
            "container.size_root_fs",
            "container.mounts",
            "container.config.hostname",
            "container.config.domainname",
            "container.config.user",
            "container.config.attach_stdin",
            "container.config.attach_stdout",
            "container.config.attach_stderr",
            "container.config.exposed_ports",
            "container.config.tty",
            "container.config.open_stdin",
            "container.config.stdin_once",
            "container.config.env",
            "container.config.cmd",
            "container.config.healthcheck",
            "container.config.args_escaped",
            "container.config.image",
            "container.config.volumes",
            "container.config.working_dir",
            "container.config.entrypoint",
            "container.config.network_disabled",
            "container.config.mac_address",
            "container.config.on_build",
            "container.config.labels",
            "container.config.stop_signal",
            "container.config.stop_timeout",
            "container.config.shell",
            "container.network_settings.bridge",
            "container.network_settings.sandbox_id",
            "container.network_settings.hairpin_mode",
            "container.network_settings.link_local_ipv6_address",
            "container.network_settings.link_local_ipv6_prefix_length",
            "container.network_settings.ports",
            "container.network_settings.sandbox_key",
            "container.network_settings.secondary_ip_addresses",
            "container.network_settings.secondary_ipv6_addresses",
            "container.network_settings.endpoint_id",
            "container.network_settings.gateway",
            "container.network_settings.global_ipv6_address",
            "container.network_settings.global_ipv6_prefix_length",
            "container.network_settings.ip_address",
            "container.network_settings.ip_prefix_length",
            "container.network_settings.ipv6_gateway",
            "container.network_settings.mac_address",
            "container.network_settings.networks",
        ]

        for i, attribute_access in enumerate(to_evaluate):
            value = eval(attribute_access, {}, {"container": container})
            result.append(write_code(i + 4, attribute_access, value))

    return "\n".join(result)


def add_links(text: str) -> str:
    """Link the recognized Container reference in Markdown text.

    Args:
        text: Markdown containing zero or more literal Container references.

    Returns:
        Text with those references linked to the container documentation.
    """
    text = text.replace(
        "`pywhales.Container`",
        "[`pywhales.Container`](/objects/containers/)",
    )

    return text


def add_code_example(destination: Path, markdown_file: str, code: str) -> None:
    """Replace example markers in one existing object page and print progress.

    Args:
        destination: Generated documentation root containing an objects folder.
        markdown_file: Object-page filename relative to that folder.
        code: Replacement text for every example marker in the page.
    """
    path_file = destination / "objects" / markdown_file
    path_file.write_text(
        path_file.read_text(encoding="utf-8").replace(_EXAMPLE_MARKER, code),
        encoding="utf-8",
    )
    print("added code example for", markdown_file)


def add_all_code_examples(destination: Path, live_examples: bool = False) -> None:
    """Fill object-page examples with offline placeholders or live output.

    Pages are rewritten in provider order without rollback. Live mode invokes
    Docker-backed providers and can create resources, install a plugin, or
    initialize Swarm; use a disposable daemon with the required plugins. The
    providers of one live call share Ubuntu and Swarm membership, acquired when
    first needed and released after the last page or the first failure.

    Args:
        destination: Existing generated documentation root.
        live_examples: Invoke providers when true; the default inserts explanatory
            placeholders without calling providers or Docker.

    Raises:
        FileNotFoundError: If an object page that takes an example is missing.
        ValueError: If live_examples is true and such a page has no insertion
            marker. Both live checks finish before the first provider runs.
    """
    examples = {
        "plugins.md": generate_code_demo_plugins,
        "configs.md": generate_code_demo_configs,
        "networks.md": generate_code_demo_networks,
        "volumes.md": generate_code_demo_volumes,
        "images.md": generate_code_demo_images,
        "containers.md": generate_code_demo_containers,
        "builders.md": generate_code_demo_builders,
        "nodes.md": generate_code_demo_nodes,
        "services.md": generate_code_demo_services,
    }
    if live_examples:
        for markdown_file in examples:
            page = destination / "objects" / markdown_file
            if _EXAMPLE_MARKER not in page.read_text(encoding="utf-8"):
                raise ValueError(f"{page} has no {_EXAMPLE_MARKER} for its example")
    with _live_scope() if live_examples else nullcontext():
        for markdown_file, provider in examples.items():
            code = (
                provider()
                if live_examples
                else (
                    "# Live Docker output omitted. Run `uv run --locked python -m "
                    "docs.autogen --live-examples` with Docker available to generate "
                    "it.\n"
                )
            )
            add_code_example(destination, markdown_file, code)
