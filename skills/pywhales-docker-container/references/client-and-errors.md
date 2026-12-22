# Client, Setup, and Errors

## Prerequisites

Use Python >=3.14.10. In a uv-managed application, add the dependency with
`uv add pywhales`. The package doesn't supply the Docker CLI: Docker must be on
PATH, and the selected engine must be reachable. Compose and Buildx commands
also need their respective Docker CLI plugins.

Check `docker version` for client/server connectivity. Check `docker compose
version` or `docker buildx version` only when that plugin is needed. A successful
Python import or client construction doesn't test any of these prerequisites;
CLI lookup is deferred until a command needs it.

Importing is cheap, too. `import pywhales` loads no command group, resource model
or inventory code: a public name imports its module on first access, `docker` is
built on first read, and a client builds each command group, or an alias into one
such as `run`, the first time it uses it. Modules that aren't public names, such
as `pywhales.inventory` or `pywhales.exceptions`, need their own `import`
statement, and an alias keeps the bound method it first resolved.

## Choose a Client

```python
from pywhales import docker

version = docker.version()
if version.client is not None:
    print(version.client.version)
```

`docker` is a ready-made `DockerClient(client_type="docker")`. For a separate
target, construct a scoped client rather than changing the active CLI context:

```python
from pywhales import DockerClient

remote = DockerClient(host="ssh://user@host", client_type="docker")
staging = DockerClient(context="staging", client_type="docker")
```

Those are alternatives; select the host or context the user supplied. SSH
authentication and access to the remote engine must already work. Bind-mount
source paths refer to the daemon host, not automatically to the Python machine.
GPU checks follow the same rule: `client.system.gpu_support()` and every
`require_gpu` preflight describe that client's daemon or Swarm, never the Python
machine's own hardware.

Keep Compose globals on its client: `compose_files`, `compose_profiles`,
`compose_project_name`, `compose_project_directory`, and `compose_env_files`.
Environment files are applied in order, with later files overriding earlier ones.
Two newer globals are `compose_all_resources` (a bool, default `False`) and
`compose_ansi` (`"never"`, `"always"`, `"auto"`, or `None`, which emits nothing).

`environment={"KEY": "value"}` overlays the child's selected base environment for
every launch from that client. By default, `inherited_environment_names=None`
and `inherit_environment=True` copy the process environment;
`environment=None` adds no overlay. This does not affect executable lookup or
the parent Python process's own environment.

Keep this CLI configuration distinct from container `envs={...}`. Eligible
`envs` values use a per-launch child environment with `--env KEY`; CLI-control
names and environment collisions stay literal `KEY=VALUE` arguments by default.
Neither path is a secret vault. See
[Container environment values](containers-and-output.md#container-environment-values),
including the Compose interpolation caveat.

If passing an existing `client_config=...`, configure that object directly,
`inherited_environment_names`, `inherit_environment`, `strict_env_transport`,
`strict_workload_errors`, `max_captured_output_bytes`,
`post_exit_drain_idle_timeout`, `stream_stderr_retention_bytes`, and
`strict_interpolation_environment` included: the constructor retains it unchanged and
ignores the other constructor options.

## Isolate The CLI Environment

```python
from pywhales import DockerClient

client = DockerClient(
    inherit_environment=False,
    environment={"DOCKER_CONTEXT": "ci"},
)
```

Select an existing authorized context in place of `ci`. With inherited names
left at `None` and inheritance off, the child retains only the available `PATH`
and `HOME` entries from the parent,
plus `USERPROFILE` and `SYSTEMROOT` on Windows; Windows names match
case-insensitively. The explicit client overlay and per-launch overrides are
applied on top. Ambient `DOCKER_*`, `SSH_AUTH_SOCK`, tokens, and proxy variables
aren't inherited: pass any needed entries explicitly through `environment=`.
Executable lookup still uses the Python process's `PATH`, not the overlay.
Retained home paths can still select Docker configuration and credential helpers;
this flag controls environment inheritance, not all credential or filesystem access.

To select exact ambient names instead, supply a collection:

```python
client = DockerClient(
    inherited_environment_names={"PATH", "HOME", "SSH_AUTH_SOCK"},
    environment={"DOCKER_CONTEXT": "ci"},
)
```

This replaces the base selected by either value of `inherit_environment`.
Only names actually present are inherited; no wildcard or prefix matching is
performed. `inherited_environment_names=()` inherits no ambient variables, even
`PATH` or `HOME`. `None` preserves the legacy modes above. Explicit client
overlays still apply, followed by operation overrides, then mandatory Buildx
`DOCKER_CLI_EXPERIMENTAL=enabled`, even with empty inheritance.

Construction validates and copies the collection to a `frozenset`, so later
changes to the original list or set don't change the client. A bare string or
bytes, a non-collection, or a non-string member raises `TypeError`; empty names
or names containing `=` or NUL raise `ValueError`. Errors disclose neither
names nor values. Repeated names select once, and Windows matches selection,
overlay replacement and collisions case-insensitively. These are environment
names, not shell patterns or a filesystem access policy.

The settings cover captured calls, streams, image load/save, and inventory
capture. Selected inheritance is frozen before argv conversion; lazy save does
this at first iteration, separately from its eager inspection. Staged inventory
reuses its measured group snapshot across chunks. Container/build forwarding
checks that same effective environment: an ordinary name found only in excluded
ambient state no longer collides, but selected names and client-overlay entries
still do. Reserved CLI names still require literal fallback or fail in strict
mode. A forwarding decision already bound to a frozen snapshot survives later
config mutation, including newly invalid settings; independent launches validate
their current settings. Keep the config stable when using endpoint-bound policy
objects: changing inherited-name selection invalidates an existing binding.

Executable resolution still uses the Python process's `PATH`, including its
cached executable prefix. Omitting home or configuration variables doesn't
confine Docker configuration files, filesystem access, plugins or credential
helpers. Choose their access separately in the application's runtime.

## Strict Environment Transport

`strict_env_transport` defaults to `False` on `DockerClient(...)` and on the
`ClientConfig` dataclass, which you import from `pywhales.client_config`; the
package root doesn't export it. Leaving it off keeps the literal `KEY=VALUE`
fallback described above.

```python
from pywhales import DockerClient

strict = DockerClient(strict_env_transport=True)
```

With `True`, container `envs` and Buildx or Compose `build_args` must all travel
as name-only `--env KEY` or `--build-arg KEY`, with the value in that launch's
child environment. An entry that would need the literal form raises a
`ValueError` whose fixed message names no entry and shows no value, and the whole
call fails. There's no per-call switch; the setting belongs to the client.

This narrows what reaches argv. It isn't redaction or a secret vault: child
environments, Compose interpolation, image history and provenance for build
args, returned data, raw exception attributes, and your own logging can still
carry values. Which entries count as literal fallbacks, and when the rejection
happens, depends on the call. See
[Container environment values](containers-and-output.md#container-environment-values),
[Build arguments](buildx.md#build-arguments), and
[Compose build and run environment](compose.md#build-and-run-environment).

## Cap Captured Output

`DockerClient(max_captured_output_bytes=...)` caps the combined captured stdout
and stderr of each local CLI launch that runs outside an `observation()` scope.
It also caps the text that non-streamed `logs()` collects for containers,
services, tasks and Compose projects, the output `image.load()` reads, and the
stderr a failed `image.save()` reads. The default `None` keeps today's behavior.
A supplied value must be a positive
integer, never a bool; anything else raises a value-free `ValueError` at
construction.

```python
from pywhales import DockerClient

client = DockerClient(max_captured_output_bytes=16 * 1024 * 1024)
```

Use it when a context or endpoint you don't control could print without limit.
Output exactly at the cap succeeds. On overflow PyWhales kills and reaps the
local CLI right away, without the usual one-second drain, and raises
`ObservationLimitError` with `reason == "response"` and the cap as its limit; the
safe rendering carries no captured payload. Nothing rolls back daemon-side work.
The cap is read at each launch, so changing the config later affects only new
launches. Inside an `observation()` scope the smaller of this cap and the scope's
`max_response_bytes` applies; see
[Observation budgets and convergence](observation-and-convergence.md). Telemetry
records one `limit` completion with stop reason `response`, as described in
[Telemetry and admission](telemetry-and-admission.md).

This bounds captured output, collected log text, image load output and a failed
save's stderr only. `logs(stream=True)`, other streams and archive payloads keep
their own buffers and observation limits, and it isn't a total-memory cap.

Collected logs count the raw bytes as they are read, so one unterminated line
can't outgrow the cap, and `logs(follow=True)` stops at the cap instead of waiting
for the container to exit. Inside an `observation()` scope these bytes never
charge `max_total_response_bytes`. Without a client cap, collected logs stay
unbounded even inside a scope that sets `max_response_bytes`, so cap the client
or use `stream=True` and stop reading when you have enough. `stream_buffer_bytes`
doesn't bound collected text either; see
[Bound stream buffering](containers-and-output.md#bound-stream-buffering).

`image.load()` follows the same rules. A path load counts stdout and stderr; a
byte or iterator load counts stdout only, in the default and in the diagnostic
reader mode, because its stderr is inherited or has its own
`max_total_archive_stderr_bytes`. The limit is fixed when the load launches,
before any input is read. See
[Bound archive uploads](registry-and-archives.md#bound-archive-uploads).

`image.save()` never caps the archive bytes it yields. When the save CLI fails,
the stderr read for the exception stops one byte past the cap, or past the
scope's smaller `max_response_bytes`: the CLI is killed, including its process
group where it has one, and `ObservationLimitError` with reason `response`
replaces `DockerException` and `NoSuchImage`. Stderr that fits keeps both. An
observation with `max_total_archive_stderr_bytes` bounds that stderr by
its allowance instead, and without a cap nothing changes.

## Bound Post-Exit Draining

The `docker` CLI can exit while a process it started, such as a CLI plugin or
helper, still holds its stdout or stderr open. PyWhales reads those pipes to
end of file, so by default the call or stream keeps waiting. A scope deadline or
a cancel token ends the wait, and so does the `timeout` of a captured call
outside any scope, about a second after it expires. Without one of those, the
wait can last indefinitely.

`DockerClient(post_exit_drain_idle_timeout=...)` bounds that wait. It takes
positive finite seconds as an `int` or `float`, or `None`, the default, which
leaves draining as it is. A bool, a string, `nan`, infinity, zero, a negative
number or an integer too large for a float raises `ValueError` at construction.
The value is read at each launch, so changing the config later affects only new
launches.

```python
from pywhales import DockerClient

client = DockerClient(post_exit_drain_idle_timeout=5)

try:
    DockerClient(post_exit_drain_idle_timeout=0)
except ValueError as error:
    print(error)
```

The bound covers captured calls, with or without `observation()`, owned
streams, and direct image archives. It applies only after the CLI has exited on
its own: once a wait for pipe data sees nothing for that many seconds, PyWhales
stops draining, kills the launch, reaps it and finishes with the CLI's own exit
status. Your code sees:

- A captured call returns the output read so far when the CLI exited with 0.
  After a nonzero exit it raises the exception its stderr selects, with the
  same `return_code`.
- An owned stream ends after its last record. A nonzero exit still raises the
  classified exception from iteration, or plain `DockerException` for a marked
  workload stream under `strict_workload_errors`.
- A lazy image `save()` or a byte or iterator `load()` stops waiting on a
  descendant's open pipe at the bound, even with no `timeout` and no scope, and
  a failing save reads its error text without blocking past the bound. A lazy
  `save()` still yields 64 KiB blocks, and archive stderr allowances behave as
  before; see [Save and load](registry-and-archives.md#save-and-load) and
  [Bound archive diagnostics](registry-and-archives.md#bound-archive-diagnostics).

An abandoned drain never raises `DockerTimeout`, `ObservationTimeout` or
`ObservationLimitError`. Telemetry records the usual `success` or `failure`
completion with no stop reason, so the closed list in
[Telemetry and admission](telemetry-and-admission.md) is unchanged. Output a
descendant writes after the bound expires is never read, so pick a value longer
than any pause you expect from a helper that still has output to write.

New data restarts the interval, and output already sitting in a pipe is read
before the bound can fire. A launch whose pipes reach end of file in time is
never signaled. While the CLI is still running the bound does nothing:
cancellation, the command deadline and scope expiry keep their documented
precedence, and the command deadline still ends at a natural exit, so a call
that exited by itself is never turned into a timeout. After a natural exit, a
scope stop or cancellation that arrives first still wins over the bound.

For streams, idle time counts only while a read for the next record waits on an
empty queue and the pipe readers wait for data after the CLI exited. Time spent
blocked on a full buffer, or while your code hasn't asked for the next record,
never counts, so a slow consumer can't trigger the bound. See
[Bound stream buffering](containers-and-output.md#bound-stream-buffering) for
the buffer limits and `stream_stderr_retention_bytes`. Output sent straight to
your terminal (`tty=True`) isn't read through a pipe, so there's nothing to
bound.

On POSIX the kill takes the CLI's whole process group when PyWhales started the
CLI in its own group, so a descendant that held the pipes dies with it. A
launch that inherits one of your terminal's descriptors, and every Windows
launch, isn't grouped: only the `docker` process is signaled, and a descendant
can outlive it after your call has returned. Compose uses the same rule as its
deadlines; see
[Distinguish timeout meanings](compose.md#distinguish-timeout-meanings). A
Compose CLI that exits by itself keeps its own status even when the bound ends
a stalled drain.

## Guard Stack And Bake Interpolation Environments

`stack.deploy()` merges `env_files` and `variables` into the Docker CLI's child
environment, and `buildx.bake()` does the same with `variables`. Both now reject
dynamic-loader names (`LD_*` and `DYLD_*`, any case) with `ValueError` before the
executable is looked up, so an env file in a repository can't inject a shared
library into the CLI. The message names neither variable nor value, and
`stack.deploy()` now reads its env files before resolving the executable.
Only LF, with an optional CR before it, ends an env-file assignment, so a value
holding U+2028, U+0085 or a lone CR stays one variable.
`bake(variables_set=...)` (`--var`) isn't an environment overlay and isn't checked.

For stricter control, opt in on the client:

```python
from pywhales import DockerClient

deployer = DockerClient(strict_interpolation_environment=True)
```

With `True`, `stack.deploy()` and `buildx.bake()` reject every name that container
`envs` transport reserves (`DOCKER_*`, `PYTHON*`, `LC_*`, proxy names and the rest
listed under [Container environment values](containers-and-output.md#container-environment-values))
from env files and `variables`. Use it when an env file must never change which
daemon, credentials or runtime a deploy uses. The default is `False` because
Compose files often interpolate such names legitimately. Container `envs`
transport and `strict_env_transport` are unchanged by this option.

## Default CLI Deadlines

`DockerClient(default_timeout=30)` applies a 30-second deadline to each local
CLI launch from that client. The default is `None`, which leaves launches
unbounded. Where a method accepts a per-call local CLI deadline as `timeout`,
it's keyword-only: `None` inherits the client default and a positive finite explicit
value replaces it for the selected launch(es) only. Booleans, zero, negatives,
and nonfinite values are invalid and raise `ValueError` before any launch;
`None` doesn't disable a configured default. This isn't a whole-operation budget:
preflight inspection, implicit image pulls, and postflight inspection are separate
launches governed by their own settings. Inherited defaults are snapshotted at
each launch, including lazy archive generators and queued transfers.

Docker option timeouts are different: Compose `down`, `restart`, and `stop`
use `timeout` for shutdown grace periods, not local CLI deadlines. See
[Distinguish timeout meanings](compose.md#distinguish-timeout-meanings).

Expiry kills and reaps the local CLI and raises `DockerTimeout`, a subclass of
`DockerException` with the same `docker_command`/`return_code`/`stdout`/`stderr`
attributes. This happens even while archive consumption is paused or a producer
is blocked; arbitrary Python iterator code itself cannot be interrupted, so the
timeout is only reported when the caller's code resumes. Retained partial output
may be available on the raw attributes; streamed stdout already delivered to the
consumer isn't reconstructed there. Expiry does not guarantee
daemon-side cancellation or rollback. See
[Containers, output, and lifecycle](containers-and-output.md) and
[Registry transfers and archives](registry-and-archives.md) for which methods
accept a per-call `timeout`. Container, image, network, volume and system prune
also accept it; see [Bound prune CLI launches](containers-and-output.md#bound-prune-cli-launches)
for result shapes, filters and destructive-timeout handling.

## Hydrated Listings And Snapshot Lifetimes

For tables that read many resource properties, use the keyword-only
`hydrate=True` on `client.container.list`, `client.image.list`,
`client.network.list`, `client.volume.list`, or the Swarm groups
`client.node.list`, `client.service.list`, `client.config.list` and
`client.secret.list`. `client.ps(hydrate=True)` is the container alias. Swarm task
producers take it too; see [Swarm tasks and stack services](#swarm-tasks-and-stack-services).
Default listings remain lazy and keep their existing ordering; hydrated image listings
deduplicate in first-seen CLI order. All return lists.

```python
from pywhales import DockerClient

client = DockerClient()
containers = client.container.list(all=True, hydrate=True)
rows = [(container.id, container.name) for container in containers]
```

Run the listing only against the authorized target. A healthy listing launches
one list command and one inspect per chunk of at most 100 resources. Results
match exact full IDs (exact names for volumes), and vanished resources are
omitted by re-probing only affected chunks. Other inspection failures propagate.
Each chunk is its own snapshot, not an atomic snapshot of the whole daemon.
Inside `observation()`, a chunk also holds at most `max_references` resources and
is sized so its complete launch, client prefix and format argument included, fits
`max_argv_bytes` and the native limits. A resource that can't launch even alone
raises the existing `ObservationLimitError`.

Swarm listings need a manager endpoint; `NotASwarmManager`, timeouts and
malformed responses propagate rather than producing an empty or partial list.
`service ls` prints truncated IDs, so a hydrated service listing adds one
`service inspect --format {{.ID}}` launch per chunk to expand them before the
snapshot inspect: about three launches for up to 100 services. A node counts as
removed only when the CLI reports exactly `node <ID> not found` for a requested
ID; there is no `NoSuchNode` exception.

### Swarm Tasks And Stack Services

Keyword-only `hydrate=True` is also accepted by `service.ps()`, `node.ps()`,
`stack.ps()` and `task.list()`, and by the `ps()` methods on `Service`, `Node` and
`Stack` handles. A hydrated call returns the same tasks in the same order, with
pinned snapshots from one inspect launch per 100 tasks, fewer inside an
observation as above, instead of one per task.
`task.list(hydrate=True)` hydrates across all services in one pass after its
single `service ps` launch. Defaults keep their launches and lazy handles. A task
removed mid-listing is omitted; timeouts, `NotASwarmManager` and malformed
responses propagate. There is still no `NoSuchTask` exception.

`stack.services()` and `Stack.services()` also take `hydrate=True`. With or
without it, truncated service IDs are now resolved with batched `service inspect`
launches (one per 100 services), and a service removed between listing and
resolution is omitted from the result.

Hydrated properties (tasks included) keep their pinned snapshots until a successful explicit
`reload()` or a mutation through that handle releases the pin, including Swarm
node update/promote/demote/remove, service update/scale/rollback/remove, and
config and secret remove. A failed mutation launch also releases it. Mutating by a plain name or through another handle
doesn't invalidate this instance; call `reload()` when fresh state is needed.
Container context cleanup refreshes formerly pinned state before stopping or
removing, so use context management only for resources the application owns.
Ordinary inspect and bulk reload don't pin. Unpinned cache expiry uses monotonic
time; copying or unpickling a handle resets freshness and pins. Don't sleep to
try to expire a hydrated snapshot.

## Create Commands Return Lazy Handles

Four create-style commands print the identity of what they made, and PyWhales
builds the returned handle from that output without a follow-up inspect launch:

- `docker.run(..., detach=True)` and `docker.container.run(..., detach=True)`,
  keyed by the printed container ID.
- `volume.create()`, keyed by the printed volume name.
- `image.import_()`, keyed by the printed image ID.
- `buildx.create()`, keyed by the printed builder name. It still returns `None`
  with `leave=True`.

Return types, overloads and `timeout` validation are unchanged. What the old
lookup would have raised at creation now surfaces at the handle's first
property read or `reload()`. A detached `run(..., remove=True)` whose container
exits and is removed at once used to raise `NoSuchContainer` from `run()` and
lose the container ID. Now `run()` returns the handle, and the first read or
`reload()` raises. If your code relied on creation to prove the resource
exists, read a property or call `reload()` where that matters and handle the
matching `NoSuch*` error there.

```python
from pywhales import docker
from pywhales.exceptions import NoSuchContainer

# Needs a reachable daemon.
container = docker.run("alpine:3.22", ["true"], detach=True, remove=True)
print(container.id)

try:
    print(container.state)
except NoSuchContainer:
    print("the container was already removed")
```

The identity itself needs no lookup: `container.id` and `volume.name` read
without launching anything. A handle's `repr()` never inspects either, so it
shows `<not loaded>` for fields nobody has read yet.

`volume.clone()` creates its destination through `volume.create()`, runs its
two helper copies and returns the destination `Volume` without inspecting it.
`timeout` still applies to each launch separately, not as a total.

`image.pull()` with several unique references resolves every handle with one
batch `image.inspect` after the transfers finish, outside the per-transfer
deadline. It checks the results against each requested reference and returns
the handles in request order; if they can't be matched it raises
`ParsingError`. A single string, or one unique reference in a list, keeps its
own inspect, which also resolves a tag to the image ID. Streaming and empty
requests are unchanged; see
[Pull and push](registry-and-archives.md#pull-and-push).

A handle keeps its lookup when the value PyWhales has isn't the resource's
identity: plugin `create` and `install` go by name, and a pull of one reference
goes by tag or digest. PyWhales never keys an ID-based handle by a tag, alias
or name, which is why those lookups stay.

## Handle the Right Failure

```python
from pywhales import ClientNotFoundError, DockerException, docker

try:
    version = docker.version()
except ClientNotFoundError as error:
    raise SystemExit("Docker CLI is missing or isn't on PATH.") from error
except DockerException as error:
    print(f"Docker command failed with exit code {error.return_code}")
    raise
else:
    if version.client is not None:
        print(version.client.version)
```

`ClientNotFoundError` is separate from `DockerException`. The latter represents
a CLI failure (including local deadline expiry) and exposes
`docker_command: list[str]`, `return_code: int`,
and `stdout`/`stderr` as `str | None`. Output can be `None` when it wasn't
captured. `stderr` holds all captured error text, except that an exception
raised from an owned stream carries only the newest retained bytes while
`stream_stderr_retention_bytes` is set, `DockerTimeout` included; see
[Bound stream buffering](containers-and-output.md#bound-stream-buffering).
More specific errors, such as `NoSuchContainer`, `NoSuchImage`, and
`DockerTimeout` (a local CLI deadline expiry, not a daemon-side timeout), are
imported from `pywhales.exceptions`.

Two GPU errors come from the same module. `GpuUnavailable` is a `DockerException`
subclass selected when captured stderr shows the daemon rejecting a `--gpus` or
CDI device request. `GpuSupportError` is not a `DockerException`: the opt-in
`require_gpu=True` preflights of container `create`/`run`, Swarm `service.create`
and Compose `up`/`run` raise it before the launch (for containers, before any
image pull), with `reason` and `devices` attributes. Catch them separately; see
[GPUs, vGPU and CDI devices](containers-and-output.md#gpus-vgpu-and-cdi-devices).

Use the exit code and relevant, redacted output to distinguish daemon access,
missing resources, registry authentication, and unsupported plugin flags.
Don't retry a mutating command just because it failed. Invalid Python arguments
may raise `TypeError` or `ValueError` before a subprocess is started.

Identifier operands that start with `-` raise `ValueError` before the executable
is looked up or anything launches, because Docker would read them as flags. This
covers container, image, volume, network, secret, config, plugin, node, service,
stack, context, manifest, task, checkpoint, Buildx and Compose names, IDs,
references and tags. The message names no operand, and PyWhales inserts no `--`.
The command list after the image, container or service in `run()`, `create()`,
`execute()` and Compose `run()`/`execute()` is still passed literally, and option
values aren't checked, so valid calls keep their argv. `secret.create()` and
`config.create()` pass a relative file path starting with `-` as `./<path>` and
reject a bare `-`, which Docker reads as standard input.

Other local paths passed as positional arguments follow the same rule: a
relative path starting with `-` goes out as `./<path>`, never resolved or
normalized, so a file such as `-weekly.tar` is copied like any other. This
covers `docker.copy` and the local side of `Container.copy_from()` and
`copy_to()`, `compose.cp()`, `context.export()` and `import_()`,
`plugin.create()`, `compose.bridge.transformations.create()`, `docker.import_`,
the `docker.build` context and `buildx.dap.build()`. A bare `-` still reads
standard input where Docker supports it: a copy source, an import source and a
build context. A copy destination, either `compose.cp()` endpoint, a context
archive, a plugin or transformation directory and a `dap.build()` context raise
`ValueError` before lookup instead. `buildx.policy.test()` rejects any path
starting with `-`, because Buildx refuses the `./` spelling; pass a path such
as `policies/-strict` instead. Absolute paths, URLs, Git contexts and raw
`"container:path"` strings are passed unchanged, and no message names the path.

For registry login, `docker.login(server=..., username=..., password=...)`
passes the password through stdin, always requesting `--password-stdin`.
Omitting `password` (`None`) still requests `--password-stdin` but inherits
the caller's own stdin instead of writing a value; pass an explicit password
when running non-interactively. Obtain credentials from the application's
existing secret mechanism; don't embed them in generated examples or reports.

`docker.login_ecr(...)` needs botocore, which the base install no longer
includes. Install the extra with `pip install 'pywhales[ecr]'` (or
`uv add 'pywhales[ecr]'`) before calling it. Boto3 and s3transfer are no longer
dependencies. Check with `importlib.util.find_spec("botocore")`; see
[Usage validation](validation.md).

### Separate Workload Failures From Docker Errors

By default, forwarded workload stderr can select a specialized exception: a job
that prints `Error: No such container: db` can look like `NoSuchContainer`.
For user-submitted jobs or cleanup logic that relies on those types, opt in on
the client rather than trying to recognize workload stderr yourself:

```python
from pywhales import DockerClient

jobs = DockerClient(strict_workload_errors=True)
```

The default is `False` on both `DockerClient` and `ClientConfig`. With it enabled,
nonzero exits from attached container `run`, non-detached `execute`, attached
`start`, and non-detached Compose `run`/`execute` raise exactly `DockerException`,
not a stderr-selected subclass. This covers captured/TTY execution and supported
streams, including a failure observed before iteration or at exhaustion. Compose
`execute` still has no stream mode. The exception retains its `docker_command`,
`return_code`, `stdout`, and `stderr` attributes (output may be `None` when
uncaptured), with the same safe/raw rendering policy.

Detached/unattached launches, implicit image pulls, inspection preflights, and
other commands retain their existing specialization. A specialized preflight
error can therefore still come from an attached call. The setting does not
distinguish actual Docker errors within a marked launch: all its nonzero exits,
including code 125, stay generic. Don't infer resource absence from workload
stderr. `DockerTimeout`, observation cancellation/limit errors, and telemetry
outcomes are unchanged. The originating config is snapshotted per launch, so
later mutations don't change a stream already running. Check installed support
as described in [Usage validation](validation.md).

## Docker CLI 29 Surface Changes

### Root aliases and groups

`DockerClient` has the root aliases `docker.events` (`system.events`, a
`MappedProcessStream[DockerEvent]`), `docker.port` (`container.port`),
`docker.history` (`image.history`), and `docker.search` (`image.search`). It also
has a `checkpoint` command group; see
[Checkpoints](containers-and-output.md#checkpoints).

### Removed and rejected options

The `trust` command group is gone, so `DockerClient.trust` doesn't exist: Docker
CLI 29 removed `docker trust`. Container `create` and `run` lost `content_trust`
and `kernel_memory`, `update` lost `kernel_memory`, and `run` lost
`service_ports`; passing one raises `TypeError`. Plugin `install`, `push`, and `upgrade` still accept
`disable_content_trust`, but the default `True` is a no-op and `False` raises
`ValueError`.

`context.create(...)` keeps `kubernetes` and `default_stack_orchestrator` for
positional compatibility and raises `ValueError` before any launch unless both
are `None`, because CLI 29 removed Kubernetes contexts. Context handling also
has `context.show()` (a `str`), `context.export(context, output=None, *,
timeout=None)`, `context.import_(name, source, *, timeout=None)` (a `Context`),
and `context.update(context, description=None, docker=None)` (a `Context`), with
the handle method `Context.update(description=None, docker=None)`. Export and
import need a real file; a path of `-` raises `ValueError`, and a relative path
starting with `-` goes out as `./<path>`.

### Raw-text option results

Some options return the CLI's human-readable text as `str` instead of parsed
objects. Each is a keyword-only flag with `Literal` overloads, and the text is
never parsed or cached:

- `pretty=True` on config, secret, node, and service `inspect`.
- `verbose=True` on `system.disk_free`, `network.inspect`, `manifest.inspect`,
  and `buildx.disk_usage`.
- `tree=True` on `image.list`, which rejects `hydrate=True`.
- Buildx `debug=True` on `list`, `inspect`, `disk_usage`, `history.list`,
  `history.inspect`, and `imagetools.inspect`, which returns stdout, a newline,
  then the stderr debug log.

Omitted or `False` keeps the usual typed result. Check the overload before
assuming a handle or model comes back.

### Other command groups

The remaining groups gained CLI 29 options too. Confirm each against the installed
signature; notable entry points are:

- `volume.update(volume, *, availability, timeout=None)` and `Volume.update`,
  cluster options on `volume.create`, `volume.list(cluster=True)`, and `force` on
  `volume.remove`. Cluster volume handles keep their `cluster_volume` payload.
- Network `connect(gw_priority=..., link_local_ips=...)`, `create(config_from=...,
  config_only=..., ingress=..., ipv4=..., scope=...)`, and `remove(force=...)`.
- `service.create` and `service.update` cover the CLI 29 option set, including
  long-form `publish` mappings and `--*-add`/`--*-rm` pairs such as `env_add`,
  `label_add`, and `publish_rm`. `service.create` also takes opt-in `require_gpu`,
  which checks Swarm node generic resources before the launch. `task.logs(task, ...)`
  has the `service.logs` overloads and returns `str` or an owned `ProcessStream`.
- `filters` on `node.list`, and keyword-only `filters` on `service.ps`, `node.ps`, `stack.ps`, and
  `stack.services`; `stack.config(compose_files, *, skip_interpolation=False)`
  returns `str`; `stack.deploy` takes `detach` (`None`, `True`, or `False`) and `quiet`, and
  `stack.remove` takes `detach`. By default Docker returns before the stack's tasks
  stop, and `detach=False` checks task states only, not containers or networks.
  Before reusing the stack name, poll
  `container.list(all=True, filters=[("label", "com.docker.stack.namespace=NAME")])`
  and `network.list` with the same filter until both are empty, with your own
  deadline. `container.list` sees only the node the client is connected to.
- `swarm.init` takes `default_addr_pools`, `default_addr_pool_mask_length`,
  `force_new_cluster`, `cert_expiry`, `dispatcher_heartbeat`, `external_ca`,
  `max_snapshots`, `snapshot_interval`, and `task_history_limit`, and
  `swarm.update(external_ca=...)` now emits `--external-ca`.
- `manifest.push(..., insecure=...)` and `plugin.list(filters=None)`.

## Troubleshooting Without Credential Leaks

`PYWHALES_DEBUG=1` enables execution diagnostics, with command and environment
values withheld by default. A separate `DockerClient(raw_diagnostics=True)`
opts into detailed logs and errors, including the merged environment in debug
printing and inspect-response dumps on model failures. Use that opt-in only in
a trusted troubleshooting environment. Only the exact value `1` enables debug
printing. Raw exception attributes, returned
payloads, uncaptured terminal output, and caller logging remain outside this
policy.

Malformed responses from `DockerClient.version()`, container stats, Buildx
builder reload/list, Buildx Bake `print=True` and `return_config` output, Compose
config/ls/events, system disk-free/events/info, and imagetools manifest parsing
raise `ParsingError` from `pywhales.client_config`, not a `ValueError` subclass.
`version()` used to raise `json.JSONDecodeError` or pydantic's `ValidationError`;
catch `ParsingError` instead. Deeply nested CLI JSON also raises `ParsingError`
rather than an unclassified `RecursionError`. Safe mode gives the error no
payload, cause or context; raw diagnostics chains the original error. Event
parsing keeps the launch-time diagnostics setting.

Line-delimited output is split at LF only: container `diff()`, image
`history()` and `search()`, Compose `config_environment()`, `volumes()` and
`stats()`, and Buildx `disk_usage()`, `list()` and `history.list()`. A record
holding U+0085, U+2028, U+2029, a lone CR or another Unicode line break stays
one record, so a Dockerfile step or registry description with such a character
parses instead of raising `ParsingError`, and a file name with one stays one
`diff()` key. A path or value that contains LF itself is still ambiguous.

Scalar inspection of container, image, network, volume, config, secret, node,
service, task, plugin, and context handles requires exactly one JSON object in
the CLI's response array. Empty/multiple results, non-object/non-array shapes,
or invalid JSON raise `ParsingError`. A reload that returns a different stored
ID or name also raises `ParsingError` without replacing the cached snapshot or
its refresh timestamp. A current-context handle tracking `None` may follow a
changed current context. Initial name/prefix resolution is still allowed;
reloads use the resolved identity. Safe diagnostics dump no response and suppress
payload-bearing causes; raw diagnostics can expose original errors and dumps.
These checks don't replace command failures with parsing failures: classified
`DockerException` subclasses retain their raw command, status, and output fields.
Builder listings, manifest object responses, and batch inspection retain their
separate contracts; don't assume the scalar array rule for them.

A handle's `repr()` never runs `docker inspect`, refreshes a snapshot or changes
a pin, and never raises. It shows the last held snapshot, even an expired one, or
`<not loaded>`; read a property or call `reload()` when current state matters.

If an argument is rejected, inspect that method in the installed package before
changing versions or guessing SDK-style names. New Compose flags are forwarded
to the plugin without a compatibility probe or automatic fallback.

For opt-in sanitized execution telemetry or application-owned concurrency
limits around specific calls, see
[Telemetry and admission](telemetry-and-admission.md). For bounding batch
inspection or waiting for Swarm node readiness, service/job/stack, Compose project, or standalone container convergence,
see [Observation budgets and convergence](observation-and-convergence.md).

For one shared allowance over managed pipe reads and stdin writes, set
`InspectionPolicy.max_total_io_bytes` inside `observation()`, not on the client.
This adds to separate response/stream/stdin limits and doesn't bound file contents
transferred by CLI filename arguments. For closed stop attribution and exporter
offer counts, inspect schema-11 telemetry support as described in
[Usage validation](validation.md).

Application policy APIs also require explicit imports from `pywhales.profiles`,
`pywhales.reconciliation`, or `pywhales.storage`, not the package root. They
don't automatically add create policy, reconciliation, or storage gates to
ordinary `DockerClient` calls.
