# Usage Validation

## Contents

- [Inspect the installed package first](#inspect-the-installed-package-first)
- [Check the matching surface](#check-the-matching-surface)

## Inspect the Installed Package First

Use the application's Python environment. This works outside a PyWhales
checkout and doesn't invoke Docker:

```python
from importlib.metadata import version
from inspect import signature

from pywhales import DockerClient, docker

print(version("pywhales"))
print(signature(DockerClient))
print(signature(docker.compose.up))
help(docker.compose.up)
```

Select only the methods needed by the task. `signature` establishes supported
keywords and help text explains intent. Match these checks to the output and
lifecycle guidance in the relevant reference rather than copying an example
from another Docker library. Client construction and introspection don't
establish daemon or plugin availability, and reading a command group such as
`docker.compose` imports it for the first time.

The guidance describes source APIs for project version 1.4.3.
An installed version string alone isn't proof of support. Check the client's
captured-output cap, post-exit drain idle bound, stream stderr retention and
strict interpolation environment,
Swarm task hydration, the `pywhales[ecr]` extra, Docker CLI 29
additions (the checkpoint group, raw-text flags, Buildx history and policy,
Compose stats and wait), inherited
environment selection, archive stderr allowances, Swarm hydrated listings,
reconciliation lease renewal, node and standalone targets,
completion/restart/failure keywords, strict workload
errors, schema-11 stop attribution and exporter counts, refusal/admission correlation,
owner active and class/owner queued demand (with fair owner-demand grants),
shared IO and launch-attempt/child-slot limits, cancel-token wakeups, startup
health intervals and profile approvals, GPU probing and the
`require_gpu` preflight, optional manager leadership, prune deadlines, stdin policy fields, inventory kinds, and typed stream returns
before copying their examples:

```python
from annotationlib import Format, get_annotations
from dataclasses import fields
from importlib.util import find_spec
from inspect import signature
from threading import Event
from typing import get_args, get_overloads

from pywhales import CancelToken, DockerClient, InspectionPolicy, docker
from pywhales.admission import (
    AdmissionOwner,
    ClassLimit,
    OutcomeCounts,
    RejectionReason,
)
from pywhales.client_config import ClientConfig
from pywhales.components.system.gpu import GpuSupport
from pywhales.convergence import (
    ComposeTarget,
    ContainerTarget,
    DeadlineDetail,
    Failure,
    NodeTarget,
    ServiceTarget,
    capture_compose,
    capture_containers,
    capture_nodes,
    wait as wait_for_convergence,
)
from pywhales.exceptions import DockerException, GpuSupportError, GpuUnavailable
from pywhales.inventory import InventoryKind
from pywhales.profiles import CONTROLS, CreateRequest, RuntimePolicy, SecurityProfile
from pywhales.reconciliation import ActionContext, ConvergenceSummary, JournalStore
from pywhales.telemetry import (
    AdmissionDecisionRecord,
    AdmissionOutcome,
    BoundedExporter,
    CompletionRecord,
    LaunchRecord,
    RefusalRecord,
    StopReason,
)

print(signature(capture_compose, annotation_format=Format.STRING))
print(signature(capture_containers, annotation_format=Format.STRING))
print(signature(capture_nodes, annotation_format=Format.STRING))
print(signature(wait_for_convergence, annotation_format=Format.STRING))
print([f.name for f in fields(ContainerTarget)])
print([f.name for f in fields(NodeTarget)])  # includes require_leader
print({f.name: f.default for f in fields(NodeTarget)}["require_leader"])  # False
print(signature(InspectionPolicy))  # includes max_total_archive_stderr_bytes=None
print(signature(ClassLimit))  # pending_demand_capacity: int | None = None
print([f.name for f in fields(OutcomeCounts)])  # includes rejected_owner_demand_full
print(RejectionReason.OWNER_DEMAND_FULL.value)  # owner_demand_full
print(get_args(AdmissionOutcome.__value__))  # includes owner_demand_full
print({f.name: f.default for f in fields(ComposeTarget)}["max_restarts"])
print({f.name: f.default for f in fields(ComposeTarget)}["fail_on_exit"])  # False
print({f.name: f.default for f in fields(ContainerTarget)}["fail_on_exit"])  # False
for target_type in (ComposeTarget, ContainerTarget):
    print(
        {f.name: f.default for f in fields(target_type)}["fail_on_unhealthy"]
    )  # False
print(get_annotations(Failure, format=Format.STRING)["reason"])  # unhealthy
print(get_args(ConvergenceSummary.__value__))  # includes unhealthy
print(signature(ActionContext.renew_lease))  # (self, ttl: float) -> None
print(hasattr(JournalStore, "renew"))  # True: custom stores must implement it
print(signature(CreateRequest))  # health_start_interval: int | None = None
print(signature(SecurityProfile))  # max_health_start_interval: int | None = None
print(signature(RuntimePolicy))  # operator-declared supported_controls
print("health_start_interval" in CONTROLS)  # False: conditional, not baseline
detail_defaults = {f.name: f.default for f in fields(DeadlineDetail)}
print(detail_defaults["restart_budget_exceeded_containers"])
print(detail_defaults["non_ready_nodes"])
print(detail_defaults["unavailable_nodes"])
print(detail_defaults["non_manager_nodes"])
print(detail_defaults["unreachable_managers"])
print(detail_defaults["leader_mismatch_managers"])  # 0
print(get_args(InventoryKind.__value__))  # must include "manifest_list"
print(signature(DockerClient).parameters["strict_env_transport"])  # bool = False
print({f.name: f.default for f in fields(ClientConfig)}["strict_env_transport"])
print(signature(DockerClient).parameters["inherit_environment"])  # bool = True
print({f.name: f.default for f in fields(ClientConfig)}["inherit_environment"])
print(signature(DockerClient).parameters["inherited_environment_names"])  # None
print({f.name: f.default for f in fields(ClientConfig)}["inherited_environment_names"])
client_parameters = signature(DockerClient).parameters
print(client_parameters["max_captured_output_bytes"])  # int | None = None
print(client_parameters["strict_interpolation_environment"])  # bool = False
print({f.name: f.default for f in fields(ClientConfig)}["max_captured_output_bytes"])
print(client_parameters["post_exit_drain_idle_timeout"])  # float | None = None
print(client_parameters["stream_stderr_retention_bytes"])  # int | None = None
print([f.name for f in fields(ClientConfig)][-2:])  # both new options come last
print(issubclass(CancelToken, Event))  # True: wherever cancel: Event is accepted
print("hydrate" in signature(docker.service.ps).parameters)  # True
print("hydrate" in signature(docker.node.ps).parameters)  # True
print("hydrate" in signature(docker.stack.ps).parameters)  # True
print("hydrate" in signature(docker.task.list).parameters)  # True
print("hydrate" in signature(docker.stack.services).parameters)  # True
print(find_spec("botocore") is not None)  # True only with pywhales[ecr]
print(signature(DockerClient).parameters["strict_workload_errors"])  # bool = False
print({f.name: f.default for f in fields(ClientConfig)}["strict_workload_errors"])
print(signature(AdmissionOwner, annotation_format=Format.STRING))  # both owner caps
print(signature(AdmissionOwner).parameters["fair_owner_demand"])  # bool = False
print([f.name for f in fields(AdmissionDecisionRecord)])
print([f.name for f in fields(LaunchRecord)])  # includes admission_id
print([f.name for f in fields(RefusalRecord)])  # no execution measurements
print(get_args(StopReason.__value__))  # closed reasons, including buffer limits
for record_type in (CompletionRecord, RefusalRecord):
    print(signature(record_type).parameters["stop_reason"])  # None, keyword-only
    print(next(f.kw_only for f in fields(record_type) if f.name == "stop_reason"))
print(signature(BoundedExporter))
print(BoundedExporter.stop_reason_counts.fset is None)  # read-only property
for record_type in (
    AdmissionDecisionRecord,
    LaunchRecord,
    CompletionRecord,
    RefusalRecord,
):
    print(
        record_type.__name__,
        {f.name: f.default for f in fields(record_type)}["schema_version"],
    )  # schema_version must be 11 for all four record types
print(get_annotations(ServiceTarget, format=Format.STRING)["mode"])  # job modes?
print(hasattr(docker, "checkpoint"))  # True; the engine still needs CRIU
print(hasattr(docker, "trust"))  # False: removed with Docker CLI 29
print(signature(docker.buildx.history.list, annotation_format=Format.STRING))
print(signature(docker.checkpoint.create, annotation_format=Format.STRING))
print(signature(docker.compose.stats, annotation_format=Format.STRING))
print(signature(DockerClient).parameters["compose_all_resources"])  # bool = False
print(signature(DockerClient).parameters["compose_ansi"])  # defaults to None
print(signature(docker.system.gpu_support, annotation_format=Format.STRING))
print(signature(docker.container.create).parameters["require_gpu"])  # bool = False
print(signature(docker.container.run).parameters["require_gpu"])  # bool = False
print(signature(docker.service.create).parameters["require_gpu"])  # bool = False
print(signature(docker.compose.up).parameters["require_gpu"])  # bool = False
print(signature(docker.compose.run).parameters["require_gpu"])  # bool = False
print([f.name for f in fields(GpuSupport)])  # os_type ... cdi_devices
print(hasattr(GpuSupport, "gpu_count"), hasattr(GpuSupport, "check"))  # True True
print(issubclass(GpuUnavailable, DockerException))  # True
print(issubclass(GpuSupportError, DockerException))  # False: a preflight refusal

methods = [
    getattr(docker.compose, name)
    for name in (
        "build",
        "create",
        "down",
        "execute",
        "logs",
        "pull",
        "run",
        "start",
        "stats",
        "stop",
        "up",
        "wait",
    )
]
methods += [
    docker.ps,
    docker.container.list,
    docker.image.list,
    docker.network.list,
    docker.volume.list,
    docker.node.list,
    docker.service.list,
    docker.config.list,
    docker.secret.list,
    docker.create,
    docker.run,
    docker.container.create,
    docker.container.run,
    docker.container.wait,
    docker.container.prune,
    docker.image.prune,
    docker.network.prune,
    docker.volume.prune,
    docker.system.prune,
    docker.service.logs,
    docker.container.port,
    docker.config.inspect,
    docker.image.list,
    docker.system.disk_free,
    docker.buildx.disk_usage,
]
for method in methods:
    print(method.__qualname__, signature(method, annotation_format=Format.STRING))
    for overload in get_overloads(method):
        print(signature(overload, annotation_format=Format.STRING))
```

Look for keyword-only `hydrate: bool = False` on the eight resource `list`
methods (container, image, network, volume, node, service, config, secret) and
the `docker.ps` alias. A signature proves argument support, not
snapshot or fanout behavior: follow the linked lifecycle and observation
contracts, then validate the smallest authorized runtime scenario.

Look for `completion_services: tuple[str, ...] = ()` on `capture_compose`, and
`ProcessStream` in matching streaming overloads. Also look for:

- `max_total_launch_attempts: int | None = None` on `InspectionPolicy`: positive
  exact integers bound shared enclosing launch reservations, with no refund after
  accepted preflight. Inventory checks its full plan against remaining allowances
  without reserving it. See [Observation budgets](observation-and-convergence.md#bounding-batch-inspection).
- `max_concurrent_children: int | None = None` on `InspectionPolicy`: positive
  exact integers bound shared enclosing owned-child slots until reap. Nested and
  copied contexts share synchronized budgets. Saturation consumes no attempt;
  failed spawn consumes an attempt but returns the slot. Buffered reaped output
  doesn't retain a slot. Lazy save reserves on first iteration, with separately
  charged eager inspect.
- `max_total_io_bytes: int | None = None` on `InspectionPolicy`: a positive exact
  integer adds a shared total across captured/stream/archive caller reads and
  managed stdin accepted writes, atomically across nested and copied scopes.
  It keeps source-specific limits, permits one output detection byte, accepts
  exact EOF and stops further spending after overflow. It excludes archive
  cleanup drains, post-exit classification stderr, direct stream stdin and
  filename-transferred archive contents. Captured input still needs an explicit
  stdin cap. Check matching documentation as well as the field; see
  [Sharing one IO budget](observation-and-convergence.md#sharing-one-io-budget).
- `max_total_archive_stderr_bytes: int | None = None` on `InspectionPolicy`:
  positive exact integers (not bools) bound actual direct-archive stderr reads,
  including post-reap reads, through shared nested/copied accounts retained after
  launch. Check matching documentation for concurrent load output/paused-save
  diagnostic draining, exact EOF, one detection byte, cleanup and overflow before
  truncated classification. The exception reason is `total_archive_stderr`, but
  telemetry uses existing `other_limit`; this field adds no schema or reason.
  See [Bound archive diagnostics](registry-and-archives.md#bound-archive-diagnostics).
- `pending_demand_capacity: int | None = None` on `ClassLimit`: nonnegative exact
  integers bound queued demand only; zero still permits immediate grants.
  `OutcomeCounts.rejected_pending_demand_full` and `AdmissionOutcome`'s
  `pending_demand_full` must accompany it, not just a new constructor keyword.
- Keyword-only `owner_pending_demand_capacity: int | None = None` on
  `AdmissionOwner`: nonnegative exact integers cap queued demand across classes,
  not active work. Immediate grants bypass it, including zero; FIFO stays
  class-local and earlier class rejection checks take precedence. Check
  `OutcomeCounts.rejected_owner_pending_demand_full` and
  `AdmissionOutcome`'s `owner_pending_demand_full` too.
- Keyword-only `owner_demand_capacity: int | None = None` on `AdmissionOwner`:
  positive exact integers cap active demand across classes on fast/queued grants
  and resize growth; impossible initial demand raises `ValueError`. Exact fits
  succeed, and enabled growth yields to any class's pending work. Confirm
  `RejectionReason.OWNER_DEMAND_FULL`, `OutcomeCounts.rejected_owner_demand_full`
  and the `AdmissionOutcome` value `owner_demand_full`, separately from the
  queue-only bounds and their outcomes. Streams retain active demand through
  cleanup and in-flight reads.
- Keyword-only `fair_owner_demand: bool = False` on `AdmissionOwner`, which
  matters only with `owner_demand_capacity`: it refuses owner demand to a
  request that arrived after another class's head that is waiting only for owner
  demand capacity. Under `REJECT` the refusal reports `owner_demand_full`, so
  `OutcomeCounts` and `AdmissionOutcome` gain no member for it.
- `max_total_stdin_bytes: int | None = None` on `InspectionPolicy`: a positive
  value enables bounded captured input and accounts archive uploads separately
  from response and stream output. `None` does not enable uncapped observed input.
- `max_restarts: int | None = None` on `capture_compose` and `ComposeTarget`, and
  a default-zero `DeadlineDetail.restart_budget_exceeded_containers` field.
  This budget accepts zero, applies only to selected long-running services, and
  blocks convergence without creating a new terminal failure reason.
- `strict_env_transport: bool = False` on `DockerClient` and on `ClientConfig`
  (import the latter from `pywhales.client_config`, not the package root).
- `max_captured_output_bytes: int | None = None` on `DockerClient` and as a
  `ClientConfig` field, and `strict_interpolation_environment: bool = False` on both.
  A signature proves the keyword exists, not behavior: the cap applies to
  captured output outside `observation()`, to the text non-streamed `logs()`
  collect, to the output `image.load()` reads and to the stderr a failed
  `image.save()` reads, overflowing with
  `ObservationLimitError` reason `response`, and the strict flag affects only
  `stack.deploy()` and `buildx.bake()` overlays. See
  [Cap captured output](client-and-errors.md#cap-captured-output).
- `post_exit_drain_idle_timeout: float | None = None` and
  `stream_stderr_retention_bytes: int | None = None` on `DockerClient`, as the
  last two `ClientConfig` fields. A signature proves the keywords exist, not
  behavior. The first bounds how long a drain may sit idle after the CLI exits
  while a descendant holds a pipe open and finishes with the CLI's own status,
  never `DockerTimeout`. The second keeps only the newest bytes of owned-stream
  stderr and never raises the `stderr_history` buffer limit. Both default to
  off. See [Bound post-exit draining](client-and-errors.md#bound-post-exit-draining)
  and [Bound stream buffering](containers-and-output.md#bound-stream-buffering).
- `CancelToken`, exported from `pywhales`, with `issubclass(CancelToken, Event)`
  true. A signature can't show whether a wait polls: scoped waits stop polling
  only when every cancel token in scope is a `CancelToken`. See
  [CancelToken waits](observation-and-convergence.md#wake-blocked-waits-with-canceltoken).
- Keyword-only `hydrate: bool = False` on `service.ps`, `node.ps`, `stack.ps`,
  `task.list` and `stack.services`, and on the matching `Service`, `Node` and
  `Stack` handle methods. See
  [Swarm tasks and stack services](client-and-errors.md#swarm-tasks-and-stack-services).
- `importlib.util.find_spec("botocore")` is not `None` before calling
  `docker.login_ecr`; install `pywhales[ecr]` otherwise. `boto3` is no longer
  required.
- `strict_workload_errors: bool = False` on both client types. Confirm matching
  installed documentation describes attached workload failures, not every CLI
  error; detached and preflight specialization remains separate.
- `inherit_environment: bool = True` on both client types; false restricts the
  child base before overlays when inherited names are unset, independently of
  strict assignment transport.
- Keyword-only `inherited_environment_names: Collection[str] | None = None` on
  `DockerClient`, and the matching `ClientConfig` field appended after
  `strict_workload_errors`. `None` keeps legacy selection; a supplied collection
  overrides it and empty inherits nothing. Construction copies validated names
  to a `frozenset`, rejects a bare string and discloses no invalid input. Check
  documented overlay precedence, Windows equivalence, frozen collision checks,
  endpoint invalidation and unchanged process-PATH lookup, rather than inferring
  those behaviors from the keyword. See
  [CLI environment isolation](client-and-errors.md#isolate-the-cli-environment).
- `fail_on_exit: bool = False` on both `capture_compose` and `capture_containers`,
  frozen on `ComposeTarget` and `ContainerTarget`. Check matching documentation
  for cause-free `Failure(reason="exited")`, completion precedence, and restart
  budgets; the default doesn't make exited long-running members fail fast.
- `fail_on_unhealthy: bool = False` on both captures and frozen targets, plus
  `unhealthy` in `Failure.reason` and reconciliation's `ConvergenceSummary`.
  Non-bools reject before launch. Only eligible running, unpaused,
  non-restarting members within budget fail; completion ignores health. Check
  matching documentation for wire/completion/restart/exit precedence and the
  missing-Health rule, not just the new keyword.
- `capture_containers(client, references, *, completion=(), max_restarts=None,
  fail_on_exit=False, fail_on_unhealthy=False, policy, timeout, cancel=None)` and `ContainerTarget` exported from
  `pywhales.convergence`; the target has `container_ids`, `completion`, and
  `max_restarts` plus both failure flags. The convergence `wait` annotation must accept that target.
  This is separate from the exit-code `docker.container.wait` API.
- Keyword-only `telemetry_observer` on `AdmissionOwner`, plus
  `AdmissionDecisionRecord`, `AdmissionId`, and `AdmissionOutcome` exports from
  `pywhales.telemetry`. Inspect the record fields and `TelemetryRecord` union;
  schema-11 records include `owner_demand_full` in the extended admission
  outcome vocabulary. Launch and refusal records have `admission_id`, while completion records join by
  `attempt_id`. `RefusalRecord` has `phase="refusal"` and only `cancelled`,
  `timeout`, or `limit` outcomes, without duration, byte counts or return code.
  Configure both owner and client observers for correlation, not
  just the client's launch observer. See [Telemetry and admission](telemetry-and-admission.md#measure-admission-waits-and-correlate-launches).
- Keyword-only `stop_reason: StopReason | None = None` on both `CompletionRecord`
  and `RefusalRecord`, with `StopReason` exported by `pywhales.telemetry` and
  schema version 11 on all four record types. Closed reasons distinguish command
  and scope timeouts, cancellation and known limits, including `total_io`,
  `buffer_output_record` and `buffer_stderr_history`. `StreamBufferLimitError`
  has outcome `limit`; ordinary builtin `BufferError` has `failure` and no reason.
  Unknown observation limit text maps to `other_limit`. The selected reason survives
  cleanup and close, and ordinary failures, success and unstopped close use `None`.
  `BoundedExporter.stop_reason_counts` must accompany this: immutable detached
  fixed-key snapshots count every reason-bearing completion/refusal offer,
  including overflow, shutdown and repeated offers, without flush recounting.
- A keyword-only `timeout: float | None = None` on Compose `build` and `execute`,
  and on `container.wait`, whose overloads return `int` for one reference and
  `list[int]` for an iterable.
- Keyword-only `timeout: float | None = None` on container, image, network,
  volume and system `prune`. Image returns `str`; other blocking prunes return
  `None`, and container `stream_logs=True` returns owned `ProcessStream`.
- `capture_nodes(client, node_ids, *, manager_ids=(), require_leader=False, policy, timeout, cancel=None)`
  and frozen `NodeTarget` exported from `pywhales.convergence`, accepted by `wait`.
  Confirm the node blocker fields, including `leader_mismatch_managers`, on `DeadlineDetail` and matching installed
  help: fixed exact IDs, ready/active nodes, reachable designated managers,
  no version-index fence and a second complete all-clear pass. Enabled leadership
  needs an explicit nonempty manager subset and exactly one observed leader on
  each clear pass, allowing the identity to change; it is not a global election guarantee.
- `replicated_job` and `global_job` in the `ServiceTarget.mode` annotation;
  `help(ServiceTarget)` shows it too. `capture_service` has no job-specific
  parameter, so its signature and the version string can't establish Swarm job
  support. Check the target annotation and the installed package's matching
  documentation; annotations alone don't prove runtime behavior.
- `health_start_interval: int | timedelta | None = None` on container `create`
  and the `run` implementation, also reached by root aliases. Values must be
  positive exact integers or integral-second timedeltas. Run overloads may name
  the typed `RunArgs` keyword bundle instead. Qualify CLI/engine API 1.44+ support
  separately; PyWhales does no version probe or fallback.
- `CreateRequest.health_start_interval: int | None = None`,
  `SecurityProfile.max_health_start_interval: int | None = None`, and operator
  `RuntimePolicy.supported_controls` from `pywhales.profiles`. Profiles accept
  positive exact integer seconds only, require explicit ceiling approval and
  the conditional `health_start_interval` runtime control, and keep `CONTROLS`
  unchanged. See [Startup health intervals and profiles](containers-and-output.md#startup-health-interval-and-approved-profiles).
- `docker.system.gpu_support()` returning `GpuSupport` with the `whole_gpus`,
  `gpu_uuids`, `mig_devices` and `gpu_count` properties, and keyword-only
  `require_gpu: bool = False` on container `create` and the `run`
  implementation (run overloads may show only the `RunArgs` bundle), Swarm
  `service.create`, and Compose `up` and `run`. `gpu_support()` and the container
  flag are new in 1.3.1; the properties, the count check and the service and
  Compose flags are new in 1.3.2. Check the signature rather than relying on the
  version. The container probe is one
  `system info` launch against the selected daemon, the service probe lists the
  Swarm's nodes, and the Compose probe adds `compose config` plus `system info`.
  None of them proves a GPU workload will run. See
  [GPUs, vGPU and CDI devices](containers-and-output.md#gpus-vgpu-and-cdi-devices).
- `hasattr(docker, "checkpoint")` true and `hasattr(docker, "trust")` false. The
  group's presence doesn't prove the daemon is experimental with CRIU, and
  `container.port` should return `list[PublishedPort]`. See
  [Docker CLI 29 container changes](containers-and-output.md#docker-cli-29-container-changes).
- Keyword-only raw-text flags that default to `False`: `pretty` on config, secret,
  node, and service `inspect`; `verbose` on `system.disk_free`, `network.inspect`,
  `manifest.inspect`, and `buildx.disk_usage`; `tree` on `image.list`; and Buildx
  `debug`. Each needs a `Literal[True]` overload returning `str`; the loop above
  prints them for config `inspect`, `disk_free`, `image.list`, and `disk_usage`,
  so add other methods the same way. See
  [Raw-text option results](client-and-errors.md#raw-text-option-results).
- `compose_all_resources: bool = False` and
  `compose_ansi: Literal["never", "always", "auto"] | None = None` on `DockerClient`,
  plus the `docker.buildx.history`, `docker.buildx.policy`,
  `docker.buildx.replay`, and `docker.buildx.dap` sub-CLIs. A missing attribute
  means this installed capability isn't available.

Optional `None` results still need a guard before context entry. A missing
import, keyword, kind, or annotation means this installed capability isn't
established. Introspection doesn't prove environment-forwarding
behavior merely because `envs` exists: check its installed help and matching
package documentation too. The empty-pull example in
[Registry transfers and archives](registry-and-archives.md#pull-and-push) checks
context management without locating or launching Docker.

To check exporter counts without launching anything, offer a synthetic public
record to an in-memory sink. This probes the installed counter API; it doesn't
establish runtime stop selection or engine behavior:

```python
from typing import get_args

from pywhales.telemetry import BoundedExporter, RefusalRecord, StopReason

exporter = BoundedExporter(lambda record: None, capacity=1, drop_policy="drop_newest")
before = exporter.stop_reason_counts
assert set(before) == set(get_args(StopReason.__value__))
assert all(count == 0 for count in before.values())
record = RefusalRecord(
    "captured", "limit", attempt_id="local-probe", stop_reason="total_io"
)
try:
    exporter(record)
    exporter(record)  # overflow counts the repeated offer too
    assert exporter.stop_reason_counts["total_io"] == 2
    assert exporter.dropped == 1
    assert exporter.flush() == 1
    assert exporter.stop_reason_counts["total_io"] == 2  # no recount
finally:
    exporter.shutdown(flush=False)
exporter(record)  # post-shutdown offer is counted and dropped
assert exporter.stop_reason_counts["total_io"] == 3
assert exporter.dropped == 2
assert before["total_io"] == 0  # detached immutable snapshot
```

## Check the Matching Surface

1. Verify imports and the installed version without Docker. Parse or compile
   generated Python to catch syntax errors without running its Docker calls.
2. When engine access is authorized, check the selected target with
   `docker.version()` and check only the required CLI plugins.
3. Exercise the requested operation with owned disposable resources. For a
   foreground smoke check, use
   `docker.run("alpine:3.22", ["echo", "ok"], remove=True)` and expect `"ok"`.
   This can pull an image; don't run it under a no-Docker or no-network constraint.
4. Check the contract that matters: text content, detached object, exhausted
   stream, exported files, or a local image. A detached container, a created
   volume, an imported image and a created builder are lazy handles: read a
   property or call `reload()` to confirm the resource exists. Add a deliberate
   nonzero command such as `["false"]` only in an authorized disposable run to
   check error handling.
5. Report checks performed separately from checks blocked by unavailable
   engines, credentials, builders, or plugin versions. Don't call static
   signature checks an integration test.

For builds, validate the chosen exporter instead of assuming an `Image`.
For Compose, use a dedicated project and preserve persistent volumes unless
their deletion is requested. Bound log collection and release local streams
even when a reader stops early.

Verify the user's application or script, not the PyWhales repository's
contributor tests. A version string alone doesn't establish supported arguments
or return contracts.

Checking `default_timeout`, `telemetry_observer`, `environment`,
`strict_env_transport`, `strict_workload_errors`, `inherit_environment`, or
`inherited_environment_names` follows the same signature-first rule: confirm it in
`signature(DockerClient)` before assuming it is supported. Opt-in admission
(`pywhales.admission`), bounded observation (the root `observation`,
`capture_inventory`, and `InspectionPolicy` exports, plus `bulk_reload` from
`pywhales.client_config`), and convergence (`pywhales.convergence`, covering
Swarm nodes/services/jobs/stacks, Compose projects, and standalone containers) are separate imports that don't
change default `DockerClient` behavior; verify their presence the same way
before building on them. `pywhales.reconciliation`, `pywhales.profiles`, and
`pywhales.storage` are likewise opt-in imports that the package root doesn't
re-export.

If `signature()` raises `NameError` on an annotation that is imported only for
type checking, as it does for `bulk_reload`'s `InspectionPolicy`, pass
`annotation_format=annotationlib.Format.FORWARDREF` (or `Format.STRING`) after
`import annotationlib`.
