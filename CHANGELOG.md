# Changelog

## 1.4.6

### Behavior Changes And Fixes

- `pywhales.test_utils.set_cache_validity_period()` now restores the previous
  resource-cache validity period when its block raises or is interrupted. It
  used to restore only after a normal exit, so one failure left the override in
  place for the rest of the process. A nested use restores the enclosing override
  first, and the setting is still process-wide. No other code in the installed
  package changed since 1.4.5.
- Offline fleet manifests now reject a repeated asset ID with exit status 2,
  across kinds and ownership modes and even in identical entries. Such a manifest
  used to load, although authorization and slot lookup could read different
  entries for the same ID. Give each asset its own ID to migrate. That changes the
  manifest fingerprint, so a report saved from the old manifest still imports but
  can't be exported. Other manifests load, serialize and hash as before.
- Importing an offline fleet report now recomputes what the report derives from
  its own records. The operation digest must match the retained steps, the
  distributions must match the samples, the load, cleanup and total times must
  agree with the sample intervals and stop reasons, and the cleanup receipts must
  match the resources still live after the load. A report that fails is rejected
  before `export` or `decide` uses it. `export` also refuses resources whose
  namespace, marker or kind isn't the manifest's. These checks show that a report
  is consistent, not that it is authentic.
- A queue lease too short to move the simulated clock, such as `1e-15` at `16.0`,
  now times out once without launching instead of retrying at the same instant.
  Saved reports that recorded such retries no longer import, so run the plan
  again.
- The offline fleet simulator no longer loses precision at large clock offsets.
  Work cut short by a deadline ends exactly on it and times out, samples start and
  end at clock readings, and `load_elapsed_seconds` is read just before cleanup
  instead of being derived from the total. A scheduled load stopped by a launched
  step scripted as `cancelled` no longer fails report validation.
- Fleet assessment percentiles take their nearest rank from the decimal the
  fraction is written as. The float product `0.55 * 100` is slightly above 55, so
  the 0.55 percentile of 100 values picked the 56th value instead of the 55th.
- Fleet manifests find overlapping address pools with one sorted scan instead of
  comparing every pair, and capped exponential retry delays take constant time for
  any attempt number. Results are unchanged.

### Documentation

- The consumer skill now explains that `compose.logs(stream=True)` labels every
  container line `"stdout"`, because Compose writes both container channels to its
  own stdout, and shows how to read each container's logs when the channel
  matters. It also explains that `stack.remove()` returns before the stack is
  gone, that `detach=False` waits only for task states, and what to poll before
  reusing the stack name.
- `python -m docs.autogen` now fails and names the page when a guide template is
  missing, instead of publishing an empty page. If installing the new tree fails,
  the previous one is put back. If that fails too, it is kept in
  `docs/.generated_sources-backup-*` and the error names it.
- `python -m docs.autogen --live-examples` checks every example page and its
  marker before it runs any provider, limits each CLI launch to 300 seconds, and
  shares one Ubuntu image and one Swarm membership across the run. It removes a
  network, config or service whose create command failed after Docker had created
  it, and a cleanup failure no longer hides the original error.

### Release Process

- The `seal`, `prepare`, `confirm`, `release` and `pages` delivery commands check
  every environment variable they read before the first request, directory or
  file. A missing, empty or malformed one, including a `GH_TOKEN` with spaces or
  non-ASCII characters, exits with status 1 and names the variable, never its
  value.
- A new push to a pull request cancels that pull request's earlier CI run. Branch
  pushes never cancel or replace each other's runs.
- CI provisioning waits up to 60 seconds for the Docker daemon to answer after its
  restart and stops before installing plugins if it doesn't. The final
  `docker info` check is limited to 30 seconds.
- The Docker plugin installer limits each download to 120 seconds, accepts a last
  checksum row without a newline, and refuses a directory where a plugin belongs.
  If activation fails or is interrupted, it restores the previous plugins.
  `scripts/install-uv.sh` runs the uv installer only after a complete, nonempty
  download.
- The Windows CI job also runs the real-pipe tests for paused output, deadlines,
  cancellation and blocked uploads.

### Internals

- `scripts/benchmark_docker_overhead.py` uses the locked project dependencies, so
  `uv run --offline --locked` and the project interpreter report the same counts.
- Integration tests wait for registry readiness and for complete stack and Swarm
  teardown instead of sleeping. Compose log tests no longer need public network
  access and always remove their project. Stand-in CLIs in the runtime tests end
  on their own timer, so a missed stop fails the test instead of hanging the job.

## 1.4.5

### Behavior Changes And Fixes

- Waiting on a Swarm service or stack no longer ends as `superseded` when the
  manager only advances `Version.Index` to record rollout progress. Replicated
  and Global targets fenced that revision, so each status update, even a
  completed, paused or failed one, ended the wait with `superseded` instead of
  letting it succeed, stay pending or return `update_failed`. They now
  fingerprint the complete desired service `Spec`, unknown fields included, so a
  change to labels, update configuration, endpoint settings or any other field
  outside the task template is `superseded` too, in each polling cycle and in
  the final recheck, for single services and stacks. An omitted `Runtime` and
  `Runtime: "container"` are still equivalent and nothing else is normalized.
  `ServiceTarget.version` still records the revision seen at capture but is
  never compared, and the waiter never recaptures the desired state. Because
  only observed specs are compared, an update that rewrites the same values
  can't be told apart from no update. A rollback restores the previous spec as the
  desired one, so waiting on the update that was rolled back is `superseded`, as
  before. Job targets keep their mode and task template fingerprint and the job
  iteration fence.
- `capture_compose()` and `wait()` on a Compose target no longer fail or end as
  `superseded` when a one-off container, such as a `docker compose run --rm`
  helper, exits between the project listing and its inspection. A single probe
  that reports exactly that listed ID missing now triggers one fresh listing and
  inspection inside the same observation, with the same deadline, limits and
  cancellation and no new timeout. Only a complete view of every selected
  service counts, with one-offs dropped. A lost, replaced or added member, or a
  changed service label or config hash, is still `superseded`. A captured
  member that disappears never relists, and a listing that still names the ID, a
  second missing container, a failed batch, a malformed reply and every other
  error behave as before.
- `wait()` no longer repeats a multi-ID `inspect` batch that already exceeded
  the per-response limit (`ObservationLimitError` with reason `response`).
  Within one wait, later chunks of that inspection kind for the same client hold
  half as many IDs, down to single probes, for Compose projects, standalone
  containers, nodes, Swarm tasks and stack service rechecks. Reference, argv and
  native limits still apply, aggregate budget exhaustion and unrelated failures
  never change the size, a failed batch still falls back to ordered single
  probes with the same first failure, and every launch attempt and byte read is
  still counted. The size is kept only for that call, so the next `wait()`
  starts fresh.
- Hydrated listings and task lookups now size their inspect launches to the
  active `observation()`. `list(hydrate=True)` on containers, images, networks,
  volumes, nodes, services, configs and secrets, every Swarm task producer
  (`service.ps()`, `node.ps()`, `stack.ps()`, `task.list()` and the handle
  `ps()` methods), the ID expansion in `stack.services()` and the node lookup
  behind `service.create(require_gpu=True)` plan their chunks with the launch
  planner. Each launch fits `max_argv_bytes` and the native limits for its
  complete argv, including a long client prefix and the format argument, using
  the launch environment resolved once for the call. A chunk still holds at most
  `max_references` and 100 references. A reference that can't launch alone gets
  the existing limit error. Only the resource kind's missing error bisects a
  chunk, and cancellation, deadlines and exhausted budgets propagate. Outside an
  observation, batching is unchanged.
- `capture_inventory()` and bounded `bulk_reload()` staging copy less. The first
  occurrence of each identity takes its freshly inspected snapshot instead of a
  deep copy, so a capture of distinct identities makes no payload copies, apart
  from builders, and holds one live payload per result at the final checkpoint
  instead of two. Repeated references still get independent copies, results
  stay independent of the client's resource cache and of each other, detached
  handles keep their configuration with freshness and pins cleared, and the
  launches don't change. Conflicts, aliases and Swarm associations are still
  checked before any cache is published, so a late failure leaves every original
  handle unchanged.
- `Controller` now rejects an unconfigured pressure class or an invalid queue
  timeout in its `AdmittedReconciliation` when you construct it, with
  `ValueError`, instead of when `reconcile` first claims an entry. A worker with
  a bad setting used to hold the claim until its lease expired. Construction
  builds one inert request through `AdmissionOwner.request`, which takes no
  pending or active capacity, consumes none of the queue timeout and touches
  neither the journal nor an adapter. An owner for another endpoint still raises
  `IdentityConflict` first. Each pass still activates a fresh request, rechecks
  the lease after waiting and marks the outcome unknown before mutation.
- `PressureGate.check()` now runs one at a time per gate. The provider sample,
  clock reading, assessment and latch update happen under one lock, so a stale
  decision can't overwrite a newer low-space reading when threads share a gate.
  A reading between the thresholds keeps pressure latched until recovery, and a
  provider or clock error leaves the latch as it was. `call()` still holds no
  lock while it creates the request, waits in the queue or runs the operation,
  so a call that queued before the latch was set fails its post-grant check while
  pressure stays latched, and counts as failed work, not queue saturation. The
  provider and clock run inside the lock and must not call the gate. The latch
  lives in memory only, reserves no capacity and doesn't survive a restart.
- `buildx.imagetools.inspect()` and `create(dry_run=True)` now parse an OCI
  manifest or index that omits the top-level `mediaType`. `Manifest.media_type`
  is `None` in that case instead of the call raising `ParsingError`. An explicit
  value and the `mediaType` alias are unchanged, `schemaVersion` is still
  required, nested descriptors parse as before, and a wrongly typed field still
  raises `ParsingError` with the same safe and raw diagnostics. Nothing is
  inferred or pulled.
- Offline fleet report validation no longer scales with the claimed `submitted`
  count. `RunReport` compared the queue-wait samples with
  `range(1, submitted + 1)`, so a tiny report claiming `sys.maxsize + 1`
  submissions raised `OverflowError` in `export` and `decide`, and a smaller
  count could exhaust memory. It now requires the number of queue-wait samples
  to equal `submitted` and each sample's number to match its position, so a
  missing, repeated or reordered ID is rejected. Both commands return the
  existing sanitized rejection with exit status 2.
- A fleet manifest with an enormous `stable_observations` no longer escapes
  validation as a traceback. A JSON integer such as `2**1024` raised
  `OverflowError` in the polling-interval check. The check keeps its float
  arithmetic while the count converts to a float and compares exactly beyond
  that, so no count limit is imposed, a window that fits exactly is still
  accepted and an impossible one is rejected through the existing budget
  validation. `scripts.fleet_contract` and `scripts.fleet_harness` print their
  existing machine-readable error and exit with status 2 without echoing input
  values.

## 1.4.4

### Behavior Changes And Fixes

- Line-delimited CLI output is now split into records at LF only. The parsers
  used `str.splitlines()`, which also breaks on a lone CR, `\x0b`, `\x0c`,
  `\x1c` to `\x1e`, U+0085, U+2028 and U+2029. Go's JSON encoder writes U+0085
  unescaped, so an `image.history()` or `image.search()` record holding it split
  in two and the whole call raised `ParsingError`. A container file named
  `a\u2028C /etc/passwd` made `container.diff()` report a change to
  `/etc/passwd`, and `FIRST=a\u2028SECOND=b` became two variables in Compose
  `config_environment()`. Now LF ends a record, one CR directly before an LF or
  at the end of the output belongs to the terminator, and every other break
  character stays inside its record. This covers `container.diff()` and
  `Container.diff()`, `image.history()` and `image.search()` with their root
  aliases, Compose `config_environment()`, `volumes()` and `stats()`,
  `buildx.disk_usage()`, `buildx.list()`, `Builder` reloads, builder inventory
  and `bulk_reload()` staging, and `buildx.history.list()`. Malformed JSON
  records still raise `ParsingError`, a path or value that contains LF itself
  is still ambiguous, and `run()` output, stream records and `top()` tables
  split as before.
- `stack.deploy()` reads its env files without newline translation and frames
  them the same way, so a value holding U+2028, U+0085 or a lone CR stays one
  assignment instead of adding a variable. LF and CRLF files parse as before,
  and the interpolation name checks still run on the merged names before the
  executable is looked up.
- Local paths that PyWhales passes as positional arguments are now encoded so
  Docker can't read them as options: a relative path starting with `-` goes out
  as `./<path>`. A file named `-weekly.tar` used to become a flag. This covers
  `container.copy()` and `docker.copy`, `Container.copy_from()` and
  `copy_to()`, `compose.cp()`, `context.export()` and `import_()`,
  `plugin.create()`, `compose.bridge.transformations.create()`,
  `image.import_()`, `buildx.build()` with `docker.build`, and
  `buildx.dap.build()`. The path isn't resolved or normalized, no `--` is
  inserted, and absolute paths, URLs, Git build contexts and raw `ref:path` copy
  strings keep their argv. `buildx.build()` encodes the context once, so every
  output branch sends the same token.
- A bare `-` still reads inherited standard input where Docker supports it: a
  copy source, an `image.import_()` source and a Buildx build context. Elsewhere
  it now raises `ValueError` before the executable is looked up: a copy
  destination, where Docker wrote a tar of the whole container path to stdout
  that PyWhales captured into memory and discarded; either `compose.cp()`
  endpoint; a plugin data directory; a transformation directory; and a
  `dap.build()` context, because the debugger owns stdin. Context `export()` and
  `import_()` keep rejecting it. `buildx.policy.test()` rejects every path that
  starts with `-`, because Buildx refuses the `./` spelling that would protect
  it. None of these messages names the path.

### Documentation

- Updated the contributor guides and the consumer skill for LF-only record
  framing and dash-leading local paths.
## 1.4.3

### Behavior Changes And Fixes

- `DockerClient(max_captured_output_bytes=...)` now also caps the text that
  non-streamed `container.logs()`, `service.logs()`, `task.logs()` and
  `compose.logs()` collect. Those calls had no byte bound, and
  `stream_buffer_bytes` limits only the queue and one record, so a chatty or
  followed log, or one long unterminated line, could grow without limit. The
  stream readers now count the combined raw stdout and stderr bytes against the
  cap as they read, with the cap snapshotted per launch. The read that passes it
  by one byte kills and reaps the local CLI and raises `ObservationLimitError`
  with reason `response`, the cap as its limit and the cap plus one as
  `measured`, once; output of exactly the cap still succeeds. Inside
  `observation()` the smaller of the cap and `max_response_bytes` applies, these
  bytes never charge `max_total_response_bytes`, and telemetry records one
  `limit` completion with stop reason `response`. Without a cap nothing changes,
  `stream=True` logs are never capped, and decoding stays strict UTF-8.
- `DockerClient(max_captured_output_bytes=...)` now also caps the output
  `image.load()` reads, which was unbounded. A path load counts the raw stdout
  and stderr bytes through the same stream readers as `logs()`. Byte or iterator
  input counts stdout in the direct archive owner, in the default and in the
  diagnostic reader mode alike, because its stderr is inherited or has its own
  `max_total_archive_stderr_bytes`. The limit is the launch snapshot, fixed
  before any input is read, and inside `observation()` the smaller of the cap and
  `max_response_bytes`, even for a scope that binds nothing else. The read that
  passes it by one byte kills and reaps the local CLI and raises
  `ObservationLimitError` with reason `response`, the limit and the limit plus
  one, once; output of exactly the cap succeeds, and `max_total_response_bytes`
  is never charged. A load that prints more than a configured cap now raises
  where it used to return its tags. Without a cap nothing changes. A path load
  also closes its stream when decoding the output fails, instead of leaving the
  child to the reclaimer.
- `DockerClient(max_captured_output_bytes=...)` now also caps the stderr that a
  failed lazy `image.save()` reads for its exception. A descendant of the failed
  CLI that kept writing stderr made that read grow without limit. With a cap the
  read stops one byte past the smaller of the cap and `max_response_bytes`, in
  the blocking read and the nonblocking drain alike, and never asks the pipe for
  more than 64 KiB at a time. That byte kills the CLI, including its process
  group where it has one, and raises `ObservationLimitError` with reason
  `response`, the limit and the limit plus one, before `NoSuchImage` or
  `DockerException` can be chosen; stderr that fits
  keeps both. Telemetry records one `limit` completion with stop reason
  `response` and `stderr_bytes` of the limit plus one. A failed save whose
  stderr passes a configured cap now raises that where it used to raise the
  CLI's own error. The archive bytes `save()` yields are never capped, nothing
  changes without a cap, and `max_total_archive_stderr_bytes` still bounds that
  stderr by its own allowance.
- `import pywhales` loads 2 modules where it loaded 99: no command-group
  wrapper, resource model or `pywhales.inventory`. Public names import their
  module on first access, the shared `docker` client is built on first read,
  once even when threads race and without looking up the executable, and
  `DockerClient()` builds no command group. It imports and creates each of its
  18 groups, and each alias into one, on first use, once per client and bound to
  that client's own config. Names, overloads and the typed surface are
  unchanged, and unknown names such as the removed `trust` group still raise
  `AttributeError`. After `import pywhales`, only `docker_client` and `enums`
  resolve as submodule attributes, so `pywhales.inventory` and
  `pywhales.exceptions` need their own import, and an alias keeps the bound
  method it first resolved.
- Every command-group wrapper module now imports cleanly as the first
  `pywhales` import. The image wrapper takes `ContainerConfig` from
  `container.models` and reaches `ContainerCLI` through the container wrapper
  module instead of from-importing it, which only worked because the package
  preloaded groups in a fixed order. Code that patches
  `pywhales.components.image.cli_wrapper.ContainerCLI` must patch
  `pywhales.components.container.cli_wrapper.ContainerCLI`. The package runs its
  deferred imports one at a time, so threads that first use different groups
  can't hit an import deadlock.
- `pywhales._observation` no longer imports `pywhales.inventory` when it is
  imported, so `CancelToken` and `observation` load without it. `observation()`
  still intersects its policy with any enclosing scope exactly as before.
  `typing.get_type_hints()` on `ObservationState` now raises `NameError`,
  because its `policy` annotation names a type only type checkers import.

### Documentation

- Updated the consumer skill for the collected-log, image-load and failed-save
  output caps and lazy package loading. It no longer says `stream_buffer_bytes`
  bounds log text collected into a string, that retained load stdout needs its
  own limit, or that `save()` is never capped.
- Corrected the telemetry guide, which still described schema 8. It now covers
  schema 11: `stop_reason` and its closed values, the `owner_demand_full`
  admission outcome, `limit` for stream buffer errors, and
  `BoundedExporter.stop_reason_counts`.

## 1.4.2

### New Features

- `CancelToken`, exported from `pywhales`, is a `threading.Event` that wakes
  blocked waits when it is set. It is accepted wherever `cancel` is:
  `observation(cancel=...)`, `convergence.wait()` and the `capture_*` helpers.
  When every token in the effective scope, enclosing scopes included, is a
  `CancelToken`, captured runs, owned streams, archive reads and convergence
  pauses wait without the 50 ms timer and stop as soon as `set()` runs. One
  plain `Event` in the scope keeps the poll, and Windows keeps its pipe slices.
  Setting a token only signals: the waiting call kills, reaps and closes its
  own launch. A token holds no registration after the wait, launch or stream
  that made it ends, and the precedence of cancellation, command deadline and
  scope expiry is unchanged.
- `DockerClient(post_exit_drain_idle_timeout=...)` (appended to `ClientConfig`
  after `max_captured_output_bytes`) bounds how long a drain may sit idle after
  the CLI exits while a process it started, such as a CLI plugin, keeps stdout
  or stderr open. The default `None` keeps today's behavior; a value is positive
  finite seconds, snapshotted per launch. When a post-exit wait sees no data for
  that long, PyWhales kills the launch, reaps it and finishes with the CLI's own
  exit status: success with the bytes captured so far, or the usual
  stderr-classified exception. It never raises `DockerTimeout`,
  `ObservationTimeout` or `ObservationLimitError`, and telemetry records an
  ordinary completion with no stop reason. It covers captured calls with and
  without `observation()`, owned streams (time blocked on a full queue or on the
  consumer doesn't count as idle) and image `save()` and `load()` archives.
  Terminal-facing and Windows launches aren't tracked as a process group, so
  there only the CLI itself is killed.
- `DockerClient(stream_stderr_retention_bytes=...)` (the last `ClientConfig`
  field) keeps only the newest N bytes of an owned stream's stderr history, and
  no more than `stream_buffer_bytes` when that is smaller. Without it a stream
  keeps every stderr byte it reads, for example from a followed `docker logs`
  on a non-TTY container. PyWhales classifies each complete stderr record as it
  arrives, so `next()` still raises the exception `get_docker_exception_type`
  returns for the full history, even after the deciding line has left the
  window. `StreamBufferLimitError` with category `stderr_history` no longer
  applies while the option is set, every record still reaches the consumer
  unchanged, and exceptions raised from such a stream carry the retained tail as
  `stderr`. The default `None` changes nothing.
- `AdmissionOwner(fair_owner_demand=True)` (keyword-only, off by default, no
  effect without `owner_demand_capacity`) refuses owner demand to a request
  that arrived after another class's head that is waiting only for owner demand
  capacity, on the immediate path and for queued grants, so one class can't
  keep overtaking another. Under `SaturationPolicy.REJECT` the request raises
  `AdmissionRejected` with `RejectionReason.OWNER_DEMAND_FULL`, counted in
  `OutcomeCounts.rejected_owner_demand_full`; under `WAIT` it queues. No
  counter, snapshot field or telemetry value is added, and schema 11 is
  unchanged.
- Offline fleet plans accept `maximum_queue_records`, a strict integer from 1 to
  1,000,000 that caps the `QueueAttempt` and `QueueBackoff` records a plan can
  retain across all its steps and repetitions. A plan over the cap fails
  validation with the fixed, payload-free error type `queue_record_cap`. When
  unset the field is omitted from serialization, so existing plans, reports and
  operation digests stay byte-identical.

### Behavior Changes And Fixes

- Create-style commands no longer spend a launch inspecting what they just
  created. Detached `container.run()` returns its `Container` from the printed
  ID, as `create()` does; `volume.create()` returns a `Volume` keyed by the
  printed name; `image.import_()` returns an `Image` from the printed ID; and
  `buildx.create()` returns a `Builder` keyed by the printed name without
  listing builders (still `None` with `leave=True`). A failure the lookup used
  to raise at creation now surfaces at the first property read or `reload()`: a
  detached `run(remove=True)` of a container that exits at once returns its
  handle instead of raising `NoSuchContainer` and losing the ID.
  `volume.clone()` runs one launch fewer. Return types, overloads and timeout
  validation are unchanged, and handles whose printed value isn't their
  identity (plugin `create()` and `install()`, a single-reference pull, tags)
  keep their lookup.
- A multi-reference `image.pull()` resolves its handles with one batch
  `image.inspect` after the transfers instead of one inspect per image. Each
  snapshot is checked against its request's ID or normalized tag and digest
  aliases, handles keep request order, and the lookup stays outside the
  transfer deadline.
- `AdmissionOwner` wakes only the requests that can now be granted, the ones a
  cancel or close ended, and `wait_drained()` callers, instead of every queued
  request on each release, cancel, timeout, shrink or close, so wakeups grow
  with grants rather than with queue length. Grants stay FIFO and head-only,
  `close()` wakes each request it rejects, and a request that isn't its class
  head leaves the queue in constant time.
- `AdmissionRequest.stream()` now exits the entered source and releases the
  permit once, as failed, when building the admitted stream fails, for example
  when the shared reclaimer can't start. The permit used to leak.
- The offline fleet simulator expires queued submissions and looks up and
  removes live resources in constant time, so large overlapping plans scale
  linearly. Event order, peaks, receipts, ledgers, cleanup order and operation
  digests are unchanged.

### Documentation

- Updated the consumer skill for `CancelToken`, the post-exit drain idle bound,
  stream stderr retention, fair owner-demand admission, lazy create-command
  handles and batched pull inspection.

### Packaging and Publishing

- The publish workflow authenticates the PyPI upload with the
  `PYPI_PUBLISH_PACKAGE_TOKEN` repository secret.
- The publication receipt no longer requires PyPI provenance, which token
  uploads can't attach. Provenance that PyPI does report must still match the
  repository, publisher workflow and sealed SHA-256.

## 1.4.0

### Breaking Changes

- The AWS SDK is no longer installed by default. Install `pywhales[ecr]` to use
  `login_ecr()` with botocore. Boto3 and s3transfer are no longer dependencies.
- `DockerClient.version()` now raises `ParsingError` for malformed JSON or
  output that doesn't match the `Version` model, where it used to raise
  `json.JSONDecodeError` or pydantic's `ValidationError`. Valid output returns
  the same `Version`.
- Identifier operands starting with `-` now raise `ValueError` before the
  executable is looked up or anything is launched, because Docker would read
  them as flags: container, image, volume, network, secret, config, plugin,
  node, service, stack, context, manifest, task, checkpoint, Buildx and
  Compose names, IDs, references and tags. The message names no operand. The
  command after the image, container or service in `run()`, `create()`,
  `execute()` and Compose `run()`/`execute()` is still passed literally, option
  values aren't checked, and no `--` is inserted, so argv for valid input is
  unchanged. `secret.create()` and `config.create()` pass a relative file path
  starting with `-` as `./<path>` and reject `-`, which Docker reads as
  standard input.

### New Features

- `DockerClient(max_captured_output_bytes=...)` (the last `ClientConfig` field)
  caps the combined captured stdout and stderr of each CLI launch outside an
  `observation()` scope, on every capture branch. The default `None` keeps
  today's behavior. The cap is snapshotted per launch. On overflow PyWhales
  kills and reaps the local CLI without the one-second drain and raises
  `ObservationLimitError` with reason `response` and the cap as its limit;
  telemetry records one `limit` completion with stop reason `response`. Inside
  an observation scope the smaller of the cap and `max_response_bytes` applies.
- `DockerClient(strict_interpolation_environment=True)` (appended after
  `compose_ansi` on `ClientConfig`) makes `stack.deploy()` and `buildx.bake()`
  reject every name that container `envs` transport reserves, such as
  `DOCKER_*`, `PYTHON*`, `LC_*` and proxy names, from env files and
  `variables`. Container environment transport is unchanged.
- Swarm task producers accept keyword-only `hydrate=True`: `service.ps()`,
  `node.ps()`, `stack.ps()`, `task.list()` and the `Service`, `Node` and
  `Stack` handle `ps()` methods. Hydrated calls return the same tasks in the
  same order with pinned snapshots from one inspect launch per 100 tasks;
  a task removed before it is inspected is omitted.
  `stack.services()` and `Stack.services()` accept `hydrate=True` too.

### Behavior Changes And Fixes

- `stack.deploy()` and every `buildx.bake()` path reject dynamic-loader names
  (`LD_*`, `DYLD_*`, any case) from env files or `variables` with `ValueError`
  before lookup. The error names neither variable nor value. `stack.deploy()`
  now reads its env files before resolving the executable.
- `stack.services()` resolves truncated service IDs with batched
  `service inspect` launches (one per 100 services) instead of inspecting each
  service separately. A service removed between listing and resolution is
  omitted from the result.
- Resource handle `repr()` no longer runs `docker inspect`, refreshes a
  snapshot or changes a pin. It shows the last held snapshot, even an expired
  one, or `<not loaded>`, and never raises.
- PyWhales now quotes the comma-separated fields it builds when a value
  contains a comma, double quote, CR or LF, the way Docker's CSV readers expect:
  Buildx `--output`, `--cache-from`, `--cache-to`, `--attest`, provenance, SBOM
  and `--driver-opt` values, service long-form options and mapping ports, and
  context endpoint fields. A key that can't be represented raises `ValueError`
  before lookup. Other values keep their argv.
- `volume.copy()` and `volume.clone()` attach the volume with
  `--mount type=volume,...` instead of `--volume`, so a name such as `/etc` can
  no longer become a host bind. They reject empty or `/`-prefixed names and
  paths that leave the volume with `ValueError` before building the helper
  image or creating the clone's destination.
- `container.stats()` and Buildx Bake `print=True` and `return_config` output
  now raise `ParsingError` for malformed JSON. Deeply nested CLI JSON raises
  `ParsingError` instead of an unclassified `RecursionError`. In safe
  diagnostics the error has no payload, cause or context; raw diagnostics chain
  the original error.
- `image.save()` without an observation scope or deadline (including a client
  `default_timeout`) streams the archive in 64 KiB chunks instead of
  newline-split pieces. Lazy saves wait for the CLI to exit without a
  0.1-second timeout that could raise `subprocess.TimeoutExpired`.

### Packaging and Publishing

- Restrict wheel and source distribution contents, verify their member paths
  and declared dependencies before delivery, and build with a hash-pinned backend.
- Use PyPI Trusted Publishing and require matching per-file provenance before
  issuing a publication receipt. Keep the GitHub token out of curl's arguments.

## 1.3.3

### Static Typing

- Closed string options now use `Literal` annotations, including container
  pull policies, cgroup namespace and isolation modes, Compose image removal
  modes, Swarm node roles and availability, service endpoint modes, stack
  image resolution, and create-profile options. Type checkers can flag typos
  without changing runtime validation or the arguments sent to Docker.
- Docker endpoint dictionaries passed to `context.create()` or `context.update()`
  (including `Context.update()`) can be annotated with `DockerContextConfigDict`,
  exported from `pywhales`. Type checkers flag unknown keys and incorrect value
  types; existing `DockerContextConfig` objects remain supported.

### Internals

- The default strict `ty` check now includes contributor scripts alongside the
  library, tests, and documentation code. The internal native JSON decoder
  exposes a recursive JSON value type rather than `Any`.

## 1.3.2

### New Features

- `GpuSupport` classifies the discovered GPU CDI names: `whole_gpus` (index
  names such as `nvidia.com/gpu=0`), `gpu_uuids` (`GPU-` values),
  `mig_devices` (`0:1` and `MIG-` values) and `gpu_count`, the number of whole
  GPUs by index, or `None` when the daemon doesn't report CDI devices.
- `pywhales.components.system.gpu` adds `GpuRequest` with `GpuRequest.parse()`,
  which reads a `--gpus` value with Docker CLI semantics,
  `GpuSupport.check_requests()`, `compose_gpu_requests()`,
  `generic_resource_requests()` and `check_generic_resources()`.
- Swarm `service.create()` accepts keyword-only `require_gpu=True`. After
  argument validation it lists the selected manager's nodes (`node ls` plus one
  batched `node inspect`), outside `timeout`, and raises `GpuSupportError` with
  reason `no_node_capacity` unless one ready, active node advertises every
  generic resource request. Requests aren't summed across nodes; placement
  constraints and capacity claimed by running tasks are ignored. Without a
  nonzero `kind=<integer>` request it raises `ValueError` before any launch.
- Compose `up()` and `run()` accept keyword-only `require_gpu=True`. Just before
  the launch, it renders `compose config` for the selected services and checks
  their `gpus`, GPU device reservations and CDI device mappings, plus those of
  their dependencies unless `dependencies=False`, against the daemon with one
  `docker system info` launch. Services scaled to 0 are skipped, except the
  `run()` target. Without a GPU request it raises `ValueError` before the probe;
  `up(services=[])` stays a no-op. Default calls never probe.

### Behavior Changes And Fixes

- Container `create()` and `run()` with `require_gpu=True` now also check a
  `gpus` count or device selection against the discovered CDI names and raise
  `GpuSupportError` with the new reason `gpu_device_missing`. Docker's CDI path
  maps `--gpus N` to indexes `0` through `N-1`. A name is checked only when the
  daemon reports names of the same form; MIG names on the `--gpus` path are never
  checked, and a host that reports no CDI names passes. Docker falls back to the
  NVIDIA runtime hook when CDI injection fails, so a refusal assumes the host's
  CDI specification is current.
- The `GpuSupportError` message now names the selected Docker daemon or Swarm.

### Documentation

- Extended the GPUs user guide with device classification, count and selection
  checks, and the Swarm service and Compose preflights; listed the new reasons in
  the exceptions guide and linked `require_gpu` from the generic resources guide.
  Updated contributor guides and the consumer skill.

## 1.3.1

### New Features

- `docker.system.gpu_support()` reports GPU evidence from the selected daemon
  (its context, host or SSH endpoint), never the machine running Python, with
  one `docker system info` launch. The frozen `GpuSupport` result, from
  `pywhales.components.system.gpu`, lists registered `nvidia` runtimes, CDI
  specification directories and discovered CDI devices; `cdi_devices` is `None`
  (unknown) on daemons older than Docker 28. NVIDIA vGPU guests and MIG slices
  appear as ordinary `nvidia.com/gpu` CDI names.
- Container `create()` and every `run()` mode, including the `docker.create` and
  `docker.run` aliases, accept keyword-only `require_gpu=True`. It probes the
  daemon before image preflight, outside the call's `timeout`, and raises
  `GpuSupportError` with reason `not_linux`, `no_gpu_driver`,
  `cdi_devices_unreported` or `cdi_device_missing`, plus the missing CDI names.
  `GpuSupportError` is not a `DockerException`. Without a `gpus` value or a CDI
  name in `devices`, it raises `ValueError` before any launch. It doesn't compare
  a `gpus=N` count against the host, and default calls never probe.
- `SystemInfo` parses the `CDISpecDirs` and `DiscoveredDevices` fields reported
  by Docker 28 and later, with the new `DeviceInfo` model.

### Behavior Changes And Fixes

- Captured daemon rejections of `--gpus` or CDI device requests now raise
  `GpuUnavailable`, a `DockerException` subclass, instead of plain
  `DockerException`. A foreground `run()` forwards stderr uncaptured and keeps
  the plain class, as do attached runs under `strict_workload_errors=True`.

### Documentation

- Added the GPUs, vGPU and CDI devices user guide, including how to request a
  number of vGPUs, and listed `GpuUnavailable` in the exceptions guide. Updated
  contributor guides and the consumer skill for daemon GPU support.

## 1.3.0

### Breaking Changes

- The `trust` command group and `DockerClient.trust` are removed because Docker
  CLI 29 no longer ships `docker trust`.
- Container `create()` and `run()` no longer accept `content_trust` or
  `kernel_memory`, `update()` no longer accepts `kernel_memory`, and `run()` no
  longer accepts `service_ports`. Docker CLI 29 deprecates or rejects those flags.
- `context.create()` raises `ValueError` before launch when `kubernetes` or
  `default_stack_orchestrator` is set, because Docker CLI 29 removed Kubernetes
  contexts. The positional parameters remain.
- Plugin `install()`, `push()` and `upgrade()` treat `disable_content_trust=True`
  as a no-op and reject `False` with `ValueError`, because the CLI dropped plugin
  content trust.

### New Features

- Container: create and run take annotations, CPU count and percent, Windows IO
  limits, umask, `use_api_socket` and `quiet`; run takes `attach` and
  `detach_keys`; commit takes `changes`; copy takes `archive`, `follow_link` and
  `quiet`; inspect takes `size`; list takes `last` and `latest`; remove takes
  `link`; stop takes `signal`; start takes checkpoint options.
  `container.port()`, `Container.port()` and `docker.port` return
  `PublishedPort` values.
- New `docker.checkpoint` group with create, list and remove for experimental
  daemons with CRIU.
- Image `history()` and `search()`, with the `docker.history` and
  `docker.search` aliases; `list(tree=True)`; pull and push `all_tags`; and
  `platform` on push, inspect, load, save and remove.
- Raw-text options return CLI text without parsing or caching: `pretty=True` on
  config, secret, node and service inspect; `verbose=True` on
  `system.disk_free()`, network and manifest inspect and `buildx.disk_usage()`;
  and Buildx `debug=True` on its typed reads.
- Network connect `gw_priority` and `link_local_ips`; network create
  `config_from`, `config_only`, `ingress`, `ipv4` and `scope`; and `force` on
  network and volume remove.
- Volume create takes Swarm cluster-volume options, `list(cluster=True)` lists
  cluster volumes, and `volume.update()` and `Volume.update()` change their
  availability.
- Service create and update take every Docker CLI 29 option, including the
  update `--*-add`/`--*-rm` pairs, and create accepts the rollout policies.
  Service `ps()` takes filters, and `task.logs()` replaces its
  `NotImplementedError` stub.
- Swarm init takes the cluster options (address pools, certificate expiry,
  dispatcher heartbeat, external CA, snapshots, task history and
  `force_new_cluster`). Node `list()` and `ps()` take filters. `stack.config()`
  is new; stack deploy takes `detach` and `quiet`, stack remove takes `detach`,
  and stack `ps()` and `services()` take filters.
- `context.show()`, `export()`, `import_()` and `update()` (plus
  `Context.update()`), manifest push `insecure`, plugin list filters, and the
  `docker.events` alias.
- Buildx: new build, bake, create, prune, remove and imagetools create options;
  `debug` on every command; `disk_usage()`; `dial_stdio()`; and the `dap`,
  `history`, `policy` and `replay` sub-CLIs under `docker.buildx`. Buildx's own
  `--timeout` is exposed as `status_timeout`.
- Compose: attach, commit, cp, export, images, scale, stats, volumes, wait, and
  `docker.compose.bridge`; config query methods and render modifiers; the
  missing flags on build, create, events, kill, logs, ps, publish, pull, push,
  restart, run, start, up and version; and the `compose_all_resources` and
  `compose_ansi` client options.

### Behavior Changes And Fixes

- `swarm.update(external_ca=...)` emits `--external-ca`; it previously sent the
  unknown flag `--external-ci`.
- Container stop and restart emit `--timeout` instead of the deprecated
  `--time`, and `commit(pause=False)` emits `--no-pause` instead of being
  ignored.
- `buildx.create(config=...)` emits `--buildkitd-config`, and Compose exec and
  run emit `--no-tty`; both replace deprecated spellings.
- Volume inspection accepts the Go-format `CreatedAt` and the empty mount point
  that pending cluster volumes report, and keeps their `ClusterVolume` data.

### Documentation

- Added the checkpoint page, the Buildx and Compose sub-CLI classes, and the new
  root aliases to the API documentation, and corrected alias links for
  `docker.export`, `docker.remove`, `docker.restart` and `docker.run`. Updated
  contributor guides and the consumer skill for Docker CLI 29.9.3, Buildx
  v0.39.0 and Compose v5.7.1.

## 1.2.5

### New Features

- Node, service, config, and secret `list(hydrate=True)` return handles with
  pinned inspection snapshots, using chunks of at most 100 resources and
  affected-chunk re-probes when resources disappear. Hydrated service listings
  first expand the truncated IDs printed by `service ls`. A removed node is
  recognized only from exact `node <ID> not found` stderr lines; timeouts,
  `NotASwarmManager`, and other failures propagate. Exception classification
  and default listings are unchanged.
- `JournalStore.renew()` and `MemoryJournalStore.renew()` extend the same
  worker's unexpired lease to store time plus a validated TTL, incrementing only
  the entry version. Convergence adapters renew explicitly through
  `ActionContext.renew_lease(ttl)` between short waits; the controller commits
  and releases with the renewed entry. A failed renewal halts the pass without an
  outcome commit, and nothing renews in the background.

### Behavior Changes And Fixes

- Convergence node waits and stack service checks, including the ready-time
  fence, use policy-sized inspection batches with ordered single-ID fallback.
  Batches never mix client configs. `NodeMissing`, failure reasons and causes,
  and deadline details match single-ID checks; outside an observation, launches
  and arguments are unchanged. `check_service()` accepts a fetched snapshot.
- Owned process, mapped, multi-image, and admitted streams dropped without
  `close()` are closed after garbage collection by one shared daemon thread,
  through the explicit close path: the local CLI is reaped, its child slot
  returned, workers joined, and any admission permit released after source exit.
  Finalizers only enqueue work. Multi-image workers are daemon threads, so an
  unclosed image group no longer blocks interpreter exit.
- Node update, promote, demote, and remove; service update, scale, rollback, and
  remove; and config and secret remove release supplied handles' pins, including
  after failed launches.
- Custom `JournalStore` implementations must provide `renew()`.

### Documentation

- Updated contributor guides and the consumer skill for Swarm hydrated listings,
  batched node and stack convergence, stream reclamation, and lease renewal.

## 1.2.1

### New Features

- `DockerClient` and `ClientConfig` accept `inherited_environment_names` to select
  the exact ambient variables inherited by CLI children. Empty collections inherit
  none; `None` preserves legacy inheritance. Explicit overlays and mandatory
  Buildx settings still apply, with one frozen selection for launch and assignment
  collision decisions across captured commands, streams, archives and inventory.
- `InspectionPolicy.max_total_archive_stderr_bytes` optionally shares a diagnostic
  allowance across direct image archive transfers, nested observations and copied
  contexts. Enabled uploads drain output concurrently and saves drain stderr while
  consumers pause. Actual stderr reads, including after child exit, count toward
  the allowance; overflow raises `total_archive_stderr` and telemetry uses
  `other_limit`. Unset behavior and aggregate-I/O exclusions remain unchanged.

### Documentation

- Updated relevant contributor guides and the consumer skill for exact inherited
  environment selection and bounded concurrent archive diagnostics.

## 1.2.0

### New Features

- Container, image, network, and volume `list(hydrate=True)` return handles with
  pinned inspection snapshots. Healthy listings use one listing launch plus one
  inspect per chunk of at most 100 resources, with exact identity matching and
  affected-chunk re-probes when resources disappear. Hydrated image listings
  deduplicate in CLI order; default listings keep their existing behavior.

### Behavior Changes And Fixes

- Ordinary resource cache expiry uses monotonic time, treats negative ages as
  expired, and reads the current cache validity period. Copying or unpickling a
  handle resets freshness and pins. Successful reload and bulk publication clear
  pins; targeted mutations also release them, including failed launches.
  Container context cleanup refreshes pinned state before stopping or removing.
- Multi-image pull and push size their worker pools to the tightest remaining
  observation child allowance, capped at four. Blocking calls use the caller's
  context; lazy streams size at first consumption in their creation context.
  Sizing reserves no slots, and saturation retains immediate launch refusal.
- Convergence task and container inspections use policy-sized batches with exact
  full-ID matching and ordered single-ID fallback. Failure reasons, causes,
  listing-order precedence, and publication of complete cycles are preserved;
  service/node inspection and standalone reference resolution remain scalar.
- Delivery GET requests retry HTTP 429, 502, 503, and 504 and selected transient
  curl failures up to three times with bounded backoff. Writes and permanent
  failures never retry. One 900-second monotonic command deadline bounds
  transport attempts, backoff, and publication confirmation polling.

### Documentation

- Updated contributor guides and the consumer skill for hydrated listings,
  snapshot lifetimes, observation-aware image transfers, and batched convergence.

## 1.1.7

### New Features

- `InspectionPolicy.max_total_io_bytes` optionally shares one managed byte budget
  across captured output, process streams, archive reads, and stdin uploads.
  Nested scopes and copied contexts charge actual reads and accepted pipe writes
  atomically, alongside existing response, stream, and stdin limits. Exact-budget
  EOF succeeds; one output detection byte can exceed the budget before
  `ObservationLimitError("total_io")` stops further participating I/O. Transfers
  retain the account after scope exit. Cleanup drains, post-exit stderr accounting,
  direct stream-stdin writes, and filename transfers remain outside this budget;
  captured input still requires an explicit stdin budget.
- `AdmissionOwner(owner_demand_capacity=...)` optionally bounds active declared
  demand across all of its classes, separately from queued demand. Immediate and
  queued grants and reservation growth share the allowance; exact fits succeed.
  Growth cannot bypass pending requests in any class when this option is enabled.
  Shrink and release wake waiters, and owned streams retain demand through source
  cleanup and in-flight reads. Owner-only rejection uses `owner_demand_full` with
  an appended saturating snapshot counter and admission telemetry outcome.
- Completion and refusal telemetry records accept keyword-only `stop_reason`
  values from a closed, payload-free vocabulary for command and scope deadlines,
  cancellation, and recognized observation limits, including `total_io`.
  `BoundedExporter.stop_reason_counts` returns detached immutable snapshots of all
  fixed reason counts. Each offer counts once, including overflow, repeated
  offers, and offers after shutdown; flush and sink failures never recount.
- Scheduled offline fleet steps accept `queue_retry_exponential` with positive
  finite `initial_seconds` and `max_seconds`, mutually exclusive with fixed
  backoff. Capped doubling avoids overflow and preserves subnormal delays,
  original deadlines, FIFO tail reentry, and attempt limits. Backoff occupies no
  queue or active capacity; launched work never retries. Plans containing the
  policy emit schedule version 3, including mixed and rejected plans, while
  legacy versions 1 and 2 and omitted-policy operation digests remain compatible.

### Behavior Changes And Fixes

- All telemetry record kinds now emit schema version 10. Existing positional
  fields and outcome meanings remain intact; ordinary success, failure, and
  explicit close have no stop reason. Selected stream stop reasons survive error
  delivery and later close. Unknown limit strings map to `other_limit` without
  retaining arbitrary text.
- Fleet report imports independently validate exponential retry histories and
  policy-bound digests. Binding version remains 1; reports stay fake-only,
  unqualified, and non-authorizing, with zero connections and unchanged `no_go`
  decisions.

### Documentation

- Updated relevant agent guides and the consumer skill for shared managed I/O,
  owner active demand, schema 10 stop attribution and exporter accounting, and
  the offline fleet retry contracts.

## 1.1.6

### New Features

- `AdmissionOwner(owner_pending_demand_capacity=...)` optionally bounds queued
  declared demand across all of its pressure classes. Exact fits are accepted;
  zero still permits immediate grants. Rejection uses
  `owner_pending_demand_full` and an appended saturating outcome counter, without
  invoking the operation or stream factory. The default remains unbounded.
- `capture_compose()` and `capture_containers()` accept default-off
  `fail_on_unhealthy=True`. An explicitly unhealthy long-running member fails
  only while running, unpaused, not restarting, and within its enabled restart
  budget. Completion members ignore health. Both observation passes can return
  cause-free `Failure(reason="unhealthy")`; reconciliation records `FAILED` with
  that closed reason and clears deadline detail without retaining health data.
- Container `create()` and all `run()` modes and root aliases accept
  `health_start_interval`: positive whole-second integers or integral-second
  `timedelta` values, validated before image preflight. Create profiles accept
  positive exact integer seconds, require an explicit
  `SecurityProfile.max_health_start_interval` ceiling, and require the selected
  runtime to declare the control only when requested. This option requires an
  operator-qualified Docker runtime supporting API 1.44+; no version probes or
  fallback are added.
- `InspectionPolicy.max_concurrent_children` optionally bounds simultaneously
  owned local CLI children across captured calls, streams, and image archive
  transfers. Nested scopes and copied contexts share atomic allowances.
  Saturation raises `ObservationLimitError` with reason `concurrent_children`
  without spawning, reading upload input, or consuming a launch attempt. Slots
  release when children are reaped, even with buffered output still undrained;
  accepted spawn failures retain their cumulative attempt charge. The default
  remains unbounded, and the limit does not count daemon workloads.

### Behavior Changes And Fixes

- All telemetry record kinds now emit schema version 8. Admission decisions add
  the closed `owner_pending_demand_full` outcome; existing field meanings,
  correlation, payload-free records, and unlocked observer delivery remain intact.

### Documentation

- Updated API documentation, relevant agent guides, and the consumer skill for
  shared queued demand, unhealthy convergence, approved startup health intervals,
  concurrent local children, and schema 8 telemetry.

## 1.1.5

### New Features

- Admission `ClassLimit.pending_demand_capacity` optionally bounds queued declared
  demand separately from pending request count and active demand. Exact fits are
  accepted; zero still permits immediate grants. Queue-demand rejection never
  invokes the operation or stream factory and has a distinct `pending_demand_full`
  reason and saturating snapshot counter. The default remains unbounded.
- `InspectionPolicy.max_total_launch_attempts` bounds accepted CLI launch
  reservations across enclosing observation scopes and copied contexts. Captured
  calls, streams, archive loads and lazy saves share atomic accounting; accepted
  reservations are not refunded after spawn or CLI failures. Inventory checks its
  complete inspection plan against remaining allowances before its first inspect,
  without reserving the whole plan. Exhaustion raises `ObservationLimitError` with
  reason `total_launch_attempts`; the default remains unbounded.
- `capture_nodes(require_leader=True)` freezes an optional leadership requirement
  into `NodeTarget`. A nonempty designated-manager subset must observe exactly one
  leader on both complete clear passes, allowing the leader identity to change.
  Omitted leader fields mean false; applicable explicit nonboolean values produce
  cause-free `malformed` outcomes. Bounded deadline detail includes
  `leader_mismatch_managers`, with reconciliation round-trip support. Checks remain
  read-only, sequential and limited to selected managers, not global leadership.
- Scheduled offline fleet steps accept fixed positive finite
  `queue_retry_backoff_seconds` with a queue lease and multiple allowed attempts.
  Backoff occupies neither queued nor active capacity, retains the original
  deadline, and is cancelled immediately on early stop while active work drains.
  Launched work is never retried. Explicit intervals preserve retry history;
  backoff schedules use local version 2 while binding version stays 1. Unset
  options preserve legacy report bytes and operation digests.

### Behavior Changes And Fixes

- All telemetry record kinds now emit schema version 7. The closed admission
  outcome vocabulary adds `pending_demand_full`; decisions remain payload-free,
  delivered outside owner locks, with no added observer overhead when disabled.
- Imported fleet histories reject unexplained retry gaps, invalid backoff or
  deadline arithmetic, false peaks, and pending work that survives an established
  early stop. Supplied backoff values bind operation digests and comparison scope.
  Reports remain offline, unqualified, and non-authorizing with zero connections
  and unchanged `no_go` decisions.

### Documentation

- Updated API documentation, agent guides, and the consumer skill for queued
  demand, shared launch reservations, schema 7, selected-manager leadership, and
  offline fleet retry contracts.

## 1.1.4

### New Features

- `capture_nodes()` and the frozen `NodeTarget` track exact, fixed Swarm node
  IDs and an explicit manager subset. Selected nodes must be ready and active,
  and designated managers must retain their role and be reachable. Success
  requires two complete all-clear passes; nodes missing after capture return
  `superseded`. Node readiness has no version fence.
- Telemetry schema 6 adds payload-free `RefusalRecord` events for preflight
  cancellation, timeout, or limit refusal. Each refusal is recorded exactly once
  without a launch or completion; earlier validation is outside this boundary,
  and lazy save preflight occurs on first iteration.

### Behavior Changes And Fixes

- Container, image, network, volume, and system prune accept keyword-only
  `timeout`, including container prune's streaming branch. `None` inherits the
  client default; an explicit timeout overrides it.
  Expiry affects only the local CLI child and does not roll back daemon work.
- Completed and rejected fleet reports bind the full normalized manifest and
  retained sanitized environment with SHA-256 digests. Imports reject tampering;
  legacy unbound reports remain readable but cannot be exported or matched.
  Baseline comparisons include the environment digest. The harness remains
  offline and its `no_go` decision is unchanged.

### Documentation

- Updated documentation, agent guides, and the consumer skill for the new
  convergence, prune deadline, telemetry, and fleet report contracts.

## 1.1.3

### New Features

- `capture_compose()` and `capture_containers()` accept `fail_on_exit=True`,
  frozen as a real boolean on their targets and disabled by default. A
  non-restarting long-running container that exits with any code returns a
  cause-free `Failure(reason="exited")` on the first complete or confirming
  pass. Completion, restarting, and restart-budget behavior remain unchanged.
  Reconciliation journals this as `FAILED` with reason `exited`, without output
  or exit code.
- `AdmissionOwner(telemetry_observer=...)` optionally emits a payload-free
  decision ID, outcome, and activation-to-decision duration in seconds. Each
  activated request produces one decision; dormant cancellation produces none,
  and unobserved requests incur no telemetry overhead. IDs correlate calls and
  stream factory, entry, iteration, and exit; observers run outside locks.
- Scheduled offline fleet steps support `queue_lease_seconds` and
  `max_queue_attempts` for bounded FIFO tail retries under the original
  deadline. Launched work is never retried; receipts include every attempt but
  retain one logical outcome and sample. Unset options preserve legacy digests
  and reports. The harness remains offline and non-authorizing.

### Behavior Changes And Fixes

- `strict_workload_errors=True` opts into exact `DockerException` classification
  for marked attached container `run`, `execute`, and `start`, and non-detached
  Compose `run` and `execute` workload failures, including captured, TTY, and
  supported stream paths. It defaults to `False`; exception attributes, detached
  and preflight classification, timeouts, cancellation, and limits are unchanged.
- Telemetry uses schema version 5 for admission decision, launch, and completion
  records. `AdmissionDecisionRecord` joins `TelemetryRecord`, `LaunchRecord`
  carries `admission_id`, and completion records join launches by `attempt_id`.

### Documentation

- Updated agent guides and the consumer skill for the new convergence, admission
  telemetry, offline fleet, and workload-error contracts.

## 1.1.2

### New Features

- `capture_containers()` and the frozen `ContainerTarget` add standalone
  containers to `pywhales.convergence.wait()`, without requiring Compose labels.
  Capture resolves distinct names or ID prefixes to fixed full container IDs;
  missing or replaced containers later return `superseded`. Long-running
  containers must be running, unpaused, not restarting, and healthy when they
  have a healthcheck. Selected completion containers must exit 0; a nonzero exit
  that is not restarting returns `completion_failed`. Optional restart budgets,
  cancellation, bounded deadline details, and the final all-clear recheck follow
  the Compose rules. Observation never mutates Docker state.
- `DockerClient(inherit_environment=False)` starts CLI children with only the
  parent's available `PATH` and `HOME`, plus `USERPROFILE` and `SYSTEMROOT` on
  Windows, before applying explicit environment overlays. Docker endpoint,
  credential, proxy, and SSH variables must be passed explicitly. The default
  remains `True`, and executable lookup still uses the process `PATH`. Isolation
  covers captured commands, streams, archives, and staged inventory capture;
  container environment collision checks use the same effective child
  environment. This does not isolate files or credential helpers in the retained
  home directory.

### Behavior Changes And Fixes

- Scalar inspect hooks for container, image, network, volume, config, secret,
  node, service, task, plugin, and context handles require exactly one JSON
  object in a single-element array. Invalid JSON and malformed response shapes
  raise `ParsingError`; safe diagnostics suppress payload-bearing exception
  chains. Reload rejects a snapshot whose immutable identity differs from the
  handle, leaving its cached snapshot and refresh time unchanged. Handles that
  track the current context skip this identity check. Batch inspection and the
  distinct builder and manifest-list response shapes retain their contracts.
- The offline fleet harness enforces each action's declared concurrency cap
  alongside the global limit for overlapping submissions. Admission remains
  strictly FIFO: a capped head blocks later actions, while queued deadlines
  continue to expire. Schedule receipts record actions, reports expose canonical
  per-action active peaks, and imports validate those peaks, action bindings,
  and declared caps. Sequential execution and operation digests stay unchanged;
  the harness remains fake-only and offline.

### Documentation

- Updated API documentation, hierarchical agent guides, and the consumer skill
  for standalone convergence, child environment inheritance, strict scalar
  snapshots, and offline fleet scheduling contracts.

## 1.1.0

### New Features

- `InspectionPolicy.max_total_stdin_bytes` bounds bytes accepted by local stdin
  pipe writes across captured input and image archive uploads. Nested scopes
  share accounting across their launches, including partial writes and transfers
  retained after scope exit. Exact-budget EOF succeeds; excess input raises
  `ObservationLimitError` with reason `total_stdin`. Budgeted captured input
  supports bytes and cooperative byte iterables while draining stdout and stderr.
- `capture_compose(max_restarts=...)` optionally requires each selected
  long-running container's current `RestartCount` to stay within a nonnegative
  budget. Over-budget services remain unsettled even when healthy; a later
  within-budget observation clears the blocker. Completion services are exempt.
  `DeadlineDetail.restart_budget_exceeded_containers` counts affected services
  from the latest complete cycle, and success still requires the final recheck.
- Swarm convergence supports `ReplicatedJob` and `GlobalJob` targets, tracking
  completion within the captured job iteration. Global jobs require explicit
  approved node IDs. Failed or rejected tasks with restart condition `none`
  return `completion_failed`; a new iteration or changed template supersedes
  the capture, while a service version change alone does not.
- `DockerClient(strict_env_transport=True)` rejects container environment and
  build-argument assignments that would otherwise fall back to literal CLI
  arguments. The default remains permissive. Rejections omit assignment names
  and values; this does not hide child environments, image history, or provenance.
- The offline fleet harness accepts explicit arrival offsets for deterministic
  overlapping submissions, FIFO admission, queue-inclusive deadlines, and
  chronological resource lifecycle simulation. Reports include validated
  per-submission schedule receipts and observed active/queued peaks. Plans
  without offsets retain sequential behavior and operation digests.
- The fleet harness exports synthetic evidence for the fleet contract reporter.
  Exported results remain unqualified, establish zero external connections,
  and never authorize a live run or a transport beyond `no_go` and `cli`.

### Behavior Changes And Fixes

- Eligible Buildx and Compose build arguments use name-only `--build-arg KEY`
  options with values in the child environment, retaining literal fallback by
  default. Compose environment values also reach configuration interpolation;
  Bake `--set` transport is unchanged.
- Compose `build` and `execute`, and container `wait` (including `docker.wait`),
  accept keyword-only local CLI deadlines. Container/service logs and system
  events reject invalid deadlines before inspection or filter processing.
  `None` inherits the client default; expiry reaps only the local CLI and does
  not roll back daemon-side work or change Docker shutdown-grace options.
- Fleet contract samples require a submission identity linking observations
  across boundaries. Assessments flag conflicting linked outcomes and aggregate
  count mismatches. Existing schema-version-1 result files without these links
  must be migrated; the shared schema version remains unchanged.
- Integration tests identify annotated manifest members by digest, wait for
  ARM64-compatible stack services to converge, and explicitly refresh service
  snapshots after scaling instead of relying on inspection-cache timing.

### Release Process And Documentation

- The Linux plugin installer supports amd64 and arm64 with architecture-specific,
  checked-in checksums, verifying both pinned plugins before replacing either.
  Delivery now requires native ARM64 Compose and Buildx smoke tests in both the
  workflow dependencies and the seal's exact successful-job contract.
- Updated API documentation and consumer skill guidance for deadlines,
  environment transport, Swarm jobs, bounded uploads, and Compose restart budgets.

## 1.0.8

### New Features

- `capture_compose()` accepts `completion_services` for selected one-shot
  services, which must exit successfully. A nonzero exit returns payload-free
  `Failure(reason="completion_failed")`; the `unfinished_completion_containers`
  counter counts affected services, not individual containers.
- Inventory capture and `bulk_reload()` support `manifest_list` resources.
  Each reference uses a singleton inspect; existing handles retain their
  `insecure` setting, and bulk reload stages cache updates until all inspections
  succeed.

### Behavior Changes

- Owned record stream return types expose `close()` and context management.
  An empty streaming image pull returns an empty context-managed stream whose
  close is idempotent, without looking up or launching the CLI.
- Eligible container, service, and Compose `envs` values move from CLI arguments
  to the child environment while preserving their values. Reserved or colliding
  names fall back to literal arguments. This is not universal secrecy: values
  may still appear in arguments or be exposed through the child environment.
  For Compose, forwarded values may also affect configuration interpolation.

### Documentation

- Updated the consumer skill guidance for the new APIs and their boundaries.

## 1.0.6

### New Features

- `InspectionPolicy.max_total_stream_bytes` optionally bounds combined stdout and
  stderr read by streams and image archive transfers in an observation scope.
  Nested scopes charge every enclosing stream budget independently of captured
  response budgets. Overflow stops the local CLI and raises
  `ObservationLimitError` with reason `total_stream`.
- Service create, update, rollback, and scale; Swarm CA and join; stack deploy;
  and plugin install and upgrade accept keyword-only local CLI timeouts. The
  service update/scale and plugin upgrade handles forward these deadlines.
  Preflight and postflight inspection remain outside the selected launch budget;
  each Swarm CA launch receives a fresh budget.

### Behavior Changes

- Buildx builder reload/list, Compose config/ls/events, system disk-free/events/info,
  and imagetools manifest parsing raise `pywhales.client_config.ParsingError` for
  malformed responses. This is not a `ValueError` subclass. Safe diagnostics
  suppress payload-bearing exception chains; `raw_diagnostics=True` chains the
  original parsing error. Event streams snapshot this setting at launch.
- Telemetry records use schema version 4. Observation cancellation reports
  `cancelled`, and observation-limit rejection after launch reports `limit`,
  including stream-byte budget overflow. Observation deadlines still report
  `timeout`; stream-buffer errors and `KeyboardInterrupt` remain `failure`.
  Prelaunch rejections emit no records.

### Internals

- Added an internal JSON utility with a native orjson pair and a standard-library
  compatible pair. Existing CLI decoders, canonical hashes, diagnostic files,
  delivery REST helpers, and the overhead benchmark use the compatible pair to
  preserve accepted inputs, error types, and serialized bytes.
  The fleet contract and harness, the isolated distribution smoke child, and
  test oracles stay on the standard library.

## 1.0.5

### New Features

- Capture selected Compose project services and wait for their containers to be
  running and healthy. Changed membership, service labels, or configuration
  hashes supersede the capture; a one-shot container that exits 0 remains a
  blocker.
- Inventory captures and bulk reloads support Buildx builders. Each builder
  group uses one strictly parsed listing, and cache updates publish only after
  all groups succeed.
- Image and Compose push, container start, Compose watch, and Buildx prune accept
  per-call timeouts for the local CLI. Each image transfer has its own deadline;
  the preceding image inspection and queueing are excluded. Timeout does not
  undo daemon or registry work.

### Release Process

- GitHub delivery pagination now enforces item and byte caps, rejects duplicate
  identities, and validates consistent `total_count` values for jobs and
  artifacts. Truncation of bare-array release and commit-pull listings remains
  undetectable.

## 1.0.0

### Behavior Changes

- Multi-image `pull()` and `push()` now behave like single-image transfers
  inside `observation()`: each pool task and stream worker runs in its own copy
  of the caller's context, so `pull(quiet=False)` in a scope raises the same
  `ValueError` for one image or many.
- Streams and archive transfers started inside `observation()` now honor its
  cancel tokens, deadline, and launch limits. When the scope ends first, the
  local CLI is killed and iteration raises `ObservationTimeout` or
  `ObservationCancelled`. Each transfer keeps the scope it launched with after
  the `with` block exits, and a lazy `save()` archive uses the scope active at
  its first iteration.
- Missing-resource errors are now classified only from the kind phrase that
  starts a stderr line, so a resource name or a file path no longer selects the
  exception type. For example, a missing network named `service-foo` now raises
  `NoSuchNetwork` instead of `NoSuchService`.

### New Features

- Add `NoSuchConfig`, `NoSuchSecret`, `NoSuchPlugin`, and `NoSuchContext`.
- Config, secret, plugin, and context handles gain `exists()`.
- Config, secret, plugin, and service context managers exit cleanly when their
  object was already removed; other cleanup failures still propagate.
- `config.list()`, `system.events()`, `system.prune()`, `buildx.prune()`, and
  `compose.ls()` accept an iterable of `(key, value)` filter pairs as well as a
  mapping, so a filter key can be repeated.

### Release Process

- GitHub release bodies are now the sealed `CHANGELOG.md` section for the
  released version instead of generated notes. A release fails to seal when that
  section is missing, empty, duplicated, or oversized.

## 0.6.0

### Breaking Changes

- `stack.deploy()` no longer accepts `orchestrator`; omit the argument.
- Use `client_call` instead of `client_binary`.
- Use `compose_env_files` instead of `compose_env_file`.
- Container, image, network, volume, service, and secret filters now accept an
  iterable of `(key, value)` tuples instead of a mapping.
- Set `PYWHALES_DEBUG=1` to enable execution diagnostics.
