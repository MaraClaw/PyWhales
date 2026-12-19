# Command Groups

## Local Navigation

The 18 groups are `buildx`, `checkpoint`, `compose`, `config`, `container`, `context`,
`image`, `manifest`, `network`, `node`, `plugin`, `secret`, `service`, `stack`, `swarm`,
`system`, `task`, and `volume`.

- Each group's `cli_wrapper.py` holds its CLI class and resource wrappers where present.
  Its `models.py`, when present, defines typed Docker wire data.
- Empty `__init__.py` files aren't public API entry points.
- Child guides: `buildx/AGENTS.md` (also imagetools), `compose/AGENTS.md`, `container/AGENTS.md`,
  `image/AGENTS.md`, `manifest/AGENTS.md`, and `service/AGENTS.md`.

## Wrapper Changes

- Extend existing `Command` and configured prefixes; reuse shared argument helpers.
- Preserve resource-or-string `Valid*` aliases and shared conversion, not ad hoc name/ID extraction.
- Identifier operands (container, image, volume, network, secret, config, plugin, node, service, stack, context, manifest, task, checkpoint, Buildx and Compose names, IDs, references and tags) go through `utils.validate_operands()` after `validate_timeout` and before `docker_cmd`, lookup and nested preflights, so a `-` prefix raises a value-free `ValueError` before any launch. Don't validate option values, workload argv after the image, container or service (`run`/`create`/`execute`, Compose `run`/`execute`), or local paths, and never insert `--`. Positional local paths go through `utils.path_operand()` where a bare `-` means inherited stdin (container `copy()` sources, `image.import_()`, the Buildx `build()` context) and `utils.file_operand()` everywhere else (secret and config `create()`, copy destinations, Compose `cp()`, context `export()`/`import_()`, plugin `create()`, bridge `transformations.create()`, `dap.build()`), so a dash-leading name goes out as `./<path>`; `policy.test()` rejects it because Buildx refuses `./`. Encode before `docker_cmd` and lookup. Contract and details: [runtime guide](../AGENTS.md#operands-and-csv-fields).
- Build comma-separated Docker option values (Buildx `--output`, `--cache-from/to`, `--attest`, provenance, SBOM, `--driver-opt`, service long-form options and mapping ports, context endpoint fields) with `utils.format_csv_fields_for_cli()`, not `",".join`; an unrepresentable key raises `ValueError` before lookup, so format options before building the `Command`.
- Forward modern options directly; no version probes or fallbacks that silently drop options.
- Model changes need wire fixtures and static contracts; preserve existing wire aliases.
- New options are keyword-only after `*`; never insert or reorder positionals. Drop a removed keyword-only Docker
  option; keep a removed positional one and reject non-default values with a value-free `ValueError` before lookup.
- Human-readable output is a keyword-only raw-text flag with `Literal` overloads (`pretty`, `verbose`, `tree`, Buildx
  `debug`): `True` returns CLI stdout as `str`, drops the internal `--format`, and never seeds or pins caches.
- Never name a Docker duration option `timeout`; that name is the local deadline. Use names such as `status_timeout`,
  `shutdown_timeout` or `wait_timeout`.
- Container, Compose and service `envs` forwarding follows the
  [runtime environment transport contract](../AGENTS.md#container-environment-transport); keep it centralized.

## Shared Contracts

- Use `_cleanup.py::resource_cleanup` in resource `__exit__` methods. Cleanup `BaseException` plus a body failure
  form a `BaseExceptionGroup`; don't swallow either failure or narrow the catch.
  Container, Image, Volume, Network, Config, Secret, Plugin, and Service nest a `try` inside it that
  returns on only their own `NoSuch*` error; every other removal failure still reaches `resource_cleanup`.
  Context, Builder, and ManifestList use it without that `try`.
  Config, Secret, Plugin, Context, and Service `exists()` returns `False` only for that own error; other failures propagate.
- Container, image, network, volume, node, service, config and secret `list()` take keyword-only `hydrate=False` and return lists. The Swarm task producers (`service.ps()`, `node.ps()`, `stack.ps()`, `task.list()` and the `Service`/`Node`/`Stack` handle `ps()`) and `stack.services()`/`Stack.services()` take it too. Defaults stay lazy with their existing ordering and launches; hydrated images deduplicate in first-seen CLI order. Volume identity is its exact name; the others hydrate full IDs.
- `_hydration.py::hydrate_handles(handles, command, inspect_json, missing)` uses chunks of at most `HYDRATION_CHUNK_SIZE` (100), one listing plus one inspect per healthy chunk. Validate the whole response and exact identity set, map by identity, then pin that chunk's handles. Only the kind's missing-resource exception bisects the affected chunk and drops missing singletons; malformed data, other errors and observation errors (limit, cancellation, deadline) propagate. Ordinary batch `inspect()` seeds unpinned snapshots.
- Every hydrating producer builds one `command` list (`[*self.docker_cmd, "<group>", "inspect"]`, or `inspect --type task` for tasks) and passes it next to a callback that launches exactly `[*command, *ids]` through its own module's `run`. Keep the two identical: `command` is what sizes chunks, and tests patch each wrapper's `run`. Inside `observation()`, `_plan` makes a chunk at most `max_references` and the longest run whose launch fits `max_argv_bytes` and the native limits, measured once per walk with one `LaunchPlanner` and cut by `LaunchMeasurement.fitting`, both shared with convergence and the launch environment resolved once and frozen around every launch, bisected halves included. A reference that can't launch alone is its own chunk, so its launch raises the usual refusal and refusal telemetry. Outside an observation nothing is measured or frozen, and `fake_daemon` still patches `HYDRATION_CHUNK_SIZE`.
- `service list` prints truncated IDs, so hydrated service listings first expand them through `_hydration.py::resolve_identities` (`service inspect --format {{.ID}}`, which `resolve_identities(references, command, resolve_output, missing)` appends and size-counts itself): same chunk bound and planning, bisection on `NoSuchService` only, and every returned ID must begin with its request. Then `hydrate_handles` runs on full IDs. `stack.services()` always resolves its truncated IDs the same way (one `service inspect --format {{.ID}}` per chunk of 100, not one per service) and drops a service that vanishes between listing and resolution.
- Nodes have no `NoSuchNode`, and `exceptions.py` must keep classifying a missing node as plain `DockerException` for convergence's `NodeMissing`. Hydrated node listings translate locally: only a plain `DockerException` whose every stderr line is `Error response from daemon: node <requested ID> not found` bisects; timeouts, `NotASwarmManager` and other failures propagate. Never pass `DockerException` itself as the missing type. `NodeCLI.list(hydrate=True)` also serves `service.create(require_gpu=True)`, so an active observation sizes that preflight's inspects too.
- Hydrated task producers share `task/cli_wrapper.py::_listed_tasks`, which pins snapshots through `hydrate_handles` (argv `inspect --type task`) with a private `_TaskGone(DockerException)`. Its inspect callback translates only a plain `DockerException` whose every stderr line is `Error response from daemon: task <requested ID> not found`; there is no `NoSuchTask` in `exceptions.py`, and convergence's `_wire.inspect_task` still raises `TaskMissing`. Other failures propagate and vanished tasks drop.
- Create-style commands return lazy handles when the CLI prints the identity: detached `container.run()`, `volume.create()` (name), `image.import_()` (image ID) and `buildx.create()` (builder name; `None` with `leave=True`) pass `is_immutable_id=True`, so they launch nothing more and failures the lookup used to raise surface at the first property read or `reload()`. Multi-reference `image.pull()` resolves its deduplicated references with one `ImageCLI.inspect()` batch. Keep the lookup where the printed value isn't the identity (plugin `create`/`install` by name, a pull of one reference); never store a tag, alias or name as the immutable ID of a kind keyed by `id`.
- Mutation launches release supplied handles' pins even on failure: image tag/remove, network connect/disconnect/remove, volume remove/update, service update/scale/rollback/remove, node update/promote/demote/remove, and config and secret remove. Release is local to those handle instances; plain names don't invalidate other handles. Container mutation and cleanup rules live in its child guide.
- Non-streamed `logs()` of container, service, task and Compose collect through the module-level `stream_stdout_and_stderr(..., cap_output=not stream)`, so the client's `max_captured_output_bytes` (or an active scope's tighter `max_response_bytes`) bounds the raw stdout plus stderr bytes; overflow raises `ObservationLimitError` (reason `response`) once, and `stream=True` is never capped. Keep calling that module-level name (tests spy on it), keep strict UTF-8 decoding, and release the child when decoding fails. Path `image.load()` does the same with `cap_output=True`, and byte-input `load()` hands its limit to `ArchiveDeadline` instead (image guide). A failed lazy `image.save()` bounds the stderr it reads for its exception through `ArchiveDeadline.failure_stderr(limit)` and never caps its archive bytes (image guide). Contract: [runtime guide](../AGENTS.md#observation-and-subprocesses).
- Eleven scalar JSON hooks retain module-local `run()` and `-> dict[str, JsonValue]`, calling `_parse_single_inspect_json()`.
  Singleton shape and reload identity rules live in [the runtime guide](../AGENTS.md#configuration-and-policy); Builder and ManifestList keep distinct response shapes.
- Config, Node, Secret, and Service inspect use `_swarm_inspect.py::parse_swarm_inspect_results`.
  Resolve reordered responses by exact ID, then exact name (hostname for nodes), then
  unique ID prefix. Validate identities, ambiguity, snapshot consistency, and requested
  multiplicity before associating any snapshot with a resource cache.
- Context, Plugin, and Task list-valued `inspect()` each use one plural CLI call and
  `pywhales/_inspect_validation.py::parse_namespace_inspect_results`. Validate JSON shape, count, models,
  identities, and duplicate consistency for the whole response before hydrating any returned handle.
- Context names must match exactly. Full plugin IDs (64 lowercase hex characters) and task IDs
  (25 lowercase alphanumeric characters) must match exactly; other aliases retain positional association.
  Preserve request order and duplicate handles; `[]` returns without executable lookup. Don't apply these batch positional rules to scalar inspection or Swarm reordering.
- `top.py` shares table parsing, but Docker top takes `ps_args` and Compose top selects
  services with grouped-container or flat-service output. Keep those grammars separate.
  Parsed tables support scalar columns and at most one final free-text field.
  Unsupported layouts raise `TopParseError`; use explicit `raw=True` instead of guessing.
- Split line-delimited JSON or text output with `utils.split_lf_records()`, never `str.splitlines()`, which also breaks
  on CR, `\x0b`, `\x0c`, `\x1c`-`\x1e`, U+0085, U+2028 and U+2029 inside a record. The covered parsers and the
  exceptions (`top.py` tables, fixed-format ID listings) are listed in [the runtime guide](../AGENTS.md#buffers-errors-and-confidentiality).

## Local Deadlines

- A keyword-only `timeout` is positive finite seconds for the selected local CLI launch, or `None` to
  inherit `ClientConfig.default_timeout`; wrappers call `utils.validate_timeout` first. Expiry, reaping,
  and stream timing follow [the runtime guide](../AGENTS.md). No deadline undoes daemon or registry work.
- Container and Compose launch/transfer/subscription rules live in their child guides.
  Image transfers/archives and Buildx `build`/`bake`/`prune` also take `timeout`; read wrapper signatures.
- Container, image, network, volume, and system `prune()` take keyword-only `timeout`, validated before filter consumption or executable lookup. Preserve earlier positional arguments and filter grammars: system accepts mappings or pairs; the other four reject mappings. Image returns `str`; other blocking prunes return `None`, and container `stream_logs=True` returns owned `ProcessStream`. Forward the budget through both launch branches; never add an argv timeout flag or retry destructive work after timeout. Object-age filters are not execution deadlines.
- `service.logs()` and `system.events()` take keyword-only `timeout`. Service inspect preflight is outside
  the deadline; logs keep collected text or owned byte streams. Events keep `MappedProcessStream[DockerEvent]`
  (stdout-only JSON mapping, transport ownership). There's no `Service.logs()` handle API.
- `manifest.push()` and `plugin.push()` budget only the push CLI; the manifest-list inspect preflight is
  outside it. `volume.copy()`/`clone()` apply `timeout` to each helper launch, not as one total. They attach volumes with `--mount type=volume,...` (`_copy_mount`), never `--volume`, so a name such as `/etc` can't become a host bind; `_copy_mount` and `_path_in_volume` reject empty, `/`- or `-`-prefixed names and paths that leave the volume before the helper image is built or the clone's destination is created.
  `volume.update()` and `Volume.update()` take `timeout` for the cluster-volume update launch.
- Swarm and plugin calls that wait on the daemon take keyword-only `timeout`, appended after `*` so earlier
  positionals keep their binding: `service.create/update/rollback/scale` (plus `Service.update`/`scale`),
  `swarm.ca`/`join`, `stack.deploy`, and `plugin.install`/`upgrade` (plus `Plugin.upgrade`). Validation precedes
  executable lookup, env-file reads, policy options, and the `scale` inspect. `stack.deploy` orders `validate_timeout`, `validate_operands(name)`, the env-file read plus interpolation-name check, then executable lookup. The scale preflight and the
  post-install plugin inspect are outside the budget; `swarm.ca` budgets its rotate and certificate-read launches
  separately, and an expired first launch skips the read. No call gains `--detach` defaults or version probes.
- Docker option values aren't local deadlines: `plugin.enable(timeout=...)` (HTTP), container `stop_timeout`
  and `health_timeout`, Compose `down`/`restart`/`stop` `timeout`, and `up(wait_timeout=...)`.

## Test Navigation

- Group behavior: `tests/pywhales/components/test_<group>.py`; Buildx has its own subtree. Read [test selection hazards](../../tests/AGENTS.md) before collecting mixed modules.
- Shared top parsing: container/Compose component tests; root aliases: `tests/pywhales/test_docker_client.py`.
- Wire fixtures live in `tests/pywhales/components/jsons/`; static resource and top
  contracts live in `tests/pywhales/test_type_contracts.py`, with group-specific contracts
  alongside it for Buildx and Compose.
- Deadline execution/forwarding (launches, transfers, subscriptions, pruning) lives in `components/test_command_deadlines.py`
  and `components/test_deadline_forwarding.py` under `tests/pywhales/`; static shapes are in
  `tests/pywhales/test_command_deadline_types.py`.
