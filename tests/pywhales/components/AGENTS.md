# Component Test Selection

Paths below are relative to this directory; run commands from the repository root.
The [parent test guide](../../AGENTS.md#runtime-fixtures-and-shared-state) owns runtime fixtures, provisioning, registry, Swarm and pruning rules.
Its [JSON fixture rules](../../AGENTS.md#json-fixture-rules) also apply here.
For wrapper edits, read the production [component](../../../pywhales/components/AGENTS.md),
[Buildx/imagetools](../../../pywhales/components/buildx/AGENTS.md) and [Compose](../../../pywhales/components/compose/AGENTS.md) guides.

## Selection map

| Surface | Start here | Boundary |
| --- | --- | --- |
| Group commands, resources and wire models | `test_<group>.py`, including `test_image.py` | Mixed live, model and mocked cases; classify each test and its fixtures. |
| Hydrated container/image/network/volume listings and Swarm node/service/task/stack producers | `test_container*.py`, `test_image.py`, `test_network.py`, `test_volume.py`, `test_node.py`, `test_service*.py`, `test_task*.py`, `test_stack.py`, `test_stack_cli29.py`; helper `hydration_fakes.py` (including its task kind) | Hydration cases use in-memory CLI responses; the `test_observed_*` cases in `test_container_observed_*.py`, `test_service_observed_listings.py` and `test_task_observed.py` run real Python children behind `observation()` (`argv_fakes.py` rules; `observed_fakes.py` holds their helpers). Whole modules still mix live tests. Cache clocks/pins/copying are in `../test_client_config.py`. |
| Resource `repr()` never launching | repr cases in the resource `test_<group>.py` modules and `../test_client_config.py`; helper `repr_fakes.py` | `without_process_launches()` fails on any `Popen`, `subprocess.run` or `_run_isolated` call, even if the code catches it; no daemon. |
| Image transfer fanout under child limits | `test_image_child_limits.py`, `../test_observation.py` | Barrier/event fake children and shared account reservations; real-child stream cleanup remains in `test_image.py`. |
| Compose top, logs, events and projects | `test_compose.py` | Mocked commands, local children and live projects share one module with a collection probe. |
| Non-streamed log caps | `test_{container_logs,service_logs,compose,task_logs}.py`; helper `log_cap_fakes.py` | Recording fake Python CLI behind `DockerClient(max_captured_output_bytes=...)`; the Compose cases sit in the mixed module with its collection probe. |
| Image load output cap (path form) | `test_image.py` | Inline Python children behind `DockerClient(max_captured_output_bytes=...)`; byte-input cases are in `../test_bounded_capture.py`. |
| Buildx and registry manifests | `buildx/test_buildx_cli_wrapper.py`, `buildx/imagetools/test_imagetools_cli_wrapper.py` | Global-client integration, including cases without a runtime fixture. |
| Manifest model snapshots | `buildx/imagetools/test_models.py`, `jsons/` | The model module reads saved JSON without CLI launches; fixture directories aren't test selectors. |
| Environment forwarding across output branches | `test_env_forwarding.py`, `test_env_branch_transport.py` | Fake Python CLIs record argv/environment forwarding versus literal fallback across captured, streamed, detached and TTY branches. |
| Docker CLI 29 argv per group | `test_<group>_cli29.py`, `../test_<group>_cli29.py`, `test_checkpoint.py`, `test_task_logs.py`, `test_config_secret_pretty.py`; helper `argv_fakes.py` | Recording Python fake CLI (`make_fake_cli`, `Rule`, `calls`); no daemon. Static contracts are the sibling `../test_*_cli29_types.py` files. |
| LF-only record framing and dash-leading local paths | `test_container_launch_policy.py`, `test_container_copy.py`, `test_{image,context,plugin,stack}_cli29.py`, `../test_{buildx_core,compose}_cli29.py`, `../test_buildx_history_policy.py`, `../test_inventory_manifests.py`, `../test_utils.py`; helper `line_breaks.py` | `line_breaks.py` lists every non-LF break `str.splitlines()` honours and builds JSON records holding one; path cases pin argv and prove rejected input resolves no executable. |
| Safe/raw JSON failures and network creation | `test_cli_json_parse_errors.py`, `test_network_create.py` | Patched captures and real Python children, not Docker. |
| Launch/transfer/subscription/prune deadlines | `test_command_deadlines.py`, `test_deadline_forwarding.py` | Temporary Python CLI execution versus mocked forwarding; inspect the selected fixture. |
| Container startup health intervals | `test_container_health_interval.py` | Fake Python CLI covers whole-second create/run forwarding, root aliases and validation before preflight; static arguments/returns live in `../test_command_deadline_types.py`. |
| Modern option and return contracts | `../test_buildx_modernization.py`, `../test_compose_modernization.py` | Simulated commands and local children, distinct from installed-plugin integration. |
| Installed modern Docker capabilities | `test_docker_modern_integration.py` | Explicit `docker` mark; real executable, daemon and pinned Compose/Buildx plugins, even for dry-run/report cases. |
| Output enums, JSON values and static types | `../test_*enum_json*.py`, `../test_*types.py`, `../test_*type_contracts.py` | See the parent's static-contract rules; pytest doesn't execute `_check_*` functions. |

## Collection and shared-state traps

- The automatic `docker` mark follows `docker_client` fixture dependencies, not every CLI call. `-m 'not docker'` isn't a complete daemon-free guarantee.
- `test_compose.py` evaluates `pywhales.docker.compose.is_installed()` while importing, before marker deselection, and creates module-level clients.
- Buildx driver fixtures and imagetools call the global `docker` client; cases without `docker_client` remain unmarked. A patched test body can still enter live builder-selection fixtures.
- Imagetools `dry_run=True` still launches the installed plugin and can use registry sources; it isn't a mock boundary.
- `test_compose_build_with_dependencies` copies inputs to `tmp_path` but uses project `withdeps-test` and deletes/rebuilds fixed tags `withdeps_db` and `withdeps_app`.
- The three live `test_compose_logs_*` cases share `_owned_logs_project`: unique project, one deadline, and streams closed plus `down --volumes` on every exit. `test_owned_logs_project_*` drive it without a daemon through `compose_logs_fakes.py`. `compose logs` writes a container's stdout and stderr both to its own stdout, so the marker text, not the pipe, identifies the container channel.
- In `compose_logs.yml`, `my_service` waits on `/tmp/go` only when `PYWHALES_LOGS_HOLD` is set; otherwise it stays up 2 seconds, because `test_docker_compose_up_no_attach_services` shares the file and has to find it running.

## Explicit daemon-free samples

Model-only, with no runtime fixture or availability probe:

```bash
uv run --locked pytest tests/pywhales/components/buildx/imagetools/test_models.py -q
```

Fake-boundary selection, including real Python subprocesses, without collecting the mixed Compose/Buildx modules:

```bash
uv run --locked pytest tests/pywhales/components/test_env_forwarding.py tests/pywhales/components/test_env_branch_transport.py tests/pywhales/components/test_cli_json_parse_errors.py tests/pywhales/components/test_network_create.py -q
```

Real Python subprocesses don't imply daemon access; these samples aren't process-free tests.
All five prune deadline wrappers are covered by those two deadline modules without running Docker prune. Keep container's unconsumed-stream expiry, once-only error delivery, early close and joined cleanup covered alongside blocking partial output, defaults/overrides, validation-before-filter side effects and natural failures. Static signatures/returns live in `../test_command_deadline_types.py` and `../test_type_contracts.py`.
`bake_tests/`, `build_with_dependencies_test/`, `my_service_build/` and adjacent Compose YAML files are project inputs used by tests, not guide locations.
