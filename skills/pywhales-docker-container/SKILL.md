---
name: pywhales-docker-container
description: >-
  Use the installed pywhales package to automate Docker from Python applications
  and scripts. Use when translating docker run/build/compose commands into Python,
  managing containers or images with pywhales, reading hydrated resource listings
  (including Swarm tasks),
  pulling/pushing/saving/loading images, using Buildx history and policy or
  Compose stats, cp, and wait from Python, checkpointing containers, requesting raw-text
  inspect output, selecting inherited CLI environment names,
  enforcing strict environment-only transport for container envs and build args,
  separating workload failures from Docker errors, correlating admission decisions
    with launch or preflight-refusal telemetry, attributing stops and counting offered
    stop reasons, bounding owner active and class/owner queued admission demand,
    shared IO bytes, archive stderr, CLI launch attempts and concurrent children, inspection and archive
   uploads, bounding prune CLI launches, approving startup health intervals,
   requesting GPUs, NVIDIA vGPU/MIG or CDI devices and checking a remote
   daemon's GPU support before running,
   waiting for Swarm node readiness with optional designated-manager leadership,
   or service/job/stack, Compose project, or standalone container convergence with
   completion, restart budgets, and opt-in exit or unhealthy failures,
  capping captured CLI output, collected log text, image load output and a
  failed image save's stderr per launch, bounding idle post-exit pipe draining,
  capping owned-stream stderr retention, waking waits with `CancelToken`,
  keeping one admission class from overtaking another's owner demand, lazy
  handles from create commands, strict stack and bake interpolation
  environments, dash-leading operand errors and local path encoding, LF-only
  output records, the `pywhales[ecr]` extra for
  `login_ecr`, or troubleshooting pywhales usage, output types,
  streaming, and cleanup. This skill is for consuming pywhales, not developing
  or contributing to the library.
compatibility: >-
  Python >=3.14.10 with pywhales installed. Executing Docker operations requires
  the Docker CLI and the selected engine; Compose and Buildx need their plugins.
  Imports, client construction, and API introspection do not require Docker.
---

# PyWhales

Use the Python API that wraps the Docker CLI. Don't substitute Docker SDK APIs
or treat the `pywhales` console command as a Docker command runner.
This guidance describes source APIs for project version 1.4.6, which covers
Docker CLI 29.9.3, Buildx v0.39.0, and Compose v5.7.1. PyWhales forwards flags
without probing, so an older CLI or plugin can reject newer options.
An installed version string alone isn't proof of support; check actual
capabilities before use.

Work in the user's application or script with the installed package. A PyWhales
repository checkout, changes to its internals, and its contributor test suite
are not part of this workflow.

## Workflow

1. Identify the target context or host, project, input paths, and desired result.
   Keep existing resources separate from disposable resources the task creates.
2. Read the relevant reference below, not the whole bundle.
3. Check installed signatures, return annotations/overloads, and `help()` before
   adding unfamiliar arguments or assuming a closeable stream. For inventory,
   check supported kinds too; for Swarm waits, check the supported service modes.
   For hydrated listings, check `list(hydrate=True)` on each needed resource group,
   including node, service, config and secret, and `hydrate` on the Swarm task
   producers (`service.ps`, `node.ps`, `stack.ps`, `task.list`) and `stack.services`. For reconciliation that observes
   long rollouts, check `ActionContext.renew_lease` and `JournalStore.renew`.
   For shared IO, archive stderr, launch-attempt and child-slot budgets, bounded uploads, owner active
   and class/owner queued demand (with `fair_owner_demand`),
   `inherited_environment_names`, strict workload errors, `CancelToken` waits,
   schema-11 stop attribution, exporter counts and admission correlation,
   prune deadlines, startup health intervals and profile approvals,
   `system.gpu_support()` and `require_gpu`, the client's
   `max_captured_output_bytes`, `strict_interpolation_environment`,
   `post_exit_drain_idle_timeout` and `stream_stderr_retention_bytes`, the
   `pywhales[ecr]` extra (`botocore`) for `login_ecr`,
   and node/container convergence (including `require_leader` and
   `fail_on_unhealthy`), check the policy fields, client flags,
   record schemas, target types, and capture options rather than
   inferring support from the version string.
   See [Usage validation](references/validation.md);
   these checks need no repository checkout or running engine.
4. Translate commands into argument sequences and verified keyword arguments.
   Choose captured output, detached objects, or streaming before writing code.
5. Scope clients instead of changing the user's active Docker context. Give owned
   containers and streams explicit lifetimes; don't attach cleanup to borrowed objects.
   Reload resource handles explicitly when verifying state after a mutation;
   don't use a fixed sleep to expire their inspection cache.
6. Validate the smallest authorized scenario. Report what ran, its output type,
   cleanup, and any unavailable engine or plugin checks.

## Topic Router

| Read when | Reference |
| --- | --- |
| Setting up imports, local/remote clients, CLI prerequisites, inherited environment allowlists, default deadlines, the captured-output cap (which also bounds collected logs, image load output and a failed image save's stderr), lazy package and command-group loading, the post-exit drain idle bound, strict environment transport and interpolation environments, operand `ValueError` and dash-leading local paths, `pywhales[ecr]`, workload-error classification, GPU errors (`GpuUnavailable`, `GpuSupportError`), hydrated listings (including Swarm tasks) and snapshot lifetimes, lazy handles from create commands, inspect/reload and parsing errors (including LF-only record splitting), root aliases such as `docker.events` and `docker.port`, the removed `trust` group, confirming that a Swarm stack is gone, context changes, or raw-text option results | [Client, setup, and errors](references/client-and-errors.md) |
| Translating run/exec/ps, passing container environment values, requesting GPUs, a number of vGPUs, MIG or CDI devices and checking the target daemon's GPU support (also for Swarm services and Compose), setting startup health intervals directly or through approved profiles, waiting on containers, choosing output modes, mounting files, looking up published ports, checkpointing, bounding prune launches, capping stream stderr retention, or cleaning up containers and streams | [Containers, output, and lifecycle](references/containers-and-output.md) |
| Pulling, pushing, saving, or loading images and registry archives, including platform selection, all-tags transfers, image history and search, child-aware transfer fanout, batch handle inspection after multi-reference pulls, shared IO, upload and archive stderr budgets | [Registry transfers and archives](references/registry-and-archives.md) |
| Building images, passing build args, selecting exporters and CSV-style options, streaming builds, baking with `variables`, checking Dockerfiles, or using Buildx history, policy, replay, and debug output | [Buildx](references/buildx.md) |
| Selecting Compose files/projects, building services, running jobs, managing a stack, reading service logs or telling their stdout from stderr, or using stats, cp, wait, bridge, and config queries | [Compose](references/compose.md) |
| Observing executions and preflight refusals with schema-11 stop reasons and exporter offer counts, measuring admission waits and correlating launches/refusals, or bounding concurrent work, owner active demand and class/owner queued demand with admission, including fair owner-demand grants | [Telemetry and admission](references/telemetry-and-admission.md) |
| Bounding shared IO bytes, launch attempts, owned local CLI children, inspection, inventory, streams, or stdin uploads; waiting for Swarm node readiness with optional leadership, services/jobs/stacks, Compose services, or standalone containers with completion, restart budgets, `fail_on_exit`, and `fail_on_unhealthy`; waking blocked waits at once with `CancelToken`; or evaluating opt-in reconciliation and lease renewal during observation | [Observation budgets and convergence](references/observation-and-convergence.md) |
| Checking installed API support and verifying the user's automation | [Usage validation](references/validation.md) |

## Quick Translation

| Docker CLI intent | PyWhales entry point |
| --- | --- |
| `docker run ...` | `docker.run(image, ["arg", ...], ...)` |
| `docker exec ...` | `docker.execute(container, ["arg", ...])`, not `docker.exec` |
| `docker run --gpus all ...` | `docker.run(image, [...], gpus="all")`; add `require_gpu=True` to check the target first |
| `docker run --gpus 2 ...` | `docker.run(image, [...], gpus=2)`; `require_gpu=True` also checks that the daemon lists GPUs 0 and 1 when it names them by index |
| `docker run --device nvidia.com/gpu=0:1 ...` | `docker.run(image, [...], devices=["nvidia.com/gpu=0:1"])` for a vGPU or MIG CDI device |
| `docker service create --generic-resource gpu=2 ...` | `docker.service.create(image, [...], generic_resources=["gpu=2"])`; add `require_gpu=True` to check the Swarm's nodes first |
| `docker compose up` or `run` for GPU services | `client.compose.up([...], require_gpu=True)` checks the daemon against the project's GPU requests first |
| `docker ps` | `docker.ps()` or `docker.container.list()` |
| `docker build ...` | `docker.build(...)`, an alias of `docker.buildx.build(...)` |
| `docker compose ...` | A scoped `DockerClient(...).compose` namespace |

Pass commands as lists, not shell command strings. The list after the image,
container or service stays literal (`docker.run("alpine", ["ls", "-la"])`),
but an identifier operand such as a container, image or volume name that
starts with `-` raises `ValueError` before anything launches. A local path that
starts with `-` (a copy endpoint, build context or import source) goes out as
`./<path>`, so pass file names as they are, without `--`; a bare `-` means
standard input only for a copy source, build context or import source and
raises `ValueError` elsewhere. Use a shell inside the
container only when the task actually requires shell syntax. A detached run
returns a lazy `Container` handle, not logs (a container that already exited
surfaces on its first property read or `reload()`); a build doesn't always
return a local `Image`. Read the relevant output contract before consuming
either result.
