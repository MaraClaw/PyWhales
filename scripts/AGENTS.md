# Scripts Guide

Contributor tooling, not installed APIs: `pyproject.toml` packages only `pywhales*`, and `scripts/` has no `__init__.py`.
Run its packages from the repository root as `python -m scripts.<package>`. The root `AGENTS.md` owns the shared safety
rules (daemon provisioning, the destructive suite, release steps) and the repo-wide Ruff and ty setup; this guide maps
what lives here.

## Local Map

| Path | Role |
| --- | --- |
| `ci-setup.sh`, `add-local-docker-registry.sh`, `download-docker-plugins.sh`, `docker-plugin-checksums.txt` | CI provisioning and plugin pins |
| `install-uv.sh` | Downloads the uv installer to a private file, then runs it once with `sh` |
| `benchmark_docker_overhead.py` | Simulated wrapper-overhead profiler |
| `fleet_contract/` | Contract editing map in `fleet_contract/AGENTS.md`; commands and semantics in its `README.md` |
| `fleet_harness/` | Simulation, transport decisions, and CLI contracts in `fleet_harness/AGENTS.md` |
| `delivery/` | Tested delivery chain; see `delivery/AGENTS.md` |

## Shell Scripts

- The root guide covers the provisioning hazards. Read these scripts; don't run them on a workstation.
- `python-package.yml` calls `ci-setup.sh` from three jobs (component, other, coverage) and `download-docker-plugins.sh`
  from the amd64 and native ARM64 Compose and Buildx smoke jobs. Read those jobs before editing either script.
- `COMPOSE_VERSION` and `BUILDX_VERSION` default to 5.6.1 and 0.38.1. The script fails before downloading unless the
  checksum file holds exactly one 64-hex pin for that name, version and architecture (a last row without a newline
  counts), and it verifies both downloads with `sha256sum -c` in a staging directory before replacing anything. Keep that
  order. A bump changes the pin file and the plugin rows in `fleet_contract/fixtures/support-matrix.json`.
- Each plugin download has one deadline across all attempts: 120 s (`download_deadline`), with KILL 10 s after TERM
  (`download_kill_after`), so at most 260 s for both inside the smoke jobs' 10 minutes. `wget` gets
  `--connect-timeout=10 --read-timeout=30 --tries=3 --waitretry=5`. A deadline exits 124 and names the plugin, other
  `wget` failures keep their status, and INT and TERM exit 130 and 143. Requires bash, `wget`, `sha256sum` and a
  `timeout` with `--foreground` and `--kill-after`. Keep both limits as bare `name=seconds` lines:
  `tests/pywhales/test_plugin_installer.py` rewrites them in its copy.
- A directory, or a link to one, at `docker-compose` or `docker-buildx` is refused. Before activating, the script copies
  the existing plugins into `.backup.*` (`cp -pP`: contents, mode, links). A failed activation, INT or TERM moves the
  copies back and removes plugins that weren't there before; if a restore fails, the backup stays and its path is printed.
  Rollback restores copies, not the original inodes, and isn't crash safety or an atomic two-file swap: SIGKILL or power
  loss can leave a mixed pair plus `.download.*` or `.backup.*`, a concurrent reader can see one new and one old plugin,
  and concurrent runs aren't locked.
- `install-uv.sh` downloads `https://astral.sh/uv/install.sh` with `curl` (10 s to connect, 60 s in total) into a
  `mktemp` file and runs it with `sh` only if `curl` succeeded and the file isn't empty, returning the installer's
  status. The file is removed on success, failure, HUP, INT and TERM (the signals exit 129, 130, 143); a signal sent only
  to the script takes effect after `curl` or the installer returns. `python-package.yml` doesn't call it: it installs uv
  with the pinned `setup-uv` action.
- `add-local-docker-registry.sh` restarts Docker, then polls `docker version --format '{{.Server.Version}}'` (it fails while
  only the client answers) until the first success. Each probe gets 10 s or what is left of the 60 s wait, with KILL 5 s
  after TERM and 1 s between failed probes. A failed restart or an exhausted wait (about 65 s at worst) exits 1, so
  `ci-setup.sh` stops before `download-docker-plugins.sh`; its final `docker info` gets 30 s plus the same 5 s grace.
  Both scripts and their tests need a `timeout` that supports `--kill-after` (GNU coreutils on the runners). Keep the
  limits as bare `name=seconds` assignments: `tests/pywhales/test_delivery_workflows.py` rewrites them in copies.

## Benchmark

- `subprocess.run` becomes a recorder and `subprocess.Popen` raises, so no Docker or child process starts. It times
  Python wrapper work, not builds. `--repetitions N` takes 1 to 1000 (default 20) and prints JSON.
- Documented runs from the root, after `uv sync --locked`: `uv run --offline --locked scripts/benchmark_docker_overhead.py`
  and `.venv/bin/python scripts/benchmark_docker_overhead.py`. Both use the project environment, so don't add an inline
  `# /// script` block: `uv` would then ignore the project and its lockfile. Timings are informational.
- `SimulatedExecution.run` raises `RuntimeError` for any CLI call without a fixture response, so a scenario that adds a
  call needs one there. Test: `tests/pywhales/test_docker_overhead_benchmark.py`.
