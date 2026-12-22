"""Shell regressions for the CI plugin installer and the uv bootstrap.

Tests run copies of the scripts in a temporary sandbox with fake downloaders, not
Docker or real network downloads. Installed plugin files and the downloaded uv
installer are inert fixtures.
"""

import contextlib
import hashlib
import itertools
import os
import shlex
import shutil
import signal
import stat
import subprocess
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

import pytest

SCRIPTS: Final = Path(__file__).resolve().parents[2] / "scripts"
RELEASES: Final = "https://github.com/docker"
MACHINES: Final = {"x86_64": "amd64", "aarch64": "arm64"}
ASSET_URLS: Final = {
    "compose-5.6.1-amd64": f"{RELEASES}/compose/releases/download/v5.6.1/docker-compose-linux-x86_64",
    "buildx-0.38.1-amd64": f"{RELEASES}/buildx/releases/download/v0.38.1/buildx-v0.38.1.linux-amd64",
    "compose-5.6.1-arm64": f"{RELEASES}/compose/releases/download/v5.6.1/docker-compose-linux-aarch64",
    "buildx-0.38.1-arm64": f"{RELEASES}/buildx/releases/download/v0.38.1/buildx-v0.38.1.linux-arm64",
}
FIXTURE_ASSETS: Final = {key: f"inert {key} fixture\n".encode() for key in ASSET_URLS}
VERSIONS: Final = {"compose": "5.6.1", "buildx": "0.38.1"}
EXISTING: Final = {
    "docker-compose": b"existing compose",
    "docker-buildx": b"existing buildx",
}
ARCHES: Final = pytest.mark.parametrize(
    "machine", list(MACHINES), ids=list(MACHINES.values())
)
WGET_LIMITS: Final = [
    "--connect-timeout=10",
    "--read-timeout=30",
    "--tries=3",
    "--waitretry=5",
]
UV_URL: Final = "https://astral.sh/uv/install.sh"
INERT_INSTALLER: Final = """\
printf 'ran\\n' >> "$FIXTURE_ROOT/executed"
exit "${INSTALLER_STATUS:-0}"
"""
PRIOR_STATES: Final = [
    "both",
    "compose-only",
    "buildx-only",
    "neither",
    "linked",
    "dangling",
]


def _verified_pair(arch: str) -> dict[str, bytes]:
    """Map the plugin directory a successful install for one architecture leaves."""
    return {
        f"docker-{plugin}": FIXTURE_ASSETS[f"{plugin}-{version}-{arch}"]
        for plugin, version in VERSIONS.items()
    }


def _describe(path: Path) -> tuple[object, ...]:
    """Describe an entry's kind, contents and permissions, following a link once."""
    if path.is_symlink():
        reached = _describe(path.resolve()) if path.exists() else None
        return ("link", os.readlink(path), reached)
    mode = stat.S_IMODE(path.stat().st_mode)
    if path.is_dir():
        return ("directory", sorted(os.listdir(path)), mode)
    return ("file", path.read_bytes(), mode)


def _announcing_pid(command: Sequence[str]) -> list[str]:
    """Prefix a command so that it sees its own process ID as ``INSTALLER_PID``."""
    return ["sh", "-c", 'export INSTALLER_PID=$$; exec "$@"', "sh", *command]


@dataclass(frozen=True, slots=True)
class InstallerSandbox:
    """Temporary installer checkout with isolated homes, assets, and plugin files."""

    root: Path
    process_groups: list[int] = field(default_factory=list)

    @property
    def plugins(self) -> Path:
        return self.root / "docker config" / "cli-plugins"

    @property
    def manifest(self) -> Path:
        return self.root / "scripts" / "docker-plugin-checksums.txt"

    @property
    def downloads(self) -> list[str]:
        """Return the URLs the fake wget was asked for, in request order."""
        log = self.root / "downloads"
        return log.read_text().splitlines() if log.exists() else []

    @property
    def download_arguments(self) -> list[list[str]]:
        """Return each fake wget invocation's argument list, in request order."""
        lines = (self.root / "arguments").read_text().splitlines()
        return [line.split("\t") for line in lines]

    def shorten_deadline(self) -> None:
        """Give the copied installer a two-second deadline and one-second hard kill.

        Only the sandbox copy is rewritten: the shipped script reads no override.
        """
        script = self.root / "scripts" / "download-docker-plugins.sh"
        text = script.read_text()
        for production, shortened in (
            ("\ndownload_deadline=120\n", "\ndownload_deadline=2\n"),
            ("\ndownload_kill_after=10\n", "\ndownload_kill_after=1\n"),
        ):
            assert text.count(production) == 1, f"installer lost {production!r}"
            text = text.replace(production, shortened)
        script.write_text(text)

    def assert_downloader_gone(self) -> None:
        """Assert the fake download that recorded its process ID no longer exists."""
        pid = int((self.root / "downloader.pid").read_text())
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)

    def snapshot(self) -> dict[str, tuple[object, ...]]:
        """Describe every plugin-directory entry, hidden staging included."""
        return {path.name: _describe(path) for path in self.plugins.iterdir()}

    def contents(self) -> dict[str, bytes]:
        """Map every entry of the plugin directory, hidden staging included."""
        return {
            path.name: path.read_bytes() if path.is_file() else b"<directory>"
            for path in self.plugins.iterdir()
        }

    def run(
        self,
        overrides: Mapping[str, str] | None = None,
        *,
        machine: str = "x86_64",
        system: str = "Linux",
    ) -> subprocess.CompletedProcess[str]:
        """Run the copied installer with sandboxed paths and capture its result.

        A fake wget copies local fixture assets and a fake uname reports the
        requested host. The real Bash child runs under the cutoff of ``launch``;
        nonzero exit status is returned rather than raised.

        Args:
            overrides: Environment values applied after sandbox defaults, or
                None to keep those defaults.
            machine: Machine name the fake ``uname -m`` prints.
            system: Operating system name the fake ``uname -s`` prints.

        Returns:
            The shell result with captured text stdout and stderr.
        """
        environment = {
            key: value
            for key, value in os.environ.items()
            if key not in {"COMPOSE_VERSION", "BUILDX_VERSION", "DOCKER_CONFIG"}
        }
        environment.update(
            HOME=str(self.root / "home"),
            DOCKER_CONFIG=str(self.plugins.parent),
            PATH=f"{self.root / 'bin'}{os.pathsep}{os.environ['PATH']}",
            FIXTURE_ROOT=str(self.root),
            FIXTURE_MACHINE=machine,
            FIXTURE_SYSTEM=system,
        )
        environment.update(overrides or {})
        script = self.root / "scripts" / "download-docker-plugins.sh"
        return self.launch(_announcing_pid(["bash", str(script)]), environment)

    def launch(
        self, command: Sequence[str], environment: Mapping[str, str]
    ) -> subprocess.CompletedProcess[str]:
        """Run a command in its own process group with a ten-second cutoff.

        The cutoff kills the whole group, so a hung script fails the test and leaves
        nothing behind. Survivors of a finished run live until fixture teardown, so
        that a test can observe them first.

        Returns:
            The result with captured text stdout and stderr.

        Raises:
            subprocess.TimeoutExpired: If the command outlives the cutoff.
        """
        with subprocess.Popen(
            command,
            env=dict(environment),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        ) as process:
            self.process_groups.append(process.pid)
            try:
                stdout, stderr = process.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                raise
        return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)

    def kill_leftovers(self) -> None:
        """Kill whatever finished or failed runs left in their process groups."""
        for group in self.process_groups:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(group, signal.SIGKILL)


@pytest.fixture
def sandbox(tmp_path: Path) -> Iterator[InstallerSandbox]:
    """Prepare a copied installer, local assets, and inert existing plugin files.

    Rewrite copied checksums for fixture bytes and install a fake wget and uname
    on the sandbox PATH. Pytest owns the temporary tree; preparation starts no
    process. Teardown kills any process a run left behind.

    Yields:
        A sandbox ready to launch the copied Bash installer without downloading.
    """
    for directory in ("scripts", "bin", "assets", "home"):
        (tmp_path / directory).mkdir()
    for name in ("download-docker-plugins.sh", "docker-plugin-checksums.txt"):
        shutil.copyfile(SCRIPTS / name, tmp_path / "scripts" / name)
    instance = InstallerSandbox(tmp_path)
    pins = []
    for line in instance.manifest.read_text().splitlines():
        if line.startswith("#"):
            continue
        plugin, version, arch, _digest = line.split()
        content = FIXTURE_ASSETS[f"{plugin}-{version}-{arch}"]
        (tmp_path / "assets" / f"{plugin}-{version}-{arch}").write_bytes(content)
        pins.append(
            f"{plugin} {version} {arch} {hashlib.sha256(content).hexdigest()}\n"
        )
    instance.manifest.write_text("".join(pins))
    routes = "\n".join(f"    {url}) asset={key} ;;" for key, url in ASSET_URLS.items())
    transport = tmp_path / "bin" / "wget"
    transport.write_text(
        f"""#!/usr/bin/env bash
set -euo pipefail
[[ $1 == -q && ${{@:$#-1:1}} == -O ]]
url=${{@:$#-2:1}}
target=${{@:$#}}
printf '%s\\n' "$url" >> "$FIXTURE_ROOT/downloads"
(IFS=$'\\t'; printf '%s\\n' "$*" >> "$FIXTURE_ROOT/arguments")
case "$url" in
{routes}
    *) exit 9 ;;
esac
blocked="$DOCKER_CONFIG/cli-plugins/${{BLOCK_TARGET-}}"
if [[ -n "${{BLOCK_TARGET-}}" && ! -d "$blocked" ]]; then
    rm -f -- "$blocked"
    mkdir -- "$blocked"
fi
if [[ "$asset" == "${{FAIL_ASSET-}}" ]]; then
    printf 'partial download' > "$target"
    exit 8
fi
if [[ "$asset" == "${{KILL_ASSET-}}" ]]; then
    kill -KILL $$
fi
case "$asset" in
    "${{SIGNAL_ASSET-}}" | "${{STALL_ASSET-}}" | "${{TRICKLE_ASSET-}}")
        printf '%s' "$$" > "$FIXTURE_ROOT/downloader.pid"
        printf 'partial download' > "$target"
        ;;
esac
if [[ "$asset" == "${{STALL_ASSET-}}" && -n "${{STALL_IGNORES_TERM-}}" ]]; then
    trap '' TERM
fi
if [[ "$asset" == "${{SIGNAL_ASSET-}}" ]]; then
    kill -"$SIGNAL" "$INSTALLER_PID"
    [[ "$asset" == "${{STALL_ASSET-}}" ]] || exit 0
fi
if [[ "$asset" == "${{STALL_ASSET-}}" ]]; then
    # No output pipes: the harness must see the installer exit even if this lives on.
    exec sleep 30 > /dev/null 2>&1
fi
if [[ "$asset" == "${{TRICKLE_ASSET-}}" ]]; then
    for ((tick = 0; tick < 200; tick++)); do
        printf x >> "$target"
        printf x >> "$FIXTURE_ROOT/trickled"
        sleep 0.1
    done
    exit 0
fi
if [[ -n "${{SERVE_ARCH-}}" ]]; then
    asset=${{asset%-*}}-$SERVE_ARCH
fi
cp "$FIXTURE_ROOT/assets/$asset" "$target"
"""
    )
    transport.chmod(0o755)
    host = tmp_path / "bin" / "uname"
    host.write_text(
        """#!/usr/bin/env bash
case "${1-}" in
    -s) printf '%s\\n' "$FIXTURE_SYSTEM" ;;
    -m) printf '%s\\n' "$FIXTURE_MACHINE" ;;
    *) exit 64 ;;
esac
"""
    )
    host.chmod(0o755)
    instance.plugins.mkdir(parents=True)
    for filename, content in EXISTING.items():
        (instance.plugins / filename).write_bytes(content)
    yield instance
    instance.kill_leftovers()


def test_release_manifest_contains_only_verified_current_pins() -> None:
    pins = [
        line.split()
        for line in (SCRIPTS / "docker-plugin-checksums.txt").read_text().splitlines()
        if line.strip() and not line.startswith("#")
    ]

    assert sorted(pins) == [
        [
            "buildx",
            "0.38.1",
            "amd64",
            "e25d5cd675092bb5d1d03632fdc46cdf3fede7b514dc5f023a105e00d3ce5ad4",
        ],
        [
            "buildx",
            "0.38.1",
            "arm64",
            "3b83b3731916ba433feccaaa689fe5bcdc81c641d92c8e6c2ea865dfa141c97a",
        ],
        [
            "compose",
            "5.6.1",
            "amd64",
            "47737f4236e6d3ccea7291995203f8f018058783b4c3a9469119811a0b5db8c0",
        ],
        [
            "compose",
            "5.6.1",
            "arm64",
            "42cfa75f51ad0ccf290bad37899e0038a8c10a0069e85233ecc1d53e3ff1347d",
        ],
    ]


@ARCHES
@pytest.mark.parametrize(
    "overrides",
    [
        {},
        {"COMPOSE_VERSION": "5.6.1", "BUILDX_VERSION": "0.38.1"},
    ],
    ids=["defaults", "explicit-current"],
)
def test_activates_both_verified_plugins_for_the_host_architecture(
    sandbox: InstallerSandbox, overrides: Mapping[str, str], machine: str
) -> None:
    arch = MACHINES[machine]

    result = sandbox.run(overrides, machine=machine)

    assert result.returncode == 0, result.stderr
    assert sandbox.downloads == [
        ASSET_URLS[f"compose-5.6.1-{arch}"],
        ASSET_URLS[f"buildx-0.38.1-{arch}"],
    ]
    for plugin, version in (("compose", "5.6.1"), ("buildx", "0.38.1")):
        installed = sandbox.plugins / f"docker-{plugin}"
        assert installed.read_bytes() == FIXTURE_ASSETS[f"{plugin}-{version}-{arch}"]
        assert installed.stat().st_mode & 0o777 == 0o755
    assert sorted(sandbox.contents()) == ["docker-buildx", "docker-compose"]


def test_uses_home_when_docker_config_is_empty(sandbox: InstallerSandbox) -> None:
    result = sandbox.run({"DOCKER_CONFIG": ""})

    assert result.returncode == 0, result.stderr
    plugins = sandbox.root / "home" / ".docker" / "cli-plugins"
    assert (plugins / "docker-compose").read_bytes() == FIXTURE_ASSETS[
        "compose-5.6.1-amd64"
    ]
    assert sandbox.contents() == EXISTING


@pytest.mark.parametrize(
    ("system", "machine"),
    [
        ("Darwin", "arm64"),
        ("Darwin", "x86_64"),
        ("Windows_NT", "x86_64"),
        ("Linux", "armv7l"),
        ("Linux", "i686"),
        ("Linux", "riscv64"),
        ("Linux", "ppc64le"),
        ("Linux", "arm64"),
        ("Linux", ""),
    ],
)
def test_unsupported_host_fails_before_download_or_staging(
    sandbox: InstallerSandbox, system: str, machine: str
) -> None:
    result = sandbox.run(system=system, machine=machine)

    assert result.returncode != 0
    assert "Unsupported" in result.stderr
    assert sandbox.downloads == []
    assert sandbox.contents() == EXISTING


def _seed_plugins(sandbox: InstallerSandbox, prior: str) -> None:
    """Replace the default plugin fixtures with one prior installation state."""
    compose = sandbox.plugins / "docker-compose"
    buildx = sandbox.plugins / "docker-buildx"
    compose.unlink()
    buildx.unlink()
    if prior in {"both", "compose-only"}:
        compose.write_bytes(EXISTING["docker-compose"])
        compose.chmod(0o700)
    if prior in {"both", "buildx-only", "linked", "dangling"}:
        buildx.write_bytes(EXISTING["docker-buildx"])
        buildx.chmod(0o640)
    if prior == "linked":
        vendored = sandbox.root / "vendored compose"
        vendored.write_bytes(EXISTING["docker-compose"])
        vendored.chmod(0o750)
        compose.symlink_to(vendored)
    if prior == "dangling":
        compose.symlink_to(sandbox.root / "removed compose")


def _instrument_mv(sandbox: InstallerSandbox) -> None:
    """Put an ``mv`` on the sandbox PATH that can fail or signal at a chosen move.

    Moves are named ``activate-<plugin>`` (from staging) or ``restore-<plugin>``
    (from the backup). ``FAIL_MOVES`` lists moves that fail without moving, with
    status 7 for activation and 9 for restore. After ``SIGNAL_MOVE`` succeeds the
    installer receives ``SIGNAL``.
    """
    real = shutil.which("mv")
    assert real is not None
    wrapper = sandbox.root / "bin" / "mv"
    wrapper.write_text(
        f"""#!/usr/bin/env bash
set -euo pipefail
from=${{@:$#-1:1}}
to=${{@:$#}}
case "$from" in
    */.download.*) move=activate-${{to##*/}} ;;
    */.backup.*) move=restore-${{to##*/}} ;;
    *) move=other ;;
esac
if [[ " ${{FAIL_MOVES-}} " == *" $move "* ]]; then
    if [[ $move == activate-* ]]; then exit 7; fi
    exit 9
fi
{shlex.quote(real)} "$@"
if [[ "$move" == "${{SIGNAL_MOVE-}}" ]]; then
    kill -"$SIGNAL" "$INSTALLER_PID"
fi
"""
    )
    wrapper.chmod(0o755)


@pytest.mark.parametrize("prior", PRIOR_STATES)
def test_update_replaces_any_prior_state_and_leaves_nothing_else(
    sandbox: InstallerSandbox, prior: str
) -> None:
    _seed_plugins(sandbox, prior)

    result = sandbox.run()

    assert result.returncode == 0, result.stderr
    assert sandbox.snapshot() == {
        name: ("file", content, 0o755)
        for name, content in _verified_pair("amd64").items()
    }
    if prior == "linked":
        vendored = sandbox.root / "vendored compose"
        assert vendored.read_bytes() == EXISTING["docker-compose"]


@pytest.mark.parametrize("prior", PRIOR_STATES)
def test_failed_second_move_restores_the_prior_plugins(
    sandbox: InstallerSandbox, prior: str
) -> None:
    _seed_plugins(sandbox, prior)
    _instrument_mv(sandbox)
    before = sandbox.snapshot()

    result = sandbox.run({"FAIL_MOVES": "activate-docker-buildx"})

    assert result.returncode == 7
    assert sandbox.snapshot() == before


@pytest.mark.parametrize(
    ("signal_name", "status"), [("TERM", 143), ("INT", 130)], ids=["term", "int"]
)
@pytest.mark.parametrize("prior", PRIOR_STATES)
def test_interruption_after_the_first_replacement_restores_the_prior_plugins(
    sandbox: InstallerSandbox, prior: str, signal_name: str, status: int
) -> None:
    _seed_plugins(sandbox, prior)
    _instrument_mv(sandbox)
    before = sandbox.snapshot()

    result = sandbox.run(
        {"SIGNAL_MOVE": "activate-docker-compose", "SIGNAL": signal_name}
    )

    assert result.returncode == status
    assert sandbox.snapshot() == before


@pytest.mark.parametrize("signal_name", ["TERM", "INT"])
def test_signal_during_rollback_does_not_cut_it_short(
    sandbox: InstallerSandbox, signal_name: str
) -> None:
    _seed_plugins(sandbox, "both")
    _instrument_mv(sandbox)
    before = sandbox.snapshot()

    result = sandbox.run(
        {
            "FAIL_MOVES": "activate-docker-buildx",
            "SIGNAL_MOVE": "restore-docker-compose",
            "SIGNAL": signal_name,
        }
    )

    assert result.returncode == 7
    assert sandbox.snapshot() == before


@pytest.mark.parametrize("prior", ["both", "linked"])
def test_failed_restore_keeps_a_reported_backup_of_the_originals(
    sandbox: InstallerSandbox, prior: str
) -> None:
    _seed_plugins(sandbox, prior)
    _instrument_mv(sandbox)
    before = sandbox.snapshot()

    result = sandbox.run(
        {"FAIL_MOVES": "activate-docker-buildx restore-docker-compose"}
    )

    assert result.returncode == 7
    (backup,) = sandbox.plugins.glob(".backup.*")
    assert str(backup) in result.stderr
    for saved in backup.iterdir():
        saved.replace(sandbox.plugins / saved.name)
    backup.rmdir()
    assert sandbox.snapshot() == before


def test_failed_backup_leaves_both_plugins_alone(sandbox: InstallerSandbox) -> None:
    real = shutil.which("cp")
    assert real is not None
    wrapper = sandbox.root / "bin" / "cp"
    wrapper.write_text(
        f"""#!/usr/bin/env bash
if [[ "${{@:$#}}" == */.backup.*/docker-buildx ]]; then exit 6; fi
exec {shlex.quote(real)} "$@"
"""
    )
    wrapper.chmod(0o755)
    before = sandbox.snapshot()

    result = sandbox.run()

    assert result.returncode == 6
    assert sandbox.snapshot() == before


@pytest.mark.parametrize("linked", [False, True], ids=["directory", "linked"])
@pytest.mark.parametrize("name", list(EXISTING))
def test_directory_target_fails_before_download(
    sandbox: InstallerSandbox, name: str, linked: bool
) -> None:
    target = sandbox.plugins / name
    target.unlink()
    if linked:
        elsewhere = sandbox.root / "elsewhere"
        elsewhere.mkdir()
        target.symlink_to(elsewhere)
    else:
        target.mkdir()
    before = sandbox.snapshot()

    result = sandbox.run()

    assert result.returncode != 0
    assert str(target) in result.stderr
    assert sandbox.downloads == []
    assert sandbox.snapshot() == before


@pytest.mark.parametrize("name", list(EXISTING))
def test_target_that_became_a_directory_fails_before_activation(
    sandbox: InstallerSandbox, name: str
) -> None:
    result = sandbox.run({"BLOCK_TARGET": name})

    assert result.returncode != 0
    assert len(sandbox.downloads) == 2
    assert list((sandbox.plugins / name).iterdir()) == []
    assert sorted(path.name for path in sandbox.plugins.iterdir()) == sorted(EXISTING)
    (other,) = EXISTING.keys() - {name}
    assert (sandbox.plugins / other).read_bytes() == EXISTING[other]


@ARCHES
@pytest.mark.parametrize("plugin", ["compose", "buildx"])
def test_digest_mismatch_preserves_both_existing_plugins(
    sandbox: InstallerSandbox, plugin: str, machine: str
) -> None:
    version = "5.6.1" if plugin == "compose" else "0.38.1"
    asset = f"{plugin}-{version}-{MACHINES[machine]}"
    (sandbox.root / "assets" / asset).write_bytes(b"corrupt untrusted bytes")

    result = sandbox.run(machine=machine)

    assert result.returncode != 0
    assert "FAILED" in result.stdout + result.stderr
    assert len(sandbox.downloads) == 2
    assert sandbox.contents() == EXISTING


@ARCHES
def test_other_architecture_bytes_are_rejected_for_the_host_pin(
    sandbox: InstallerSandbox, machine: str
) -> None:
    other = "arm64" if MACHINES[machine] == "amd64" else "amd64"

    result = sandbox.run({"SERVE_ARCH": other}, machine=machine)

    assert result.returncode != 0
    assert "FAILED" in result.stdout + result.stderr
    assert sandbox.contents() == EXISTING


@ARCHES
def test_download_failure_stops_and_preserves_both_existing_plugins(
    sandbox: InstallerSandbox, machine: str
) -> None:
    result = sandbox.run(
        {"FAIL_ASSET": f"buildx-0.38.1-{MACHINES[machine]}"}, machine=machine
    )

    assert result.returncode == 8
    assert "Timed out" not in result.stderr
    assert len(sandbox.downloads) == 2
    assert sandbox.contents() == EXISTING


def test_each_download_is_given_connect_read_and_retry_limits(
    sandbox: InstallerSandbox,
) -> None:
    result = sandbox.run()

    assert result.returncode == 0, result.stderr
    calls = sandbox.download_arguments
    assert [call[:-2] for call in calls] == [
        ["-q", *WGET_LIMITS, ASSET_URLS[f"{plugin}-{version}-amd64"]]
        for plugin, version in VERSIONS.items()
    ]
    assert [(call[-2], Path(call[-1]).name) for call in calls] == [
        ("-O", "docker-compose"),
        ("-O", "docker-buildx"),
    ]


@pytest.mark.parametrize(
    ("plugin", "ignores_term"),
    [("compose", False), ("buildx", False), ("buildx", True)],
    ids=["first", "second", "second-needs-kill"],
)
def test_stalled_download_times_out_and_preserves_both_existing_plugins(
    sandbox: InstallerSandbox, plugin: str, ignores_term: bool
) -> None:
    sandbox.shorten_deadline()

    result = sandbox.run(
        {
            "STALL_ASSET": f"{plugin}-{VERSIONS[plugin]}-amd64",
            "STALL_IGNORES_TERM": "1" if ignores_term else "",
        }
    )

    assert result.returncode == 124
    assert f"Timed out downloading {plugin}" in result.stderr
    assert len(sandbox.downloads) == list(VERSIONS).index(plugin) + 1
    assert sandbox.contents() == EXISTING
    sandbox.assert_downloader_gone()


def test_hard_kill_status_of_gnu_timeout_is_reported_as_a_timeout(
    sandbox: InstallerSandbox,
) -> None:
    # GNU timeout exits 137, not 124, after its hard kill; BSD timeout exits 124.
    real = shutil.which("timeout")
    assert real is not None
    wrapper = sandbox.root / "bin" / "timeout"
    wrapper.write_text(
        f"""#!/usr/bin/env bash
status=0
{shlex.quote(real)} "$@" || status=$?
if [[ $status == 124 ]]; then status=137; fi
exit "$status"
"""
    )
    wrapper.chmod(0o755)
    sandbox.shorten_deadline()

    result = sandbox.run({"STALL_ASSET": "compose-5.6.1-amd64"})

    assert result.returncode == 124
    assert "Timed out downloading compose" in result.stderr
    assert sandbox.contents() == EXISTING


def test_slow_progress_does_not_extend_the_deadline(
    sandbox: InstallerSandbox,
) -> None:
    sandbox.shorten_deadline()

    result = sandbox.run({"TRICKLE_ASSET": "buildx-0.38.1-amd64"})

    assert result.returncode == 124
    assert "Timed out downloading buildx" in result.stderr
    assert len((sandbox.root / "trickled").read_text()) > 1
    assert sandbox.contents() == EXISTING
    sandbox.assert_downloader_gone()


def test_downloader_killed_from_outside_is_not_reported_as_a_timeout(
    sandbox: InstallerSandbox,
) -> None:
    result = sandbox.run({"KILL_ASSET": "buildx-0.38.1-amd64"})

    assert result.returncode == 137
    assert "Timed out" not in result.stderr
    assert sandbox.contents() == EXISTING


@pytest.mark.parametrize(
    ("signal_name", "status"), [("TERM", 143), ("INT", 130)], ids=["term", "int"]
)
@pytest.mark.parametrize("ignores_term", [False, True], ids=["stops", "needs-kill"])
def test_interruption_stops_a_stalled_download_before_cleaning_up(
    sandbox: InstallerSandbox, ignores_term: bool, signal_name: str, status: int
) -> None:
    if ignores_term:
        sandbox.shorten_deadline()

    result = sandbox.run(
        {
            "STALL_ASSET": "buildx-0.38.1-amd64",
            "STALL_IGNORES_TERM": "1" if ignores_term else "",
            "SIGNAL_ASSET": "buildx-0.38.1-amd64",
            "SIGNAL": signal_name,
        }
    )

    assert result.returncode == status
    assert sandbox.contents() == EXISTING
    sandbox.assert_downloader_gone()


@ARCHES
@pytest.mark.parametrize(
    ("signal_name", "status"), [("TERM", 143), ("INT", 130)], ids=["term", "int"]
)
def test_interruption_removes_staging_and_preserves_both_existing_plugins(
    sandbox: InstallerSandbox, machine: str, signal_name: str, status: int
) -> None:
    result = sandbox.run(
        {
            "SIGNAL_ASSET": f"buildx-0.38.1-{MACHINES[machine]}",
            "SIGNAL": signal_name,
        },
        machine=machine,
    )

    assert result.returncode == status
    assert len(sandbox.downloads) == 2
    assert sandbox.contents() == EXISTING


@ARCHES
@pytest.mark.parametrize("variable", ["COMPOSE_VERSION", "BUILDX_VERSION"])
@pytest.mark.parametrize("version", ["99.99.99", ""])
def test_unknown_version_fails_before_download(
    sandbox: InstallerSandbox, variable: str, version: str, machine: str
) -> None:
    result = sandbox.run({variable: version}, machine=machine)

    assert result.returncode != 0
    assert sandbox.downloads == []
    assert sandbox.contents() == EXISTING


@ARCHES
@pytest.mark.parametrize("plugin", ["compose", "buildx"])
@pytest.mark.parametrize(
    "replacement",
    [
        "",
        "{key} invalid-digest\n",
        "{key} {digest}\n{key} {other}\n",
        "{key} {digest} extra\n",
        "{key} {upper}\n",
        "{key} {short}\n",
    ],
    ids=["missing", "malformed", "duplicate", "extra-field", "uppercase", "short"],
)
def test_missing_or_malformed_selected_pin_fails_before_download(
    sandbox: InstallerSandbox, replacement: str, plugin: str, machine: str
) -> None:
    arch = MACHINES[machine]
    version = "5.6.1" if plugin == "compose" else "0.38.1"
    prefix = f"{plugin} {version} {arch} "
    replaced = replacement.format(
        key=prefix.strip(),
        digest="0" * 64,
        other="1" * 64,
        upper="A" * 64,
        short="0" * 63,
    )
    lines = sandbox.manifest.read_text().splitlines(keepends=True)
    sandbox.manifest.write_text(
        "".join(replaced if line.startswith(prefix) else line for line in lines)
    )

    result = sandbox.run(machine=machine)

    assert result.returncode != 0
    assert sandbox.downloads == []
    assert sandbox.contents() == EXISTING


@ARCHES
def test_pin_for_only_the_other_architecture_does_not_authorize_download(
    sandbox: InstallerSandbox, machine: str
) -> None:
    arch = MACHINES[machine]
    lines = sandbox.manifest.read_text().splitlines(keepends=True)
    sandbox.manifest.write_text(
        "".join(line for line in lines if f" {arch} " not in line)
    )

    result = sandbox.run(machine=machine)

    assert result.returncode != 0
    assert f"No checksum pin for Linux {arch}" in result.stderr
    assert sandbox.downloads == []
    assert sandbox.contents() == EXISTING


def _move_pin_last(sandbox: InstallerSandbox, plugin: str, arch: str) -> str:
    """Make one asset's pin the final, newline-terminated manifest row and return it."""
    rows = sandbox.manifest.read_text().splitlines()
    prefix = f"{plugin} {VERSIONS[plugin]} {arch} "
    (selected,) = [row for row in rows if row.startswith(prefix)]
    rows.remove(selected)
    sandbox.manifest.write_text("".join(f"{row}\n" for row in [*rows, selected]))
    return selected


@ARCHES
@pytest.mark.parametrize("plugin", list(VERSIONS))
@pytest.mark.parametrize("ending", ["\n", ""], ids=["lf", "no-lf"])
def test_final_pin_row_authorizes_its_asset_with_or_without_a_newline(
    sandbox: InstallerSandbox, ending: str, plugin: str, machine: str
) -> None:
    arch = MACHINES[machine]
    _move_pin_last(sandbox, plugin, arch)
    text = sandbox.manifest.read_text().removesuffix("\n")
    sandbox.manifest.write_text(text + ending)

    result = sandbox.run(machine=machine)

    assert result.returncode == 0, result.stderr
    assert len(sandbox.downloads) == 2
    assert sandbox.contents() == _verified_pair(arch)


@ARCHES
@pytest.mark.parametrize("plugin", list(VERSIONS))
@pytest.mark.parametrize(
    ("keeps_valid_row", "final_row"),
    [
        (True, "{row}"),
        (True, "{key} not-a-digest"),
        (False, "{key} not-a-digest"),
        (False, "{row} extra"),
    ],
    ids=["duplicate", "malformed-duplicate", "malformed", "extra-field"],
)
def test_bad_unterminated_final_pin_fails_before_download(
    sandbox: InstallerSandbox,
    keeps_valid_row: bool,
    final_row: str,
    plugin: str,
    machine: str,
) -> None:
    row = _move_pin_last(sandbox, plugin, MACHINES[machine])
    text = sandbox.manifest.read_text()
    if not keeps_valid_row:
        text = text.removesuffix(f"{row}\n")
    key = row.rsplit(" ", 1)[0]
    sandbox.manifest.write_text(text + final_row.format(row=row, key=key))

    result = sandbox.run(machine=machine)

    assert result.returncode != 0
    assert "Invalid checksum pin" in result.stderr
    assert sandbox.downloads == []
    assert sandbox.contents() == EXISTING


@ARCHES
def test_well_formed_incorrect_pin_rejects_downloaded_bytes(
    sandbox: InstallerSandbox, machine: str
) -> None:
    arch = MACHINES[machine]
    compose = hashlib.sha256(FIXTURE_ASSETS[f"compose-5.6.1-{arch}"]).hexdigest()
    sandbox.manifest.write_text(
        f"compose 5.6.1 {arch} {compose}\nbuildx 0.38.1 {arch} {'0' * 64}\n"
    )

    result = sandbox.run(machine=machine)

    assert result.returncode != 0
    assert "FAILED" in result.stdout + result.stderr
    assert sandbox.contents() == EXISTING


def _copy_uv_bootstrap(sandbox: InstallerSandbox, response: str) -> Path:
    """Copy the uv bootstrap and give it a fake ``curl`` that delivers ``response``.

    The fake writes to ``--output``, or to stdout without one, then signals the
    installer with ``CURL_SIGNAL`` if set and exits with ``CURL_STATUS``.

    Returns:
        The copied script, with the permissions of the shipped one.
    """
    script = Path(shutil.copy(SCRIPTS / "install-uv.sh", sandbox.root / "scripts"))
    (sandbox.root / "tmp").mkdir()
    (sandbox.root / "response").write_text(response)
    transport = sandbox.root / "bin" / "curl"
    transport.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
(IFS=$'\\t'; printf '%s\\n' "$*" >> "$FIXTURE_ROOT/curl-arguments")
output=/dev/stdout
while (($#)); do
    if [[ $1 == -o || $1 == --output ]]; then
        output=$2
        shift
    fi
    shift
done
cat "$FIXTURE_ROOT/response" >> "$output"
if [[ -n "${CURL_SIGNAL-}" ]]; then
    kill -"$CURL_SIGNAL" "$INSTALLER_PID"
fi
exit "${CURL_STATUS:-0}"
"""
    )
    transport.chmod(0o755)
    return script


def _bootstrap(
    sandbox: InstallerSandbox,
    command: Sequence[str],
    overrides: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run the copied uv bootstrap with the fake ``curl`` and a private ``TMPDIR``."""
    environment = {
        **os.environ,
        "HOME": str(sandbox.root / "home"),
        "TMPDIR": str(sandbox.root / "tmp"),
        "PATH": f"{sandbox.root / 'bin'}{os.pathsep}{os.environ['PATH']}",
        "FIXTURE_ROOT": str(sandbox.root),
        **(overrides or {}),
    }
    return sandbox.launch(command, environment)


def _installer_runs(sandbox: InstallerSandbox) -> int:
    """Count how often the downloaded fixture installer ran."""
    log = sandbox.root / "executed"
    return len(log.read_text().splitlines()) if log.exists() else 0


@pytest.mark.parametrize("interpreter", [[], ["sh"]], ids=["executed", "sh"])
def test_uv_installer_runs_once_after_a_complete_download(
    sandbox: InstallerSandbox, interpreter: list[str]
) -> None:
    script = _copy_uv_bootstrap(sandbox, INERT_INSTALLER)

    result = _bootstrap(sandbox, [*interpreter, str(script)])

    assert result.returncode == 0, result.stderr
    assert _installer_runs(sandbox) == 1
    assert list((sandbox.root / "tmp").iterdir()) == []
    (call,) = (sandbox.root / "curl-arguments").read_text().splitlines()
    arguments = call.split("\t")
    values = dict(itertools.pairwise(arguments))
    assert values["--connect-timeout"] == "10"
    assert values["--max-time"] == "60"
    assert "--fail" in arguments
    assert UV_URL in arguments


@pytest.mark.parametrize(
    ("response", "curl_status", "status"),
    [("", 0, 1), ("", 7, 7), (INERT_INSTALLER, 18, 18)],
    ids=["empty", "unreachable", "cut-off"],
)
def test_incomplete_uv_download_runs_nothing(
    sandbox: InstallerSandbox, response: str, curl_status: int, status: int
) -> None:
    script = _copy_uv_bootstrap(sandbox, response)

    result = _bootstrap(sandbox, ["sh", str(script)], {"CURL_STATUS": str(curl_status)})

    assert result.returncode == status
    assert _installer_runs(sandbox) == 0
    assert list((sandbox.root / "tmp").iterdir()) == []


def test_uv_installer_failure_status_is_returned(sandbox: InstallerSandbox) -> None:
    script = _copy_uv_bootstrap(sandbox, INERT_INSTALLER)

    result = _bootstrap(sandbox, ["sh", str(script)], {"INSTALLER_STATUS": "7"})

    assert result.returncode == 7
    assert _installer_runs(sandbox) == 1
    assert list((sandbox.root / "tmp").iterdir()) == []


@pytest.mark.parametrize(
    ("signal_name", "status"),
    [("HUP", 129), ("INT", 130), ("TERM", 143)],
    ids=["hup", "int", "term"],
)
def test_interrupted_uv_download_runs_nothing(
    sandbox: InstallerSandbox, signal_name: str, status: int
) -> None:
    script = _copy_uv_bootstrap(sandbox, INERT_INSTALLER)

    result = _bootstrap(
        sandbox,
        _announcing_pid(["sh", str(script)]),
        {"CURL_SIGNAL": signal_name},
    )

    assert result.returncode == status
    assert _installer_runs(sandbox) == 0
    assert list((sandbox.root / "tmp").iterdir()) == []
