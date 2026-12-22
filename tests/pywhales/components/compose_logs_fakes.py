"""Fake Compose CLI for the owned logs project cases; never launches Docker.

It answers ``up``, ``logs``, ``exec`` and ``down``, records each call, keeps a
file per project ``up`` created until ``down`` removes it, and lets
``logs --follow`` write its later output only once ``exec`` has run.
"""

import json
import sys
from pathlib import Path

_SCRIPT = """\
import json, os, socket, sys, time
from pathlib import Path

state = Path(sys.argv[1])
argv = sys.argv[2:]
reply = json.loads((state / "reply.json").read_text())
with (state / "calls.jsonl").open("a") as log:
    record = {"argv": argv, "hold": os.environ.get("PYWHALES_LOGS_HOLD")}
    log.write(json.dumps(record) + "\\n")
project = argv[argv.index("--project-name") + 1]
created = state / (project + ".created")
port = state / (project + ".port")
command = next(word for word in argv if word in ("up", "logs", "exec", "down"))
if command == "up":
    created.touch()
if command == reply["failing"]:
    sys.exit("fake compose: " + command + " failed")
if command == "logs":
    follow = "--follow" in argv
    if follow:
        server = socket.create_server(("127.0.0.1", 0))
        server.settimeout(60)
        port.write_text(str(server.getsockname()[1]))
    print(reply["stdout"], end="", flush=True)
    print(reply["stderr"], end="", flush=True)
    if follow:
        server.accept()[0].close()
        print(reply["later"], end="", flush=True)
        time.sleep(60)
elif command == "exec":
    socket.create_connection(("127.0.0.1", int(port.read_text())), timeout=10).close()
elif command == "down":
    created.unlink(missing_ok=True)
"""


def fake_compose_cli(
    tmp_path: Path,
    *,
    stdout: str,
    stderr: str,
    later: str,
    failing: str | None = None,
) -> tuple[list[str], Path]:
    """Write the fake CLI and return its ``client_call`` prefix and state directory.

    Args:
        tmp_path: Directory receiving the script and its state directory.
        stdout: Text the containers wrote to stdout.
        stderr: Text the containers wrote to stderr. Like Compose, ``logs`` writes
            it to its own stdout.
        later: Text ``logs --follow`` writes to stdout after ``exec``.
        failing: Subcommand that exits unsuccessfully. A failing ``up`` has
            already created the project; a failing ``down`` leaves it.

    Returns:
        The prefix, and the directory holding ``calls.jsonl`` and one
        ``<project>.created`` file for each project not yet removed.
    """
    state = tmp_path / "fake_compose"
    state.mkdir()
    script = tmp_path / "fake_compose_cli.py"
    script.write_text(_SCRIPT)
    reply = {"stdout": stdout, "stderr": stderr, "later": later, "failing": failing}
    (state / "reply.json").write_text(json.dumps(reply))
    return [sys.executable, str(script), str(state)], state
