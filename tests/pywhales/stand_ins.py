"""Escape and cleanup for stand-in CLIs that would otherwise wait forever.

A test that relies on the runtime under test to stop its child hangs the whole
job when that runtime misses a stop. Each waiting stand-in therefore starts its
own timer before anything else and leaves with ``RESCUE_STATUS`` when it fires.
Tests assert that the status never appears, so a rescued case fails.
"""

import subprocess
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager
from typing import cast
from unittest.mock import patch

RESCUE_STATUS = 86
# Well above every runtime deadline these tests set, so a working runtime never
# waits for it.
RESCUE_AFTER = 25.0


def rescued(code: str, *, after: float = RESCUE_AFTER) -> str:
    """Return child ``code`` preceded by the child's own escape timer.

    The timer is a daemon thread calling ``os._exit``, so it also ends a child
    whose main thread is blocked in a pipe read or write, and it never delays a
    child that finishes on its own.
    """
    return (
        "import os, threading\n"
        f"rescue = threading.Timer({after!r}, os._exit, ({RESCUE_STATUS},))\n"
        "rescue.daemon = True\n"
        "rescue.start()\n"
        f"{code}"
    )


def assert_not_rescued(return_code: int | None) -> None:
    """Fail a case whose stand-in was not reaped or left through its own timer."""
    assert return_code is not None, "the stand-in CLI was never reaped"
    assert return_code != RESCUE_STATUS, (
        "the stand-in CLI ended on its rescue timer: the runtime missed a stop"
    )


def reap(children: Iterable[subprocess.Popen[bytes]]) -> None:
    """Kill and wait for every stand-in that is still running."""
    for child in children:
        child.kill()  # Does nothing once the child was reaped.
        child.wait(timeout=10)


@contextmanager
def recorded_children() -> Generator[list[subprocess.Popen[bytes]]]:
    """Record every launched child and reap whatever is left on the way out."""
    processes: list[subprocess.Popen[bytes]] = []
    init = cast("Callable[..., None]", subprocess.Popen.__init__)

    def record(
        process: subprocess.Popen[bytes], *args: object, **kwargs: object
    ) -> None:
        init(process, *args, **kwargs)
        processes.append(process)

    with patch.object(subprocess.Popen, "__init__", record):
        try:
            yield processes
        finally:
            reap(processes)
