"""Runs the offline fleet harness CLI in process for its tests."""

import os
import subprocess
import sys
from pathlib import Path


def invoke(arguments: list[str], tmp_path: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "scripts.fleet_harness", *arguments],
        env={**os.environ, "PATH": str(tmp_path)},
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )
