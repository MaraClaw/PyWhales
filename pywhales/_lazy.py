"""Serialized imports behind the package's lazy names and command groups."""

from importlib import import_module
from threading import RLock
from types import ModuleType
from typing import Final

_IMPORTS: Final = RLock()


def import_lazily(name: str) -> ModuleType:
    """Import a module while no other lazy import is running.

    Command-group wrappers refer to each other through module-qualified imports.
    A thread that enters such a cycle at one module can wait for a module that
    another thread entered at a different one, and Python then raises a spurious
    ``_DeadlockError``. Running every import the package defers under one lock
    keeps threads that first use different groups from interleaving. The lock is
    reentrant, so an import that reads another lazy name carries on, and it
    covers only imports made through this function.

    Args:
        name: Absolute name of the module to import.

    Returns:
        The imported module.

    Raises:
        ImportError: If the module or one of its dependencies cannot be imported.
    """
    with _IMPORTS:
        return import_module(name)
