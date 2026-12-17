"""Rules for the byte and idle limits a client config feeds into each launch.

The client constructor and the per-launch execution policy snapshot call the
same validators, so a setting changed after construction is rejected exactly as
the constructor would have rejected it.
"""

import math


def validate_byte_budget(name: str, value: int | None) -> None:
    """Require a positive integer byte limit or no limit.

    Args:
        name: Setting name reported on failure.
        value: Byte limit; ``None`` leaves the setting unbounded.

    Raises:
        ValueError: If the value is boolean, not an integer, zero, or negative.
    """
    if value is not None and (type(value) is not int or value <= 0):
        raise ValueError(f"{name} must be a positive integer or None")


def validate_idle_timeout(value: float | None) -> None:
    """Require positive finite seconds or no post-exit idle bound.

    Args:
        value: Idle bound in seconds; ``None`` leaves draining unbounded.

    Raises:
        ValueError: If the value is boolean, not an ``int`` or ``float``,
            nonfinite, zero, negative, or too large to convert to a float.
    """
    try:
        valid = value is None or (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
            and value > 0
        )
    except OverflowError:
        valid = False
    if not valid:
        raise ValueError(
            "post_exit_drain_idle_timeout must be positive finite seconds or None"
        )
