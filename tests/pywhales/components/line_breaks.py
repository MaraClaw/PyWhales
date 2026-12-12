"""Line-break characters for tests of LF-only record framing.

Docker ends every record of its line-delimited output with LF, while
`str.splitlines()` also breaks at the characters below. Each must stay inside
its record.
"""

import json
from collections.abc import Mapping

# Every character `str.splitlines()` treats as a line break, except LF.
NON_LF_BREAKS = (
    "\r",
    "\x0b",
    "\x0c",
    "\x1c",
    "\x1d",
    "\x1e",
    "\x85",
    "\u2028",
    "\u2029",
)
NON_LF_BREAK_IDS = [f"U+{ord(char):04X}" for char in NON_LF_BREAKS]

# The breaks a valid JSON record can carry unescaped: CR as whitespace between
# tokens, and the others inside a string. Go's encoder writes U+0085 that way.
JSON_BREAKS = ("\r", "\x85", "\u2028", "\u2029")
JSON_BREAK_IDS = [f"U+{ord(char):04X}" for char in JSON_BREAKS]

# The breaks JSON can carry only escaped. Two records joined by one of them
# instead of LF are one malformed line, never two records.
CONTROL_BREAKS = ("\x0b", "\x0c", "\x1c", "\x1d", "\x1e")
CONTROL_BREAK_IDS = [f"U+{ord(char):04X}" for char in CONTROL_BREAKS]


def json_line(record: Mapping[str, object], field: str, char: str) -> str:
    """Return one JSON record carrying an unescaped line-break character.

    Args:
        record: Valid record to encode.
        field: String field that receives the character, unless it is CR.
        char: Character from `JSON_BREAKS`.

    Returns:
        The record on one line, without its LF. CR separates the members;
        any other character is appended, with a tail, to `field`.
    """
    if char == "\r":
        return json.dumps(record, separators=(",\r", ":"))
    return json.dumps(
        {**record, field: f"{record[field]}{char}tail"}, ensure_ascii=False
    )


def broken_value(record: Mapping[str, object], field: str, char: str) -> object:
    """Return the value `field` parses to from `json_line(record, field, char)`."""
    return record[field] if char == "\r" else f"{record[field]}{char}tail"
