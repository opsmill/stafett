"""Rules for the data that Stafett sends and saves."""

import json
import re

from ._errors import InvalidInputError
from ._models import JSONData

# An escaped NUL character. An even number of backslashes before it means text that only looks like one.
_NUL = re.compile(r"(?<!\\)(?:\\\\)*\\u0000")


def encode_json(name: str, value: JSONData, max_bytes: int | None = None) -> bytes:
    """Convert data to JSON. Refuse what JSON, UTF-8 or PostgreSQL cannot represent, and data that is too large."""
    try:
        text = json.dumps(value, allow_nan=False, ensure_ascii=False)
        data = text.encode()
    except (TypeError, ValueError, RecursionError) as exc:
        raise InvalidInputError(f"{name} cannot be converted to JSON: {exc}") from exc
    if max_bytes is not None and len(data) > max_bytes:
        raise InvalidInputError(f"{name} is larger than {max_bytes} bytes")
    if _NUL.search(text):
        raise InvalidInputError(f"{name} contains a NUL character, which PostgreSQL cannot store")
    return data


def clean_text(text: str, max_length: int) -> str:
    """Return text that can always be saved. Use it where an error is worse than a lost character."""
    return text.replace("\0", "").encode("utf-8", "replace").decode()[:max_length]
