"""Recognise Remanence's temporary media-readiness fence refusals.

The window and the copy-projection funnel share these fragments so a settling
tape can be watched without rebuilding a sealed batch or counting a failed try.
"""

from __future__ import annotations

import uuid


def is_settling(text: str) -> bool:
    """Match either refusal form, using only the fence and retryable states."""
    return "media-readiness fence" in text and (
        "state=media_initializing" in text or "state=becoming_ready" in text
    )


def settling_operation_id(text: str) -> str | None:
    """Return the first operation value as a canonical UUID, only if settling."""
    if not is_settling(text):
        return None
    _, marker, tail = text.partition("operation=")
    if not marker or not tail or tail[0].isspace():
        return None
    try:
        return str(uuid.UUID(tail.split(maxsplit=1)[0]))
    except (ValueError, IndexError):
        return None
