"""Shared transient share faults, independent of the archive application."""

from __future__ import annotations

import re

TRANSIENT_SHARE_ERRNOS: frozenset[int] = frozenset(
    {4, 5, 11, 100, 101, 103, 104, 107, 110, 112, 113, 116}
)
_OS_ERROR = re.compile(r"\(os error ([0-9]+)\)")


class ShareTransientError(RuntimeError):
    """Share access failed transiently; callers must leave verdicts unchanged."""


def is_transient_share_error(error: BaseException | str) -> bool:
    """Recognize Linux errno values and exact tokens throughout both exception links."""
    pending: list[BaseException | str] = [error]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, ShareTransientError):
            return True
        if isinstance(current, OSError) and current.errno in TRANSIENT_SHARE_ERRNOS:
            return True
        # Compare normalized decimal strings to avoid int conversion limits on
        # arbitrarily long messages from external tools.
        if any(
            (match.lstrip("0") or "0") in _TRANSIENT_TOKENS
            for match in _OS_ERROR.findall(str(current))
        ):
            return True
        if isinstance(current, BaseException):
            for link in (current.__cause__, current.__context__):
                if link is not None:
                    pending.append(link)
    return False


_TRANSIENT_TOKENS = frozenset(str(value) for value in TRANSIENT_SHARE_ERRNOS)
