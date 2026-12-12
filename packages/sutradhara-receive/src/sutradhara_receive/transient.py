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
    """Prefer structured errno over rendered paths and follow both exception links."""
    pending: list[BaseException | str] = [error]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, ShareTransientError):
            return True
        if isinstance(current, BaseException):
            cause = current.__cause__
            for link in (cause, current.__context__):
                if link is not None:
                    pending.append(link)
            # Both the OS message and an explicit wrapper can quote a filename
            # containing an error token. An implicit context can be unrelated.
            if isinstance(current, OSError):
                if current.errno in TRANSIENT_SHARE_ERRNOS:
                    return True
                if current.errno is not None:
                    continue
            elif isinstance(cause, OSError) and cause.errno is not None:
                continue
        # Compare normalized decimal strings to avoid int conversion limits on
        # arbitrarily long messages from external tools.
        if any(
            (match.lstrip("0") or "0") in _TRANSIENT_TOKENS
            for match in _OS_ERROR.findall(str(current))
        ):
            return True
    return False


_TRANSIENT_TOKENS = frozenset(str(value) for value in TRANSIENT_SHARE_ERRNOS)
