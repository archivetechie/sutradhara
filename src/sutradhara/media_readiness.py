"""Recognise Remanence's media-readiness fence and tape rollover refusals.

The window and the copy-projection funnel share this match so a settling tape
can be watched without rebuilding a sealed batch or counting a failed try. Only
the first backend wrapper can introduce the FAILED_PRECONDITION fence refusal;
state and operation tokens are read from the remainder of that refusal.

Text before the wrapper is Sutradhara's own prefix and configuration (pool name).
An endpoint whose repr uses double quotes, or an action phrase containing
anything other than ASCII letter-words separated by single spaces, never
matches: the safe direction is to count the failure.

A whole forged wrapper sentence in, for example, a configured path cannot be
distinguished. Neither can a genuine write-session wrapper whose non-RPC
exception's str(exc) begins with the status and fence phrase. Closing these
residuals needs the daemon's remanence-readiness-operation-bin trailing metadata
carried into the condition record, beyond this text-only match. The daemon's
appended wait-outcome branch first needs to preserve that metadata too.
"""

from __future__ import annotations

import re
import uuid

_WRAPPER = re.compile(r"Remanence [A-Za-z.]+(?: [A-Za-z.]+)* at '[^']*' failed: ")
_ROLLOVER = re.compile(
    r"(?:RESOURCE_EXHAUSTED: whole-Object terminal-capacity rollover was reached "
    r"before Object tape motion; |FAILED_PRECONDITION: )"
    r"terminal finalization is decided, reopen against the pool to roll placement(?:\Z|: |; )"
)
_FENCE = re.compile(
    r"FAILED_PRECONDITION: [A-Za-z]+(?: [A-Za-z]+)* (?:is )?blocked by "
    r"(?:active )?media-readiness fence "
)


def is_rollover(text: str) -> bool:
    """Only the first backend wrapper can introduce a tape rollover."""
    wrapper = _WRAPPER.search(text)
    return wrapper is not None and _ROLLOVER.match(text, wrapper.end()) is not None


def _refusal_tokens(text: str) -> list[str]:
    """Read only the refusal immediately following the first backend wrapper."""
    wrapper = _WRAPPER.search(text)
    if wrapper is None:
        return []
    detail = text[wrapper.end() :]
    fence = _FENCE.match(detail)
    return [] if fence is None else detail[fence.end() :].split()


def is_settling(text: str) -> bool:
    """Match any settling state token after the backend's own fence refusal."""
    return any(
        token.startswith(("state=", "media_readiness_state="))
        and token.partition("=")[2].rstrip(":;,") in ("media_initializing", "becoming_ready")
        for token in _refusal_tokens(text)
    )


def settling_operation_id(text: str) -> str | None:
    """Return the first operation value as a canonical UUID, only if settling."""
    if not is_settling(text):
        return None
    for token in _refusal_tokens(text):
        if token.startswith("operation="):
            try:
                return str(uuid.UUID(token.partition("=")[2]))
            except ValueError:
                return None
    return None
