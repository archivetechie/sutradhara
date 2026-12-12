"""Read-only site information for console viewers."""

from __future__ import annotations

from fastapi import APIRouter, Request

from sutradhara.api.console import iso_utc, require_view, sanitize_text
from sutradhara.api.identity import parse_identity
from sutradhara.archive_report import latest_window_line
from sutradhara.site_settings import (
    preview_tools_available,
    tape_loader_label,
    window_log_path,
    window_opens,
)
from sutradhara.site_zone import site_zone

router = APIRouter()


def _stop_text(value: str | None) -> str | None:
    """JSON escapes can introduce lone surrogates even in a valid UTF-8 log."""
    if value is None:
        return None
    return sanitize_text(value).encode("utf-8", errors="replace").decode("utf-8")


@router.get("/api/ui/site")
def get_site(request: Request) -> dict[str, object]:
    """Show the site's schedule and the last window-wide stop."""
    identity = require_view(parse_identity(request.headers))
    try:
        timezone = site_zone().key
    except ValueError:
        timezone = None

    path = window_log_path()
    line = latest_window_line(path) if path is not None else None
    latest = None
    if line is not None:
        latest = {
            "date": line.date,
            "started_at": iso_utc(line.started_at),
            "ended_at": iso_utc(line.ended_at),
            "until": iso_utc(line.until) if line.until is not None else None,
            "stop_reason": _stop_text(line.stop_reason),
            "stop_detail": _stop_text(line.stop_detail)
            if identity.has_capability("can_admin")
            else None,
        }
    return {
        "tape_window": {"opens_at": window_opens(), "timezone": timezone, "latest": latest},
        "tape_loader_label": sanitize_text(tape_loader_label()),
        "preview_tools": {"available": preview_tools_available()},
    }
