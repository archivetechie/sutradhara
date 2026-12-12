"""Viewer contract for the console's site settings and last tape window."""

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from sutradhara import site_settings
from sutradhara.api.console import sanitize_text
from tests.api.conftest import auth_headers, make_api_app


def test_site_defaults(api_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SUTRA_WINDOW_OPENS", raising=False)
    monkeypatch.delenv("SUTRA_TAPE_LOADER_LABEL", raising=False)
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "UTC")
    monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(tmp_path / "absent"))
    monkeypatch.setenv("PATH", str(tmp_path))
    client = TestClient(make_api_app(api_engine))

    response = client.get("/api/ui/site", headers=auth_headers("viewer"))

    assert response.status_code == 200
    assert response.json() == {
        "tape_window": {"opens_at": None, "timezone": "UTC", "latest": None},
        "tape_loader_label": "the administrator",
        "preview_tools": {"available": False},
    }


def test_site_requires_view(api_engine: Engine) -> None:
    client = TestClient(make_api_app(api_engine))
    response = client.get("/api/ui/site", headers=auth_headers("restore-p2"))
    assert response.status_code == 403
    assert response.json() == {
        "detail": {"error": "forbidden", "detail": "operator has no sutradhara role"}
    }


@pytest.mark.parametrize("value", [None, "", "7:30", "24:00", "01:60", "00:00 ", "\uff10\uff11:00"])
def test_opening_time_warns_once_and_never_guesses(
    value: str | None, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(site_settings, "_warned_opens", False)
    if value is None:
        monkeypatch.delenv("SUTRA_WINDOW_OPENS", raising=False)
    else:
        monkeypatch.setenv("SUTRA_WINDOW_OPENS", value)
    assert site_settings.window_opens() is None
    assert site_settings.window_opens() is None
    assert len([r for r in caplog.records if "SUTRA_WINDOW_OPENS" in r.message]) == 1
    for valid in ("00:00", "23:59"):
        monkeypatch.setenv("SUTRA_WINDOW_OPENS", valid)
        assert site_settings.window_opens() == valid


def test_site_latest_window_is_safe_for_viewers(
    api_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "window.jsonl"
    monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(log))
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Europe/London")
    monkeypatch.setenv("SUTRA_WINDOW_OPENS", "22:15")
    monkeypatch.setenv("SUTRA_TAPE_LOADER_LABEL", "  the night crew  ")
    detail = "could not read /private/host/file.mov"
    latest = {
        "date": "2026-12-10",
        "started_at": "2026-12-10T22:15:00+00:00",
        "ended_at": "2026-12-11T02:11:00+00:00",
        "until": "2026-12-11T07:30:00+00:00",
        "stop_reason": "load a blank tape",
        "stop_detail": detail,
        "last_tape": "private identifier",
        "failed": [{"said": "private failure"}],
    }
    log.write_text(json.dumps(latest) + '\n{"started_at":')
    client = TestClient(make_api_app(api_engine))
    response = client.get("/api/ui/site", headers=auth_headers("viewer"))
    assert response.status_code == 200
    assert "private" not in response.text
    assert response.json()["tape_loader_label"] == "the night crew"
    assert response.json()["tape_window"] == {
        "opens_at": "22:15",
        "timezone": "Europe/London",
        "latest": {
            "date": "2026-12-10",
            "started_at": "2026-12-10T22:15:00+00:00",
            "ended_at": "2026-12-11T02:11:00+00:00",
            "until": "2026-12-11T07:30:00+00:00",
            "stop_reason": "load a blank tape",
            "stop_detail": None,
        },
    }
    admin = client.get("/api/ui/site", headers=auth_headers("admin"))
    assert admin.status_code == 200
    assert admin.json()["tape_window"]["latest"]["stop_detail"] == sanitize_text(detail)

    monkeypatch.setenv("SUTRA_TAPE_LOADER_LABEL", "   ")
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "invalid/zone")
    monkeypatch.setenv("SUTRA_WINDOW_OPENS", "25:10")
    log.write_text("")
    body = client.get("/api/ui/site", headers=auth_headers("viewer")).json()
    assert body["tape_window"] == {"opens_at": None, "timezone": None, "latest": None}
    assert body["tape_loader_label"] == "the administrator"


def _window_record(reason: str, detail: str) -> str:
    return json.dumps(
        {
            "date": "2026-12-10",
            "started_at": "2026-12-10T22:15:00Z",
            "ended_at": "2026-12-11T02:11:00Z",
            "stop_reason": reason,
            "stop_detail": detail,
        }
    )


@pytest.mark.parametrize(
    "path",
    [
        "/mnt/Media Vault/private/cache/file.mov",
        "/mnt/Media Vault 02/private/x.mov",
        r"C:\New Media Vault\private\x.mov",
    ],
)
def test_site_stop_detail_requires_admin(
    api_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    log = tmp_path / "window.jsonl"
    monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(log))
    detail = f"reading {path}"
    log.write_text(_window_record("failed", detail))
    client = TestClient(make_api_app(api_engine))

    response = client.get("/api/ui/site", headers=auth_headers("viewer"))
    assert response.status_code == 200
    for part in ("Vault", "private", "cache"):
        assert part not in response.text
    latest = response.json()["tape_window"]["latest"]
    assert latest["stop_reason"] == "failed"
    assert latest["stop_detail"] is None

    admin = client.get("/api/ui/site", headers=auth_headers("admin"))
    assert admin.status_code == 200
    assert admin.json()["tape_window"]["latest"] == {**latest, "stop_detail": sanitize_text(detail)}


def test_viewer_site_keeps_latest_window_with_escaped_surrogate(
    api_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "window.jsonl"
    monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(log))
    first = _window_record("deadline", "earlier")
    last = _window_record("failed", "\ud800")
    assert r"\ud800" in last
    log.write_text(first + "\n" + last + "\n", encoding="utf-8")
    client = TestClient(make_api_app(api_engine))

    response = client.get("/api/ui/site", headers=auth_headers("viewer"))
    assert response.status_code == 200
    latest = response.json()["tape_window"]["latest"]
    assert latest["stop_reason"] == "failed"
    assert latest["stop_detail"] is None

    admin = client.get("/api/ui/site", headers=auth_headers("admin"))
    assert admin.status_code == 200
    assert admin.json()["tape_window"]["latest"] == {**latest, "stop_detail": "?"}


def test_preview_tools_checked_on_each_request_even_without_host_figures(
    api_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(tmp_path / "absent"))
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setattr("sutradhara.api.host_figures.sample_host", lambda: None)
    client = TestClient(make_api_app(api_engine))
    ffmpeg, ffprobe = tmp_path / "ffmpeg", tmp_path / "ffprobe"
    for tool in (ffmpeg, ffprobe):
        tool.touch()
    for executable in ((ffmpeg,), (ffprobe,), (ffmpeg, ffprobe)):
        for tool in (ffmpeg, ffprobe):
            tool.chmod(0o700 if tool in executable else 0o600)
        for route in ("site", "resources"):
            body = client.get(f"/api/ui/{route}", headers=auth_headers("viewer")).json()
            assert body["preview_tools"] == {"available": len(executable) == 2}
            if route == "resources":
                assert body["host"] is None
