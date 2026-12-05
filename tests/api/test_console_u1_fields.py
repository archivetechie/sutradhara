"""Console U1's read-only Receive, destination prediction and host figures contract.

New symbols are resolved at test time so the pristine-base run proves each
missing field independently while refresh and the existing pools still pass.
"""

from __future__ import annotations

import datetime as dt
import importlib
import importlib.util
import shutil
import threading
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from sutradhara.api import routes_incoming as incoming
from sutradhara.catalog.models import ArtifactClassPolicyRecord
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_incoming_routes import (
    LIST,
    call_thread,
    detail,
    enrich,
    pin_clock,
    post,
    queue_result,
    receive_body,
)
from tests.api.test_incoming_routes import (
    adopt_site as adopt_site,
)
from tests.api.test_incoming_routes import (
    adopt_template as adopt_template,
)
from tests.api.test_incoming_routes import (
    app as app,
)
from tests.api.test_incoming_routes import (
    client as client,
)
from tests.api.test_incoming_routes import (
    site as site,
)

CURRENT = "/api/ui/intake-adoptions/current"
RESOURCES = "/api/ui/resources"
NOW = dt.datetime(2026, 12, 3, 23, 30, tzinfo=dt.UTC)


def test_current_idle_without_configuration(client, monkeypatch):
    monkeypatch.setattr(incoming, "_now", lambda: NOW)
    with patch.object(incoming, "_configuration", side_effect=AssertionError("configuration read")):
        response = client.get(CURRENT)
    assert response.status_code == 200, response.text
    assert response.json() == {"adoption": None, "as_of": NOW.isoformat(timespec="microseconds")}
    assert dt.datetime.fromisoformat(response.json()["as_of"]).utcoffset() is not None


def test_current_progress_matches_listing(client, site, monkeypatch):
    from sutradhara import intake_adopt as adopt

    body = receive_body(client, site)
    entered, release = threading.Event(), threading.Event()
    real_hash = adopt.hash_payload_tree

    def hashing(path, *, progress=None, **kwargs):
        def paused(done, total):
            progress(done, total)
            if done > 0 and not entered.is_set():
                entered.set()
                assert release.wait(12)

        return real_hash(path, progress=paused if progress is not None else None, **kwargs)

    monkeypatch.setattr(adopt, "hash_payload_tree", hashing)
    with call_thread(lambda: post(client, body)) as holder:
        try:
            assert entered.wait(10), "No positive progress update"
            listing = client.get(LIST)
            assert listing.status_code == 200, listing.text
            snapshot = queue_result(listing)["adoption"]
            assert snapshot["bytes_done"] > 0
            assert snapshot["bytes_total"] == 14
            with patch.object(
                incoming, "_configuration", side_effect=AssertionError("configuration read")
            ):
                response = client.get(CURRENT)
            assert response.status_code == 200, response.text
            assert queue_result(response)["adoption"] == snapshot
            assert (
                dt.datetime.fromisoformat(queue_result(response)["as_of"]).utcoffset() is not None
            )
        finally:
            release.set()
    assert queue_result(holder[0])["state"] == "done"
    assert queue_result(client.get(CURRENT))["adoption"] is None


def test_current_requires_view(client):
    response = client.get(CURRENT, headers=auth_headers("unknown"))
    assert response.status_code == 403, response.text
    assert response.json()["detail"]["error"] == "forbidden"


def _pin_date(monkeypatch):
    monkeypatch.setattr(incoming, "_now", lambda: NOW)
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Asia/Kolkata")
    monkeypatch.setenv("SUTRA_HANDOVER_DATE_FORMAT", "%Y-%b-%d")


def test_handover_folder_every_level_and_detail(client, site, monkeypatch):
    _pin_date(monkeypatch)
    root = site.source.parent
    dated = root / "2026-Nov-20"
    dated.mkdir()
    child = site.source.rename(dated / site.source.name)
    (child / "nested").mkdir()
    (child / "nested" / "item").write_bytes(b"data")
    (root / "refused").mkdir()
    expected_day = {
        None: "2026-Dec-04",
        dated.name: dated.name,
        f"{dated.name}/{child.name}": dated.name,
    }
    for parent, day in expected_day.items():
        response = client.get(LIST, params={} if parent is None else {"parent": parent})
        assert response.status_code == 200, response.text
        names = response.json()["folders"]
        assert all(row["handover_folder"] is None for row in names)
        rows = [enrich(client, row["id"]) for row in names]
        assert rows
        for row in rows:
            expected = f"{site.team.relative_to(site.share).as_posix()}/{day}"
            assert row.get("handover_folder") == expected
            answer = client.get(detail(row["id"]))
            assert answer.status_code == 200, answer.text
            assert answer.json()["folder"]["handover_folder"] == expected
        if parent is None:
            assert next(row for row in rows if row["id"] == "refused")["state"] == "refused"


def test_handover_folder_team_outside_share(client, site, monkeypatch):
    _pin_date(monkeypatch)
    team = site.base / "external-team"
    team.mkdir()
    with Session(site.engine) as session, session.begin():
        session.get(ArtifactClassPolicyRecord, "original").handover_team_root = str(team)
    response = client.get(LIST)
    assert response.status_code == 200, response.text
    row = response.json()["folders"][0]
    assert row["handover_folder"] is None
    assert enrich(client, row["id"])["handover_folder"] == f"{team.as_posix()}/2026-Dec-04"


@pytest.mark.parametrize(
    ("setting", "value"),
    [("SUTRA_HANDOVER_DATE_FORMAT", "%Q"), ("SUTRA_WINDOW_TIMEZONE", "Invalid/Zone")],
)
@pytest.mark.parametrize("endpoint", ["list", "detail"])
def test_handover_folder_invalid_settings(client, site, monkeypatch, setting, value, endpoint):
    _pin_date(monkeypatch)
    monkeypatch.setenv(setting, value)
    response = client.get(LIST if endpoint == "list" else detail(site.source.name))
    assert response.status_code == 503, response.text
    assert response.json()["detail"]["error"] == "incoming_not_configured"
    assert setting in response.json()["detail"]["detail"]


@pytest.mark.parametrize(
    ("setting", "value"),
    [("SUTRA_HANDOVER_DATE_FORMAT", "%Q"), ("SUTRA_WINDOW_TIMEZONE", "Invalid/Zone")],
)
@pytest.mark.parametrize("level", ["empty_root", "hidden_root", "empty_parent", "hidden_parent"])
def test_handover_invalid_settings_without_visible_rows(
    client, site, monkeypatch, setting, value, level
):
    """Date configuration is validated even when no folder row will be built."""
    _pin_date(monkeypatch)
    root = site.source.parent
    site.landing = site.landing.rename(site.share / site.landing.name)
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(site.landing))
    shutil.rmtree(site.source)
    parent = root / "Batch" if level.endswith("parent") else root
    if parent != root:
        parent.mkdir()
    if level.startswith("hidden"):
        (parent / ".hidden").mkdir()
    params = {} if parent == root else {"parent": parent.name}
    valid = client.get(LIST, params=params)
    assert valid.status_code == 200, valid.text
    assert valid.json()["folders"] == []
    monkeypatch.setenv(setting, value)
    response = client.get(LIST, params=params)
    assert response.status_code == 503, response.text
    assert response.json()["detail"] == {
        "error": "incoming_not_configured",
        "detail": f"Check {setting}.",
    }


@pytest.mark.parametrize(
    ("source", "stored", "supplied", "intake_id", "expected"),
    [
        ("2026-Nov-20/child", None, None, "undated", "2026-Nov-20"),
        ("child", NOW, NOW - dt.timedelta(days=2), "undated", "2026-Dec-04"),
        ("child", None, NOW, "undated", "2026-Dec-04"),
        ("child", None, None, "20261120-test", "2026-Nov-20"),
        ("child", None, None, "undated", None),
    ],
)
def test_handover_date_rule(monkeypatch, tmp_path, source, stored, supplied, intake_id, expected):
    from sutradhara import retention

    assert hasattr(retention, "handover_date_folder"), "missing shared date rule"
    _pin_date(monkeypatch)
    monkeypatch.setenv("SUTRA_INCOMING_ROOT", str(tmp_path))
    source_ref = str(tmp_path / source)
    row = SimpleNamespace(source_ref=source_ref, receive_started_at=stored, intake_id=intake_id)
    effective = stored if stored is not None else supplied
    with patch.object(
        retention, "handover_date_folder", wraps=retention.handover_date_folder
    ) as rule:
        result = retention._delivery_date_folder(row, started=supplied)
    rule.assert_called_once_with(source_ref, effective)
    assert result == expected
    shared = retention.handover_date_folder(source_ref, effective)
    if effective is not None or source.startswith("2026-"):
        assert shared == result
    else:
        assert shared is None


@pytest.mark.parametrize("parent", [None, "Batch"])
def test_refresh_is_ignored(client, site, monkeypatch, parent):
    pin_clock(monkeypatch, settle=0)
    batch = site.source.parent / "Batch"
    batch.mkdir()
    (batch / "child").mkdir()
    (batch / "child" / "item").write_bytes(b"data")
    params = {} if parent is None else {"parent": parent}
    ordinary = client.get(LIST, params=params)
    refreshed = client.get(LIST, params=params | {"refresh": "1"})
    assert ordinary.status_code == refreshed.status_code == 200
    assert ordinary.json()["folders"]
    assert ordinary.json() == refreshed.json()


def _fake_host(monkeypatch, tmp_path):
    name = "sutradhara.api.host_figures"
    assert importlib.util.find_spec(name) is not None, "missing host sampler"
    host = importlib.import_module(name)
    for symbol in (
        "PROC_ROOT",
        "SYS_ROOT",
        "_previous_sample",
        "_warned",
        "sample_host",
        "monotonic",
    ):
        assert hasattr(host, symbol), f"missing host sampler seam: {symbol}"
    proc, sys = tmp_path / "proc", tmp_path / "sys"
    (proc / "net").mkdir(parents=True)
    (sys / "class" / "net").mkdir(parents=True)
    (proc / "meminfo").write_text(
        "MemTotal:       10000 kB\nMemFree: 3 kB\nMemAvailable: 6000 kB\n"
    )
    monkeypatch.setattr(host, "PROC_ROOT", proc)
    monkeypatch.setattr(host, "SYS_ROOT", sys)
    monkeypatch.setattr(host, "_previous_sample", None)
    monkeypatch.setattr(host, "_warned", set())
    clock = [100.0]
    monkeypatch.setattr(host, "monotonic", lambda: clock[0])
    monkeypatch.setattr(host.socket, "gethostname", lambda: "short.example.test")
    monkeypatch.delenv("SUTRA_CONSOLE_HOST_NAME", raising=False)
    monkeypatch.delenv("SUTRA_CONSOLE_NETWORK", raising=False)
    _network(
        proc,
        sys,
        {
            "lo": (10, 20, "up"),
            "zeta": (1000, 2000, "up"),
            "alpha": (400, 800, "up"),
            "down": (1, 2, "down"),
        },
    )
    return host, proc, sys, clock


def _network(proc, sys, interfaces, *, virtual=()):
    """Write counters and sysfs state, removing device entries for virtual links."""
    lines = [
        "Inter-| Receive | Transmit",
        " face |bytes packets errs drop fifo frame compressed multicast|bytes packets errs drop fifo colls carrier compressed",
    ]
    for name, (received, sent, state) in interfaces.items():
        lines.append(f" {name}: {received} 0 0 0 0 0 0 0 {sent} 0 0 0 0 0 0 0")
        root = sys / "class" / "net" / name
        root.mkdir(exist_ok=True)
        (root / "operstate").write_text(state + "\n")
        device = root / "device"
        if name in virtual:
            if device.exists():
                device.rmdir()
        else:
            device.mkdir(exist_ok=True)
    (proc / "net" / "dev").write_text("\n".join(lines) + "\n")


def _resources(api_engine):
    return TestClient(make_api_app(api_engine))


def _host_response(client):
    response = client.get(RESOURCES, headers=auth_headers("viewer"))
    assert response.status_code == 200, response.text
    assert "host" in response.json()
    return response.json()["host"]


def test_host_memory_defaults(api_engine, monkeypatch, tmp_path):
    _fake_host(monkeypatch, tmp_path)
    host = _host_response(_resources(api_engine))
    assert set(host) == {"name", "as_of", "memory", "network"}
    assert host["name"] == "short"
    assert dt.datetime.fromisoformat(host["as_of"]).utcoffset() is not None
    assert host["memory"] == {"total_bytes": 10240000, "available_bytes": 6144000}
    assert host["network"] == [
        {
            "interface": name,
            "label": name,
            "received_bytes_per_second": None,
            "sent_bytes_per_second": None,
        }
        for name in ("alpha", "zeta")
    ]


def test_host_default_network_keeps_only_device_backed_links(api_engine, monkeypatch, tmp_path):
    """Up links without a device are omitted regardless of their names."""
    _, proc, sys, _ = _fake_host(monkeypatch, tmp_path)
    interfaces = {
        "zeta": (1000, 2000, "up"),
        "docker0": (1, 2, "up"),
        "veth1a2b": (3, 4, "up"),
        "br-0f3c": (5, 6, "up"),
        "lan9": (7, 8, "up"),
        "alpha": (400, 800, "up"),
    }
    # Rewriting a backed link as virtual must remove its previous device entry.
    _network(proc, sys, interfaces)
    _network(proc, sys, interfaces, virtual=("docker0", "veth1a2b", "br-0f3c", "lan9"))
    host = _host_response(_resources(api_engine))
    assert [row["interface"] for row in host["network"]] == ["alpha", "zeta"]


def test_host_configured_network_keeps_virtual_links(api_engine, monkeypatch, tmp_path):
    """Configured links keep their order and labels without needing a device."""
    _, proc, sys, _ = _fake_host(monkeypatch, tmp_path)
    _network(
        proc,
        sys,
        {
            "zeta": (1000, 2000, "up"),
            "docker0": (1, 2, "up"),
            "veth1a2b": (3, 4, "up"),
            "br-0f3c": (5, 6, "up"),
            "lan9": (7, 8, "up"),
            "alpha": (400, 800, "up"),
            "bond0": (9, 10, "up"),
        },
        virtual=("docker0", "veth1a2b", "br-0f3c", "lan9", "bond0"),
    )
    monkeypatch.setenv("SUTRA_CONSOLE_NETWORK", "bond0=LAN;docker0=Docker;alpha=Office")
    host = _host_response(_resources(api_engine))
    assert [(row["interface"], row["label"]) for row in host["network"]] == [
        ("bond0", "LAN"),
        ("docker0", "Docker"),
        ("alpha", "Office"),
    ]


def test_host_network_rates_and_stale_sample(api_engine, monkeypatch, tmp_path):
    _, proc, sys, clock = _fake_host(monkeypatch, tmp_path)
    monkeypatch.setenv("SUTRA_CONSOLE_NETWORK", "zeta=Fast link")
    client = _resources(api_engine)
    first = _host_response(client)["network"][0]
    assert first["received_bytes_per_second"] is first["sent_bytes_per_second"] is None
    _network(proc, sys, {"zeta": (1400, 2600, "up")})
    clock[0] += 2
    assert _host_response(client)["network"] == [
        {
            "interface": "zeta",
            "label": "Fast link",
            "received_bytes_per_second": 200.0,
            "sent_bytes_per_second": 300.0,
        }
    ]
    clock[0] += 601
    stale = _host_response(client)["network"][0]
    assert stale["received_bytes_per_second"] is stale["sent_bytes_per_second"] is None
    _network(proc, sys, {"zeta": (1420, 2640, "up")})
    clock[0] += 2
    assert _host_response(client)["network"][0]["received_bytes_per_second"] == 10.0


def test_host_configured_order_labels_missing_once(api_engine, monkeypatch, tmp_path, caplog):
    _fake_host(monkeypatch, tmp_path)
    monkeypatch.setenv(
        "SUTRA_CONSOLE_NETWORK", "zeta=Archive;absent=Missing;alpha=Office;down=Offline"
    )
    monkeypatch.setenv("SUTRA_CONSOLE_HOST_NAME", "Configured mover")
    client = _resources(api_engine)
    for _ in range(2):
        host = _host_response(client)
        assert host["name"] == "Configured mover"
        assert [(row["interface"], row["label"]) for row in host["network"]] == [
            ("zeta", "Archive"),
            ("alpha", "Office"),
            ("down", "Offline"),
        ]
    warnings = [record for record in caplog.records if record.name == "sutradhara.api.host_figures"]
    assert len(warnings) == 1
    assert "absent" in warnings[0].message
    monkeypatch.setenv("SUTRA_CONSOLE_NETWORK", "alpha=Changed")
    monkeypatch.setenv("SUTRA_CONSOLE_HOST_NAME", "Changed mover")
    host = _host_response(client)
    assert host["name"] == "Changed mover"
    assert [(row["interface"], row["label"]) for row in host["network"]] == [("alpha", "Changed")]


@pytest.mark.parametrize("setting", ["bad", "=Label", "alpha=", "alpha=Fine;bad"])
def test_host_malformed_network_is_empty(api_engine, monkeypatch, tmp_path, caplog, setting):
    _fake_host(monkeypatch, tmp_path)
    monkeypatch.setenv("SUTRA_CONSOLE_NETWORK", setting)
    client = _resources(api_engine)
    for _ in range(2):
        assert _host_response(client)["network"] == []
    warnings = [record for record in caplog.records if record.name == "sutradhara.api.host_figures"]
    assert len(warnings) == 1
    assert "SUTRA_CONSOLE_NETWORK" in warnings[0].message


def test_host_unreadable_meminfo(api_engine, monkeypatch, tmp_path):
    _, proc, _, _ = _fake_host(monkeypatch, tmp_path)
    (proc / "meminfo").unlink()
    assert _host_response(_resources(api_engine)) is None


def test_host_undecodable_interface_preserves_valid_figures_and_pools(
    api_engine, monkeypatch, tmp_path, caplog
):
    """An unrelated bad name cannot hide a configured link or scheduler pools."""
    _, proc, sys, clock = _fake_host(monkeypatch, tmp_path)
    monkeypatch.setenv("SUTRA_CONSOLE_NETWORK", "zeta=Archive")
    client = _resources(api_engine)
    first = client.get(RESOURCES, headers=auth_headers("viewer"))
    assert first.status_code == 200, first.text
    pools = first.json()["pools"]
    assert pools
    _network(proc, sys, {"zeta": (1400, 2600, "up")})
    netdev = proc / "net" / "dev"
    netdev.write_bytes(netdev.read_bytes() + b" \xff: 123 0 0 0 0 0 0 0 456 0 0 0 0 0 0 0\n")
    for received, sent in [(200.0, 300.0), (0.0, 0.0)]:
        clock[0] += 2
        response = client.get(RESOURCES, headers=auth_headers("viewer"))
        assert response.status_code == 200, response.text
        assert response.json()["pools"] == pools
        assert response.json()["host"]["network"] == [
            {
                "interface": "zeta",
                "label": "Archive",
                "received_bytes_per_second": received,
                "sent_bytes_per_second": sent,
            }
        ]
    warnings = [record for record in caplog.records if record.name == "sutradhara.api.host_figures"]
    assert len(warnings) == 1
    assert "undecodable" in warnings[0].message
