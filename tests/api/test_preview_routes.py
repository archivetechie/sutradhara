"""CLA-4: exercise the mounted preview routes, including adversarial file IO.

Every catalogue mutation is committed before the next request. The file-backed
catalogue and real preview files make snapshot and descriptor assertions useful.
"""

from __future__ import annotations

import hashlib
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine
from sqlalchemy.orm import Session
from starlette.requests import ClientDisconnect

from sutradhara.api import routes_previews as routes
from sutradhara.api.console import sanitize_text
from sutradhara.catalog.models import AssetDerivation, IngestItem
from sutradhara.catalog.types import IngestDisposition, IntakeStatus, RetentionState
from sutradhara.jobs.models import ReconciliationCondition
from sutradhara.jobs.reconcilers.derivation import make_target_key
from sutradhara.receive_novelty import work_suppression_safe
from tests.api.conftest import auth_headers, make_api_app
from tests.test_handover_gate import _cover
from tests.test_preview_selection import _add_intake, _add_item, _policy
from tests.test_retention import _add_pool

VIEW = auth_headers("viewer")
P2 = auth_headers("sutradhara-oversight|sutradhara-restore-p2")


def _intake(session: Session, name: str, **kwargs: Any) -> Any:
    return _add_intake(session, name, state=RetentionState.HANDED_OVER, **kwargs)


def _preview(item: IngestItem, root: Path, data: bytes = bytes(range(64))) -> Path:
    path = f"{item.intake_id}/{item.as_received_path}.preview.mp4"
    item.item_metadata = {
        "preview_v1": {"path": path, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    }
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)
    return target


@pytest.fixture
def cache_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "previews"
    root.mkdir()
    monkeypatch.setenv("SUTRADHARA_CACHE_ROOT", str(root))
    monkeypatch.delenv("SUTRADHARA_HDCACHE_PRIVACY_CAPABILITIES", raising=False)
    return root


@pytest.fixture
def client(api_engine: Engine, cache_root: Path) -> TestClient:
    with api_engine.connect() as connection:
        assert connection.exec_driver_sql("PRAGMA journal_mode=WAL").scalar() == "wal"
    return TestClient(make_api_app(api_engine))


def _error(response: Any, status: int, code: str, detail: str) -> None:
    assert response.status_code == status, response.text
    assert response.json() == {"detail": {"error": code, "detail": detail}}
    assert response.headers["cache-control"] == "private, no-store"


def _page(
    client: TestClient, intake: str = "delivery", *, role: str = "viewer", **params: Any
) -> dict[str, Any]:
    response = client.get(
        f"/api/ui/intakes/{intake}/items", params=params, headers=auth_headers(role)
    )
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "private, no-store"
    return response.json()


def test_items_status(
    api_engine: Engine, client: TestClient, cache_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with Session(api_engine) as session:
        intake = _intake(session, "delivery")
        own = _add_item(session, intake, "own.mov", 2_000_000, content=b"own content")
        _preview(own, cache_root)
        wanted = _add_item(session, intake, "wanted.mov", 1_000_000)
        second = _intake(session, "second")
        twin = _add_item(session, second, "twin.mov", 2_000_000, content=b"own content")
        _add_item(session, intake, "._small.mov", 999_999)
        _add_item(session, intake, "small.mov", 999_999)
        _add_item(session, intake, "note.txt", 2_000_000)
        _policy(session)
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="tape")
        suppressed = _add_item(
            session,
            intake,
            "suppressed.mov",
            2_000_000,
            content=b"suppressed",
            disposition=IngestDisposition.KNOWN_DURABLE,
        )
        note = _add_item(
            session,
            intake,
            "suppressed.txt",
            2_000_000,
            content=b"suppressed",
            disposition=IngestDisposition.KNOWN_DURABLE,
        )
        derived = _add_item(session, intake, "derived.mp4", 2_000_000, content=b"suppressed")
        _preview(derived, cache_root)
        session.add(
            AssetDerivation(source_item_id=own.id, derived_item_id=derived.id, kind="preview")
        )
        for item in (suppressed, note):
            _cover(session, item, pool)
            assert work_suppression_safe(session, item)
        slash = _intake(session, "bad/id")
        donor = _add_item(session, slash, "donor.mov", 2_000_000, content=b"slash")
        _preview(donor, cache_root)
        _add_item(session, intake, "slash-twin.mov", 2_000_000, content=b"slash")
        own_id, wanted_id, suppressed_id, twin_id = own.id, wanted.id, suppressed.id, twin.id
        digest = own.logical_asset_hash.hex()
        session.commit()
    real = routes.derivation_entries_for_intake
    calls = []

    def spy(session: Session, intake: Any, **kwargs: Any) -> Any:
        assert set(kwargs) == {"with_window", "camera_proxy_skips"}
        assert kwargs["with_window"] is False
        assert isinstance(kwargs["camera_proxy_skips"], dict)
        result = real(session, intake, **kwargs)
        calls.append({i for i, _ in result})
        return result

    monkeypatch.setattr(routes, "derivation_entries_for_intake", spy)
    page = _page(client)
    rows = {r["virtual_path"]: r for r in page["items"]}
    assert rows["own.mov"]["preview"] == {
        "status": "ready",
        "reason": None,
        "message": None,
        "url": f"/api/ui/previews/{own_id}",
    }
    # Mutation witness: classifying a wanted row as by-design fails here.
    assert rows["wanted.mov"]["preview"] == {
        "status": "unavailable",
        "reason": "not_made",
        "message": None,
        "url": None,
    }
    assert wanted_id in calls[0]
    assert suppressed_id not in calls[0]
    for name, status, reason in (
        ("suppressed.mov", "unavailable", "not_made"),
        ("suppressed.txt", "no_preview_by_design", "not_in_profile"),
        ("note.txt", "no_preview_by_design", "not_in_profile"),
        ("._small.mov", "no_preview_by_design", "apple_double"),
        ("small.mov", "no_preview_by_design", "below_size_floor"),
        ("slash-twin.mov", "unavailable", "not_made"),
    ):
        assert rows[name]["preview"] == {
            "status": status,
            "reason": reason,
            "message": None,
            "url": None,
        }
        assert rows[name]["preview_available"] is False
    assert len(rows) == 8
    assert "derived.mp4" not in rows
    assert "twin.mov" not in rows
    assert rows["own.mov"]["preview_available"] is True
    assert set(rows["own.mov"]) == {
        "id",
        "virtual_path",
        "size_bytes",
        "content_sha256",
        "preview_available",
        "preview",
    }
    twin_row = _page(client, "second")["items"][0]
    assert twin_row["id"] == str(twin_id)
    assert twin_row["preview"] == {
        "status": "ready",
        "reason": None,
        "message": None,
        "url": f"/api/ui/previews/by-sha256/{digest}",
    }


def test_items_registration_and_profile(api_engine: Engine, client: TestClient) -> None:
    with Session(api_engine) as session:
        _intake(session, "delivery")
        for status in IntakeStatus:
            if status != IntakeStatus.REGISTERED:
                intake = _intake(session, status.value, status=status)
                _add_item(session, intake, "clip.mov", 2_000_000)
        intake = _intake(session, "no-profile", profile=None)
        _add_item(session, intake, "._small.mov", 1)
        session.commit()
    assert _page(client) == {"items": [], "next_cursor": None}
    for status in IntakeStatus:
        if status != IntakeStatus.REGISTERED:
            assert _page(client, status.value)["items"][0]["preview"] == {
                "status": "unavailable",
                "reason": "not_registered",
                "message": None,
                "url": None,
            }
    assert _page(client, "no-profile")["items"][0]["preview"] == {
        "status": "no_preview_by_design",
        "reason": "not_requested",
        "message": None,
        "url": None,
    }


def test_items_paging_and_sanitising(api_engine: Engine, client: TestClient) -> None:
    planted = "/private/host/source.mov"
    with Session(api_engine) as session:
        intake = _intake(session, "delivery")
        ids = []
        for name, virtual in [
            ("a.mov", planted),
            ("b.txt", "a.mov"),
            ("c.mov", "b.txt"),
            ("d.mov", "same"),
            ("e.mov", "same"),
            ("f.txt", "z.mov"),
        ]:
            item = _add_item(session, intake, name, 1_000_000)
            item.virtual_path = virtual
            item.item_metadata = {"host_path": planted}
            ids.append(str(item.id))
        _intake(session, "other")
        session.commit()
    first = _page(client, limit=2)
    assert [r["id"] for r in first["items"]] == ids[:2]
    assert first["items"][0]["virtual_path"] == "<path>"
    assert planted not in str(first)
    cursor = first["next_cursor"]
    second = _page(client, limit=2, cursor=cursor)
    assert [r["id"] for r in second["items"]] == ids[2:4]
    last = _page(client, limit=2, cursor=second["next_cursor"])
    assert [r["id"] for r in last["items"]] == ids[4:]
    assert last["next_cursor"] is None
    assert _page(client, cursor="", limit=2) == first
    videos = _page(client, limit=2, video_only="true")
    assert [r["id"] for r in videos["items"]] == [ids[0], ids[2]]
    video_last = _page(client, limit=2, video_only="true", cursor=videos["next_cursor"])
    assert [r["id"] for r in video_last["items"]] == ids[3:5]
    assert video_last["next_cursor"] is None  # only a non-match follows the full page
    for url, params in (
        ("delivery", {"cursor": videos["next_cursor"]}),
        ("other", {"cursor": cursor}),
        ("delivery", {"cursor": cursor, "video_only": "true"}),
    ):
        response = client.get(f"/api/ui/intakes/{url}/items", params=params, headers=VIEW)
        _error(response, 400, "bad_request", "The query is not valid.")
        assert planted not in response.text
        assert planted not in str(response.headers)
    assert planted not in str(second)
    # T7 checks the complete wire output on the first page, next page and an error.
    for params in ({"limit": "2"}, {"limit": "2", "cursor": cursor}, {"cursor": "bad"}):
        wire = client.get("/api/ui/intakes/delivery/items", params=params, headers=VIEW)
        assert planted not in wire.text
        assert planted not in str(wire.headers)


@pytest.mark.parametrize(
    "query",
    [
        "limit=no",
        "limit=0",
        "limit=201",
        "limit=-1",
        "limit=1.0",
        "limit=\uff11",
        "limit=1&limit=1",
        "video_only=TRUE",
        "video_only=1",
        "video_only=false&video_only=false",
        "cursor=x",
        "cursor=&cursor=",
        "limit=" + "9" * 5000,
    ],
)
def test_items_bad_query(api_engine: Engine, client: TestClient, query: str) -> None:
    with Session(api_engine) as session:
        _intake(session, "delivery")
        session.commit()
    assert _page(client)["items"] == []
    _error(
        client.get(f"/api/ui/intakes/delivery/items?{query}", headers=VIEW),
        400,
        "bad_request",
        "The query is not valid.",
    )


def test_items_limits_and_missing(api_engine: Engine, client: TestClient) -> None:
    with Session(api_engine) as session:
        intake = _intake(session, "delivery")
        for n in range(3):
            _add_item(session, intake, f"clip{n}.mov", 1_000_000)
        session.commit()
    assert len(_page(client)["items"]) == 3
    assert len(_page(client, limit="1")["items"]) == 1
    assert len(_page(client, limit="200")["items"]) == 3
    assert len(_page(client, limit="", video_only="")["items"]) == 3
    _error(
        client.get("/api/ui/intakes/unknown/items?limit=0", headers=VIEW),
        400,
        "bad_request",
        "The query is not valid.",
    )
    _error(
        client.get("/api/ui/intakes/unknown/items", headers=VIEW),
        404,
        "not_found",
        "No such delivery.",
    )
    _error(
        client.get(
            "/api/ui/intakes/delivery/items?limit=bad",
            headers=auth_headers("sutradhara-restore-p2"),
        ),
        403,
        "forbidden",
        "operator has no sutradhara role",
    )


@pytest.fixture
def playable(api_engine: Engine, cache_root: Path) -> dict[str, Any]:
    with Session(api_engine) as session:
        intake = _intake(session, "delivery")
        item = _add_item(session, intake, "sub/clip.mov", 2_000_000, content=b"original")
        target = _preview(item, cache_root)
        empty = _add_item(session, intake, "empty.mov", 2_000_000, content=b"empty original")
        _preview(empty, cache_root, b"")
        result = {
            "id": item.id,
            "hash": item.logical_asset_hash.hex(),
            "path": target,
            "url": f"/api/ui/previews/{item.id}",
            "hash_url": f"/api/ui/previews/by-sha256/{item.logical_asset_hash.hex()}",
            "empty": f"/api/ui/previews/{empty.id}",
            "data": bytes(range(64)),
        }
        session.commit()
    return result


def _control(client: TestClient, playable: dict[str, Any]) -> None:
    for key in ("url", "hash_url"):
        response = client.get(playable[key], headers=VIEW)
        assert response.content == playable["data"]
        assert response.status_code == 200
        assert response.headers["content-type"] == "video/mp4"
        assert response.headers["accept-ranges"] == "bytes"
        assert response.headers["content-length"] == str(len(playable["data"]))
        assert response.headers["etag"] == f'"{hashlib.sha256(playable["data"]).hexdigest()}"'
        assert response.headers["cache-control"] == "private, no-store"


def _restrict(
    engine: Engine, *, config: Any = None, artifactclass: str = "pre-archive-backup"
) -> None:
    from sutradhara.catalog.models import ArtifactClassPolicyRecord

    with Session(engine) as session:
        record = session.get(ArtifactClassPolicyRecord, artifactclass)
        if record is None:
            _policy(session, artifactclass)
            record = session.get(ArtifactClassPolicyRecord, artifactclass)
        assert record is not None
        record.hdcache_config = (
            config if config is not None else {"enabled": True, "privacy_level": "p2"}
        )
        session.commit()


def _denied(response: Any) -> None:
    _error(response, 403, "forbidden", "This content needs a permission you do not have.")


def test_playback_privacy_direct_get(
    api_engine: Engine, client: TestClient, playable: dict[str, Any]
) -> None:
    _control(client, playable)
    _restrict(api_engine)
    # Mutation witness: the first assertion after this control is the direct GET's 403.
    for url in (playable["url"], playable["hash_url"]):
        _denied(client.get(url, headers=VIEW))
        allowed = client.get(url, headers=P2)
        assert allowed.status_code == 200
        assert allowed.content == playable["data"]


def test_playback_privacy_rest(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    cache_root: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _control(client, playable)
    _restrict(api_engine)
    for url in (playable["url"], playable["hash_url"]):
        _denied(client.get(url, headers={**VIEW, "Range": "bytes=0-9"}))
        response = client.get(url, headers={**P2, "Range": "bytes=0-9"})
        assert response.content == bytes(range(10))
        assert response.status_code == 206
        assert response.headers["cache-control"] == "private, no-store"
    with Session(api_engine) as session:
        clean = _intake(session, "clean", artifactclass="unrestricted")
        clean_item = _add_item(session, clean, "clip.mov", 2_000_000)
        _preview(clean_item, cache_root)
        clean_url = f"/api/ui/previews/{clean_item.id}"
        session.commit()
    for raw in ('{"p2":"can_restore_p2"}', ""):
        monkeypatch.setenv("SUTRADHARA_HDCACHE_PRIVACY_CAPABILITIES", raw)
        assert client.get(playable["url"], headers=P2).status_code == 200
    for raw in ('{"p3":"can_restore_p3"}', "{}", "broken"):
        caplog.clear()
        monkeypatch.setenv("SUTRADHARA_HDCACHE_PRIVACY_CAPABILITIES", raw)
        _denied(client.get(playable["url"], headers=P2))
        _denied(client.get(playable["hash_url"], headers=P2))
        assert "Preview privacy" in caplog.text
        assert client.get(clean_url, headers=VIEW).status_code == 200
    monkeypatch.setenv("SUTRADHARA_HDCACHE_PRIVACY_CAPABILITIES", '{"p2":"can_admin"}')
    _denied(client.get(playable["url"], headers=P2))
    assert client.get(playable["url"], headers=auth_headers("admin")).status_code == 200
    monkeypatch.delenv("SUTRADHARA_HDCACHE_PRIVACY_CAPABILITIES")
    _restrict(api_engine, config={"enabled": True, "privacy_level": "p2", "unknown": True})
    caplog.clear()
    _denied(client.get(playable["url"], headers=P2))
    assert "Preview privacy read failed" in caplog.text
    with Session(api_engine) as session:
        intake = session.get(routes.Intake, "delivery")
        unaffected = _add_item(session, intake, "unaffected.mov", 2_000_000, content=b"unaffected")
        unaffected.artifactclass = "unrestricted"
        _preview(unaffected, cache_root)
        session.commit()
    page = _page(client)
    rows = {r["virtual_path"]: r for r in page["items"]}
    assert rows["sub/clip.mov"]["preview"] == {
        "status": "unavailable",
        "reason": "restricted",
        "message": None,
        "url": None,
    }
    assert rows["unaffected.mov"]["preview"]["status"] == "ready"


def test_privacy_precedes_fact_root_and_range(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    cache_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _control(client, playable)
    from sutradhara.catalog.models import Bundle, BundleMember, LogicalAsset
    from tests.bundle_group_helpers import bundle_kwargs

    _restrict(api_engine)
    _restrict(api_engine, artifactclass="bundle-secret")
    urls = [playable["url"], playable["hash_url"]]
    with Session(api_engine) as session:
        intake = session.get(routes.Intake, "delivery")
        for name in ("no-fact", "misbound", "derived"):
            item = _add_item(session, intake, name + ".mov", 2_000_000)
            if name != "no-fact":
                _preview(item, cache_root)
            if name == "misbound":
                item.item_metadata = {
                    "preview_v1": {
                        **item.item_metadata["preview_v1"],
                        "path": "delivery/sub/clip.mov.preview.mp4",
                    }
                }
            if name == "derived":
                session.add(
                    AssetDerivation(
                        source_item_id=playable["id"], derived_item_id=item.id, kind="preview"
                    )
                )
            urls.extend(
                [
                    f"/api/ui/previews/{item.id}",
                    f"/api/ui/previews/by-sha256/{item.logical_asset_hash.hex()}",
                ]
            )
        digest = hashlib.sha256(b"bundle-only").digest()
        session.add(LogicalAsset(content_sha256=digest, size_bytes=1))
        session.add(Bundle(id="secret", **bundle_kwargs(seed="secret"), status="sealed"))
        session.flush()
        session.add(
            BundleMember(
                bundle_id="secret",
                logical_asset_hash=digest,
                artifactclass="bundle-secret",
                member_path="clip.mov",
                size_bytes=1,
                file_sha256=digest,
            )
        )
        urls.append(f"/api/ui/previews/by-sha256/{digest.hex()}")
        session.commit()
    playable["path"].unlink()

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("privacy must precede fact selection and root access")

    monkeypatch.setattr(routes, "_bound_preview", forbidden)
    monkeypatch.setattr(routes, "_donor", forbidden)
    monkeypatch.setattr(routes, "derivation_cache_root", forbidden)
    for url in urls:
        _denied(client.get(url, headers=VIEW))
        _denied(client.get(url, headers={**VIEW, "Range": "bad"}))


def test_privacy_bundle_and_mixed_duplicates(
    api_engine: Engine, client: TestClient, playable: dict[str, Any], cache_root: Path
) -> None:
    _control(client, playable)
    from sutradhara.catalog.models import Bundle, BundleMember
    from tests.bundle_group_helpers import bundle_kwargs

    _restrict(api_engine, artifactclass="secret")
    with Session(api_engine) as session:
        session.add(Bundle(id="secret", **bundle_kwargs(seed="secret"), status="sealed"))
        session.flush()
        digest = bytes.fromhex(playable["hash"])
        session.add(
            BundleMember(
                bundle_id="secret",
                logical_asset_hash=digest,
                artifactclass="secret",
                member_path="clip.mov",
                size_bytes=2_000_000,
                file_sha256=digest,
            )
        )
        session.commit()
    for key in ("url", "hash_url"):
        _denied(client.get(playable[key], headers=VIEW))
        assert client.get(playable[key], headers=P2).status_code == 200
    with Session(api_engine) as session:
        from sqlalchemy import delete

        session.execute(delete(BundleMember))
        secret = _intake(session, "secret", artifactclass="secret")
        _add_item(session, secret, "same.mov", 2_000_000, content=b"original")
        session.commit()
    for key in ("url", "hash_url"):
        _denied(client.get(playable[key], headers=VIEW))
        assert client.get(playable[key], headers=P2).status_code == 200


def test_view_and_path_gates(client: TestClient, playable: dict[str, Any]) -> None:
    _control(client, playable)
    for url in (
        "/api/ui/intakes/delivery/items?limit=bad",
        playable["url"],
        playable["hash_url"],
        "/api/ui/previews/abc",
        "/api/ui/previews/by-sha256/ABC",
    ):
        _error(
            client.get(url, headers=auth_headers("sutradhara-restore-p2")),
            403,
            "forbidden",
            "operator has no sutradhara role",
        )
    for part in (
        "abc",
        "-1",
        str(2**63),
        "9" * 5000,
        "99999",
        "by-sha256/ABC",
        "by-sha256/" + "0" * 64,
        "by-sha256/" + "A" * 64,
        "by-sha256/" + "g" * 64,
    ):
        _error(
            client.get(f"/api/ui/previews/{part}", headers=VIEW),
            404,
            "not_found",
            "No preview is available.",
        )


def test_range_rules(client: TestClient, playable: dict[str, Any]) -> None:
    _control(client, playable)
    data = playable["data"]
    etag = '"' + hashlib.sha256(data).hexdigest() + '"'

    def check(
        fields: list[tuple[str, str]],
        status: int,
        expected: bytes | None,
        content_range: str | None = None,
        *,
        empty: bool = False,
    ) -> None:
        response = client.get(
            playable["empty" if empty else "url"], headers=[*VIEW.items(), *fields]
        )
        if expected is not None:
            assert response.content == expected  # body first: inclusive-end mutation witness
        assert response.status_code == status, response.text
        assert response.headers["cache-control"] == "private, no-store"
        if status in (200, 206):
            assert response.headers["content-type"] == "video/mp4"
            assert response.headers["accept-ranges"] == "bytes"
            assert response.headers["content-length"] == str(len(expected))
            assert response.headers["etag"] == (
                '"' + hashlib.sha256(b"").hexdigest() + '"' if empty else etag
            )
            assert response.headers.get("content-range") == content_range
        elif status == 400:
            _error(response, 400, "bad_range", "The Range header is not one valid byte range.")
        else:
            _error(response, 416, "range_not_satisfiable", "The range is outside the preview.")
            assert response.headers["content-range"] == f"bytes */{0 if empty else 64}"

    check([("Range", "bytes=0-9")], 206, data[:10], "bytes 0-9/64")
    check([("Range", "BYTES=0-9")], 206, data[:10], "bytes 0-9/64")
    check([("Range", "bytes=0-9"), ("Range", "bytes=10-19")], 400, None)
    check([("Range", "bytes=0-9,10-19")], 400, None)
    check([("Range", "bytes=0-9"), ("If-Range", etag), ("If-Range", etag)], 400, None)
    check([("Range", "bytes=0-9,10-19"), ("If-Range", '"stale"')], 400, None)
    check([("Range", "bytes=0-9"), ("If-Range", '"stale"')], 200, data)
    for spec, status, expected, cr in (
        ("0-99999999999999999999", 206, data, "bytes 0-63/64"),
        ("-99999999999999999999", 206, data, "bytes 0-63/64"),
        ("99999999999999999999-", 416, None, None),
        ("99999999999999999999-1", 400, None, None),
        ("88888888888888888888-99999999999999999999", 416, None, None),
        ("000-000", 206, data[:1], "bytes 0-0/64"),
        ("00001-00009", 206, data[1:10], "bytes 1-9/64"),
        ("63-", 206, data[63:], "bytes 63-63/64"),
        ("64-", 416, None, None),
        ("-0", 416, None, None),
        ("-10", 206, data[-10:], "bytes 54-63/64"),
        ("9-8", 400, None, None),
        ("0-9 ", 400, None, None),
        ("+0-9", 400, None, None),
        ("0 -9", 400, None, None),
        ("0-" + "9" * 5000, 206, data, "bytes 0-63/64"),
        ("0" * 5000 + "1-9", 206, data[1:10], "bytes 1-9/64"),
    ):
        check([("Range", "bytes=" + spec)], status, expected, cr)
    check([("Range", "bytes=0-9"), ("If-Range", etag)], 206, data[:10], "bytes 0-9/64")
    check([("Range", "bytes=64-"), ("If-Range", '"stale"')], 200, data)
    check([("If-Range", etag), ("If-Range", etag)], 200, data)
    # HTTP field bytes are Latin-1; superscript two is a non-ASCII digit there.
    response = client.get(
        playable["url"],
        headers=[*[(k.encode(), v.encode()) for k, v in VIEW.items()], (b"Range", b"bytes=\xb2-9")],
    )
    _error(response, 400, "bad_range", "The Range header is not one valid byte range.")
    check([], 200, b"", empty=True)
    check([("Range", "garbage")], 400, None, empty=True)
    check([("Range", "bytes=0-1"), ("If-Range", '"stale"')], 200, b"", empty=True)
    check([("Range", "bytes=0-1"), ("If-Range", etag), ("If-Range", etag)], 400, None, empty=True)
    empty_etag = '"' + hashlib.sha256(b"").hexdigest() + '"'
    for spec in ("0-1", "0-", "-1", "-0"):
        check([("Range", "bytes=" + spec)], 416, None, empty=True)
        check([("Range", "bytes=" + spec), ("If-Range", empty_etag)], 416, None, empty=True)


def test_containment_leaf_symlink(
    client: TestClient, playable: dict[str, Any], tmp_path: Path
) -> None:
    _control(client, playable)
    outside = tmp_path / "outside.mp4"
    outside.write_bytes(playable["data"])
    playable["path"].unlink()
    playable["path"].symlink_to(outside)
    _error(client.get(playable["url"], headers=VIEW), 404, "not_found", "No preview is available.")


def test_containment_dir_symlink(
    client: TestClient, playable: dict[str, Any], tmp_path: Path, cache_root: Path
) -> None:
    _control(client, playable)
    for component in (cache_root / "delivery", cache_root / "delivery/sub"):
        outside = tmp_path / ("outside-" + component.name)
        component.rename(outside)
        component.symlink_to(outside, target_is_directory=True)
        try:
            _error(
                client.get(playable["url"], headers=VIEW),
                404,
                "not_found",
                "No preview is available.",
            )
        finally:
            component.unlink()
            outside.rename(component)


def test_containment_fifo(client: TestClient, playable: dict[str, Any], api_engine: Engine) -> None:
    """The external child deadline catches a blocking FIFO open without hanging pytest."""
    import os
    import subprocess
    import sys

    _control(client, playable)
    playable["path"].unlink()
    os.mkfifo(playable["path"])
    script = """
import sys
from fastapi.testclient import TestClient
from sutradhara.api.app import create_app
from sutradhara.catalog.session import make_engine
engine = make_engine(sys.argv[1])
response = TestClient(create_app(engine, ensure_schema=False)).get(sys.argv[2], headers={"X-Authentik-Groups": "sutradhara-oversight"})
assert response.status_code == 404, response.text
print("FIFO: 404")
"""
    result = subprocess.run(
        [sys.executable, "-c", script, str(api_engine.url), playable["url"]],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "FIFO: 404" in result.stdout


def test_containment_walk_uses_parent_fd(
    client: TestClient, playable: dict[str, Any], cache_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os

    _control(client, playable)
    real = os.open
    calls = []

    def recorded(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        fd = real(path, flags, mode, dir_fd=dir_fd)
        calls.append((path, flags, dir_fd, fd))
        return fd

    monkeypatch.setattr(routes.os, "open", recorded)
    assert client.get(playable["url"], headers=VIEW).status_code == 200
    assert calls[0][0] == cache_root
    assert calls[0][2] is None
    assert [str(call[0]) for call in calls[1:]] == ["delivery", "sub", "clip.mov.preview.mp4"]
    for previous, current in pairwise(calls):
        assert current[2] == previous[3]
        assert current[1] & os.O_NOFOLLOW
    assert all(c[1] & os.O_DIRECTORY for c in calls[:-1])
    assert calls[-1][1] & os.O_NONBLOCK


def test_containment_fact_and_file_gates(
    api_engine: Engine, client: TestClient, playable: dict[str, Any], cache_root: Path
) -> None:
    _control(client, playable)
    with Session(api_engine) as session:
        intake = session.get(routes.Intake, "delivery")
        urls = []
        for name in ("misbound", "mismatch", "derived", "absent", "malformed", "missing"):
            item = _add_item(session, intake, name + ".mov", 2_000_000)
            if name != "absent":
                path = _preview(item, cache_root)
            if name == "misbound":
                item.item_metadata = {
                    "preview_v1": {
                        **item.item_metadata["preview_v1"],
                        "path": "delivery/sub/clip.mov.preview.mp4",
                    }
                }
            elif name == "mismatch":
                path.write_bytes(b"wrong size")
            elif name == "derived":
                session.add(
                    AssetDerivation(
                        source_item_id=playable["id"], derived_item_id=item.id, kind="preview"
                    )
                )
            elif name == "malformed":
                item.item_metadata = {
                    "preview_v1": {"path": "/host/path", "size": 1, "sha256": "bad"}
                }
            elif name == "missing":
                path.unlink()
            urls.append(f"/api/ui/previews/{item.id}")
        session.commit()
    for url in urls:
        _error(client.get(url, headers=VIEW), 404, "not_found", "No preview is available.")


def test_by_sha256_donor_order(
    api_engine: Engine, client: TestClient, playable: dict[str, Any], cache_root: Path
) -> None:
    import datetime as dt

    _control(client, playable)
    older = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)
    newer = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    with Session(api_engine) as session:
        first = session.get(IngestItem, playable["id"])
        first.created_at = newer
        intake = _intake(session, "second")
        second = _add_item(session, intake, "second.mov", 2_000_000, content=b"original")
        second.created_at = older
        second_path = _preview(second, cache_root, b"other preview")
        second_id = second.id
        for name in ("derived", "misbound", "no-fact"):
            item = _add_item(session, intake, name + ".mov", 2_000_000, content=b"original")
            item.created_at = newer + dt.timedelta(days=1)
            if name != "no-fact":
                _preview(item, cache_root, b"wrong preview")
            if name == "derived":
                session.add(
                    AssetDerivation(
                        source_item_id=first.id, derived_item_id=item.id, kind="preview"
                    )
                )
            elif name == "misbound":
                item.item_metadata = {
                    "preview_v1": {
                        **item.item_metadata["preview_v1"],
                        "path": "second/second.mov.preview.mp4",
                    }
                }
        session.commit()
    response = client.get(playable["hash_url"], headers=VIEW)
    assert response.content == playable["data"]  # newer created_at wins over higher id
    assert response.headers["etag"] == f'"{hashlib.sha256(playable["data"]).hexdigest()}"'
    with Session(api_engine) as session:
        session.get(IngestItem, second_id).created_at = newer
        session.commit()
    response = client.get(playable["hash_url"], headers=VIEW)
    assert response.content == b"other preview"  # tied timestamp: higher id
    assert response.headers["etag"] == f'"{hashlib.sha256(b"other preview").hexdigest()}"'
    second_path.unlink()
    _error(
        client.get(playable["hash_url"], headers=VIEW), 404, "not_found", "No preview is available."
    )


def test_by_sha256_invalid_intake_id(
    api_engine: Engine, client: TestClient, playable: dict[str, Any], cache_root: Path
) -> None:
    _control(client, playable)
    with Session(api_engine) as session:
        intake = _intake(session, "slash/id")
        item = _add_item(session, intake, "clip.mov", 2_000_000)
        _preview(item, cache_root)
        urls = [
            f"/api/ui/previews/{item.id}",
            f"/api/ui/previews/by-sha256/{item.logical_asset_hash.hex()}",
        ]
        session.commit()
    for url in urls:
        _error(client.get(url, headers=VIEW), 404, "not_found", "No preview is available.")


def test_reads_snapshot(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    cache_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sqlalchemy import text

    _control(client, playable)
    with api_engine.connect() as connection:
        assert connection.exec_driver_sql("PRAGMA journal_mode=WAL").scalar() == "wal"
    with Session(api_engine) as session:
        second = _intake(session, "second")
        _add_item(session, second, "twin.mov", 2_000_000, content=b"original")
        session.commit()
    real = routes._donor
    calls = []

    def donor_after_commit(session: Session, digest: bytes) -> Any:
        if not calls:
            with api_engine.begin() as writer:
                writer.execute(
                    text("UPDATE ingest_item SET metadata = '{}' WHERE id = :id"),
                    {"id": playable["id"]},
                )
        calls.append(True)
        return real(session, digest)

    monkeypatch.setattr(routes, "_donor", donor_after_commit)
    page = _page(client, "second")
    assert page["items"][0]["preview"]["status"] == "ready"
    assert _page(client, "second")["items"][0]["preview"]["reason"] == "not_made"
    assert len(calls) == 2


def test_reads_errors(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError

    _control(client, playable)

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise OperationalError("catalogue /private/path", {}, Exception("private"))

    event.listen(api_engine, "before_cursor_execute", broken)
    try:
        for url in (playable["url"], playable["hash_url"], "/api/ui/intakes/delivery/items"):
            _error(
                client.get(url, headers=VIEW),
                503,
                "unavailable",
                "The catalogue could not be read.",
            )
        assert "Preview catalogue read failed" in caplog.text
    finally:
        event.remove(api_engine, "before_cursor_execute", broken)
    # Any SQLAlchemy exception inside fact access is still catalogue failure, not a bad fact.
    monkeypatch.setattr(routes, "preview_fact", broken)
    for url in (playable["url"], playable["hash_url"], "/api/ui/intakes/delivery/items"):
        _error(
            client.get(url, headers=VIEW), 503, "unavailable", "The catalogue could not be read."
        )


def test_reads_non_mapping_metadata(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    caplog: pytest.LogCaptureFixture,
) -> None:
    _control(client, playable)
    with Session(api_engine) as session:
        session.get(IngestItem, playable["id"]).item_metadata = ["not", "a mapping"]
        session.commit()
    _error(client.get(playable["url"], headers=VIEW), 404, "not_found", "No preview is available.")
    rows = _page(client)["items"]
    assert (
        next(r for r in rows if r["id"] == str(playable["id"]))["preview"]["reason"] == "not_made"
    )
    assert "Invalid preview metadata container" in caplog.text


def _inode_fds(path: Path, inode: tuple[int, int] | None = None) -> set[int]:
    """Find the preview descriptor itself, not unrelated catalogue/socket fds."""
    import os

    if inode is None:
        info = path.stat()
        inode = (info.st_dev, info.st_ino)
    result = set()
    for entry in Path("/proc/self/fd").iterdir():
        try:
            candidate = os.fstat(int(entry.name))
        except OSError:
            continue
        if (candidate.st_dev, candidate.st_ino) == inode:
            result.add(int(entry.name))
    return result


def _scope(
    url: str, spec: str = "2.3", headers: list[tuple[bytes, bytes]] | None = None
) -> dict[str, Any]:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": spec},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": url,
        "raw_path": url.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(k.lower().encode(), v.encode()) for k, v in VIEW.items()] + (headers or []),
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }


async def _raw_request(app: Any, scope: Any, messages: list[Any], on_send: Any = None) -> None:
    import asyncio

    pending = asyncio.Event()
    initial = True

    async def receive() -> dict[str, Any]:
        nonlocal initial
        if initial:
            initial = False
            return {"type": "http.request", "body": b"", "more_body": False}
        await pending.wait()
        return {"type": "http.disconnect"}

    async def send(message: Any) -> None:
        messages.append(message)
        if on_send:
            await on_send(message)

    await asyncio.wait_for(app(scope, receive, send), timeout=5)


@pytest.mark.parametrize("spec", ["2.3", "2.4"])
def test_cleanup_disconnect_before_chunk(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    spec: str,
) -> None:
    import asyncio
    import os
    import threading

    _control(client, playable)
    real_open, real_read, real_close = os.open, os.pread, os.close
    opened, reading, release, closed = (threading.Event() for _ in range(4))
    leaf_fds = set()

    def opening(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        fd = real_open(path, flags, mode, dir_fd=dir_fd)
        if str(path) == playable["path"].name:
            leaf_fds.add(fd)
            opened.set()
        return fd

    def read(fd: int, size: int, offset: int) -> bytes:
        if fd in leaf_fds:
            reading.set()
            assert release.wait(5)
        return real_read(fd, size, offset)

    def close(fd: int) -> None:
        real_close(fd)
        if fd in leaf_fds:
            closed.set()

    monkeypatch.setattr(routes.os, "open", opening)
    monkeypatch.setattr(routes.os, "pread", read)
    monkeypatch.setattr(routes.os, "close", close)
    messages = []

    async def run() -> None:
        disconnect = asyncio.Event()
        initial = True

        async def receive() -> Any:
            nonlocal initial
            if initial:
                initial = False
                return {"type": "http.request", "body": b"", "more_body": False}
            await disconnect.wait()
            return {"type": "http.disconnect"}

        async def send(message: Any) -> None:
            messages.append(message)
            if spec == "2.4" and message["type"] == "http.response.start":
                assert await asyncio.to_thread(reading.wait, 2)
                raise OSError("client disconnected before first body")

        task = asyncio.create_task(
            make_api_app(api_engine)(_scope(playable["url"], spec), receive, send)
        )
        try:
            assert await asyncio.to_thread(opened.wait, 2)
            assert await asyncio.to_thread(reading.wait, 2)
            assert _inode_fds(playable["path"])
            if spec == "2.3":
                disconnect.set()
                await asyncio.wait_for(task, 2)
            else:
                with pytest.raises(OSError, match="client disconnected"):
                    await asyncio.wait_for(task, 2)
            assert not closed.is_set()  # outstanding read still owns its fd
        finally:
            release.set()
            assert await asyncio.to_thread(closed.wait, 2)
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
    assert not _inode_fds(playable["path"])
    assert sum(len(m.get("body", b"")) for m in messages) == 0


@pytest.mark.parametrize("spec", ["2.3", "2.4"])
def test_cleanup_cancel_outstanding_read(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    spec: str,
) -> None:
    import asyncio
    import os
    import threading

    _control(client, playable)
    real_read, real_close = os.pread, os.close
    reading, release, closed = (threading.Event() for _ in range(3))
    active = set()

    def read(fd: int, count: int, offset: int) -> bytes:
        active.add(fd)
        reading.set()
        assert release.wait(5)
        return real_read(fd, count, offset)

    def close(fd: int) -> None:
        real_close(fd)
        if fd in active:
            closed.set()

    monkeypatch.setattr(routes.os, "pread", read)
    monkeypatch.setattr(routes.os, "close", close)
    messages = []

    async def run() -> None:
        task = asyncio.create_task(
            _raw_request(make_api_app(api_engine), _scope(playable["url"], spec), messages)
        )
        try:
            assert await asyncio.to_thread(reading.wait, 2)
            assert _inode_fds(playable["path"]) == active
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not closed.is_set()
            assert _inode_fds(playable["path"]) == active
        finally:
            release.set()
            assert await asyncio.to_thread(closed.wait, 2)

    asyncio.run(run())
    assert not _inode_fds(playable["path"])
    assert sum(len(m.get("body", b"")) for m in messages) < 64


@pytest.mark.parametrize("spec", ["2.3", "2.4"])
@pytest.mark.parametrize("failure", ["short", "error"])
def test_cleanup_stream_failure(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    spec: str,
    failure: str,
) -> None:
    import asyncio

    _control(client, playable)

    def broken(fd: int, count: int, offset: int) -> bytes:
        if failure == "short":
            return b"short"
        raise OSError("private /host/path read error")

    monkeypatch.setattr(routes.os, "pread", broken)
    messages = []
    with pytest.raises((OSError, ClientDisconnect)):
        asyncio.run(_raw_request(make_api_app(api_engine), _scope(playable["url"], spec), messages))
    starts = [m for m in messages if m["type"] == "http.response.start"]
    assert len(starts) == 1
    assert starts[0]["status"] == 200
    assert dict(starts[0]["headers"])[b"content-length"] == b"64"
    body = b"".join(m.get("body", b"") for m in messages)
    assert len(body) < 64
    assert not body  # no JSON error or replacement response after headers
    assert messages[-1] == {"type": "http.response.body", "body": b"", "more_body": False}
    assert "Preview read failed after response headers" in caplog.text
    assert not _inode_fds(playable["path"])


def test_cleanup_range_errors(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    _control(client, playable)
    real = routes._open_preview
    opens = []

    def opened(owner: Any, preview: Any) -> bool:
        result = real(owner, preview)
        opens.append(_inode_fds(playable["path"]))
        return result

    monkeypatch.setattr(routes, "_open_preview", opened)

    async def assert_closed(message: Any) -> None:
        assert not _inode_fds(playable["path"])

    for field, status in ((b"bad", 400), (b"bytes=64-", 416)):
        messages = []
        asyncio.run(
            _raw_request(
                make_api_app(api_engine),
                _scope(playable["url"], headers=[(b"range", field)]),
                messages,
                assert_closed,
            )
        )
        assert messages[0]["status"] == status
    assert len(opens) == 2
    assert all(opens)


def test_cleanup_partial_walk(
    client: TestClient, playable: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    import os

    _control(client, playable)
    real_open, real_close = os.open, os.close
    opened, closed = [], []

    def opening(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        if path == "sub":
            raise FileNotFoundError("intermediate directory missing")
        fd = real_open(path, flags, mode, dir_fd=dir_fd)
        opened.append(fd)
        return fd

    def closing(fd: int) -> None:
        closed.append(fd)
        real_close(fd)

    monkeypatch.setattr(routes.os, "open", opening)
    monkeypatch.setattr(routes.os, "close", closing)
    _error(client.get(playable["url"], headers=VIEW), 404, "not_found", "No preview is available.")
    assert len(opened) == 2
    assert sorted(opened) == sorted(closed)


def test_cleanup_range_survives_path_replacement(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    cache_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os

    _control(client, playable)
    data = bytes(range(251)) * ((4 * 1024 * 1024) // 251 + 1)
    with Session(api_engine) as session:
        _preview(session.get(IngestItem, playable["id"]), cache_root, data)
        session.commit()
    original_info = playable["path"].stat()
    original_inode = (original_info.st_dev, original_info.st_ino)
    real_read = os.pread
    calls = []

    def read(fd: int, count: int, offset: int) -> bytes:
        calls.append((count, offset))
        if len(calls) == 2:
            replacement = cache_root / "replacement"
            replacement.write_bytes(b"x" * len(data))
            replacement.replace(playable["path"])
        return real_read(fd, count, offset)

    monkeypatch.setattr(routes.os, "pread", read)
    start, count = 17, 3 * 1024 * 1024
    response = client.get(
        playable["url"], headers={**VIEW, "Range": f"bytes={start}-{start + count - 1}"}
    )
    assert response.content == data[start : start + count]
    assert response.status_code == 206
    assert calls == [(1024 * 1024, start + i * 1024 * 1024) for i in range(3)]
    assert response.headers["content-length"] == str(count)
    assert not _inode_fds(playable["path"], original_inode)


def test_reads_session_closed_and_io_threads(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    import threading

    from sqlalchemy import event

    _control(client, playable)
    active = set()
    io_threads: dict[str, list[int]] = {name: [] for name in ("root", "open", "fstat", "pread")}

    def checkout(connection: Any, record: Any, proxy: Any) -> None:
        active.add(id(connection))

    def checkin(connection: Any, record: Any) -> None:
        active.remove(id(connection))

    event.listen(api_engine, "checkout", checkout)
    event.listen(api_engine, "checkin", checkin)
    root = routes.derivation_cache_root

    def resolve() -> Path:
        assert not active
        io_threads["root"].append(threading.get_ident())
        return root()

    monkeypatch.setattr(routes, "derivation_cache_root", resolve)
    for name in ("open", "fstat", "pread"):
        original = getattr(routes.os, name)

        def recorded(
            *args: Any, _name: str = name, _original: Any = original, **kwargs: Any
        ) -> Any:
            io_threads[_name].append(threading.get_ident())
            return _original(*args, **kwargs)

        monkeypatch.setattr(routes.os, name, recorded)
    main_thread = threading.get_ident()
    try:
        messages = []
        asyncio.run(_raw_request(make_api_app(api_engine), _scope(playable["url"]), messages))
    finally:
        event.remove(api_engine, "checkout", checkout)
        event.remove(api_engine, "checkin", checkin)
    assert messages[0]["status"] == 200
    assert b"".join(m.get("body", b"") for m in messages) == playable["data"]
    for name, ids in io_threads.items():
        assert ids, name
        assert main_thread not in ids, name


def test_items_cursor_structure(api_engine: Engine, client: TestClient) -> None:
    import base64
    import json

    with Session(api_engine) as session:
        _intake(session, "delivery")
        session.commit()
    assert _page(client)["items"] == []
    for value in (
        None,
        {},
        [],
        ["delivery", 0, "path", 1],
        ["delivery", False, 1, 1],
        ["delivery", False, "path", True],
        ["delivery", False, "path", -1],
        ["delivery", False, "path", 2**63],
        ["delivery", False, "\ud800", 1],
    ):
        token = base64.urlsafe_b64encode(json.dumps(value).encode()).decode()
        _error(
            client.get("/api/ui/intakes/delivery/items", params={"cursor": token}, headers=VIEW),
            400,
            "bad_request",
            "The query is not valid.",
        )
    token = base64.urlsafe_b64encode(b"[" * 2000 + b"]" * 2000).decode()
    _error(
        client.get("/api/ui/intakes/delivery/items", params={"cursor": token}, headers=VIEW),
        400,
        "bad_request",
        "The query is not valid.",
    )
    _error(
        client.get("/api/ui/intakes/delivery/items?unknown=1&unknown=2", headers=VIEW),
        400,
        "bad_request",
        "The query is not valid.",
    )


def test_items_ready_precedes_other_reasons(
    api_engine: Engine, client: TestClient, playable: dict[str, Any], cache_root: Path
) -> None:
    _control(client, playable)
    with Session(api_engine) as session:
        for status in IntakeStatus:
            if status != IntakeStatus.REGISTERED:
                intake = _intake(session, status.value, status=status, profile=None)
                item = _add_item(session, intake, "._small.mov", 1)
                _preview(item, cache_root)
        session.commit()
    for status in IntakeStatus:
        if status != IntakeStatus.REGISTERED:
            row = _page(client, status.value)["items"][0]
            assert row["preview"]["status"] == "ready"
            assert row["preview"]["reason"] is None


def test_reads_privacy_exception_is_denial(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from sqlalchemy.exc import OperationalError

    _control(client, playable)

    def failure(session: Session, digest: bytes) -> str:
        raise OperationalError("privacy /private/path", {}, Exception("private"))

    monkeypatch.setattr(routes, "effective_privacy_level", failure)
    for url in (playable["url"], playable["hash_url"]):
        _denied(client.get(url, headers=P2))
    assert all(row["preview"]["reason"] == "restricted" for row in _page(client)["items"])
    assert "Preview privacy read failed" in caplog.text


def test_reads_page_failure_does_not_restart_snapshot(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError

    _control(client, playable)
    starts = []

    def record(connection: Any, cursor: Any, statement: str, *args: Any) -> None:
        if statement == "BEGIN":
            starts.append(statement)

    original = routes.preview_fact
    count = 0

    def fail_second(item: IngestItem) -> Any:
        nonlocal count
        count += 1
        if count == 2:
            raise OperationalError("metadata /private/path", {}, Exception("private"))
        return original(item)

    monkeypatch.setattr(routes, "preview_fact", fail_second)
    event.listen(api_engine, "before_cursor_execute", record)
    try:
        _error(
            client.get("/api/ui/intakes/delivery/items", headers=VIEW),
            503,
            "unavailable",
            "The catalogue could not be read.",
        )
    finally:
        event.remove(api_engine, "before_cursor_execute", record)
    assert count == 2
    assert starts == ["BEGIN"]


@pytest.mark.parametrize("error_type", [AttributeError, TypeError])
def test_reads_bad_fact_container_exceptions(
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    error_type: type[Exception],
    caplog: pytest.LogCaptureFixture,
) -> None:
    _control(client, playable)

    def broken(item: IngestItem) -> Any:
        raise error_type("bad /private/host metadata")

    monkeypatch.setattr(routes, "preview_fact", broken)
    for url in (playable["url"], playable["hash_url"]):
        _error(client.get(url, headers=VIEW), 404, "not_found", "No preview is available.")
    assert all(row["preview"]["reason"] == "not_made" for row in _page(client)["items"])
    assert "Invalid preview metadata container" in caplog.text


@pytest.mark.parametrize("spec", ["2.3", "2.4"])
def test_cleanup_cancel_during_open(
    api_engine: Engine,
    client: TestClient,
    playable: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    spec: str,
) -> None:
    import asyncio
    import os
    import threading

    _control(client, playable)
    real_open, real_close = os.open, os.close
    opened, release, closed = (threading.Event() for _ in range(3))
    leaf_fds = set()
    directory_fds = []
    closed_fds = []

    def opening(path: Any, flags: int, mode: int = 0o777, *, dir_fd: int | None = None) -> int:
        fd = real_open(path, flags, mode, dir_fd=dir_fd)
        if str(path) == playable["path"].name:
            leaf_fds.add(fd)
            opened.set()
            assert release.wait(5)
        else:
            directory_fds.append(fd)
        return fd

    def closing(fd: int) -> None:
        real_close(fd)
        closed_fds.append(fd)
        if len(closed_fds) == len(directory_fds) + len(leaf_fds):
            closed.set()

    monkeypatch.setattr(routes.os, "open", opening)
    monkeypatch.setattr(routes.os, "close", closing)

    async def run() -> None:
        task = asyncio.create_task(
            _raw_request(make_api_app(api_engine), _scope(playable["url"], spec), [])
        )
        try:
            assert await asyncio.to_thread(opened.wait, 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert _inode_fds(playable["path"]) == leaf_fds
        finally:
            release.set()
            assert await asyncio.to_thread(closed.wait, 2)

    asyncio.run(run())
    assert not _inode_fds(playable["path"])
    assert sorted(closed_fds) == sorted([*directory_fds, *leaf_fds])


def test_containment_root_resolution_error(
    client: TestClient,
    playable: dict[str, Any],
    cache_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The configured root's resolver can raise RuntimeError on Python 3.12."""
    _control(client, playable)
    loop = cache_root.parent / "root-loop"
    loop.symlink_to(loop)
    monkeypatch.setenv("SUTRADHARA_CACHE_ROOT", str(loop))
    for key in ("url", "hash_url"):
        _error(
            client.get(playable[key], headers=VIEW), 404, "not_found", "No preview is available."
        )


# --- CAM-PROXY-1 T9: the console reason follows fact and privacy precedence ------------


def test_cam_t9_camera_proxy_reason_and_facts(
    api_engine: Engine, client: TestClient, cache_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sutradhara.jobs.reconcilers import profiles

    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    monkeypatch.setitem(
        profiles.PROFILES,
        ("private-camera", "seg-preview"),
        profiles.PROFILES[("pre-archive-backup", "seg-preview")],
    )
    with Session(api_engine) as session:
        intake = _intake(session, "delivery")
        proxies = {}
        for name in ("skip", "orphan", "own", "donor", "denied"):
            item = _add_item(
                session,
                intake,
                f"card/M4ROOT/SUB/{name}S03.MP4",
                2_000_000,
                content=name.encode(),
            )
            proxies[name] = item.id
            if name != "orphan":
                _add_item(session, intake, f"card/M4ROOT/CLIP/{name}.MP4", 20_000_000)
            if name in ("own", "denied"):
                _preview(item, cache_root)
            if name == "denied":
                item.artifactclass = "private-camera"
        donor_intake = _intake(session, "donor-delivery")
        donor = _add_item(session, donor_intake, "donor.MP4", 2_000_000, content=b"donor")
        _preview(donor, cache_root)
        donor_digest = donor.logical_asset_hash.hex()
        session.commit()
    _restrict(api_engine, artifactclass="private-camera")
    rows = {row["id"]: row for row in _page(client)["items"]}
    skipped = rows[str(proxies["skip"])]["preview"]
    assert skipped["reason"] == "camera_proxy"
    assert skipped == {
        "status": "no_preview_by_design",
        "reason": "camera_proxy",
        "message": None,
        "url": None,
        "rule": "sony-sub",
    }
    assert rows[str(proxies["orphan"])]["preview"] == {
        "status": "unavailable",
        "reason": "not_made",
        "message": None,
        "url": None,
    }
    assert rows[str(proxies["own"])]["preview"] == {
        "status": "ready",
        "reason": None,
        "message": None,
        "url": f"/api/ui/previews/{proxies['own']}",
    }
    assert rows[str(proxies["donor"])]["preview"] == {
        "status": "ready",
        "reason": None,
        "message": None,
        "url": f"/api/ui/previews/by-sha256/{donor_digest}",
    }
    assert rows[str(proxies["denied"])]["preview"] == {
        "status": "unavailable",
        "reason": "restricted",
        "message": None,
        "url": None,
    }
    for name in ("own", "donor", "denied"):
        assert "rule" not in rows[str(proxies[name])]["preview"]


@pytest.mark.parametrize("role", ["viewer", "admin"])
def test_items_only_explain_blocked_preview_transcodes(
    api_engine: Engine, client: TestClient, cache_root: Path, role: str
) -> None:
    cases = {
        "damage": "stderr-pattern:damage",
        "capability": "stderr-pattern:capability",
        "no_video_stream": "no-video-stream",
        "blocked": "other",
    }
    with Session(api_engine) as session:
        intake = _intake(session, "delivery")

        def condition(
            name: str,
            state: str,
            reason: str,
            message: str | None,
            *,
            domain: str = "derivation",
            kind: str = "transcode",
        ) -> IngestItem:
            item = _add_item(session, intake, f"{name}.mov", 2_000_000)
            session.add(
                ReconciliationCondition(
                    domain=domain,
                    target_key=make_target_key(item.id, kind),
                    observed_state="missing",
                    condition=state,
                    reason=reason,
                    message=message,
                )
            )
            return item

        for name, reason in cases.items():
            message = None if name == "blocked" else f"{name} reading /private/cache/file.mov"
            condition(name, "blocked", reason, message)
        private = "operator name and administrator note"
        for state in ("suppressed", "backoff", "satisfied"):
            condition(state, state, cases["damage"], private)
        condition("index", "blocked", cases["damage"], private, kind="index")
        condition("other", "blocked", cases["damage"], private, domain="bundle_copy")
        ready = condition("ready", "blocked", cases["damage"], private)
        _preview(ready, cache_root)
        session.commit()

    page = _page(client, role=role)
    assert "/private" not in str(page)
    assert private not in str(page)
    previews = {row["virtual_path"]: row["preview"] for row in page["items"]}
    for name in cases:
        assert previews[f"{name}.mov"] == {
            "status": "unavailable",
            "reason": name,
            "message": sanitize_text(f"{name} reading /private/cache/file.mov")
            if role == "admin" and name != "blocked"
            else None,
            "url": None,
        }
    for name in ("suppressed", "backoff", "satisfied", "index", "other"):
        # No condition reason or note. Keep the existing missing-preview state.
        assert previews[f"{name}.mov"] == {
            "status": "unavailable",
            "reason": "not_made",
            "message": None,
            "url": None,
        }
    assert previews["ready.mov"]["status"] == "ready"
    assert previews["ready.mov"]["reason"] is None
    assert previews["ready.mov"]["message"] is None


@pytest.mark.parametrize(
    "path",
    [
        "/mnt/Media Vault/private/cache/file.mov",
        "/mnt/Media Vault 02/private/x.mov",
        r"C:\New Media Vault\private\x.mov",
    ],
)
def test_preview_message_requires_admin(api_engine: Engine, client: TestClient, path: str) -> None:
    message = f"damage reading {path}"
    with Session(api_engine) as session:
        intake = _intake(session, "delivery")
        item = _add_item(session, intake, "clip.mov", 2_000_000)
        session.add(
            ReconciliationCondition(
                domain="derivation",
                target_key=make_target_key(item.id, "transcode"),
                observed_state="missing",
                condition="blocked",
                reason="stderr-pattern:damage",
                message=message,
            )
        )
        session.commit()

    response = client.get("/api/ui/intakes/delivery/items", headers=VIEW)
    assert response.status_code == 200
    for part in ("Vault", "private", "cache"):
        assert part not in response.text
    preview = response.json()["items"][0]["preview"]
    assert preview["reason"] == "damage"
    assert preview["message"] is None

    admin_preview = _page(client, role="admin")["items"][0]["preview"]
    assert admin_preview == {**preview, "message": sanitize_text(message)}
