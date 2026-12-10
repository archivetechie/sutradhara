"""HTTP contract tests for intake and archive/catalog console read models."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event, func, select
from sqlalchemy.pool import QueuePool

from sutradhara.api.routes_intake_archive import MAX_LIMIT, _intake_payload
from sutradhara.archive_predicate import intake_archive_state_expr
from sutradhara.catalog.models import (
    Arrangement,
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    AssetDerivation,
    AssetLocator,
    Backend,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    Submission,
    SubmissionMember,
)
from sutradhara.catalog.session import locator_key, session_scope
from sutradhara.catalog.types import (
    ArrangementStatus,
    BackendKind,
    BackendTier,
    CopyHealth,
    CopySource,
    IntakeSourceKind,
    IntakeStatus,
    MediaKind,
    RetentionState,
    SubmissionStatus,
)
from sutradhara.grpc import status as grpc_status
from sutradhara.grpc import store as grpc_store
from sutradhara.occurrence import obligated_member_name
from sutradhara.sealing.port import Representation
from tests.api.conftest import auth_headers, make_api_app, seed_artifactclass
from tests.bundle_group_helpers import bundle_kwargs

INTAKE_KEYS = {
    "journey_stage",
    "stage_started_at",
    "stage_due_at",
    "copy_index",
    "copy_count",
    "stage_detail",
    "tape_written_at",
    "tape_checked_at",
    "tape_media_ids",
    "handed_over_at",
    "handover_path",
    "source_label",
    "source_paths",
    "attention",
    "history",
    "intake_id",
    "operator",
    "source_kind",
    "fixity_origin",
    "artifactclass",
    "label",
    "status",
    "retention_state",
    "purge_status",
    "created_at",
    "updated_at",
    "registered_at",
    "quarantined_at",
    "item_count",
    "bytes_total",
    "archived",
    "archive_state",
    "archiveSemantics",
    "source_release_safe",
    "source_keep_until_handover",
    "source_partial",
    "novelty",
}
INTAKE_DETAIL_KEYS = INTAKE_KEYS | {"items", "derivations", "source_copy_checked"}
INGEST_ITEM_KEYS = {
    "content_sha256",
    "virtual_path",
    "size_bytes",
    "artifactclass",
    "disposition",
}
DERIVATION_KEYS = {"kind", "source_sha256", "derived_sha256"}
BUNDLE_KEYS = {
    "id",
    "artifactclasses",
    # Kept alongside the list for the console, which reads the singular key as
    # non-optional; see test_bundle_payload_keeps_the_singular_artifactclass_key.
    "artifactclass",
    "status",
    "member_count",
    "total_bytes",
    "copy_count",
    "opened_at",
    "sealed_at",
}
SUBMISSION_KEYS = {
    "id",
    "arrangement_id",
    "artifactclass",
    "member_count",
    "status",
    "submitted_by",
    "submitted_at",
    "archived_at",
}
ASSET_DETAIL_KEYS = {
    "content_sha256",
    "artifactclass",
    "size_bytes",
    "originating_intake_id",
    "copies",
}
COPY_KEYS = {
    "backend_name",
    "backend_kind",
    "tier",
    "pool_id",
    "health",
    "source",
    "representation",
    "last_checked_at",
}
CATALOG_KEYS = {
    "content_sha256",
    "artifactclass",
    "media_kind",
    "size_bytes",
    "copy_count",
    "health_rollup",
    "last_checked_at",
}


def test_intakes_page_bounds_loaded_copies(api_engine: Engine) -> None:
    """A one-delivery page must not materialize other deliveries' pool copies."""
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    with session_scope(api_engine) as session:
        backend, pool = _add_backend_pool(session, "tape", BackendKind.REM_TAPE, "s-masters")
        pool.representation = Representation.RAW_BYTES.value
        session.add(ArtifactClassPool(artifactclass="s-masters", pool_id=pool.id, active=True))
        for index in range(24):
            identifier = f"delivery-{index:02}"
            digest = _digest(identifier)
            _add_asset(session, digest, size=10)
            intake = _add_intake(session, identifier, artifactclass="s-masters", created_at=base)
            intake.handover_team_root = "/team"
            _add_item(
                session,
                intake_id=identifier,
                digest=digest,
                artifactclass="s-masters",
                virtual_path="clip.mov",
                as_received_path="clip.mov",
                created_at=base,
            )
            bundle = _add_bundle(
                session,
                identifier,
                artifactclass="s-masters",
                status="sealed",
                total_bytes=10,
                member_count=1,
                opened_at=base,
                sealed_at=base,
            )
            member_path = obligated_member_name(identifier, "clip.mov")
            _add_bundle_member(session, bundle, digest, size=10, member_path=member_path)
            copy = _add_bundle_copy(
                session, bundle, backend, pool, locator={"tape_uuid": f"{index:032x}"}
            )
            copy.last_measured_digest = copy.integrity_hash
            copy.last_measured_at = base
            session.add(
                AssetLocator(
                    logical_asset_hash=digest,
                    pool_id=pool.id,
                    copy_id=copy.id,
                    bundle_id=bundle.id,
                    native_locator=copy.native_locator,
                    member_path=member_path,
                    representation=pool.representation,
                )
            )

    loaded = []

    def copy_loaded(copy, context):
        loaded.append(copy.id)

    with TestClient(make_api_app(api_engine)) as client:
        event.listen(Copy, "load", copy_loaded)
        try:
            response = client.get("/api/ui/intakes?limit=1", headers=auth_headers("viewer"))
        finally:
            event.remove(Copy, "load", copy_loaded)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["total"] == 24
    assert [row["intake_id"] for row in body["intakes"]] == ["delivery-23"]
    assert body["intakes"][0]["tape_media_ids"] == [f"{23:032x}"]
    # Allow repeated page-local evidence reads, but never a 24-copy collection.
    assert len(loaded) <= 4, loaded


def test_intake_contract_detail_uses_virtual_paths_and_cross_intake_derivations(
    api_engine: Engine,
) -> None:
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    source_hash = _digest("source")
    derived_hash = _digest("derived")
    with session_scope(api_engine) as session:
        _add_asset(session, source_hash, size=10)
        _add_asset(session, derived_hash, size=20)
        _add_intake(session, "intake-a", artifactclass="s-masters", created_at=base)
        _add_intake(
            session,
            "intake-b",
            artifactclass="s-proxy",
            created_at=base + dt.timedelta(minutes=1),
        )
        source_item = _add_item(
            session,
            intake_id="intake-a",
            digest=source_hash,
            artifactclass="s-masters",
            virtual_path="event/source.mov",
            as_received_path="/mnt/card/private/source.mov",
            created_at=base,
        )
        derived_item = _add_item(
            session,
            intake_id="intake-b",
            digest=derived_hash,
            artifactclass="s-proxy",
            virtual_path="proxy/source.mp4",
            as_received_path="/var/lib/replica/cache/source.mp4",
            created_at=base + dt.timedelta(minutes=1),
        )
        session.add(
            AssetDerivation(
                source_item_id=source_item.id,
                derived_item_id=derived_item.id,
                kind="transcode",
                created_at=base + dt.timedelta(minutes=2),
            )
        )
    client = TestClient(make_api_app(api_engine))

    list_response = client.get(
        "/api/ui/intakes?status=registered&limit=10", headers=auth_headers("viewer")
    )
    detail_response = client.get("/api/ui/intakes/intake-a", headers=auth_headers("viewer"))

    assert list_response.status_code == 200
    list_body = list_response.json()
    assert set(list_body) == {"total", "truncated", "intakes"}
    assert list_body["total"] == 2
    assert list_body["truncated"] is False
    assert [row["intake_id"] for row in list_body["intakes"]] == ["intake-b", "intake-a"]
    assert all(set(row) == INTAKE_KEYS for row in list_body["intakes"])

    assert detail_response.status_code == 200
    body = detail_response.json()
    assert set(body) == INTAKE_DETAIL_KEYS
    assert body["intake_id"] == "intake-a"
    assert body["item_count"] == 1
    assert body["bytes_total"] == 10
    assert body["novelty"] == {
        "total": 1,
        "new": 0,
        "known_durable": 0,
        "known_under_durable": 0,
        "reverified": 0,
        "legacy_unknown": 1,
    }
    assert body["items"] == [
        {
            "content_sha256": source_hash.hex(),
            "virtual_path": "event/source.mov",
            "size_bytes": 10,
            "artifactclass": "s-masters",
            "disposition": "legacy_unknown",
        }
    ]
    assert set(body["items"][0]) == INGEST_ITEM_KEYS
    assert body["derivations"] == [
        {
            "kind": "transcode",
            "source_sha256": source_hash.hex(),
            "derived_sha256": derived_hash.hex(),
        }
    ]
    assert set(body["derivations"][0]) == DERIVATION_KEYS
    payload_text = json.dumps(body)
    assert "as_received_path" not in payload_text
    assert "/mnt/card" not in payload_text
    assert "/var/lib/replica" not in payload_text


def test_intakes_stage_filters_registered_archive_evidence(api_engine: Engine) -> None:
    """Guards: a stored ``Submission.status == archived`` flag counting as
    archive evidence.

    ``registered-submission`` has nothing but that flag — no sealed bundle, no
    verified copies. Under the derived predicate it is NOT archived, and this
    test pins the deliberate tightening: an intake reaches the archived stage
    only on sealed, sufficiently-replicated media.
    """
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    bundle_hash = _digest("stage-bundle-evidence")
    submission_hash = _digest("stage-submission-evidence")
    unarchived_hash = _digest("stage-no-evidence")
    with session_scope(api_engine) as session:
        _add_asset(session, bundle_hash, size=10)
        _add_asset(session, submission_hash, size=20)
        _add_asset(session, unarchived_hash, size=30)

        _add_intake(
            session,
            "registered-bundle",
            artifactclass="s-masters",
            created_at=base + dt.timedelta(minutes=1),
        )
        _add_item(
            session,
            intake_id="registered-bundle",
            digest=bundle_hash,
            artifactclass="s-masters",
            virtual_path="bundle/clip.mov",
            as_received_path="/card/bundle/clip.mov",
            created_at=base + dt.timedelta(minutes=1),
        )
        _add_intake(
            session,
            "registered-submission",
            artifactclass="s-masters",
            created_at=base + dt.timedelta(minutes=2),
        )
        submission_item = _add_item(
            session,
            intake_id="registered-submission",
            digest=submission_hash,
            artifactclass="s-masters",
            virtual_path="submitted/clip.mov",
            as_received_path="/card/submitted/clip.mov",
            created_at=base + dt.timedelta(minutes=2),
        )
        _add_archived_submission_member(
            session,
            item=submission_item,
            submission_id="stage-submission",
            artifactclass="s-masters",
            created_at=base + dt.timedelta(minutes=3),
        )
        _add_intake(
            session,
            "registered-unarchived",
            artifactclass="s-masters",
            created_at=base + dt.timedelta(minutes=4),
        )
        _add_item(
            session,
            intake_id="registered-unarchived",
            digest=unarchived_hash,
            artifactclass="s-masters",
            virtual_path="plain/clip.mov",
            as_received_path="/card/plain/clip.mov",
            created_at=base + dt.timedelta(minutes=4),
        )
        _add_intake(
            session,
            "quarantined-stage",
            artifactclass="s-masters",
            created_at=base + dt.timedelta(minutes=5),
            status=IntakeStatus.QUARANTINED,
        )
        _add_intake(
            session,
            "verifying-with-evidence",
            artifactclass="s-masters",
            created_at=base + dt.timedelta(minutes=6),
            status=IntakeStatus.VERIFYING,
        )
        _add_item(
            session,
            intake_id="verifying-with-evidence",
            digest=bundle_hash,
            artifactclass="s-masters",
            virtual_path="verifying/clip.mov",
            as_received_path="/card/verifying/clip.mov",
            created_at=base + dt.timedelta(minutes=6),
        )
        bundle = _add_bundle(
            session,
            "stage-sealed-bundle",
            artifactclass="s-masters",
            status="sealed",
            total_bytes=10,
            member_count=1,
            opened_at=base + dt.timedelta(minutes=7),
            sealed_at=base + dt.timedelta(minutes=8),
        )
        _add_bundle_member(session, bundle, bundle_hash, size=10)
        _make_archive_evidence(session, bundle)
    client = TestClient(make_api_app(api_engine))

    archived = client.get("/api/ui/intakes?stage=archived&limit=10", headers=auth_headers("viewer"))
    unarchived = client.get(
        "/api/ui/intakes?stage=registered_unarchived&limit=10",
        headers=auth_headers("viewer"),
    )
    quarantined = client.get(
        "/api/ui/intakes?status=quarantined&limit=10",
        headers=auth_headers("viewer"),
    )
    verifying = client.get(
        "/api/ui/intakes?status=verifying&limit=10",
        headers=auth_headers("viewer"),
    )
    contradictory = client.get(
        "/api/ui/intakes?status=quarantined&stage=archived&limit=10",
        headers=auth_headers("viewer"),
    )
    bad_stage = client.get("/api/ui/intakes?stage=done", headers=auth_headers("viewer"))

    assert archived.status_code == 200
    archived_body = archived.json()
    assert archived_body["total"] == 1
    assert archived_body["truncated"] is False
    assert [row["intake_id"] for row in archived_body["intakes"]] == ["registered-bundle"]
    assert all(row["status"] == "registered" for row in archived_body["intakes"])

    assert unarchived.status_code == 200
    assert unarchived.json()["total"] == 2
    assert unarchived.json()["truncated"] is False
    # The submission-flag intake is here now, not in `archived`.
    assert [row["intake_id"] for row in unarchived.json()["intakes"]] == [
        "registered-unarchived",
        "registered-submission",
    ]

    assert quarantined.status_code == 200
    assert quarantined.json()["total"] == 1
    assert quarantined.json()["intakes"][0]["intake_id"] == "quarantined-stage"
    assert verifying.status_code == 200
    assert verifying.json()["total"] == 1
    assert verifying.json()["intakes"][0]["intake_id"] == "verifying-with-evidence"
    assert contradictory.status_code == 200
    assert contradictory.json() == {"total": 0, "truncated": False, "intakes": []}
    assert bad_stage.status_code == 400
    assert bad_stage.json()["detail"]["error"] == "bad_request"


def test_intake_archive_state_none_partial_complete_and_empty(api_engine: Engine) -> None:
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    sealed_hash = _digest("archive-state-sealed")
    missing_hash = _digest("archive-state-missing")
    with session_scope(api_engine) as session:
        _add_asset(session, sealed_hash, size=10)
        _add_asset(session, missing_hash, size=20)
        for intake_id in ("none", "partial", "complete", "empty"):
            _add_intake(session, intake_id, artifactclass="s-masters", created_at=base)
        _add_item(
            session,
            intake_id="none",
            digest=missing_hash,
            artifactclass="s-masters",
            virtual_path="none.mov",
            as_received_path="/card/none.mov",
            created_at=base,
        )
        for intake_id in ("partial", "complete"):
            _add_item(
                session,
                intake_id=intake_id,
                digest=sealed_hash,
                artifactclass="s-masters",
                virtual_path=f"{intake_id}/sealed.mov",
                as_received_path=f"/card/{intake_id}/sealed.mov",
                created_at=base,
            )
        _add_item(
            session,
            intake_id="partial",
            digest=missing_hash,
            artifactclass="s-masters",
            virtual_path="partial/missing.mov",
            as_received_path="/card/partial/missing.mov",
            created_at=base,
        )
        bundle = _add_bundle(
            session,
            "archive-state-bundle",
            artifactclass="s-masters",
            status="sealed",
            total_bytes=10,
            member_count=1,
            opened_at=base,
            sealed_at=base,
        )
        _add_bundle_member(session, bundle, sealed_hash, size=10)
        _make_archive_evidence(session, bundle)

    with session_scope(api_engine) as session:
        rows = session.execute(
            select(Intake, intake_archive_state_expr().label("archive_state")).where(
                Intake.intake_id.in_(("none", "partial", "complete", "empty"))
            )
        )
        by_id = {
            intake.intake_id: _intake_payload(
                session,
                intake,
                item_count=len(intake.items),
                bytes_total=sum(item.size_bytes for item in intake.items),
                archive_state=str(archive_state),
                archived=str(archive_state) in {"partial", "complete"},
            )
            for intake, archive_state in rows
        }

    assert by_id["none"]["archive_state"] == "none"
    assert by_id["partial"]["archive_state"] == "partial"
    assert by_id["complete"]["archive_state"] == "complete"
    assert by_id["empty"]["archive_state"] == "none"
    assert by_id["none"]["archived"] is False
    assert by_id["partial"]["archived"] is True
    assert by_id["complete"]["archived"] is True
    assert by_id["empty"]["archived"] is False
    assert all(row["archiveSemantics"] == 2 for row in by_id.values())


def test_archived_boolean_is_all_semantics_with_no_gate_left(
    api_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Guards: the deleted rollout gate coming back as an environment read.

    ``SUTRADHARA_ARCHIVED_ALL_SEMANTICS`` is gone, not defaulted (pre-production,
    no runtime flags). A partially-archived intake is ``archived: false`` and
    stays out of the archived stage filter no matter what the environment says,
    and an environment value that used to be *invalid* no longer fails app
    creation because nothing reads it.
    """
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    archived_hash = _digest("gate-archived")
    missing_hash = _digest("gate-missing")
    with session_scope(api_engine) as session:
        _add_asset(session, archived_hash, size=10)
        _add_asset(session, missing_hash, size=20)
        _add_intake(session, "gate-partial", artifactclass="s-masters", created_at=base)
        for digest, name in ((archived_hash, "archived"), (missing_hash, "missing")):
            _add_item(
                session,
                intake_id="gate-partial",
                digest=digest,
                artifactclass="s-masters",
                virtual_path=f"{name}.mov",
                as_received_path=f"/card/{name}.mov",
                created_at=base,
            )
        bundle = _add_bundle(
            session,
            "gate-bundle",
            artifactclass="s-masters",
            status="sealed",
            total_bytes=10,
            member_count=1,
            opened_at=base,
            sealed_at=base,
        )
        _add_bundle_member(session, bundle, archived_hash, size=10)
        _make_archive_evidence(session, bundle)

    monkeypatch.setenv("SUTRADHARA_ARCHIVED_ALL_SEMANTICS", "enabled")
    client = TestClient(make_api_app(api_engine))
    detail = client.get("/api/ui/intakes/gate-partial", headers=auth_headers("viewer"))
    stage_archived = client.get("/api/ui/intakes?stage=archived", headers=auth_headers("viewer"))
    stage_unarchived = client.get(
        "/api/ui/intakes?stage=registered_unarchived", headers=auth_headers("viewer")
    )

    assert detail.json()["archive_state"] == "partial"
    assert detail.json()["archived"] is False
    assert stage_archived.json()["intakes"] == []
    assert [row["intake_id"] for row in stage_unarchived.json()["intakes"]] == ["gate-partial"]


def test_gate_env_variable_has_no_reader_left_in_the_tree() -> None:
    """Grep-level assertion: the env gate is deleted, not merely unread."""
    import subprocess
    from pathlib import Path as _Path

    root = _Path(__file__).resolve().parents[2]
    hits = subprocess.run(
        ["git", "grep", "-l", "SUTRADHARA_ARCHIVED_ALL_SEMANTICS", "--", "src", "docs"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert hits.stdout.strip() == "", hits.stdout


def test_sealed_bundle_without_enough_verified_copies_is_not_archive_evidence(
    api_engine: Engine,
) -> None:
    """Guards: "sealed" being read as "durable".

    A sealed bundle with copies that were never measured, or fewer verified
    copies than the member class declares, is not archive evidence — releasing
    a card on it would delete the only readable instance of material whose
    single tape copy has never been read back.
    """
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    digest = _digest("under-replicated")
    with session_scope(api_engine) as session:
        _add_asset(session, digest, size=10)
        _add_intake(session, "under-replicated", artifactclass="s-masters", created_at=base)
        _add_item(
            session,
            intake_id="under-replicated",
            digest=digest,
            artifactclass="s-masters",
            virtual_path="clip.mov",
            as_received_path="/card/clip.mov",
            created_at=base,
        )
        bundle = _add_bundle(
            session,
            "under-replicated-bundle",
            artifactclass="s-masters",
            status="sealed",
            total_bytes=10,
            member_count=1,
            opened_at=base,
            sealed_at=base,
        )
        _add_bundle_member(session, bundle, digest, size=10)
        # Two copies demanded, one verified copy written.
        _make_archive_evidence(session, bundle, min_copies=2, verified_copies=1)

    client = TestClient(make_api_app(api_engine))
    detail = client.get("/api/ui/intakes/under-replicated", headers=auth_headers("viewer"))
    assert detail.json()["archive_state"] == "none"
    assert detail.json()["archived"] is False


def test_archive_bundle_and_submission_contracts_and_status_vocabularies(
    api_engine: Engine,
) -> None:
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    digest = _digest("bundle-member")
    with session_scope(api_engine) as session:
        _add_asset(session, digest, size=123)
        backend, pool = _add_backend_pool(session, "rem-main", BackendKind.REM_TAPE, "main-pool")
        bundle = _add_bundle(
            session,
            "bundle-1",
            artifactclass="s-masters",
            status="sealed",
            total_bytes=123,
            member_count=1,
            opened_at=base,
            sealed_at=base + dt.timedelta(minutes=5),
        )
        _add_bundle_member(session, bundle, digest, size=123)
        _add_bundle_copy(
            session,
            bundle,
            backend,
            pool,
            locator={"media_id": "VOL001", "object_id": "bundle-1"},
        )
        _add_submission_fixture(
            session,
            intake_id="submission-intake",
            submission_id="sub-1",
            artifactclass="s-masters",
            status=SubmissionStatus.PENDING_ARCHIVE,
            created_at=base,
        )
    client = TestClient(make_api_app(api_engine))

    bundles = client.get(
        "/api/ui/archive/bundles?artifactclass=s-masters&status=sealed&limit=10",
        headers=auth_headers("viewer"),
    )
    submissions = client.get(
        "/api/ui/archive/submissions?status=pending_archive&limit=10",
        headers=auth_headers("viewer"),
    )
    bad_bundle_status = client.get(
        "/api/ui/archive/bundles?status=deleted",
        headers=auth_headers("viewer"),
    )
    bad_submission_status = client.get(
        "/api/ui/archive/submissions?status=flushing",
        headers=auth_headers("viewer"),
    )

    assert bundles.status_code == 200
    bundle_body = bundles.json()
    assert set(bundle_body) == {"total", "truncated", "bundles"}
    assert bundle_body["total"] == 1
    assert bundle_body["truncated"] is False
    assert set(bundle_body["bundles"][0]) == BUNDLE_KEYS
    assert bundle_body["bundles"][0]["status"] == "sealed"
    assert bundle_body["bundles"][0]["copy_count"] == 1

    assert submissions.status_code == 200
    submission_body = submissions.json()
    assert set(submission_body) == {"total", "truncated", "submissions"}
    assert submission_body["total"] == 1
    assert submission_body["truncated"] is False
    assert set(submission_body["submissions"][0]) == SUBMISSION_KEYS
    assert submission_body["submissions"][0]["status"] == "pending_archive"

    assert bad_bundle_status.status_code == 400
    assert bad_bundle_status.json()["detail"]["error"] == "bad_request"
    assert bad_submission_status.status_code == 400
    assert bad_submission_status.json()["detail"]["error"] == "bad_request"


def test_bundle_payload_keeps_the_singular_artifactclass_key(
    api_engine: Engine,
) -> None:
    """Guards: the console's Class field silently going blank.

    The member-grain rewrite added ``artifactclasses`` (a list). The console
    still reads the singular ``artifactclass`` as a non-optional string — the
    Class detail metric, and the bundle-sourced entries of the class filter
    list, which are collected through ``.filter(Boolean)`` and would therefore
    swallow an ``undefined`` and drop those classes with no error anywhere. So
    the singular key stays alongside the list until the console reads the list.

    For a group bundle holding several classes the singular key carries the
    **first of the sorted classes** — a deterministic choice pinned here, not a
    claim that the bundle has one class. A bundle with no members and no
    deriving policy has an empty list and a ``None`` singular.
    """
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    masters_digest = _digest("group-member-masters")
    proxy_digest = _digest("group-member-proxy")
    with session_scope(api_engine) as session:
        _add_asset(session, masters_digest, size=64)
        _add_asset(session, proxy_digest, size=32)
        group_bundle = _add_bundle(
            session,
            "bundle-group",
            artifactclass="z-proxy",
            status="sealed",
            total_bytes=96,
            member_count=2,
            opened_at=base + dt.timedelta(minutes=1),
            sealed_at=base + dt.timedelta(minutes=5),
        )
        # Added proxy-first so "first of the sorted classes" cannot be mistaken
        # for "the class of the first member added".
        _add_bundle_member(session, group_bundle, proxy_digest, size=32, member_path="p.mp4")
        group_bundle._test_artifactclass = "a-masters"
        _add_bundle_member(session, group_bundle, masters_digest, size=64, member_path="m.mov")
        _add_bundle(
            session,
            "bundle-memberless",
            artifactclass="s-masters",
            status="open",
            total_bytes=0,
            member_count=0,
            opened_at=base,
        )
    client = TestClient(make_api_app(api_engine))

    response = client.get("/api/ui/archive/bundles?limit=10", headers=auth_headers("viewer"))

    assert response.status_code == 200
    payload = {row["id"]: row for row in response.json()["bundles"]}
    assert set(payload) == {"bundle-group", "bundle-memberless"}
    for row in payload.values():
        assert set(row) == BUNDLE_KEYS

    group = payload["bundle-group"]
    assert group["artifactclasses"] == ["a-masters", "z-proxy"]
    assert group["artifactclass"] == "a-masters"

    memberless = payload["bundle-memberless"]
    assert memberless["artifactclasses"] == []
    assert memberless["artifactclass"] is None


def test_archive_asset_uses_asset_locator_origin_rule_and_locator_shaping(
    api_engine: Engine,
) -> None:
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    digest = _digest("locator-only-asset")
    with session_scope(api_engine) as session:
        _add_asset(session, digest, size=456)
        _add_intake(session, "origin-old", artifactclass="s-masters", created_at=base)
        _add_item(
            session,
            intake_id="origin-old",
            digest=digest,
            artifactclass="s-masters",
            virtual_path="old/clip.mov",
            as_received_path="/card/a/clip.mov",
            created_at=base,
        )
        _add_intake(
            session,
            "origin-new",
            artifactclass="s-proxy",
            created_at=base + dt.timedelta(hours=1),
        )
        _add_item(
            session,
            intake_id="origin-new",
            digest=digest,
            artifactclass="s-proxy",
            virtual_path="new/clip.mp4",
            as_received_path="/card/b/clip.mp4",
            created_at=base + dt.timedelta(hours=1),
        )
        backend, pool = _add_backend_pool(session, "rem-main", BackendKind.REM_TAPE, "main-pool")
        bundle = _add_bundle(
            session,
            "bundle-locator-only",
            artifactclass="s-masters",
            status="sealed",
            total_bytes=456,
            member_count=1,
            opened_at=base,
        )
        _add_bundle_member(session, bundle, digest, size=456)
        copy = _add_bundle_copy(
            session,
            bundle,
            backend,
            pool,
            locator={
                "media_id": "VOL001",
                "object_path": "/var/lib/replica/private/bundle.rem-object",
            },
            health=CopyHealth.SUSPECT,
            last_checked_at=base + dt.timedelta(hours=2),
        )
        session.add(
            AssetLocator(
                logical_asset_hash=digest,
                pool_id=pool.id,
                copy_id=copy.id,
                bundle_id=bundle.id,
                native_locator={"first_chunk_lba": 7, "debug_path": "/srv/archive/member.mov"},
                member_path="clip.mov",
                representation="REM_OBJECT_V1",
                created_at=base + dt.timedelta(hours=2),
            )
        )
        direct_copy_count = session.scalar(
            select(func.count()).select_from(Copy).where(Copy.logical_asset_hash == digest)
        )
        assert direct_copy_count == 0
    client = TestClient(make_api_app(api_engine))

    admin_response = client.get(
        f"/api/ui/archive/assets/{digest.hex()}",
        headers=auth_headers("admin"),
    )
    viewer_response = client.get(
        f"/api/ui/archive/assets/{digest.hex()}",
        headers=auth_headers("viewer"),
    )

    assert admin_response.status_code == 200
    admin_body = admin_response.json()
    assert set(admin_body) == ASSET_DETAIL_KEYS
    assert admin_body["originating_intake_id"] == "origin-new"
    assert admin_body["artifactclass"] == "s-proxy"
    assert len(admin_body["copies"]) == 1
    admin_copy = admin_body["copies"][0]
    assert set(admin_copy) == COPY_KEYS | {"locator_summary"}
    assert admin_copy["backend_kind"] == "rem_tape"
    assert admin_copy["tier"] == "self_describing"
    assert admin_copy["health"] == "suspect"
    assert admin_copy["representation"] == "REM_OBJECT_V1"
    assert admin_copy["locator_summary"] == "media VOL001"
    admin_text = json.dumps(admin_body)
    assert "/var/lib" not in admin_text
    assert "/srv/archive" not in admin_text

    assert viewer_response.status_code == 200
    viewer_body = viewer_response.json()
    viewer_copy = viewer_body["copies"][0]
    assert set(viewer_copy) == COPY_KEYS
    assert "locator_summary" not in viewer_copy
    assert viewer_copy["backend_kind"] == "rem_tape"
    assert viewer_copy["tier"] == "self_describing"
    assert viewer_copy["health"] == "suspect"


def test_catalog_assets_are_asset_class_pairs_with_offset_paging(api_engine: Engine) -> None:
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    digest = _digest("multi-class-asset")
    with session_scope(api_engine) as session:
        _add_asset(session, digest, size=99, media_kind=MediaKind.VIDEO)
        _add_intake(session, "catalog-intake", artifactclass="s-masters", created_at=base)
        _add_item(
            session,
            intake_id="catalog-intake",
            digest=digest,
            artifactclass="s-masters",
            virtual_path="masters/clip.mov",
            as_received_path="/card/clip.mov",
            created_at=base + dt.timedelta(minutes=1),
        )
        backend, pool = _add_backend_pool(session, "disk-main", BackendKind.SSH_DISK, "disk-pool")
        bundle = _add_bundle(
            session,
            "proxy-bundle",
            artifactclass="s-proxy",
            status="sealed",
            total_bytes=99,
            member_count=1,
            opened_at=base + dt.timedelta(minutes=2),
        )
        _add_bundle_member(
            session,
            bundle,
            digest,
            size=99,
            member_path="proxies/clip.mp4",
            added_at=base + dt.timedelta(minutes=2),
        )
        copy = _add_bundle_copy(
            session,
            bundle,
            backend,
            pool,
            locator={"key": "/srv/disk/private/proxy-bundle"},
            health=CopyHealth.OK,
            last_checked_at=base + dt.timedelta(minutes=3),
        )
        session.add(
            AssetLocator(
                logical_asset_hash=digest,
                pool_id=pool.id,
                copy_id=copy.id,
                bundle_id=bundle.id,
                native_locator={"opaque_key": "/srv/disk/private/proxies/clip.mp4"},
                member_path="proxies/clip.mp4",
                representation="RAW",
                created_at=base + dt.timedelta(minutes=3),
            )
        )
    client = TestClient(make_api_app(api_engine))

    full = client.get(
        f"/api/ui/catalog/assets?q={digest.hex()[:12]}&limit=10",
        headers=auth_headers("viewer"),
    )
    first = client.get(
        f"/api/ui/catalog/assets?q={digest.hex()[:12]}&limit=1&offset=0",
        headers=auth_headers("viewer"),
    )
    second = client.get(
        f"/api/ui/catalog/assets?q={digest.hex()[:12]}&limit=1&offset=1",
        headers=auth_headers("viewer"),
    )
    filtered = client.get(
        f"/api/ui/catalog/assets?q={digest.hex()[:12]}&artifactclass=s-proxy&limit=10",
        headers=auth_headers("viewer"),
    )

    assert full.status_code == 200
    full_body = full.json()
    assert set(full_body) == {"total", "truncated", "assets"}
    assert full_body["total"] == 2
    assert full_body["truncated"] is False
    assert {row["artifactclass"] for row in full_body["assets"]} == {"s-masters", "s-proxy"}
    assert all(row["content_sha256"] == digest.hex() for row in full_body["assets"])
    assert all(set(row) == CATALOG_KEYS for row in full_body["assets"])
    assert all(row["copy_count"] == 1 for row in full_body["assets"])
    assert all(row["health_rollup"] == "ok" for row in full_body["assets"])
    assert all(row["media_kind"] == "video" for row in full_body["assets"])

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["total"] == 2
    assert first.json()["truncated"] is True
    assert second.json()["truncated"] is False
    assert first.json()["assets"][0] != second.json()["assets"][0]
    assert [first.json()["assets"][0], second.json()["assets"][0]] == full_body["assets"]

    assert filtered.status_code == 200
    assert filtered.json()["total"] == 1
    assert filtered.json()["assets"][0]["artifactclass"] == "s-proxy"


def test_p4_read_models_require_can_view(api_engine: Engine) -> None:
    client = TestClient(make_api_app(api_engine))
    digest = "00" * 32

    for path in (
        "/api/ui/intakes",
        "/api/ui/intakes?stage=archived",
        "/api/ui/intakes/any",
        "/api/ui/archive/bundles",
        "/api/ui/archive/submissions",
        f"/api/ui/archive/assets/{digest}",
        "/api/ui/catalog/assets",
    ):
        response = client.get(path, headers=auth_headers("restore-p2"))
        assert response.status_code == 403
        assert response.json() == {
            "detail": {"error": "forbidden", "detail": "operator has no sutradhara role"}
        }


def test_intakes_cap_limit_with_total_and_truncated(api_engine: Engine) -> None:
    base = dt.datetime(2026, 7, 4, 8, 0, tzinfo=dt.UTC)
    with session_scope(api_engine) as session:
        for index in range(MAX_LIMIT + 5):
            _add_intake(
                session,
                f"bulk-{index:03d}",
                artifactclass="s-masters",
                created_at=base + dt.timedelta(seconds=index),
            )
    client = TestClient(make_api_app(api_engine))

    response = client.get("/api/ui/intakes?limit=999", headers=auth_headers("viewer"))

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == MAX_LIMIT + 5
    assert body["truncated"] is True
    assert len(body["intakes"]) == MAX_LIMIT
    assert body["intakes"][0]["intake_id"] == f"bulk-{MAX_LIMIT + 4:03d}"
    assert body["intakes"][-1]["intake_id"] == "bulk-005"


def _digest(label: str) -> bytes:
    return hashlib.sha256(label.encode("utf-8")).digest()


def _add_asset(
    session: Any,
    digest: bytes,
    *,
    size: int,
    media_kind: MediaKind | None = None,
) -> LogicalAsset:
    asset = LogicalAsset(content_sha256=digest, size_bytes=size, media_kind=media_kind)
    session.add(asset)
    session.flush([asset])
    return asset


def _add_intake(
    session: Any,
    intake_id: str,
    *,
    artifactclass: str,
    created_at: dt.datetime,
    status: IntakeStatus = IntakeStatus.REGISTERED,
) -> Intake:
    intake = Intake(
        intake_id=intake_id,
        operator="ada",
        source_kind=IntakeSourceKind.CARD,
        source_ref="card-1",
        artifactclass=artifactclass,
        label=f"Label {intake_id}",
        status=status,
        retention_state=RetentionState.HELD,
        created_at=created_at,
        updated_at=created_at,
        registered_at=created_at if status == IntakeStatus.REGISTERED else None,
    )
    session.add(intake)
    session.flush([intake])
    return intake


def _add_item(
    session: Any,
    *,
    intake_id: str,
    digest: bytes,
    artifactclass: str,
    virtual_path: str,
    as_received_path: str,
    created_at: dt.datetime,
) -> IngestItem:
    item = IngestItem(
        intake_id=intake_id,
        logical_asset_hash=digest,
        as_received_path=as_received_path,
        virtual_path=virtual_path,
        size_bytes=session.get(LogicalAsset, digest).size_bytes,
        artifactclass=artifactclass,
        item_metadata={"source_path": as_received_path},
        created_at=created_at,
    )
    session.add(item)
    session.flush([item])
    return item


def _add_backend_pool(
    session: Any,
    backend_name: str,
    kind: BackendKind,
    pool_id: str,
) -> tuple[Backend, Pool]:
    backend = Backend(
        name=backend_name,
        kind=kind,
        tier=BackendTier.SELF_DESCRIBING,
    )
    session.add(backend)
    session.flush([backend])
    pool = Pool(
        id=pool_id,
        backend_id=backend.id,
        representation="REM_OBJECT_V1",
        location="test",
        tier="archive",
    )
    session.add(pool)
    session.flush([pool])
    return backend, pool


def _add_bundle(
    session: Any,
    bundle_id: str,
    *,
    artifactclass: str,
    status: str,
    total_bytes: int,
    member_count: int,
    opened_at: dt.datetime,
    sealed_at: dt.datetime | None = None,
) -> Bundle:
    bundle = Bundle(
        id=bundle_id,
        **bundle_kwargs(seed=artifactclass),
        status=status,
        total_bytes=total_bytes,
        member_count=member_count,
        opened_at=opened_at,
        sealed_at=sealed_at,
    )
    session.add(bundle)
    session.flush([bundle])
    # The class moved to member grain; remember it for _add_bundle_member.
    bundle._test_artifactclass = artifactclass
    return bundle


def _add_bundle_member(
    session: Any,
    bundle: Bundle,
    digest: bytes,
    *,
    size: int,
    member_path: str = "clip.mov",
    added_at: dt.datetime | None = None,
) -> BundleMember:
    member = BundleMember(
        bundle_id=bundle.id,
        logical_asset_hash=digest,
        artifactclass=getattr(bundle, "_test_artifactclass", "s-masters"),
        member_path=member_path,
        source_path="/private/source/clip.mov",
        size_bytes=size,
        file_sha256=digest,
        source_metadata={"source_path": "/private/source/clip.mov"},
        added_at=added_at or bundle.opened_at,
    )
    session.add(member)
    session.flush([member])
    return member


def _make_archive_evidence(
    session: Any,
    bundle: Bundle,
    *,
    artifactclass: str = "s-masters",
    min_copies: int = 1,
    verified_copies: int = 1,
) -> None:
    """Give a sealed bundle what the archive predicate now requires.

    Sealed is no longer sufficient on its own (design-bundle-groups §4): the
    member's class declares ``min_copies`` and the copies must be *verified* —
    healthy, live, and measured to their own integrity hash. Tests that mean
    "this material is archived" say so explicitly here.
    """
    policy = session.get(ArtifactClassPolicyRecord, artifactclass)
    if policy is None:
        policy = ArtifactClassPolicyRecord(
            artifactclass=artifactclass,
            ruleset=f"{artifactclass}.rules",
            expect="messy",
            target_bytes=1_000_000,
            max_age_seconds=3600,
            restore_preference=[],
            min_impl_families=1,
        )
        session.add(policy)
    # Set the floor explicitly: the shared fixture seeds this class with the
    # default min_copies=3, and a test that quietly wrote one copy against a
    # three-copy floor would assert "archived" and get "none" with no clue why.
    policy.min_copies = min_copies
    session.flush()
    for index in range(verified_copies):
        backend, pool = _add_backend_pool(
            session,
            f"evidence-{bundle.id}-{index}",
            BackendKind.REM_TAPE,
            f"evidence-pool-{bundle.id}-{index}",
        )
        copy = _add_bundle_copy(
            session,
            bundle,
            backend,
            pool,
            locator={"object_id": f"{bundle.id}-{index}"},
        )
        copy.last_measured_digest = copy.integrity_hash
        copy.last_measured_at = bundle.sealed_at or bundle.opened_at
        copy.last_checked_at = copy.last_measured_at
    session.flush()


def _add_bundle_copy(
    session: Any,
    bundle: Bundle,
    backend: Backend,
    pool: Pool,
    *,
    locator: dict[str, Any],
    health: CopyHealth = CopyHealth.OK,
    last_checked_at: dt.datetime | None = None,
) -> Copy:
    copy = Copy(
        bundle_id=bundle.id,
        backend_id=backend.id,
        pool_id=pool.id,
        native_locator=locator,
        native_locator_key=locator_key(locator),
        storage_metadata={},
        integrity_hash=_digest(f"copy-{bundle.id}-{pool.id}"),
        health=health,
        source=CopySource.INGEST,
        last_checked_at=last_checked_at,
    )
    session.add(copy)
    session.flush([copy])
    return copy


def _add_archived_submission_member(
    session: Any,
    *,
    item: IngestItem,
    submission_id: str,
    artifactclass: str,
    created_at: dt.datetime,
) -> Submission:
    arrangement = Arrangement(
        label=f"Arrangement {submission_id}",
        intake_id=item.intake_id,
        artifactclass=artifactclass,
        status=ArrangementStatus.SUBMITTED,
        created_at=created_at,
        updated_at=created_at,
        submitted_at=created_at,
    )
    session.add(arrangement)
    session.flush([arrangement])
    submission = Submission(
        id=submission_id,
        arrangement_id=arrangement.id,
        artifactclass=artifactclass,
        source_map_path=f"/var/lib/replica/submissions/{submission_id}/source-map.tsv",
        manifest_digest="b" * 64,
        member_count=1,
        status=SubmissionStatus.ARCHIVED,
        submitted_by="ada",
        submitted_at=created_at,
        archived_at=created_at,
    )
    session.add(submission)
    session.flush([submission])
    session.add(
        SubmissionMember(
            submission_id=submission_id,
            ingest_item_id=item.id,
            archive_path=item.virtual_path,
            source_path=str(item.item_metadata["source_path"]),
            sha256=item.logical_asset_hash,
            size_bytes=item.size_bytes,
            ord=0,
        )
    )
    arrangement.submission_id = submission_id
    session.flush()
    return submission


def _add_submission_fixture(
    session: Any,
    *,
    intake_id: str,
    submission_id: str,
    artifactclass: str,
    status: SubmissionStatus,
    created_at: dt.datetime,
) -> Submission:
    _add_intake(session, intake_id, artifactclass=artifactclass, created_at=created_at)
    arrangement = Arrangement(
        label="submission arrangement",
        intake_id=intake_id,
        artifactclass=artifactclass,
        status=ArrangementStatus.SUBMITTED,
        created_at=created_at,
        updated_at=created_at,
        submitted_at=created_at,
    )
    session.add(arrangement)
    session.flush([arrangement])
    submission = Submission(
        id=submission_id,
        arrangement_id=arrangement.id,
        artifactclass=artifactclass,
        source_map_path="/var/lib/replica/submissions/sub-1/source-map.tsv",
        manifest_digest="a" * 64,
        member_count=1,
        status=status,
        submitted_by="ada",
        submitted_at=created_at,
        archived_at=None if status == SubmissionStatus.PENDING_ARCHIVE else created_at,
    )
    session.add(submission)
    session.flush([submission])
    return submission


# C1 (F5, H2, H3): the archive read model's wipe permission and keep statement.
# Each case: (source kind, retention state, skipped count, persisted obligation,
# expected (source_release_safe, source_keep_until_handover)).
_C1_READ_MODEL_CASES: dict[
    str, tuple[IntakeSourceKind, RetentionState, int | None, bool, tuple[bool, bool]]
] = {
    "obligated-card-count-1": (
        IntakeSourceKind.CARD,
        RetentionState.HELD,
        1,
        True,
        (False, True),
    ),
    "obligated-card-count-null": (
        IntakeSourceKind.CARD,
        RetentionState.HELD,
        None,
        True,
        (False, True),
    ),
    "obligated-drive-handed-over": (
        IntakeSourceKind.DRIVE,
        RetentionState.HANDED_OVER,
        1,
        True,
        (True, False),
    ),
    "obligated-card-unresolved": (
        IntakeSourceKind.CARD,
        RetentionState.HANDOVER_UNRESOLVED,
        1,
        True,
        (False, True),
    ),
    "plain-card": (IntakeSourceKind.CARD, RetentionState.HELD, 0, False, (True, False)),
    "plain-drive": (IntakeSourceKind.DRIVE, RetentionState.HELD, 0, False, (False, False)),
}


@pytest.mark.parametrize(
    ("route", "case"),
    [
        pytest.param(route, case, id=f"{route}-{case}")
        for route in ("list", "detail")
        for case in _C1_READ_MODEL_CASES
    ],
)
def test_c1_read_model_release_and_keep(api_engine: Engine, route: str, case: str) -> None:
    """An obligated intake may be wiped only once durably handed over."""

    source_kind, retention_state, skipped_count, obligated, expected = _C1_READ_MODEL_CASES[case]
    artifactclass = "pre-archive-backup" if obligated else "s-masters"
    seed_artifactclass(api_engine, "pre-archive-backup")
    registered_at = dt.datetime(2026, 11, 24, 6, 0, tzinfo=dt.UTC)
    with session_scope(api_engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "pre-archive-backup")
        assert policy is not None
        policy.handover_team_root = "/srv/seg-team"
        policy.handover_name_rule = "label-or-id"
        session.add(
            Intake(
                intake_id="c1-read",
                operator="ada",
                source_kind=source_kind,
                source_ref="source-1",
                artifactclass=artifactclass,
                label="Source 1",
                status=IntakeStatus.REGISTERED,
                retention_state=retention_state,
                skipped_count=skipped_count,
                handover_team_root="/srv/seg-team" if obligated else None,
                created_at=registered_at,
                updated_at=registered_at,
                registered_at=registered_at,
            )
        )
    client = TestClient(make_api_app(api_engine))

    if route == "list":
        response = client.get("/api/ui/intakes?limit=10", headers=auth_headers("viewer"))
        assert response.status_code == 200
        rows = [row for row in response.json()["intakes"] if row["intake_id"] == "c1-read"]
        assert len(rows) == 1
        row = rows[0]
    else:
        response = client.get("/api/ui/intakes/c1-read", headers=auth_headers("viewer"))
        assert response.status_code == 200
        row = response.json()

    assert row["source_release_safe"] is expected[0]
    assert "source_keep_until_handover" in row
    assert row["source_keep_until_handover"] is expected[1]


# RBV-W: the archive read model never calls the source safe to wipe for a delivery
# received through the agent that named a sub-path of its source (a non-empty
# ``grpc_intake.source_ref``). "whole" has a ``grpc_intake`` row with NULL there and
# "no-row" has none (a receive that did not come through the agent): both keep the
# case's own C1 answers.
_RBVW_FOLDER = "DCIM/100APPLE"


@pytest.mark.parametrize(
    ("route", "case", "variant"),
    [
        pytest.param(route, case, variant, id=f"{route}-{case}-{variant}")
        for route in ("list", "detail")
        for case in _C1_READ_MODEL_CASES
        for variant in ("folder", "whole", "no-row")
    ],
)
def test_rbvw_read_model_folder_receive_is_never_wipe_safe(
    api_engine: Engine,
    tmp_path: Path,
    route: str,
    case: str,
    variant: str,
) -> None:
    """An agent receive of one folder is partial: never wipe-safe, always kept."""

    source_kind, retention_state, skipped_count, obligated, expected = _C1_READ_MODEL_CASES[case]
    artifactclass = "pre-archive-backup" if obligated else "s-masters"
    seed_artifactclass(api_engine, "pre-archive-backup")
    registered_at = dt.datetime(2026, 11, 24, 6, 0, tzinfo=dt.UTC)
    with session_scope(api_engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "pre-archive-backup")
        assert policy is not None
        policy.handover_team_root = "/srv/seg-team"
        policy.handover_name_rule = "label-or-id"
        if variant != "no-row":
            grpc_store.insert_intake(
                session,
                intake_id="rbvw-read",
                operator="ada",
                device_id="mac-1",
                idempotency_key="key-rbvw-read",
                source_plan_digest="a" * 64,
                artifactclass=artifactclass,
                source_kind=source_kind.value,
                source_ref=_RBVW_FOLDER if variant == "folder" else None,
                label="Source 1",
                landing_root=str(tmp_path),
            )
        session.add(
            Intake(
                intake_id="rbvw-read",
                operator="ada",
                source_kind=source_kind,
                source_ref="source-1",
                artifactclass=artifactclass,
                label="Source 1",
                status=IntakeStatus.REGISTERED,
                retention_state=retention_state,
                skipped_count=skipped_count,
                handover_team_root="/srv/seg-team" if obligated else None,
                created_at=registered_at,
                updated_at=registered_at,
                registered_at=registered_at,
            )
        )
    client = TestClient(make_api_app(api_engine))

    if route == "list":
        response = client.get("/api/ui/intakes?limit=10", headers=auth_headers("viewer"))
        assert response.status_code == 200
        rows = [row for row in response.json()["intakes"] if row["intake_id"] == "rbvw-read"]
        assert len(rows) == 1
        row = rows[0]
    else:
        response = client.get("/api/ui/intakes/rbvw-read", headers=auth_headers("viewer"))
        assert response.status_code == 200
        row = response.json()

    if variant == "folder":
        assert row["source_partial"] is True
        assert row["source_release_safe"] is False
        assert row["source_keep_until_handover"] is True
    else:
        assert row["source_partial"] is False
        assert row["source_release_safe"] is expected[0]
        assert "source_keep_until_handover" in row
        assert row["source_keep_until_handover"] is expected[1]


# RBV-2: "the source's copy is checked" (``source_copy_checked``) on the archive detail,
# and on no list row. The base delivery meets every condition: an agent receive of the
# whole source, registered and held, nothing skipped, three files committed and three
# read back, and a clean verified marker. Each case departs from it in the one thing its
# name says. The detail reads the markers only when the database conditions hold, and
# never while its database session is open.
_RBV2_READ_INTAKE = "rbv2-read"


@dataclass(frozen=True)
class _Rbv2ReadDelivery:
    """What one RBV-2 read-model case seeds: the two rows and the marker files."""

    grpc_row: bool = True
    source_ref: str | None = None
    status: IntakeStatus = IntakeStatus.REGISTERED
    retention_state: RetentionState = RetentionState.HELD
    skipped_count: int | None = 0
    # (committed_file_count, readback_file_count); None leaves both columns NULL.
    counts: tuple[int, int] | None = (3, 3)
    markers: tuple[tuple[str, str], ...] = (("intake.verified.json", "{}"),)


_RBV2_READ_BASE = _Rbv2ReadDelivery()
# Each case: (the delivery, the fact, how many times the detail reads the markers).
_RBV2_DETAIL_CASES: dict[str, tuple[_Rbv2ReadDelivery, bool, int]] = {
    "checked": (_RBV2_READ_BASE, True, 1),
    "folder": (replace(_RBV2_READ_BASE, source_ref=_RBVW_FOLDER), False, 0),
    "no-grpc-row": (replace(_RBV2_READ_BASE, grpc_row=False), False, 0),
    "quarantined": (replace(_RBV2_READ_BASE, status=IntakeStatus.QUARANTINED), False, 0),
    "handed-over": (
        replace(_RBV2_READ_BASE, retention_state=RetentionState.HANDED_OVER),
        False,
        0,
    ),
    "unresolved": (
        replace(_RBV2_READ_BASE, retention_state=RetentionState.HANDOVER_UNRESOLVED),
        False,
        0,
    ),
    "skipped-1": (replace(_RBV2_READ_BASE, skipped_count=1), False, 0),
    "skipped-null": (replace(_RBV2_READ_BASE, skipped_count=None), False, 0),
    "counts-null": (replace(_RBV2_READ_BASE, counts=None), False, 0),
    "counts-short": (replace(_RBV2_READ_BASE, counts=(3, 2)), False, 0),
    "counts-zero": (replace(_RBV2_READ_BASE, counts=(0, 0)), False, 0),
    "no-marker": (replace(_RBV2_READ_BASE, markers=()), False, 1),
    "discrepancy": (
        replace(
            _RBV2_READ_BASE,
            markers=(("intake.verified.json", "{}"), ("intake.discrepancy.json", "{}")),
        ),
        False,
        1,
    ),
    "marker-unparseable": (
        replace(_RBV2_READ_BASE, markers=(("intake.verified.json", "{"),)),
        False,
        1,
    ),
    "marker-errors": (
        replace(
            _RBV2_READ_BASE,
            markers=(("intake.verified.json", '{"details": {"errors": ["x"]}}'),),
        ),
        False,
        1,
    ),
}


def _rbv2_seed_read_delivery(
    api_engine: Engine,
    tmp_path: Path,
    delivery: _Rbv2ReadDelivery,
) -> None:
    """Seed one catalogue row, its committed agent receive and its marker files."""

    seed_artifactclass(api_engine, "pre-archive-backup")
    registered_at = dt.datetime(2026, 11, 24, 6, 0, tzinfo=dt.UTC)
    with session_scope(api_engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "pre-archive-backup")
        assert policy is not None
        policy.handover_team_root = "/srv/seg-team"
        policy.handover_name_rule = "label-or-id"
        if delivery.grpc_row:
            grpc_store.insert_intake(
                session,
                intake_id=_RBV2_READ_INTAKE,
                operator="ada",
                device_id="mac-1",
                idempotency_key="key-rbv2-read",
                source_plan_digest="a" * 64,
                artifactclass="pre-archive-backup",
                source_kind="card",
                source_ref=delivery.source_ref,
                label="Source 1",
                landing_root=str(tmp_path),
            )
            assert grpc_store.compare_and_set_state(
                session, _RBV2_READ_INTAKE, expect="streaming", update="committing"
            )
            grpc_store.set_committed_digest(session, _RBV2_READ_INTAKE, "b" * 64)
            if delivery.counts is not None:
                committed_file_count, readback_file_count = delivery.counts
                grpc_store.set_readback_counts(
                    session,
                    _RBV2_READ_INTAKE,
                    committed_file_count=committed_file_count,
                    readback_file_count=readback_file_count,
                )
        session.add(
            Intake(
                intake_id=_RBV2_READ_INTAKE,
                operator="ada",
                source_kind=IntakeSourceKind.CARD,
                source_ref="source-1",
                artifactclass="pre-archive-backup",
                label="Source 1",
                status=delivery.status,
                retention_state=delivery.retention_state,
                skipped_count=delivery.skipped_count,
                handover_team_root="/srv/seg-team",
                created_at=registered_at,
                updated_at=registered_at,
                registered_at=registered_at,
            )
        )
    intake_dir = tmp_path / _RBV2_READ_INTAKE
    intake_dir.mkdir()
    for name, text in delivery.markers:
        (intake_dir / name).write_text(text, encoding="utf-8")


def _rbv2_record_marker_reads(
    monkeypatch: pytest.MonkeyPatch,
    api_engine: Engine,
) -> tuple[list[Path], list[int]]:
    """Wrap ``marker_status``; record each read's folder and the connections then out."""

    pool = api_engine.pool
    assert isinstance(pool, QueuePool)
    folders: list[Path] = []
    checked_out: list[int] = []
    read_markers = grpc_status.marker_status

    def recording_marker_status(intake_dir: Path) -> tuple[str | None, list[str]]:
        folders.append(intake_dir)
        checked_out.append(pool.checkedout())
        return read_markers(intake_dir)

    monkeypatch.setattr(grpc_status, "marker_status", recording_marker_status)
    return folders, checked_out


@pytest.mark.parametrize("case", list(_RBV2_DETAIL_CASES))
def test_rbv2_detail_source_copy_checked_and_marker_reads(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    """The detail reports the fact, reading the markers only when the database allows."""

    delivery, checked, marker_reads = _RBV2_DETAIL_CASES[case]
    _rbv2_seed_read_delivery(api_engine, tmp_path, delivery)
    folders, checked_out = _rbv2_record_marker_reads(monkeypatch, api_engine)
    client = TestClient(make_api_app(api_engine))

    response = client.get(f"/api/ui/intakes/{_RBV2_READ_INTAKE}", headers=auth_headers("viewer"))

    assert response.status_code == 200
    assert response.json()["source_copy_checked"] is checked
    assert folders == [tmp_path / _RBV2_READ_INTAKE] * marker_reads
    # No database connection is out while the share is read.
    assert checked_out == [0] * len(folders)


def test_rbv2_detail_share_error_is_not_checked(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A share that cannot be read answers the detail with the fact false, not an error."""

    _rbv2_seed_read_delivery(api_engine, tmp_path, _RBV2_READ_BASE)
    attempted: list[Path] = []

    def failing_marker_status(intake_dir: Path) -> tuple[str | None, list[str]]:
        attempted.append(intake_dir)
        raise OSError(errno.EIO, "Input/output error", str(intake_dir))

    monkeypatch.setattr(grpc_status, "marker_status", failing_marker_status)
    client = TestClient(make_api_app(api_engine))

    response = client.get(f"/api/ui/intakes/{_RBV2_READ_INTAKE}", headers=auth_headers("viewer"))

    assert response.status_code == 200
    assert response.json()["source_copy_checked"] is False
    # The answer came from the failed read, not from a read that was never made.
    assert attempted == [tmp_path / _RBV2_READ_INTAKE]


def test_rbv2_list_row_has_no_fact_and_reads_no_markers(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A list row carries no such key, and no list request reads the share."""

    _rbv2_seed_read_delivery(api_engine, tmp_path, _RBV2_READ_BASE)
    folders, _ = _rbv2_record_marker_reads(monkeypatch, api_engine)
    client = TestClient(make_api_app(api_engine))

    response = client.get("/api/ui/intakes?limit=10", headers=auth_headers("viewer"))

    assert response.status_code == 200
    rows = [row for row in response.json()["intakes"] if row["intake_id"] == _RBV2_READ_INTAKE]
    assert len(rows) == 1
    assert set(rows[0]) == INTAKE_KEYS
    assert folders == []


@pytest.mark.parametrize("origin", ["landed_read", "legacy_unknown"])
@pytest.mark.parametrize("state", [RetentionState.HELD, RetentionState.HANDED_OVER])
@pytest.mark.parametrize("route", ["list", "detail"])
def test_adopt_readmodel_origin_and_release(api_engine, tmp_path, origin, state, route):
    """Share provenance is visible without bypassing the hand-over release gate."""
    seed_artifactclass(api_engine, "adopt-original")
    with session_scope(api_engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "adopt-original")
        policy.handover_team_root = str(tmp_path / "team")
        policy.handover_name_rule = "label-or-id"
        row = _add_intake(
            session,
            "adopt-read",
            artifactclass="adopt-original",
            created_at=dt.datetime(2026, 11, 29, tzinfo=dt.UTC),
        )
        row.source_kind = "share"
        row.fixity_origin = origin
        row.retention_state = state
        row.handover_team_root = policy.handover_team_root
        row.skipped_count = 0
    with TestClient(make_api_app(api_engine)) as client:
        response = client.get(
            "/api/ui/intakes" + ("/adopt-read" if route == "detail" else ""),
            headers=auth_headers("viewer"),
        )
    assert response.status_code == 200
    payload = response.json() if route == "detail" else response.json()["intakes"][0]
    assert set(payload) == (INTAKE_DETAIL_KEYS if route == "detail" else INTAKE_KEYS)
    assert payload["intake_id"] == "adopt-read"
    assert payload["source_kind"] == "share"
    assert payload["fixity_origin"] == origin
    assert payload["source_release_safe"] is (state == RetentionState.HANDED_OVER)
