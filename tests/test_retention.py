"""Retention gate tests for temporary-byte deletion safety."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

import sutradhara.cli.retention as retention_cli
import sutradhara.retention as retention_module
from sutradhara.arrangement import ArrangementError, create_from_intake
from sutradhara.backend.port import ByteRange, VerifyObserver, VerifyResult, WitnessResult
from sutradhara.catalog.facts import record_derivation
from sutradhara.catalog.models import (
    Arrangement,
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    AssetLocator,
    Backend,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
    Pool,
    RetentionEvent,
    Submission,
    SubmissionMember,
)
from sutradhara.catalog.session import create_all, locator_key, make_engine, session_scope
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
from sutradhara.cli.retention import _resolve_media_id
from sutradhara.intake import prepare_intake
from sutradhara.jobs.models import ReconciliationCondition
from sutradhara.jobs.reconcilers.conditions import (
    CONDITION_BLOCKED,
    CONDITION_OPEN,
    CONDITION_SATISFIED,
    OBSERVED_MISSING,
    OBSERVED_PRESENT,
    reopen_condition,
)
from sutradhara.jobs.reconcilers.derivation import DOMAIN as DERIVATION_DOMAIN
from sutradhara.jobs.reconcilers.derivation import make_target_key
from sutradhara.replication import select_restore_source
from sutradhara.retention import (
    abandon_retention,
    confirm_offsite,
    releasable,
    retention_status,
    run_retention,
    sweep_staging,
)
from sutradhara.sealing.port import Representation
from tests.bundle_group_helpers import bundle_kwargs


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture(autouse=True)
def retention_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUTRADHARA_RETENTION_LANDING_ROOTS", str(tmp_path))
    monkeypatch.setenv(
        "SUTRADHARA_RETENTION_TOMBSTONE_ROOT",
        str(tmp_path / ".retention-tombstones"),
    )
    monkeypatch.setattr(
        "sutradhara.backend.remanence.RemanenceBackend.witness_copy",
        lambda _self, _locator, *, expected_hash: WitnessResult(True),
    )


def _copy_by_id(session: Session, copy_id: int) -> Copy:
    copy = session.get(Copy, copy_id)
    assert copy is not None
    return copy


class _DeleteBackend:
    def __init__(self) -> None:
        self.name = "test-delete"
        self.objects: set[str] = set()
        self.deleted: list[dict[str, Any]] = []

    def add(self, key: str) -> dict[str, str]:
        self.objects.add(key)
        return {"key": key}

    def enumerate(self) -> Iterator[Any]:
        return iter(())

    def read_range(self, locator: dict[str, Any], byte_range: ByteRange) -> bytes:
        raise NotImplementedError

    def verify(
        self, locator: dict[str, Any], *, observe: VerifyObserver | None = None
    ) -> VerifyResult:
        raise NotImplementedError

    def witness_copy(
        self,
        locator: dict[str, Any],
        *,
        expected_hash: bytes,
    ) -> WitnessResult:
        return WitnessResult(True)

    def delete_object(self, locator: dict[str, Any]) -> bool:
        key = str(locator["key"])
        existed = key in self.objects
        self.objects.discard(key)
        self.deleted.append(dict(locator))
        return existed


def test_gate_truth_table_offsite_and_proxy_only(engine: Engine, tmp_path: Path) -> None:
    with session_scope(engine) as session:
        offsite = _add_pool(
            session,
            artifactclass="s-masters",
            pool_id="offsite-pool",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        item = _add_intake_with_item(session, tmp_path, "intake-a", artifactclass="s-masters")
        copy = _add_asset_copy(
            session,
            item,
            backend_id=offsite.backend_id,
            pool_id=offsite.id,
            tape_uuid="tape-a",
            verified=False,
        )

        assert not releasable(session, "intake-a")

        copy.last_checked_at = _now()
        assert not releasable(session, "intake-a")

        confirm_offsite(session, media_id="tape:tape-a", confirmed_by="ops")
        assert not releasable(session, "intake-a")
        copy.last_measured_digest = copy.integrity_hash
        copy.last_measured_at = _now()
        assert releasable(session, "intake-a")

        proxy_pool = _add_pool(
            session,
            artifactclass="s-proxy",
            pool_id="proxy-pool",
            offsite_gate=False,
            kind=BackendKind.MEMORY,
        )
        proxy_item = _add_intake_with_item(
            session,
            tmp_path,
            "intake-proxy",
            artifactclass="s-proxy",
            relpath="proxy.mp4",
            data=b"proxy payload",
        )
        _add_asset_copy(
            session,
            proxy_item,
            backend_id=proxy_pool.backend_id,
            pool_id=proxy_pool.id,
            native_locator={"object": "proxy-copy"},
            verified=True,
        )
        assert releasable(session, "intake-proxy")


def test_open_bundle_holds_the_source_and_a_sealed_verified_one_releases_it(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """The erasure wiring itself, through the real gate.

    Every other test of the derived predicate calls ``archive_predicate``
    directly, so nothing pinned the one line that actually decides whether
    sources may be deleted: ``retention._arrangement_holds`` reading the
    predicate instead of the stored ``Submission.status`` flag. A regression
    there — reinstating the stored flag, or dropping the call — is invisible to
    every predicate test and releases sources whose material is still sitting
    in an open bundle.
    """
    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="release-pool")
        item = _add_intake_with_item(session, tmp_path, "intake-release", artifactclass="s-masters")
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            verified=True,
        )
        # The member's own class declares the durability floor the predicate
        # measures against; a class with no applied policy is never evidence.
        session.add(
            ArtifactClassPolicyRecord(
                artifactclass="s-masters",
                ruleset="s-masters.rules",
                expect="messy",
                target_bytes=1024,
                max_age_seconds=3600,
                restore_preference=[],
                min_copies=1,
                min_impl_families=1,
            )
        )
        arrangement = Arrangement(
            label="release",
            intake_id="intake-release",
            artifactclass="s-masters",
            status=ArrangementStatus.SUBMITTED,
            submitted_at=_now(),
        )
        session.add(arrangement)
        session.flush()
        submission = Submission(
            id="submit-release",
            arrangement_id=arrangement.id,
            artifactclass="s-masters",
            source_map_path=str(tmp_path / "release.tsv"),
            manifest_digest="d" * 64,
            member_count=1,
            # Deliberately the strongest stored claim available: the gate must
            # ignore it and ask the predicate.
            status=SubmissionStatus.ARCHIVED,
            submitted_by="tester",
            submitted_at=_now(),
            archived_at=_now(),
        )
        session.add(submission)
        session.flush()
        arrangement.submission_id = submission.id
        session.flush()
        session.add(
            SubmissionMember(
                submission_id=submission.id,
                ingest_item_id=item.id,
                archive_path="clip.mov",
                source_path=str(item.item_metadata["source_path"]),
                sha256=item.logical_asset_hash,
                size_bytes=item.size_bytes,
                ord=0,
            )
        )
        session.flush()

        # The material is accumulated but the bundle is still OPEN.
        bundle = Bundle(
            id="bundle-release",
            **bundle_kwargs(seed="bundle-release"),
            status="open",
            total_bytes=item.size_bytes,
            member_count=1,
            target_bytes=1024,
            max_age_seconds=3600,
            opened_at=_now(),
        )
        session.add(bundle)
        session.flush()
        session.add(
            BundleMember(
                bundle_id=bundle.id,
                logical_asset_hash=item.logical_asset_hash,
                artifactclass="s-masters",
                member_path="clip.mov",
                size_bytes=item.size_bytes,
                file_sha256=item.logical_asset_hash,
                added_at=_now(),
            )
        )
        session.flush()

        status = retention_status(session, "intake-release")
        assert not status.releasable
        assert f"arrangement:{arrangement.id}:submitted-not-archived" in status.holds

        # Sealed, but with no verified copy of its own: still not evidence.
        bundle.status = "sealed"
        bundle.sealed_at = _now()
        session.flush()
        assert not releasable(session, "intake-release")

        bundle_locator = {"object": "bundle-release-copy"}
        session.add(
            Copy(
                bundle_id=bundle.id,
                backend_id=pool.backend_id,
                pool_id=pool.id,
                native_locator=bundle_locator,
                native_locator_key=locator_key(bundle_locator),
                storage_metadata={"representation": Representation.RAW_BYTES.value},
                integrity_hash=item.logical_asset_hash,
                last_measured_digest=item.logical_asset_hash,
                last_measured_at=_now(),
                last_checked_at=_now(),
                health=CopyHealth.OK,
                source=CopySource.INGEST,
            )
        )
        session.flush()
        assert releasable(session, "intake-release")


def test_cli_tape_label_resolves_unique_d2_canonical_identity(
    engine: Engine,
    tmp_path: Path,
) -> None:
    """A d2 barcode resolves to its stable volume UUID, never tape:<barcode>."""

    volume_uuid = "00000000-0000-4000-8000-00000000000f"
    with session_scope(engine) as session:
        pool = _add_pool(
            session,
            artifactclass="s-masters",
            pool_id="d2-pool",
            kind=BackendKind.D2_TAPE,
        )
        item = _add_intake_with_item(session, tmp_path, "d2-label", artifactclass="s-masters")
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            native_locator={"barcode": "D2T001L7", "volume_uuid": volume_uuid},
            verified=True,
        )

        assert (
            _resolve_media_id(
                session,
                tape="D2T001L7",
                media_id=None,
            )
            == f"d2tape:{volume_uuid}"
        )


def test_bundle_asset_locator_copy_counts_for_durability(
    engine: Engine,
    tmp_path: Path,
) -> None:
    with session_scope(engine) as session:
        pool = _add_pool(
            session,
            artifactclass="s-masters",
            pool_id="offsite-pool",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        item = _add_intake_with_item(session, tmp_path, "intake-b", artifactclass="s-masters")
        bundle = Bundle(id="submission-sub-a", **bundle_kwargs(seed="s-masters"), status="sealed")
        session.add(bundle)
        session.flush()
        locator = {"tape_uuid": "tape-b", "object_id": "bundle-copy"}
        copy = Copy(
            bundle_id=bundle.id,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            native_locator=locator,
            native_locator_key=locator_key(locator),
            storage_metadata={"representation": Representation.REM_OBJECT_V1.value},
            integrity_hash=item.logical_asset_hash,
            health=CopyHealth.OK,
            last_checked_at=_now(),
            last_measured_digest=item.logical_asset_hash,
            last_measured_at=_now(),
            source=CopySource.INGEST,
        )
        session.add(copy)
        session.flush()
        session.add(
            BundleMember(
                bundle_id=bundle.id,
                logical_asset_hash=item.logical_asset_hash,
                artifactclass="s-masters",
                member_path=item.as_received_path,
                size_bytes=item.size_bytes,
                file_sha256=item.logical_asset_hash,
            )
        )
        session.add(
            AssetLocator(
                logical_asset_hash=item.logical_asset_hash,
                pool_id=pool.id,
                copy_id=copy.id,
                bundle_id=bundle.id,
                native_locator={"first_chunk_lba": 1, "size_bytes": item.size_bytes},
                member_path=item.as_received_path,
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
        confirm_offsite(session, media_id="tape:tape-b", confirmed_by="ops")

        assert releasable(session, "intake-b")


def test_bundle_locator_pool_mismatch_does_not_satisfy_retention_pool(
    engine: Engine,
    tmp_path: Path,
) -> None:
    with session_scope(engine) as session:
        offsite = _add_pool(
            session,
            artifactclass="s-masters",
            pool_id="offsite-pool",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        wrong_pool = _add_pool(
            session,
            artifactclass="other-class",
            pool_id="wrong-pool",
            kind=BackendKind.REM_TAPE,
        )
        item = _add_intake_with_item(
            session, tmp_path, "intake-mismatch", artifactclass="s-masters"
        )
        bundle = Bundle(
            id="submission-mismatch", **bundle_kwargs(seed="s-masters"), status="sealed"
        )
        session.add(bundle)
        session.flush()
        locator = {"tape_uuid": "tape-mismatch", "object_id": "bundle-copy"}
        copy = Copy(
            bundle_id=bundle.id,
            backend_id=offsite.backend_id,
            pool_id=offsite.id,
            native_locator=locator,
            native_locator_key=locator_key(locator),
            storage_metadata={"representation": Representation.REM_OBJECT_V1.value},
            integrity_hash=item.logical_asset_hash,
            health=CopyHealth.OK,
            last_checked_at=_now(),
            last_measured_digest=item.logical_asset_hash,
            last_measured_at=_now(),
            source=CopySource.INGEST,
        )
        session.add(copy)
        session.flush()
        session.add(
            AssetLocator(
                logical_asset_hash=item.logical_asset_hash,
                pool_id=wrong_pool.id,
                copy_id=copy.id,
                bundle_id=bundle.id,
                native_locator={"first_chunk_lba": 1, "size_bytes": item.size_bytes},
                member_path=item.as_received_path,
                representation=Representation.REM_OBJECT_V1.value,
            )
        )
        confirm_offsite(session, media_id="tape:tape-mismatch", confirmed_by="ops")

        status = retention_module.retention_status(session, "intake-mismatch")

    assert not status.releasable
    [asset] = status.assets
    [pool_status] = asset.pools
    assert pool_status.pool_id == "offsite-pool"
    assert pool_status.satisfied is False
    assert pool_status.copy_id is None
    assert pool_status.reason == "no-verified-copy"


def test_landing_holds_arrangement_and_prepared_profile_fail_closed(
    engine: Engine,
    tmp_path: Path,
) -> None:
    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="pool-a")
        item = _add_intake_with_item(session, tmp_path, "intake-c", artifactclass="s-masters")
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            verified=True,
        )

        session.add(
            Arrangement(
                label="draft",
                intake_id="intake-c",
                artifactclass="s-masters",
                status=ArrangementStatus.DRAFT,
            )
        )
        session.flush()
        assert not releasable(session, "intake-c")

        arrangement = session.scalars(select(Arrangement)).one()
        arrangement.status = ArrangementStatus.SUBMITTED
        arrangement.submission_id = None
        assert not releasable(session, "intake-c")

        arrangement.status = ArrangementStatus.ABANDONED
        intake = session.get(Intake, "intake-c")
        assert intake is not None
        intake.requested_profile = "hd-review"
        assert not releasable(session, "intake-c")

        transcode_key = make_target_key(item.id, "transcode")
        pfr_key = make_target_key(item.id, "pfr-index")
        _add_condition(session, transcode_key, CONDITION_OPEN)
        _add_condition(session, pfr_key, CONDITION_SATISFIED)
        assert not releasable(session, "intake-c")

        session.scalars(
            select(ReconciliationCondition).where(
                ReconciliationCondition.target_key == transcode_key
            )
        ).one().condition = CONDITION_SATISFIED
        blocked = session.scalars(
            select(ReconciliationCondition).where(ReconciliationCondition.target_key == pfr_key)
        ).one()
        blocked.condition = CONDITION_BLOCKED
        status = retention_status(session, "intake-c")
        assert not status.releasable
        assert f"derivation:{pfr_key}:blocked" in status.holds
        held = run_retention(session, "intake-c", actor="ops")
        assert not held.released
        assert held.reason == f"derivation:{pfr_key}:blocked"

        reopen_condition(session, blocked, actor="ops", note="tool fixed")
        assert not releasable(session, "intake-c")
        blocked.condition = CONDITION_SATISFIED
        assert releasable(session, "intake-c")


def test_abandon_terminates_blocked_retention_without_releasing_or_purging(
    engine: Engine,
    tmp_path: Path,
) -> None:
    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="abandon-pool")
        item = _add_intake_with_item(
            session,
            tmp_path,
            "intake-abandon",
            artifactclass="s-masters",
        )
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            verified=True,
        )
        intake = session.get(Intake, "intake-abandon")
        assert intake is not None
        intake.requested_profile = "hd-review"
        target_key = make_target_key(item.id, "transcode")
        _add_condition(session, target_key, CONDITION_BLOCKED)
        _add_condition(session, make_target_key(item.id, "pfr-index"), CONDITION_SATISFIED)
        assert intake.manifest_path is not None
        staging_root = Path(intake.manifest_path).parent

        held = run_retention(session, intake, actor="ops")
        assert not held.released
        assert held.reason == f"derivation:{target_key}:blocked"
        assert abandon_retention(session, intake, actor="ops", reason="permanent tool block")
        assert intake.retention_state == RetentionState.ABANDONED

        release_after_abandon = run_retention(session, intake, actor="ops")
        purge_after_abandon = sweep_staging(session, intake, actor="ops")
        assert not release_after_abandon.released
        assert release_after_abandon.reason == "state=abandoned"
        assert not purge_after_abandon.purged
        assert purge_after_abandon.reason == "abandoned"
        assert intake.released_at is None
        assert intake.staging_deleted_at is None
        assert (
            session.scalar(
                select(func.count())
                .select_from(RetentionEvent)
                .where(RetentionEvent.action == "released")
            )
            == 0
        )
        assert staging_root.exists()
        assert item.item_metadata["source_path"]
        assert Path(item.item_metadata["source_path"]).exists()


def test_per_pool_existential_and_tombstone_are_global(
    engine: Engine,
    tmp_path: Path,
) -> None:
    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="pool-a")
        item = _add_intake_with_item(session, tmp_path, "intake-d", artifactclass="s-masters")
        stale = _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            native_locator={"object": "stale"},
            verified=False,
        )
        stale.deleted_at = _now()
        good = _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            native_locator={"object": "good"},
            verified=True,
        )

        assert releasable(session, "intake-d")
        assert select_restore_source(session, item.logical_asset_hash) == good

        good.deleted_at = _now()
        assert not releasable(session, "intake-d")
        assert select_restore_source(session, item.logical_asset_hash) is None


def test_run_retention_deletes_cloud_after_gate_and_is_idempotent(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_cloud = _DeleteBackend()

    def _backend_from_row(_row: Backend) -> _DeleteBackend:
        return fake_cloud

    monkeypatch.setattr("sutradhara.retention.factory.backend_from_row", _backend_from_row)

    with session_scope(engine) as session:
        pool = _add_pool(
            session,
            artifactclass="s-masters",
            pool_id="offsite-pool",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        item = _add_intake_with_item(session, tmp_path, "intake-e", artifactclass="s-masters")
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            tape_uuid="tape-e",
            verified=True,
        )
        cloud_copy = _add_cloud_copy(session, "intake-e", fake_cloud.add("cloud-e"))

        no_op = run_retention(session, "intake-e", actor="ops")
        assert not no_op.released
        assert fake_cloud.deleted == []
        assert _copy_by_id(session, cloud_copy.id).deleted_at is None

        confirm_offsite(session, media_id="tape:tape-e", confirmed_by="ops")
        released = run_retention(session, "intake-e", actor="ops")
        assert released.released
        assert released.deleted_copy_ids == (cloud_copy.id,)
        assert fake_cloud.deleted == [{"key": "cloud-e"}]
        assert fake_cloud.objects == set()
        assert _copy_by_id(session, cloud_copy.id).deleted_at is not None
        intake = session.get(Intake, "intake-e")
        assert intake is not None
        assert intake.retention_state == RetentionState.RELEASED
        assert intake.released_at is not None
        assert Path(str(intake.manifest_path)).parent.exists()
        assert session.scalar(select(func.count()).select_from(RetentionEvent)) == 4

        again = run_retention(session, "intake-e", actor="ops")
        assert not again.released
        assert len(fake_cloud.deleted) == 1


def test_retention_fails_closed_for_non_registered_and_empty_intakes(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_cloud = _DeleteBackend()
    monkeypatch.setattr("sutradhara.retention.factory.backend_from_row", lambda _row: fake_cloud)

    with session_scope(engine) as session:
        quarantined = _add_empty_intake(
            session,
            tmp_path,
            "intake-quarantined",
            status=IntakeStatus.QUARANTINED,
        )
        cloud_copy = _add_cloud_copy(
            session, quarantined.intake_id, fake_cloud.add("cloud-quarantined")
        )

        quarantined_status = retention_module.retention_status(session, quarantined)
        assert not quarantined_status.releasable
        assert "intake-status:quarantined" in quarantined_status.holds
        assert "intake-empty" in quarantined_status.holds

        quarantined_result = run_retention(session, quarantined, actor="ops")
        assert not quarantined_result.released
        assert fake_cloud.deleted == []
        assert _copy_by_id(session, cloud_copy.id).deleted_at is None

        empty_registered = _add_empty_intake(
            session,
            tmp_path,
            "intake-empty-registered",
            status=IntakeStatus.REGISTERED,
        )
        empty_status = retention_module.retention_status(session, empty_registered)
        assert not empty_status.releasable
        assert empty_status.holds == ("intake-empty",)
        assert empty_status.assets == ()
        assert not run_retention(session, empty_registered, actor="ops").released


def test_release_freezes_new_work_and_sweep_staging_after_grace(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_cloud = _DeleteBackend()
    monkeypatch.setattr("sutradhara.retention.factory.backend_from_row", lambda _row: fake_cloud)

    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="pool-a")
        item = _add_intake_with_item(session, tmp_path, "intake-f", artifactclass="s-masters")
        item.logical_asset.rejected_at = _now()
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            verified=True,
        )
        _add_cloud_copy(session, "intake-f", fake_cloud.add("cloud-f"))
        released = run_retention(session, "intake-f", actor="ops")
        assert released.released

        with pytest.raises(ArrangementError, match="virtual arrangements"):
            create_from_intake(session, "intake-f", label="late")
        with pytest.raises(ValueError, match="virtual arrangements"):
            prepare_intake(session, "intake-f", profile="hd-review")

        intake = session.get(Intake, "intake-f")
        assert intake is not None
        intake_root = Path(str(intake.manifest_path)).parent
        early = sweep_staging(session, "intake-f", actor="ops", grace_days=30)
        assert not early.purged
        assert intake_root.exists()

        intake.released_at = _now() - dt.timedelta(days=31)
        purged = sweep_staging(session, "intake-f", actor="ops", grace_days=30)
        assert purged.purged
        assert not intake_root.exists()
        assert intake.retention_state == RetentionState.PURGED
        assert intake.staging_deleted_at is not None

        again = sweep_staging(session, "intake-f", actor="ops", grace_days=30)
        assert not again.purged
        assert session.scalar(select(func.count()).select_from(RetentionEvent)) == 7


def test_sweep_rejects_witness_that_turns_negative_after_transaction_b_expiry(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expiry inside B refreshes once outside a transaction and preserves staging."""

    witness_calls: list[str] = []
    witness_transaction_states: list[bool] = []
    active_session: Session | None = None

    def witness(
        _self: object,
        locator: dict[str, Any],
        *,
        expected_hash: bytes,
    ) -> WitnessResult:
        del expected_hash
        witness_calls.append(str(locator["object_id"]))
        witness_transaction_states.append(
            active_session.in_transaction() if active_session is not None else False
        )
        return WitnessResult(len(witness_calls) < 3, "newly rejected")

    monkeypatch.setattr(
        "sutradhara.backend.remanence.RemanenceBackend.witness_copy",
        witness,
    )
    with session_scope(engine) as session:
        active_session = session
        pool = _add_pool(
            session,
            artifactclass="s-masters",
            pool_id="witness-pool",
            kind=BackendKind.REM_TAPE,
        )
        item = _add_intake_with_item(
            session,
            tmp_path,
            "witness-refresh",
            artifactclass="s-masters",
        )
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            native_locator={"object_id": "a" * 32, "tape_uuid": "b" * 32},
            verified=True,
        )
        assert run_retention(session, "witness-refresh", actor="ops").released
        intake = session.get(Intake, "witness-refresh")
        assert intake is not None
        intake.released_at = _now() - dt.timedelta(days=31)
        staging_root = Path(str(intake.manifest_path)).parent

    witness_calls.clear()
    witness_transaction_states.clear()
    monkeypatch.setattr(retention_module, "WITNESS_MAX_AGE", dt.timedelta(0))
    with session_scope(engine) as session:
        active_session = session
        result = sweep_staging(session, "witness-refresh", actor="ops")
        event = session.scalars(
            select(RetentionEvent)
            .where(
                RetentionEvent.intake_id == "witness-refresh",
                RetentionEvent.action == "staging_purge_held",
            )
            .order_by(RetentionEvent.event_id.desc())
        ).first()
        event_reasons = () if event is None else tuple(event.detail["reasons"])

    assert not result.purged
    assert "rem-unconfirmed" in result.reason
    assert staging_root.exists()
    assert witness_calls == ["a" * 32, "a" * 32, "a" * 32]
    assert witness_transaction_states[-1] is False
    assert event is not None
    assert any("rem-unconfirmed" in reason for reason in event_reasons)


def test_sole_pool_removal_is_policy_hold_and_remains_visible_in_held_cli(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing expansion is a hold while the release fingerprint catches removal."""

    with session_scope(engine) as session:
        intake_root = _seed_released_intake_for_purge(
            session,
            tmp_path,
            "sole-pool-removed",
        )
        membership = session.scalars(
            select(ArtifactClassPool).where(ArtifactClassPool.artifactclass == "s-masters")
        ).one()
        membership.active = False

    with session_scope(engine) as session:
        status = retention_module.retention_status(session, "sole-pool-removed")
        assert any("policy-missing" in hold for hold in status.holds)
        assert status.purge_status.status == "blocked:policy-changed"
        result = sweep_staging(session, "sole-pool-removed", actor="ops")
        assert result.purged is False
        assert "policy-missing" in result.reason
    assert intake_root.exists()

    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    cli_result = CliRunner().invoke(
        retention_cli.retention_status_cmd,
        ["--held", "--intake", "sole-pool-removed"],
    )
    assert cli_result.exit_code == 0
    assert "sole-pool-removed" in cli_result.output
    assert "hold: purge:policy-changed" in cli_result.output


def test_fingerprint_only_purge_block_is_visible_in_held_cli(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--held includes a policy-fingerprint refusal even with no gate holds."""

    with session_scope(engine) as session:
        intake_root = _seed_released_intake_for_purge(
            session,
            tmp_path,
            "fingerprint-only-hold",
        )
        pool = session.get(Pool, "fingerprint-only-hold-pool")
        assert pool is not None
        backend = session.get(Backend, pool.backend_id)
        assert backend is not None
        backend.name = "backend-fingerprint-only-hold-reidentified"

    with session_scope(engine) as session:
        status = retention_module.retention_status(session, "fingerprint-only-hold")
        assert status.holds == ()
        assert status.purge_status.status == "blocked:policy-changed"
        result = sweep_staging(session, "fingerprint-only-hold", actor="ops")
        assert not result.purged
        assert result.reason == "policy-changed"
    assert intake_root.exists()

    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    cli_result = CliRunner().invoke(
        retention_cli.retention_status_cmd,
        ["--held", "--intake", "fingerprint-only-hold"],
    )
    assert cli_result.exit_code == 0
    assert "fingerprint-only-hold" in cli_result.output
    assert "hold: purge:policy-changed" in cli_result.output


def test_release_batch_act_race_sets_all_held_exit_two_and_groups_condition(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A pre-pass winner that becomes held during act is still an all-held run."""

    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="race-pool")
        item = _add_intake_with_item(
            session,
            tmp_path,
            "act-race",
            artifactclass="s-masters",
        )
        copy = _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            verified=True,
        )
        original_run = retention_module.run_retention

        def race_run(
            race_session: Session,
            intake: Intake | str,
            *,
            actor: str,
            _witness_answers: retention_module.WitnessAnswers | None = None,
        ) -> retention_module.RetentionRunResult:
            raced_copy = race_session.get(Copy, copy.id)
            assert raced_copy is not None
            raced_copy.health = CopyHealth.SUSPECT
            race_session.flush()
            return original_run(
                race_session,
                intake,
                actor=actor,
                _witness_answers=_witness_answers,
            )

        monkeypatch.setattr(retention_module, "run_retention", race_run)
        batch = retention_module.run_retention_batch(session, actor="ops")

    assert batch.candidate_count == 1
    assert batch.results[0].released is False
    assert batch.all_held is True
    assert batch.exit_code == 2
    assert batch.candidates[0].release_condition == "verified:race-pool"
    retention_cli._emit_batch(batch, as_json=False)
    output = capsys.readouterr().out
    assert "releasing-condition verified:race-pool:" in output
    assert "candidate act-race:" in output


def test_release_batch_groups_by_latest_enabling_evidence_and_collates(
    engine: Engine,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Candidates partition by actual evidence, including a shared condition."""

    old = _now() - dt.timedelta(days=2)
    with session_scope(engine) as session:
        shared_pool = _add_pool(
            session,
            artifactclass="s-masters",
            pool_id="shared-condition-pool",
        )
        for intake_id in ("condition-shared-a", "condition-shared-b"):
            item = _add_intake_with_item(
                session,
                tmp_path,
                intake_id,
                artifactclass="s-masters",
                data=intake_id.encode("utf-8"),
            )
            copy = _add_asset_copy(
                session,
                item,
                backend_id=shared_pool.backend_id,
                pool_id=shared_pool.id,
                verified=True,
            )
            if intake_id.endswith("-a"):
                copy.health_changed_at = old

        offsite_pool = _add_pool(
            session,
            artifactclass="s-offsite",
            pool_id="offsite-condition-pool",
            offsite_gate=True,
            kind=BackendKind.REM_TAPE,
        )
        offsite_item = _add_intake_with_item(
            session,
            tmp_path,
            "condition-offsite",
            artifactclass="s-offsite",
        )
        offsite_copy = _add_asset_copy(
            session,
            offsite_item,
            backend_id=offsite_pool.backend_id,
            pool_id=offsite_pool.id,
            tape_uuid="condition-tape",
            verified=True,
        )
        offsite_copy.last_measured_at = old
        confirm_offsite(
            session,
            media_id="tape:condition-tape",
            confirmed_by="ops",
            confirmed_at=_now(),
        )

        batch = retention_module.run_retention_batch(session, actor="ops", dry_run=True)

    assert batch.candidate_count == 3
    grouped = {
        condition: [
            candidate.intake_id
            for candidate in batch.candidates
            if candidate.release_condition == condition
        ]
        for condition in {candidate.release_condition for candidate in batch.candidates}
    }
    assert grouped == {
        "verified:shared-condition-pool": ["condition-shared-a", "condition-shared-b"],
        "offsite-confirmed:tape:condition-tape": ["condition-offsite"],
    }
    recent = {candidate.intake_id: candidate.recent_flip for candidate in batch.candidates}
    assert recent == {
        "condition-offsite": True,
        "condition-shared-a": False,
        "condition-shared-b": True,
    }

    retention_cli._emit_batch(batch, as_json=False)
    output = capsys.readouterr().out
    assert output.count("releasing-condition verified:shared-condition-pool:") == 1
    assert "releasing-condition offsite-confirmed:tape:condition-tape:" in output
    assert "candidate condition-shared-a:" in output
    assert "candidate condition-shared-b: recent-health-flip" in output


def test_non_rem_witness_capability_fails_closed_and_changes_fingerprint(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Witness behavior follows adapter capability, not BackendKind.REM_TAPE."""

    class _FutureWitnessBackend(_DeleteBackend):
        def witness_copy(
            self,
            locator: dict[str, Any],
            *,
            expected_hash: bytes,
        ) -> WitnessResult:
            del locator, expected_hash
            return WitnessResult(False, "future witness unavailable")

    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="future-witness")
        item = _add_intake_with_item(
            session,
            tmp_path,
            "future-witness",
            artifactclass="s-masters",
        )
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            verified=True,
        )
        monkeypatch.setattr(
            retention_module.factory,
            "backend_declares_retention_witness",
            lambda _row: True,
        )
        monkeypatch.setattr(
            retention_module.factory,
            "backend_from_row",
            lambda _row: _FutureWitnessBackend(),
        )

        status = retention_module.retention_status(session, "future-witness")
        assert any("rem-unconfirmed" in hold for hold in status.holds)
        intake = session.get(Intake, status.intake_id)
        assert intake is not None
        items = tuple(retention_module._intake_items(session, intake))
        capable_fingerprint = retention_module._policy_fingerprint(session, items)
        monkeypatch.setattr(
            retention_module.factory,
            "backend_declares_retention_witness",
            lambda _row: False,
        )
        incapable_fingerprint = retention_module._policy_fingerprint(session, items)

    assert capable_fingerprint != incapable_fingerprint


def test_release_attempt_survives_crash_and_outcomes_deduplicate(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A crash after external deletion leaves one durable attempt for retry."""

    fake_cloud = _DeleteBackend()
    monkeypatch.setattr(retention_module.factory, "backend_from_row", lambda _row: fake_cloud)
    original_delete = retention_module._delete_copy_object

    with session_scope(engine) as session:
        pool = _add_pool(session, artifactclass="s-masters", pool_id="attempt-pool")
        item = _add_intake_with_item(
            session,
            tmp_path,
            "attempt-crash",
            artifactclass="s-masters",
        )
        _add_asset_copy(
            session,
            item,
            backend_id=pool.backend_id,
            pool_id=pool.id,
            verified=True,
        )
        _add_cloud_copy(session, "attempt-crash", fake_cloud.add("attempt-cloud"))

        def crash_after_delete(copy: Copy) -> str:
            original_delete(copy)
            raise RuntimeError("simulated crash after external delete")

        monkeypatch.setattr(retention_module, "_delete_copy_object", crash_after_delete)
        with pytest.raises(RuntimeError, match="simulated crash"):
            run_retention(session, "attempt-crash", actor="ops")

    with session_scope(engine) as session:
        intake = session.get(Intake, "attempt-crash")
        assert intake is not None
        assert intake.retention_state == RetentionState.HELD
        actions = list(
            session.scalars(
                select(RetentionEvent.action)
                .where(RetentionEvent.intake_id == "attempt-crash")
                .order_by(RetentionEvent.event_id)
            )
        )
        assert actions == ["release_attempted"]

    monkeypatch.setattr(retention_module, "_delete_copy_object", original_delete)
    with session_scope(engine) as session:
        result = run_retention(session, "attempt-crash", actor="ops")
        assert result.released
        events = list(
            session.scalars(
                select(RetentionEvent)
                .where(RetentionEvent.intake_id == "attempt-crash")
                .order_by(RetentionEvent.event_id)
            )
        )
        assert [event.action for event in events] == [
            "release_attempted",
            "cloud_blob_deleted",
            "released",
        ]
        assert {event.operation_id for event in events} == {"release:attempt-crash"}
        cloud_event = next(event for event in events if event.action == "cloud_blob_deleted")
        assert cloud_event.detail["outcome"] == "already-absent"


def test_tombstone_commit_survives_crash_before_garbage_collection(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """TOMBSTONED commits while bytes remain, and retry alone records deletion."""

    original_resume = retention_module._resume_tombstone_gc
    with session_scope(engine) as session:
        intake_root = _seed_released_intake_for_purge(
            session,
            tmp_path,
            "tombstone-gc-crash",
        )

        def crash_before_gc(
            crash_session: Session,
            row: Intake,
            *,
            actor: str,
        ) -> Any:
            del actor
            assert row.retention_state == RetentionState.TOMBSTONED
            assert row.staging_tombstone_path is not None
            assert Path(row.staging_tombstone_path).exists()
            actions = list(
                crash_session.scalars(
                    select(RetentionEvent.action).where(RetentionEvent.intake_id == row.intake_id)
                )
            )
            assert "staging_tombstoned" in actions
            assert "staging_deleted" not in actions
            raise RuntimeError("simulated crash before tombstone GC")

        monkeypatch.setattr(retention_module, "_resume_tombstone_gc", crash_before_gc)
        with pytest.raises(RuntimeError, match="before tombstone GC"):
            sweep_staging(session, "tombstone-gc-crash", actor="ops")
        assert not intake_root.exists()

    with session_scope(engine) as session:
        intake = session.get(Intake, "tombstone-gc-crash")
        assert intake is not None
        assert intake.retention_state == RetentionState.TOMBSTONED
        assert intake.staging_tombstone_path is not None
        assert Path(intake.staging_tombstone_path).exists()

    monkeypatch.setattr(retention_module, "_resume_tombstone_gc", original_resume)
    with session_scope(engine) as session:
        result = sweep_staging(session, "tombstone-gc-crash", actor="ops")
        assert result.purged
        intake = session.get(Intake, "tombstone-gc-crash")
        assert intake is not None
        assert intake.retention_state == RetentionState.PURGED
        assert intake.staging_tombstone_path is not None
        assert not Path(intake.staging_tombstone_path).exists()
        actions = list(
            session.scalars(
                select(RetentionEvent.action)
                .where(RetentionEvent.intake_id == intake.intake_id)
                .order_by(RetentionEvent.event_id)
            )
        )
        assert actions.count("purge_attempted") == 1
        assert actions.count("staging_tombstoned") == 1
        assert actions.count("staging_deleted") == 1


def test_rename_marker_recovers_when_crash_precedes_tombstoned_commit(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rename with a rolled-back state transition is recognized on retry."""

    original_atomic = retention_module._atomic_tombstone
    intake_root = tmp_path / "rename-marker-crash"

    def crash_during_sweep() -> None:
        with session_scope(engine) as session:
            _seed_released_intake_for_purge(
                session,
                tmp_path,
                "rename-marker-crash",
            )

            def crash_after_rename(source: Path, destination: Path, intake_id: str) -> None:
                original_atomic(source, destination, intake_id)
                raise RuntimeError("simulated crash after tombstone rename")

            monkeypatch.setattr(retention_module, "_atomic_tombstone", crash_after_rename)
            sweep_staging(session, "rename-marker-crash", actor="ops")

    with pytest.raises(RuntimeError, match="after tombstone rename"):
        crash_during_sweep()

    assert not intake_root.exists()
    with session_scope(engine) as session:
        intake = session.get(Intake, "rename-marker-crash")
        assert intake is not None
        assert intake.retention_state == RetentionState.RELEASED
        assert intake.staging_tombstoned_at is None
        assert intake.staging_tombstone_path is None
        assert list(
            session.scalars(
                select(RetentionEvent.action).where(
                    RetentionEvent.intake_id == intake.intake_id,
                    RetentionEvent.action == "purge_attempted",
                )
            )
        ) == ["purge_attempted"]

    monkeypatch.setattr(retention_module, "_atomic_tombstone", original_atomic)
    with session_scope(engine) as session:
        result = sweep_staging(session, "rename-marker-crash", actor="ops")
        assert result.purged
        intake = session.get(Intake, "rename-marker-crash")
        assert intake is not None
        assert intake.retention_state == RetentionState.PURGED
        actions = list(
            session.scalars(
                select(RetentionEvent.action).where(RetentionEvent.intake_id == intake.intake_id)
            )
        )
        assert actions.count("purge_attempted") == 1
        assert actions.count("staging_tombstoned") == 1
        assert actions.count("staging_deleted") == 1


def _seed_released_intake_for_purge(
    session: Session,
    tmp_path: Path,
    intake_id: str,
) -> Path:
    pool = _add_pool(
        session,
        artifactclass="s-masters",
        pool_id=f"{intake_id}-pool",
    )
    item = _add_intake_with_item(
        session,
        tmp_path,
        intake_id,
        artifactclass="s-masters",
    )
    _add_asset_copy(
        session,
        item,
        backend_id=pool.backend_id,
        pool_id=pool.id,
        verified=True,
    )
    assert run_retention(session, intake_id, actor="ops").released
    intake = session.get(Intake, intake_id)
    assert intake is not None
    intake.released_at = _now() - dt.timedelta(days=31)
    assert intake.manifest_path is not None
    return Path(intake.manifest_path).parent


def _add_pool(
    session: Session,
    *,
    artifactclass: str,
    pool_id: str,
    offsite_gate: bool = False,
    kind: BackendKind = BackendKind.MEMORY,
) -> Pool:
    backend = Backend(
        name=f"backend-{pool_id}",
        kind=kind,
        tier=BackendTier.SELF_DESCRIBING,
        config={"daemon_endpoint": "unix:/fake.sock"} if kind == BackendKind.REM_TAPE else {},
    )
    session.add(backend)
    session.flush()
    pool = Pool(
        id=pool_id,
        backend_id=backend.id,
        representation=Representation.RAW_BYTES.value,
        offsite_gate=offsite_gate,
    )
    session.add(pool)
    session.add(ArtifactClassPool(artifactclass=artifactclass, pool_id=pool_id))
    session.flush()
    return pool


def _add_intake_with_item(
    session: Session,
    tmp_path: Path,
    intake_id: str,
    *,
    artifactclass: str,
    relpath: str = "clip.mov",
    data: bytes = b"payload",
) -> IngestItem:
    intake_root = tmp_path / intake_id
    source = intake_root / "data" / relpath
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(data)
    manifest = intake_root / "manifest-sha256.txt"
    manifest_bytes = b"manifest\n"
    manifest.write_bytes(manifest_bytes)
    (intake_root / "intake.json").write_text(
        json.dumps({"intake_id": intake_id}),
        encoding="utf-8",
    )
    digest = hashlib.sha256(data).digest()
    intake = Intake(
        intake_id=intake_id,
        operator="tester",
        source_kind=IntakeSourceKind.CARD,
        source_ref="card",
        artifactclass=artifactclass,
        manifest_path=str(manifest),
        manifest_digest=hashlib.sha256(manifest_bytes).hexdigest(),
        status=IntakeStatus.REGISTERED,
        registered_at=_now(),
        retention_state=RetentionState.HELD,
    )
    asset = LogicalAsset(content_sha256=digest, size_bytes=len(data))
    session.add_all([intake, asset])
    session.flush()
    item = IngestItem(
        intake_id=intake_id,
        logical_asset_hash=digest,
        as_received_path=relpath,
        virtual_path=relpath,
        size_bytes=len(data),
        artifactclass=artifactclass,
        item_metadata={
            "source_path": str(source),
            "payload_root": str(intake_root / "data"),
        },
    )
    session.add(item)
    session.flush()
    return item


def _add_empty_intake(
    session: Session,
    tmp_path: Path,
    intake_id: str,
    *,
    status: IntakeStatus,
    artifactclass: str = "s-masters",
) -> Intake:
    intake_root = tmp_path / intake_id
    intake_root.mkdir(parents=True, exist_ok=True)
    manifest = intake_root / "manifest-sha256.txt"
    manifest_bytes = b"manifest\n"
    manifest.write_bytes(manifest_bytes)
    (intake_root / "intake.json").write_text(
        json.dumps({"intake_id": intake_id}),
        encoding="utf-8",
    )
    intake = Intake(
        intake_id=intake_id,
        operator="tester",
        source_kind=IntakeSourceKind.CARD,
        source_ref="card",
        artifactclass=artifactclass,
        manifest_path=str(manifest),
        manifest_digest=hashlib.sha256(manifest_bytes).hexdigest(),
        status=status,
        registered_at=_now() if status == IntakeStatus.REGISTERED else None,
        quarantined_at=_now() if status == IntakeStatus.QUARANTINED else None,
        retention_state=RetentionState.HELD,
    )
    session.add(intake)
    session.flush()
    return intake


def _add_asset_copy(
    session: Session,
    item: IngestItem,
    *,
    backend_id: int,
    pool_id: str,
    native_locator: dict[str, Any] | None = None,
    tape_uuid: str | None = None,
    verified: bool,
) -> Copy:
    locator = dict(native_locator or {"object": f"copy-{item.id}-{pool_id}"})
    if tape_uuid is not None:
        locator["tape_uuid"] = tape_uuid
    copy = Copy(
        logical_asset_hash=item.logical_asset_hash,
        backend_id=backend_id,
        pool_id=pool_id,
        native_locator=locator,
        native_locator_key=locator_key(locator),
        storage_metadata={"representation": Representation.RAW_BYTES.value},
        integrity_hash=item.logical_asset_hash,
        health=CopyHealth.OK,
        last_checked_at=_now() if verified else None,
        last_measured_digest=item.logical_asset_hash if verified else None,
        last_measured_at=_now() if verified else None,
        source=CopySource.INGEST,
    )
    session.add(copy)
    session.flush()
    return copy


def _add_cloud_copy(session: Session, intake_id: str, locator: dict[str, str]) -> Copy:
    backend = Backend(
        name="cloud-temp",
        kind=BackendKind.MEMORY,
        tier=BackendTier.CATALOG_AUTHORITATIVE,
        config={},
    )
    session.add(backend)
    session.flush()
    pool = Pool(
        id=f"cloud-temp-{intake_id}",
        backend_id=backend.id,
        representation=Representation.REM_ENCRYPT_V1.value,
        location="cloud-temp",
    )
    bundle = Bundle(
        id=f"cloud-blob:{intake_id}",
        **bundle_kwargs(seed="cloud-temp"),
        status="sealed",
    )
    session.add_all([pool, bundle])
    session.flush()
    copy = Copy(
        bundle_id=bundle.id,
        backend_id=backend.id,
        pool_id=pool.id,
        native_locator=locator,
        native_locator_key=locator_key(locator),
        storage_metadata={"representation": Representation.REM_ENCRYPT_V1.value},
        integrity_hash=b"0" * 32,
        health=CopyHealth.OK,
        last_checked_at=_now(),
        source=CopySource.INGEST,
    )
    session.add(copy)
    session.flush()
    return copy


def _add_condition(session: Session, target_key: str, condition: str) -> None:
    session.add(
        ReconciliationCondition(
            domain=DERIVATION_DOMAIN,
            target_key=target_key,
            observed_state=(
                OBSERVED_PRESENT if condition == CONDITION_SATISFIED else OBSERVED_MISSING
            ),
            condition=condition,
        )
    )
    session.flush()


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _intake_with_witnessed_copy(session: Session, tmp_path: Path) -> int:
    pool = _add_pool(
        session, artifactclass="s-masters", pool_id="witness-pool", kind=BackendKind.REM_TAPE
    )
    item = _add_intake_with_item(session, tmp_path, "relocated", artifactclass="s-masters")
    copy = _add_asset_copy(
        session,
        item,
        backend_id=pool.backend_id,
        pool_id=pool.id,
        native_locator={"object_id": "a" * 32, "tape_uuid": "b" * 32},
        verified=True,
    )
    return copy.id


def _relocate_at_second_lock(monkeypatch: pytest.MonkeyPatch, engine: Engine, copy_id: int) -> None:
    begin = retention_module._begin_immediate
    calls = 0

    def wrapped(session: Session) -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            with Session(engine) as other:
                copy = _copy_by_id(other, copy_id)
                copy.native_locator = {"object_id": "c" * 32, "tape_uuid": "d" * 32}
                other.commit()
        begin(session)

    monkeypatch.setattr(retention_module, "_begin_immediate", wrapped)


def test_sweep_rejects_a_witness_for_the_previous_locator(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with session_scope(engine) as session:
        copy_id = _intake_with_witnessed_copy(session, tmp_path)
        assert run_retention(session, "relocated", actor="ops").released
        intake = session.get(Intake, "relocated")
        assert intake is not None
        intake.released_at = _now() - dt.timedelta(days=31)
        staging_root = Path(str(intake.manifest_path)).parent
    _relocate_at_second_lock(monkeypatch, engine, copy_id)
    with session_scope(engine) as session:
        result = sweep_staging(session, "relocated", actor="ops")
    assert not result.purged, "not purged"
    assert staging_root.exists()
    assert result.reason.endswith(":pool:witness-pool:rem-unconfirmed")


def test_ordinary_release_rejects_a_witness_for_the_previous_locator(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with session_scope(engine) as session:
        copy_id = _intake_with_witnessed_copy(session, tmp_path)
    _relocate_at_second_lock(monkeypatch, engine, copy_id)
    with session_scope(engine) as session:
        result = run_retention(session, "relocated", actor="ops")
    assert not result.released, "not released"
    assert result.reason.endswith(":pool:witness-pool:rem-unconfirmed")


@pytest.mark.parametrize("case", ["clean", "extra", "between", "unreadable", "derivation"])
def test_fr1_staging_sweep_inventory(engine, tmp_path, monkeypatch, request, case):
    """Both purge passes preserve unlisted bytes, while catalogued staging still sweeps."""
    if case == "unreadable" and os.geteuid() == 0:
        pytest.skip("root can list directories with mode zero")
    intake_id = "fr1-inventory"
    with session_scope(engine) as session:
        root = _seed_released_intake_for_purge(session, tmp_path, intake_id)
        item = session.scalars(select(IngestItem)).one()
        payload_root = Path(item.item_metadata["payload_root"])
        extra = payload_root / "imported/stray.bin"
        if case in {"extra", "between", "unreadable"}:
            extra.parent.mkdir()
        if case in {"extra", "unreadable"}:
            extra.write_bytes(b"not in the catalogue")
        if case == "between":
            prepare = retention_module._PurgeMove.prepare

            def prepare_then_add(move, session, row, holds):
                prepare(move, session, row, holds)
                assert holds == []
                extra.write_bytes(b"added between pre-pass and lock")

            monkeypatch.setattr(retention_module._PurgeMove, "prepare", prepare_then_add)
        if case == "unreadable":
            mode = stat.S_IMODE(extra.parent.stat().st_mode)

            def restore_mode():
                # Deliberate red proofs may already have renamed the delivery.
                for folder in [
                    extra.parent,
                    *tmp_path.glob(".retention-tombstones/*/data/imported"),
                ]:
                    if folder.exists():
                        folder.chmod(mode)

            request.addfinalizer(restore_mode)
            extra.parent.chmod(0)
        if case == "derivation":
            derived_path = tmp_path / "job-cache/derived.mov"
            derived_path.parent.mkdir()
            derived_path.write_bytes(b"payload")
            session.add(
                IngestItem(
                    intake_id=intake_id,
                    logical_asset_hash=item.logical_asset_hash,
                    as_received_path="derived.mov",
                    virtual_path="derived.mov",
                    size_bytes=item.size_bytes,
                    artifactclass=item.artifactclass,
                    item_metadata={"source_path": str(derived_path), "generated_by": "test-job"},
                )
            )
            session.flush()
        result = sweep_staging(session, intake_id, actor="ops")
        actions = list(
            session.scalars(
                select(RetentionEvent.action).where(RetentionEvent.intake_id == intake_id)
            )
        )
        row = session.get(Intake, intake_id)
        if case in {"clean", "derivation"}:
            assert result.purged
            assert not root.exists()
            assert row.retention_state == RetentionState.PURGED
            assert actions.count("staging_deleted") == 1
            if case == "derivation":
                assert derived_path.read_bytes() == b"payload"
        else:
            assert not result.purged
            if case == "unreadable":
                assert result.reason == "staging-unlisted:unreadable:imported"
                extra.parent.chmod(mode)
            else:
                assert result.reason == "staging-unlisted:1:imported/stray.bin"
            assert root.is_dir()
            assert extra.is_file()
            assert row.retention_state == RetentionState.RELEASED
            assert row.staging_tombstone_path is None
            assert row.staging_deleted_at is None
            assert "staging_tombstoned" not in actions
            assert "staging_deleted" not in actions
            if case != "between":
                assert "purge_attempted" not in actions
            held = session.scalars(
                select(RetentionEvent).where(RetentionEvent.action == "staging_purge_held")
            ).one()
            assert result.reason in held.detail["reasons"]


@pytest.mark.parametrize("case", ["symlink", "fifo", "source_path", "payload_root", "lstat"])
def test_fr1_staging_sweep_uncertain_inventory(engine, tmp_path, monkeypatch, case):
    """Special entries and incomplete metadata hold even when other gates allow purge."""
    with session_scope(engine) as session:
        root = _seed_released_intake_for_purge(session, tmp_path, "fr1-uncertain")
        item = session.scalars(select(IngestItem)).one()
        payload = Path(item.item_metadata["payload_root"])
        entry = payload / "unexpected"
        if case == "symlink":
            outside = tmp_path / "outside"
            outside.mkdir()
            (outside / "keep.bin").write_bytes(b"outside the payload")
            entry.symlink_to(outside, target_is_directory=True)
            scandir = os.scandir

            def scan(path):
                assert path not in {entry, outside}, "must not follow a payload symlink"
                return scandir(path)

            monkeypatch.setattr(os, "scandir", scan)
        elif case == "fifo":
            os.mkfifo(entry)
        elif case in {"source_path", "payload_root"}:
            item.item_metadata = {
                key: value for key, value in item.item_metadata.items() if key != case
            }
        else:
            original = Path.lstat

            def fail_stat(path, *args, **kwargs):
                if path == payload / "clip.mov":
                    raise OSError("cannot inspect payload entry")
                return original(path, *args, **kwargs)

            monkeypatch.setattr(Path, "lstat", fail_stat)
        result = sweep_staging(session, "fr1-uncertain", actor="ops")
        assert not result.purged
        assert root.is_dir()
        if case in {"symlink", "fifo"}:
            assert result.reason == "staging-unlisted:1:unexpected"
        else:
            assert result.reason == "staging-unlisted:unreadable:clip.mov"
        assert (
            session.scalar(
                select(RetentionEvent.event_id).where(RetentionEvent.action == "purge_attempted")
            )
            is None
        )


@pytest.mark.parametrize("extra", [False, True])
def test_fr1_staging_sweep_distinct_roots_and_index(engine, tmp_path, monkeypatch, extra):
    """Scan every distinct payload root, count sorted extras, and admit named sidecars."""
    with session_scope(engine) as session:
        root = _seed_released_intake_for_purge(session, tmp_path, "fr1-roots")
        item = session.scalars(select(IngestItem)).one()
        first = Path(item.item_metadata["payload_root"])
        second = root / "second-payload"
        second.mkdir()
        (second / "clip.mov").write_bytes(b"payload")
        (second / "empty").mkdir()
        index = first / "package-index.json"
        index.write_text("{}")
        session.add(
            IngestItem(
                intake_id=item.intake_id,
                logical_asset_hash=item.logical_asset_hash,
                as_received_path="second.mov",
                virtual_path="second.mov",
                size_bytes=item.size_bytes,
                artifactclass=item.artifactclass,
                item_metadata={
                    "source_path": str(second / "clip.mov"),
                    "payload_root": str(second),
                    "package_index_path": str(index),
                },
            )
        )
        if extra:
            (first / "z-extra").write_bytes(b"extra")
            (second / "a-extra").write_bytes(b"extra")
        # The pre-existing path preflight may read tags, but no payload file.
        original_open = Path.open

        def no_payload_read(path, *args, **kwargs):
            assert not path.is_relative_to(first)
            assert not path.is_relative_to(second)
            return original_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", no_payload_read)
        result = sweep_staging(session, "fr1-roots", actor="ops")
        if extra:
            assert not result.purged
            assert result.reason == "staging-unlisted:2:a-extra"
            assert (first / "z-extra").exists()
            assert (second / "a-extra").exists()
        else:
            assert result.purged
            assert not root.exists()


@pytest.mark.parametrize("multiple", [False, True])
def test_fr1_d3a_derivation_collision(engine, tmp_path, multiple):
    """The production derivation merge must not hide a received payload root from purge."""
    with session_scope(engine) as session:
        root = _seed_released_intake_for_purge(session, tmp_path, "fr1-collision")
        item = session.scalars(select(IngestItem)).one()
        payload_root = Path(item.item_metadata["payload_root"])
        received = [item]
        if multiple:
            (payload_root / "a-collision.mov").write_bytes(b"payload")
            other = IngestItem(
                intake_id=item.intake_id,
                logical_asset_hash=item.logical_asset_hash,
                as_received_path="a-collision.mov",
                virtual_path="a-collision.mov",
                size_bytes=item.size_bytes,
                artifactclass=item.artifactclass,
                item_metadata={
                    "source_path": str(payload_root / "a-collision.mov"),
                    "payload_root": str(payload_root),
                },
            )
            session.add(other)
            session.flush()
            received.append(other)
        cached = tmp_path / "job-cache/mezz.mov"
        cached.parent.mkdir()
        # Keep the existing covering copy applicable so only the new gate can hold.
        cached.write_bytes(b"payload")
        for source in received:
            merged = record_derivation(
                session,
                source_item=source,
                output_path=cached,
                relpath=source.as_received_path,
                kind="mezzanine",
                artifactclass=source.artifactclass,
                media_kind=MediaKind.VIDEO,
                generated_by="test-job",
            )
            assert merged.id == source.id
            assert merged.item_metadata["payload_root"] == str(payload_root)
            assert merged.item_metadata["source_path"] == str(cached)
            assert merged.item_metadata["generated_by"] == "test-job"
        result = sweep_staging(session, "fr1-collision", actor="ops")
        first = "a-collision.mov" if multiple else "clip.mov"
        assert result.reason == f"staging-unlisted:derivation-collision:{first}"
        assert not result.purged
        assert root.is_dir()
        assert (payload_root / "clip.mov").read_bytes() == b"payload"
        if multiple:
            assert (payload_root / "a-collision.mov").read_bytes() == b"payload"
        assert cached.read_bytes() == b"payload"
        assert session.get(Intake, "fr1-collision").retention_state == RetentionState.RELEASED
        assert (
            session.scalar(
                select(RetentionEvent.event_id).where(RetentionEvent.action == "purge_attempted")
            )
            is None
        )


def test_fr1_du4_standing_hold_screens(engine, tmp_path, monkeypatch):
    """Both public reads and CLI screens report the last sweep's inventory hold."""
    from sutradhara.cli.main import cli

    intake_id = "fr1-screens"
    with session_scope(engine) as session:
        root = _seed_released_intake_for_purge(session, tmp_path, intake_id)
        item = session.scalars(select(IngestItem)).one()
        extra = Path(item.item_metadata["payload_root"]) / "unlisted.mov"
        extra.write_bytes(b"unlisted")
        result = sweep_staging(session, intake_id, actor="ops")
        assert not result.purged
        assert result.reason == "staging-unlisted:1:unlisted.mov"
        assert root.is_dir()
        assert extra.read_bytes() == b"unlisted"
        assessed_at = _now()
        monkeypatch.setattr(retention_module, "_utcnow", lambda: assessed_at)
        gate = retention_status(session, intake_id)
        purge = retention_module.purge_status(session, intake_id)
        assert gate.holds == ()
        assert not gate.releasable
        assert gate.purge_status.assessed_at == purge.assessed_at == assessed_at

    monkeypatch.setattr(retention_cli, "make_engine", lambda: engine)
    monkeypatch.setenv("SUTRADHARA_RETENTION_JOURNAL_DIR", str(tmp_path / "journal"))
    runner = CliRunner()
    status_text = runner.invoke(cli, ["retention", "status", "--intake", intake_id])
    sitrep_text = runner.invoke(cli, ["retention", "sitrep"])
    sitrep_json = runner.invoke(cli, ["retention", "sitrep", "--json"])
    for response in (status_text, sitrep_text, sitrep_json):
        assert response.exit_code == 0, response.output
    blocked = f"blocked:{result.reason}"
    assert {
        "retention_status": gate.purge_status.status,
        "purge_status": purge.status,
        "status_disposition": f"purge={blocked}" in status_text.output,
        "status_hold": f"hold: purge:{result.reason}" in status_text.output,
        "sitrep_hold": f"retention hold: {intake_id}: {blocked}" in sitrep_text.output,
        "standing_holds": json.loads(sitrep_json.output)["standing_holds"],
    } == {
        "retention_status": blocked,
        "purge_status": blocked,
        "status_disposition": True,
        "status_hold": True,
        "sitrep_hold": True,
        "standing_holds": [{"intake_id": intake_id, "reasons": [blocked]}],
    }


def test_fr1_du4_standing_hold_retried(engine, tmp_path):
    """An actual batch retries and purges a delivery after its unlisted file is removed."""
    intake_id = "fr1-retry"
    with session_scope(engine) as session:
        root = _seed_released_intake_for_purge(session, tmp_path, intake_id)
        item = session.scalars(select(IngestItem)).one()
        extra = Path(item.item_metadata["payload_root"]) / "unlisted.mov"
        extra.write_bytes(b"unlisted")
        held = sweep_staging(session, intake_id, actor="ops")
        assert not held.purged
        assert held.reason == "staging-unlisted:1:unlisted.mov"
        assert root.is_dir()
        extra.unlink()
        batch = retention_module.sweep_staging_batch(session, actor="ops")
        assert batch.candidate_count == 1
        assert [candidate.intake_id for candidate in batch.candidates] == [intake_id]
        assert not batch.dry_run
        assert not batch.refused
        assert len(batch.results) == 1
        assert batch.results[0].purged
        assert session.get(Intake, intake_id).retention_state == RetentionState.PURGED
        assert not root.exists()


def test_fr1_du4_older_cycle_hold(engine, tmp_path):
    """A held event from before the current release cannot block its status."""
    intake_id = "fr1-old-cycle"
    with session_scope(engine) as session:
        _seed_released_intake_for_purge(session, tmp_path, intake_id)
        row = session.get(Intake, intake_id)
        retention_module._add_event(
            session,
            intake_id=intake_id,
            subject_type="intake",
            subject_id=intake_id,
            action="staging_purge_held",
            operation_id=f"purge:{intake_id}",
            actor="ops",
            at=row.released_at - dt.timedelta(seconds=1),
            detail={"reasons": ["staging-unlisted:1:old.mov"]},
        )
    with session_scope(engine) as session:
        assert retention_status(session, intake_id).purge_status.status == "eligible"
        assert retention_module.purge_status(session, intake_id).status == "eligible"


@pytest.mark.parametrize(
    "data_state", ["file", "empty-directory", "empty", "missing", "unreadable", "listing-enoent"]
)
def test_fr1_d3b_no_received_root(engine, tmp_path, request, monkeypatch, data_state):
    """Derivation-only metadata cannot authorize deleting an unaccounted-for data tree."""
    if data_state == "unreadable" and os.geteuid() == 0:
        pytest.skip("root can list directories with mode zero")
    with session_scope(engine) as session:
        root = _seed_released_intake_for_purge(session, tmp_path, "fr1-no-root")
        original = session.scalars(select(IngestItem)).one()
        payload_root = Path(original.item_metadata["payload_root"])
        cached = tmp_path / "job-cache/derived.mov"
        cached.parent.mkdir()
        cached.write_bytes(b"payload")
        session.add(
            IngestItem(
                intake_id=original.intake_id,
                logical_asset_hash=original.logical_asset_hash,
                as_received_path="derived.mov",
                virtual_path="derived.mov",
                size_bytes=original.size_bytes,
                artifactclass=original.artifactclass,
                item_metadata={"source_path": str(cached), "generated_by": "test-job"},
            )
        )
        session.delete(original)
        session.flush()
        if data_state in {"empty-directory", "empty", "missing"}:
            (payload_root / "clip.mov").unlink()
        if data_state == "empty-directory":
            (payload_root / "unaccounted-directory").mkdir()
        elif data_state == "missing":
            payload_root.rmdir()
        elif data_state == "unreadable":
            mode = stat.S_IMODE(payload_root.stat().st_mode)

            def restore_mode():
                for folder in [payload_root, *tmp_path.glob(".retention-tombstones/*/data")]:
                    if folder.exists():
                        folder.chmod(mode)

            request.addfinalizer(restore_mode)
            payload_root.chmod(0)
        elif data_state == "listing-enoent":
            assert stat.S_ISDIR(payload_root.lstat().st_mode)
            real_scandir = os.scandir

            def missing_listing(path):
                if path == payload_root:
                    raise FileNotFoundError("data listing vanished after lstat")
                return real_scandir(path)

            monkeypatch.setattr(os, "scandir", missing_listing)
        result = sweep_staging(session, "fr1-no-root", actor="ops")
        if data_state in {"empty", "missing"}:
            assert result.purged
            assert not root.exists()
        else:
            reason = (
                "staging-unlisted:unreadable:data"
                if data_state in {"unreadable", "listing-enoent"}
                else "staging-unlisted:no-received-root"
            )
            assert result.reason == reason
            assert not result.purged
            assert root.is_dir()
            if data_state == "unreadable":
                payload_root.chmod(mode)
            if data_state == "empty-directory":
                assert (payload_root / "unaccounted-directory").is_dir()
            else:
                assert (payload_root / "clip.mov").read_bytes() == b"payload"
            assert session.get(Intake, "fr1-no-root").retention_state == RetentionState.RELEASED
            assert (
                session.scalar(
                    select(RetentionEvent.event_id).where(
                        RetentionEvent.action == "purge_attempted"
                    )
                )
                is None
            )
        assert cached.read_bytes() == b"payload"
