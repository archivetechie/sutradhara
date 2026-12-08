"""Explicit intake lifecycle for landing-root acceptance.

P1.1 splits the old combined landing-root pass into three verbs:
`inspect_intake` validates without writing rows, `register_intake` admits
catalog truth and ensures the cloud-temp stopgap, and `prepare_intake` records a
profile for the derivation reconciler. Callers own transactions.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import os
import re
import uuid
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field, replace
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, cast

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import Session

from sutradhara.artifactclass_policy import get_artifactclass_policy
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
)
from sutradhara.catalog.types import (
    AssetValidity,
    IngestDisposition,
    IntakeFixityOrigin,
    IntakeSourceKind,
    IntakeStatus,
    MediaKind,
    RetentionState,
)
from sutradhara.durability import AssetTarget, placement_status
from sutradhara.grpc import evidence
from sutradhara.grpc.status import source_is_partial
from sutradhara.jobs.engine import submit
from sutradhara.jobs.models import LIVE_JOB_STATUS_VALUES, Job
from sutradhara.jobs.reconcilers.profiles import known_profile_names
from sutradhara.receive_novelty import work_suppression_safe
from sutradhara.replication import ReplicationPolicyMissing
from sutradhara.site_zone import site_zone
from sutradhara_receive import (
    BAG_INFO_NAME,
    DATA_DIR_NAME,
    MANIFEST_NAME,
    FileReceipt,
    ReceiveError,
    canonicalize_manifest_path,
    hash_payload_tree,
    manifest_digest,
    read_bag_info,
    validate_bag,
)
from sutradhara_receive.core import _validate_bag

if TYPE_CHECKING:
    from sutradhara.grpc.store import GrpcIntake

LOG = logging.getLogger(__name__)

VIDEO_EXTENSIONS = {
    ".3gp",
    ".avi",
    ".m2ts",
    ".m4v",
    ".mkv",
    ".mov",
    ".mp4",
    ".mpeg",
    ".mpg",
    ".mts",
    ".mxf",
    ".r3d",
    ".wmv",
}
AUDIO_EXTENSIONS = {".aac", ".aif", ".aiff", ".flac", ".m4a", ".mp3", ".wav"}
IMAGE_EXTENSIONS = {
    ".arw",
    ".cr2",
    ".dng",
    ".heic",
    ".jpeg",
    ".jpg",
    ".nef",
    ".png",
    ".tif",
    ".tiff",
}
DOCUMENT_EXTENSIONS = {".csv", ".doc", ".docx", ".json", ".pdf", ".txt", ".xml"}

PayloadRecord = FileReceipt
VerificationProgressSink = Callable[[int, int], None]


@dataclass(frozen=True)
class IntakeMarker:
    """Terminal marker payload to publish after the caller commits catalog state."""

    path: Path
    payload: dict[str, Any]


class IntakeDiscrepancyError(ValueError):
    """Raised when an already-registered intake no longer matches its catalog truth."""

    def __init__(
        self,
        message: str,
        *,
        marker: IntakeMarker,
        intake_id: str,
        path: Path,
        reason: str,
        details: dict[str, Any],
    ) -> None:
        super().__init__(message)
        self.marker = marker
        self.intake_id = intake_id
        self.path = path
        self.reason = reason
        self.details = details


@dataclass(frozen=True)
class InspectReport:
    """Read-only validation report for a completed intake directory."""

    intake_id: str
    path: Path
    status: str
    item_count: int = 0
    reason: str | None = None
    manifest_path: Path | None = None
    manifest_digest: str | None = None
    artifactclass: str | None = None
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class IntakeRegisterOutcome:
    """Result of explicit catalog acceptance for one intake."""

    intake_id: str
    path: Path
    status: str
    item_count: int = 0
    jobs_submitted: int = 0
    reason: str | None = None
    manifest_path: Path | None = None
    manifest_digest: str | None = None
    artifactclass: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    marker: IntakeMarker | None = None


@dataclass(frozen=True)
class PrepareOutcome:
    """Result of recording and ensuring derivative work for a prepare profile."""

    intake_id: str
    status: str
    profile: str
    jobs_submitted: int = 0
    reason: str | None = None


@dataclass(frozen=True)
class _IntakeContext:
    root: Path
    sentinel: dict[str, Any]
    is_bag: bool
    payload_root: Path
    manifest_path: Path | None
    metadata: dict[str, Any]
    intake_id: str


@dataclass(frozen=True)
class _ValidatedPayload:
    intake_id: str
    metadata: dict[str, Any]
    records: list[PayloadRecord]
    valid: bool
    complete: bool
    manifest_digest: str | None
    details: dict[str, Any]
    skipped_count: int | None = None
    bag_intake_id: str | None = None
    fixity_origin: IntakeFixityOrigin = IntakeFixityOrigin.LANDED_READ
    reason: str | None = None


@dataclass(frozen=True)
class IntakeAttempt:
    """Inspection result and the evidence registration may reuse for this delivery."""

    report: InspectReport
    _context: _IntakeContext
    _validated: _ValidatedPayload


def inspect_landing_root(
    session: Session,
    landing_root: str | Path,
) -> list[InspectReport]:
    """Inspect every completed intake below a landing root without DB writes."""

    return [inspect_intake(session, path) for path in _iter_intake_dirs(landing_root)]


def inspect_intake(
    session: Session,
    intake_dir: str | Path,
    *,
    verification_progress: VerificationProgressSink | None = None,
) -> InspectReport:
    """Validate one intake directory and report readiness without mutating catalog rows."""

    ctx, anchor = _read_registration_context(session, intake_dir)
    validated = _validate_payload(
        ctx, session=session, verification_progress=verification_progress, anchor=anchor
    )
    return _inspect_report(session, ctx, validated)


def inspect_intake_attempt(
    session: Session,
    intake_dir: str | Path,
    *,
    verification_progress: VerificationProgressSink | None = None,
) -> IntakeAttempt:
    """Inspect once and retain the validated records for the watcher's deciding transaction."""

    ctx, anchor = _read_registration_context(session, intake_dir)
    validated = _validate_payload(
        ctx, session=session, verification_progress=verification_progress, anchor=anchor
    )
    folder = ctx.root.name
    label = validated.bag_intake_id
    sentinel = ctx.sentinel.get("intake_id")
    if not folder or sentinel != folder or (ctx.is_bag and label != folder):
        message = (
            f"identity: folder {folder!r}, bag Intake-Id {label!r} and sentinel "
            f"intake_id {sentinel!r} do not agree"
        )
        validated = replace(
            validated,
            intake_id=folder,
            valid=False,
            complete=True,
            records=[],
            details={
                **validated.details,
                "errors": [*validated.details.get("errors", []), message],
            },
        )
    return IntakeAttempt(_inspect_report(session, ctx, validated), ctx, validated)


def _inspect_report(
    session: Session, ctx: _IntakeContext, validated: _ValidatedPayload
) -> InspectReport:
    existing = session.get(Intake, validated.intake_id)
    artifactclass = _optional_str(validated.metadata.get("artifactclass"))
    if existing is not None and existing.status == IntakeStatus.REGISTERED:
        status = "already-registered"
        reason = status
        item_count = len(existing.items)
    elif validated.reason == "anchor-disagrees":
        status = "invalid"
        reason = validated.reason
        item_count = 0
    elif existing is not None and existing.status == IntakeStatus.QUARANTINED:
        status = "quarantined"
        reason = status
        item_count = 0
    elif validated.valid:
        status = "ready"
        reason = None
        item_count = len(validated.records)
    elif not validated.complete:
        status = "incomplete"
        reason = "bag-incomplete"
        item_count = 0
    else:
        status = "invalid"
        reason = "bag-invalid"
        item_count = 0
    return InspectReport(
        intake_id=validated.intake_id,
        path=ctx.root,
        status=status,
        item_count=item_count,
        reason=reason,
        manifest_path=ctx.manifest_path,
        manifest_digest=validated.manifest_digest,
        artifactclass=artifactclass,
        details=validated.details,
    )


def register_landing_root(
    session: Session,
    landing_root: str | Path,
    *,
    artifactclass: str | None = None,
    cache_root: str | Path | None = None,
    cloud_backend_name: str = "cloud-temp",
    cloud_pool_id: str = "cloud-temp",
) -> list[IntakeRegisterOutcome]:
    """Register every completed intake below a landing root."""

    root = Path(landing_root).resolve()
    final_cache_root = Path(cache_root).resolve() if cache_root else root / ".sutradhara-cache"
    return [
        register_intake(
            session,
            path,
            artifactclass=artifactclass,
            cache_root=final_cache_root,
            cloud_backend_name=cloud_backend_name,
            cloud_pool_id=cloud_pool_id,
        )
        for path in _iter_intake_dirs(root)
    ]


def register_intake(
    session: Session,
    intake_dir: str | Path,
    *,
    artifactclass: str | None = None,
    cache_root: str | Path | None = None,
    cloud_backend_name: str = "cloud-temp",
    cloud_pool_id: str = "cloud-temp",
    verification_progress: VerificationProgressSink | None = None,
    attempt: IntakeAttempt | None = None,
) -> IntakeRegisterOutcome:
    """Validate and explicitly admit one intake into the catalog."""

    if any(
        path.name.casefold().startswith(".adopt-")
        for path in (Path(intake_dir), Path(intake_dir).resolve())
    ):
        raise ValueError("adoption staging is not an admissible intake")
    ctx, anchor = _read_registration_context(
        session, intake_dir, context=attempt._context if attempt is not None else None
    )
    if attempt is None:
        validated = _validate_payload(
            ctx, session=session, verification_progress=verification_progress, anchor=anchor
        )
        _check_registration_identity(ctx, validated)
    else:
        validated = _apply_anchor(ctx, replace(attempt._validated, intake_id=ctx.root.name), anchor)
    if anchor is not None:
        requested_class = _optional_str(artifactclass)
        if requested_class is not None and requested_class != anchor.artifactclass:
            raise ValueError(
                f"artifactclass mismatch: anchor has {anchor.artifactclass!r}, "
                f"register was given {requested_class!r}"
            )
        resolved_class = anchor.artifactclass
    else:
        resolved_class = _resolve_artifactclass(ctx, validated.metadata, artifactclass)
    metadata = {**validated.metadata, "artifactclass": resolved_class}
    existing = session.get(Intake, validated.intake_id)
    if existing is not None and existing.label is not None:
        # Fixed once received: registering a delivery again never changes its label.
        metadata["label"] = existing.label
    final_cache_root = (
        Path(cache_root).resolve() if cache_root else ctx.root.parent / ".sutradhara-cache"
    )

    if existing is not None and existing.status == IntakeStatus.REGISTERED:
        outcome = _handle_registered_intake(
            session,
            ctx,
            validated,
            existing,
            resolved_class=resolved_class,
            cache_root=final_cache_root,
            cloud_backend_name=cloud_backend_name,
            cloud_pool_id=cloud_pool_id,
        )
        _copy_grpc_identity(session, existing)
        _transition_receive_intent(session, validated.intake_id, "committed")
        return outcome

    handover_team_root = None
    if validated.reason != "anchor-disagrees":
        policy_record = get_artifactclass_policy(session, resolved_class)
        handover_team_root = policy_record.handover_team_root
    if (
        validated.fixity_origin != IntakeFixityOrigin.LANDED_READ
        and validated.valid
        and handover_team_root is None
        and not source_is_partial(session, validated.intake_id)
    ):
        validated = _validate_payload(
            ctx,
            session=session,
            verification_progress=verification_progress,
            allow_readback=False,
            anchor=anchor,
        )
        _check_registration_identity(ctx, validated)
        metadata = {**validated.metadata, "artifactclass": resolved_class}
        if existing is not None and existing.label is not None:
            metadata["label"] = existing.label

    if not validated.valid:
        reason = validated.reason or ("bag-incomplete" if not validated.complete else "bag-invalid")
        intake = _upsert_intake(
            session,
            intake_id=validated.intake_id,
            metadata=metadata,
            manifest_path=ctx.manifest_path,
            status=IntakeStatus.QUARANTINED,
            fixity_origin=IntakeFixityOrigin.LANDED_READ,
            sentinel=ctx.sentinel,
        )
        intake.manifest_digest = validated.manifest_digest
        session.flush()
        _transition_receive_intent(session, validated.intake_id, "quarantined")
        marker = _quarantine_receipt_marker(
            ctx.root,
            intake,
            validated.details,
            reason=reason,
        )
        return IntakeRegisterOutcome(
            intake_id=validated.intake_id,
            path=ctx.root,
            status=IntakeStatus.QUARANTINED.value,
            reason=reason,
            manifest_path=ctx.manifest_path,
            manifest_digest=validated.manifest_digest,
            artifactclass=resolved_class,
            details=validated.details,
            marker=marker,
        )

    intake = _upsert_intake(
        session,
        intake_id=validated.intake_id,
        metadata=metadata,
        manifest_path=ctx.manifest_path,
        status=IntakeStatus.VERIFYING,
        fixity_origin=validated.fixity_origin,
        sentinel=ctx.sentinel,
    )
    for record in validated.records:
        _register_payload_record(session, intake, ctx.payload_root, record)
    intake.manifest_digest = validated.manifest_digest
    intake.status = IntakeStatus.REGISTERED
    intake.registered_at = _utcnow()
    intake.quarantined_at = None
    intake.updated_at = intake.registered_at
    intake.skipped_count = validated.skipped_count
    intake.handover_team_root = handover_team_root
    session.flush()
    # SQLite drops timezone metadata on round-trip. The atomic Core insert above
    # flushes catalog state earlier than the former ORM-only path, so normalize
    # this field to its persisted representation for idempotent callers.
    if session.get_bind().dialect.name == "sqlite":
        session.refresh(intake, attribute_names=["updated_at"])
    _transition_receive_intent(session, validated.intake_id, "committed")

    submitted = _enqueue_missing_cloud_job(
        session,
        intake,
        payload_root=ctx.payload_root,
        cache_root=final_cache_root,
        cloud_backend_name=cloud_backend_name,
        cloud_pool_id=cloud_pool_id,
    )
    marker = _verified_receipt_marker(
        ctx.root,
        intake,
        item_count=len(validated.records),
        jobs_submitted=submitted,
    )
    return IntakeRegisterOutcome(
        intake_id=validated.intake_id,
        path=ctx.root,
        status=IntakeStatus.REGISTERED.value,
        item_count=len(validated.records),
        jobs_submitted=submitted,
        manifest_path=ctx.manifest_path,
        manifest_digest=validated.manifest_digest,
        artifactclass=resolved_class,
        marker=marker,
    )


def _check_registration_identity(ctx: _IntakeContext, validated: _ValidatedPayload) -> None:
    """Refuse a changed registration identity while preserving folder-bound results."""
    payload_intake_id = str(validated.metadata.get("intake_id") or ctx.intake_id)
    if validated.intake_id != ctx.root.name and validated.intake_id != payload_intake_id:
        raise ValueError(
            f"intake identity changed during registration: folder {ctx.root.name!r}: "
            f"read {validated.intake_id!r} before validation, {payload_intake_id!r} after; "
            "nothing registered"
        )


def prepare_intake(
    session: Session,
    intake_id: str,
    *,
    profile: str,
) -> PrepareOutcome:
    """Record a prepare profile for the derivation reconciler."""

    profile_names = known_profile_names()
    if profile not in profile_names:
        allowed = ", ".join(sorted(profile_names))
        raise ValueError(f"unknown prepare profile {profile!r}; expected one of: {allowed}")
    intake = session.get(Intake, intake_id)
    if intake is None:
        raise ValueError(f"intake {intake_id!r} is not registered; register first")
    if intake.status != IntakeStatus.REGISTERED:
        raise ValueError(f"intake {intake_id!r} is {intake.status}; prepare requires registered")
    if intake.retention_state in {
        RetentionState.RELEASED,
        RetentionState.PURGED,
        RetentionState.HANDED_OVER,
        RetentionState.HANDOVER_UNRESOLVED,
    }:
        raise ValueError(
            f"intake {intake_id!r} is {intake.retention_state}; "
            "use virtual arrangements for post-archive organizing"
        )
    previous = intake.requested_profile
    intake.requested_profile = profile
    intake.updated_at = _utcnow()
    session.flush()
    reason = "already-prepared" if previous == profile else "profile-recorded"
    return PrepareOutcome(
        intake_id=intake.intake_id,
        status=IntakeStatus.REGISTERED.value,
        profile=profile,
        jobs_submitted=0,
        reason=reason,
    )


def accept_landing_root(
    session: Session,
    landing_root: str | Path,
    *,
    artifactclass: str | None = None,
    prepare_profile: str | None = None,
    cache_root: str | Path | None = None,
    cloud_backend_name: str = "cloud-temp",
    cloud_pool_id: str = "cloud-temp",
) -> list[IntakeRegisterOutcome]:
    """Register every completed intake and optionally prepare registered ones."""

    root = Path(landing_root).resolve()
    final_cache_root = Path(cache_root).resolve() if cache_root else root / ".sutradhara-cache"
    outcomes: list[IntakeRegisterOutcome] = []
    for path in _iter_intake_dirs(root):
        outcome = accept_intake(
            session,
            path,
            artifactclass=artifactclass,
            prepare_profile=prepare_profile,
            cache_root=final_cache_root,
            cloud_backend_name=cloud_backend_name,
            cloud_pool_id=cloud_pool_id,
        )
        outcomes.append(outcome)
    return outcomes


def accept_intake(
    session: Session,
    intake_dir: str | Path,
    *,
    artifactclass: str | None = None,
    prepare_profile: str | None = None,
    cache_root: str | Path | None = None,
    cloud_backend_name: str = "cloud-temp",
    cloud_pool_id: str = "cloud-temp",
    verification_progress: VerificationProgressSink | None = None,
    attempt: IntakeAttempt | None = None,
) -> IntakeRegisterOutcome:
    """Register one intake and optionally prepare it in the caller's transaction."""

    outcome = register_intake(
        session,
        intake_dir,
        artifactclass=artifactclass,
        cache_root=cache_root,
        cloud_backend_name=cloud_backend_name,
        cloud_pool_id=cloud_pool_id,
        verification_progress=verification_progress,
        attempt=attempt,
    )
    if prepare_profile is None or outcome.status != IntakeStatus.REGISTERED.value:
        return outcome
    prepared = prepare_intake(
        session,
        outcome.intake_id,
        profile=prepare_profile,
    )
    jobs_submitted = outcome.jobs_submitted + prepared.jobs_submitted
    marker = outcome.marker
    intake = session.get(Intake, outcome.intake_id)
    if intake is not None and outcome.status == IntakeStatus.REGISTERED.value:
        marker = _verified_receipt_marker(
            outcome.path,
            intake,
            item_count=outcome.item_count,
            jobs_submitted=jobs_submitted,
        )
    return replace(outcome, jobs_submitted=jobs_submitted, marker=marker)


def _handle_registered_intake(
    session: Session,
    ctx: _IntakeContext,
    validated: _ValidatedPayload,
    existing: Intake,
    *,
    resolved_class: str,
    cache_root: Path,
    cloud_backend_name: str,
    cloud_pool_id: str,
) -> IntakeRegisterOutcome:
    if not validated.valid:
        reason = "registered-intake-invalid"
        details = {
            "reason": reason,
            "validation": validated.details,
            "expected": {
                "manifest_digest": existing.manifest_digest,
                "artifactclass": existing.artifactclass,
            },
            "actual": {
                "manifest_digest": validated.manifest_digest,
                "artifactclass": resolved_class,
            },
        }
        marker = _discrepancy_receipt_marker(ctx.root, existing, details)
        raise IntakeDiscrepancyError(
            f"registered intake {existing.intake_id!r} no longer validates",
            marker=marker,
            intake_id=existing.intake_id,
            path=ctx.root,
            reason=reason,
            details=details,
        )

    same_fingerprint = (
        existing.manifest_digest == validated.manifest_digest
        and existing.artifactclass == resolved_class
    )
    if not same_fingerprint:
        reason = "fingerprint-mismatch"
        details = {
            "reason": reason,
            "expected": {
                "manifest_digest": existing.manifest_digest,
                "artifactclass": existing.artifactclass,
            },
            "actual": {
                "manifest_digest": validated.manifest_digest,
                "artifactclass": resolved_class,
            },
        }
        marker = _discrepancy_receipt_marker(ctx.root, existing, details)
        raise IntakeDiscrepancyError(
            f"registered intake {existing.intake_id!r} fingerprint changed",
            marker=marker,
            intake_id=existing.intake_id,
            path=ctx.root,
            reason=reason,
            details=details,
        )

    submitted = _enqueue_missing_cloud_job(
        session,
        existing,
        payload_root=ctx.payload_root,
        cache_root=cache_root,
        cloud_backend_name=cloud_backend_name,
        cloud_pool_id=cloud_pool_id,
    )
    marker = _verified_receipt_marker(
        ctx.root,
        existing,
        item_count=len(existing.items),
        jobs_submitted=submitted,
    )
    return IntakeRegisterOutcome(
        intake_id=existing.intake_id,
        path=ctx.root,
        status=IntakeStatus.REGISTERED.value,
        item_count=len(existing.items),
        jobs_submitted=submitted,
        reason="already-registered",
        manifest_path=Path(existing.manifest_path) if existing.manifest_path else ctx.manifest_path,
        manifest_digest=existing.manifest_digest,
        artifactclass=existing.artifactclass,
        marker=marker,
    )


def _enqueue_missing_cloud_job(
    session: Session,
    intake: Intake,
    *,
    payload_root: Path,
    cache_root: Path,
    cloud_backend_name: str,
    cloud_pool_id: str,
) -> int:
    if cloud_backend_name == "none":
        return 0
    if _intake_is_fully_known_durable(session, intake.intake_id):
        return 0
    if _cloud_bundle_has_copy(session, intake.intake_id):
        return 0
    return int(
        _submit_once(
            session,
            "cloud-blob",
            {
                "intake_id": intake.intake_id,
                "intake_root": str(payload_root.parent.resolve()),
                "payload_root": str(payload_root.resolve()),
                "cache_root": str(cache_root.resolve()),
                "backend_name": cloud_backend_name,
                "pool_id": cloud_pool_id,
            },
            dedupe_key=f"cloud-blob:{intake.intake_id}",
            resources=[{"pool": "io", "count": 1}],
        )
    )


def _intake_is_fully_known_durable(session: Session, intake_id: str) -> bool:
    """Return true only when a nonempty intake needs no new cloud object work."""

    items = list(session.scalars(select(IngestItem).where(IngestItem.intake_id == intake_id)))
    return bool(items) and all(work_suppression_safe(session, item) for item in items)


def _submit_once(
    session: Session,
    kind: str,
    params: dict[str, Any],
    *,
    dedupe_key: str,
    resources: list[dict[str, Any]],
) -> bool:
    existing = session.scalars(
        select(Job)
        .where(Job.dedupe_key == dedupe_key, Job.status.in_(LIVE_JOB_STATUS_VALUES))
        .limit(1)
    ).one_or_none()
    if existing is not None:
        return False
    job = submit(
        session,
        kind,
        params,
        required_resources=resources,
        dedupe_key=dedupe_key,
    )
    return job is not existing


def _cloud_bundle_has_copy(session: Session, intake_id: str) -> bool:
    bundle_id = f"cloud-blob:{intake_id}"
    return (
        session.scalars(select(Copy).where(Copy.bundle_id == bundle_id).limit(1)).one_or_none()
        is not None
    )


def _iter_intake_dirs(landing_root: str | Path) -> list[Path]:
    root = Path(landing_root).resolve()
    if not root.exists():
        raise FileNotFoundError(root)
    if root.name.casefold().startswith(".adopt-"):
        return []
    if (root / "intake.json").exists():
        return [root]
    return sorted(
        path
        for path in root.iterdir()
        if not path.name.casefold().startswith(".adopt-")
        and path.is_dir()
        and (path / "intake.json").exists()
    )


def _read_registration_context(
    session: Session,
    intake_dir: str | Path,
    *,
    context: _IntakeContext | None = None,
) -> tuple[_IntakeContext, GrpcIntake | None]:
    """Decide anchoring from the database before interpreting anything on the share.

    Every gRPC row binds registration to the folder id, even when it is not an
    anchor. Only a registered catalogue row exempts a committed digest from D3.
    A retained watcher context keeps the existing one-inspection contract.
    """
    from sutradhara.grpc.store import GrpcIntake

    root = Path(intake_dir).resolve()
    if not root.exists():
        raise FileNotFoundError(root)
    if not root.is_dir():
        raise NotADirectoryError(root)
    row = session.get(GrpcIntake, root.name)
    existing = session.get(Intake, root.name) if row is not None else None
    anchor = (
        row
        if row is not None
        and row.state == "committed"
        and bool(row.manifest_digest)
        and (existing is None or existing.status != IntakeStatus.REGISTERED)
        else None
    )
    if context is not None:
        if context.root != root:
            raise ValueError(f"intake attempt is for {context.root}, not {intake_dir}")
        ctx = context
    elif anchor is not None and not _is_bag_intake(root):
        sentinel_path = root / "intake.json"
        sentinel = _read_json(sentinel_path) if sentinel_path.exists() else {}
        ctx = _IntakeContext(
            root=root,
            sentinel=sentinel,
            is_bag=False,
            payload_root=root / DATA_DIR_NAME,
            manifest_path=None,
            metadata=_intake_metadata_from_mapping(sentinel, root),
            intake_id=root.name,
        )
    else:
        ctx = _read_intake_context(root)
    if row is not None:
        ctx = replace(ctx, intake_id=root.name)
    return ctx, anchor


def _read_intake_context(intake_dir: str | Path) -> _IntakeContext:
    root = Path(intake_dir).resolve()
    sentinel_path = root / "intake.json"
    if not sentinel_path.exists():
        raise FileNotFoundError(sentinel_path)

    sentinel = _read_json(sentinel_path)
    is_bag = _is_bag_intake(root)
    if is_bag:
        payload_root = root / DATA_DIR_NAME
        manifest_path = root / MANIFEST_NAME
        metadata = _intake_metadata_from_bag(root, sentinel)
    else:
        payload_root = root / "payload"
        manifest_path = None
        metadata = _intake_metadata_from_mapping(sentinel, root)
        if not payload_root.is_dir():
            raise FileNotFoundError(payload_root)
    intake_id = str(metadata.get("intake_id") or root.name)
    return _IntakeContext(
        root=root,
        sentinel=sentinel,
        is_bag=is_bag,
        payload_root=payload_root,
        manifest_path=manifest_path,
        metadata=metadata,
        intake_id=intake_id,
    )


def _validate_payload(
    ctx: _IntakeContext,
    *,
    session: Session,
    verification_progress: VerificationProgressSink | None = None,
    allow_readback: bool = True,
    anchor: GrpcIntake | None = None,
) -> _ValidatedPayload:
    """Use receive evidence only on complete agreement; otherwise retain the full read."""
    if ctx.is_bag:
        from sutradhara.grpc.store import GrpcIntake

        origin = IntakeFixityOrigin.LANDED_READ
        try:
            if not allow_readback:
                raise evidence.EvidenceMiss("G12")
            row = session.get(GrpcIntake, ctx.root.name)
            expected_relpaths: set[str] = set()
            payload_hash = evidence.payload_hash(
                session, ctx.root, row, expected_relpaths=expected_relpaths
            )
            validation = _validate_bag(ctx.root, progress=None, payload_hash=payload_hash)
            evidence.after_walk(
                ctx.root, ctx.sentinel, validation, expected_relpaths=expected_relpaths
            )
        except evidence.EvidenceMiss as miss:
            LOG.info("receive_readback miss: intake_id=%s member=%s", ctx.root.name, miss.member)
            validation = validate_bag(ctx.root, progress=verification_progress)
        else:
            origin = IntakeFixityOrigin.RECEIVE_READBACK
            if verification_progress is not None:
                total = sum(record.size_bytes for record in validation.actual_records)
                verification_progress(total, total)
        metadata = _intake_metadata_from_labels(validation.metadata, ctx.sentinel, ctx.root)
        digest = (
            _sha256_file(ctx.manifest_path)
            if ctx.manifest_path and ctx.manifest_path.exists()
            else None
        )
        validated = _ValidatedPayload(
            intake_id=ctx.intake_id,
            metadata=metadata,
            records=list(validation.actual_records) if validation.valid else [],
            valid=validation.valid,
            complete=validation.complete,
            manifest_digest=digest,
            details=validation.details(),
            skipped_count=_parse_skipped_count(validation.metadata.get("Skipped-Count")),
            bag_intake_id=validation.metadata.get("Intake-Id"),
            fixity_origin=origin,
        )
        return _apply_anchor(ctx, validated, anchor)
    LOG.info("receive_readback miss: intake_id=%s member=G1", ctx.root.name)
    records = (
        []
        if anchor is not None
        else _hash_payload(ctx.payload_root, verification_progress=verification_progress)
    )
    validated = _ValidatedPayload(
        intake_id=ctx.intake_id,
        metadata=ctx.metadata,
        records=records,
        valid=True,
        complete=True,
        manifest_digest=_legacy_manifest_digest(records),
        details={},
    )
    return _apply_anchor(ctx, validated, anchor)


def _anchor_digest(records: list[PayloadRecord]) -> str:
    """Project full-read records exactly as G7 projects the retained receipts."""
    return manifest_digest(
        {"relpath": record.relpath, "client_sha256": record.sha256_hex, "bytes": record.size_bytes}
        for record in records
    )


def _anchor_wire_relpath(relpath: str) -> bool:
    """Apply UploadFile's wire rule without a gRPC context or any RPC side effects."""
    pure = PurePosixPath(relpath)
    if relpath.startswith(f"{DATA_DIR_NAME}/") or pure.is_absolute():
        return False
    if any(part in {"", ".", ".."} for part in pure.parts):
        return False
    try:
        return relpath == canonicalize_manifest_path(relpath)
    except ReceiveError:
        return False


def _apply_anchor(
    ctx: _IntakeContext, validated: _ValidatedPayload, anchor: GrpcIntake | None
) -> _ValidatedPayload:
    """Make contradictions terminal under database identity, before class/policy resolution."""
    if anchor is None:
        return validated
    trusted = replace(
        validated,
        intake_id=ctx.root.name,
        metadata={
            **validated.metadata,
            "intake_id": ctx.root.name,
            "artifactclass": anchor.artifactclass,
        },
    )
    if validated.reason == "anchor-disagrees":
        return trusted

    def disagrees(key: str, expected: Any, observed: Any) -> _ValidatedPayload:
        return replace(
            trusted,
            valid=False,
            complete=True,
            records=[],
            reason="anchor-disagrees",
            fixity_origin=IntakeFixityOrigin.LANDED_READ,
            details={
                **validated.details,
                "errors": [*validated.details.get("errors", []), f"anchor disagrees: {key}"],
                "expected": {key: expected},
                "observed": {key: observed},
            },
        )

    if not ctx.is_bag:
        return disagrees("format", "bag", "not a bag")
    if validated.bag_intake_id != ctx.root.name:
        return disagrees("bag_intake_id", ctx.root.name, validated.bag_intake_id)
    if ctx.sentinel.get("intake_id") != ctx.root.name:
        return disagrees("sentinel_intake_id", ctx.root.name, ctx.sentinel.get("intake_id"))
    observed_class = validated.metadata.get("artifactclass")
    if observed_class != anchor.artifactclass:
        return disagrees("artifactclass", anchor.artifactclass, observed_class)
    if validated.valid and validated.fixity_origin == IntakeFixityOrigin.LANDED_READ:
        for record in validated.records:
            if not _anchor_wire_relpath(record.relpath):
                return disagrees("relpath", "canonical UploadFile relpath", record.relpath)
        observed_digest = _anchor_digest(validated.records)
        if observed_digest != anchor.manifest_digest:
            return disagrees("manifest_digest", anchor.manifest_digest, observed_digest)
    return trusted


def _parse_skipped_count(raw: str | None) -> int | None:
    """Read only a known ASCII decimal count that fits the signed SQL integer."""

    if raw is None or not raw.isascii() or not raw.isdecimal():
        return None
    digits = raw.lstrip("0") or "0"
    if len(digits) > 19 or (len(digits) == 19 and digits > "9223372036854775807"):
        return None
    return int(digits)


def _resolve_artifactclass(
    ctx: _IntakeContext,
    metadata: dict[str, Any],
    requested_artifactclass: str | None,
) -> str:
    cli_class = _optional_str(requested_artifactclass)
    bag_class = _optional_str(metadata.get("artifactclass")) if ctx.is_bag else None
    if bag_class and cli_class and bag_class != cli_class:
        raise ValueError(
            f"artifactclass mismatch: bag has {bag_class!r}, register was given {cli_class!r}"
        )
    resolved = bag_class or cli_class
    if resolved is None:
        raise ValueError("artifactclass is required for intake registration")
    return resolved


def _is_bag_intake(root: Path) -> bool:
    return any((root / name).exists() for name in ("bagit.txt", BAG_INFO_NAME, MANIFEST_NAME))


def _intake_metadata_from_bag(root: Path, sentinel: dict[str, Any]) -> dict[str, Any]:
    try:
        labels = read_bag_info(root / BAG_INFO_NAME)
    except (OSError, ReceiveError, ValueError):
        labels = {}
    return _intake_metadata_from_labels(labels, sentinel, root)


def _intake_metadata_from_labels(
    labels: dict[str, str],
    sentinel: dict[str, Any],
    root: Path,
) -> dict[str, Any]:
    return {
        "intake_id": labels.get("Intake-Id") or sentinel.get("intake_id") or root.name,
        "operator": labels.get("Operator") or sentinel.get("operator"),
        "source_kind": labels.get("Source-Kind") or sentinel.get("source_kind"),
        "source_ref": labels.get("Source-Ref") or sentinel.get("source_ref"),
        "artifactclass": labels.get("Artifact-Class") or sentinel.get("artifactclass"),
        "label": labels.get("Label") or sentinel.get("label"),
    }


def _intake_metadata_from_mapping(source: dict[str, Any], root: Path) -> dict[str, Any]:
    return {
        "intake_id": source.get("intake_id") or root.name,
        "operator": source.get("operator"),
        "source_kind": source.get("source_kind"),
        "source_ref": source.get("source_ref"),
        "artifactclass": source.get("artifactclass"),
        "label": source.get("label"),
    }


def _upsert_intake(
    session: Session,
    *,
    intake_id: str,
    metadata: dict[str, Any],
    manifest_path: Path | None,
    status: IntakeStatus,
    fixity_origin: IntakeFixityOrigin,
    sentinel: Mapping[str, Any],
) -> Intake:
    source_kind = _source_kind(str(metadata.get("source_kind") or IntakeSourceKind.OTHER.value))
    artifactclass = _optional_str(metadata.get("artifactclass"))
    if artifactclass is None:
        raise ValueError("artifactclass is required for intake registration")
    now = _utcnow()
    intake = session.get(Intake, intake_id)
    if intake is None:
        intake = Intake(
            intake_id=intake_id,
            operator=str(metadata.get("operator") or os.environ.get("USER") or "unknown"),
            source_kind=source_kind,
            fixity_origin=fixity_origin,
            source_ref=_optional_str(metadata.get("source_ref")),
            artifactclass=artifactclass,
            label=_optional_str(metadata.get("label")),
            manifest_path=str(manifest_path) if manifest_path else None,
            status=status,
            created_at=now,
            updated_at=now,
        )
        session.add(intake)
    else:
        intake.operator = str(metadata.get("operator") or intake.operator)
        intake.source_kind = source_kind
        intake.source_ref = _optional_str(metadata.get("source_ref"))
        intake.artifactclass = artifactclass
        intake.label = _optional_str(metadata.get("label"))
        intake.manifest_path = str(manifest_path) if manifest_path else None
        intake.status = status
        intake.updated_at = now
    if status == IntakeStatus.QUARANTINED:
        intake.quarantined_at = now
        intake.registered_at = None
    _copy_grpc_identity(session, intake)
    if intake.receive_started_at is None:
        # Written once: a later registration of the same delivery never changes it.
        intake.receive_started_at = _receive_start(session, intake_id, sentinel)
    return intake


_UTC_DATED_ID_TAIL = re.compile(r"[0-9a-f]{32}")


def _intake_id_day(intake_id: str) -> dt.date | None:
    """The day an intake id names: eight digits forming a valid date, then a hyphen.

    A server path dates its id from the receive's first start in the site's zone, an edge
    program in its computer's zone, and every resume keeps the id; an id in the older
    form was dated in UTC (``_intake_id_zone``). Only the prefix is read: the rest
    of the id is not checked.
    """
    head = intake_id[:8]
    if len(intake_id) < 9 or intake_id[8] != "-" or not (head.isascii() and head.isdigit()):
        return None
    try:
        return dt.date(int(head[:4]), int(head[4:6]), int(head[6:8]))
    except ValueError:
        return None


def _intake_id_zone(intake_id: str) -> dt.tzinfo:
    """The zone an intake id's day is in.

    An id whose last hyphen-separated part is 32 lower-case hexadecimal digits is
    in the older form, which every minter dated in UTC; any other id is dated in
    the site's zone. An invalid zone setting raises ``ValueError``.
    """
    if _UTC_DATED_ID_TAIL.fullmatch(intake_id.rsplit("-", 1)[-1]):
        return dt.UTC
    return site_zone()


def _sentinel_receive_start(intake_id: str, sentinel: Mapping[str, Any]) -> dt.datetime | None:
    """``intake.json``'s ``created_at``, counted only when written in UTC and on the id's day.

    The day is read in the zone the id was dated in (``_intake_id_zone``). A resume
    keeps the first start when its receiving record holds all four start fields;
    an older or partial record takes the resume's own start. A value off the id's
    day, or one the id cannot vouch for, is not counted. Under an invalid zone
    setting an id dated in the site's zone cannot be compared: nothing is counted.
    """
    day = _intake_id_day(intake_id)
    written = sentinel.get("created_at")
    if day is None or not isinstance(written, str):
        return None
    try:
        parsed = dt.datetime.fromisoformat(written)
    except ValueError:
        return None
    if parsed.utcoffset() != dt.timedelta(0):
        return None
    try:
        zone = _intake_id_zone(intake_id)
    except ValueError:
        return None
    if parsed.astimezone(zone).date() != day:
        return None
    return parsed.astimezone(dt.UTC)


def _receive_start(
    session: Session, intake_id: str, sentinel: Mapping[str, Any]
) -> dt.datetime | None:
    """When this delivery's receive first started, in UTC, or nothing.

    The gRPC row is written once, at the stream's first start, so its time stands
    whenever a row with this id exists (a value with no zone is UTC). Otherwise
    the sentinel's time, if it can be counted. Nothing else is a start.
    """
    from sutradhara.grpc.store import GrpcIntake

    grpc_intake = session.get(GrpcIntake, intake_id)
    if grpc_intake is not None:
        created = grpc_intake.created_at
        if created.tzinfo is None:
            return created.replace(tzinfo=dt.UTC)
        return created.astimezone(dt.UTC)
    return _sentinel_receive_start(intake_id, sentinel)


def _copy_grpc_identity(session: Session, intake: Intake) -> None:
    """Copy indexed card/device identity from the durable gRPC registration row."""

    from sutradhara.grpc.store import GrpcIntake

    grpc_intake = session.get(GrpcIntake, intake.intake_id)
    if grpc_intake is None:
        return
    intake.card_id = grpc_intake.card_id
    intake.device_id = grpc_intake.device_id


def _transition_receive_intent(
    session: Session,
    intake_id: str,
    terminal_state: Literal["committed", "quarantined"],
) -> None:
    """Publish catalog registration truth into the linked receive intent."""

    from sutradhara.api.store import transition_device_intent_terminal

    transition_device_intent_terminal(
        session,
        intake_id=intake_id,
        terminal_state=terminal_state,
    )


def _signed_inode(value: int | None) -> int | None:
    """Store the inode's 64 bits in the catalog's signed integer column."""

    return value - 2**64 if value is not None and value >= 2**63 else value


def _register_payload_record(
    session: Session,
    intake: Intake,
    payload_root: Path,
    record: PayloadRecord,
) -> IngestItem:
    as_received_path = record.as_received_relpath
    stored_member_path = record.stored_relpath or record.relpath
    item = session.scalars(
        select(IngestItem).where(
            IngestItem.intake_id == intake.intake_id,
            IngestItem.as_received_path == as_received_path,
        )
    ).one_or_none()
    if item is not None:
        asset = session.get(LogicalAsset, record.sha256_bytes)
        if asset is None:
            raise ValueError(f"catalog item {item.id} references a missing logical asset")
        inserted = False
    else:
        asset, inserted = _insert_logical_asset_if_absent(
            session,
            record,
            as_received_path=as_received_path,
            stored_member_path=stored_member_path,
        )
    if asset.size_bytes != record.size_bytes:
        raise ValueError(
            f"sha256 {record.sha256_hex} has catalog size {asset.size_bytes}, "
            f"received size {record.size_bytes}"
        )
    if asset.media_kind is None:
        asset.media_kind = media_kind_for_path(as_received_path)
    metadata = {
        "source_path": str(record.source_path),
        "payload_root": str(payload_root),
        "sha256": record.sha256_hex,
        "stored_member_path": stored_member_path,
    }
    if record.logical_relpath is not None:
        metadata["logical_member_path"] = record.logical_relpath
    if record.package_profile is not None:
        metadata["package_profile"] = record.package_profile
    if record.package_index is not None:
        metadata["package_index_path"] = str(payload_root.parent / record.package_index)
    if item is None:
        disposition, prior_intake, evidence_at, policy_generation, evidence = _classify_disposition(
            session,
            intake,
            record.sha256_bytes,
            inserted=inserted,
        )
        item = IngestItem(
            intake=intake,
            logical_asset=asset,
            as_received_path=as_received_path,
            virtual_path=as_received_path,
            st_dev=record.st_dev,
            st_ino=_signed_inode(record.st_ino),
            size_bytes=record.size_bytes,
            artifactclass=intake.artifactclass,
            disposition=disposition,
            disposition_evaluated_at=evidence_at,
            disposition_policy_generation=policy_generation,
            disposition_evidence=evidence,
            prior_intake_id=None if prior_intake is None else prior_intake.intake_id,
            item_metadata=metadata,
        )
        session.add(item)
    else:
        item.logical_asset = asset
        item.virtual_path = item.virtual_path or as_received_path
        item.st_dev = record.st_dev
        item.st_ino = _signed_inode(record.st_ino)
        item.size_bytes = record.size_bytes
        item.artifactclass = intake.artifactclass
        item.item_metadata = {**(item.item_metadata or {}), **metadata}
    return item


def _insert_logical_asset_if_absent(
    session: Session,
    record: PayloadRecord,
    *,
    as_received_path: str,
    stored_member_path: str,
) -> tuple[LogicalAsset, bool]:
    """Atomically insert content identity and return whether this transaction won."""

    values = {
        "content_sha256": record.sha256_bytes,
        "size_bytes": record.size_bytes,
        "media_kind": media_kind_for_path(as_received_path),
        "media_info": {"path": as_received_path, "stored_member_path": stored_member_path},
        "validity": AssetValidity.UNVALIDATED,
    }
    dialect = session.get_bind().dialect.name
    statement: Any
    if dialect == "sqlite":
        statement = (
            sqlite_insert(LogicalAsset)
            .values(**values)
            .on_conflict_do_nothing(index_elements=[LogicalAsset.content_sha256])
        )
    elif dialect == "postgresql":
        statement = (
            postgresql_insert(LogicalAsset)
            .values(**values)
            .on_conflict_do_nothing(index_elements=[LogicalAsset.content_sha256])
        )
    else:  # pragma: no cover - supported deployments use SQLite or PostgreSQL.
        raise RuntimeError(f"atomic logical-asset registration is unsupported for {dialect!r}")
    result = cast(
        CursorResult[Any],
        session.execute(statement.execution_options(synchronize_session=False)),
    )
    inserted = result.rowcount == 1
    asset = session.get(LogicalAsset, record.sha256_bytes)
    if asset is None:  # pragma: no cover - database contract violation.
        raise RuntimeError("logical asset insert-if-absent did not produce a catalog row")
    return asset, inserted


def _classify_disposition(
    session: Session,
    intake: Intake,
    asset_hash: bytes,
    *,
    inserted: bool,
) -> tuple[IngestDisposition, Intake | None, dt.datetime, str | None, dict[str, Any]]:
    """Evaluate immutable novelty evidence from server hash and live durability."""

    evaluated_at = _utcnow()
    policy = session.get(ArtifactClassPolicyRecord, intake.artifactclass)
    generation = (
        "missing-policy"
        if policy is None
        else policy.policy_sha256 or _aware_iso(policy.updated_at)
    )
    prior = session.scalars(
        select(Intake)
        .join(IngestItem, IngestItem.intake_id == Intake.intake_id)
        .where(
            IngestItem.logical_asset_hash == asset_hash,
            Intake.intake_id != intake.intake_id,
            Intake.status == IntakeStatus.REGISTERED,
        )
        .order_by(Intake.registered_at.desc(), Intake.created_at.desc(), Intake.intake_id.desc())
        .limit(1)
    ).one_or_none()
    if inserted:
        disposition = IngestDisposition.NEW
        safe = False
        status = None
    elif prior is None:
        disposition = IngestDisposition.REVERIFIED
        safe = False
        status = None
    else:
        try:
            status = placement_status(
                session,
                AssetTarget(asset_hash, intake.artifactclass),
                require_verified=True,
            )
        except ReplicationPolicyMissing:
            status = {"complete": False, "want": set(), "have": set(), "missing": set()}
        safe = policy is not None and status["complete"] and bool(status["want"])
        disposition = (
            IngestDisposition.KNOWN_DURABLE if safe else IngestDisposition.KNOWN_UNDER_DURABLE
        )
    evidence: dict[str, Any] = {
        "server_sha256": asset_hash.hex(),
        "logical_asset_inserted": inserted,
        "prior_registered_intake": prior is not None,
        "work_suppression_safe": safe,
    }
    if status is not None:
        evidence.update(
            {
                "required_pools": sorted(target.pool_id for target in status["want"]),
                "verified_pools": sorted(target.pool_id for target in status["have"]),
                "missing_pools": sorted(target.pool_id for target in status["missing"]),
            }
        )
    return disposition, prior, evaluated_at, generation, evidence


def _aware_iso(value: dt.datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.UTC)
    return value.astimezone(dt.UTC).isoformat()


def _hash_payload(
    payload_root: Path,
    *,
    verification_progress: VerificationProgressSink | None = None,
) -> list[PayloadRecord]:
    return hash_payload_tree(payload_root, progress=verification_progress)


def _legacy_manifest_digest(records: list[PayloadRecord]) -> str:
    payload = [
        (record.relpath, record.sha256_hex) for record in sorted(records, key=lambda r: r.relpath)
    ]
    encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def media_kind_for_path(path: str) -> MediaKind:
    """Classify an intake occurrence by its as-received path suffix."""

    suffix = Path(path).suffix.lower()
    if suffix in VIDEO_EXTENSIONS:
        return MediaKind.VIDEO
    if suffix in AUDIO_EXTENSIONS:
        return MediaKind.AUDIO
    if suffix in IMAGE_EXTENSIONS:
        return MediaKind.IMAGE
    if suffix in DOCUMENT_EXTENSIONS:
        return MediaKind.DOCUMENT
    return MediaKind.OTHER


_media_kind_for_path = media_kind_for_path


def _is_video_path(path: str) -> bool:
    return Path(path).suffix.lower() in VIDEO_EXTENSIONS


def _source_kind(raw: str) -> IntakeSourceKind:
    try:
        return IntakeSourceKind(raw)
    except ValueError:
        return IntakeSourceKind.OTHER


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text else None


def _read_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return data


def publish_intake_marker(marker: IntakeMarker | None, *, observer: Any | None = None) -> None:
    """Atomically publish a terminal intake marker after the caller commits."""

    if marker is None:
        return
    _atomic_write_json(marker.path, marker.payload, observer=observer)


def publish_intake_markers(outcomes: list[IntakeRegisterOutcome]) -> None:
    """Publish terminal markers from registration outcomes after a batch commit."""

    for outcome in outcomes:
        publish_intake_marker(outcome.marker)


def _verified_receipt_marker(
    intake_dir: Path,
    intake: Intake,
    *,
    item_count: int,
    jobs_submitted: int,
) -> IntakeMarker:
    payload = {
        "intake_id": intake.intake_id,
        "status": IntakeStatus.REGISTERED.value,
        "registered_at": intake.registered_at.isoformat() if intake.registered_at else None,
        "artifactclass": intake.artifactclass,
        "source_kind": intake.source_kind,
        "manifest_path": intake.manifest_path,
        "manifest_digest": intake.manifest_digest,
        "requested_profile": intake.requested_profile,
        "item_count": item_count,
        "jobs_submitted": jobs_submitted,
        "release_signal": intake.source_kind == IntakeSourceKind.CARD,
    }
    return IntakeMarker(path=intake_dir / "intake.verified.json", payload=payload)


def _quarantine_receipt_marker(
    intake_dir: Path,
    intake: Intake,
    mismatch: dict[str, Any],
    *,
    reason: str = "manifest-mismatch",
) -> IntakeMarker:
    payload = {
        "intake_id": intake.intake_id,
        "status": IntakeStatus.QUARANTINED.value,
        "quarantined_at": intake.quarantined_at.isoformat() if intake.quarantined_at else None,
        "manifest_path": intake.manifest_path,
        "manifest_digest": intake.manifest_digest,
        "reason": reason,
        "details": mismatch,
    }
    return IntakeMarker(path=intake_dir / "intake.quarantined.json", payload=payload)


def _discrepancy_receipt_marker(
    intake_dir: Path,
    intake: Intake,
    details: dict[str, Any],
) -> IntakeMarker:
    payload = {
        "intake_id": intake.intake_id,
        "status": "discrepancy",
        "registered_at": intake.registered_at.isoformat() if intake.registered_at else None,
        "reason": "registered-intake-discrepancy",
        "details": details,
    }
    return IntakeMarker(path=intake_dir / "intake.discrepancy.json", payload=payload)


def _atomic_write_json(path: Path, payload: dict[str, Any], *, observer: Any | None = None) -> None:
    text = json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n"
    data = text.encode("utf-8")
    path.parent.mkdir(parents=True, exist_ok=True)
    _fsync_dir(path.parent)
    temp_path = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    try:
        with temp_path.open("xb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        if observer is not None:
            observer.before_rename(temp_path, path)
        temp_path.replace(path)
        _fsync_dir(path.parent)
    except Exception:
        with suppress(FileNotFoundError):
            temp_path.unlink()
        raise


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.UTC)
