"""REM-OBJECT archive bundle flush and fan-out orchestration.

Sutradhara owns policy, accumulator state, fan-out, and catalog records. The
archive mechanics are delegated through ``ArchiveBuilder``: remanence implements
the canonical REM-OBJECT builder, while tests can inject an in-process deterministic
builder. d2 copies are materialized as ordinary tar files here because they are
the rem-independent shelf copy.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import logging
import os
import re
import shutil
import sys
import tarfile
import time
import uuid
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Protocol

from sqlalchemy import event, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, noload, selectinload
from sqlalchemy.orm.attributes import set_committed_value

from sutradhara.archive_bundle import (
    claim_bundle_for_flush,
    close_bundle,
    record_asset_locator,
    record_blob_root,
    record_exclusion,
    submission_links,
)
from sutradhara.archive_restore import (
    ArchiveRestoreError,
    _copy_backend_range_to_path,
    member_byte_base,
    read_member_bytes,
)
from sutradhara.arrangement import SourceMapEntry, render_source_map
from sutradhara.artifactclass_policy import hdcache_policy_from_json
from sutradhara.backend.port import (
    BackendError,
    BackendMediaError,
    BackendStoredCorruptError,
    ByteRange,
    CopyRecord,
    VerifyResult,
)
from sutradhara.bundle_copy_ledger import (
    BUNDLE_COPY_FAST_PATH_KEY,
    identity_attempts,
    record_attempt,
    resolve_identity,
)
from sutradhara.catalog.copies import add_bundle_copy
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    AssetLocator,
    Bundle,
    BundleCopyWriteAttempt,
    BundleCopyWriteResolution,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    StagingTransform,
    SubmissionMember,
)
from sutradhara.catalog.types import CopyHealth, CopySource
from sutradhara.evidence_recorder import (
    record_backend_attested_corrupt,
    record_measured,
    record_media_damage,
    record_unmeasured_promotion,
)
from sutradhara.hdcache.fill import enqueue_post_flush_hdcache_fills
from sutradhara.job_progress import bind_copy_progress, mark_readback_started, progress_pool_ids
from sutradhara.jobs.attempts import default_worker_id
from sutradhara.jobs.commit_point import commit_point_for
from sutradhara.jobs.engine import AttemptBoundaryError, AttemptSuperseded, is_sqlite_lock_error
from sutradhara.jobs.models import ReconciliationCondition
from sutradhara.jobs.reconcilers.conditions import (
    CONDITION_BACKOFF,
    CONDITION_BLOCKED,
    OBSERVED_MISSING,
    record_condition,
    record_observation,
)
from sutradhara.jobs.registry import ConditionProjection
from sutradhara.jobs.runtime_observations import report_tape_locator
from sutradhara.keys import KEY_DOMAIN_ARCHIVE, KeyRegistry, assert_key_epoch_domain
from sutradhara.rem_archive_cli import (
    _build_failure_diagnostic,
    recipient_registry_ids,
    resolve_rem_bin,
    run_rem_archive_build,
)
from sutradhara.replication import (
    PoolTarget,
    WritableStorageBackend,
    bundle_group_targets,
)
from sutradhara.resource_control import ResourceControlUnavailable, run_managed
from sutradhara.sealing.port import Representation
from sutradhara.sealing.rem_object import REM_OBJECT_CHUNK_SIZE
from sutradhara.share_probe import (
    ShareTransientError,
    _probe_configuration,
    is_transient_share_error,
    probe_share,
)
from sutradhara.structured_logs import emit_structured_event
from sutradhara.work_dirs import bundle_work_dir

LOGGER = logging.getLogger(__name__)


def _copy_run(session: Session) -> tuple[str, int | None, int | None, str]:
    """Keep one evidence execution token for this job attempt or command."""
    point = commit_point_for(session)
    issued_by = default_worker_id()
    if point._job_id is not None:
        return f"job{point._job_id}a{point._attempt}", point._job_id, point._attempt, issued_by
    run = session.info.setdefault("bundle_copy_command_run", f"cli-{issued_by}-{time.time_ns()}")
    return run, None, None, issued_by


def _copy_problem(
    pool_id: str, reason: str, detail: str, *, blocked: bool = False
) -> ConditionProjection:
    """Describe one pool outcome without recording a reconciliation condition."""
    return ConditionProjection(
        condition=CONDITION_BLOCKED if blocked else CONDITION_BACKOFF,
        reason=reason,
        message=f"pool {pool_id}: {reason}: {detail}",
    )


def _remember_copy_problem(
    session: Session, bundle_id: str, pool_id: str, problem: ConditionProjection | None
) -> None:
    """Carry per-pool outcomes to the flush or repair's single final projection."""
    session.info.setdefault("bundle_copy_problems", {})[(bundle_id, pool_id)] = problem


def _reset_copy_problems(session: Session, bundle_id: str) -> None:
    """A replay derives fresh outcomes rather than retaining rolled-back work."""
    session.info["bundle_copy_problems"] = {
        key: value
        for key, value in session.info.get("bundle_copy_problems", {}).items()
        if key[0] != bundle_id
    }


def _project_copy_problems(
    session: Session, bundle_id: str
) -> tuple[ConditionProjection | None, tuple[str, ...]]:
    """Combine this run and every identity's ledger using the fixed precedence."""
    from dataclasses import replace

    from sutradhara.jobs.reconcilers.conditions import REASON_MEDIA_SETTLING, REASON_TAPE_ROLLOVER
    from sutradhara.media_readiness import is_rollover, is_settling

    problems = {
        pool: value
        for (bundle, pool), value in session.info.get("bundle_copy_problems", {}).items()
        if bundle == bundle_id and value is not None
    }
    cleared_pools = {
        pool
        for (bundle, pool), value in session.info.get("bundle_copy_problems", {}).items()
        if bundle == bundle_id and value is None
    }
    pool_ids = session.scalars(
        select(BundleCopyWriteAttempt.pool_id)
        .where(
            BundleCopyWriteAttempt.bundle_id == bundle_id, BundleCopyWriteAttempt.generation == 0
        )
        .distinct()
    )
    prior = session.scalar(
        select(ReconciliationCondition).where(
            ReconciliationCondition.domain == "bundle_copy",
            ReconciliationCondition.target_key == bundle_id,
        )
    )
    for pool_id in pool_ids:
        outcomes = [
            outcome
            for _, outcome in identity_attempts(
                session, bundle_id=bundle_id, pool_id=pool_id, generation=0
            )
        ]
        if "conflict" in outcomes:
            problems[pool_id] = _copy_problem(
                pool_id,
                "copy-identity-conflict",
                "pool identity conflicts with the ledger",
                blocked=True,
            )
        elif None in outcomes and pool_id not in problems:
            reason = "write-unresolved"
            blocked = False
            if prior is not None and prior.reason in {"write-unresolved", "write-outcome-unknown"}:
                reason = prior.reason
                blocked = prior.condition == CONDITION_BLOCKED
            problems[pool_id] = _copy_problem(
                pool_id, reason, "write attempt remains unresolved", blocked=blocked
            )
        elif (
            outcomes
            and all(outcome == "not-landed" for outcome in outcomes)
            and pool_id not in problems
            and pool_id not in cleared_pools
        ):
            problems[pool_id] = _copy_problem(
                pool_id, "transient-backend-failure", "no attempt landed"
            )
    if not problems:
        return None, ()
    for pool_id, problem in problems.items():
        if problem.condition != CONDITION_BACKOFF or problem.reason != "transient-backend-failure":
            continue
        if is_settling(problem.message or ""):
            problems[pool_id] = replace(problem, reason=REASON_MEDIA_SETTLING)
        elif is_rollover(problem.message or ""):
            problems[pool_id] = replace(problem, reason=REASON_TAPE_ROLLOVER)
    precedence = {
        CONDITION_BLOCKED: (
            "copy-identity-conflict",
            "copy-rewrite-needs-generation",
            "write-outcome-unknown",
            "post-write-pool-failure",
        ),
        CONDITION_BACKOFF: (
            "write-outcome-unknown",
            "write-unresolved",
            "transient-backend-failure",
            REASON_MEDIA_SETTLING,
            REASON_TAPE_ROLLOVER,
        ),
    }
    winner = min(
        problems.values(),
        key=lambda value: (
            value.condition != CONDITION_BLOCKED,
            precedence[value.condition].index(value.reason),
        ),
    )
    return ConditionProjection(
        condition=winner.condition,
        reason=winner.reason,
        message="; ".join(problems[pool].message for pool in sorted(problems)),
    ), tuple(sorted(problems))


def _artifact_layout(artifact: BuildArtifact) -> dict[str, Any]:
    """Freeze the complete member and blob-root layout in the write ledger."""
    return {
        "members": [
            dict(
                logical_asset_hash=member.logical_asset_hash.hex(),
                member_path=member.member_path,
                size_bytes=member.size_bytes,
                file_sha256=member.file_sha256.hex(),
                native_locator=dict(member.native_locator),
                ingest_item_id=member.ingest_item_id,
            )
            for member in artifact.members
        ],
        "blob_roots": [
            dict(root_path=root.root_path, native_locator=dict(root.native_locator))
            for root in artifact.blob_roots
        ],
    }


def _artifact_from_attempt(attempt: BundleCopyWriteAttempt, work_dir: Path) -> BuildArtifact:
    """Prepare an immutable read/record layout before entering a media window."""
    return BuildArtifact(
        artifact_path=work_dir / attempt.object_name,
        stored_digest=attempt.digest,
        members=tuple(
            BuiltMember(
                logical_asset_hash=bytes.fromhex(value["logical_asset_hash"]),
                member_path=value["member_path"],
                size_bytes=value["size_bytes"],
                file_sha256=bytes.fromhex(value["file_sha256"]),
                native_locator=dict(value["native_locator"]),
                ingest_item_id=value.get("ingest_item_id"),
            )
            for value in attempt.member_layout["members"]
        ),
        blob_roots=tuple(
            BuiltBlobRoot(
                root_path=value["root_path"], native_locator=dict(value["native_locator"])
            )
            for value in attempt.member_layout["blob_roots"]
        ),
        recipient_epochs=tuple(attempt.recipient_epochs or ()),
    )


def _artifact_from_copy(session: Session, copy: Copy, work_dir: Path) -> BuildArtifact:
    """Snapshot a copy's own member locators for repair's read-back."""
    members = {
        member.member_path: member
        for member in session.scalars(
            select(BundleMember).where(BundleMember.bundle_id == copy.bundle_id)
        )
    }
    locators = list(session.scalars(select(AssetLocator).where(AssetLocator.copy_id == copy.id)))
    return BuildArtifact(
        artifact_path=work_dir / "existing-copy",
        stored_digest=copy.integrity_hash,
        members=tuple(
            BuiltMember(
                logical_asset_hash=locator.logical_asset_hash,
                member_path=locator.member_path,
                size_bytes=members[locator.member_path].size_bytes,
                file_sha256=members[locator.member_path].file_sha256,
                native_locator=dict(locator.native_locator),
            )
            for locator in locators
        ),
        recipient_epochs=tuple(copy.storage_metadata.get("recipient_epochs", ())),
    )


def _read_copy_result(
    *,
    backend: WritableStorageBackend,
    locator: dict[str, Any],
    artifact: BuildArtifact,
    representation: str,
    metadata: Mapping[str, Any],
    builder: ArchiveBuilder,
    work_dir: Path,
) -> tuple[VerifyResult | None, Exception | None]:
    """Collect read-back evidence while preserving worker control flow."""
    mark_readback_started()
    view = _ReadCopyView(native_locator=dict(locator), storage_metadata=dict(metadata))
    try:
        return _verify_members_from_copy(
            backend=backend,
            copy_locator=view.native_locator,
            members=artifact.members,
            representation=Representation(representation),
            storage_metadata=view.storage_metadata,
            builder=builder,
            work_dir=work_dir,
        ), None
    except Exception as exc:
        if isinstance(exc, (AttemptSuperseded, AttemptBoundaryError)) or is_sqlite_lock_error(exc):
            raise
        return None, exc


def _record_existing_copy_result(
    session: Session, copy: Copy, result: VerifyResult | None, error: Exception | None, *, run: str
) -> None:
    """Apply measured, trust-only or corrupt evidence under the supplied execution token."""
    execution_id = f"{copy.bundle_id}:{copy.pool_id}:{copy.native_locator_key}:{run}"
    if isinstance(error, BackendStoredCorruptError):
        record_backend_attested_corrupt(
            session, copy, detail=str(error), source="fanout", execution_id=execution_id
        )
    elif isinstance(error, BackendMediaError):
        record_media_damage(
            session, copy, detail=str(error), source="fanout", execution_id=execution_id
        )
    elif error is not None:
        copy.health = CopyHealth.SUSPECT
    elif result is not None:
        if result.measured and result.actual_hash is not None:
            record_measured(session, copy, result, source="fanout", execution_id=execution_id)
        elif result.ok:
            record_unmeasured_promotion(
                session, copy, result, source="fanout", execution_id=execution_id
            )
        else:
            copy.health = CopyHealth.SUSPECT


def _record_copy_result(
    session: Session,
    *,
    bundle_id: str,
    target: PoolTarget,
    record: CopyRecord,
    artifact: BuildArtifact,
    result: VerifyResult | None,
    error: Exception | None,
    run: str,
    stored_size_bytes: int | None = None,
) -> Copy:
    """Adopt the located object, reusing locator/root rows when it already exists."""
    report_tape_locator(record.native_locator)
    copy, created = add_bundle_copy(
        session,
        bundle_id=bundle_id,
        backend_id=target.backend_id,
        pool_id=target.pool_id,
        native_locator=record.native_locator,
        integrity_hash=artifact.stored_digest,
        source=CopySource.INGEST,
        health=CopyHealth.OK,
        storage_metadata=_copy_storage_metadata(
            target.representation,
            recipient_epochs=artifact.recipient_epochs,
            stored_size_bytes=record.size_bytes if stored_size_bytes is None else stored_size_bytes,
        ),
    )
    if created:
        bundle = session.get(Bundle, bundle_id)
        if bundle is None:
            raise RuntimeError(f"copy recording lost bundle {bundle_id!r}")
        _record_build_locators_and_roots(
            session, bundle=bundle, target=target, copy_id=copy.id, artifact=artifact
        )
    _record_existing_copy_result(session, copy, result, error, run=run)
    return copy


class ArchiveFanoutError(Exception):
    """Base class for archive fan-out errors."""


class SealKeyUnavailable(ArchiveFanoutError):
    """A sealed target lacks a usable archive sealing epoch."""

    def __init__(self, reason: str, message: str) -> None:
        self.reason = reason
        super().__init__(message)


@contextmanager
def _seal_key_errors() -> Iterator[None]:
    """Translate registry validation faults while preserving host-fault lanes."""

    try:
        yield
    except ResourceControlUnavailable:
        raise
    except (KeyError, ValueError, RuntimeError) as exc:
        raise SealKeyUnavailable("key-epoch-unusable", str(exc)) from exc


class FlushPreflightShort(ArchiveFanoutError):
    """The flush work directory lacks space for bundle x target materialisation."""


class BundleOversize(ArchiveFanoutError):
    """A single artifact exceeds the configured tape capacity."""


class ManifestSigningError(ArchiveFanoutError):
    """A customer receipt could not be signed with a real keyed signature."""


class TransientPoolFanoutError(BackendError, ArchiveFanoutError):
    """A target pool failed with a retryable backend transport error."""

    def __init__(self, pool_id: str, backend_name: str, cause: BaseException) -> None:
        self.pool_id = pool_id
        self.backend_name = backend_name
        self.cause = cause
        super().__init__(
            f"transient backend failure for pool {pool_id!r} on backend {backend_name!r}: {cause}"
        )


class PoolWriteFailure(ArchiveFanoutError):
    """A blocked target outcome, carried to the flush's final projection."""

    def __init__(self, pool_id: str, backend_name: str, cause: BaseException) -> None:
        self.pool_id = pool_id
        self.backend_name = backend_name
        self.cause = cause
        super().__init__(
            f"post-write failure for pool {pool_id!r} on backend {backend_name!r}: {cause}"
        )


@dataclass(frozen=True)
class MemberInput:
    """One source member sent to an archive builder.

    ``ingest_item_id`` is the submission lineage the map's last column carries,
    resolved once at flush time from the recorded submission linkage. ``None``
    means no lineage — the routine intake-accumulator case — and renders as the
    empty string, never the literal ``"None"``.
    """

    logical_asset_hash: bytes
    member_path: str
    source_path: Path
    size_bytes: int
    file_sha256: bytes
    ingest_item_id: int | None = None


@dataclass(frozen=True)
class DeviationCluster:
    """Clustered conformance-scan deviation summary."""

    prefix: str
    reason: str
    count: int
    bytes_total: int = 0
    samples: tuple[str, ...] = ()
    proposed_default: str | None = None


@dataclass(frozen=True)
class ConformanceScan:
    """Conformance scan output consumed by the expect gate."""

    clusters: tuple[DeviationCluster, ...] = ()
    exclusions: tuple[DeviationCluster, ...] = ()

    @property
    def has_deviations(self) -> bool:
        # Mirror rem's is_noncompliant_reason (archive_ingest.rs): native
        # entries, rule-driven exclusions, and rule-driven blob wraps are
        # compliant informational clusters, not deviations — only reasons
        # outside that set hold a compliant-expect bundle.
        compliant = {"native", "exclude-rule", "blob-rule"}
        return any(c.reason not in compliant for c in self.clusters) or bool(self.exclusions)

    def to_summary(self) -> dict[str, Any]:
        return {
            "clusters": [_cluster_json(cluster) for cluster in self.clusters],
            "exclusions": [_cluster_json(cluster) for cluster in self.exclusions],
        }


@dataclass(frozen=True)
class BuiltMember:
    """A built member locator emitted by an archive builder."""

    logical_asset_hash: bytes
    member_path: str
    size_bytes: int
    file_sha256: bytes
    native_locator: dict[str, Any]
    ingest_item_id: str | None = None


@dataclass(frozen=True)
class _ReadCopyView:
    """Copy-shaped view used before fan-out rows are committed."""

    native_locator: dict[str, Any]
    storage_metadata: dict[str, Any]
    id: int | None = None


@dataclass(frozen=True)
class _ReadAssetLocatorView:
    """AssetLocator-shaped view over a built member locator."""

    representation: str
    native_locator: dict[str, Any]
    member_path: str


@dataclass(frozen=True)
class BuiltBlobRoot:
    """A coarse blob-root locator emitted by an archive builder."""

    root_path: str
    native_locator: dict[str, Any]


@dataclass(frozen=True)
class BuiltExclusion:
    """An exclusion emitted by an archive builder."""

    path: str
    reason: str
    count: int = 1
    bytes_total: int = 0
    detail: dict[str, Any] | None = None


@dataclass(frozen=True)
class BuildArtifact:
    """One built archive object ready to write to a pool."""

    artifact_path: Path
    stored_digest: bytes
    members: tuple[BuiltMember, ...]
    manifest_path: Path | None = None
    blob_roots: tuple[BuiltBlobRoot, ...] = ()
    exclusions: tuple[BuiltExclusion, ...] = ()
    recipient_epochs: tuple[str, ...] = ()
    object_id: bytes | None = None


class ArchiveBuilder(Protocol):
    """Archive builder boundary owned by remanence in production.

    Conformance scanning is not part of this boundary: scanning happens at
    enqueue-batch time, per (artifactclass, source tree root) — see
    ``sutradhara.archive_enqueue``. The build consumes a flush-rendered map.
    """

    def build(
        self,
        *,
        bundle: Bundle,
        members: Sequence[MemberInput],
        representation: Representation,
        ruleset: str,
        key_epoch: str | None,
        work_dir: Path,
        map_path: Path | None = None,
        source_root: Path | None = None,
        map_sha256: str | None = None,
    ) -> BuildArtifact:
        """Build one archive object for a pool representation."""
        ...


class ManifestSigner(Protocol):
    """Keyed signer for customer-facing archive receipts."""

    def sign(self, payload: Mapping[str, Any]) -> dict[str, str]:
        """Return a detached signature over the canonical payload."""
        ...


@dataclass(frozen=True)
class HmacManifestSigner:
    """HMAC-SHA256 signer for customer manifest receipts."""

    key: bytes
    key_id: str

    def __post_init__(self) -> None:
        if not self.key:
            raise ManifestSigningError("manifest signing key must not be empty")
        if not self.key_id:
            raise ManifestSigningError("manifest signing key_id must not be empty")

    def sign(self, payload: Mapping[str, Any]) -> dict[str, str]:
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return {
            "algorithm": "hmac-sha256",
            "key_id": self.key_id,
            "digest": hmac.new(self.key, canonical, hashlib.sha256).hexdigest(),
        }


@dataclass(frozen=True)
class FanoutResult:
    """Summary of a bundle fan-out that reached sealed state."""

    bundle_id: str
    copy_ids: tuple[int, ...]
    manifest_path: str | None
    partial: bool = False
    failed_pools: tuple[str, ...] = ()
    condition_reason: str | None = None
    condition_message: str | None = None


class LocalArchiveBuilder:
    """Deterministic archive builder for tests and local dry-runs.

    The object format is intentionally simple and self-describing:
    ``8-byte header length`` + JSON header + concatenated member bytes. It is
    not REM-OBJECT; production callers should use ``RemArchiveBuilder``.

    WARNING: this builder reads member bytes from ``members`` directly and
    IGNORES ``map_path``/``source_root``/``map_sha256`` — a map defect cannot
    fail a LocalArchiveBuilder test. Map-route coverage must execute through
    ``RemArchiveBuilder`` with the process boundary mocked (the twice-flagged
    ships-green hazard).
    """

    _TEST_RECOVERY_EPOCH = (
        "recovery-" + hashlib.sha256(b"sutradhara-local-archive-builder-recovery").hexdigest()[:32]
    )

    def build(
        self,
        *,
        bundle: Bundle,
        members: Sequence[MemberInput],
        representation: Representation,
        ruleset: str,
        key_epoch: str | None,
        work_dir: Path,
        map_path: Path | None = None,
        source_root: Path | None = None,
        map_sha256: str | None = None,
    ) -> BuildArtifact:
        archive_path = work_dir / f"{bundle.id}-{representation.value}.sra"
        manifest_path = work_dir / f"{bundle.id}-{representation.value}.manifest.json"
        payload = bytearray()
        built_members: list[BuiltMember] = []
        for member in members:
            data = member.source_path.read_bytes()
            offset = len(payload)
            payload.extend(data)
            built_members.append(
                BuiltMember(
                    logical_asset_hash=member.logical_asset_hash,
                    member_path=member.member_path,
                    size_bytes=len(data),
                    file_sha256=hashlib.sha256(data).digest(),
                    native_locator={
                        "member_path": member.member_path,
                        "offset": offset,
                        "size_bytes": len(data),
                    },
                )
            )
        header = {
            "format": "sutradhara-local-archive-v1",
            "bundle_id": bundle.id,
            "representation": representation.value,
            "ruleset": ruleset,
            "members": [
                {
                    "path": member.member_path,
                    "sha256": member.file_sha256.hex(),
                    "size_bytes": member.size_bytes,
                    **member.native_locator,
                }
                for member in built_members
            ],
        }
        header_bytes = json.dumps(header, sort_keys=True).encode("utf-8")
        archive_path.write_bytes(len(header_bytes).to_bytes(8, "big") + header_bytes + payload)
        manifest_path.write_text(json.dumps(header, sort_keys=True, indent=2) + "\n")
        return BuildArtifact(
            artifact_path=archive_path,
            stored_digest=hashlib.sha256(archive_path.read_bytes()).digest(),
            members=tuple(built_members),
            manifest_path=manifest_path,
            recipient_epochs=(key_epoch, self._TEST_RECOVERY_EPOCH)
            if representation is Representation.REM_ENCRYPT_V1 and key_epoch is not None
            else (),
        )


class RemArchiveBuilder:
    """Subprocess adapter for ``rem archive build``.

    The command is deliberately thin: sutradhara passes a flush-rendered
    catalog map, then consumes the manifest emitted by rem. The exact rem
    manifest shape is normalized permissively so tests can cover the sutradhara
    side without depending on rem internals.

    Builds go by ``--map`` only (design-bundle-groups §4): on the ``--inputs``
    route rem derives member names from the filesystem itself and hard-errors
    on duplicate basenames — sutradhara owns member names only on the map
    route, and the retired segment-counting root derivation
    (``_rem_input_paths``) must not come back.
    """

    def __init__(
        self,
        rem_bin: str | Path | None = None,
        *,
        keys: KeyRegistry | None = None,
    ) -> None:
        self._rem_bin = None if rem_bin is None else str(rem_bin)
        self._keys = keys or KeyRegistry()

    def seal_recipients(self, key_epoch: str) -> tuple[str, ...]:
        """Validate an archive epoch and resolve its hot and recovery recipients."""

        with _seal_key_errors():
            assert_key_epoch_domain(key_epoch, KEY_DOMAIN_ARCHIVE, context="archive sealing")
            recipients = self._keys.recipients_for_seal(key_epoch, domain=KEY_DOMAIN_ARCHIVE)
            return tuple(epoch.key_id for epoch in recipients)

    def build(
        self,
        *,
        bundle: Bundle,
        members: Sequence[MemberInput],
        representation: Representation,
        ruleset: str,
        key_epoch: str | None,
        work_dir: Path,
        map_path: Path | None = None,
        source_root: Path | None = None,
        map_sha256: str | None = None,
    ) -> BuildArtifact:
        output_path = work_dir / f"{bundle.id}-{representation.value}.rem-object"
        manifest_path = work_dir / f"{bundle.id}-{representation.value}.manifest.json"
        expected_recipient_epochs: tuple[str, ...] = ()
        object_id = None
        if map_path is None:
            raise ArchiveFanoutError(
                "RemArchiveBuilder builds by map only; the --inputs route is retired"
            )
        if source_root is None:
            raise ArchiveFanoutError("map archive build requires source_root")
        if representation is Representation.REM_ENCRYPT_V1:
            if key_epoch is None:
                raise ArchiveFanoutError("encrypted REM-OBJECT archive build requires key_epoch")
            expected_recipient_epochs = self.seal_recipients(key_epoch)
            with _seal_key_errors():
                recipients = tuple(
                    self._keys.public_key_path(epoch) for epoch in expected_recipient_epochs
                )
            result = run_rem_archive_build(
                inputs=None,
                ruleset=None,
                map_path=map_path,
                source_root=source_root,
                map_sha256=map_sha256,
                output_path=output_path,
                manifest_path=manifest_path,
                rem_bin=self._rem_bin,
                recipients=recipients,
                failure_label="rem archive build",
            )
        else:
            object_id = uuid.uuid4()
            result = run_rem_archive_build(
                object_id=str(object_id),
                caller_object_id=output_path.name,
                use_report_digest=True,
                inputs=None,
                ruleset=None,
                map_path=map_path,
                source_root=source_root,
                map_sha256=map_sha256,
                output_path=output_path,
                manifest_path=manifest_path,
                rem_bin=self._rem_bin,
                failure_label="rem archive build",
            )
        manifest = _normalized_rem_build_report(result.stdout_report)
        recipient_epochs = (
            recipient_registry_ids(result.stdout_report, failure_label="rem archive build")
            if representation is Representation.REM_ENCRYPT_V1
            else ()
        )
        if (
            representation is Representation.REM_ENCRYPT_V1
            and recipient_epochs != expected_recipient_epochs
        ):
            raise ArchiveFanoutError(
                "rem archive build recipient epochs differ from registry selection"
            )
        artifact = BuildArtifact(
            artifact_path=output_path,
            stored_digest=result.stored_digest,
            members=tuple(_members_from_manifest(manifest, members)),
            manifest_path=manifest_path,
            blob_roots=tuple(_blob_roots_from_manifest(manifest)),
            exclusions=tuple(_exclusions_from_manifest(manifest)),
            recipient_epochs=recipient_epochs,
            object_id=None if object_id is None else object_id.bytes,
        )
        emit_structured_event(
            "bundle_build_timing",
            bundle_id=bundle.id,
            representation=representation.value,
            target_dir=work_dir.name,
            digest_source="reread" if representation is Representation.REM_ENCRYPT_V1 else "report",
            build_seconds=result.build_seconds,
            checksum_seconds=result.checksum_seconds,
            stored_size_bytes=output_path.stat().st_size,
        )
        return artifact

    @contextmanager
    def extract_member_from_path(
        self,
        *,
        object_path: Path,
        member: BuiltMember,
        representation: Representation,
        storage_metadata: Mapping[str, Any],
        work_dir: Path,
    ) -> Iterator[Path]:
        """Extract from one local read-back object and own the member output's lifetime."""
        if representation not in {Representation.REM_OBJECT_V1, Representation.REM_ENCRYPT_V1}:
            raise ArchiveFanoutError(
                f"RemArchiveBuilder cannot verify representation {representation.value!r}"
            )
        verify_id = hashlib.sha256(member.member_path.encode() + b"\0" + member.file_sha256)
        dest = work_dir / f"verify-out-{verify_id.hexdigest()}"
        dest.mkdir()
        try:
            cmd = [
                resolve_rem_bin(self._rem_bin),
                "archive",
                "extract",
                "--object",
                str(object_path),
                "--dest",
                str(dest),
                "--path",
                member.member_path,
            ]
            if member.size_bytes > 0:
                cmd.extend(
                    ["--first-chunk-lba", str(_member_first_chunk_lba(member.native_locator))]
                )
            cmd.extend(
                [
                    "--file-size-bytes",
                    str(member.size_bytes),
                    "--range",
                    f"0:{member.size_bytes}",
                    "--overwrite",
                ]
            )
            if representation is Representation.REM_OBJECT_V1:
                cmd.extend(["--chunk-size", str(REM_OBJECT_CHUNK_SIZE)])
                _run_rem(cmd)
            else:
                recipient_epochs = _metadata_recipient_epochs(storage_metadata)
                try:
                    selected = self._keys.select_private_epoch(
                        recipient_epochs,
                        domain=KEY_DOMAIN_ARCHIVE,
                    )
                except (KeyError, ValueError) as exc:
                    raise ArchiveFanoutError(str(exc)) from exc
                with self._keys.materialized_private_key(selected.key_id) as key_file:
                    cmd.extend(["--private-key", str(key_file)])
                    _run_rem(cmd)
            yield _single_restored_member(dest, member.member_path)
        finally:
            unwinding = sys.exc_info()[0] is not None
            try:
                shutil.rmtree(dest)
            except Exception:
                if not unwinding:
                    raise
                LOGGER.warning(
                    "Failed to remove member verification directory %s", dest, exc_info=True
                )


def flush_bundle(
    session: Session,
    *,
    bundle_id: str,
    backends: Mapping[int, WritableStorageBackend],
    builder: ArchiveBuilder,
    key_epoch: str | None = None,
    deliverables_dir: Path | str | None = None,
    manifest_signer: ManifestSigner | None = None,
    tape_capacity_bytes: int | None = None,
) -> FanoutResult:
    """Commit each I/O boundary and clean up this flush's own failed claim.

    The entry window preserves the caller's preceding work. Later failures
    roll back only the current step, then durably release a committed claim.
    Worker control-flow exceptions retain the claim for its owner to resume.
    A resumed flush adopts previously attempted targets without rebuilding
    them, so it emits no customer manifest and records no build exclusions for
    those targets.
    """
    point = commit_point_for(session)
    with point.window():
        pass
    _reset_copy_problems(session, bundle_id)
    claim_state: dict[str, Any] = {}
    try:
        return _flush_bundle(
            session,
            bundle_id=bundle_id,
            backends=backends,
            builder=builder,
            key_epoch=key_epoch,
            deliverables_dir=deliverables_dir,
            manifest_signer=manifest_signer,
            tape_capacity_bytes=tape_capacity_bytes,
            claim_state=claim_state,
        )
    except Exception as exc:
        if isinstance(exc, (AttemptSuperseded, AttemptBoundaryError)) or is_sqlite_lock_error(exc):
            raise
        point.rollback_to_step()
        if claim_state:
            bundle = session.get(Bundle, bundle_id)
            if (
                bundle is not None
                and bundle.status == "flushing"
                and bundle.claimed_by == claim_state["token"]
                and (bundle.claim_job_id, bundle.claim_job_attempt) == claim_state["claim_job"]
            ):
                _unclaim_failed_flush(session, bundle, claim_state)
                with point.window():
                    pass
        raise


def _unclaim_failed_flush(session: Session, bundle: Bundle, prior: Mapping[str, Any]) -> None:
    """Restore a pre-attempt claim without colliding with a new accumulator."""
    if (
        session.scalar(
            select(BundleCopyWriteAttempt.id)
            .where(BundleCopyWriteAttempt.bundle_id == bundle.id)
            .limit(1)
        )
        is not None
    ):
        bundle.claimed_by = None
        bundle.claim_job_id = None
        bundle.claim_job_attempt = None
        session.flush()
        return
    other_accumulator = session.scalar(
        select(Bundle.id)
        .where(
            Bundle.id != bundle.id,
            Bundle.bundle_group == bundle.bundle_group,
            Bundle.status == "open",
            Bundle.archive_id.is_(None),
        )
        .limit(1)
    )
    bundle.status = "open"
    bundle.claimed_by = None
    bundle.claim_job_id = None
    bundle.claim_job_attempt = None
    bundle.scan_summary = prior["scan_summary"]
    if prior["archive_id"] is not None or other_accumulator is None:
        bundle.archive_id = prior["archive_id"]
        bundle.flushed_at = prior["flushed_at"]
    session.flush()


def _flush_bundle(
    session: Session,
    *,
    bundle_id: str,
    backends: Mapping[int, WritableStorageBackend],
    builder: ArchiveBuilder,
    key_epoch: str | None,
    deliverables_dir: Path | str | None,
    manifest_signer: ManifestSigner | None,
    tape_capacity_bytes: int | None,
    claim_state: dict[str, Any],
) -> FanoutResult:
    """Flush one open bundle, build each pool copy, and record catalog state.

    Every flush renders its build map from the bundle's own member rows (the
    flush-time catalog map of design-bundle-groups §4) and builds by map with
    ``--source-root /``. The map's digest column carries the catalog
    ``file_sha256`` of the staged bytes; rem's writer verifies the streamed
    payload against it, which IS the pre-write content check — no separate
    re-hash pass exists here by design.

    A rem failure that names a member (the map line for missing-source and
    size-drift, the archive path for the writer digest refusal) is caught
    inside this claim: the member is quarantined into a held funnel bundle,
    the map is re-rendered without it, and the build retries — an internal
    loop, never a re-entry into ``flush_bundle``. Non-member failures
    propagate as before.
    """
    if deliverables_dir is not None and manifest_signer is None:
        raise ManifestSigningError("deliverables_dir requires a manifest_signer")
    # noload: the member snapshot must be read AFTER the claim, never before.
    # Bundle.members is lazy="selectin", so an ordinary load would take the
    # very snapshot the claim exists to serialise.
    bundle = (
        session.scalars(
            select(Bundle).options(noload(Bundle.members)).where(Bundle.id == bundle_id)
        )
        .unique()
        .one()
    )
    if bundle.status not in {"open", "flushing"}:
        raise ArchiveFanoutError(f"bundle {bundle.id!r} is not open")
    if bundle.member_count == 0:
        raise ArchiveFanoutError(f"bundle {bundle.id!r} has no members")

    paths, timeout = _probe_configuration()
    point = commit_point_for(session)
    with point.window():
        healthy = probe_share(paths, timeout_s=timeout)
    if not healthy:
        error = ShareTransientError("share probe failed before flush claim")
        vars(error)["_sutradhara_share_unwell"] = True
        raise error
    # The writer slot was lent to the probe. Refresh only scalar eligibility;
    # the member snapshot must still follow the claim.
    session.refresh(bundle, attribute_names=["status", "member_count"])
    if bundle.status not in {"open", "flushing"}:
        raise ArchiveFanoutError(f"bundle {bundle.id!r} is not open")
    if bundle.member_count == 0:
        raise ArchiveFanoutError(f"bundle {bundle.id!r} has no members")

    # Scanning does not happen here at all: the member-grain scan contract
    # lives at enqueue-batch time (``sutradhara.archive_enqueue``), per
    # (class, source tree root) — ``--map`` conflicts with ``--rules``, and a
    # single-file scan would match rules against the bare basename.
    #
    # Fan-out targets come from the bundle's frozen group_basis, in basis
    # order (§2/§5) — never from a member class's live policy and never from a
    # representative-class hop.
    targets = bundle_group_targets(session, bundle, backends, key_epoch=key_epoch)
    try:
        preflight_seal_keys(targets, builder)
    except SealKeyUnavailable as exc:
        guidance = (
            "supply --key-epoch on sutra archive bundle flush or sutra archive bundle sweep, "
            "or -p key_epoch= on a bundle-sweep job"
        )
        raise SealKeyUnavailable(exc.reason, f"{exc}; {guidance}") from exc

    with bundle_work_dir(f"sutradhara-bundle-{bundle.id}-") as raw:
        work_dir = Path(raw)
        # §8 preflight: the flush materialises the bundle once per pool target.
        # Skip-and-alarm BEFORE anything is mutated — the claim, the archive_id
        # mint and the status transition all sit after it, so a short work dir
        # leaves the bundle exactly as it found it (and un-claimed).
        required_bytes = bundle.total_bytes * max(len(targets), 1)
        if any(
            target.representation == Representation.REM_ENCRYPT_V1.value for _, target in targets
        ):
            # Aggregate only: the member snapshot must still follow the claim.
            member_count, largest_member = session.execute(
                select(func.count(BundleMember.id), func.max(BundleMember.size_bytes)).where(
                    BundleMember.bundle_id == bundle.id
                )
            ).one()
            required_bytes += (
                bundle.total_bytes
                + bundle.total_bytes // 100
                + (member_count + 2) * REM_OBJECT_CHUNK_SIZE
                + (largest_member or 0)
            )
        _preflight_flush_work_dir(
            work_dir,
            bundle_id=bundle.id,
            required_bytes=required_bytes,
            target_count=len(targets),
        )
        # The claim comes FIRST, ahead of the member load: round 3 showed a
        # claim taken after the snapshot lets an appender slip a member into a
        # sealing bundle, silently unmaterialised. Claim and snapshot commit
        # together at the build window; flush_bundle owns failure cleanup.
        prior_claim = dict(
            archive_id=bundle.archive_id,
            flushed_at=bundle.flushed_at,
            scan_summary=bundle.scan_summary,
        )
        claim_token = claim_bundle_for_flush(session, bundle)
        claim_state.update(
            prior_claim,
            token=claim_token,
            claim_job=(bundle.claim_job_id, bundle.claim_job_attempt),
        )
        if bundle.archive_id is None:
            bundle.archive_id = f"archive-{bundle.id}"
        # The claim is taken; ``bundle.members`` may now be loaded normally.
        # The flush's own snapshot is ``_member_rows_for_flush``; this
        # collection serves the consumers that want *current* membership —
        # the customer manifest and the build-exclusion recorder, both of
        # which must see a quarantine move.
        session.expire(bundle, ["members"])

        quarantine: Bundle | None = None
        attempt = 0
        max_attempts: int | None = None
        while True:
            member_rows = _member_rows_for_flush(session, bundle)
            if not member_rows:
                _unclaim_failed_flush(session, bundle, claim_state)
                with commit_point_for(session).window():
                    pass
                raise ArchiveFanoutError(
                    f"bundle {bundle.id!r} has no members left to flush; all were quarantined"
                )
            if max_attempts is None:
                # Each retry quarantines exactly one member, so the loop is
                # bounded by the claimed snapshot's member count.
                max_attempts = len(member_rows)
            if tape_capacity_bytes is not None:
                for row in member_rows:
                    if row.size_bytes > tape_capacity_bytes:
                        raise BundleOversize(
                            f"member {row.member_path!r} exceeds tape capacity; "
                            "# TODO: oversize split"
                        )
            # C3 (P4): member identity is validated HERE — once, before any
            # physical write, for every representation. See the function's
            # docstring for why this cannot live in the per-target
            # artifact_validator slot.
            validate_submission_member_identity(session, member_rows)
            members = _member_inputs_for_flush(session, member_rows)
            # §8 work-dir hygiene: each quarantine retry gets its own
            # subdirectory. Reusing per-target dirs across attempts leaves an
            # earlier attempt's artifact in place, and a target that built then
            # failed transiently on the backend write would meet its own stale
            # `--out already exists` on the retry.
            attempt_dir = work_dir / f"attempt-{attempt}"
            attempt_dir.mkdir()
            try:
                # Rendering is inside the try because a member whose source
                # path is not UTF-8 encodable is a member verdict, and the
                # quarantine loop below is what moves it out of the way.
                map_text = _render_flush_map(session, members, member_rows=member_rows)
                # Strict: the renderer has already rejected every member the
                # map could not carry, so a surviving surrogate is a hole in
                # that check and must fail loudly rather than reach rem, whose
                # --map loader is strict UTF-8 over the whole file.
                map_bytes = map_text.encode("utf-8")
                map_path = attempt_dir / f"{bundle.id}.map.tsv"
                map_path.write_bytes(map_bytes)
                map_digest = hashlib.sha256(map_bytes).hexdigest()
                bundle.scan_summary = {
                    "mode": "map",
                    "map_sha256": map_digest,
                    "member_count": len(member_rows),
                }
                (
                    copy_ids,
                    _transient_failures,
                    _write_failures,
                    manifest_receipt,
                ) = _fan_out_targets(
                    session,
                    bundle=bundle,
                    targets=targets,
                    members=members,
                    member_rows=member_rows,
                    builder=builder,
                    key_epoch=key_epoch,
                    work_dir=attempt_dir,
                    work_dir_root=work_dir,
                    map_path=map_path,
                    map_sha256=map_digest,
                    deliverables_dir=deliverables_dir,
                    manifest_signer=manifest_signer,
                )
            except Exception as failure:
                if isinstance(
                    failure, (AttemptSuperseded, AttemptBoundaryError)
                ) or is_sqlite_lock_error(failure):
                    raise
                transient = is_transient_share_error(failure)
                with point.window():
                    healthy = probe_share(paths, timeout_s=timeout)
                session.refresh(
                    bundle,
                    attribute_names=["status", "claimed_by", "claim_job_id", "claim_job_attempt"],
                )
                if (
                    bundle.status != "flushing"
                    or bundle.claimed_by != claim_token
                    or (bundle.claim_job_id, bundle.claim_job_attempt) != claim_state["claim_job"]
                ):
                    from sutradhara.archive_bundle import BundleClaimLost

                    raise BundleClaimLost(
                        f"bundle {bundle_id!r} lost its claim during share probe"
                    ) from failure
                if transient or not healthy:
                    error = ShareTransientError(str(failure))
                    if not healthy:
                        vars(error)["_sutradhara_share_unwell"] = True
                    raise error from failure
                if not isinstance(failure, _MemberBuildFailure):
                    raise
                if (
                    session.scalar(
                        select(BundleCopyWriteAttempt.id)
                        .where(BundleCopyWriteAttempt.bundle_id == bundle_id)
                        .limit(1)
                    )
                    is not None
                ):
                    raise ArchiveFanoutError(
                        f"cannot quarantine a member after a write attempt: {failure.message}"
                    ) from failure
                attempt += 1
                if attempt > max_attempts:  # pragma: no cover - structural bound
                    raise ArchiveFanoutError(
                        f"bundle {bundle.id!r} flush exceeded its quarantine bound"
                    ) from failure
                quarantine = _quarantine_member(
                    session,
                    bundle=bundle,
                    member_row=failure.member_row,
                    quarantine=quarantine,
                    message=failure.message,
                )
                continue
            break

    close_bundle(session, bundle, claim_token=claim_token)
    projection, failed_pools = _project_copy_problems(session, bundle_id)
    condition_message = None if projection is None else projection.message
    condition_reason = None if projection is None else projection.reason
    if projection is not None:
        record_observation(
            session,
            domain="bundle_copy",
            target_key=bundle_id,
            desired=True,
            observed_state=OBSERVED_MISSING,
            reason=projection.reason,
            message=projection.message,
        )
        record_condition(
            session,
            domain="bundle_copy",
            target_key=bundle_id,
            condition=projection.condition,
            reason=projection.reason,
            message=projection.message,
        )
        if _write_failures:
            emit_structured_event(
                "bundle_copy_post_write_failure",
                bundle_id=bundle_id,
                pools=[failure.pool_id for failure in _write_failures],
                message=(projection.message or "")[:500],
            )
    else:
        _record_bundle_copy_outbox(session, bundle.id)
    _schedule_bundle_copy_fast_path(session, bundle.id)
    set_committed_value(bundle, "members", _current_bundle_members(session, bundle_id))
    if _any_member_class_caches(session, bundle):
        enqueue_post_flush_hdcache_fills(session, bundle.id)
    return FanoutResult(
        bundle.id,
        tuple(copy_ids),
        manifest_receipt,
        partial=projection is not None,
        failed_pools=failed_pools,
        condition_reason=condition_reason,
        condition_message=condition_message,
    )


def _any_member_class_caches(session: Session, bundle: Bundle) -> bool:
    """Check the flushed batch's member classes for an enabled disk cache policy."""
    classes = {member.artifactclass for member in bundle.members}
    if not classes:
        return False
    configs = session.scalars(
        select(ArtifactClassPolicyRecord.hdcache_config).where(
            ArtifactClassPolicyRecord.artifactclass.in_(classes)
        )
    )
    return any(hdcache_policy_from_json(raw).enabled for raw in configs)


# The map route requires one containing root and a group bundle's sources are
# scattered by construction (submission data dirs, per-source staging dirs).
# The anchoring contract exists to bound hand-authored maps; a catalog-rendered
# map is not that case — the compensating control is rem's writer verifying
# every streamed payload against the map's digest column. (Design §4.)
_MAP_SOURCE_ROOT = Path("/")

# rem names the map *line* for missing-source and size-drift refusals
# (line 1 is the header, data rows start at line 2)...
_MAP_LINE_FAILURE = re.compile(r"^error: source map line ([0-9]+) ")
# ...and the archive path for the writer's streamed-digest refusal
# (remanence-format/src/writer.rs).
_WRITER_DIGEST_PREFIXES = (
    "error: write plaintext REM-OBJECT: invalid REM-OBJECT input: streamed data hash for ",
    "error: write encrypted REM-OBJECT: invalid REM-OBJECT input: streamed data hash for ",
    "error: invalid REM-OBJECT input: streamed data hash for ",
    "error: streamed data hash for ",
)


class _MemberBuildFailure(Exception):
    """Internal: a rem build failure identified one member row as the cause."""

    def __init__(self, member_row: BundleMember, message: str) -> None:
        super().__init__(message)
        self.member_row = member_row
        self.message = message


def _member_rows_for_flush(session: Session, bundle: Bundle) -> list[BundleMember]:
    """Return the bundle's member rows in map order (sorted by archive path).

    The sort is Python's, not SQL's, on purpose: design §4 gives sutradhara
    ownership of on-media member order, and a SQL ``ORDER BY`` would hand that
    order to whatever collation the database happens to be configured with —
    the same catalog could then lay members down in one order on SQLite and
    another on Postgres. Python compares by codepoint, everywhere.
    """
    rows = list(session.scalars(select(BundleMember).where(BundleMember.bundle_id == bundle.id)))
    return sorted(rows, key=lambda row: row.member_path)


def _render_flush_map(
    session: Session,
    members: Sequence[MemberInput],
    *,
    member_rows: Sequence[BundleMember] | None = None,
) -> str:
    """Render the flush-time catalog map for one build attempt.

    Rows arrive sorted by archive path (rem's own ``--inputs`` convention —
    sutradhara owns on-media member order now, so it is declared, not
    incidental). ``sha256`` is the catalog ``file_sha256`` — the digest of the
    staged bytes, which rem's writer verifies against the streamed payload.
    ``ingest_item_id`` prefers the original ID or submission linkage resolved
    by the caller. Only unresolved inputs use the legacy submission lookup
    by ``(archive_path, staged digest)``, or an empty column if none exists.
    Recorded IDs survive delivery prefixes and the naming ladder, including
    when a repair reads its bytes from another copy.

    ``member_rows`` is the flush's row snapshot, index-aligned with
    ``members``. When it is supplied a member the map cannot carry is reported
    as a ``_MemberBuildFailure`` against its row, so the flush's quarantine
    loop moves that one member aside and the rest of the bundle still builds.
    Without it (the bundle-repair rebuild path, which has no quarantine loop)
    the same condition raises a plain, named ``ArchiveFanoutError``.
    """
    for index, member in enumerate(members):
        _reject_unmappable_member(
            member,
            None if member_rows is None else member_rows[index],
        )
    unresolved = [member for member in members if member.ingest_item_id is None]
    ingest_ids = _submission_ingest_item_ids(session, unresolved) if unresolved else {}
    entries = [
        SourceMapEntry(
            archive_path=member.member_path,
            source_path=str(member.source_path),
            sha256=member.file_sha256,
            size_bytes=member.size_bytes,
            ingest_item_id=(
                member.ingest_item_id
                if member.ingest_item_id is not None
                else ingest_ids.get((member.member_path, member.file_sha256))
            ),
        )
        for member in members
    ]
    return render_source_map(entries)


def _reject_unmappable_member(
    member: MemberInput,
    member_row: BundleMember | None,
) -> None:
    """Refuse one member whose paths cannot survive the map's UTF-8 contract.

    rem parses the map with ``std::str::from_utf8`` over the WHOLE file
    (``remanence-cli/src/archive_map.rs``), so a single non-UTF-8-encodable
    byte rejects every row: the error names no map line and no archive path,
    ``_identify_member_failure`` cannot attribute it, and one odd filename
    kills a whole multi-class bundle — precisely what the quarantine loop
    exists to prevent. This is a live case, not a hypothetical: members whose
    source path is not UTF-8 encodable carry it as
    ``source_metadata['source_path_bytes_hex']`` (``archive_bundle.py``,
    ``archive_submission.py``) and ``_member_source_path`` surrogate-decodes
    it back.

    The member is quarantined rather than rescued. Rescuing it would mean
    republishing the bytes under a UTF-8-safe name in the flush work dir, and
    a hardlink only works within one filesystem — across the staging/work-dir
    boundary that degrades to a full copy of a possibly very large member, at
    flush time, to paper over a filename the operator should see. A
    non-UTF-8 filename is a data-hygiene fact worth surfacing; the split hold
    surfaces it while the rest of the bundle reaches media.
    """
    for label, value in (
        ("source_path", str(member.source_path)),
        ("member_path", member.member_path),
    ):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            message = (
                f"member {member.member_path!r} has a {label} that is not UTF-8 "
                f"encodable ({os.fsencode(value)!r}); rem's --map loader is "
                f"strict UTF-8 over the whole file, so this row would reject "
                f"the entire map"
            )
            if member_row is None:
                raise ArchiveFanoutError(message) from None
            raise _MemberBuildFailure(member_row, message) from None


def validate_submission_member_identity(
    session: Session,
    member_rows: Sequence[BundleMember],
) -> None:
    """Assert every submission-linked member row still matches its source map.

    This is the pre-write identity gate (design §4, P4 gate condition C3). It
    runs **once per flush attempt, before any build and before any physical
    write, for every representation** — which is why it lives here and not in
    a per-target artifact hook. The old per-submission ``artifact_validator``
    early-returned for representations outside the REM-OBJECT family, and
    basis-ordered fan-out sorts a D2 shelf pool first, so an identity mismatch
    was caught only after the shelf write and left a media-only orphan.

    The check is catalog-grain and representation-blind: for every member the
    submission convergence recorded a linkage for, the ``SubmissionMember`` row
    must still exist and still agree on content hash, staged digest, size, and
    the ``ingest_item_id`` the map render will carry. Members with no
    submission linkage are **co-residents** — intake enqueues, other bundles'
    material — and are tolerated by construction: a group bundle holds whatever
    the group accumulated.
    """
    linked: dict[int, BundleMember] = {}
    for row in member_rows:
        for _submission_id, member_id in submission_links(row.source_metadata):
            linked[member_id] = row
    if not linked:
        return
    found = {
        record.id: record
        for record in session.scalars(
            select(SubmissionMember).where(SubmissionMember.id.in_(linked))
        )
    }
    for member_id, row in sorted(linked.items()):
        record = found.get(member_id)
        if record is None:
            raise ArchiveFanoutError(
                f"bundle member {row.member_path!r} names submission member "
                f"{member_id}, which is not in the catalog"
            )
        if row.logical_asset_hash != record.sha256:
            raise ArchiveFanoutError(
                f"bundle member {row.member_path!r} has logical hash "
                f"{row.logical_asset_hash.hex()}, but submission member "
                f"{member_id} records {record.sha256.hex()}"
            )
        if row.file_sha256 != record.sha256:
            raise ArchiveFanoutError(
                f"bundle member {row.member_path!r} has staged digest "
                f"{row.file_sha256.hex()}, but submission member {member_id} "
                f"records {record.sha256.hex()}"
            )
        if row.size_bytes != record.size_bytes:
            raise ArchiveFanoutError(
                f"bundle member {row.member_path!r} has size {row.size_bytes}, "
                f"but submission member {member_id} records {record.size_bytes}"
            )
        if record.ingest_item_id is None:
            raise ArchiveFanoutError(
                f"submission member {member_id} ({row.member_path!r}) has no "
                "ingest_item_id to cross-check"
            )


def validate_built_members(
    target: PoolTarget,
    artifact: BuildArtifact,
    members: Sequence[MemberInput],
) -> None:
    """Assert one built artifact carries exactly the members the map asked for.

    Runs for **every** representation, and — since ``_fan_out_targets`` builds
    and validates all targets before writing any — always before any physical
    write. Scope stated honestly: for ``D2TAR_RAW`` the artifact is assembled
    by our own ``_build_d2_tar`` from these same inputs, so the comparison is
    near-tautological there; the load-bearing checks on that leg are
    ``validate_submission_member_identity`` before the build and the readback
    verify after the write. For the REM-OBJECT family the artifact comes back from
    rem, and this is where a builder that mis-associated a member surfaces.
    """
    expected = {member.member_path: member for member in members}
    seen: set[str] = set()
    for built in artifact.members:
        member = expected.get(built.member_path)
        if member is None:
            raise ArchiveFanoutError(
                f"archive build for pool {target.pool_id!r} returned unexpected "
                f"member {built.member_path!r}"
            )
        seen.add(built.member_path)
        if built.logical_asset_hash != member.logical_asset_hash:
            raise ArchiveFanoutError(
                f"archive build member {built.member_path!r} has logical hash "
                f"{built.logical_asset_hash.hex()}, expected "
                f"{member.logical_asset_hash.hex()}"
            )
        if built.file_sha256 != member.file_sha256:
            raise ArchiveFanoutError(
                f"archive build member {built.member_path!r} has sha256 "
                f"{built.file_sha256.hex()}, expected {member.file_sha256.hex()}"
            )
        if built.size_bytes != member.size_bytes:
            raise ArchiveFanoutError(
                f"archive build member {built.member_path!r} has size "
                f"{built.size_bytes}, expected {member.size_bytes}"
            )
        # A builder that reports no lineage at all is tolerated (rem's report
        # may omit the column); one that reports a *different* lineage is the
        # mis-association this check exists to catch.
        if member.ingest_item_id is not None and built.ingest_item_id not in {
            None,
            str(member.ingest_item_id),
        }:
            raise ArchiveFanoutError(
                f"archive build member {built.member_path!r} echoed ingest_item_id "
                f"{built.ingest_item_id!r}, expected {member.ingest_item_id!r}"
            )
    missing = sorted(set(expected) - seen)
    if missing:
        raise ArchiveFanoutError(
            f"archive build for pool {target.pool_id!r} omitted members: {missing!r}"
        )


def _submission_ingest_item_ids(
    session: Session,
    members: Sequence[MemberInput],
) -> dict[tuple[str, bytes], int]:
    """Map (archive path, staged digest) to ingest_item_id via SubmissionMember."""
    digests = {member.file_sha256 for member in members}
    if not digests:
        return {}
    wanted = {(member.member_path, member.file_sha256) for member in members}
    resolved: dict[tuple[str, bytes], int] = {}
    rows = session.execute(
        select(
            SubmissionMember.archive_path,
            SubmissionMember.sha256,
            SubmissionMember.ingest_item_id,
        )
        .where(SubmissionMember.sha256.in_(digests))
        .order_by(SubmissionMember.id)
    )
    for archive_path, sha256, ingest_item_id in rows:
        key = (archive_path, sha256)
        if key in wanted and ingest_item_id is not None:
            # Later submissions win deterministically (rows ordered by id).
            resolved[key] = ingest_item_id
    return resolved


def _preflight_flush_work_dir(
    work_dir: Path,
    *,
    bundle_id: str,
    required_bytes: int,
    target_count: int,
    operation: str = "flush",
) -> None:
    """Raise on insufficient scratch space before the caller starts its work."""
    stats = os.statvfs(work_dir)
    available = stats.f_bavail * stats.f_frsize
    if available < required_bytes:
        emit_structured_event(
            "bundle_flush_preflight_short",
            bundle_id=bundle_id,
            required_bytes=required_bytes,
            available_bytes=available,
            target_count=target_count,
            work_dir=str(work_dir),
        )
        raise FlushPreflightShort(
            f"bundle {bundle_id!r} {operation} skipped: work dir has {available} bytes free, "
            f"needs {required_bytes} ({target_count} targets)"
        )


def _fan_out_targets(
    session: Session,
    *,
    bundle: Bundle,
    targets: Sequence[tuple[WritableStorageBackend, PoolTarget]],
    members: Sequence[MemberInput],
    member_rows: Sequence[BundleMember],
    builder: ArchiveBuilder,
    key_epoch: str | None,
    work_dir: Path,
    work_dir_root: Path | None = None,
    map_path: Path,
    map_sha256: str,
    deliverables_dir: Path | str | None,
    manifest_signer: ManifestSigner | None,
) -> tuple[list[int], list[TransientPoolFanoutError], list[PoolWriteFailure], str | None]:
    """Build and validate EVERY target, then write them.

    The two phases are separate on purpose (design §4, C3): with build and
    write interleaved per target, an identity defect on the second
    representation was only caught after the first representation's bytes were
    already on media — a media-only orphan. Every artifact is now built and
    checked against the flush's member snapshot before the first
    ``write_object_to_pool``, so an identity failure costs nothing physical.

    The phase split is free on disk: the work dir already holds one artifact
    per target for the life of the flush (each target owns a subdirectory) and
    ``_preflight_flush_work_dir`` already reserves ``bundle x targets``.

    Resume resolves previous attempts first and builds only untouched targets.
    A member failure permits quarantine only before any attempt exists.
    Ordinary write failures become per-pool outcomes; worker control errors
    propagate. The flush seals placed copies and projects the whole ledger.
    """
    prepared: list[tuple[WritableStorageBackend, PoolTarget, Path, BuildArtifact]] = []
    point = commit_point_for(session)
    bundle_id = bundle.id
    source_roots = _original_source_checks(session, member_rows, members)
    pool_ids = progress_pool_ids(bundle)
    fresh_targets = []
    resolved_copy_ids = []
    write_failures: list[PoolWriteFailure] = []
    for index, (backend, target) in enumerate(targets):
        attempts = identity_attempts(
            session, bundle_id=bundle_id, pool_id=target.pool_id, generation=0
        )
        if not attempts:
            fresh_targets.append((backend, target))
            continue
        resolved_copy = None
        problem = None
        needs_resolution = any(outcome is None for _, outcome in attempts)
        if needs_resolution:
            target_dir = work_dir / f"resolve-{index:02d}-{_pool_slug(target.pool_id)}"
            target_dir.mkdir(exist_ok=True)
            with bind_copy_progress(work_dir_root, target.pool_id, pool_ids):
                resolved_copy, problem, may_rebuild = resolve_identity(
                    session,
                    bundle_id=bundle_id,
                    target=target,
                    backend=backend,
                    builder=builder,
                    work_dir=target_dir,
                )
            if may_rebuild:
                problem = _copy_problem(
                    target.pool_id,
                    "post-write-pool-failure",
                    "existing copy failed read-back and requires repair",
                    blocked=True,
                )
        else:
            landed = [row for row, outcome in attempts if outcome == "landed"]
            if landed:
                copy_id = session.scalars(
                    select(BundleCopyWriteResolution.copy_id).where(
                        BundleCopyWriteResolution.attempt_id == landed[-1].id,
                        BundleCopyWriteResolution.outcome == "landed",
                    )
                ).one()
                resolved_copy = session.get(Copy, copy_id)
                if resolved_copy is None:
                    raise RuntimeError(f"landed attempt {landed[-1].id} has no copy")
                if resolved_copy.health != CopyHealth.OK:
                    problem = _copy_problem(
                        target.pool_id,
                        "post-write-pool-failure",
                        f"landed copy {resolved_copy.id} is {resolved_copy.health}",
                        blocked=True,
                    )
        if needs_resolution or resolved_copy is not None:
            _remember_copy_problem(session, bundle_id, target.pool_id, problem)
        if resolved_copy is not None:
            resolved_copy_ids.append(resolved_copy.id)
        if problem is not None and problem.reason == "post-write-pool-failure":
            write_failures.append(
                PoolWriteFailure(
                    target.pool_id, target.backend_name, ArchiveFanoutError(problem.message)
                )
            )
    # The transient value preserves the builder interface without lazy loads.
    build_bundle = Bundle(id=bundle.id)
    source_checks = source_roots if fresh_targets else []
    try:
        with point.window():
            for member, row, root in source_checks:
                try:
                    _check_original_source(member, root)
                except (FileNotFoundError, NotADirectoryError) as exc:
                    raise _MemberBuildFailure(row, str(exc)) from exc
            for index, (backend, target) in enumerate(fresh_targets):
                target_dir = work_dir / f"target-{index:02d}-{_pool_slug(target.pool_id)}"
                target_dir.mkdir(exist_ok=True)
                artifact = _build_for_target(
                    bundle=build_bundle,
                    members=members,
                    target=target,
                    builder=builder,
                    key_epoch=key_epoch,
                    work_dir=target_dir,
                    map_path=map_path,
                    source_root=_MAP_SOURCE_ROOT,
                    map_sha256=map_sha256,
                )
                validate_built_members(target, artifact, members)
                prepared.append((backend, target, target_dir, artifact))
    except (AttemptSuperseded, AttemptBoundaryError):
        raise
    except RuntimeError as exc:
        diagnostic, raw_stderr = _build_failure_diagnostic(exc)
        member_row = _identify_member_failure(diagnostic, member_rows, raw_stderr=raw_stderr)
        if member_row is not None:
            raise _MemberBuildFailure(member_row, str(exc)) from exc
        raise

    copy_ids: list[int] = resolved_copy_ids
    transient_failures: list[TransientPoolFanoutError] = []
    manifest_receipt: str | None = None
    for backend, target, target_dir, artifact in prepared:
        copy: Copy | None = None
        try:
            with bind_copy_progress(work_dir_root, target.pool_id, pool_ids):
                copy = write_bundle_copy_for_pool(
                    session,
                    bundle=bundle,
                    target=target,
                    artifact=artifact,
                    builder=builder,
                    backend=backend,
                    work_dir=target_dir,
                )
        except TransientPoolFanoutError as exc:
            transient_failures.append(exc)
            continue
        except PoolWriteFailure as exc:
            write_failures.append(exc)
        except ArchiveFanoutError as exc:
            _remember_copy_problem(
                session,
                bundle_id,
                target.pool_id,
                _copy_problem(target.pool_id, "post-write-pool-failure", str(exc), blocked=True),
            )
            write_failures.append(PoolWriteFailure(target.pool_id, target.backend_name, exc))
        except Exception as exc:
            if isinstance(
                exc, (AttemptSuperseded, AttemptBoundaryError, IntegrityError)
            ) or is_sqlite_lock_error(exc):
                raise
            _remember_copy_problem(
                session,
                bundle_id,
                target.pool_id,
                _copy_problem(target.pool_id, "write-unresolved", str(exc)),
            )
            transient_failures.append(
                TransientPoolFanoutError(target.pool_id, target.backend_name, exc)
            )
        else:
            copy_ids.append(copy.id)
            with session.begin_nested():
                _record_build_exclusions(session, bundle=bundle, artifact=artifact)
                if (
                    deliverables_dir is not None
                    and artifact.manifest_path is not None
                    and manifest_receipt is None
                    and Representation(target.representation)
                    in {Representation.REM_OBJECT_V1, Representation.REM_ENCRYPT_V1}
                ):
                    set_committed_value(
                        bundle, "members", _current_bundle_members(session, bundle_id)
                    )
                    manifest_receipt = str(
                        emit_customer_manifest(
                            bundle=bundle,
                            manifest_path=artifact.manifest_path,
                            destination_dir=Path(deliverables_dir),
                            signer=manifest_signer,
                        )
                    )
                    bundle.customer_manifest_path = manifest_receipt
    return copy_ids, transient_failures, write_failures, manifest_receipt


def _pool_slug(pool_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "-", pool_id) or "pool"


def _identify_member_failure(
    message: str,
    member_rows: Sequence[BundleMember],
    *,
    raw_stderr: bool = False,
) -> BundleMember | None:
    """Attribute only diagnostics that uniquely identify one member in map order."""
    if raw_stderr:
        # REM emits one error record. A resolved pathname can contain LF even
        # though its supplied map spelling cannot. Refuse multiline records:
        # neither a continuation nor a conflicting second record is a safe ID.
        message = message.rstrip("\n")
        if "\n" in message:
            return None
    identified = set()
    for line in message.split("\n"):
        if not raw_stderr:
            line = line.removeprefix("rem archive build failed: ")
            if not line.startswith("error: "):
                line = "error: " + line
        match = _MAP_LINE_FAILURE.match(line)
        if match is not None:
            # Header is line 1; data line N is sorted row index N - 2.
            index = int(match.group(1)) - 2
            if not 0 <= index < len(member_rows):
                return None
            identified.add(index)
            continue
        for prefix in _WRITER_DIGEST_PREFIXES:
            if not line.startswith(prefix):
                continue
            # Match the entire diagnostic: neither delimiters inside a name
            # nor a diagnostic phrase inside another error can nominate a row.
            candidates = {
                index
                for index, row in enumerate(member_rows)
                if line == f"{prefix}{row.member_path} does not match spec"
            }
            if len(candidates) != 1:
                return None
            identified.update(candidates)
            break
    return member_rows[identified.pop()] if len(identified) == 1 else None


def _quarantine_member(
    session: Session,
    *,
    bundle: Bundle,
    member_row: BundleMember,
    quarantine: Bundle | None,
    message: str,
) -> Bundle:
    """Move one failed member into the flush's held quarantine bundle.

    The quarantine bundle is minted funnel-style — ``archive_id`` set at
    creation — so it never sits ``open`` under the group fingerprint and
    cannot collide with the one-open-accumulator partial index or be adopted.
    The member row and its staging-transform rows move by direct UPDATE, and
    both bundles' counters move atomically (design §4, hold-split mechanics).
    """
    if quarantine is None:
        stamp = dt.datetime.now(dt.UTC)
        quarantine_id = f"bundle-{uuid.uuid4().hex}"
        quarantine = Bundle(
            id=quarantine_id,
            bundle_group=bundle.bundle_group,
            group_basis=bundle.group_basis,
            status="held",
            target_bytes=bundle.target_bytes,
            max_age_seconds=bundle.max_age_seconds,
            archive_id=f"archive-{quarantine_id}",
            opened_at=stamp,
            held_at=stamp,
            review_summary={"quarantined_members": []},
        )
        session.add(quarantine)
        session.flush()
    session.execute(
        update(BundleMember).where(BundleMember.id == member_row.id).values(bundle_id=quarantine.id)
    )
    session.execute(
        update(StagingTransform)
        .where(StagingTransform.bundle_member_id == member_row.id)
        .values(bundle_id=quarantine.id)
    )
    session.execute(
        update(Bundle)
        .where(Bundle.id == bundle.id)
        .values(
            total_bytes=Bundle.total_bytes - member_row.size_bytes,
            member_count=Bundle.member_count - 1,
        )
    )
    session.execute(
        update(Bundle)
        .where(Bundle.id == quarantine.id)
        .values(
            total_bytes=Bundle.total_bytes + member_row.size_bytes,
            member_count=Bundle.member_count + 1,
        )
    )
    summary = dict(quarantine.review_summary or {})
    quarantined = list(summary.get("quarantined_members", []))
    quarantined.append(
        {
            "member_path": member_row.member_path,
            "artifactclass": member_row.artifactclass,
            "reason": message[:500],
        }
    )
    summary["quarantined_members"] = quarantined
    quarantine.review_summary = summary
    emit_structured_event(
        "bundle_member_quarantined",
        bundle_id=bundle.id,
        quarantine_bundle_id=quarantine.id,
        member_path=member_row.member_path,
        artifactclass=member_row.artifactclass,
        reason=message[:500],
    )
    # Flush pending ORM state BEFORE expiring: expire() discards unflushed
    # changes on the instance, and the flush's own status/claim writes must
    # not be lost to the counter refresh.
    session.flush()
    session.expire(member_row)
    session.expire(bundle)
    session.expire(quarantine, ["total_bytes", "member_count"])
    return quarantine


def _record_bundle_copy_outbox(session: Session, bundle_id: str) -> None:
    record_observation(
        session,
        domain="bundle_copy",
        target_key=bundle_id,
        desired=True,
        observed_state=OBSERVED_MISSING,
        reason="durability-unverified",
        message="bundle fan-out committed copies; post-commit durability check pending",
    )


def _schedule_bundle_copy_fast_path(session: Session, bundle_id: str) -> None:
    pending = session.info.setdefault(BUNDLE_COPY_FAST_PATH_KEY, set())
    pending.add(bundle_id)


@event.listens_for(Session, "after_commit")
def _run_bundle_copy_fast_path(session: Session) -> None:
    if "attempt_boundary" in session.info:
        return
    if session.in_nested_transaction():
        return
    bundle_ids = session.info.pop(BUNDLE_COPY_FAST_PATH_KEY, set())
    if not bundle_ids:
        return
    try:
        bind = session.get_bind()
        if hasattr(bind, "engine"):
            bind = bind.engine
        with Session(bind=bind, future=True) as fast_session:
            from sutradhara.jobs.reconcilers import bundle_copy

            for bundle_id in sorted(bundle_ids):
                bundle_copy.refresh_condition(fast_session, str(bundle_id))
            fast_session.commit()
    except Exception:
        LOGGER.exception(
            "bundle_copy_fast_path_failed",
            extra={"bundle_ids": sorted(str(bundle_id) for bundle_id in bundle_ids)},
        )


def build_bundle_copy_for_pool(
    session: Session,
    *,
    bundle: Bundle,
    target: PoolTarget,
    member_sources: Sequence[MemberInput],
    builder: ArchiveBuilder,
    backend: WritableStorageBackend,
    key_epoch: str | None,
    work_dir: Path,
    map_path: Path | None = None,
    source_root: Path | None = None,
    map_sha256: str | None = None,
) -> Copy:
    """Build, validate, write, verify, and record one pool's bundle copy.

    This primitive records the bundle ``Copy`` plus its ``AssetLocator`` and
    ``BlobRoot`` rows only. Bundle lifecycle, customer manifests, and
    ``ExclusionRecord`` rows stay with ``flush_bundle``. When the caller does
    not hand in a map (the bundle-repair rebuild path), one is rendered here
    from ``member_sources`` — every REM-OBJECT build goes through the map route.

    ``flush_bundle`` does not use this composed form: it builds and validates
    every target first, then writes them, so no representation's bytes reach
    media before every representation has been checked. Single-target callers
    (bundle repair) get the same guarantee from the composition here.
    """

    point = commit_point_for(session)
    build_bundle = Bundle(id=bundle.id)
    if map_path is None:
        ordered = sorted(member_sources, key=lambda member: member.member_path)
        map_text = _render_flush_map(session, ordered)
        map_bytes = map_text.encode("utf-8")
        map_path = work_dir / f"{bundle.id}.map.tsv"
        map_path.write_bytes(map_bytes)
        map_sha256 = hashlib.sha256(map_bytes).hexdigest()
        source_root = _MAP_SOURCE_ROOT
        member_sources = ordered
    with point.window():
        artifact = _build_for_target(
            bundle=build_bundle,
            members=member_sources,
            target=target,
            builder=builder,
            key_epoch=key_epoch,
            work_dir=work_dir,
            # The map route retires build-time rules entirely: `--map` conflicts
            # with `--rules`, and the member-grain scan already ran at enqueue
            # under each class's own ruleset. No bundle-level ruleset is derived
            # here — there is no honest one for a multi-class group bundle.
            ruleset="",
            map_path=map_path,
            source_root=source_root,
            map_sha256=map_sha256,
        )
        validate_built_members(target, artifact, member_sources)
    return write_bundle_copy_for_pool(
        session,
        bundle=bundle,
        target=target,
        artifact=artifact,
        builder=builder,
        backend=backend,
        work_dir=work_dir,
    )


def write_bundle_copy_for_pool(
    session: Session,
    *,
    bundle: Bundle,
    target: PoolTarget,
    artifact: BuildArtifact,
    builder: ArchiveBuilder,
    backend: WritableStorageBackend,
    work_dir: Path,
) -> Copy:
    """Record an attempt, commit it, then write or resolve within one window."""
    commit_point_for(session)
    bundle_id = bundle.id
    _, job_id, job_attempt, issued_by = _copy_run(session)
    with session.begin_nested():
        attempt = record_attempt(
            session,
            bundle_id=bundle_id,
            pool_id=target.pool_id,
            backend_id=target.backend_id,
            generation=0,
            object_name=artifact.artifact_path.name,
            digest=artifact.stored_digest,
            size_bytes=artifact.artifact_path.stat().st_size,
            member_layout=_artifact_layout(artifact),
            recipient_epochs=list(artifact.recipient_epochs),
            job_id=job_id,
            job_attempt=job_attempt,
            issued_by=issued_by,
        )
    copy, problem, _ = resolve_identity(
        session,
        bundle_id=bundle_id,
        target=target,
        backend=backend,
        builder=builder,
        work_dir=work_dir,
        write_artifact=artifact,
        write_attempt_id=attempt.id,
    )
    _remember_copy_problem(session, bundle_id, target.pool_id, problem)
    if problem is not None:
        cause = ArchiveFanoutError(problem.message)
        if problem.condition == CONDITION_BLOCKED:
            raise PoolWriteFailure(target.pool_id, target.backend_name, cause)
        raise TransientPoolFanoutError(target.pool_id, target.backend_name, cause)
    if copy is None:
        raise RuntimeError(
            f"write resolution for pool {target.pool_id!r} returned no copy or problem"
        )
    return copy


def emit_customer_manifest(
    *,
    bundle: Bundle,
    manifest_path: Path,
    destination_dir: Path,
    signer: ManifestSigner | None,
) -> Path:
    """Wrap rem's manifest with an archive id, timestamp, and keyed signature.

    The receipt is member-grain (§5): each member entry carries its own
    ``artifactclass``, ``stored_member_name`` carries any disambiguation tag,
    and ``member_name`` is the logical name — two co-resident same-named
    members share a ``member_name`` and are distinguished by
    ``stored_member_name``, so the receipt is not misread as a duplicate.
    """
    if signer is None:
        raise ManifestSigningError("customer manifest requires a keyed signer")
    destination_dir.mkdir(parents=True, exist_ok=True)
    source = _read_json(manifest_path)
    archive_id = bundle.archive_id or f"archive-{bundle.id}"
    payload = {
        "archive_id": archive_id,
        "bundle_id": bundle.id,
        "member_classes": sorted({member.artifactclass for member in bundle.members}),
        "issued_at": dt.datetime.now(dt.UTC).isoformat(),
        "manifest": source,
        "members": _customer_manifest_members(bundle),
        "exclusion_summary": bundle.scan_summary.get("exclusions", [])
        if bundle.scan_summary
        else [],
    }
    payload["signature"] = signer.sign(payload)
    destination = destination_dir / f"{archive_id}.manifest.json"
    destination.write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n")
    bundle.archive_id = archive_id
    return destination


def _current_bundle_members(session: Session, bundle_id: str) -> list[BundleMember]:
    """Read current membership and transforms between windows, ignoring sticky noload."""
    return list(
        session.scalars(
            select(BundleMember)
            .where(BundleMember.bundle_id == bundle_id)
            .options(selectinload(BundleMember.transforms))
            .execution_options(populate_existing=True)
            .order_by(BundleMember.member_path, BundleMember.id)
        )
    )


def _customer_manifest_members(bundle: Bundle) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for member in sorted(bundle.members, key=lambda item: item.member_path):
        metadata = member.source_metadata or {}
        logical_name = metadata.get("logical_path")
        if not isinstance(logical_name, str) or not logical_name:
            logical_name = member.member_path
        transforms = sorted(member.transforms, key=lambda item: item.step_order)
        entries.append(
            {
                "member_name": logical_name,
                "stored_member_name": member.member_path,
                "artifactclass": member.artifactclass,
                "logical_sha256": member.logical_asset_hash.hex(),
                "stored_sha256": member.file_sha256.hex(),
                "transforms": [transform.kind for transform in transforms],
                "pfr_original": not any(
                    transform.kind == "zstd-file-v1" for transform in transforms
                ),
            }
        )
    return entries


def _build_for_target(
    *,
    bundle: Bundle,
    members: Sequence[MemberInput],
    target: PoolTarget,
    builder: ArchiveBuilder,
    key_epoch: str | None,
    work_dir: Path,
    ruleset: str = "",
    map_path: Path | None = None,
    source_root: Path | None = None,
    map_sha256: str | None = None,
) -> BuildArtifact:
    representation = Representation(target.representation)
    if representation is Representation.D2TAR_RAW:
        # D2TAR_RAW stays map-blind by design (§4): _build_d2_tar tars the
        # staged sources directly and carries only the post-write readback
        # check, so a legacy-pool leg pays one wasted write on a bad source,
        # never silent corruption. The map's pre-write digest check is the
        # REM-OBJECT writer's.
        return _build_d2_tar(bundle, members, work_dir)
    return builder.build(
        bundle=bundle,
        members=members,
        representation=representation,
        ruleset=ruleset,
        key_epoch=key_epoch if representation is Representation.REM_ENCRYPT_V1 else None,
        work_dir=work_dir,
        map_path=map_path,
        source_root=source_root,
        map_sha256=map_sha256,
    )


def preflight_seal_keys(
    targets: Sequence[tuple[WritableStorageBackend, PoolTarget]],
    builder: ArchiveBuilder,
) -> None:
    """Check sealed destinations before a flush claim or any repair source read."""

    sealed = [
        target
        for _, target in targets
        if target.representation == Representation.REM_ENCRYPT_V1.value
    ]
    checked: set[str] = set()
    for target in sealed:
        key_epoch = target.key_epoch
        pools = sorted(item.pool_id for item in sealed if item.key_epoch == key_epoch)
        if key_epoch is None:
            raise SealKeyUnavailable(
                "key-epoch-missing", f"encrypted pools {pools}: key-epoch-missing"
            )
        if key_epoch in checked:
            continue
        try:
            assert_key_epoch_domain(key_epoch, KEY_DOMAIN_ARCHIVE, context=f"pools {pools}")
            if isinstance(builder, RemArchiveBuilder):
                builder.seal_recipients(key_epoch)
        except (ValueError, SealKeyUnavailable) as exc:
            raise SealKeyUnavailable(
                "key-epoch-unusable",
                f"encrypted pools {pools}: key-epoch-unusable: {exc}",
            ) from exc
        checked.add(key_epoch)


def _copy_storage_metadata(
    representation: str,
    *,
    recipient_epochs: Sequence[str],
    stored_size_bytes: int,
) -> dict[str, Any]:
    metadata: dict[str, Any] = {
        "representation": representation,
        "stored_size_bytes": stored_size_bytes,
    }
    if representation in {
        Representation.REM_OBJECT_V1.value,
        Representation.REM_ENCRYPT_V1.value,
    }:
        metadata["chunk_size"] = REM_OBJECT_CHUNK_SIZE
    if representation == Representation.REM_ENCRYPT_V1.value:
        if not recipient_epochs:
            raise ArchiveFanoutError("encrypted archive artifact is missing recipient epochs")
        metadata["recipient_epochs"] = list(recipient_epochs)
    return metadata


def _build_d2_tar(
    bundle: Bundle,
    members: Sequence[MemberInput],
    work_dir: Path,
) -> BuildArtifact:
    tar_path = work_dir / f"{bundle.id}-d2tar-raw.tar"
    with tarfile.open(tar_path, "w") as tar:
        for member in members:
            tar.add(member.source_path, arcname=member.member_path, recursive=False)
    built_members: list[BuiltMember] = []
    with tarfile.open(tar_path, "r") as tar:
        for member in members:
            info = tar.getmember(member.member_path)
            built_members.append(
                BuiltMember(
                    logical_asset_hash=member.logical_asset_hash,
                    member_path=member.member_path,
                    size_bytes=member.size_bytes,
                    file_sha256=member.file_sha256,
                    native_locator={
                        "member_path": member.member_path,
                        "block_range": [info.offset_data, info.offset_data + info.size],
                        "size_bytes": info.size,
                    },
                    # Carried through so the built-member check reads the same
                    # lineage column on every representation, not just REM-OBJECT.
                    ingest_item_id=(
                        None if member.ingest_item_id is None else str(member.ingest_item_id)
                    ),
                )
            )
    manifest_path = work_dir / f"{bundle.id}-d2tar-raw.manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "format": "d2tar-raw",
                "bundle_id": bundle.id,
                "members": [
                    {
                        "path": member.member_path,
                        "sha256": member.file_sha256.hex(),
                        "size_bytes": member.size_bytes,
                    }
                    for member in built_members
                ],
            },
            sort_keys=True,
            indent=2,
        )
        + "\n"
    )
    return BuildArtifact(
        artifact_path=tar_path,
        stored_digest=_sha256_file(tar_path),
        members=tuple(built_members),
        manifest_path=manifest_path,
    )


def _record_build_locators_and_roots(
    session: Session,
    *,
    bundle: Bundle,
    target: PoolTarget,
    copy_id: int,
    artifact: BuildArtifact,
) -> None:
    for member in artifact.members:
        record_asset_locator(
            session,
            logical_asset_hash=member.logical_asset_hash,
            pool_id=target.pool_id,
            native_locator=member.native_locator,
            representation=target.representation,
            copy_id=copy_id,
            bundle_id=bundle.id,
            member_path=member.member_path,
        )
    for root in artifact.blob_roots:
        record_blob_root(
            session,
            bundle_id=bundle.id,
            copy_id=copy_id,
            pool_id=target.pool_id,
            root_path=root.root_path,
            native_locator=root.native_locator,
            archive_id=bundle.archive_id,
        )


def _record_build_exclusions(
    session: Session,
    *,
    bundle: Bundle,
    artifact: BuildArtifact,
) -> None:
    """Record build exclusions with member-sourced class and ruleset (§5).

    An exclusion whose path matches a member row exactly is a per-asset
    exclusion: it records the member's class, that class's ruleset, and the
    member's logical hash (joined through members by hash — the Sony-split
    duplicate resolves to its own class's row). A cluster exclusion with no
    matching member keys to the bundle's sole member class where one exists;
    a multi-class bundle records it classless — the producing class is not
    recoverable from the build artifact, and P2's enqueue-time scan keys
    these by (class, root) scan identity instead.
    """
    members = _current_bundle_members(session, bundle.id)
    members_by_path = {member.member_path: member for member in members}
    classes = sorted({member.artifactclass for member in members})
    sole_class = classes[0] if len(classes) == 1 else None
    rulesets: dict[str, str | None] = {}

    def _ruleset_for(artifactclass: str | None) -> str | None:
        if not artifactclass:
            return None
        if artifactclass not in rulesets:
            policy = session.get(ArtifactClassPolicyRecord, artifactclass)
            rulesets[artifactclass] = None if policy is None else (policy.ruleset or None)
        return rulesets[artifactclass]

    for exclusion in artifact.exclusions:
        member = members_by_path.get(exclusion.path) if exclusion.count <= 1 else None
        artifactclass = member.artifactclass if member is not None else sole_class
        record_exclusion(
            session,
            bundle_id=bundle.id,
            artifactclass=artifactclass or "",
            logical_asset_hash=None if member is None else member.logical_asset_hash,
            path=exclusion.path,
            reason=exclusion.reason,
            count=exclusion.count,
            bytes_total=exclusion.bytes_total,
            ruleset_name=_ruleset_for(artifactclass),
            detail=exclusion.detail,
        )


def _verification_member_size(member: BuiltMember) -> int:
    """Parse the same locator size used by the member restore primitive."""
    value = member.native_locator.get("size_bytes")
    if value is None:
        raise ValueError("asset locator is missing size_bytes")
    size = int(value)
    if size < 0:
        raise ValueError(f"invalid size_bytes {value!r}")
    return size


class _ObservedMember:
    """A member's bounded hash state and its object-relative payload interval."""

    def __init__(self, member: BuiltMember) -> None:
        self.member = member
        self.size = _verification_member_size(member)
        # Empty files have no payload interval, including no base to range-check.
        self.base = member_byte_base(member.native_locator) if self.size else 0
        self.digest = hashlib.sha256()
        self.received = 0


class _CopyReadbackObserver:
    """Record one verify pass without raising; validate only measured results.

    Plaintext chunks feed sorted member intervals without retaining the object.
    An encrypted pass instead spools ciphertext to one local extraction source.
    """

    def __init__(
        self, members: Sequence[BuiltMember] = (), *, sink: BinaryIO | None = None
    ) -> None:
        self.total = 0
        self.contiguous = True
        self.sink = sink
        self.write_error: OSError | None = None
        self.member_error: Exception | None = None
        self.members: list[_ObservedMember] = []
        try:
            self.members = [_ObservedMember(member) for member in members]
        except (ArchiveRestoreError, ValueError, TypeError) as exc:
            self.member_error = exc
        self.ranges = sorted(
            (member for member in self.members if member.size), key=lambda member: member.base
        )
        self.index = 0

    def __call__(self, offset: int, chunk: bytes) -> None:
        self.contiguous = self.contiguous and offset == self.total
        self.total += len(chunk)
        if self.sink is not None and self.write_error is None:
            try:
                self.sink.write(chunk)
            except OSError as exc:
                self.write_error = exc
        if not self.contiguous:
            return
        end = offset + len(chunk)
        while self.index < len(self.ranges):
            member = self.ranges[self.index]
            if member.base >= end:
                break
            member_end = member.base + member.size
            left, right = max(offset, member.base), min(end, member_end)
            if left < right:
                member.digest.update(memoryview(chunk)[left - offset : right - offset])
                member.received += right - left
            if member_end > end:
                break
            self.index += 1

    def validate(self, storage_metadata: Mapping[str, Any]) -> None:
        """Refuse malformed observations, intervals, lengths, or member digests."""
        if not self.contiguous:
            raise ArchiveFanoutError("backend verify observation is not contiguous")
        expected_size = storage_metadata.get("stored_size_bytes")
        if "stored_size_bytes" in storage_metadata and self.total != expected_size:
            raise ArchiveFanoutError(
                f"backend verify observed {self.total} bytes, expected {expected_size}"
            )
        if self.member_error is not None:
            raise ArchiveFanoutError(str(self.member_error)) from self.member_error
        previous_end = 0
        for member in self.ranges:
            end = member.base + member.size
            if member.base < previous_end or end > self.total:
                raise ArchiveFanoutError(
                    f"member verification range overlaps or exceeds object for "
                    f"{member.member.member_path!r}: [{member.base}, {end})"
                )
            previous_end = end
        for member in self.members:
            if member.received != member.size:
                raise ArchiveFanoutError(
                    f"member verification received {member.received} bytes for "
                    f"{member.member.member_path!r}, expected {member.size}"
                )
            _check_member_digest(member.member, member.digest.digest())


def _check_member_digest(member: BuiltMember, digest: bytes) -> None:
    """Compare plaintext read-back evidence without manufacturing adapter provenance."""
    if digest != member.file_sha256:
        raise ArchiveFanoutError(
            f"member verification failed for {member.member_path!r}: "
            f"{digest.hex()} != {member.file_sha256.hex()}"
        )


def _verify_members_from_copy(
    *,
    backend: WritableStorageBackend,
    copy_locator: dict[str, Any],
    members: Sequence[BuiltMember],
    representation: Representation,
    storage_metadata: Mapping[str, Any],
    builder: ArchiveBuilder,
    work_dir: Path,
) -> VerifyResult:
    """Observe REM copies once; retain the member reader for other representations."""
    has_offsets = any("offset" in member.native_locator for member in members)
    if not has_offsets and representation is Representation.REM_ENCRYPT_V1:
        return _verify_encrypted_members_from_copy(
            backend=backend,
            copy_locator=copy_locator,
            members=members,
            representation=representation,
            storage_metadata=storage_metadata,
            builder=builder,
            work_dir=work_dir,
        )
    observer = (
        _CopyReadbackObserver(members)
        if not has_offsets and representation is Representation.REM_OBJECT_V1
        else None
    )
    result = (
        backend.verify(copy_locator, observe=observer)
        if observer is not None
        else backend.verify(copy_locator)
    )
    if not result.ok:
        return result
    if result.measured and observer is not None:
        observer.validate(storage_metadata)
        return result
    for member in members:
        data = _verified_member_bytes(
            backend=backend,
            copy_locator=copy_locator,
            member=member,
            representation=representation,
            storage_metadata=storage_metadata,
            work_dir=work_dir,
        )
        _check_member_digest(member, hashlib.sha256(data).digest())
    return result


def _verify_encrypted_members_from_copy(
    *,
    backend: WritableStorageBackend,
    copy_locator: dict[str, Any],
    members: Sequence[BuiltMember],
    representation: Representation,
    storage_metadata: Mapping[str, Any],
    builder: ArchiveBuilder,
    work_dir: Path,
) -> VerifyResult:
    """Keep one ciphertext read-back file and at most one extracted member on disk."""
    object_path = work_dir / "verify-copy.rem-object"
    try:
        sink = object_path.open("wb")
        observer = _CopyReadbackObserver(sink=sink)
        try:
            result = backend.verify(copy_locator, observe=observer)
        finally:
            try:
                sink.close()
            except OSError as exc:
                if observer.write_error is None:
                    observer.write_error = exc
        if not result.ok:
            return result
        if observer.write_error is not None:
            raise observer.write_error
        if result.measured:
            observer.validate(storage_metadata)
        else:
            # Unmeasured observations prove nothing; replace them with one fetch.
            size = storage_metadata.get("stored_size_bytes")
            if isinstance(size, int) and size >= 0:
                try:
                    _copy_backend_range_to_path(backend, copy_locator, 0, size, object_path)
                except ArchiveRestoreError as exc:
                    raise ArchiveFanoutError(str(exc)) from exc
            else:
                object_path.write_bytes(backend.read_range(copy_locator, ByteRange(0, 0)))
        extract = getattr(builder, "extract_member_from_path", None)
        for member in members:
            try:
                member_size = _verification_member_size(member)
            except (ValueError, TypeError) as exc:
                raise ArchiveFanoutError(str(exc)) from exc
            if member_size == 0:
                digest = hashlib.sha256(b"").digest()
            else:
                if extract is None:
                    raise ArchiveFanoutError(
                        f"member verification for {representation.value!r} requires builder support"
                    )
                with extract(
                    object_path=object_path,
                    member=member,
                    representation=representation,
                    storage_metadata=storage_metadata,
                    work_dir=work_dir,
                ) as restored:
                    digest = _sha256_file(restored)
            _check_member_digest(member, digest)
        return result
    finally:
        unwinding = sys.exc_info()[0] is not None
        try:
            object_path.unlink(missing_ok=True)
        except Exception:
            if not unwinding:
                raise
            LOGGER.warning("Failed to remove verification object %s", object_path, exc_info=True)


def _verified_member_bytes(
    *,
    backend: WritableStorageBackend,
    copy_locator: dict[str, Any],
    member: BuiltMember,
    representation: Representation,
    storage_metadata: Mapping[str, Any],
    work_dir: Path,
) -> bytes:
    """Preserve the member-reader route for offset, tar, and unmeasured plain copies."""
    try:
        return read_member_bytes(
            backend,
            _ReadCopyView(
                native_locator=dict(copy_locator),
                storage_metadata=dict(storage_metadata),
            ),
            _ReadAssetLocatorView(
                representation=representation.value,
                native_locator=dict(member.native_locator),
                member_path=member.member_path,
            ),
            work_dir=work_dir,
        )
    except ArchiveRestoreError as exc:
        raise ArchiveFanoutError(str(exc)) from exc


def _member_input(
    member: BundleMember,
    *,
    ingest_item_id: int | None = None,
) -> MemberInput:
    source_path = _member_source_path(member)
    if source_path is None:
        raise ArchiveFanoutError(
            f"bundle member {member.id} has no source_path; cannot materialize"
        )
    return MemberInput(
        logical_asset_hash=member.logical_asset_hash,
        member_path=member.member_path,
        source_path=source_path,
        size_bytes=member.size_bytes,
        file_sha256=member.file_sha256,
        ingest_item_id=ingest_item_id,
    )


def _original_source_checks(
    session: Session,
    member_rows: Sequence[BundleMember],
    members: Sequence[MemberInput],
) -> list[tuple[MemberInput, BundleMember, str | None]]:
    """Snapshot recorded original roots under the writer without filesystem access."""
    checks = []
    original_ids = {
        value
        for row in member_rows
        if type(value := (row.source_metadata or {}).get("ingest_item_id")) is int
    }
    if original_ids:
        originals = {
            identifier: metadata
            for identifier, metadata in session.execute(
                select(IngestItem.id, IngestItem.item_metadata)
                .join(Intake, Intake.intake_id == IngestItem.intake_id)
                .where(IngestItem.id.in_(original_ids), Intake.handover_team_root.is_not(None))
            )
        }
        for row, member in zip(member_rows, members, strict=True):
            recorded_id = (row.source_metadata or {}).get("ingest_item_id")
            if type(recorded_id) is not int or recorded_id not in originals:
                continue
            root = (originals[recorded_id] or {}).get("payload_root")
            checks.append((member, row, root if isinstance(root, str) else None))
    return checks


def _check_original_source(member: MemberInput, root: str | None) -> None:
    """Check confinement outside the writer; strict resolution must preserve filesystem EIO."""
    if root is None or not member.source_path.resolve(strict=True).is_relative_to(
        Path(root).resolve(strict=True)
    ):
        raise ArchiveFanoutError(
            f"original member {member.member_path!r} escapes its recorded payload root"
        )


def _member_inputs_for_flush(
    session: Session,
    member_rows: Sequence[BundleMember],
) -> list[MemberInput]:
    """Build inputs with recorded original IDs and submission lineage resolved once.

    Recorded original IDs take precedence and must agree with any explicit
    submission linkage. Missing original IDs retain the submission path;
    neither path infers original identity from matching content or names.
    """
    resolved = _resolved_member_lineage(session, member_rows)
    return [_member_input(row, ingest_item_id=resolved.get(row.id)) for row in member_rows]


def _resolved_member_lineage(
    session: Session, member_rows: Sequence[BundleMember]
) -> dict[int, int]:
    """Resolve the same explicit/submission identity for flush and both repair sources."""
    linked = {
        member_id: row
        for row in member_rows
        for _submission_id, member_id in submission_links(row.source_metadata)
    }
    lineage: dict[int, int] = {}
    if linked:
        lineage = {
            record.id: record.ingest_item_id
            for record in session.scalars(
                select(SubmissionMember).where(SubmissionMember.id.in_(linked))
            )
            if record.ingest_item_id is not None
        }
    resolved: dict[int, int] = {}
    for member_id, row in linked.items():
        if member_id in lineage:
            resolved[row.id] = lineage[member_id]
    for row in member_rows:
        recorded = (row.source_metadata or {}).get("ingest_item_id")
        if type(recorded) is not int:
            continue
        if any(
            lineage[member_id] != recorded
            for _, member_id in submission_links(row.source_metadata)
            if member_id in lineage
        ):
            raise ArchiveFanoutError(f"member {row.member_path!r} has conflicting explicit lineage")
        resolved[row.id] = recorded
    return resolved


def _member_source_path(member: BundleMember) -> Path | None:
    if member.source_path is not None:
        return Path(member.source_path)
    metadata = member.source_metadata or {}
    raw_hex = metadata.get("source_path_bytes_hex")
    if isinstance(raw_hex, str) and raw_hex:
        try:
            return Path(os.fsdecode(bytes.fromhex(raw_hex)))
        except ValueError as exc:
            raise ArchiveFanoutError(
                f"bundle member {member.id} has invalid source_path_bytes_hex"
            ) from exc
    return None


def _scan_from_json(raw: dict[str, Any]) -> ConformanceScan:
    clusters = tuple(_cluster_from_json(item) for item in raw.get("clusters", []))
    exclusions = tuple(_cluster_from_json(item) for item in raw.get("exclusions", []))
    return ConformanceScan(clusters=clusters, exclusions=exclusions)


def _normalized_rem_scan_report(report: dict[str, Any]) -> dict[str, Any]:
    scan = report.get("scan")
    if not isinstance(scan, dict):
        return report
    normalized = dict(report)
    normalized["clusters"] = scan.get("clusters", normalized.get("clusters", []))
    normalized["exclusions"] = scan.get("exclusions", normalized.get("exclusions", []))
    return normalized


def _cluster_from_json(raw: object) -> DeviationCluster:
    if not isinstance(raw, dict):
        raise ArchiveFanoutError("scan cluster must be an object")
    samples = raw.get("samples", [])
    bytes_value = raw.get("bytes_total")
    if bytes_value is None:
        bytes_value = raw.get("bytes", 0)
    return DeviationCluster(
        prefix=str(raw.get("prefix", "")),
        reason=str(raw.get("reason", "unknown")),
        count=int(raw.get("count", 0)),
        bytes_total=int(str(bytes_value)),
        samples=tuple(str(sample) for sample in samples if isinstance(sample, str)),
        proposed_default=(
            None if raw.get("proposed_default") is None else str(raw.get("proposed_default"))
        ),
    )


def _cluster_json(cluster: DeviationCluster) -> dict[str, Any]:
    return {
        "prefix": cluster.prefix,
        "reason": cluster.reason,
        "count": cluster.count,
        "bytes_total": cluster.bytes_total,
        "samples": list(cluster.samples),
        "proposed_default": cluster.proposed_default,
    }


def _normalized_rem_build_report(report: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(report)
    if normalized.get("members"):
        return normalized
    files = normalized.get("files")
    if isinstance(files, list):
        members: list[dict[str, Any]] = []
        for item in files:
            if not isinstance(item, dict):
                continue
            path = item.get("path")
            if not isinstance(path, str):
                continue
            members.append(
                {
                    "path": path,
                    "size_bytes": item.get("size_bytes"),
                    "sha256": item.get("file_sha256") or item.get("sha256"),
                    "first_chunk_lba": item.get("first_chunk_lba"),
                    "ingest_item_id": item.get("ingest_item_id"),
                }
            )
        normalized["members"] = members
    return normalized


def _members_from_manifest(
    manifest: dict[str, Any],
    inputs: Sequence[MemberInput],
) -> Sequence[BuiltMember]:
    """Join manifest locators to source-owned member identity facts."""

    by_path = {member.member_path: member for member in inputs}
    if len(by_path) != len(inputs):
        raise ArchiveFanoutError("archive inputs contain duplicate member paths")
    raw_members = manifest.get("members", [])
    if not isinstance(raw_members, list) or not raw_members:
        raise ArchiveFanoutError("rem manifest did not include member locators")
    built: list[BuiltMember] = []
    seen: set[str] = set()
    for item in raw_members:
        if not isinstance(item, dict):
            raise ArchiveFanoutError("rem manifest member must be an object")
        raw_path = item.get("path") or item.get("member_path")
        if not isinstance(raw_path, str) or not raw_path:
            raise ArchiveFanoutError("rem manifest member is missing its path")
        path = raw_path
        if path not in by_path:
            raise ArchiveFanoutError(f"rem manifest returned unknown member path {path!r}")
        if path in seen:
            raise ArchiveFanoutError(f"rem manifest duplicated member path {path!r}")
        seen.add(path)
        source = by_path[path]
        reported_size = item.get("size_bytes")
        if reported_size != source.size_bytes:
            raise ArchiveFanoutError(
                f"rem manifest resized member {path!r}: {reported_size!r} != {source.size_bytes}"
            )
        reported_sha256 = item.get("sha256")
        try:
            reported_digest = bytes.fromhex(reported_sha256)
        except (TypeError, ValueError):
            raise ArchiveFanoutError(
                f"rem manifest returned invalid file_sha256 for member {path!r}"
            ) from None
        if reported_digest != source.file_sha256:
            raise ArchiveFanoutError(f"rem manifest rehashed member {path!r}")
        first_chunk_lba: int | None
        try:
            if source.size_bytes == 0:
                if item.get("first_chunk_lba") is not None:
                    raise ValueError
                first_chunk_lba = None
            else:
                first_chunk_lba = int(item.get("first_chunk_lba", 0))
        except (TypeError, ValueError):
            raise ArchiveFanoutError(
                f"rem manifest returned invalid first_chunk_lba for member {path!r}"
            ) from None
        built.append(
            BuiltMember(
                logical_asset_hash=source.logical_asset_hash,
                member_path=source.member_path,
                size_bytes=source.size_bytes,
                file_sha256=source.file_sha256,
                native_locator={
                    "member_path": source.member_path,
                    "first_chunk_lba": first_chunk_lba,
                    "size_bytes": source.size_bytes,
                },
                ingest_item_id=(
                    None if item.get("ingest_item_id") is None else str(item.get("ingest_item_id"))
                ),
            )
        )
    omitted = sorted(by_path.keys() - seen)
    if omitted:
        raise ArchiveFanoutError(f"rem manifest omitted member paths: {omitted!r}")
    return built


def _blob_roots_from_manifest(manifest: dict[str, Any]) -> Sequence[BuiltBlobRoot]:
    roots = []
    for item in manifest.get("blob_roots", []):
        if isinstance(item, dict):
            roots.append(
                BuiltBlobRoot(
                    root_path=str(item.get("root_path", "")),
                    native_locator=dict(item.get("native_locator", item)),
                )
            )
    return roots


def _exclusions_from_manifest(manifest: dict[str, Any]) -> Sequence[BuiltExclusion]:
    exclusions = []
    for item in manifest.get("exclusions", []):
        if isinstance(item, dict):
            exclusions.append(
                BuiltExclusion(
                    path=str(item.get("path", "")),
                    reason=str(item.get("reason", "excluded")),
                    count=int(item.get("count", 1)),
                    bytes_total=int(item.get("bytes_total", 0)),
                    detail=dict(item),
                )
            )
    return exclusions


def _read_json(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ArchiveFanoutError(f"{path} JSON root is not an object")
    return data


def _member_first_chunk_lba(locator: Mapping[str, Any]) -> int:
    try:
        return member_byte_base(locator) // REM_OBJECT_CHUNK_SIZE
    except ArchiveRestoreError as exc:
        raise ArchiveFanoutError(str(exc)) from exc


def _metadata_recipient_epochs(storage_metadata: Mapping[str, Any]) -> tuple[str, ...]:
    value = storage_metadata.get("recipient_epochs")
    if (
        not isinstance(value, list)
        or not value
        or any(not isinstance(epoch, str) or not epoch for epoch in value)
    ):
        raise ArchiveFanoutError("encrypted copy metadata has invalid recipient_epochs")
    if len(set(value)) != len(value):
        raise ArchiveFanoutError("encrypted copy metadata has duplicate recipient_epochs")
    return tuple(value)


def _single_restored_member(dest_dir: Path, member_path: str) -> Path:
    """Locate extracted output so its caller can hash it without loading it whole."""
    candidate = dest_dir / member_path
    if candidate.is_file():
        return candidate
    files = [path for path in dest_dir.rglob("*") if path.is_file()]
    if len(files) != 1:
        raise ArchiveFanoutError(
            f"rem member verification expected one file for {member_path!r}, found {len(files)}"
        )
    return files[0]


def _run_rem(cmd: Sequence[str]) -> None:
    result = run_managed(list(cmd), role="medium", capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise ArchiveFanoutError(
            f"rem command failed (exit {result.returncode}): "
            f"stdout={result.stdout.strip()[:500]!r} "
            f"stderr={result.stderr.strip()[:500]!r}"
        )


def _sha256_file(path: Path) -> bytes:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.digest()
