"""Enqueue-batch conformance scanning and accumulator routing.

Scanning left the build (design-bundle-groups §4): ``--map`` conflicts with
``--rules``, so the member-grain scan contract lands at enqueue-batch time.
The scan unit is one ``rem archive build --scan-only --rules`` per
(artifactclass, source tree root) — never per single file. Rules match paths
relative to the scan root; a single-file scan sees only the basename, which
silently disarms path-scoped exclusion rules (the round-4 inversion) and
would cost thousands of rem spawns per photo submission.

Verdicts recorded here:

- Exclusion clusters arrive as prefix clusters with no digests, and a
  never-ingested file has no ``LogicalAsset`` row to key to — cluster
  exclusion rows record with ``logical_asset_hash`` NULL, keyed by prefix
  plus the (class, root) scan identity. The per-asset hash column stays
  reserved for exclusions of ingested material.
- ``blob`` verdicts are recorded the same way and route the subtree to the
  cloud-blob funnel path (the subtree is withheld from the group
  accumulator); rule-driven blob-wrapping stays out of scope for group
  flushes. Routing here means exactly that — record the verdict, keep the
  subtree out of the accumulator, and name the funnel in the row and the
  event. It does not mint a blob object: today's ``cloud-blob`` job is
  whole-intake grain (``jobs/handlers/cloud_blob.py`` takes an intake id and
  a payload root, not a prefix), so a subtree-grain funnel job is its own
  piece of machinery and its own prompt.
"""

from __future__ import annotations

import json
import logging
import stat
import unicodedata
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from time import monotonic
from typing import Any

from sqlalchemy import and_, exists, func, or_, select, true, update
from sqlalchemy.orm import Session

from sutradhara.archive_bundle import MemberNamingError, _member_batch_scope, record_exclusion
from sutradhara.archive_fanout import (
    ConformanceScan,
    _normalized_rem_scan_report,
    _scan_from_json,
)
from sutradhara.artifactclass_policy import get_artifactclass_policy
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    ArtifactClassPool,
    AssetDerivation,
    Bundle,
    BundleMember,
    ExclusionRecord,
    IngestItem,
    Intake,
    Pool,
)
from sutradhara.catalog.types import IntakeStatus, RetentionState
from sutradhara.occurrence import obligated_member_name
from sutradhara.rem_archive_cli import run_rem_archive_scan
from sutradhara.staging import StagingHeld, stage_and_enqueue_artifact
from sutradhara.structured_logs import emit_structured_event
from sutradhara_receive.member_name import escape_member_name, unescape_member_name

BLOB_FUNNEL = "cloud-blob"
_EXCLUDE_REASON = "exclude-rule"
_BLOB_REASON = "blob-rule"
_LOGGER = logging.getLogger(__name__)
_PREPARED_VISITS = "sutradhara.held_enqueue.prepared_visits"
_PREPARED_SCAN = "sutradhara.held_enqueue.prepared_scan"
_MISSING_NAMES = "sutradhara.enqueue.missing_names"
_HELD_CHUNKS = "sutradhara.held_enqueue.chunks"
# Engineering time bound leaves room for tags and commit below SQLite's 30 s busy timeout.
_CHUNK_SECONDS = 5.0
# Engineering count bound also limits a fast writer's uninterrupted member work.
_CHUNK_MEMBERS = 1000


@dataclass
class _HeldChunks:
    """Detached visit inputs and remaining work; installed only by the held driver."""

    intake: Intake
    delivery_values: tuple[str | None, str | None, str | None]
    started: float
    added: int = 0
    configuration: list[list[tuple[Any, ...]]] | None = None
    originals: dict[int, tuple[Any, ...]] = field(default_factory=dict)
    pending: dict[int, tuple[str, EnqueueItem]] = field(default_factory=dict)


class _ChunkChanged(Exception):
    """A fresh catalogue read ended this visit without a refusal."""


def _chunk_configuration(session: Session) -> list[list[tuple[Any, ...]]]:
    """Read every configuration column without refreshing caller-held ORM objects."""
    return [
        [
            deepcopy(tuple(row))
            for row in session.execute(select(*table.c).order_by(*table.primary_key))
        ]
        for table in (
            ArtifactClassPolicyRecord.__table__,
            ArtifactClassPool.__table__,
            Pool.__table__,
        )
    ]


def _recheck_chunk(session: Session, chunks: _HeldChunks, intake: Intake | None) -> None:
    """Re-prove delivery, configuration, originals, then occupants under the new lock."""
    if (
        intake is None
        or intake.status != IntakeStatus.REGISTERED
        or intake.retention_state != RetentionState.HELD
        or intake.handover_team_root is None
        or (intake.handover_team_root, intake.manifest_path, intake.manifest_digest)
        != chunks.delivery_values
    ):
        raise _ChunkChanged("(a) delivery")
    chunks.intake = intake
    if _chunk_configuration(session) != chunks.configuration:
        raise _ChunkChanged("(b) configuration")
    originals = {
        row[0]: tuple(row[1:])
        for row in session.execute(
            select(
                IngestItem.id,
                IngestItem.artifactclass,
                IngestItem.logical_asset_hash,
                IngestItem.size_bytes,
                IngestItem.as_received_path,
                IngestItem.item_metadata,
            ).where(
                IngestItem.intake_id == intake.intake_id,
                ~exists().where(AssetDerivation.derived_item_id == IngestItem.id),
            )
        )
    }
    if originals.keys() != chunks.originals.keys() or any(
        originals[item_id] != chunks.originals[item_id] for item_id in chunks.pending
    ):
        raise _ChunkChanged("(c) originals")
    candidates = [
        [
            intake.intake_id,
            artifactclass,
            item.stored_archive_path,
            item.logical_asset_hash.hex().upper(),
            item_id,
        ]
        for item_id, (artifactclass, item) in chunks.pending.items()
    ]
    missing = set()
    for _, artifactclass, name, occupant_id in _unoccupied_originals(session, candidates):
        if occupant_id is not None:
            raise MemberNamingError(f"conflicting original occupant for {name!r}")
        missing.add((artifactclass, name))
    chunks.pending = {
        item_id: (artifactclass, item)
        for item_id, (artifactclass, item) in chunks.pending.items()
        if (artifactclass, item.stored_archive_path) in missing
    }


def _commit_chunk(session: Session, chunks: _HeldChunks) -> set[tuple[str, str]]:
    """Publish tags with the prefix, reacquire, then return fresh one-use name proofs."""
    from sutradhara.delivery_bag import _append_delivery_tags

    identifier = chunks.intake.intake_id
    _append_delivery_tags(session, chunks.intake)
    session.commit()
    chunks.started = monotonic()
    intake = _refresh_delivery(session, identifier)
    _recheck_chunk(session, chunks, intake)
    chunks.added = 0
    return {
        (artifactclass, item.stored_archive_path) for artifactclass, item in chunks.pending.values()
    }


@dataclass
class _PreparedVisit:
    """One speculative visit; results are consumed only at their original operation."""

    root_inputs: tuple[str | None, bool] | None = None
    root_result: Path | Exception | None = None
    source_error: Exception | None = None
    scan_inputs: tuple[str, Path, str | None, str | Path | None] | None = None
    scan_result: dict[str, Any] | Exception | None = None
    root_used: bool = False
    scan_used: bool = False
    scan_started: bool = False
    locked_scan: bool = False
    reasons: set[str] = field(default_factory=set)


def _resolve_scan_root(intake_id: str, manifest_path: str | None, obligated: bool) -> Path:
    """Resolve and check the root, retaining the original errors and their order."""
    if not manifest_path:
        raise ArchiveEnqueueError(
            f"intake {intake_id!r} has no manifest_path; cannot derive the scan root"
        )
    raw_scan_root = Path(manifest_path).parent / "data"
    try:
        scan_root = raw_scan_root.resolve(strict=obligated)
        directory = stat.S_ISDIR(scan_root.stat().st_mode) if obligated else scan_root.is_dir()
    except (FileNotFoundError, NotADirectoryError) as exc:
        # Preserve the full legacy display path, including resolved aliases,
        # for missing/non-directory roots. Other I/O faults must stop the pass.
        scan_root = _missing_root_display(raw_scan_root) if obligated else raw_scan_root.resolve()
        raise ArchiveEnqueueError(
            f"intake {intake_id!r} scan root is missing: {scan_root}"
        ) from exc
    if not directory:
        raise ArchiveEnqueueError(f"intake {intake_id!r} scan root is missing: {scan_root}")
    return scan_root


def _prepare_held_visit(session: Session, intake_id: str) -> _PreparedVisit:
    """Read columns only, then speculate on root resolution and the first class scan.

    The held loop exhausts its selection and has fresh-session production
    callers. Direct intake/batch callers may own read cursors and never enter
    here. Never flush, commit or roll back caller work to permit preparation.
    """
    prepared = _PreparedVisit()
    if session.new or session.dirty or session.deleted:
        prepared.reasons.add("preparation skipped: pending session work")
        return prepared
    driver = session.connection().connection.driver_connection
    if driver is None or driver.in_transaction:
        prepared.reasons.add("preparation skipped: driver transaction")
        return prepared
    try:
        row = session.execute(
            select(Intake.manifest_path, Intake.handover_team_root).where(
                Intake.intake_id == intake_id
            )
        ).one_or_none()
    except Exception as exc:
        prepared.reasons.add(f"preparation read miss: intake ({type(exc).__name__})")
        return prepared
    if row is None:
        prepared.reasons.add("preparation read miss: intake")
        return prepared
    manifest_path, team_root = row
    obligated = team_root is not None
    prepared.root_inputs = (manifest_path, obligated)
    try:
        root = _resolve_scan_root(intake_id, manifest_path, obligated)
    except Exception as exc:
        prepared.root_result = exc
        return prepared
    prepared.root_result = root
    try:
        classes = session.scalars(
            select(IngestItem.artifactclass)
            .where(
                IngestItem.intake_id == intake_id,
                ~exists().where(AssetDerivation.derived_item_id == IngestItem.id)
                if obligated
                else true(),
            )
            .distinct()
            .order_by(IngestItem.artifactclass)
        ).all()
    except Exception as exc:
        prepared.reasons.add(f"preparation read miss: originals classes ({type(exc).__name__})")
        return prepared
    if not classes:
        prepared.reasons.add("preparation read miss: originals classes")
        return prepared
    artifactclass = classes[0]
    try:
        policy = session.execute(
            select(ArtifactClassPolicyRecord.ruleset).where(
                ArtifactClassPolicyRecord.artifactclass == artifactclass
            )
        ).one_or_none()
    except Exception as exc:
        prepared.reasons.add(f"preparation read miss: ruleset ({type(exc).__name__})")
        return prepared
    if policy is None:
        prepared.reasons.add("preparation read miss: ruleset")
        return prepared
    ruleset = policy[0]
    if obligated:
        # A speculative scan also visits the entire tree. Check every class
        # first, without loading or refreshing any caller-held ORM objects.
        try:
            originals = session.execute(
                select(IngestItem.id, IngestItem.item_metadata, IngestItem.as_received_path)
                .where(
                    IngestItem.intake_id == intake_id,
                    ~exists().where(AssetDerivation.derived_item_id == IngestItem.id),
                )
                .order_by(IngestItem.as_received_path)
            ).all()
        except Exception as exc:
            prepared.reasons.add(f"preparation read miss: originals ({type(exc).__name__})")
            return prepared
        if not originals:
            prepared.reasons.add("preparation read miss: originals")
            return prepared
        try:
            _validate_delivery_id(intake_id)
            for item_id, metadata, received in originals:
                metadata = metadata or {}
                member_path = _member_path(metadata, received)
                archive_path = obligated_member_name(intake_id, member_path)
                _original_source(intake_id, item_id, metadata, root, archive_path)
        except (ArchiveEnqueueError, MemberNamingError):
            # Only the fresh locked visit can refuse a delivery.
            return prepared
        except Exception as exc:
            # A second lookup could hide a one-shot filesystem failure.
            prepared.source_error = exc
            return prepared
    # enqueue_held_deliveries has no rem_bin argument; its call uses the default.
    prepared.scan_inputs = (artifactclass, root, ruleset, None)
    try:
        prepared.scan_result = run_rem_archive_scan(
            inputs=[root], ruleset=ruleset or None, rem_bin=None, failure_label="rem archive scan"
        )
    except Exception as exc:
        prepared.scan_result = exc
    return prepared


def _visit_scan(
    session: Session,
    artifactclass: str,
    root: Path,
    ruleset: str | None,
    rem_bin: str | Path | None,
) -> dict[str, Any]:
    """Consume only the visit's first scan when all recorded inputs still match."""
    prepared: _PreparedVisit | None = session.info.get(_PREPARED_SCAN)
    if prepared is not None:
        inputs = (artifactclass, root, ruleset, rem_bin)
        first = not prepared.scan_started
        prepared.scan_started = True
        if first and inputs == prepared.scan_inputs:
            prepared.scan_used = True
            if isinstance(prepared.scan_result, Exception):
                raise prepared.scan_result
            if prepared.scan_result is None:  # pragma: no cover - invariant
                raise RuntimeError("expected a prepared scan result")
            return prepared.scan_result
        prepared.locked_scan = True
        if not first:
            prepared.reasons.add(f"later class scan under lock: {artifactclass}")
        elif prepared.scan_inputs is not None:
            for name, old, current in zip(
                ("class", "scan_root", "ruleset", "rem_bin"),
                prepared.scan_inputs,
                inputs,
                strict=True,
            ):
                if old != current:
                    prepared.reasons.add(f"{name} differed")
        else:
            prepared.reasons.add("scan under lock: no prepared scan")
    return run_rem_archive_scan(
        inputs=[root], ruleset=ruleset or None, rem_bin=rem_bin, failure_label="rem archive scan"
    )


class ArchiveEnqueueError(Exception):
    """Base class for enqueue-batch failures."""

    refused_ids: tuple[str, ...] = ()


class BatchScanHeld(ArchiveEnqueueError):
    """A compliant-expect batch scan found deviations; nothing was enqueued."""

    def __init__(self, summary: dict[str, Any]) -> None:
        super().__init__("enqueue batch held for conformance review")
        self.summary = summary


@dataclass(frozen=True)
class EnqueueItem:
    """One candidate member of an enqueue batch.

    Two path roles, deliberately separate columns rather than one overloaded
    field. Collapsing them is the round-4 inversion in a second costume: a
    caller that puts an archive name in ``member_path`` (a bare basename for a
    nested file, say) makes ``_prefix_covers`` compare incomparable paths, so
    every path-scoped cluster verdict silently misses and the member is
    enqueued exactly as if the rule had never fired.

    - ``member_path`` is the unprefixed storage name. Generic callers use
      their scan-relative spelling here. Obligated originals retain receive's
      canonical spelling for metadata; rules use their recorded physical
      source relative to the scan root instead.
    - ``archive_path`` overrides the name stored inside the archive. ``None``
      means "the same as ``member_path``". Obligated intake originals instead
      supply the name returned by ``obligated_member_name``.
    """

    logical_asset_hash: bytes
    source_path: Path
    member_path: str  # unprefixed storage name, POSIX separators
    archive_path: str | None = None  # stored name override; None = member_path
    as_received_path: str | None = None
    size_bytes: int | None = None
    ingest_item_id: int | None = None

    @property
    def stored_archive_path(self) -> str:
        """The name this item is stored under inside the archive."""
        return self.archive_path or self.member_path


@dataclass(frozen=True)
class EnqueuedMember:
    """One member the batch actually enqueued."""

    member_path: str  # final recorded name (post naming-ladder)
    bundle_id: str  # the bundle the member landed in (accumulator or funnel)


@dataclass(frozen=True)
class BatchEnqueueResult:
    """Outcome of one (artifactclass, scan root) enqueue batch."""

    artifactclass: str
    scan_root: Path
    enqueued: tuple[EnqueuedMember, ...]
    excluded_prefixes: tuple[str, ...]
    blob_prefixes: tuple[str, ...]


def scan_enqueue_batch(
    session: Session,
    *,
    artifactclass: str,
    policy: ArtifactClassPolicyRecord,
    scan_root: Path | str,
    items: list[EnqueueItem],
    staging_root: Path | str,
    rem_bin: str | Path | None = None,
) -> BatchEnqueueResult:
    """Scan one (class, source tree root) once, then enqueue the batch.

    The scan runs over the TREE ROOT — never over individual files — so
    path-scoped rules see the same relative paths they were written against.
    """
    root = Path(scan_root)
    if not root.is_dir():
        raise ArchiveEnqueueError(f"scan root is not a directory: {root}")
    if not items:
        raise ArchiveEnqueueError(f"enqueue batch for {artifactclass!r} under {root} has no items")
    report = _visit_scan(session, artifactclass, root, policy.ruleset, rem_bin)
    scan = _scan_from_json(_normalized_rem_scan_report(report))
    if policy.expect == "compliant" and scan.has_deviations:
        # Refuse before anything lands. Holding the group accumulator would
        # gate other classes' durability on this class's review latency —
        # exactly what the hold-split exists to avoid.
        raise BatchScanHeld(scan.to_summary())

    rule_paths = _scan_rule_paths(session, root, items)
    excluded_prefixes = _record_verdict_clusters(
        session,
        scan=scan,
        artifactclass=artifactclass,
        ruleset_name=policy.ruleset or None,
        scan_root=root,
        items=items,
        reasons=_exclusion_clusters(scan),
        funnel=None,
        rule_paths=rule_paths,
    )
    blob_prefixes = _record_verdict_clusters(
        session,
        scan=scan,
        artifactclass=artifactclass,
        ruleset_name=policy.ruleset or None,
        scan_root=root,
        items=items,
        reasons=_blob_clusters(scan),
        funnel=BLOB_FUNNEL,
        rule_paths=rule_paths,
    )
    skip_prefixes = excluded_prefixes + blob_prefixes

    enqueued: list[EnqueuedMember] = []
    # Only intake's locked _missing_originals can supply these one-use proofs.
    missing = session.info.pop(_MISSING_NAMES, set())
    chunks: _HeldChunks | None = session.info.get(_HELD_CHUNKS)
    with ExitStack() as scopes:
        scopes.enter_context(_member_batch_scope(session, missing))
        for item in items:
            if chunks is not None:
                if item.ingest_item_id not in chunks.pending:
                    continue
                if chunks.configuration is None:
                    chunks.configuration = _chunk_configuration(session)
                chunks.pending.pop(item.ingest_item_id)
            if any(_prefix_covers(prefix, rule_paths[id(item)]) for prefix in skip_prefixes):
                continue
            staged = stage_and_enqueue_artifact(
                session,
                artifactclass=artifactclass,
                policy=policy,
                source_path=item.source_path,
                staging_root=staging_root,
                # The stored name, which is the scan-relative path unless the
                # caller explicitly overrode it. Rule matching uses rule_paths;
                # the canonical metadata below retains the registered spelling.
                member_path=item.stored_archive_path,
                registered_sha256=item.logical_asset_hash
                if item.ingest_item_id is not None
                else None,
                registered_size_bytes=item.size_bytes if item.ingest_item_id is not None else None,
                source_metadata=(
                    {
                        "as_received_path": item.as_received_path,
                        "received_member_path": item.member_path,
                        "ingest_item_id": item.ingest_item_id,
                    }
                    if item.ingest_item_id is not None
                    else None
                ),
            )
            if staged.logical_sha256 != item.logical_asset_hash:
                raise ArchiveEnqueueError(
                    f"source {item.source_path} hashes to {staged.logical_sha256.hex()}, "
                    f"expected {item.logical_asset_hash.hex()}"
                )
            if staged.bundle_id is None:  # pragma: no cover - enqueue always routes
                raise ArchiveEnqueueError(
                    f"staging did not report a bundle for {item.member_path!r}"
                )
            enqueued.append(
                EnqueuedMember(
                    member_path=staged.stored_member_path,
                    bundle_id=staged.bundle_id,
                )
            )
            if chunks is not None:
                chunks.added += 1
                if chunks.pending and (
                    chunks.added >= _CHUNK_MEMBERS or monotonic() - chunks.started >= _CHUNK_SECONDS
                ):
                    scopes.close()
                    missing = _commit_chunk(session, chunks)
                    scopes.enter_context(_member_batch_scope(session, missing))
    return BatchEnqueueResult(
        artifactclass=artifactclass,
        scan_root=root,
        enqueued=tuple(enqueued),
        excluded_prefixes=excluded_prefixes,
        blob_prefixes=blob_prefixes,
    )


def enqueue_intake_batch(
    session: Session,
    *,
    intake_id: str,
    staging_root: Path | str | None = None,
    rem_bin: str | Path | None = None,
) -> list[BatchEnqueueResult]:
    """Enqueue a registered intake's items, one scan per (class, tree root).

    The batch anchors on ``(IngestItem.artifactclass,
    Intake.manifest_path.parent/"data")`` — the same root shape the
    submission path derives (``archive_submission._source_root``).
    """
    prepared: _PreparedVisit | None = session.info.get(_PREPARED_VISITS, {}).pop(intake_id, None)
    intake = _refresh_delivery(session, intake_id)
    if intake is None:
        raise ArchiveEnqueueError(f"no intake {intake_id!r}")
    if intake.status != IntakeStatus.REGISTERED:
        raise ArchiveEnqueueError(
            f"intake {intake_id!r} is {intake.status!r}; only registered intakes enqueue"
        )
    obligated = intake.handover_team_root is not None
    if obligated:
        _validate_delivery_id(intake_id)
    root_inputs = (intake.manifest_path, obligated)
    if prepared is not None and prepared.root_inputs == root_inputs:
        prepared.root_used = True
        if isinstance(prepared.root_result, Exception):
            raise prepared.root_result
        if prepared.root_result is None:  # pragma: no cover - invariant
            raise RuntimeError("expected a prepared scan root")
        scan_root = prepared.root_result
    else:
        if prepared is not None and prepared.root_inputs is not None:
            for name, old, current in zip(
                ("manifest_path", "obligated"), prepared.root_inputs, root_inputs, strict=True
            ):
                if old != current:
                    prepared.reasons.add(f"{name} differed")
        scan_root = _resolve_scan_root(intake_id, intake.manifest_path, obligated)
    resolved_staging = (
        Path(staging_root) if staging_root is not None else scan_root.parent / ".sutradhara-stage"
    )

    items_by_class: dict[str, list[EnqueueItem]] = {}
    originals = list(
        session.scalars(
            select(IngestItem)
            .where(
                IngestItem.intake_id == intake_id,
                ~exists().where(AssetDerivation.derived_item_id == IngestItem.id)
                if obligated
                else true(),
            )
            .order_by(IngestItem.as_received_path)
            .execution_options(populate_existing=True)
        )
    )
    for item in originals:
        metadata = item.item_metadata or {}
        member_path = _member_path(metadata, item.as_received_path)
        archive_path = obligated_member_name(intake_id, member_path) if obligated else None
        source = scan_root / member_path
        if archive_path is not None:
            source = _original_source(intake_id, item.id, metadata, scan_root, archive_path)
        items_by_class.setdefault(item.artifactclass, []).append(
            EnqueueItem(
                logical_asset_hash=item.logical_asset_hash,
                source_path=source,
                member_path=member_path,
                archive_path=archive_path,
                as_received_path=item.as_received_path,
                size_bytes=item.size_bytes,
                ingest_item_id=item.id,
            )
        )
    if not items_by_class:
        raise ArchiveEnqueueError(f"intake {intake_id!r} has no ingest items to enqueue")

    results: list[BatchEnqueueResult] = []
    if intake.handover_team_root is not None:
        # All sources have been checked before the first scan, even when the
        # invalid original is in a later class or already has an occupant.
        items_by_class = _missing_originals(session, items_by_class)
    chunks: _HeldChunks | None = session.info.get(_HELD_CHUNKS)
    if chunks is not None:
        chunks.originals = {
            item.id: deepcopy(
                (
                    item.artifactclass,
                    item.logical_asset_hash,
                    item.size_bytes,
                    item.as_received_path,
                    item.item_metadata,
                )
            )
            for item in originals
        }
        chunks.pending = {
            item.ingest_item_id: (artifactclass, item)
            for artifactclass, items in items_by_class.items()
            for item in items
            if item.ingest_item_id is not None
        }
    for artifactclass in sorted(items_by_class):
        if chunks is not None:
            items_by_class[artifactclass] = [
                item
                for item in items_by_class[artifactclass]
                if item.ingest_item_id in chunks.pending
            ]
        if not items_by_class[artifactclass]:
            continue
        policy = get_artifactclass_policy(session, artifactclass)
        previous_missing = session.info.get(_MISSING_NAMES)
        if obligated:
            session.info[_MISSING_NAMES] = {
                (artifactclass, item.stored_archive_path) for item in items_by_class[artifactclass]
            }
        previous = session.info.get(_PREPARED_SCAN)
        if prepared is not None:
            session.info[_PREPARED_SCAN] = prepared
        try:
            results.append(
                scan_enqueue_batch(
                    session,
                    artifactclass=artifactclass,
                    policy=policy,
                    scan_root=scan_root,
                    items=items_by_class[artifactclass],
                    staging_root=resolved_staging,
                    rem_bin=rem_bin,
                )
            )
        finally:
            if previous_missing is None:
                session.info.pop(_MISSING_NAMES, None)
            else:
                session.info[_MISSING_NAMES] = previous_missing
            if previous is None:
                session.info.pop(_PREPARED_SCAN, None)
            else:
                session.info[_PREPARED_SCAN] = previous
    if obligated:
        # Every open bundle holding one of the delivery's originals also holds
        # its BagIt tag files. Imported here: delivery_bag imports this module.
        from sutradhara.delivery_bag import _append_delivery_tags

        _append_delivery_tags(session, intake)
    return results


def _missing_root_display(path: Path) -> Path:
    """Resolve a diagnostic path allowing only missing/non-directory components.

    Non-strict resolve also suppresses EIO. Resolve existing ancestors strictly,
    following broken links explicitly so the legacy full display path survives
    without turning a new filesystem fault into a deterministic refusal.
    """
    path = path.absolute()
    try:
        return path.resolve(strict=True)
    except (FileNotFoundError, NotADirectoryError):
        if path.parent == path:
            return path
        parent = _missing_root_display(path.parent)
        if path.name == "..":
            return parent.parent
        candidate = parent / path.name
        try:
            link = stat.S_ISLNK(candidate.lstat().st_mode)
        except (FileNotFoundError, NotADirectoryError):
            return candidate
        if not link:
            return candidate
        try:
            target = candidate.readlink()
        except (FileNotFoundError, NotADirectoryError):
            return candidate
        return _missing_root_display(target if target.is_absolute() else parent / target)


def _refresh_delivery(session: Session, intake_id: str) -> Intake | None:
    """Acquire a real writer transaction, then discard stale intake state."""
    session.execute(
        update(Intake)
        .where(Intake.intake_id == intake_id)
        .values(intake_id=Intake.intake_id)
        .execution_options(synchronize_session=False)
    )
    return session.get(Intake, intake_id, populate_existing=True)


def _validate_delivery_id(identifier: str) -> None:
    """Require an unchanged receive-canonical UTF-8 component on both sides of decoding."""
    try:
        decoded = unescape_member_name(identifier).decode("utf-8")
        for component in (identifier, decoded):
            component.encode("utf-8")
            if (
                not component
                or component in {".", ".."}
                or "/" in component
                or any(unicodedata.category(char) == "Cc" for char in component)
            ):
                raise ValueError("not a nonempty UTF-8 component")
        canonical = escape_member_name(unicodedata.normalize("NFC", decoded).encode("utf-8"))
        if canonical != identifier:
            raise ValueError("not receive-canonical")
    except (ValueError, UnicodeError) as exc:
        raise ArchiveEnqueueError(f"invalid obligated intake id {identifier!r}: {exc}") from exc


def _member_path(metadata: dict[str, Any], received: str) -> str:
    stored = metadata.get("stored_member_path")
    return stored if isinstance(stored, str) and stored else received


def _original_source(
    intake_id: str, item_id: int, metadata: dict[str, Any], scan_root: Path, archive_path: str
) -> Path:
    """Keep registered physical spelling separate from canonical archive names."""
    raw_source, raw_root = metadata.get("source_path"), metadata.get("payload_root")
    if not isinstance(raw_source, str) or not isinstance(raw_root, str):
        raise ArchiveEnqueueError(f"original {item_id} has no recorded physical source/root")
    recorded_root = Path(raw_root).absolute()
    source = Path(raw_source)
    if not source.is_absolute():
        source = recorded_root / source
    # Validate the actual map spelling: making a relative source absolute can
    # introduce characters from the working directory into the physical field.
    for value in (str(source), str(recorded_root), archive_path):
        if any(unicodedata.category(char) == "Cc" for char in value):
            raise ArchiveEnqueueError(
                f"original {item_id} has a REM-unrepresentable path: {value!r}"
            )
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ArchiveEnqueueError(f"original {item_id} has a non-UTF-8 physical path") from exc
    try:
        root = recorded_root.resolve(strict=True)
        resolved_source = source.resolve(strict=True)
        if root != scan_root or not resolved_source.is_relative_to(root):
            raise ArchiveEnqueueError(
                f"original {item_id} source escapes its recorded payload root"
            )
        mode = resolved_source.stat().st_mode
    except (FileNotFoundError, NotADirectoryError) as exc:
        raise ArchiveEnqueueError(
            f"Delivery {intake_id!r} is missing the file {str(source)!r}."
        ) from exc
    if not stat.S_ISREG(mode):
        raise ArchiveEnqueueError(f"In delivery {intake_id!r}, {str(source)!r} is not a file.")
    return source


def _missing_originals(
    session: Session, items_by_class: dict[str, list[EnqueueItem]]
) -> dict[str, list[EnqueueItem]]:
    """Inspect the whole exact-name set; a conflict wins over any consistent row."""
    expected = set()
    candidates = []
    for artifactclass, items in items_by_class.items():
        for item in items:
            key = (artifactclass, item.stored_archive_path)
            if key in expected:
                raise MemberNamingError(f"duplicate original name for {item.stored_archive_path!r}")
            expected.add(key)
            candidates.append(
                [
                    "",
                    artifactclass,
                    item.stored_archive_path,
                    item.logical_asset_hash.hex().upper(),
                    item.ingest_item_id,
                ]
            )
    missing = set()
    for _intake_id, artifactclass, name, occupant_id in _unoccupied_originals(session, candidates):
        if occupant_id is not None:
            raise MemberNamingError(f"conflicting original occupant for {name!r}")
        missing.add((artifactclass, name))
    return {
        artifactclass: [
            item for item in items if (artifactclass, item.stored_archive_path) in missing
        ]
        for artifactclass, items in items_by_class.items()
    }


def _unoccupied_originals(
    session: Session, candidates: list[list[Any]]
) -> list[tuple[str, str, str, int | None]]:
    """Join computed names to projected occupants, returning missing or conflicting rows.

    DISTINCT makes the occupant projection a materialization boundary on SQLite:
    its automatic class/name index avoids a correlated full scan per original.
    The JSON relation needs one bind regardless of the batch's member count.
    """
    if not candidates:
        return []
    occupants = (
        select(
            BundleMember.id,
            BundleMember.artifactclass,
            BundleMember.member_path,
            BundleMember.logical_asset_hash,
            BundleMember.file_sha256,
            BundleMember.source_metadata,
        )
        .join(Bundle, Bundle.id == BundleMember.bundle_id)
        .where(Bundle.status != "void")
        .distinct()
        .subquery("occupants")
    )
    relation = func.json_each(json.dumps(candidates)).table_valued("value")
    fields = [func.json_extract(relation.c.value, f"$[{index}]") for index in range(5)]
    intake_id, artifactclass, member_name_expr, digest, item_id = fields
    same_id = and_(
        func.json_type(occupants.c.source_metadata, "$.ingest_item_id") == "integer",
        func.json_extract(occupants.c.source_metadata, "$.ingest_item_id") == item_id,
    )
    consistent = and_(
        func.hex(occupants.c.logical_asset_hash) == digest,
        func.hex(occupants.c.file_sha256) == digest,
        same_id,
    )
    return [
        tuple(row)
        for row in session.execute(
            select(intake_id, artifactclass, member_name_expr, occupants.c.id)
            .select_from(relation)
            .outerjoin(
                occupants,
                and_(
                    occupants.c.artifactclass == artifactclass,
                    occupants.c.member_path == member_name_expr,
                ),
            )
            .where(
                or_(
                    occupants.c.id.is_(None),
                    func.coalesce(consistent, False).is_(False),
                )
            )
        )
    ]


def _held_delivery_selection(session: Session) -> list[str]:
    """Select eligible missing/conflicting or malformed deliveries before fresh visits."""
    originals = session.execute(
        select(
            Intake.intake_id,
            IngestItem.artifactclass,
            IngestItem.item_metadata,
            IngestItem.as_received_path,
            IngestItem.logical_asset_hash,
            IngestItem.id,
        )
        .outerjoin(
            IngestItem,
            and_(
                Intake.intake_id == IngestItem.intake_id,
                ~exists()
                .where(AssetDerivation.derived_item_id == IngestItem.id)
                .correlate(IngestItem),
            ),
        )
        .where(
            Intake.status == IntakeStatus.REGISTERED,
            Intake.retention_state == RetentionState.HELD,
            Intake.handover_team_root.is_not(None),
        )
    )
    candidates, expected = [], set()
    invalid, checked = set(), set()
    for identifier, artifactclass, metadata, received, digest, item_id in originals:
        if identifier not in checked:
            try:
                _validate_delivery_id(identifier)
            except ArchiveEnqueueError:
                invalid.add(identifier)
            checked.add(identifier)
        if item_id is None or identifier in invalid:
            continue
        stored = (metadata or {}).get("stored_member_path")
        name = obligated_member_name(
            identifier, stored if isinstance(stored, str) and stored else received
        )
        key = (artifactclass, name)
        if key in expected:
            invalid.add(identifier)
        expected.add(key)
        candidates.append([identifier, artifactclass, name, digest.hex().upper(), item_id])
    return sorted(invalid | {row[0] for row in _unoccupied_originals(session, candidates)})


def enqueue_held_deliveries(session: Session) -> list[str]:
    """Visit held obligated deliveries, publishing tagged prefixes in bounded chunks."""
    fallback_visits = 0
    try:
        selected = _held_delivery_selection(session)
        visited: list[str] = []
        refused: list[str] = []
        refused_ids: list[str] = []
        for identifier in selected:
            prepared = _prepare_held_visit(session, identifier)
            session.info[_PREPARED_VISITS] = {identifier: prepared}
            try:
                started = monotonic()
                intake = _refresh_delivery(session, identifier)
                if (
                    intake is None
                    or intake.status != IntakeStatus.REGISTERED
                    or intake.retention_state != RetentionState.HELD
                    or intake.handover_team_root is None
                ):
                    prepared.reasons.add("ineligible")
                    session.rollback()
                    continue
                if prepared.source_error is not None:
                    raise prepared.source_error
                session.info[_HELD_CHUNKS] = _HeldChunks(
                    intake=intake,
                    delivery_values=(
                        intake.handover_team_root,
                        intake.manifest_path,
                        intake.manifest_digest,
                    ),
                    started=started,
                )
                enqueue_intake_batch(session, intake_id=identifier)
                session.commit()
                visited.append(identifier)
            except _ChunkChanged as exc:
                session.rollback()
                _LOGGER.info("held enqueue changed intake_id=%s check=%s", identifier, exc)
            except StagingHeld:
                prepared.reasons.add("earlier StagingHeld")
                session.commit()
                raise
            except (ArchiveEnqueueError, MemberNamingError) as exc:
                prepared.reasons.add(f"exception: {type(exc).__name__}")
                session.rollback()
                reason = (
                    json.dumps(exc.summary, sort_keys=True)
                    if isinstance(exc, BatchScanHeld)
                    else str(exc)
                )
                refused.append(f"{identifier!r}: {reason}")
                refused_ids.append(identifier)
            except Exception as exc:
                prepared.reasons.add(f"exception: {type(exc).__name__}")
                session.rollback()
                raise
            finally:
                session.info.pop(_HELD_CHUNKS, None)
                session.info.pop(_PREPARED_VISITS, None)
                unused_root = prepared.root_inputs is not None and not prepared.root_used
                unused_scan = prepared.scan_inputs is not None and not prepared.scan_used
                if unused_root:
                    prepared.reasons.add("prepared root unconsumed")
                if unused_scan:
                    prepared.reasons.add(
                        "prepared scan unconsumed (class complete or visit ended earlier)"
                    )
                if prepared.locked_scan or unused_root or unused_scan:
                    fallback_visits += 1
                    _LOGGER.info(
                        "held enqueue fallback intake_id=%s reasons=%s",
                        identifier,
                        "; ".join(sorted(prepared.reasons)),
                    )
        if refused:
            error = ArchiveEnqueueError("refused held deliveries:\n" + "\n".join(refused))
            error.refused_ids = tuple(refused_ids)
            raise error
        return visited
    finally:
        _LOGGER.info("held enqueue summary fallback_visits=%d", fallback_visits)


def _exclusion_clusters(scan: ConformanceScan) -> list[tuple[str, str, int, int, tuple[str, ...]]]:
    clusters: dict[str, tuple[str, str, int, int, tuple[str, ...]]] = {}
    for cluster in scan.exclusions:
        clusters[cluster.prefix] = (
            cluster.prefix,
            cluster.reason or _EXCLUDE_REASON,
            cluster.count,
            cluster.bytes_total,
            cluster.samples,
        )
    for cluster in scan.clusters:
        if cluster.reason == _EXCLUDE_REASON and cluster.prefix not in clusters:
            clusters[cluster.prefix] = (
                cluster.prefix,
                cluster.reason,
                cluster.count,
                cluster.bytes_total,
                cluster.samples,
            )
    return [clusters[prefix] for prefix in sorted(clusters)]


def _blob_clusters(scan: ConformanceScan) -> list[tuple[str, str, int, int, tuple[str, ...]]]:
    return [
        (cluster.prefix, cluster.reason, cluster.count, cluster.bytes_total, cluster.samples)
        for cluster in sorted(scan.clusters, key=lambda cluster: cluster.prefix)
        if cluster.reason == _BLOB_REASON
    ]


def _scan_rule_paths(session: Session, root: Path, items: list[EnqueueItem]) -> dict[int, str]:
    """Match obligated originals using physical spelling, retaining canonical metadata."""
    ids = {item.ingest_item_id for item in items if item.ingest_item_id is not None}
    candidates = func.json_each(json.dumps(sorted(ids))).table_valued("value")
    obligated: dict[int, dict[str, Any]] = (
        {
            item_id: metadata
            for item_id, metadata in session.execute(
                select(IngestItem.id, IngestItem.item_metadata)
                .join(candidates, IngestItem.id == candidates.c.value)
                .join(Intake, Intake.intake_id == IngestItem.intake_id)
                .where(Intake.handover_team_root.is_not(None))
            )
        }
        if ids
        else {}
    )
    paths = {}
    for item in items:
        if item.ingest_item_id not in obligated:
            paths[id(item)] = item.member_path
            continue
        recorded_root = Path(obligated[item.ingest_item_id]["payload_root"]).absolute()
        # Preserve the recorded alias when present. The only alternate spelling
        # is a source under the resolved scan root; a third alias is not a fallback.
        prefix = recorded_root if item.source_path.is_relative_to(recorded_root) else root
        paths[id(item)] = item.source_path.relative_to(prefix).as_posix()
    return paths


def _record_verdict_clusters(
    session: Session,
    *,
    scan: ConformanceScan,
    artifactclass: str,
    ruleset_name: str | None,
    scan_root: Path,
    items: list[EnqueueItem],
    reasons: list[tuple[str, str, int, int, tuple[str, ...]]],
    funnel: str | None,
    rule_paths: dict[int, str] | None = None,
) -> tuple[str, ...]:
    """Record clusters that cover at least one batch item; return their prefixes."""
    recorded: list[str] = []
    for prefix, reason, count, bytes_total, samples in reasons:
        if not any(
            _prefix_covers(
                prefix, rule_paths[id(item)] if rule_paths is not None else item.member_path
            )
            for item in items
        ):
            continue
        recorded.append(prefix)
        detail: dict[str, Any] = {
            # The scan identity that keys this cluster row, with the prefix.
            "scan_root": str(scan_root),
            "artifactclass": artifactclass,
            "prefix": prefix,
            "samples": list(samples),
        }
        if funnel is not None:
            # Names the destination path, not a job that was created — see the
            # module docstring on why blob routing stops at the record here.
            detail["routed_to"] = funnel
        if _cluster_already_recorded(
            session,
            artifactclass=artifactclass,
            prefix=prefix,
            reason=reason,
            scan_root=scan_root,
        ):
            continue
        record_exclusion(
            session,
            artifactclass=artifactclass,
            reason=reason,
            # Prefix clusters carry no digests and never-ingested files have
            # no LogicalAsset row: logical_asset_hash stays NULL by design.
            logical_asset_hash=None,
            path=prefix,
            count=count,
            bytes_total=bytes_total,
            ruleset_name=ruleset_name,
            detail=detail,
        )
        if funnel is not None:
            emit_structured_event(
                "enqueue_blob_routed",
                artifactclass=artifactclass,
                scan_root=str(scan_root),
                prefix=prefix,
                funnel=funnel,
            )
    return tuple(recorded)


def _cluster_already_recorded(
    session: Session,
    *,
    artifactclass: str,
    prefix: str,
    reason: str,
    scan_root: Path,
) -> bool:
    rows = session.scalars(
        select(ExclusionRecord).where(
            ExclusionRecord.artifactclass == artifactclass,
            ExclusionRecord.path == prefix,
            ExclusionRecord.reason == reason,
            ExclusionRecord.logical_asset_hash.is_(None),
        )
    )
    return any((row.detail or {}).get("scan_root") == str(scan_root) for row in rows)


def _prefix_covers(prefix: str, member_path: str) -> bool:
    if not prefix:
        return False
    if member_path == prefix:
        return True
    if prefix.endswith("/"):
        return member_path.startswith(prefix)
    return member_path.startswith(prefix + "/")
