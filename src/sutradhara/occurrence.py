"""Read-only occurrence coverage and preview clock for obligated deliveries.

Catalogue coverage binds the received name and bytes to a measured copy in
every required pool. Remote retention witnesses remain the gate's concern.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, cast

from sqlalchemy import Row, and_, case, func, literal, select
from sqlalchemy.orm import Session, aliased

from sutradhara.catalog.models import (
    AssetDerivation,
    AssetLocator,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    VerifyReceipt,
)
from sutradhara.durability import _copy_health_filter, _policy_targets
from sutradhara.replication import ReplicationError
from sutradhara_receive import DATA_DIR_NAME

_PAYLOAD_INFIX = f"/{DATA_DIR_NAME}/"

# Each squared remainder stays under 2**31, so that a sum over a large delivery
# does not overflow SQLite's 64-bit ``sum``.
_FIGURE_MODULUS = 46337


@dataclass(frozen=True)
class CoverageCount:
    """Original occurrence count and original byte count."""

    files: int
    bytes: int


@dataclass(frozen=True)
class OccurrenceCoverage:
    """Total originals and their disjoint, quarantine-first coverage buckets."""

    total: CoverageCount
    not_enqueued: CoverageCount
    enqueued: CoverageCount
    quarantined: CoverageCount
    verified: CoverageCount


@dataclass(frozen=True)
class CoverageTimes:
    """Independent times when every original/pool has measured and clean evidence."""

    written_at: dt.datetime | None
    checked_at: dt.datetime | None


def _original_predicate(intake: Intake) -> Any:
    return and_(
        IngestItem.intake_id == intake.intake_id,
        ~select(AssetDerivation.id)
        .where(AssetDerivation.derived_item_id == IngestItem.id)
        .correlate(IngestItem)
        .exists(),
    )


def obligated_member_name(intake_id: str, stored_member_path: str) -> str:
    """Return the archive name of a hand-over original within its receive package."""
    return f"{intake_id}{_PAYLOAD_INFIX}{stored_member_path}"


def _stored_name() -> Any:
    """SQL equivalent of obligated_member_name for each original's registered path."""
    stored = func.json_extract(IngestItem.item_metadata, "$.stored_member_path")
    return (
        IngestItem.intake_id
        + literal(_PAYLOAD_INFIX)
        + case(
            (
                and_(
                    func.json_type(IngestItem.item_metadata, "$.stored_member_path") == "text",
                    stored != "",
                ),
                stored,
            ),
            else_=IngestItem.as_received_path,
        )
    )


def _required_pools(session: Session, intake: Intake) -> Any:
    if intake.handover_team_root is None:
        raise ValueError("occurrence coverage requires a handover obligation")
    rows: list[tuple[str, str, int]] = []
    classes = session.scalars(
        select(IngestItem.artifactclass).where(_original_predicate(intake)).distinct()
    )
    for artifactclass in classes:
        try:
            targets = _policy_targets(session, artifactclass)
        except (ReplicationError, ValueError):
            continue
        rows.extend((artifactclass, target.pool_id, target.backend_id) for _, target in targets)
    bound = func.json_each(json.dumps(rows)).table_valued("value")
    return select(
        func.json_extract(bound.c.value, "$[0]").label("artifactclass"),
        func.json_extract(bound.c.value, "$[1]").label("pool_id"),
        func.json_extract(bound.c.value, "$[2]").label("backend_id"),
    ).cte("required_pools")


def _covering_query(required: Any) -> Any:
    """The single copy-qualification predicate, correlated to an original/pool."""
    name = _stored_name()
    member = (
        select(BundleMember.id)
        .where(
            BundleMember.logical_asset_hash == IngestItem.logical_asset_hash,
            BundleMember.bundle_id == AssetLocator.bundle_id,
            BundleMember.artifactclass == IngestItem.artifactclass,
            BundleMember.member_path == name,
        )
        .correlate(IngestItem, AssetLocator)
        .exists()
    )
    return _copy_health_filter(
        select(Copy.id)
        .select_from(AssetLocator)
        .join(Copy, Copy.id == AssetLocator.copy_id)
        .join(Bundle, Bundle.id == AssetLocator.bundle_id)
        .where(
            AssetLocator.logical_asset_hash == IngestItem.logical_asset_hash,
            AssetLocator.member_path == name,
            # Keep SQLite on the hash lookup rather than scanning a whole pool
            # or backend when catalogue statistics are absent (D-C3a1-2).
            (AssetLocator.pool_id + "") == required.c.pool_id,
            (Copy.pool_id + "") == required.c.pool_id,
            (Copy.backend_id + 0) == required.c.backend_id,
            Copy.bundle_id == AssetLocator.bundle_id,
            Bundle.status == "sealed",
            member,
        )
        .correlate(IngestItem, required),
        require_verified=True,
    )


def occurrence_coverage(session: Session, intake: Intake) -> OccurrenceCoverage:
    """Count each original once, using one aggregate coverage statement."""
    required = _required_pools(session, intake)
    name = _stored_name()
    members = (
        select(BundleMember.id)
        .join(Bundle, Bundle.id == BundleMember.bundle_id)
        .where(
            BundleMember.logical_asset_hash == IngestItem.logical_asset_hash,
            # A class can contain the entire archive; disqualify its index so
            # this correlated lookup uses the digest index (D-C3a1-2).
            (BundleMember.artifactclass + "") == IngestItem.artifactclass,
            BundleMember.member_path == name,
        )
        .correlate(IngestItem)
    )
    quarantined_members = func.json_each(
        Bundle.review_summary, "$.quarantined_members"
    ).table_valued("value")
    quarantine = members.where(
        Bundle.status == "held",
        select(literal(1))
        .select_from(quarantined_members)
        .where(
            func.json_extract(quarantined_members.c.value, "$.member_path")
            == BundleMember.member_path,
            func.json_extract(quarantined_members.c.value, "$.artifactclass")
            == BundleMember.artifactclass,
        )
        .correlate(Bundle, BundleMember)
        .exists(),
    ).exists()
    pools = (
        select(literal(1))
        .select_from(required)
        .where(required.c.artifactclass == IngestItem.artifactclass)
        .correlate(IngestItem)
    )
    verified = and_(pools.exists(), ~pools.where(~_covering_query(required).exists()).exists())
    bucket = case(
        (quarantine, "quarantined"),
        (verified, "verified"),
        (members.where(Bundle.status.not_in(("void", "aborted"))).exists(), "enqueued"),
        else_="not_enqueued",
    )
    classified = (
        select(IngestItem.size_bytes.label("size_bytes"), bucket.label("bucket"))
        .where(_original_predicate(intake))
        .subquery()
    )
    counts = {
        str(kind): CoverageCount(int(files), int(size))
        for kind, files, size in session.execute(
            select(classified.c.bucket, func.count(), func.sum(classified.c.size_bytes)).group_by(
                classified.c.bucket
            )
        )
    }
    zero = CoverageCount(0, 0)
    return OccurrenceCoverage(
        total=CoverageCount(
            sum(count.files for count in counts.values()),
            sum(count.bytes for count in counts.values()),
        ),
        not_enqueued=counts.get("not_enqueued", zero),
        enqueued=counts.get("enqueued", zero),
        quarantined=counts.get("quarantined", zero),
        verified=counts.get("verified", zero),
    )


def occurrence_coverage_holds(session: Session, intake: Intake) -> list[str]:
    """Return the contract's coverage holds, with not-on-tape first."""
    return _coverage_holds(session, intake)[0]


def _coverage_holds(session: Session, intake: Intake) -> tuple[list[str], int]:
    """The coverage holds and the count of originals, from the one statement."""
    coverage = occurrence_coverage(session, intake)
    holds: list[str] = []
    missing = coverage.total.files - coverage.verified.files
    if missing:
        holds.append(f"occurrence-not-on-tape:{missing}")
    if coverage.quarantined.files:
        holds.append(f"occurrence-quarantined:{coverage.quarantined.files}")
    return holds, coverage.total.files


def _covering_copy_figures(
    session: Session, intake: Intake
) -> tuple[tuple[int, int, int, int], ...]:
    """Each covering copy with three figures of the originals it covers, in one statement.

    In copy-id order: the copy's id, the number of the statement's rows for it, the
    sum of their item ids, and the sum of the squares of those ids' remainders
    modulo ``_FIGURE_MODULUS``. The hand-over binds a prepared receipt by these.
    """
    required = _required_pools(session, intake)
    remainder = IngestItem.id % _FIGURE_MODULUS
    query = (
        _covering_query(required)
        .add_columns(func.count(), func.sum(IngestItem.id), func.sum(remainder * remainder))
        .select_from(IngestItem)
        .join(required, required.c.artifactclass == IngestItem.artifactclass)
        .where(_original_predicate(intake))
        .group_by(Copy.id)
        .order_by(Copy.id)
    )
    return tuple(
        (int(copy_id), int(count), int(id_sum), int(square_sum))
        for copy_id, count, id_sum, square_sum in session.execute(query)
    )


def _covering_copy_ids(session: Session, intake: Intake) -> tuple[int, ...]:
    """Return distinct covering copies, even when other pools remain uncovered."""
    return tuple(entry[0] for entry in _covering_copy_figures(session, intake))


def _receipt_rows(session: Session, intake: Intake) -> Sequence[Row[Any]]:
    """One row per original with its lowest covering copy, in one statement.

    The columns are ``as_received_path``, ``member_name``, ``digest``,
    ``size_bytes`` and the covering copy's ``copy_id``, ``bundle_id`` and
    ``native_locator``; the three copy columns are NULL for an original that no
    copy covers. This lists what covers each file and is not a gate: an original
    covered in one required pool and not in another still gets its row.
    """
    required = _required_pools(session, intake)
    lowest = (
        _covering_query(required)
        .with_only_columns(func.min(Copy.id))
        .where(required.c.artifactclass == IngestItem.artifactclass)
        .scalar_subquery()
    )
    covering = aliased(Copy)
    return session.execute(
        select(
            IngestItem.as_received_path.label("as_received_path"),
            _stored_name().label("member_name"),
            IngestItem.logical_asset_hash.label("digest"),
            IngestItem.size_bytes.label("size_bytes"),
            covering.id.label("copy_id"),
            covering.bundle_id.label("bundle_id"),
            covering.native_locator.label("native_locator"),
        )
        .select_from(IngestItem)
        .outerjoin(covering, covering.id == lowest)
        .where(_original_predicate(intake))
        .order_by(IngestItem.as_received_path, IngestItem.id)
    ).all()


def _clean_receipt() -> Any:
    """The clean measured-receipt predicate shared by coverage clocks."""
    return and_(
        VerifyReceipt.measured_digest == VerifyReceipt.expected_digest,
        VerifyReceipt.backend_ok.is_(True),
        VerifyReceipt.failure_kind.is_(None),
    )


def coverage_times(session: Session, intake: Intake) -> CoverageTimes:
    """Aggregate first evidence per original/pool, requiring each clock's completeness.

    The outer join leaves a missing-pool class incomplete. Written coverage is
    independent of receipts; clean coverage uses the same predicate as preview.
    """
    required = _required_pools(session, intake)
    written = (
        _covering_query(required)
        .with_only_columns(func.min(Copy.first_observed_at))
        .scalar_subquery()
    )
    checked = (
        _covering_query(required)
        .with_only_columns(func.min(VerifyReceipt.at))
        .join(VerifyReceipt, VerifyReceipt.copy_id == Copy.id)
        .where(_clean_receipt())
        .scalar_subquery()
    )
    pairs = (
        select(written.label("written"), checked.label("checked"))
        .select_from(IngestItem)
        .outerjoin(required, required.c.artifactclass == IngestItem.artifactclass)
        .where(_original_predicate(intake))
        .subquery()
    )
    total, written_count, written_at, checked_count, checked_at = session.execute(
        select(
            func.count(),
            func.count(pairs.c.written),
            func.max(pairs.c.written),
            func.count(pairs.c.checked),
            func.max(pairs.c.checked),
        ).select_from(pairs)
    ).one()

    def complete(count: int, value: dt.datetime | None) -> dt.datetime | None:
        if not total or count != total or value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=dt.UTC)
        return value.astimezone(dt.UTC)

    return CoverageTimes(complete(written_count, written_at), complete(checked_count, checked_at))


def preview_deadline(session: Session, intake: Intake) -> dt.datetime | None:
    """Latest first clean covering receipt per original/pool, plus 24 hours."""
    required = _required_pools(session, intake)
    earliest = (
        _covering_query(required)
        .with_only_columns(func.min(VerifyReceipt.at))
        .join(VerifyReceipt, VerifyReceipt.copy_id == Copy.id)
        .where(_clean_receipt())
        .scalar_subquery()
    )
    pairs = (
        select(earliest.label("first_receipt"))
        .select_from(IngestItem)
        .outerjoin(required, required.c.artifactclass == IngestItem.artifactclass)
        .where(_original_predicate(intake))
        .subquery()
    )
    total, clean, latest = session.execute(
        select(
            func.count(), func.count(pairs.c.first_receipt), func.max(pairs.c.first_receipt)
        ).select_from(pairs)
    ).one()
    if not total or clean != total or latest is None:
        return None
    latest = cast(dt.datetime, latest)
    if latest.tzinfo is None:
        latest = latest.replace(tzinfo=dt.UTC)
    return latest.astimezone(dt.UTC) + dt.timedelta(hours=24)
