"""Each obligated delivery on tape as a whole BagIt bag.

A delivery's originals are archived as ``<intake_id>/data/<stored member path>``.
This module archives the delivery's BagIt tag files beside them, as
``<intake_id>/<file>``, in every batch that holds one of its originals, so that
what lies on tape under ``<intake_id>/`` is the bag the receive wrote.

The tag set is defined, never listed from the folder: ``bagit.txt``,
``bag-info.txt``, ``manifest-sha256.txt``, ``tagmanifest-sha256.txt`` and every
other file ``tagmanifest-sha256.txt`` lists. Tag files are archived only to
pools of the REM-OBJECT family, whose flush checks each member's bytes against
its recorded digest. The catch-up gives every delivery already on tape one
complete tag set in each pool it is archived to.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import stat
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import ColumnElement, exists, func, select
from sqlalchemy.orm import Session, aliased

from sutradhara.archive_bundle import (
    _DELIVERY_TAG_KEY,
    ArchiveBundleError,
    BundleStateError,
    _append,
    _new_bundle,
)
from sutradhara.archive_enqueue import ArchiveEnqueueError, _refresh_delivery
from sutradhara.artifactclass_policy import get_artifactclass_policy
from sutradhara.bundle_group import basis_pool_ids, compute_bundle_group, effective_group_thresholds
from sutradhara.catalog.models import (
    AssetDerivation,
    Bundle,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    LogicalAsset,
)
from sutradhara.catalog.types import CopyHealth, IntakeStatus
from sutradhara.grpc.status import RECEIPTS_NAME
from sutradhara.intake_watch import TERMINAL_MARKERS
from sutradhara.occurrence import _originals, _stored_name
from sutradhara.retention import HANDOVER_RECEIPT_NAME
from sutradhara.sealing.port import Representation
from sutradhara.share_probe import is_transient_share_error
from sutradhara.verification_progress import VERIFICATION_PROGRESS_NAME
from sutradhara_receive import (
    BAG_INFO_NAME,
    DATA_DIR_NAME,
    MANIFEST_NAME,
    VERIFY_SIDECAR_NAME,
    ReceiveError,
)
from sutradhara_receive.core import BAGIT_NAME, TAGMANIFEST_NAME, _decode_bagit_path

_REQUIRED_TAG_FILES = (BAGIT_NAME, BAG_INFO_NAME, MANIFEST_NAME)
# Never tag files, whatever a tagmanifest lists: the receipts and markers that
# product code writes beside a bag.
_NEVER_TAG_FILES = frozenset(
    {
        "intake.json",
        ".receiving.json",
        ".incoming",
        HANDOVER_RECEIPT_NAME,
        RECEIPTS_NAME,
        VERIFY_SIDECAR_NAME,
        VERIFICATION_PROGRESS_NAME,
        *TERMINAL_MARKERS,
    }
)
_REM_OBJECT_FAMILY = frozenset(
    {Representation.REM_OBJECT_V1.value, Representation.REM_ENCRYPT_V1.value}
)
_READ_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True)
class _DeliveryTagFile:
    """One tag file as it lies in the held folder, read once."""

    name: str
    path: Path
    sha256: bytes
    size_bytes: int

    def member_name(self, intake_id: str) -> str:
        """The name this file is archived under."""
        return f"{intake_id}/{self.name}"


def _tag_hold(intake_id: str, name: str, reason: str) -> ArchiveEnqueueError:
    return ArchiveEnqueueError(f"bag-tag-hold: {intake_id}: {name}: {reason}")


def _unreadable(exc: OSError) -> str:
    """The hold reason for an ``OSError`` of a held file's open, stat or read: its errno's name."""
    code = errno.errorcode.get(exc.errno) if exc.errno is not None else None
    return f"cannot be read: {code or exc.strerror or type(exc).__name__}"


def _read_held_file(folder: Path, intake_id: str, name: str) -> tuple[bytes, bytes, int]:
    """Read one held file by name, without following a link; return bytes, digest, size.

    A file that cannot be opened, examined or read holds its delivery. A transient
    share fault is no verdict on the delivery: it is raised as it came, so the pass
    ends and its caller waits and retries.
    """
    path = folder / name
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except (FileNotFoundError, NotADirectoryError) as exc:
        raise _tag_hold(intake_id, name, f"is absent from {folder}") from exc
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise _tag_hold(intake_id, name, "is a link, not a regular file") from exc
        if is_transient_share_error(exc):
            raise
        raise _tag_hold(intake_id, name, _unreadable(exc)) from exc
    try:
        try:
            if not stat.S_ISREG(os.fstat(descriptor).st_mode):
                raise _tag_hold(intake_id, name, "is not a regular file")
            digest = hashlib.sha256()
            chunks: list[bytes] = []
            while chunk := os.read(descriptor, _READ_CHUNK_BYTES):
                digest.update(chunk)
                chunks.append(chunk)
        except OSError as exc:
            if is_transient_share_error(exc):
                raise
            raise _tag_hold(intake_id, name, _unreadable(exc)) from exc
    finally:
        os.close(descriptor)
    data = b"".join(chunks)
    return data, digest.digest(), len(data)


def _is_tag_file_name(name: str) -> bool:
    """A single plain path component that is neither ``data`` nor a never-tag name."""
    return (
        bool(name)
        and name not in {".", "..", DATA_DIR_NAME}
        and "/" not in name
        and name not in _NEVER_TAG_FILES
        and not any(unicodedata.category(char) == "Cc" for char in name)
    )


def _listed_tag_files(intake_id: str, data: bytes) -> dict[str, str]:
    """Parse ``tagmanifest-sha256.txt`` into listed name -> lower-case hex digest."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _tag_hold(intake_id, TAGMANIFEST_NAME, "is not UTF-8") from exc
    listed: dict[str, str] = {}
    for number, line in enumerate(text.splitlines(), 1):
        if not line:
            continue
        digest, separator, encoded = line[:64].lower(), line[64:65], line[64:].lstrip(" \t")
        if (
            len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)
            or separator not in {" ", "\t"}
            or not encoded
        ):
            raise _tag_hold(intake_id, TAGMANIFEST_NAME, f"line {number} is not a checksum line")
        try:
            name = _decode_bagit_path(encoded)
        except ReceiveError as exc:
            raise _tag_hold(intake_id, TAGMANIFEST_NAME, f"line {number}: {exc}") from exc
        if not _is_tag_file_name(name) or name == TAGMANIFEST_NAME:
            raise _tag_hold(
                intake_id, name, f"is listed in {TAGMANIFEST_NAME} but is not a tag file"
            )
        if name in listed:
            raise _tag_hold(intake_id, name, f"is listed twice in {TAGMANIFEST_NAME}")
        listed[name] = digest
    for name in _REQUIRED_TAG_FILES:
        if name not in listed:
            raise _tag_hold(intake_id, name, f"is not listed in {TAGMANIFEST_NAME}")
    return listed


def _read_delivery_tags(intake: Intake) -> tuple[_DeliveryTagFile, ...]:
    """Read a delivery's tag set from its held folder, each file once, and check it.

    The set is the one ``tagmanifest-sha256.txt`` defines; nothing else in the
    folder is looked at. ``manifest-sha256.txt`` must hash to the digest the
    delivery was registered with, and every listed file must be present and
    match its listed digest. Any failure raises ``ArchiveEnqueueError`` whose
    message begins ``bag-tag-hold: <intake_id>: <file>: ``.
    """
    identifier = intake.intake_id
    if not intake.manifest_path:
        raise _tag_hold(identifier, MANIFEST_NAME, "the delivery has no manifest path")
    folder = Path(intake.manifest_path).parent.absolute()
    listing, listing_sha256, listing_size = _read_held_file(folder, identifier, TAGMANIFEST_NAME)
    listed = _listed_tag_files(identifier, listing)
    files: list[_DeliveryTagFile] = []
    for name in sorted(listed):
        _, sha256, size = _read_held_file(folder, identifier, name)
        if name == MANIFEST_NAME and sha256.hex() != (intake.manifest_digest or "").lower():
            raise _tag_hold(identifier, name, "differs from the registered manifest digest")
        if sha256.hex() != listed[name]:
            raise _tag_hold(identifier, name, f"differs from its digest in {TAGMANIFEST_NAME}")
        files.append(_DeliveryTagFile(name, folder / name, sha256, size))
    files.append(
        _DeliveryTagFile(TAGMANIFEST_NAME, folder / TAGMANIFEST_NAME, listing_sha256, listing_size)
    )
    return tuple(sorted(files, key=lambda item: item.name))


def _require_rem_object_pools(session: Session, artifactclass: str) -> None:
    """Refuse a class whose live group basis names a pool outside the REM-OBJECT family."""
    _, basis = compute_bundle_group(session, artifactclass)
    for entry in basis:
        representation = entry.get("representation")
        if representation not in _REM_OBJECT_FAMILY:
            raise ArchiveEnqueueError(
                f"bag-tag-config: class {artifactclass} targets pool {entry['pool']} "
                f"({representation}); tag files go only to REM-OBJECT pools"
            )


def _open_bundles_holding_originals(session: Session, intake_id: str) -> dict[str, str]:
    """Open bundles holding one of the delivery's originals -> smallest such member class."""
    names = select(_stored_name()).where(_originals((intake_id,)))
    classes: dict[str, str] = {}
    for bundle_id, artifactclass in session.execute(
        select(BundleMember.bundle_id, BundleMember.artifactclass)
        .join(Bundle, Bundle.id == BundleMember.bundle_id)
        .where(Bundle.status == "open", BundleMember.member_path.in_(names))
        .distinct()
    ):
        classes[bundle_id] = min(artifactclass, classes.get(bundle_id, artifactclass))
    return classes


def _fill_bundle_with_tags(
    session: Session,
    *,
    bundle: Bundle,
    artifactclass: str,
    intake_id: str,
    tags: tuple[_DeliveryTagFile, ...],
) -> int:
    """Append every tag member the bundle lacks; return how many were appended.

    A member the funnel refuses holds the delivery, with the refusal as the reason.
    """
    names = {tag.member_name(intake_id): tag for tag in tags}
    held = {
        path: digest
        for path, digest in session.execute(
            select(BundleMember.member_path, BundleMember.file_sha256).where(
                BundleMember.bundle_id == bundle.id,
                BundleMember.member_path.in_(sorted(names)),
            )
        )
    }
    appended = 0
    for member_name, tag in sorted(names.items()):
        if held.get(member_name) == tag.sha256:
            continue
        if session.get(LogicalAsset, tag.sha256) is None:
            session.add(LogicalAsset(content_sha256=tag.sha256, size_bytes=tag.size_bytes))
            session.flush()
        try:
            _append(
                session,
                bundle=bundle,
                artifactclass=artifactclass,
                logical_asset_hash=tag.sha256,
                member_path=member_name,
                source_path=str(tag.path),
                size_bytes=tag.size_bytes,
                file_sha256=tag.sha256,
                source=tag.path,
                metadata={},
                delivery_tag=(intake_id, tag.name),
            )
        except BundleStateError as exc:
            raise _tag_hold(intake_id, tag.name, str(exc)) from exc
        appended += 1
    return appended


def _append_delivery_tags(session: Session, intake: Intake) -> None:
    """Give every open bundle holding one of the delivery's originals its tag set.

    Runs inside the delivery's enqueue transaction. With no such bundle it
    reads no file and raises nothing.
    """
    classes = _open_bundles_holding_originals(session, intake.intake_id)
    if not classes:
        return
    for artifactclass in sorted(set(classes.values())):
        _require_rem_object_pools(session, artifactclass)
    tags = _read_delivery_tags(intake)
    for bundle_id in sorted(classes):
        bundle = session.get(Bundle, bundle_id)
        if bundle is None:  # pragma: no cover - the row was read in this transaction
            continue
        _fill_bundle_with_tags(
            session,
            bundle=bundle,
            artifactclass=classes[bundle_id],
            intake_id=intake.intake_id,
            tags=tags,
        )


# --- the catch-up: one complete tag set per delivery and pool ----------------------


def _original_holders(session: Session) -> dict[str, set[tuple[str, str, str]]]:
    """Each registered obligated delivery's holders of its originals.

    A holder is ``(bundle id, bundle group, member class)`` for a non-void
    bundle with a member named by one of the delivery's obligated names.
    """
    holders: dict[str, set[tuple[str, str, str]]] = {}
    for intake_id, bundle_id, group, artifactclass in session.execute(
        select(IngestItem.intake_id, Bundle.id, Bundle.bundle_group, BundleMember.artifactclass)
        .select_from(IngestItem)
        .join(Intake, Intake.intake_id == IngestItem.intake_id)
        .join(BundleMember, BundleMember.member_path == _stored_name())
        .join(Bundle, Bundle.id == BundleMember.bundle_id)
        .where(
            Intake.status == IntakeStatus.REGISTERED,
            Intake.handover_team_root.is_not(None),
            ~exists().where(AssetDerivation.derived_item_id == IngestItem.id),
            Bundle.status != "void",
        )
        .distinct()
    ):
        holders.setdefault(intake_id, set()).add((bundle_id, group, artifactclass))
    return holders


def _live_copy_pools(session: Session) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """Bundle id -> the pools holding an undeleted copy of it: of any health, and of health ``ok``.

    The first map says where a bundle was written. Only the second covers: a copy
    whose read-back failed is kept as a row and proves nothing.
    """
    written: dict[str, set[str]] = {}
    healthy: dict[str, set[str]] = {}
    for bundle_id, pool_id, health in session.execute(
        select(Copy.bundle_id, Copy.pool_id, Copy.health).where(
            Copy.bundle_id.is_not(None),
            Copy.pool_id.is_not(None),
            Copy.deleted_at.is_(None),
        )
    ):
        written.setdefault(bundle_id, set()).add(pool_id)
        if health == CopyHealth.OK:
            healthy.setdefault(bundle_id, set()).add(pool_id)
    return written, healthy


_TAG_PATH = f"$.{_DELIVERY_TAG_KEY}"


def _has_delivery_tag(member: type[BundleMember]) -> ColumnElement[bool]:
    return func.json_type(member.source_metadata, _TAG_PATH) == "object"


def _tag_intake_id() -> ColumnElement[str]:
    return func.json_extract(BundleMember.source_metadata, f"{_TAG_PATH}.intake_id")


def held_bag_files_for_intakes(session: Session, intake_ids: Sequence[str]) -> dict[str, list[str]]:
    """List held or aborted tag files still missing from tape, by delivery.

    One healthy seal of the marked path clears the alert. Catch-up separately
    plans a whole matching set for each pool.
    """
    if not intake_ids:
        return {}

    ids = func.json_each(json.dumps(list(intake_ids))).table_valued("value")
    intake_id = _tag_intake_id()
    file = func.json_extract(BundleMember.source_metadata, f"{_TAG_PATH}.file")
    member = aliased(BundleMember)
    bundle = aliased(Bundle)
    covered = (
        select(member.id)
        .join(bundle, bundle.id == member.bundle_id)
        .join(Copy, Copy.bundle_id == bundle.id)
        .where(
            member.member_path == BundleMember.member_path,
            _has_delivery_tag(member),
            bundle.status == "sealed",
            Copy.health == CopyHealth.OK,
            Copy.deleted_at.is_(None),
        )
        .correlate(BundleMember)
        .exists()
    )
    query = (
        select(intake_id, file)
        .select_from(BundleMember)
        .join(Bundle, Bundle.id == BundleMember.bundle_id)
        .where(
            Bundle.status.in_(("held", "aborted")),
            _has_delivery_tag(BundleMember),
            intake_id.in_(select(ids.c.value)),
            ~covered,
        )
        .distinct()
        .order_by(intake_id, file)
    )
    result: dict[str, list[str]] = {}
    for identifier, name in session.execute(query):
        result.setdefault(identifier, []).append(name)
    return result


def _tag_holders(session: Session) -> tuple[dict[str, dict[str, dict[str, bytes]]], set[str]]:
    """Delivery -> bundle id -> tag member name -> digest over holders, and the sealed holders' ids.

    A holder is an ``open``, ``flushing`` or ``sealed`` bundle: a sealed one is on
    tape, the other two are on their way. A bundle of any other status (``void``,
    ``held``, ``aborted``) holds nothing that can cover.
    """
    holders: dict[str, dict[str, dict[str, bytes]]] = {}
    sealed: set[str] = set()
    for intake_id, bundle_id, status, name, digest in session.execute(
        select(
            _tag_intake_id(),
            BundleMember.bundle_id,
            Bundle.status,
            BundleMember.member_path,
            BundleMember.file_sha256,
        )
        .join(Bundle, Bundle.id == BundleMember.bundle_id)
        .where(
            Bundle.status.in_(("open", "flushing", "sealed")),
            _has_delivery_tag(BundleMember),
        )
    ):
        holders.setdefault(intake_id, {}).setdefault(bundle_id, {})[name] = digest
        if status == "sealed":
            sealed.add(bundle_id)
    return holders, sealed


def _write_group_batch(
    session: Session,
    group: str,
    entries: dict[str, tuple[str, tuple[_DeliveryTagFile, ...]]],
    lines: list[str],
) -> int:
    """Write one planned group's batch in its own transaction; return how many deliveries were left.

    With the writer taken again, each delivery's class is checked once more: its
    live group must still be the planned one and its pools REM-OBJECT. A delivery
    that fails is left out; with none remaining no bundle is minted. A refusal
    while the batch is filled rolls the whole group back and leaves its
    deliveries. The ``batch`` line is added only once the group is committed.
    """
    for identifier in sorted(entries):
        _refresh_delivery(session, identifier)
    left = 0
    batch: dict[str, tuple[str, tuple[_DeliveryTagFile, ...]]] = {}
    for identifier in sorted(entries):
        member_class = entries[identifier][0]
        reason: str | None = None
        if compute_bundle_group(session, member_class)[0] != group:
            reason = "placement-changed"
        else:
            try:
                _require_rem_object_pools(session, member_class)
            except ArchiveEnqueueError as exc:
                reason = str(exc)
        if reason is not None:
            lines.append(f"{identifier}: left: {reason}")
            left += 1
            continue
        batch[identifier] = entries[identifier]
    if not batch:
        return left
    artifactclass = min(cls for cls, _ in batch.values())
    fingerprint, basis = compute_bundle_group(session, artifactclass)
    target_bytes, max_age_seconds = effective_group_thresholds(
        session,
        artifactclass=artifactclass,
        policy=get_artifactclass_policy(session, artifactclass),
        fingerprint=fingerprint,
        basis=basis,
    )
    # Minted as an include-alone bundle is: marked from creation, so it is never an
    # accumulator; it flushes by its group's age rule.
    bundle = _new_bundle(
        fingerprint=fingerprint,
        basis=basis,
        target_bytes=target_bytes,
        max_age_seconds=max_age_seconds,
        bundle_id=None,
        now=None,
    )
    bundle_id = bundle.id
    bundle.archive_id = f"archive-{bundle_id}"
    session.add(bundle)
    session.flush()
    try:
        for identifier in sorted(batch):
            member_class, tags = batch[identifier]
            _fill_bundle_with_tags(
                session,
                bundle=bundle,
                artifactclass=member_class,
                intake_id=identifier,
                tags=tags,
            )
    except (ArchiveEnqueueError, ArchiveBundleError) as exc:
        session.rollback()
        lines.extend(f"{identifier}: left: {exc}" for identifier in sorted(batch))
        return left + len(batch)
    session.commit()
    lines.append(f"batch {bundle_id}: group {group}: {len(batch)} deliveries")
    return left


def _bag_catch_up(session: Session, *, apply: bool, lines: list[str]) -> int:
    """Plan, and with ``apply`` write, the tag sets that deliveries on tape still lack.

    A delivery's pools are those holding an undeleted copy, of any health, of a
    non-void bundle with one of its originals. It is covered in a pool when a
    sealed bundle holds its whole tag set and has an undeleted copy of health
    ``ok`` there, and pending when an open or flushing bundle holds the set and
    lists the pool in its group basis. Every other delivery and pool is planned:
    the delivery's tag files, as they lie, join one new batch per bundle group.

    Each line is appended to ``lines`` as it becomes true (a ``batch`` line only
    after its group's commit), so the caller can print them however the run
    ends. Returns how many entries were left. Without ``apply`` nothing is written.
    """
    identifiers = list(
        session.scalars(
            select(Intake.intake_id)
            .where(
                Intake.status == IntakeStatus.REGISTERED,
                Intake.handover_team_root.is_not(None),
            )
            .order_by(Intake.intake_id)
        )
    )
    # The writer first, then coverage: no enqueue or flush changes it under the plan.
    intakes = {identifier: _refresh_delivery(session, identifier) for identifier in identifiers}
    holders = _original_holders(session)
    written_pools, healthy_pools = _live_copy_pools(session)
    tag_holders, sealed = _tag_holders(session)
    left = 0
    batches: dict[str, dict[str, tuple[str, tuple[_DeliveryTagFile, ...]]]] = {}
    for identifier in identifiers:
        intake = intakes[identifier]
        originals = holders.get(identifier, set())
        pools = sorted(
            {pool for bundle_id, _, _ in originals for pool in written_pools.get(bundle_id, ())}
        )
        if intake is None or not pools:
            continue
        try:
            tags = _read_delivery_tags(intake)
        except ArchiveEnqueueError as exc:
            lines.append(f"{identifier}: left: {exc}")
            left += 1
            continue
        wanted = {tag.member_name(identifier): tag.sha256 for tag in tags}
        holding = sorted(
            bundle_id
            for bundle_id, held in tag_holders.get(identifier, {}).items()
            if all(held.get(name) == digest for name, digest in wanted.items())
        )
        for pool in pools:
            if any(
                bundle_id in sealed and pool in healthy_pools.get(bundle_id, ())
                for bundle_id in holding
            ):
                continue
            pending = [
                bundle_id
                for bundle_id in holding
                if bundle_id not in sealed
                and pool
                in basis_pool_ids(
                    session.scalar(select(Bundle.group_basis).where(Bundle.id == bundle_id))
                )
            ]
            if pending:
                lines.append(f"{identifier} pool {pool}: pending: {pending[0]}")
                continue
            placed: tuple[str, str] | None = None
            for group in sorted(
                {
                    group
                    for bundle_id, group, _ in originals
                    if pool in written_pools.get(bundle_id, ())
                }
            ):
                artifactclass = min(cls for _, held_group, cls in originals if held_group == group)
                if compute_bundle_group(session, artifactclass)[0] == group:
                    placed = (group, artifactclass)
                    break
            if placed is None:
                lines.append(f"{identifier} pool {pool}: left: placement-changed")
                left += 1
                continue
            group, artifactclass = placed
            try:
                _require_rem_object_pools(session, artifactclass)
            except ArchiveEnqueueError as exc:
                lines.append(f"{identifier} pool {pool}: left: {exc}")
                left += 1
                continue
            lines.append(
                f"{identifier} pool {pool}: uncovered: tag set joins the batch of group {group}"
            )
            batches.setdefault(group, {})[identifier] = (artifactclass, tags)
    if apply:
        for group in sorted(batches):
            left += _write_group_batch(session, group, batches[group], lines)
    return left
