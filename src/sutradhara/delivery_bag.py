"""Each obligated delivery on tape as a whole BagIt bag.

A delivery's originals are archived as ``<intake_id>/data/<stored member path>``.
This module archives the delivery's BagIt tag files beside them, as
``<intake_id>/<file>``, in every batch that holds one of its originals, so that
what lies on tape under ``<intake_id>/`` is the bag the receive wrote. It also
gives ``bag-info.txt`` the receive's start in site time.

The tag set is defined, never listed from the folder: ``bagit.txt``,
``bag-info.txt``, ``manifest-sha256.txt``, ``tagmanifest-sha256.txt`` and every
other file ``tagmanifest-sha256.txt`` lists. Tag files are archived only to
pools of the REM-OBJECT family, whose flush checks each member's bytes against
its recorded digest.
"""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import os
import stat
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara.archive_bundle import _append, _as_utc
from sutradhara.archive_enqueue import ArchiveEnqueueError
from sutradhara.bundle_group import compute_bundle_group
from sutradhara.catalog.models import Bundle, BundleMember, Intake, LogicalAsset
from sutradhara.grpc.status import RECEIPTS_NAME
from sutradhara.intake_watch import TERMINAL_MARKERS
from sutradhara.occurrence import _originals, _stored_name
from sutradhara.retention import HANDOVER_RECEIPT_NAME
from sutradhara.sealing.port import Representation
from sutradhara.site_zone import site_zone
from sutradhara.verification_progress import VERIFICATION_PROGRESS_NAME
from sutradhara_receive import (
    BAG_INFO_NAME,
    DATA_DIR_NAME,
    MANIFEST_NAME,
    VERIFY_SIDECAR_NAME,
    ReceiveError,
)
from sutradhara_receive.core import BAGIT_NAME, TAGMANIFEST_NAME, _decode_bagit_path

_BAGGING_TIMEZONE_LABEL = "Bagging-Timezone"
_RECEIVE_STARTED_LABEL = "Receive-Started"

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


def _receive_start_labels(instant: dt.datetime) -> tuple[dt.datetime, dict[str, str]]:
    """Return a receive's start for ``bag_info_metadata`` and the labels to add to its result.

    The start is converted to the site zone, so ``Bagging-Date`` is the site
    date; ``Bagging-Timezone`` names that zone and ``Receive-Started`` carries
    the same instant to the second with its offset. A zone-less instant is UTC.
    An invalid zone setting never fails a receive: the instant is returned as
    given and no label is added.
    """
    try:
        zone = site_zone()
    except ValueError:
        return instant, {}
    local = cast(dt.datetime, _as_utc(instant)).astimezone(zone)
    return local, {
        _BAGGING_TIMEZONE_LABEL: zone.key,
        _RECEIVE_STARTED_LABEL: local.isoformat(timespec="seconds"),
    }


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


def _read_held_file(folder: Path, intake_id: str, name: str) -> tuple[bytes, bytes, int]:
    """Read one held file by name, without following a link; return bytes, digest, size."""
    path = folder / name
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except (FileNotFoundError, NotADirectoryError) as exc:
        raise _tag_hold(intake_id, name, f"is absent from {folder}") from exc
    except OSError as exc:
        if exc.errno != errno.ELOOP:
            raise
        raise _tag_hold(intake_id, name, "is a link, not a regular file") from exc
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise _tag_hold(intake_id, name, "is not a regular file")
        digest = hashlib.sha256()
        chunks: list[bytes] = []
        while chunk := os.read(descriptor, _READ_CHUNK_BYTES):
            digest.update(chunk)
            chunks.append(chunk)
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
    """Append every tag member the bundle lacks; return how many were appended."""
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
