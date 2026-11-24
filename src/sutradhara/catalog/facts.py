"""Domain fact-recording API for catalog-producing job handlers.

The caller owns the transaction: these helpers may flush to allocate IDs and
surface uniqueness violations, but they never commit or roll back. Each helper
is idempotent on its natural fact key, so recording the same fact again updates
the existing occurrence when appropriate and never creates a duplicate row.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara.catalog.copies import add_bundle_copy, add_copy
from sutradhara.catalog.models import AssetDerivation, IngestItem, LogicalAsset
from sutradhara.catalog.types import AssetValidity, MediaKind
from sutradhara.rem_archive_cli import sha256_file

record_copy = add_copy
record_bundle_copy = add_bundle_copy

PREVIEW_INDEX_KIND = "preview-v1"
_PREVIEW_METADATA_KEY = "preview_v1"
_PREVIEW_FACT_KEYS = frozenset({"path", "sha256", "size"})
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")


def record_derivation(
    session: Session,
    *,
    source_item: IngestItem,
    output_path: Path,
    relpath: str,
    kind: str,
    artifactclass: str,
    media_kind: MediaKind,
    generated_by: str,
    digest: bytes | None = None,
) -> IngestItem:
    """Record a derived ingest occurrence and its provenance edge."""

    try:
        stat = output_path.stat()
    except OSError as exc:
        raise ValueError(f"derived output missing or inaccessible: {output_path}") from exc
    if not output_path.is_file() or stat.st_size <= 0:
        raise ValueError(f"derived output missing or empty: {output_path}")

    if digest is None:
        digest = sha256_file(output_path)
    asset = session.get(LogicalAsset, digest)
    if asset is None:
        asset = LogicalAsset(
            content_sha256=digest,
            size_bytes=stat.st_size,
            media_kind=media_kind,
            media_info={"derived_from_item_id": source_item.id, "kind": kind},
            validity=AssetValidity.UNVALIDATED,
        )
        session.add(asset)

    item = session.scalars(
        select(IngestItem).where(
            IngestItem.intake_id == source_item.intake_id,
            IngestItem.as_received_path == relpath,
        )
    ).one_or_none()
    metadata = {
        "source_path": str(output_path),
        "generated_by": generated_by,
        "source_item_id": source_item.id,
        "kind": kind,
    }
    if item is None:
        item = IngestItem(
            intake_id=source_item.intake_id,
            logical_asset_hash=digest,
            as_received_path=relpath,
            virtual_path=relpath,
            st_dev=getattr(stat, "st_dev", None),
            st_ino=getattr(stat, "st_ino", None),
            size_bytes=stat.st_size,
            artifactclass=artifactclass,
            item_metadata=metadata,
        )
        session.add(item)
        session.flush()
    else:
        item.logical_asset_hash = digest
        item.st_dev = getattr(stat, "st_dev", None)
        item.st_ino = getattr(stat, "st_ino", None)
        item.size_bytes = stat.st_size
        item.artifactclass = artifactclass
        item.item_metadata = {**(item.item_metadata or {}), **metadata}

    edge = session.scalars(
        select(AssetDerivation).where(
            AssetDerivation.derived_item_id == item.id,
            AssetDerivation.source_item_id == source_item.id,
            AssetDerivation.kind == kind,
        )
    ).one_or_none()
    if edge is None:
        session.add(
            AssetDerivation(
                derived_item_id=item.id,
                source_item_id=source_item.id,
                kind=kind,
            )
        )
    session.flush()
    return item


def record_index(
    session: Session,
    *,
    item: IngestItem,
    index_kind: str,
    sidecar_path: Path | None = None,
    metadata_key: str = "pfr_sidecar_path",
    value: Mapping[str, object] | None = None,
) -> None:
    """Record an index fact on an ingest item without creating a Copy.

    A sidecar index stores the pointer ``str(sidecar_path)`` under
    ``metadata_key``; its ``index_kind`` is validated but not persisted (the
    v1 metadata shape). The preview fact (``index_kind="preview-v1"``) stores
    the mapping ``{"path", "sha256", "size"}`` under ``preview_v1`` and takes
    no sidecar path. Every other combination is refused and stores nothing.
    """

    if value is not None:
        fact = _preview_value(value)
        if (
            index_kind != PREVIEW_INDEX_KIND
            or metadata_key != _PREVIEW_METADATA_KEY
            or sidecar_path is not None
            or fact is None
        ):
            raise ValueError(
                "a value is recorded only as index_kind 'preview-v1' under metadata_key "
                "'preview_v1', with no sidecar_path and exactly a relative POSIX path, a "
                "lowercase SHA-256 and a non-negative size"
            )
        item.item_metadata = {**(item.item_metadata or {}), _PREVIEW_METADATA_KEY: fact}
        return
    if index_kind == PREVIEW_INDEX_KIND:
        raise ValueError("index_kind 'preview-v1' requires a value")
    if not index_kind:
        raise ValueError("index_kind must be non-empty")
    if sidecar_path is None:
        raise ValueError(f"index_kind {index_kind!r} requires a sidecar_path")
    item.item_metadata = {**(item.item_metadata or {}), metadata_key: str(sidecar_path)}


def preview_fact(item: IngestItem) -> dict[str, object] | None:
    """Return the item's recorded preview fact, or None when none is validly recorded."""

    return _preview_value((item.item_metadata or {}).get(_PREVIEW_METADATA_KEY))


def _preview_value(raw: object) -> dict[str, object] | None:
    """Return a new mapping of the preview fact's three fields, or None if ``raw`` is not one."""

    if not isinstance(raw, Mapping) or set(raw) != _PREVIEW_FACT_KEYS:
        return None
    path, digest, size = raw["path"], raw["sha256"], raw["size"]
    if not isinstance(path, str) or "\0" in path:
        return None
    # An absolute path, a doubled or trailing slash and the empty path all
    # have an empty component.
    if any(part in ("", ".", "..") for part in path.split("/")):
        return None
    if not isinstance(digest, str) or _SHA256_HEX.fullmatch(digest) is None:
        return None
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        return None
    return {"path": path, "sha256": digest, "size": size}


def record_validity(
    session: Session,
    *,
    asset: LogicalAsset,
    validity: AssetValidity,
    note: str | None = None,
) -> None:
    """Record the latest decode/parse validity fact for an asset.

    Passing ``note=None`` intentionally clears any previous validity note.
    """

    asset.validity = validity
    asset.validity_note = note


__all__ = [
    "PREVIEW_INDEX_KIND",
    "preview_fact",
    "record_bundle_copy",
    "record_copy",
    "record_derivation",
    "record_index",
    "record_validity",
]
