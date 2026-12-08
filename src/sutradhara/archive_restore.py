"""Artifactclass-aware restore from bundle asset locators.

Restore policy is copy-independent: choose the first healthy locator according
to the artifactclass policy's ordered pool preference, extract bytes from that
copy's representation, and verify the plaintext SHA-256 against the logical
asset identity.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import selectors
import shutil
import subprocess
import tarfile
import tempfile
import threading
import time
from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any, BinaryIO, Protocol, cast
from uuid import uuid4

import zstandard as zstd
from sqlalchemy import select, update
from sqlalchemy.orm import Session, joinedload
from typing_extensions import Buffer

from sutradhara.artifactclass_policy import get_artifactclass_policy
from sutradhara.backend.port import (
    BackendError,
    BackendMediaError,
    ByteRange,
    StorageBackend,
    StreamingStorageBackend,
)
from sutradhara.catalog.models import (
    ArtifactClassPool,
    AssetLocator,
    Bundle,
    BundleMember,
    Copy,
    LogicalAsset,
    StagingTransform,
)
from sutradhara.catalog.types import AssetValidity, CopyHealth, is_content_hash
from sutradhara.durability import locator_artifactclass_filter
from sutradhara.evidence_recorder import record_media_damage
from sutradhara.jobs.runtime_observations import report_tape_locator
from sutradhara.keys import KEY_DOMAIN_ARCHIVE, KeyRegistry
from sutradhara.resource_control import run_managed
from sutradhara.restore import (
    RestoreIntegrityError as ChunkRestoreIntegrityError,
)
from sutradhara.restore import (
    atomic_write_verified_chunks,
)
from sutradhara.sealing.port import Representation
from sutradhara.sealing.rem_object import REM_OBJECT_CHUNK_SIZE
from sutradhara.staging import StagingError
from sutradhara.work_dirs import bundle_work_dir
from sutradhara_receive.member_name import (
    MemberNameError,
    escape_member_name,
    unescape_member_name,
)

_MAX_LOCAL_ARCHIVE_HEADER_BYTES = 16 * 1024 * 1024
# The 2026-07-07 MSL3040 field leg measured position/read operations at
# 103.3--110.0 s (including transfer), with an ordinary mount at 80 s.  Six
# hundred seconds is over 3x that measured ~190 s combined envelope, leaving
# room for a farther filemark and robot contention without weakening the
# separate streaming inactivity watchdog below.
_REM_STREAM_MOUNT_GRACE_SECONDS = float(
    os.environ.get("SUTRADHARA_REM_STREAM_MOUNT_GRACE_SECONDS", "600.0")
)
_REM_STREAM_INACTIVITY_TIMEOUT_SECONDS = 120.0
_REM_STREAM_EXIT_TIMEOUT_SECONDS = 10.0
_REM_STREAM_STDERR_LIMIT_BYTES = 64 * 1024
_REM_OBJECT_HEADER_BYTES = 128
_REM_OBJECT_MAX_METADATA_FRAME_BYTES = 16 * 1024 * 1024
_REM_OBJECT_MAX_KEY_FRAME_BYTES = 4096


class ArchiveRestoreError(Exception):
    """Base class for archive restore errors."""


class RestoreSourceUnavailable(ArchiveRestoreError):
    """No healthy copy could satisfy a restore request."""


class RestoreIntegrityError(ArchiveRestoreError):
    """Restored bytes do not match the logical asset hash."""

    def __init__(self, *args: object, causes: tuple[BaseException, ...] = ()) -> None:
        super().__init__(*args)
        self.causes = causes


class StoredMemberIntegrityError(ArchiveRestoreError):
    """A selected member range does not match its staged/member digest."""


class LogicalMemberIntegrityError(ArchiveRestoreError):
    """A clean stored member does not recover to its logical asset identity."""


class RestoreNameError(ArchiveRestoreError):
    """A customer member-name restore request could not be resolved."""


class RestoreSuspectAsset(ArchiveRestoreError):
    """A normal restore was refused because the asset is flagged suspect."""


class RestoreRejectedAsset(ArchiveRestoreError):
    """A normal restore was refused because the asset is rejected."""


@dataclass(frozen=True)
class RestoreResult:
    """Completed restore details."""

    asset_hash: bytes
    pool_id: str
    copy_id: int
    output_path: Path
    size_bytes: int


@dataclass(frozen=True)
class PlannedMember:
    """One typed copy/locator/transform candidate in a restore plan."""

    asset_hash: bytes
    expected_logical_size: int
    expected_stored_sha256: bytes
    pool_id: str
    copy: Copy
    locator: AssetLocator
    transforms: tuple[StagingTransform, ...]
    backend: StorageBackend
    buffered: bool


@dataclass(frozen=True)
class _RangedCiphertextPlan:
    """Rust-authenticated stored geometry and its exact envelope prefix."""

    byte_range: ByteRange
    authenticated_prefix: Path
    temporary_directory: tempfile.TemporaryDirectory[str]


class _ChunkIteratorReader(io.RawIOBase):
    """Adapt pull-driven chunks to the ``readinto`` API used by zstandard."""

    def __init__(self, chunks: Iterator[bytes]) -> None:
        self._chunks = chunks
        self._current = memoryview(b"")

    def readable(self) -> bool:
        return True

    def readinto(self, target: Buffer) -> int:
        view = memoryview(target).cast("B")
        while not self._current:
            try:
                chunk = next(self._chunks)
            except StopIteration:
                return 0
            if not isinstance(chunk, bytes):
                raise TypeError("archive member stream yielded a non-bytes chunk")
            self._current = memoryview(chunk)
        count = min(len(view), len(self._current))
        view[:count] = self._current[:count]
        self._current = self._current[count:]
        return count


class RestorePlan:
    """Built restore selection whose member streams execute only when opened.

    Single-asset plans contain ordered copy/locator candidates. Bundle plans
    contain the members of exactly one all-covering copy group. Streamable
    representations stay pull-driven; AEAD uses Remanence's authenticated
    stream helper, while D2 tar members lacking a block range retain the
    existing scratch/extractor machinery.
    """

    def __init__(
        self,
        members: list[PlannedMember],
        *,
        extractor: ArchiveExtractor,
        bundle_group: bool,
    ) -> None:
        self._members = tuple(members)
        self._extractor = extractor
        self._bundle_group = bundle_group
        self._bundle_temp: tempfile.TemporaryDirectory[str] | None = None
        self._bundle_paths: dict[bytes, Path] | None = None

    def __enter__(self) -> RestorePlan:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Release any shared buffered bundle materialization."""

        if self._bundle_temp is not None:
            self._bundle_temp.cleanup()
            self._bundle_temp = None
            self._bundle_paths = None

    def iter_members(self) -> Iterator[PlannedMember]:
        """Yield candidates in their selection order."""

        return iter(self._members)

    @contextmanager
    def open_member_stream(self, member: PlannedMember) -> Iterator[Iterator[bytes]]:
        """Yield verified logical plaintext chunks for one planned member."""

        if member not in self._members:
            raise ValueError("planned member does not belong to this restore plan")
        backend_config = member.copy.backend.config or {}
        library = backend_config.get("library_uuid")
        report_tape_locator(
            member.copy.native_locator,
            library=library if isinstance(library, (bytes, str)) else None,
        )
        with self._open_stored_stream(member) as stored_chunks:
            identity_is_logical = not any(item.reversible for item in member.transforms) and (
                member.expected_stored_sha256 == member.asset_hash
            )
            verified_stored = _verify_stored_chunks(
                stored_chunks,
                expected_sha256=member.expected_stored_sha256,
                copy_id=member.copy.id,
                mismatch_is_logical=identity_is_logical,
            )
            logical_chunks = _reverse_transform_chunks(verified_stored, member.transforms)
            yield _verify_logical_chunks(
                logical_chunks,
                expected_sha256=member.asset_hash,
                expected_size=member.expected_logical_size,
                copy_id=member.copy.id,
            )

    @contextmanager
    def _open_stored_stream(self, member: PlannedMember) -> Iterator[Iterator[bytes]]:
        if self._bundle_group and any(item.buffered for item in self._members):
            paths = self._ensure_buffered_bundle()
            with paths[member.asset_hash].open("rb") as handle:
                yield _file_chunks(handle)
            return
        if member.buffered:
            with tempfile.TemporaryDirectory(prefix=".sutradhara-plan-member-") as raw:
                path = Path(raw) / "stored"
                self._extractor.extract_to_path(
                    locator=member.locator,
                    copy=member.copy,
                    backend=member.backend,
                    destination=path,
                )
                with path.open("rb") as handle:
                    yield _file_chunks(handle)
            return
        if Representation(member.locator.representation) is Representation.REM_ENCRYPT_V1:
            if not isinstance(self._extractor, RemArchiveExtractor):
                raise ArchiveRestoreError(
                    "encrypted restore requires a streaming REM-OBJECT adapter"
                )
            with self._extractor.open_aead_member_stream(member) as chunks:
                yield chunks
            return
        with _open_locator_range_chunks(member) as chunks:
            yield chunks

    def _ensure_buffered_bundle(self) -> dict[bytes, Path]:
        if self._bundle_paths is not None:
            return self._bundle_paths
        self._bundle_temp = tempfile.TemporaryDirectory(prefix=".sutradhara-plan-bundle-")
        root = Path(self._bundle_temp.name)
        paths = {member.asset_hash: root / member.asset_hash.hex() for member in self._members}
        first = self._members[0]
        _extract_bundle_to_paths(
            self._extractor,
            locators=[member.locator for member in self._members],
            copy=first.copy,
            backend=first.backend,
            destinations=paths,
        )
        self._bundle_paths = paths
        return paths


class ArchiveExtractor(Protocol):
    """Per-copy archive extraction boundary."""

    def extract_to_path(
        self,
        *,
        locator: AssetLocator,
        copy: Copy,
        backend: StorageBackend,
        destination: Path,
    ) -> None:
        """Write the stored member bytes for one locator from one stored copy."""
        ...


class BundleArchiveExtractor(ArchiveExtractor, Protocol):
    """Extractor variant that can share copy materialization across members."""

    def extract_bundle_to_paths(
        self,
        *,
        locators: list[AssetLocator],
        copy: Copy,
        backend: StorageBackend,
        destinations: dict[bytes, Path],
    ) -> None:
        """Write several stored members from one bundle copy to paths keyed by hash."""
        ...


class LocalArchiveExtractor:
    """Extractor for d2 tar copies, local test archives, and offset locators."""

    def extract_to_path(
        self,
        *,
        locator: AssetLocator,
        copy: Copy,
        backend: StorageBackend,
        destination: Path,
    ) -> None:
        read_member_to_path(
            backend=backend,
            copy=copy,
            asset_locator=locator,
            dest=destination,
        )

    def extract_bundle_to_paths(
        self,
        *,
        locators: list[AssetLocator],
        copy: Copy,
        backend: StorageBackend,
        destinations: dict[bytes, Path],
    ) -> None:
        for locator in locators:
            self.extract_to_path(
                locator=locator,
                copy=copy,
                backend=backend,
                destination=destinations[locator.logical_asset_hash],
            )


class RemArchiveExtractor(LocalArchiveExtractor):
    """Extractor that delegates REM-OBJECT bundle extraction to the rem CLI."""

    def __init__(
        self,
        rem_bin: str | Path = "rem",
        *,
        keys: KeyRegistry | None = None,
    ) -> None:
        self._rem_bin = str(rem_bin)
        self._keys = keys or KeyRegistry()

    def extract_to_path(
        self,
        *,
        locator: AssetLocator,
        copy: Copy,
        backend: StorageBackend,
        destination: Path,
    ) -> None:
        read_member_to_path(
            backend=backend,
            copy=copy,
            asset_locator=locator,
            dest=destination,
            rem_bin=self._rem_bin,
            keys=self._keys,
        )

    def extract_bundle_to_paths(
        self,
        *,
        locators: list[AssetLocator],
        copy: Copy,
        backend: StorageBackend,
        destinations: dict[bytes, Path],
    ) -> None:
        if not locators:
            return
        representation = Representation(locators[0].representation)
        if representation is Representation.D2TAR_RAW:
            _extract_d2_bundle_to_paths(locators, copy, backend, destinations)
            return
        if representation in {Representation.REM_OBJECT_V1, Representation.REM_ENCRYPT_V1}:
            _extract_rem_object_bundle_with_rem_to_paths(
                backend=backend,
                copy=copy,
                locators=locators,
                destinations=destinations,
                rem_bin=self._rem_bin,
                keys=self._keys,
            )
            return
        super().extract_bundle_to_paths(
            locators=locators,
            copy=copy,
            backend=backend,
            destinations=destinations,
        )

    @contextmanager
    def open_aead_member_stream(self, member: PlannedMember) -> Iterator[Iterator[bytes]]:
        """Decrypt one planned AEAD member without materializing its stored object."""

        selected = select_private_epoch_for_copy(self._keys, member.copy.storage_metadata)
        with (
            self._keys.materialized_private_key(selected) as private_key,
            _open_rem_encrypt_plaintext_stream(
                backend=member.backend,
                copy=member.copy,
                locator=member.locator,
                rem_bin=self._rem_bin,
                private_key=private_key,
            ) as chunks,
        ):
            yield chunks


def read_member_to_path(
    backend: StorageBackend,
    copy: Any,
    asset_locator: Any,
    dest: Path,
    *,
    rem_bin: str | Path | None = None,
    keys: KeyRegistry | None = None,
    work_dir: Path | None = None,
) -> int:
    """Write one archive member's stored bytes to ``dest``.

    This is the shared member-read primitive for restore and build-time
    verification. It streams through a destination path so large members do not
    have to be held in memory; the bytes wrapper below is only for callers that
    already need an in-memory verification value.
    """
    native_locator = dict(asset_locator.native_locator)
    size = _size_bytes(native_locator)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if size == 0:
        dest.write_bytes(b"")
        return 0

    representation = Representation(asset_locator.representation)
    if representation is Representation.D2TAR_RAW:
        _extract_d2_to_path(asset_locator, copy, backend, dest)
        return size

    if "offset" in native_locator:
        if _try_extract_from_local_archive_to_path(backend, copy, asset_locator, dest):
            return size
        offset = int(native_locator["offset"])
        _copy_backend_range_to_path(
            backend,
            dict(copy.native_locator),
            offset,
            offset + size,
            dest,
        )
        return size

    if representation is Representation.REM_OBJECT_V1:
        start = member_byte_base(native_locator)
        _copy_backend_range_to_path(
            backend,
            dict(copy.native_locator),
            start,
            start + size,
            dest,
        )
        return size

    if representation is Representation.REM_ENCRYPT_V1:
        if rem_bin is None:
            copy_id = getattr(copy, "id", None)
            label = f"copy id={copy_id}" if copy_id is not None else "copy"
            raise ArchiveRestoreError(
                f"{label} representation {representation.value!r} requires a REM-OBJECT restore adapter"
            )
        _extract_rem_object_with_rem_to_path(
            backend=backend,
            copy=copy,
            locator=asset_locator,
            representation=representation,
            destination=dest,
            rem_bin=rem_bin,
            keys=keys or KeyRegistry(),
            work_dir=work_dir,
        )
        return size

    raise ArchiveRestoreError(f"unsupported archive representation {representation.value!r}")


def read_member_bytes(
    backend: StorageBackend,
    copy: Any,
    asset_locator: Any,
    *,
    work_dir: Path | None = None,
    rem_bin: str | Path | None = None,
    keys: KeyRegistry | None = None,
) -> bytes:
    """Return member bytes via ``read_member_to_path`` for verification tests."""
    with tempfile.TemporaryDirectory(
        prefix="sutradhara-member-read-",
        dir=work_dir,
    ) as raw_tmp:
        member_path = Path(raw_tmp) / "member"
        read_member_to_path(
            backend=backend,
            copy=copy,
            asset_locator=asset_locator,
            dest=member_path,
            rem_bin=rem_bin,
            keys=keys,
            work_dir=work_dir,
        )
        return member_path.read_bytes()


def build_restore_plan(
    session: Session,
    *,
    asset_hash: bytes,
    artifactclass: str,
    backends: dict[int, StorageBackend],
    extractor: ArchiveExtractor | None = None,
) -> RestorePlan:
    """Build ordered typed candidates using the user-restore selector."""

    from sutradhara.durability import AssetTarget
    from sutradhara.replication import select_source_candidates

    archive_extractor = extractor or LocalArchiveExtractor()
    locators = list(
        session.scalars(
            select(AssetLocator)
            .outerjoin(Bundle, AssetLocator.bundle_id == Bundle.id)
            .where(
                AssetLocator.logical_asset_hash == asset_hash,
                locator_artifactclass_filter(session, asset_hash, artifactclass),
            )
            .order_by(AssetLocator.id)
        )
    )
    locators_by_copy: dict[int, list[AssetLocator]] = {}
    for locator in locators:
        if locator.copy_id is not None:
            locators_by_copy.setdefault(locator.copy_id, []).append(locator)

    members: list[PlannedMember] = []
    # Parity with pre-RM0.2 restore_asset: only locators whose pool is in the
    # artifactclass restore pool order are eligible. The user-restore selector ranks
    # (never excludes) non-preferred pools, so without this gate a copy in an
    # excluded/retired pool would leak in as a last-resort restore source — a policy
    # divergence (not a corruption; bytes are still verified). RM0.2 diff-gate defect.
    policy = get_artifactclass_policy(session, artifactclass)
    pool_order = set(_restore_pool_order(session, artifactclass, policy.restore_preference))
    candidates = select_source_candidates(
        session,
        AssetTarget(asset_hash=asset_hash, artifactclass=artifactclass),
        purpose="user_restore",
    )
    for copy in candidates:
        if copy.health != CopyHealth.OK or copy.deleted_at is not None:
            continue
        backend = backends.get(copy.backend_id)
        if backend is None:
            continue
        for locator in locators_by_copy.get(copy.id, []):
            if locator.pool_id not in pool_order:
                continue
            members.append(
                _planned_member(
                    session,
                    locator=locator,
                    copy=copy,
                    backend=backend,
                    extractor=archive_extractor,
                )
            )
    return RestorePlan(members, extractor=archive_extractor, bundle_group=False)


def build_bundle_restore_plan(
    session: Session,
    *,
    asset_hashes: list[bytes],
    artifactclass: str,
    backends: dict[int, StorageBackend],
    extractor: BundleArchiveExtractor | ArchiveExtractor | None = None,
) -> RestorePlan:
    """Build one all-covering bundle group without cross-group retry."""

    archive_extractor = extractor or LocalArchiveExtractor()
    chosen = _choose_bundle_restore_group(
        session,
        asset_hashes,
        artifactclass,
        backends=backends,
    )
    if chosen is None:
        return RestorePlan([], extractor=archive_extractor, bundle_group=True)
    _pool_id, copy, backend, locator_by_hash = chosen
    members = [
        _planned_member(
            session,
            locator=locator_by_hash[asset_hash],
            copy=copy,
            backend=backend,
            extractor=archive_extractor,
        )
        for asset_hash in asset_hashes
    ]
    return RestorePlan(members, extractor=archive_extractor, bundle_group=True)


def _planned_member(
    session: Session,
    *,
    locator: AssetLocator,
    copy: Copy,
    backend: StorageBackend,
    extractor: ArchiveExtractor,
) -> PlannedMember:
    asset = session.get(LogicalAsset, locator.logical_asset_hash)
    if asset is None:
        raise RestoreSourceUnavailable(
            f"logical asset {locator.logical_asset_hash.hex()} disappeared while planning restore"
        )
    transforms = tuple(_locator_transforms(session, locator))
    stored_sha256 = _expected_stored_member_sha256(session, locator, transforms)
    representation = Representation(locator.representation)
    trusted_extractor = isinstance(extractor, (LocalArchiveExtractor, RemArchiveExtractor))
    buffered = (
        not trusted_extractor
        or (
            representation is Representation.REM_ENCRYPT_V1
            and not isinstance(extractor, RemArchiveExtractor)
        )
        or (
            representation is Representation.D2TAR_RAW
            and "block_range" not in locator.native_locator
        )
    )
    return PlannedMember(
        asset_hash=locator.logical_asset_hash,
        expected_logical_size=asset.size_bytes,
        expected_stored_sha256=stored_sha256,
        pool_id=locator.pool_id,
        copy=copy,
        locator=locator,
        transforms=transforms,
        backend=backend,
        buffered=buffered,
    )


def _expected_stored_member_sha256(
    session: Session,
    locator: AssetLocator,
    transforms: tuple[StagingTransform, ...],
) -> bytes:
    reversible = [transform for transform in transforms if transform.reversible]
    if reversible:
        return max(reversible, key=lambda item: item.step_order).stored_sha256
    if locator.bundle_id is not None:
        digest = session.scalar(
            select(BundleMember.file_sha256).where(
                BundleMember.bundle_id == locator.bundle_id,
                BundleMember.logical_asset_hash == locator.logical_asset_hash,
                BundleMember.member_path == locator.member_path,
            )
        )
        if digest is not None:
            return digest
    return locator.logical_asset_hash


def restore_asset(
    session: Session,
    *,
    asset_hash: bytes,
    artifactclass: str,
    destination: Path | str,
    backends: dict[int, StorageBackend],
    extractor: ArchiveExtractor | None = None,
    force_suspect: bool = False,
    force_rejected: bool = False,
) -> RestoreResult:
    """Restore one asset from the first candidate that reaches verified EOF."""
    execution_id = uuid4().hex
    if not is_content_hash(asset_hash):
        raise ValueError("asset_hash must be a 32-byte SHA-256 hash")
    check_asset_restore_allowed(
        session,
        asset_hash,
        force_suspect=force_suspect,
        force_rejected=force_rejected,
    )
    output_path = Path(destination).resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plan = build_restore_plan(
        session,
        asset_hash=asset_hash,
        artifactclass=artifactclass,
        backends=backends,
        extractor=extractor,
    )

    integrity_errors: list[str] = []
    causes: list[BaseException] = []
    # Defer reader-owned writes until all source contexts have closed. In
    # particular record_media_damage flushes, which must not hold SQLite's
    # writer slot while the next candidate's tape is read. The caller still
    # owns commit/rollback; this introduces no reader-side transaction boundary.
    observations: list[tuple[Copy, LogicalMemberIntegrityError | BackendMediaError]] = []
    try:
        with plan:
            for member in plan.iter_members():
                try:
                    with plan.open_member_stream(member) as chunks:
                        atomic_write_verified_chunks(
                            chunks,
                            output_path,
                            expected_sha256=member.asset_hash,
                            expected_size_bytes=member.expected_logical_size,
                        )
                    return RestoreResult(
                        asset_hash=asset_hash,
                        pool_id=member.pool_id,
                        copy_id=member.copy.id,
                        output_path=output_path,
                        size_bytes=member.expected_logical_size,
                    )
                except (LogicalMemberIntegrityError, BackendMediaError) as exc:
                    causes.append(exc)
                    observations.append((member.copy, exc))
                    integrity_errors.append(
                        f"copy id={member.copy.id} pool={member.pool_id}: {exc}"
                    )
                    continue
                except (
                    ArchiveRestoreError,
                    BackendError,
                    StagingError,
                    ChunkRestoreIntegrityError,
                ) as exc:
                    causes.append(exc)
                    integrity_errors.append(
                        f"copy id={member.copy.id} pool={member.pool_id}: {exc}"
                    )
                    continue
    finally:
        for copy, observation in observations:
            # Serialize refresh/application with other writers without committing
            # or opening a separate transaction. The no-op update takes SQLite's
            # writer slot only after tape I/O; the caller owns its release.
            session.execute(
                update(Copy)
                .where(Copy.id == copy.id)
                .values(health=Copy.health)
                .execution_options(synchronize_session=False)
            )
            session.refresh(copy)
            if isinstance(observation, LogicalMemberIntegrityError):
                if copy.health != CopyHealth.CORRUPT:
                    copy.health = CopyHealth.SUSPECT
            else:
                record_media_damage(
                    session,
                    copy,
                    detail=str(observation),
                    source="restore",
                    execution_id=execution_id,
                )

    if integrity_errors:
        raise RestoreIntegrityError(
            f"all candidate restores for asset {asset_hash.hex()} failed integrity: "
            + "; ".join(integrity_errors),
            causes=tuple(causes),
        )
    raise RestoreSourceUnavailable(
        f"no healthy locator for asset {asset_hash.hex()} in artifactclass {artifactclass!r}"
    )


def restore_assets_from_bundle(
    session: Session,
    *,
    asset_hashes: list[bytes],
    artifactclass: str,
    destination_dir: Path | str,
    backends: dict[int, StorageBackend],
    extractor: BundleArchiveExtractor | ArchiveExtractor | None = None,
    force_suspect: bool = False,
    force_rejected: bool = False,
) -> list[RestoreResult]:
    """Restore several members from one bundle copy with shared materialization.

    The caller supplies members that should be co-located in archive truth. The
    function chooses the first healthy copy, in artifactclass restore-pool order,
    that has locators for every requested hash. Each member still reverses its
    own staging transforms and verifies against its logical asset hash before a
    result is returned. If the tape daemon reports that a copy could not be read
    at its recorded position, mark it suspect and restore every requested member
    again from the next group. Other failures do not retry across groups.
    """
    execution_id = uuid4().hex
    if not asset_hashes:
        return []
    unique_hashes: list[bytes] = []
    seen: set[bytes] = set()
    for asset_hash in asset_hashes:
        if not is_content_hash(asset_hash):
            raise ValueError("asset_hashes must contain 32-byte SHA-256 hashes")
        if asset_hash in seen:
            continue
        check_asset_restore_allowed(
            session,
            asset_hash,
            force_suspect=force_suspect,
            force_rejected=force_rejected,
        )
        seen.add(asset_hash)
        unique_hashes.append(asset_hash)

    destination_root = Path(destination_dir).resolve()
    destination_root.mkdir(parents=True, exist_ok=True)
    media_errors: list[str] = []
    while True:
        plan = build_bundle_restore_plan(
            session,
            asset_hashes=unique_hashes,
            artifactclass=artifactclass,
            backends=backends,
            extractor=extractor,
        )
        with plan:
            members = list(plan.iter_members())
            if not members:
                if media_errors:
                    raise RestoreIntegrityError("; ".join(media_errors))
                hashes = ", ".join(asset_hash.hex() for asset_hash in unique_hashes)
                raise RestoreSourceUnavailable(
                    f"no healthy bundle copy can restore all requested assets for "
                    f"artifactclass {artifactclass!r}: {hashes}"
                )
            results_by_hash: dict[bytes, RestoreResult] = {}
            for member in members:
                output_path = destination_root / member.asset_hash.hex()
                try:
                    with plan.open_member_stream(member) as chunks:
                        atomic_write_verified_chunks(
                            chunks,
                            output_path,
                            expected_sha256=member.asset_hash,
                            expected_size_bytes=member.expected_logical_size,
                        )
                except BackendMediaError as exc:
                    record_media_damage(
                        session,
                        member.copy,
                        detail=str(exc),
                        source="restore",
                        execution_id=execution_id,
                    )
                    media_errors.append(
                        f"bundle restore copy id={member.copy.id} pool={member.pool_id}: {exc}"
                    )
                    break
                except (
                    ArchiveRestoreError,
                    BackendError,
                    StagingError,
                    ChunkRestoreIntegrityError,
                ) as exc:
                    raise RestoreIntegrityError(
                        "; ".join(
                            [
                                *media_errors,
                                f"bundle restore copy id={member.copy.id} pool={member.pool_id}: {exc}",
                            ]
                        )
                    ) from exc
                results_by_hash[member.asset_hash] = RestoreResult(
                    asset_hash=member.asset_hash,
                    pool_id=member.pool_id,
                    copy_id=member.copy.id,
                    output_path=output_path,
                    size_bytes=member.expected_logical_size,
                )
            else:
                return [results_by_hash[asset_hash] for asset_hash in asset_hashes]


def check_asset_restore_allowed(
    session: Session,
    asset_hash: bytes,
    *,
    force_suspect: bool,
    force_rejected: bool,
) -> None:
    """Apply the operator restore validity gate shared by tape and hdcache serves."""

    _check_asset_restore_allowed(
        session,
        asset_hash,
        force_suspect=force_suspect,
        force_rejected=force_rejected,
    )


def _check_asset_restore_allowed(
    session: Session,
    asset_hash: bytes,
    *,
    force_suspect: bool,
    force_rejected: bool,
) -> None:
    asset = session.get(LogicalAsset, asset_hash)
    if asset is None:
        return
    if asset.validity == AssetValidity.SUSPECT and not force_suspect:
        note = f": {asset.validity_note}" if asset.validity_note else ""
        raise RestoreSuspectAsset(
            f"asset {asset_hash.hex()} is flagged suspect{note}; use --force to restore anyway"
        )
    if asset.rejected_at is not None and not force_rejected:
        note = f": {asset.rejection_reason}" if asset.rejection_reason else ""
        raise RestoreRejectedAsset(
            f"asset {asset_hash.hex()} is rejected{note}; use --force-rejected to restore anyway"
        )


def resolve_member_asset_hash(
    session: Session,
    *,
    artifactclass: str,
    member_name: str,
) -> bytes:
    """Resolve a customer escaped member name to a logical asset hash.

    A restore request may legitimately quote any name the catalog records for
    a member, and they fall into two tiers, resolved in order:

    1. **Stored names** — the on-media name (``BundleMember.member_path``,
       which the naming ladder may have tagged) and the transform chain's
       ``stored_member_path``. These are what the customer manifest prints as
       ``stored_member_name``, and they are authoritative: a request that
       matches one names that member and stops there.
    2. **Logical names** — the pre-transform names in the chain
       (``StagingTransform.original_member_path``) and
       ``BundleMember.source_metadata["logical_path"]``, which is what the
       manifest prints as ``member_name``
       (``archive_fanout._customer_manifest_members``).

    The ``logical_path`` source was missing, and its absence is what made a
    tagged member unrestorable by the name on its own receipt: an
    untransformed member records no transform chain at all, so nothing in the
    catalog that this function read held its logical name. Resolving through
    the same field the receipt prints makes "the name on the receipt restores"
    true by construction rather than by convention.

    The tiers exist because a co-resident collision inside one class makes one
    string both a stored name and another member's logical name: the first
    arrival keeps ``IMG_0001.JPG`` while its neighbour is tagged, and both
    receipts print ``IMG_0001.JPG`` as ``member_name``. Flattening the tiers
    would make that string resolve to nothing, taking the *untagged* member's
    own stored name down with it. Stored-name precedence keeps every stored
    name resolving exactly as it did, so *the tier addition* can only turn
    failures into successes.

    That is a claim about the tier addition alone, not about the whole change,
    and one request that used to resolve *uniquely* now raises ``ambiguous``.
    ``original_member_path`` was previously read in the same breath as the
    stored names while the re-key tagged it, so where a compressed class
    staged ``images/disk.img`` into two bundles — tagged in the second by a
    co-resident from another class — only the untagged chain still carried the
    logical name, the match looked unique, and the first member's bytes came
    back without a word. Both members' receipts print ``images/disk.img`` as
    ``member_name``: the name named two assets all along, and surfacing that
    is the honest answer
    (``test_compressed_logical_name_main_resolved_uniquely_now_raises``).

    Names are **read, never re-derived** (design §3): resolution is equality
    against recorded strings. A tagged name is never reconstructed from the
    requested one, so a member whose literal name happens to look like a
    tagged name still needs no special case.
    """
    try:
        canonical = escape_member_name(unescape_member_name(member_name))
    except MemberNameError as exc:
        raise RestoreNameError(f"invalid escaped member name {member_name!r}: {exc}") from exc

    stored: set[bytes] = set(
        session.scalars(
            select(StagingTransform.logical_asset_hash).where(
                StagingTransform.artifactclass == artifactclass,
                StagingTransform.stored_member_path == canonical,
            )
        )
    )
    stored.update(
        session.scalars(
            select(BundleMember.logical_asset_hash).where(
                BundleMember.artifactclass == artifactclass,
                BundleMember.member_path == canonical,
            )
        )
    )
    hashes = stored
    if not hashes:
        hashes = set(
            session.scalars(
                select(StagingTransform.logical_asset_hash).where(
                    StagingTransform.artifactclass == artifactclass,
                    StagingTransform.original_member_path == canonical,
                )
            )
        )
        hashes.update(
            session.scalars(
                select(BundleMember.logical_asset_hash).where(
                    BundleMember.artifactclass == artifactclass,
                    BundleMember.source_metadata["logical_path"].as_string() == canonical,
                )
            )
        )
    if not hashes:
        raise RestoreNameError(
            f"no catalog member {member_name!r} in artifactclass {artifactclass!r}"
        )
    if len(hashes) > 1:
        raise RestoreNameError(
            f"member name {member_name!r} is ambiguous in artifactclass "
            f"{artifactclass!r}: it names {len(hashes)} distinct assets. "
            + _ambiguity_hint(
                session,
                artifactclass=artifactclass,
                canonical=canonical,
                hashes=hashes,
            )
        )
    return next(iter(hashes))


def _ambiguity_hint(
    session: Session,
    *,
    artifactclass: str,
    canonical: str,
    hashes: set[bytes],
) -> str:
    """Tell the operator how to name the asset they meant.

    Co-resident members that share a logical name are distinguished by their
    ``stored_member_name`` on the receipt, so naming those is the actionable
    hint — but only when those names actually partition the assets, which
    takes two exclusions:

    * **the requested name is never recommended.** It is itself a stored name
      whenever the ambiguity arose in the stored tier — the same untagged name
      taken first in two different bundles — and an asset re-staged into a
      bundle where a co-resident held the name contributes its *tagged* name
      alongside. Recommending the name that just raised as its own remedy is
      worse than offering no name at all.
    * **a name shared by more than one of these assets picks out none of
      them.** Only a name owned by exactly one asset can be acted on.

    If what survives both exclusions does not leave every asset a name of its
    own, then no name distinguishes them and the asset hashes are the only
    thing that names them. Every command that takes ``--member-name`` takes a
    hex asset hash in its place (``archive restore``, ``pfr status``, ``pfr
    cut``, ``pfr reindex``), so the hashes are printed rather than merely
    referred to.
    """
    owners: dict[str, set[bytes]] = {}
    for member_path, logical_hash in session.execute(
        select(BundleMember.member_path, BundleMember.logical_asset_hash).where(
            BundleMember.artifactclass == artifactclass,
            BundleMember.logical_asset_hash.in_(hashes),
        )
    ):
        if member_path == canonical:
            continue
        owners.setdefault(member_path, set()).add(logical_hash)
    distinguishing = {
        member_path: next(iter(owned)) for member_path, owned in owners.items() if len(owned) == 1
    }
    if set(distinguishing.values()) == hashes:
        return "Restore by one of the stored member names instead: " + ", ".join(
            sorted(distinguishing)
        )
    return "No stored member name distinguishes them; restore by asset hash: " + ", ".join(
        sorted(digest.hex() for digest in hashes)
    )


def _locator_transforms(
    session: Session,
    locator: AssetLocator,
) -> list[StagingTransform]:
    if locator.bundle_id is None:
        return []
    member_id = session.scalar(
        select(StagingTransform.bundle_member_id)
        .where(
            StagingTransform.bundle_id == locator.bundle_id,
            StagingTransform.logical_asset_hash == locator.logical_asset_hash,
            StagingTransform.stored_member_path == locator.member_path,
        )
        .order_by(StagingTransform.step_order.desc())
        .limit(1)
    )
    if member_id is None:
        return []
    return list(
        session.scalars(
            select(StagingTransform)
            .where(
                StagingTransform.bundle_member_id == member_id,
            )
            .order_by(StagingTransform.step_order)
        )
    )


def _choose_bundle_restore_group(
    session: Session,
    asset_hashes: list[bytes],
    artifactclass: str,
    *,
    backends: dict[int, StorageBackend],
) -> tuple[str, Copy, StorageBackend, dict[bytes, AssetLocator]] | None:
    policy = get_artifactclass_policy(session, artifactclass)
    pool_order = _restore_pool_order(session, artifactclass, policy.restore_preference)
    pool_rank = {pool_id: index for index, pool_id in enumerate(pool_order)}
    if not pool_rank:
        return None
    # Member grain (§5): a locator counts only when its own asset sits in the
    # locator's bundle under this class (hash + class, never path or bundle
    # co-residence alone) — a group bundle may hold several classes, and the
    # Sony-split duplicate must resolve through its own class membership.
    locators = list(
        session.scalars(
            select(AssetLocator)
            .options(joinedload(AssetLocator.copy).joinedload(Copy.backend))
            .where(
                AssetLocator.logical_asset_hash.in_(asset_hashes),
                select(BundleMember.id)
                .where(
                    BundleMember.bundle_id == AssetLocator.bundle_id,
                    BundleMember.logical_asset_hash == AssetLocator.logical_asset_hash,
                    BundleMember.artifactclass == artifactclass,
                )
                .exists(),
            )
        )
    )
    grouped: dict[tuple[int, str, int, str], dict[bytes, AssetLocator]] = {}
    copy_by_key: dict[tuple[int, str, int, str], Copy] = {}
    for locator in locators:
        copy = locator.copy
        if (
            copy is None
            or copy.health != CopyHealth.OK
            or copy.deleted_at is not None
            or copy.bundle_id is None
            or locator.bundle_id is None
            or locator.pool_id not in pool_rank
            or copy.backend_id not in backends
        ):
            continue
        key = (pool_rank[locator.pool_id], locator.pool_id, copy.id, locator.bundle_id)
        grouped.setdefault(key, {}).setdefault(locator.logical_asset_hash, locator)
        copy_by_key[key] = copy
    wanted = set(asset_hashes)
    for key in sorted(grouped):
        locator_by_hash = grouped[key]
        if set(locator_by_hash) >= wanted:
            copy = copy_by_key[key]
            return key[1], copy, backends[copy.backend_id], locator_by_hash
    return None


def _extract_bundle_to_paths(
    extractor: ArchiveExtractor,
    *,
    locators: list[AssetLocator],
    copy: Copy,
    backend: StorageBackend,
    destinations: dict[bytes, Path],
) -> None:
    batch_method = getattr(extractor, "extract_bundle_to_paths", None)
    if callable(batch_method):
        batch_method(
            locators=locators,
            copy=copy,
            backend=backend,
            destinations=destinations,
        )
        return
    for locator in locators:
        extractor.extract_to_path(
            locator=locator,
            copy=copy,
            backend=backend,
            destination=destinations[locator.logical_asset_hash],
        )


def _restore_pool_order(
    session: Session,
    artifactclass: str,
    restore_preference: list[str],
) -> list[str]:
    order: list[str] = []
    seen: set[str] = set()
    for pool_id in restore_preference:
        if pool_id not in seen:
            seen.add(pool_id)
            order.append(pool_id)
    memberships = list(
        session.scalars(
            select(ArtifactClassPool)
            .where(
                ArtifactClassPool.artifactclass == artifactclass,
                ArtifactClassPool.active.is_(True),
            )
            .order_by(ArtifactClassPool.sort_order, ArtifactClassPool.pool_id)
        )
    )
    for membership in memberships:
        if membership.pool_id not in seen:
            seen.add(membership.pool_id)
            order.append(membership.pool_id)
    return order


def _extract_d2_to_path(
    locator: AssetLocator,
    copy: Copy,
    backend: StorageBackend,
    destination: Path,
) -> None:
    if "block_range" in locator.native_locator:
        raw_range = locator.native_locator["block_range"]
        if (
            isinstance(raw_range, list)
            and len(raw_range) == 2
            and "size_bytes" in locator.native_locator
        ):
            data_start = int(raw_range[0])
            size = int(locator.native_locator["size_bytes"])
            _copy_backend_range_to_path(
                backend,
                copy.native_locator,
                data_start,
                data_start + size,
                destination,
            )
            return
    with tempfile.TemporaryDirectory(prefix="sutradhara-d2-restore-") as raw_tmp:
        object_path = Path(raw_tmp) / "copy.tar"
        _materialize_copy_to_path(backend, copy, object_path)
        _extract_tar_member_to_path(object_path, locator.member_path, destination)


def _extract_d2_bundle_to_paths(
    locators: list[AssetLocator],
    copy: Copy,
    backend: StorageBackend,
    destinations: dict[bytes, Path],
) -> None:
    if all("block_range" in locator.native_locator for locator in locators):
        for locator in locators:
            _extract_d2_to_path(locator, copy, backend, destinations[locator.logical_asset_hash])
        return
    with tempfile.TemporaryDirectory(prefix="sutradhara-d2-bundle-restore-") as raw_tmp:
        object_path = Path(raw_tmp) / "copy.tar"
        _materialize_copy_to_path(backend, copy, object_path)
        for locator in locators:
            _extract_tar_member_to_path(
                object_path,
                locator.member_path,
                destinations[locator.logical_asset_hash],
            )


def _extract_tar_member_to_path(
    tar_path: Path,
    member_path: str,
    destination: Path,
) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tar_path, mode="r:*") as tar:
        handle = tar.extractfile(member_path)
        if handle is None:
            raise ArchiveRestoreError(f"tar member {member_path!r} is not a file")
        with destination.open("wb") as raw_out:
            shutil.copyfileobj(handle, raw_out, length=1024 * 1024)


def _try_extract_from_local_archive_to_path(
    backend: StorageBackend,
    copy: Copy,
    locator: AssetLocator,
    destination: Path,
) -> bool:
    header_len_raw = backend.read_range(copy.native_locator, ByteRange(0, 8))
    if len(header_len_raw) != 8:
        return False
    header_len = int.from_bytes(header_len_raw, "big")
    if header_len <= 0 or header_len > _MAX_LOCAL_ARCHIVE_HEADER_BYTES:
        return False
    try:
        header_bytes = backend.read_range(copy.native_locator, ByteRange(8, 8 + header_len))
        header = json.loads(header_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return False
    if not isinstance(header, dict) or header.get("format") != "sutradhara-local-archive-v1":
        return False
    if "offset" not in locator.native_locator or "size_bytes" not in locator.native_locator:
        raise ArchiveRestoreError("local archive locator is missing offset/size_bytes")
    offset = int(locator.native_locator["offset"])
    size = int(locator.native_locator["size_bytes"])
    if offset < 0 or size < 0:
        raise ArchiveRestoreError("local archive locator has negative offset/size_bytes")
    payload_start = 8 + header_len
    _copy_backend_range_to_path(
        backend,
        copy.native_locator,
        payload_start + offset,
        payload_start + offset + size,
        destination,
    )
    return True


@contextmanager
def _open_locator_range_chunks(member: PlannedMember) -> Iterator[Iterator[bytes]]:
    """Open the exact stored-member range and structurally own its source."""

    native = dict(member.locator.native_locator)
    size = _size_bytes(native)
    representation = Representation(member.locator.representation)
    if size == 0:
        yield iter(())
        return
    if representation is Representation.D2TAR_RAW:
        raw_range = native.get("block_range")
        if not isinstance(raw_range, list) or len(raw_range) != 2:
            raise ArchiveRestoreError("ranged D2 member is missing a valid block_range")
        start = int(raw_range[0])
    elif "offset" in native:
        start = _local_archive_member_start(member.backend, member.copy, member.locator)
    elif representation is Representation.REM_OBJECT_V1:
        start = member_byte_base(native)
    elif representation is Representation.RAW_BYTES and "block_range" in native:
        raw_range = native["block_range"]
        if not isinstance(raw_range, list) or len(raw_range) != 2:
            raise ArchiveRestoreError("RAW member has an invalid block_range")
        start = int(raw_range[0])
    else:
        start = 0
    if start < 0:
        raise ArchiveRestoreError(f"invalid backend member start {start}")
    byte_range = ByteRange(start, start + size)
    with _open_backend_range_chunks(
        member.backend,
        dict(member.copy.native_locator),
        byte_range,
    ) as chunks:
        yield _require_exact_range(chunks, byte_range.length)


def _local_archive_member_start(
    backend: StorageBackend,
    copy: Copy,
    locator: AssetLocator,
) -> int:
    native = dict(locator.native_locator)
    offset = int(native["offset"])
    if offset < 0:
        raise ArchiveRestoreError("local archive locator has a negative offset")
    header_len_raw = backend.read_range(copy.native_locator, ByteRange(0, 8))
    if len(header_len_raw) != 8:
        return offset
    header_len = int.from_bytes(header_len_raw, "big")
    if header_len <= 0 or header_len > _MAX_LOCAL_ARCHIVE_HEADER_BYTES:
        return offset
    try:
        header_bytes = backend.read_range(copy.native_locator, ByteRange(8, 8 + header_len))
        header = json.loads(header_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return offset
    if isinstance(header, dict) and header.get("format") == "sutradhara-local-archive-v1":
        return 8 + header_len + offset
    return offset


@contextmanager
def _open_backend_range_chunks(
    backend: StorageBackend,
    locator: dict[str, Any],
    byte_range: ByteRange,
) -> Iterator[Iterator[bytes]]:
    if isinstance(backend, StreamingStorageBackend):
        with backend.open_range_chunks(
            locator,
            byte_range,
            chunk_bytes=REM_OBJECT_CHUNK_SIZE,
        ) as chunks:
            yield chunks
        return
    materialized = getattr(backend, "open_materialized_range_chunks", None)
    if callable(materialized):
        with materialized(locator, byte_range, chunk_bytes=REM_OBJECT_CHUNK_SIZE) as chunks:
            yield chunks
        return

    @contextmanager
    def legacy_range_reader() -> Iterator[Iterator[bytes]]:
        def chunks() -> Iterator[bytes]:
            for cursor in range(byte_range.start, byte_range.end, REM_OBJECT_CHUNK_SIZE):
                end = min(cursor + REM_OBJECT_CHUNK_SIZE, byte_range.end)
                yield backend.read_range(locator, ByteRange(cursor, end))

        yield chunks()

    with legacy_range_reader() as chunks:
        yield chunks


@contextmanager
def _open_rem_encrypt_plaintext_stream(
    *,
    backend: StorageBackend,
    copy: Copy,
    locator: AssetLocator,
    rem_bin: str,
    private_key: Path,
) -> Iterator[Iterator[bytes]]:
    """Pipe a complete encrypted REM-OBJECT object through ``extract-stream``.

    Ciphertext is written on its own thread while the caller pulls plaintext
    from stdout.  Publication remains transactional in
    ``atomic_write_verified_chunks``: this producer raises after EOF unless the
    helper exits zero, so authenticated prefixes from a failed run are never
    committed.
    """

    native = dict(locator.native_locator)
    size = _size_bytes(native)
    if size == 0:
        yield iter(())
        return
    if not isinstance(backend, StreamingStorageBackend):
        raise ArchiveRestoreError(
            "REM-OBJECT AEAD streaming restore requires a native streaming backend"
        )
    command = [rem_bin, "archive", "extract-stream", "--private-key", str(private_key)]
    plaintext_range: tuple[int, int] | None = None
    if locator.bundle_id is not None or member_byte_base(native) != 0:
        plaintext_range = (member_byte_base(native), size)
        command.extend(["--range", f"{plaintext_range[0]}:{plaintext_range[1]}"])

    ranged_plan = None
    if locator.bundle_id is not None and plaintext_range is not None and size > 0:
        ranged_plan = _query_covering_stored_range(
            backend=backend,
            copy=copy,
            locator=locator,
            rem_bin=rem_bin,
            private_key=private_key,
            plaintext_start=plaintext_range[0],
            plaintext_len=plaintext_range[1],
        )
    ciphertext_range = _stored_object_range(copy)
    if ranged_plan is not None:
        ciphertext_range = ranged_plan.byte_range
        command.extend(
            [
                "--authenticated-prefix",
                str(ranged_plan.authenticated_prefix),
                "--stored-range-start",
                str(ciphertext_range.start),
            ]
        )

    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
    except OSError as exc:
        if ranged_plan is not None:
            ranged_plan.temporary_directory.cleanup()
        raise ArchiveRestoreError(f"cannot start rem archive extract-stream: {exc}") from exc
    if process.stdin is None or process.stdout is None or process.stderr is None:
        _terminate_and_reap(process)
        if ranged_plan is not None:
            ranged_plan.temporary_directory.cleanup()
        raise ArchiveRestoreError("rem archive extract-stream did not create all required pipes")
    stdin = process.stdin
    stdout = process.stdout
    stderr = process.stderr

    stop = threading.Event()
    writer_errors: list[Exception] = []
    stderr_parts: list[bytes] = []
    stderr_size = [0]
    last_activity = [time.monotonic()]
    streaming_started = [False]

    def pump_ciphertext() -> None:
        try:
            with _open_backend_range_chunks(
                backend,
                dict(copy.native_locator),
                ciphertext_range,
            ) as source_chunks:
                last_activity[0] = time.monotonic()
                streaming_started[0] = True
                chunks = source_chunks
                if not ciphertext_range.is_whole_object:
                    chunks = _require_exact_range(source_chunks, ciphertext_range.length)
                for chunk in chunks:
                    if stop.is_set():
                        break
                    if not isinstance(chunk, bytes):
                        raise TypeError("ciphertext backend stream yielded a non-bytes chunk")
                    _write_pipe_chunk(stdin, chunk, last_activity)
        except BrokenPipeError:
            # The helper reports the authoritative validation/write failure.
            pass
        except Exception as exc:  # retained and re-raised on the reader thread
            writer_errors.append(exc)
        finally:
            with suppress(OSError):
                stdin.close()

    def drain_stderr() -> None:
        try:
            while data := stderr.read(8192):
                remaining = _REM_STREAM_STDERR_LIMIT_BYTES - stderr_size[0]
                if remaining > 0:
                    stderr_parts.append(data[:remaining])
                    stderr_size[0] += min(len(data), remaining)
        except OSError:
            pass

    writer = threading.Thread(
        target=pump_ciphertext,
        name="sutradhara-rem-ciphertext-pump",
        daemon=True,
    )
    stderr_reader = threading.Thread(
        target=drain_stderr,
        name="sutradhara-rem-stderr-drain",
        daemon=True,
    )
    writer.start()
    stderr_reader.start()
    plaintext = _iter_rem_plaintext(
        process,
        writer=writer,
        stderr_reader=stderr_reader,
        writer_errors=writer_errors,
        stderr_parts=stderr_parts,
        last_activity=last_activity,
        streaming_started=streaming_started,
    )
    try:
        yield plaintext
    finally:
        plaintext.close()
        stop.set()
        _terminate_and_reap(process)
        with suppress(OSError):
            stdin.close()
        writer.join(_REM_STREAM_EXIT_TIMEOUT_SECONDS)
        with suppress(OSError):
            stdout.close()
        with suppress(OSError):
            stderr.close()
        stderr_reader.join(_REM_STREAM_EXIT_TIMEOUT_SECONDS)
        if ranged_plan is not None:
            ranged_plan.temporary_directory.cleanup()


def _write_pipe_chunk(handle: IO[bytes], chunk: bytes, last_activity: list[float]) -> None:
    """Write one ciphertext chunk completely without allocating another copy."""

    remaining = memoryview(chunk)
    while remaining:
        written = handle.write(remaining)
        if written is None or written <= 0:
            raise BrokenPipeError("rem archive extract-stream stdin accepted no bytes")
        remaining = remaining[written:]
        last_activity[0] = time.monotonic()


def _stored_object_range(copy: Copy) -> ByteRange:
    """Return the complete stored-object range without guessing its endpoint."""

    size = copy.storage_metadata.get("stored_size_bytes")
    if isinstance(size, int) and size > 0:
        return ByteRange(0, size)
    return ByteRange(0, 0)


def _query_covering_stored_range(
    *,
    backend: StorageBackend,
    copy: Copy,
    locator: AssetLocator,
    rem_bin: str,
    private_key: Path,
    plaintext_start: int,
    plaintext_len: int,
) -> _RangedCiphertextPlan | None:
    """Ask Rust for a member's covering stored range, degrading on absence."""

    temporary_directory = tempfile.TemporaryDirectory(prefix="sutradhara-rem-prefix-")
    prefix_path = Path(temporary_directory.name) / "authenticated-prefix.rem-object"
    object_id = str(copy.native_locator.get("object_id", copy.id))
    file_id = locator.member_path
    try:
        prefix_len = _write_rem_encrypt_authenticated_prefix(
            backend,
            dict(copy.native_locator),
            prefix_path,
        )
        with prefix_path.open("rb") as prefix:
            completed = subprocess.run(
                [
                    rem_bin,
                    "archive",
                    "covering-range",
                    "--private-key",
                    str(private_key),
                    "--object-id",
                    object_id,
                    "--file-id",
                    file_id,
                    "--range",
                    f"{plaintext_start}:{plaintext_len}",
                ],
                stdin=prefix,
                capture_output=True,
                text=False,
                check=False,
                timeout=_REM_STREAM_EXIT_TIMEOUT_SECONDS,
            )
        if completed.returncode != 0:
            raise ValueError("covering-range query is unavailable")
        report = json.loads(completed.stdout)
        if not isinstance(report, dict):
            raise ValueError("covering-range response is not an object")
        expected = {
            "command": "archive covering-range",
            "status": "ok",
            "object_id": object_id,
            "file_id": file_id,
            "plaintext_start": plaintext_start,
            "plaintext_len": plaintext_len,
            "authenticated_prefix_len": prefix_len,
        }
        if any(report.get(name) != value for name, value in expected.items()):
            raise ValueError("covering-range response does not match its request")
        start = report.get("stored_range_start")
        length = report.get("stored_range_len")
        end = report.get("stored_range_end")
        if not all(type(value) is int for value in (start, length, end)):
            raise ValueError("covering-range response has invalid stored geometry")
        start = cast(int, start)
        length = cast(int, length)
        end = cast(int, end)
        if start < prefix_len or length <= 0 or end != start + length:
            raise ValueError("covering-range response has inconsistent stored geometry")
        stored_size = copy.storage_metadata.get("stored_size_bytes")
        if isinstance(stored_size, int) and stored_size > 0 and end > stored_size:
            raise ValueError("covering-range response exceeds the stored object")
        return _RangedCiphertextPlan(
            byte_range=ByteRange(start, end),
            authenticated_prefix=prefix_path,
            temporary_directory=temporary_directory,
        )
    except (
        ArchiveRestoreError,
        OSError,
        subprocess.SubprocessError,
        ValueError,
        json.JSONDecodeError,
    ):
        temporary_directory.cleanup()
        return None


def _write_rem_encrypt_authenticated_prefix(
    backend: StorageBackend,
    locator: dict[str, Any],
    destination: Path,
) -> int:
    """Copy only the bounded REM-OBJECT header/key/metadata prefix for Rust to authenticate."""

    header_range = ByteRange(0, _REM_OBJECT_HEADER_BYTES)
    header = backend.read_range(locator, header_range)
    if len(header) != _REM_OBJECT_HEADER_BYTES:
        raise ArchiveRestoreError("encrypted REM-OBJECT object has a truncated scalar header")
    metadata_len = int.from_bytes(header[0x30:0x38], "big")
    key_frame_len = int.from_bytes(header[0x3C:0x40], "big") if header[6] == 2 else 0
    if not 17 <= metadata_len <= _REM_OBJECT_MAX_METADATA_FRAME_BYTES:
        raise ArchiveRestoreError("encrypted REM-OBJECT object has invalid metadata framing")
    if key_frame_len > _REM_OBJECT_MAX_KEY_FRAME_BYTES:
        raise ArchiveRestoreError("encrypted REM-OBJECT object has invalid key framing")
    prefix_len = _REM_OBJECT_HEADER_BYTES + key_frame_len + metadata_len
    remainder_range = ByteRange(_REM_OBJECT_HEADER_BYTES, prefix_len)
    with destination.open("xb") as output:
        output.write(header)
        with _open_backend_range_chunks(backend, locator, remainder_range) as source_chunks:
            for chunk in _require_exact_range(source_chunks, remainder_range.length):
                output.write(chunk)
    return prefix_len


def _iter_rem_plaintext(
    process: subprocess.Popen[bytes],
    *,
    writer: threading.Thread,
    stderr_reader: threading.Thread,
    writer_errors: list[Exception],
    stderr_parts: list[bytes],
    last_activity: list[float],
    streaming_started: list[bool],
) -> Generator[bytes, None, None]:
    """Yield helper stdout and require clean ciphertext input plus exit zero."""

    if process.stdout is None:
        raise ArchiveRestoreError("REM-OBJECT extractor did not expose a stdout stream")
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    try:
        while True:
            if writer_errors:
                _terminate_and_reap(process)
                break
            ready = selector.select(timeout=0.25)
            if ready:
                chunk = process.stdout.read(REM_OBJECT_CHUNK_SIZE)
                if not chunk:
                    break
                last_activity[0] = time.monotonic()
                yield chunk
                continue
            if process.poll() is not None:
                # A final select/read observes any bytes buffered before exit.
                chunk = process.stdout.read(REM_OBJECT_CHUNK_SIZE)
                if chunk:
                    last_activity[0] = time.monotonic()
                    yield chunk
                    continue
                break
            timeout_seconds = (
                _REM_STREAM_INACTIVITY_TIMEOUT_SECONDS
                if streaming_started[0]
                else _REM_STREAM_MOUNT_GRACE_SECONDS
            )
            if time.monotonic() - last_activity[0] > timeout_seconds:
                _terminate_and_reap(process)
                raise ArchiveRestoreError(
                    "rem archive extract-stream exceeded its inactivity timeout"
                )
    finally:
        selector.close()

    try:
        returncode = process.wait(timeout=_REM_STREAM_EXIT_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired as exc:
        _terminate_and_reap(process)
        raise ArchiveRestoreError("rem archive extract-stream did not exit after EOF") from exc
    writer.join(_REM_STREAM_EXIT_TIMEOUT_SECONDS)
    stderr_reader.join(_REM_STREAM_EXIT_TIMEOUT_SECONDS)
    if writer.is_alive():
        raise ArchiveRestoreError("ciphertext writer did not stop after helper exit")
    if stderr_reader.is_alive():
        raise ArchiveRestoreError("helper diagnostic reader did not stop after helper exit")
    if writer_errors:
        error = writer_errors[0]
        if isinstance(error, BackendMediaError):
            raise error
        raise ArchiveRestoreError(f"ciphertext backend stream failed: {error}") from error
    if returncode != 0:
        diagnostic = b"".join(stderr_parts).decode("utf-8", errors="replace").strip()
        raise ArchiveRestoreError(
            f"rem archive extract-stream failed (exit {returncode}): {diagnostic[:500]!r}"
        )


def _terminate_and_reap(process: subprocess.Popen[bytes]) -> None:
    """Terminate a stream helper within bounded waits and require reaping."""

    if process.poll() is not None:
        return
    with suppress(OSError):
        process.terminate()
    try:
        process.wait(timeout=_REM_STREAM_EXIT_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        with suppress(OSError):
            process.kill()
        try:
            process.wait(timeout=_REM_STREAM_EXIT_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired as exc:
            raise ArchiveRestoreError("rem archive extract-stream could not be reaped") from exc


def _require_exact_range(chunks: Iterator[bytes], expected_size: int) -> Iterator[bytes]:
    seen = 0
    for chunk in chunks:
        seen += len(chunk)
        if seen > expected_size:
            raise ArchiveRestoreError(
                f"backend member stream exceeded expected range size {expected_size}"
            )
        if chunk:
            yield chunk
    if seen != expected_size:
        raise ArchiveRestoreError(
            f"backend member stream returned {seen} bytes, expected {expected_size}"
        )


def _verify_stored_chunks(
    chunks: Iterator[bytes],
    *,
    expected_sha256: bytes,
    copy_id: int,
    mismatch_is_logical: bool = False,
) -> Iterator[bytes]:
    digest = hashlib.sha256()
    for chunk in chunks:
        digest.update(chunk)
        yield chunk
    actual = digest.digest()
    if actual != expected_sha256:
        message = (
            f"copy id={copy_id} stored-member SHA-256 {actual.hex()} != {expected_sha256.hex()}"
        )
        if mismatch_is_logical:
            raise LogicalMemberIntegrityError(message)
        raise StoredMemberIntegrityError(message)


def _reverse_transform_chunks(
    chunks: Iterator[bytes],
    transforms: tuple[StagingTransform, ...],
) -> Iterator[bytes]:
    current = chunks
    for transform in sorted(transforms, key=lambda item: item.step_order, reverse=True):
        if not transform.reversible:
            continue
        if transform.kind == "zstd-file-v1":
            current = _decompress_zstd_chunks(current)
            continue
        raise StagingError(f"unsupported reversible transform {transform.kind!r}")
    return current


def _decompress_zstd_chunks(chunks: Iterator[bytes]) -> Iterator[bytes]:
    reader = _ChunkIteratorReader(chunks)
    try:
        with zstd.ZstdDecompressor().stream_reader(
            cast(BinaryIO, reader), closefd=False
        ) as decompressed:
            while chunk := decompressed.read(REM_OBJECT_CHUNK_SIZE):
                yield chunk
    except zstd.ZstdError as exc:
        raise StagingError("zstd decompression failed during restore") from exc


def _verify_logical_chunks(
    chunks: Iterator[bytes],
    *,
    expected_sha256: bytes,
    expected_size: int,
    copy_id: int,
) -> Iterator[bytes]:
    digest = hashlib.sha256()
    size = 0
    for chunk in chunks:
        digest.update(chunk)
        size += len(chunk)
        yield chunk
    actual = digest.digest()
    if size != expected_size:
        raise LogicalMemberIntegrityError(
            f"copy id={copy_id} logical size {size} != expected {expected_size}"
        )
    if actual != expected_sha256:
        raise LogicalMemberIntegrityError(
            f"copy id={copy_id} logical SHA-256 {actual.hex()} != {expected_sha256.hex()}"
        )


def _file_chunks(handle: Any) -> Iterator[bytes]:
    while chunk := handle.read(REM_OBJECT_CHUNK_SIZE):
        yield chunk


def _copy_backend_range_to_path(
    backend: StorageBackend,
    locator: dict[str, Any],
    start: int,
    end: int,
    destination: Path,
) -> None:
    """Copy a finite range in one opener session, preserving restore fallback errors."""
    if start < 0 or end < start:
        raise ArchiveRestoreError(f"invalid backend byte range [{start}, {end})")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("wb") as handle:
        if start == end:
            return
        total = 0
        try:
            with _open_backend_range_chunks(backend, locator, ByteRange(start, end)) as chunks:
                for chunk in chunks:
                    handle.write(chunk)
                    total += len(chunk)
        except ValueError as exc:
            raise ArchiveRestoreError(str(exc)) from exc
        if total != end - start:
            raise ArchiveRestoreError(
                f"backend returned {total} bytes for range [{start}, {end}), expected {end - start}"
            )


def _read_whole(backend: StorageBackend, copy: Any) -> bytes:
    return backend.read_range(copy.native_locator, ByteRange(0, 0))


def _materialize_copy_to_path(
    backend: StorageBackend,
    copy: Any,
    destination: Path,
) -> None:
    size = copy.storage_metadata.get("stored_size_bytes")
    if isinstance(size, int) and size >= 0:
        _copy_backend_range_to_path(backend, copy.native_locator, 0, size, destination)
        return
    destination.write_bytes(_read_whole(backend, copy))


def _extract_rem_object_with_rem_to_path(
    *,
    backend: StorageBackend,
    copy: Any,
    locator: Any,
    representation: Representation,
    destination: Path,
    rem_bin: str | Path,
    keys: KeyRegistry,
    work_dir: Path | None = None,
) -> None:
    with tempfile.TemporaryDirectory(prefix="sutradhara-restore-", dir=work_dir) as raw:
        temp_dir = Path(raw)
        object_path = temp_dir / "bundle.rem-object"
        _materialize_copy_to_path(backend, copy, object_path)
        _extract_rem_object_materialized_member_to_path(
            object_path=object_path,
            copy=copy,
            locator=locator,
            representation=representation,
            destination=destination,
            rem_bin=rem_bin,
            keys=keys,
        )


def _extract_rem_object_bundle_with_rem_to_paths(
    *,
    backend: StorageBackend,
    copy: Copy,
    locators: list[AssetLocator],
    destinations: dict[bytes, Path],
    rem_bin: str | Path,
    keys: KeyRegistry,
) -> None:
    if not locators:
        return
    with bundle_work_dir("sutradhara-bundle-restore-") as raw:
        object_path = Path(raw) / "bundle.rem-object"
        _materialize_copy_to_path(backend, copy, object_path)
        for locator in locators:
            _extract_rem_object_materialized_member_to_path(
                object_path=object_path,
                copy=copy,
                locator=locator,
                representation=Representation(locator.representation),
                destination=destinations[locator.logical_asset_hash],
                rem_bin=rem_bin,
                keys=keys,
            )


def _extract_rem_object_materialized_member_to_path(
    *,
    object_path: Path,
    copy: Any,
    locator: Any,
    representation: Representation,
    destination: Path,
    rem_bin: str | Path,
    keys: KeyRegistry,
) -> None:
    """Extract one materialized member; an empty member has no first chunk."""
    member_path = _member_path(locator.native_locator)
    size = _size_bytes(locator.native_locator)
    with tempfile.TemporaryDirectory(prefix="sutradhara-rem-member-") as raw:
        dest_dir = Path(raw) / "out"
        dest_dir.mkdir()
        cmd = [
            str(rem_bin),
            "archive",
            "extract",
            "--object",
            str(object_path),
            "--dest",
            str(dest_dir),
            "--path",
            member_path,
        ]
        if size > 0:
            cmd.extend(["--first-chunk-lba", str(_first_chunk_lba(locator.native_locator))])
        cmd.extend(
            [
                "--file-size-bytes",
                str(size),
                "--range",
                f"0:{size}",
                "--overwrite",
            ]
        )
        format_plugin = _format_plugin(copy.storage_metadata)
        if format_plugin is not None:
            cmd.extend(["--format", format_plugin])
        if representation is Representation.REM_OBJECT_V1:
            cmd.extend(["--chunk-size", str(REM_OBJECT_CHUNK_SIZE)])
            _run_rem(cmd)
        elif representation is Representation.REM_ENCRYPT_V1:
            selected = select_private_epoch_for_copy(keys, copy.storage_metadata)
            with keys.materialized_private_key(selected) as private_key:
                cmd.extend(["--private-key", str(private_key)])
                _run_rem(cmd)
        else:
            raise ArchiveRestoreError(
                f"unsupported REM-OBJECT representation {representation.value!r}"
            )
        _copy_restored_member(dest_dir, member_path, destination)


def _member_path(locator: dict[str, Any]) -> str:
    value = locator.get("member_path")
    if not isinstance(value, str) or not value:
        raise ArchiveRestoreError("asset locator is missing member_path")
    return value


def member_byte_base(locator: dict[str, Any] | Mapping[str, Any]) -> int:
    """Return the object-relative byte offset where one REM-OBJECT member begins."""

    return _first_chunk_lba(locator) * REM_OBJECT_CHUNK_SIZE


def _first_chunk_lba(locator: dict[str, Any] | Mapping[str, Any]) -> int:
    value = locator.get("first_chunk_lba")
    if value is None:
        raise ArchiveRestoreError("REM-OBJECT asset locator is missing first_chunk_lba")
    result = int(value)
    if result < 0:
        raise ArchiveRestoreError(f"invalid first_chunk_lba {value!r}")
    return result


def _size_bytes(locator: dict[str, Any]) -> int:
    value = locator.get("size_bytes")
    if value is None:
        raise ArchiveRestoreError("asset locator is missing size_bytes")
    result = int(value)
    if result < 0:
        raise ArchiveRestoreError(f"invalid size_bytes {value!r}")
    return result


def _recipient_epochs(storage_metadata: dict[str, Any]) -> tuple[str, ...]:
    value = storage_metadata.get("recipient_epochs")
    if (
        not isinstance(value, list)
        or not value
        or any(not isinstance(epoch, str) or not epoch for epoch in value)
    ):
        raise ArchiveRestoreError("encrypted archive copy has invalid recipient_epochs")
    if len(set(value)) != len(value):
        raise ArchiveRestoreError("encrypted archive copy has duplicate recipient_epochs")
    return tuple(value)


def select_private_epoch_for_copy(keys: KeyRegistry, storage_metadata: dict[str, Any]) -> str:
    recipients = _recipient_epochs(storage_metadata)
    try:
        return keys.select_private_epoch(recipients, domain=KEY_DOMAIN_ARCHIVE).key_id
    except (KeyError, RuntimeError, ValueError) as exc:
        raise ArchiveRestoreError(str(exc)) from exc


def _format_plugin(storage_metadata: dict[str, Any]) -> str | None:
    value = storage_metadata.get("format_plugin")
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise ArchiveRestoreError("copy format_plugin metadata must be a non-empty string")
    return value


def _run_rem(cmd: list[str]) -> None:
    result = run_managed(cmd, role="high", capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise ArchiveRestoreError(
            f"rem archive extract failed (exit {result.returncode}): "
            f"stdout={result.stdout.strip()[:500]!r} "
            f"stderr={result.stderr.strip()[:500]!r}"
        )


def _copy_restored_member(dest_dir: Path, member_path: str, destination: Path) -> None:
    candidate = dest_dir / member_path if member_path else None
    if candidate is not None and candidate.is_file():
        source = candidate
    else:
        files = [path for path in dest_dir.rglob("*") if path.is_file()]
        if len(files) != 1:
            raise ArchiveRestoreError(
                f"rem restore expected one file for member {member_path!r}, found {len(files)}"
            )
        source = files[0]
    destination.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as raw_in, destination.open("wb") as raw_out:
        shutil.copyfileobj(raw_in, raw_out, length=1024 * 1024)
