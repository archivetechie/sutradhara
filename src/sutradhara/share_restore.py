"""One verified tape-to-stage-to-share path for CLI and console restores.

SUTRA_RESTORE_STAGING_ROOT is required and has no default. Reader-owned scratch
without an existing root parameter keeps its legacy allocation policy. Explicit
CLI destinations require no console destination configuration. Publication never
replaces an entry.
"""

from __future__ import annotations

import errno
import hashlib
import os
import secrets
import tempfile
import unicodedata
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import replace
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import BinaryIO

from sqlalchemy.orm import Session

from sutradhara.api.identity import Identity
from sutradhara.archive_restore import (
    ArchiveExtractor,
    ArchiveRestoreError,
    LogicalMemberIntegrityError,
    RestoreIntegrityError,
    RestoreRejectedAsset,
    RestoreResult,
    RestoreSourceUnavailable,
    RestoreSuspectAsset,
    StoredMemberIntegrityError,
    build_restore_plan,
    check_asset_restore_allowed,
    restore_asset,
)
from sutradhara.backend.port import (
    BackendNotFoundError,
    BackendStoredCorruptError,
    BackendUnavailableError,
    StorageBackend,
)
from sutradhara.catalog.models import LogicalAsset
from sutradhara.catalog.types import is_content_hash
from sutradhara.handover_fs import rename_noreplace
from sutradhara.hdcache.manager import (
    PrivacyOverride,
    RestoreDenied,
    _check_privacy_gate,
    bind_restore_event_sink_to_session,
    restore_config_from_env,
)
from sutradhara.restore import RestoreIntegrityError as ChunkIntegrityError

STOPPED = "Restore stopped. Restore again."
TAPE_READ_FAILED = (
    "The archive could not read this from tape, so nothing was restored. "
    "Try again later; if it keeps happening, tell the archive administrator."
)
MISSING = "The required tape is not available"
UNVERIFIED = "The file could not be verified"
STAGING_FULL = "The staging disk is full"
STAGING_NO_ROOM = "Not enough free space on the staging disk. Ask the archive team."
DESTINATION_FAILED = "The restored folder cannot be reached"
EXISTS = "A different file already exists here"
PRIVATE = "Private: restore by command"
PRIVACY_UNMAPPED = "Private mapping is not configured. Ask the archive team."


class ShareRestoreError(ArchiveRestoreError):
    """A failure with a public message safe for the Find request read model."""


class StagedCopyMismatch(ShareRestoreError):
    """The bytes copied from staging no longer match the verified asset."""

    TEMPLATE = (
        "{file} did not match its archived copy and was not put on the share. "
        "The archived copy is unaffected."
    )


class PublishedCleanupError(ShareRestoreError):
    """Publication succeeded; cleanup failed and must not erase the published fact."""

    def __init__(self, message: str, result: RestoreResult) -> None:
        super().__init__(message)
        self.result = result


class ShareSaveUnconfirmed(PublishedCleanupError):
    """The file is visible but its parent directory could not be synced."""

    TEMPLATE = "The share did not confirm the save of {file}. Check the file at {location}."


def restore_backends(session: Session, artifactclass: str) -> dict[int, StorageBackend]:
    """Use the archive CLI's existing preference-plus-active backend resolution."""
    from sutradhara.artifactclass_policy import get_artifactclass_policy
    from sutradhara.cli.archive import _restore_backends

    return _restore_backends(
        session, artifactclass, get_artifactclass_policy(session, artifactclass).restore_preference
    )


def destination_roots() -> tuple[Path, str, str | None]:
    """Read required share/restored roots and optional UNC restored-directory root.

    SUTRA_SHARE_ROOT and SUTRA_RESTORED_ROOT have no default here.
    SUTRA_RESTORED_DISPLAY_ROOT defaults to absent (JSON null).
    """
    share = os.environ.get("SUTRA_SHARE_ROOT")
    restored = os.environ.get("SUTRA_RESTORED_ROOT")
    if not share or not restored:
        raise ValueError("restore destination is not configured")
    base, root = Path(share), Path(restored)
    if not base.is_absolute() or not root.is_absolute() or ".." in base.parts or ".." in root.parts:
        raise ValueError("restore destination must be absolute")
    relative = root.relative_to(base).as_posix()
    if relative == ".":
        raise ValueError("restored directory must be below share root")
    display = os.environ.get("SUTRA_RESTORED_DISPLAY_ROOT") or None
    if display is not None:
        display = display.rstrip("\\")
        if (
            not display.startswith("\\\\")
            or not PureWindowsPath(display).is_absolute()
            or "/" in display
            or ".." in display.split("\\")
        ):
            raise ValueError("restore display root must be UNC")
    return root, relative, display


def failure_message(error: BaseException, *, destination: bool = False) -> str:
    """Classify positive typed evidence, never helper output or aggregate names."""
    if isinstance(error, ShareRestoreError):
        return str(error)
    if isinstance(error, RestoreIntegrityError):
        messages = [failure_message(cause, destination=destination) for cause in error.causes]
        return messages[0] if messages and len(set(messages)) == 1 else STOPPED
    if isinstance(error, BackendUnavailableError):
        return TAPE_READ_FAILED
    if isinstance(error, RestoreSourceUnavailable):
        return MISSING
    if isinstance(error, BackendNotFoundError):
        cause = error.__cause__
        if cause is None or isinstance(cause, FileNotFoundError):
            return MISSING
        # S3 wraps every object-open failure in BackendNotFoundError. Only a
        # typed service response identifying absence is positive missing evidence.
        try:
            from botocore.exceptions import ClientError  # type: ignore[import-untyped]
        except ImportError:
            return STOPPED

        if isinstance(cause, ClientError) and str(cause.response.get("Error", {}).get("Code")) in {
            "NoSuchKey",
            "NoSuchBucket",
            "NotFound",
            "404",
        }:
            return MISSING
        return STOPPED
    if isinstance(
        error,
        (
            LogicalMemberIntegrityError,
            StoredMemberIntegrityError,
            ChunkIntegrityError,
            BackendStoredCorruptError,
        ),
    ):
        return UNVERIFIED
    if isinstance(error, OSError):
        if destination:
            return EXISTS if error.errno == errno.EEXIST else DESTINATION_FAILED
        if error.errno == errno.ENOSPC:
            return STAGING_FULL
    if error.__cause__ is not None:
        return failure_message(error.__cause__, destination=destination)
    return STOPPED


def check_eligibility(
    session: Session,
    *,
    asset_hash: bytes,
    artifactclass: str,
    size_bytes: int | None = None,
    backends: dict[int, StorageBackend],
    extractor: ArchiveExtractor | None = None,
    identity_or_override: Identity | PrivacyOverride | None = None,
    force_suspect: bool = False,
    force_rejected: bool = False,
) -> None:
    """Run the existing privacy, validity and source gates without reading bytes."""
    if not is_content_hash(asset_hash):
        raise ShareRestoreError(STOPPED)
    asset = session.get(LogicalAsset, asset_hash)
    if (
        asset is None
        or asset.size_bytes < 0
        or (size_bytes is not None and asset.size_bytes != size_bytes)
    ):
        raise ShareRestoreError(STOPPED)
    _check_privacy_gate(
        session,
        asset_hash,
        artifactclass=artifactclass,
        identity_or_override=identity_or_override,
        config=bind_restore_event_sink_to_session(restore_config_from_env(), session),
    )
    check_asset_restore_allowed(
        session, asset_hash, force_suspect=force_suspect, force_rejected=force_rejected
    )
    with build_restore_plan(
        session,
        asset_hash=asset_hash,
        artifactclass=artifactclass,
        backends=backends,
        extractor=extractor,
    ) as plan:
        if not any(plan.iter_members()):
            raise RestoreSourceUnavailable(MISSING)


def eligibility_reason(error: BaseException) -> str:
    """Return a console-safe admission refusal without operator diagnostics."""
    if isinstance(error, RestoreDenied) and error.denial_kind == "privacy_unmapped":
        return PRIVACY_UNMAPPED
    if isinstance(error, (RestoreDenied, RestoreSuspectAsset, RestoreRejectedAsset)):
        return PRIVATE
    message = failure_message(error)
    return (
        message
        if message
        in {
            STOPPED,
            TAPE_READ_FAILED,
            MISSING,
            UNVERIFIED,
            STAGING_FULL,
            STAGING_NO_ROOM,
            DESTINATION_FAILED,
            EXISTS,
        }
        else STOPPED
    )


def relative_path(value: str) -> PurePosixPath:
    """Accept ordinary dotfiles while rejecting traversal and foreign separators."""
    if not value or "\\" in value or "\0" in value or PureWindowsPath(value).drive:
        raise ShareRestoreError(STOPPED)
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in ("", ".", "..") for part in value.split("/")):
        raise ShareRestoreError(STOPPED)
    return path


def checked_destination(destination: Path, *, root: Path | None = None) -> Path:
    """Refuse visible symlinks before creating parents or publishing any bytes."""
    if ".." in destination.parts:
        raise ShareRestoreError(STOPPED)
    destination = destination.absolute()
    if root is not None and not destination.is_relative_to(root.absolute()):
        raise ShareRestoreError(STOPPED)
    for ancestor in (*reversed(destination.parents), destination):
        if ancestor.is_symlink():
            raise ShareRestoreError(DESTINATION_FAILED)
    if destination.exists():
        raise ShareRestoreError(EXISTS)
    return destination


def staging_root() -> Path:
    """Validate required staging configuration without allocating or reading bytes."""
    configured = os.environ.get("SUTRA_RESTORE_STAGING_ROOT")
    if not configured:
        raise ShareRestoreError("SUTRA_RESTORE_STAGING_ROOT is required")
    root = Path(configured)
    if not root.is_absolute() or not root.is_dir() or root.is_symlink():
        raise ShareRestoreError("SUTRA_RESTORE_STAGING_ROOT must be an absolute existing directory")
    return root


@contextmanager
def staging_run() -> Iterator[Path]:
    """Own exactly one staging directory, removed on every normal exit path."""
    root = staging_root()
    try:
        with tempfile.TemporaryDirectory(prefix="sutradhara-restore-", dir=root) as raw:
            yield Path(raw)
    except OSError as exc:
        raise ShareRestoreError(failure_message(exc)) from exc


def _copy_staged(
    staged: Path, output: BinaryIO, expected_sha256: bytes, expected_size_bytes: int
) -> None:
    """Verify what the destination accepts, keeping source failures distinct."""
    digest = hashlib.sha256()
    size = 0
    try:
        source = staged.open("rb")
    except OSError as exc:
        raise ShareRestoreError(failure_message(exc)) from exc
    try:
        while True:
            try:
                chunk = source.read(1024 * 1024)
            except OSError as exc:
                raise ShareRestoreError(failure_message(exc)) from exc
            if not chunk:
                break
            remaining = memoryview(chunk)
            while remaining:
                written = output.write(remaining)
                if not written or written < 0:
                    raise OSError(errno.EIO, "share write made no progress")
                digest.update(remaining[:written])
                size += written
                remaining = remaining[written:]
        if size != expected_size_bytes or digest.digest() != expected_sha256:
            raise StagedCopyMismatch
    except BaseException:
        with suppress(OSError):
            source.close()
        raise
    else:
        try:
            source.close()
        except OSError as exc:
            raise ShareRestoreError(failure_message(exc)) from exc


def restore_to_share(
    session: Session,
    *,
    asset_hash: bytes,
    artifactclass: str,
    destination: Path | str,
    backends: dict[int, StorageBackend],
    extractor: ArchiveExtractor | None = None,
    identity_or_override: Identity | PrivacyOverride | None = None,
    force_suspect: bool = False,
    force_rejected: bool = False,
    stage: Path | None = None,
    bound_root: Path | None = None,
    before_publish: Callable[[], None] | None = None,
) -> RestoreResult:
    """Verify on staging, close the reader, and durably publish without replacement.

    Workers supply a reader commit before share I/O. With no callback, the
    caller retains its existing transaction ownership (including CLI restores).
    """
    check_eligibility(
        session,
        asset_hash=asset_hash,
        artifactclass=artifactclass,
        backends=backends,
        extractor=extractor,
        identity_or_override=identity_or_override,
        force_suspect=force_suspect,
        force_rejected=force_rejected,
    )
    final = checked_destination(Path(destination), root=bound_root)
    if stage is None:
        with staging_run() as owned_stage:
            return restore_to_share(
                session,
                asset_hash=asset_hash,
                artifactclass=artifactclass,
                destination=final,
                backends=backends,
                extractor=extractor,
                identity_or_override=identity_or_override,
                force_suspect=force_suspect,
                force_rejected=force_rejected,
                stage=owned_stage,
                bound_root=bound_root,
                before_publish=before_publish,
            )
    staged = stage / "verified"
    try:
        asset = session.get(LogicalAsset, asset_hash)
        if asset is None:
            raise ShareRestoreError(STOPPED)
        # Staging holds one logical file at a time. S1 fixes the reserve at
        # max(1 GiB, 1%) for this release; it is not a request-total reservation.
        space = os.statvfs(stage)
        if space.f_bavail * space.f_frsize < asset.size_bytes + max(
            1024**3, asset.size_bytes // 100
        ):
            raise ShareRestoreError(STAGING_NO_ROOM)
        result = restore_asset(
            session,
            asset_hash=asset_hash,
            artifactclass=artifactclass,
            destination=staged,
            backends=backends,
            extractor=extractor,
            force_suspect=force_suspect,
            force_rejected=force_rejected,
        )
        if before_publish is not None:
            before_publish()
    except Exception as exc:
        raise ShareRestoreError(failure_message(exc)) from exc
    temporary: Path | None = None
    published = False
    synced = False
    try:
        checked_destination(final, root=bound_root)
        final.parent.mkdir(parents=True, exist_ok=True)
        # Exclude aliases of the requested name before creating anything on the share.
        final_key = unicodedata.normalize("NFKC", final.name).casefold()
        flags = (
            os.O_WRONLY
            | os.O_CREAT
            | os.O_EXCL
            | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_CLOEXEC", 0)
        )
        for _ in range(3):
            name = f".restore-{secrets.token_hex(8)}.tmp"
            if unicodedata.normalize("NFKC", name).casefold() == final_key:
                continue
            candidate = final.parent / name
            try:
                fd = os.open(candidate, flags, 0o600)
            except FileExistsError:
                continue
            temporary = candidate
            break
        else:
            raise ShareRestoreError(DESTINATION_FAILED)
        output = os.fdopen(fd, "wb")
        try:
            _copy_staged(staged, output, result.asset_hash, result.size_bytes)
            output.flush()
            os.fsync(output.fileno())
        except BaseException:
            with suppress(OSError):
                output.close()
            raise
        else:
            output.close()
        rename_noreplace(temporary, final)
        temporary = None
        published = True
        directory = os.open(final.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
            synced = True
        finally:
            try:
                os.close(directory)
            except OSError:
                # A failed sync takes precedence over a second error on close.
                if synced:
                    raise
    except StagedCopyMismatch as exc:
        raise StagedCopyMismatch(StagedCopyMismatch.TEMPLATE.format(file=final.name)) from exc
    except Exception as exc:
        if published:
            visible = replace(result, output_path=final)
            if not synced:
                raise ShareSaveUnconfirmed(
                    ShareSaveUnconfirmed.TEMPLATE.format(file=final.name, location=str(final)),
                    visible,
                ) from exc
            raise PublishedCleanupError(failure_message(exc), visible) from exc
        raise ShareRestoreError(failure_message(exc, destination=True)) from exc
    finally:
        if temporary is not None:
            with suppress(OSError):
                temporary.unlink()
    try:
        staged.unlink()
    except Exception as exc:
        raise PublishedCleanupError(
            failure_message(exc), replace(result, output_path=final)
        ) from exc
    return replace(result, output_path=final)
