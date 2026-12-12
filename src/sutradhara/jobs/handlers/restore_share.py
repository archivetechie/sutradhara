"""Execute a frozen Find request once, with durable per-file publication facts.

Each external-work window releases the Job connection. The legacy reader owns
a separate session during that window and closes it before the Job step reopens.
Interrupted or failed requests are never resumed or adopted.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara.archive_restore import RemArchiveExtractor
from sutradhara.catalog.models import IngestItem
from sutradhara.handover_fs import safe_component
from sutradhara.jobs.commit_point import commit_point_for
from sutradhara.jobs.registry import JobContext, JobResult, register_handler
from sutradhara.share_restore import (
    STOPPED,
    TAPE_READ_FAILED,
    PublishedCleanupError,
    ShareRestoreError,
    ShareSaveUnconfirmed,
    StagedCopyMismatch,
    check_eligibility,
    checked_destination,
    destination_roots,
    eligibility_reason,
    failure_message,
    relative_path,
    restore_backends,
    restore_to_share,
    staging_run,
)
from sutradhara.share_restore_models import ShareRestoreItem, ShareRestoreRequest
from sutradhara.site_zone import site_zone


def _today() -> str:
    return dt.datetime.now(site_zone()).date().isoformat()


def _bind_folder(root: Path, date: str, label: str, intake_id: str) -> Path:
    name = label if safe_component(label) else intake_id
    if not safe_component(name):
        raise ShareRestoreError(STOPPED)
    number = 1
    while True:
        suffix = "" if number == 1 else f" ({number})"
        path = root / f"{date} {name}{suffix}"
        # Existing names (including links) are occupied; never inspect/adopt them.
        if path.exists() or path.is_symlink():
            number += 1
            continue
        checked_destination(path, root=root)
        try:
            path.mkdir()
            return path
        except FileExistsError:
            number += 1


def _read_file(
    engine: Any, item: dict[str, Any], destination: Path, root: Path, stage: Path
) -> None:
    error: Exception | None = None
    with Session(engine) as reader:
        try:
            live = reader.get(IngestItem, item["occurrence_id"])
            if live is None or (
                live.logical_asset_hash,
                live.artifactclass,
                live.size_bytes,
                live.intake_id,
                live.as_received_path,
            ) != (
                item["asset_hash"],
                item["artifactclass"],
                item["size_bytes"],
                item["intake_id"],
                item["path"],
            ):
                raise ShareRestoreError(STOPPED)
            backends = restore_backends(reader, item["artifactclass"])
            extractor = RemArchiveExtractor()
            check_eligibility(
                reader,
                asset_hash=item["asset_hash"],
                artifactclass=item["artifactclass"],
                size_bytes=item["size_bytes"],
                backends=backends,
                extractor=extractor,
                identity_or_override=None,
            )
            restore_to_share(
                reader,
                asset_hash=item["asset_hash"],
                artifactclass=item["artifactclass"],
                destination=destination,
                backends=backends,
                extractor=extractor,
                stage=stage,
                bound_root=root,
                identity_or_override=None,
                before_publish=reader.commit,
            )
        except Exception as exc:
            error = exc
        # Preserve the existing reader's catalogue health observations on refusal.
        reader.commit()
    if error is not None:
        raise error


def _partial_failure(file: str, reason: str) -> str:
    # Binding can fail before the frozen path reaches the destination check.
    try:
        relative_path(file)
    except ShareRestoreError:
        file = "<path>"
    if reason == TAPE_READ_FAILED:
        return (
            f"The archive could not read {file} from tape. The files before it were restored. "
            "Try again later; if it keeps happening, tell the archive administrator."
        )
    return f"Restore stopped at {file}. The files before it were restored. {reason}"


@register_handler("restore-share")
def restore_share(ctx: JobContext) -> JobResult:
    """Publish the ordered frozen items; the engine owns paired terminal states."""
    session = ctx.session
    request = session.scalar(
        select(ShareRestoreRequest).where(ShareRestoreRequest.job_id == ctx.job.id)
    )
    if request is None or ctx.job.params.get("request_id") != request.id:
        return JobResult(ok=False, detail=STOPPED)
    if request.state in {"done", "failed"}:
        return JobResult(ok=False, detail=STOPPED)
    rows = list(
        session.scalars(
            select(ShareRestoreItem)
            .where(ShareRestoreItem.request_id == request.id)
            .order_by(ShareRestoreItem.ordinal)
        )
    )
    if not rows or any(row.published for row in rows):
        return JobResult(ok=False, detail=STOPPED)
    items = [
        {
            name: getattr(row, name)
            for name in (
                "id",
                "occurrence_id",
                "intake_id",
                "label",
                "path",
                "asset_hash",
                "artifactclass",
                "size_bytes",
            )
        }
        for row in rows
    ]
    point = commit_point_for(session)
    engine = session.connection().engine
    stage_context = staging_run()
    stage = None
    earlier = 0
    file = "<path>"
    try:
        root, relative, windows = destination_roots()
        date = _today()
        with point.window():
            stage = stage_context.__enter__()
        folders: dict[str, Path] = {}
        for item in items:
            # Publication can earn credit even when this iteration later fails.
            earlier = request.files_done
            file = item["path"]
            intake_id = item["intake_id"]
            if intake_id not in folders:
                try:
                    with point.window():
                        folder = _bind_folder(root, date, item["label"], intake_id)
                except OSError as exc:
                    raise ShareRestoreError(failure_message(exc, destination=True)) from exc
                folders[intake_id] = folder
                request.output_folders = [
                    *request.output_folders,
                    {
                        "intake_id": intake_id,
                        "relative": relative + "/" + folder.name,
                        "windows": None if windows is None else windows + "\\" + folder.name,
                    },
                ]
            destination = folders[intake_id] / relative_path(file)
            request.current_file = file
            # This commits folder binding and current_file before tape is opened.
            cleanup_error = None
            with point.window():
                try:
                    _read_file(engine, item, destination, folders[intake_id], stage)
                except PublishedCleanupError as exc:
                    cleanup_error = exc
            published = session.get(ShareRestoreItem, item["id"])
            if published is None:
                raise ShareRestoreError(STOPPED)
            published.published = True
            request.files_done += 1
            request.bytes_done += item["size_bytes"]
            with point.window():
                pass
            if cleanup_error is not None:
                raise cleanup_error
        request.current_file = None
        return JobResult(ok=True, detail="Restore complete")
    except Exception as exc:
        from sutradhara.jobs.engine import AttemptSuperseded, is_sqlite_lock_error

        if isinstance(exc, AttemptSuperseded) or is_sqlite_lock_error(exc):
            raise
        if isinstance(exc, (StagedCopyMismatch, ShareSaveUnconfirmed)):
            if isinstance(exc, ShareSaveUnconfirmed):
                bound = next(
                    entry["relative"]
                    for entry in request.output_folders
                    if entry["intake_id"] == intake_id
                )
                message = ShareSaveUnconfirmed.TEMPLATE.format(
                    file=file, location=f"{bound}/{file}"
                )
            else:
                message = StagedCopyMismatch.TEMPLATE.format(file=file)
            if earlier:
                message += " The files before it were restored."
        else:
            message = eligibility_reason(exc)
            if earlier and not isinstance(exc, PublishedCleanupError):
                message = _partial_failure(file, message)
        request.error = message
        return JobResult(ok=False, detail=request.error)
    finally:
        if stage is not None:
            with point.window():
                stage_context.__exit__(None, None, None)
