"""`transcode` job: derive proxies for one video item.

Two modes. With no ``mode`` parameter the job makes a mezzanine and a small
preview and records both as derived items. With ``mode == "preview"`` it makes
one viewing copy of a received original on the preview share and records it
as a fact on the original: no derived item, no copy, no validity verdict.
"""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara.catalog.facts import (
    PREVIEW_INDEX_KIND,
    _preview_value,
    preview_fact,
    record_derivation,
    record_index,
    record_validity,
)
from sutradhara.catalog.models import IngestItem, Intake, LogicalAsset
from sutradhara.catalog.types import AssetValidity, MediaKind, RetentionState
from sutradhara.jobs.components import touch_asset, touch_tool
from sutradhara.jobs.reconcilers.conditions import (
    CONDITION_BACKOFF,
    CONDITION_BLOCKED,
    REASON_SHARE_TRANSIENT,
)
from sutradhara.jobs.reconcilers.derivation import DOMAIN as DERIVATION_DOMAIN
from sutradhara.jobs.reconcilers.derivation import derivation_entries_for_item, make_target_key
from sutradhara.jobs.registry import ConditionProjection, JobContext, JobResult, register_handler
from sutradhara.jobs.tool_versions import current_tool_version
from sutradhara.rem_archive_cli import sha256_file
from sutradhara.resource_control import (
    ResourceControlUnavailable,
    cpu_lease_from_job,
    resource_role_for_job,
    run_managed,
)
from sutradhara.share_probe import (
    TRANSIENT_SHARE_ERRNOS,
    is_transient_share_error,
    probe_configuration,
    probe_share,
)

_PREVIEW_MODE = "preview"
_PREVIEW_DEFAULT_TIMEOUT_SECONDS = 14400
_PREVIEW_PROBE_TIMEOUT_SECONDS = 120
_INTERLACED_FIELD_ORDERS = frozenset({"tt", "bb", "tb", "bt"})
_NOT_RECONCILER_JOB = "preview-not-reconciler-job"


@register_handler("transcode")
def handle_transcode(ctx: JobContext) -> JobResult:
    params = ctx.job.params
    # Only an absent key selects the existing mode; a key that holds anything
    # but the one known mode, ``None`` included, is refused.
    mode = params.get("mode")
    if "mode" in params and mode != _PREVIEW_MODE:
        raise ValueError(f"transcode job has unknown params.mode {mode!r}")
    item_id = params.get("ingest_item_id")
    if isinstance(item_id, bool) or not isinstance(item_id, int):
        raise ValueError("transcode job requires params.ingest_item_id (int)")
    if mode == _PREVIEW_MODE and (
        ctx.job.recon_domain != DERIVATION_DOMAIN
        or ctx.job.recon_target_key != make_target_key(item_id, ctx.job.kind)
    ):
        # Before any row is read: the hand-over sees a preview only through
        # the reconciler's job for that very item.
        return JobResult(
            ok=False,
            detail=(
                f"{_NOT_RECONCILER_JOB}: a preview is made only by the job that "
                "sutra reconcile derivation submits for the item"
            ),
            step_state={"transcode": {"kind": "refused", "reason": _NOT_RECONCILER_JOB}},
        )
    item = ctx.session.get(IngestItem, item_id)
    if item is None:
        raise ValueError(f"no IngestItem with id={item_id}")

    source_path = _source_path(item)
    source_asset = ctx.session.get(LogicalAsset, item.logical_asset_hash)
    if source_asset is None:
        raise ValueError(f"no LogicalAsset for ingest_item id={item_id}")
    touch_asset(ctx, source_asset.content_sha256)
    if mode == _PREVIEW_MODE:
        return _handle_preview(ctx, item, source_path)
    if not source_path.exists() or not source_path.is_file():
        return JobResult(
            ok=False,
            detail=f"read error: source path is unavailable: {source_path}",
            step_state={"transcode": {"kind": "read_error", "path": str(source_path)}},
        )
    try:
        source_path.open("rb").close()
    except OSError as exc:
        return JobResult(
            ok=False,
            detail=f"read error: {exc}",
            step_state={"transcode": {"kind": "read_error", "path": str(source_path)}},
        )

    output_class = params.get("output_class")
    if not isinstance(output_class, str) or not output_class:
        raise ValueError("transcode job requires params.output_class (non-empty str)")

    cache_root = _job_cache_root(params)
    output_dir = cache_root / "intakes" / item.intake_id / "derivatives" / str(item.id)
    output_dir.mkdir(parents=True, exist_ok=True)
    mezz_path = output_dir / "mezz.mp4"
    preview_path = output_dir / "preview.mp4"

    fake = os.environ.get("SUTRADHARA_FAKE_TRANSCODE") == "1"
    tool_version = "1" if fake else current_tool_version("ffmpeg")
    touch_tool(ctx, "fake-transcode" if fake else "ffmpeg", tool_version)
    if not fake:
        threads = _granted_cpu_threads(ctx)
        role = resource_role_for_job(ctx.job.kind, ctx.job.params)
    inputs = _transcode_inputs(ctx.session, item_id)
    mezz_digest = preview_digest = None
    with ctx.outside_transaction() as active:
        if fake:
            result = _fake_transcode(source_path, mezz_path, preview_path)
        else:
            result = _run_ffmpeg(source_path, mezz_path, preview_path, threads=threads, role=role)
        if result["kind"] == "ok":
            mezz_digest = sha256_file(mezz_path)
            preview_digest = sha256_file(preview_path)
    _observe_transcode_result(ctx, result, tool_version=tool_version)
    if active and _transcode_inputs(ctx.session, item_id) != inputs:
        return JobResult(
            ok=False, detail="superseded: transcode inputs or targets changed", superseded=True
        )

    if result["kind"] == "stderr_pattern":
        # SUSPECT is a validity statement about the asset; a capability match
        # says nothing adverse about the asset, and marking it would deny
        # restore/hdcache admission for intact bytes (diff gate on a5f6fe5).
        if result["bucket"] == "damage":
            record_validity(
                ctx.session,
                asset=source_asset,
                validity=AssetValidity.SUSPECT,
                note=str(result["detail"]),
            )
        blocked_tool = ("ffmpeg", tool_version) if result["bucket"] == "capability" else None
        return JobResult(
            ok=True,
            detail=str(result["detail"]),
            step_state={"transcode": result},
            condition=ConditionProjection(
                condition=CONDITION_BLOCKED,
                reason=f"stderr-pattern:{result['bucket']}",
                message=str(result["detail"]),
                blocked_tool=blocked_tool,
            ),
        )
    if result["kind"] == "no_proxy":
        return JobResult(
            ok=False,
            detail=str(result["detail"]),
            step_state={"transcode": result},
        )
    if result["kind"] != "ok":
        return JobResult(
            ok=False,
            detail=str(result["detail"]),
            step_state={"transcode": result},
        )

    mezz = record_derivation(
        ctx.session,
        source_item=item,
        output_path=mezz_path,
        relpath=f"derived/{item.id}/mezz.mp4",
        kind="mezz",
        artifactclass=output_class,
        media_kind=MediaKind.VIDEO,
        generated_by="transcode",
        digest=mezz_digest,
    )
    preview = record_derivation(
        ctx.session,
        source_item=item,
        output_path=preview_path,
        relpath=f"derived/{item.id}/preview.mp4",
        kind="preview",
        artifactclass=output_class,
        media_kind=MediaKind.VIDEO,
        generated_by="transcode",
        digest=preview_digest,
    )
    ctx.observe(
        {
            "mezz_sha256": mezz.logical_asset_hash.hex(),
            "preview_sha256": preview.logical_asset_hash.hex(),
        }
    )
    record_validity(
        ctx.session,
        asset=source_asset,
        validity=AssetValidity.OK,
        note="transcode completed",
    )
    return JobResult(
        ok=True,
        detail="transcode outputs registered",
        step_state={
            "transcode": {
                "kind": "ok",
                "threads": _granted_cpu_threads(ctx),
                "mezz_item_id": mezz.id,
                "preview_item_id": preview.id,
                "mezz_path": str(mezz_path),
                "preview_path": str(preview_path),
            }
        },
    )


def _transcode_inputs(session: Session, item_id: int) -> tuple[Any, ...] | None:
    """Capture source inputs and the identities at both derivation target keys."""
    row = session.execute(
        select(
            IngestItem.intake_id,
            IngestItem.logical_asset_hash,
            IngestItem.item_metadata,
            LogicalAsset.validity,
            LogicalAsset.validity_note,
        )
        .outerjoin(LogicalAsset, LogicalAsset.content_sha256 == IngestItem.logical_asset_hash)
        .where(IngestItem.id == item_id)
    ).one_or_none()
    if row is None:
        return None
    targets = tuple(
        session.execute(
            select(IngestItem.logical_asset_hash).where(
                IngestItem.intake_id == row.intake_id,
                IngestItem.as_received_path == f"derived/{item_id}/{name}.mp4",
            )
        ).one_or_none()
        for name in ("mezz", "preview")
    )
    return (
        row.intake_id,
        row.logical_asset_hash,
        (row.item_metadata or {}).get("source_path"),
        row.validity,
        row.validity_note,
        targets,
    )


def _job_cache_root(params: Mapping[str, Any]) -> Path:
    """The cache root the job carries (``SUTRADHARA_CACHE_ROOT`` as the reconciler read it)."""
    return Path(str(params.get("cache_root") or ".sutradhara-cache")).resolve()


def _source_path(item: IngestItem) -> Path:
    raw = (item.item_metadata or {}).get("source_path")
    if not isinstance(raw, str) or not raw:
        raise ValueError(f"ingest_item id={item.id} has no metadata.source_path")
    return Path(raw)


def _fake_transcode(source: Path, mezz: Path, preview: Path) -> dict[str, Any]:
    marker = _read_prefix(source, 64)
    if marker.startswith(b"DECODE_FAIL"):
        result = _stderr_pattern_result(
            "invalid data found via fake transcode marker",
            origin="fake-transcode-marker",
        )
        if result is None:
            raise RuntimeError("decode-failure marker did not produce a classification")
        return result
    source_digest = sha256_file(source).hex()
    mezz.write_bytes(f"fake mezzanine for {source_digest}\n".encode())
    preview.write_bytes(f"fake preview for {source_digest}\n".encode())
    return {"kind": "ok", "detail": "fake transcode completed"}


def _run_ffmpeg(
    source: Path,
    mezz: Path,
    preview: Path,
    *,
    threads: int,
    role: str,
) -> dict[str, Any]:
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        return {
            "kind": "no_proxy",
            "reason": "ffmpeg-unavailable",
            "detail": "ffmpeg is unavailable; no proxy produced",
        }
    cmd = [
        ffmpeg,
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-threads",
        str(threads),
        "-i",
        str(source),
        "-map",
        "0",
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-crf",
        "20",
        "-c:a",
        "aac",
        str(mezz),
        "-map",
        "0:v:0",
        "-vf",
        "scale=-2:360",
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-crf",
        "28",
        "-an",
        str(preview),
    ]
    try:
        completed = run_managed(
            cmd,
            role=role,
            cpu_lease=threads,
            check=False,
            capture_output=True,
            text=True,
            timeout=60 * 60,
        )
    except OSError as exc:
        return {
            "kind": "no_proxy",
            "reason": "ffmpeg-exec-error",
            "detail": f"ffmpeg could not be started: {exc}",
        }
    except subprocess.TimeoutExpired:
        return {
            "kind": "no_proxy",
            "reason": "ffmpeg-timeout",
            "detail": "ffmpeg timed out; no proxy produced",
        }
    if completed.returncode == 0 and mezz.exists() and preview.exists():
        return {"kind": "ok", "detail": "ffmpeg completed", "exit_status": completed.returncode}
    stderr = completed.stderr or ""
    stderr_pattern_result = _stderr_pattern_result(stderr)
    if stderr_pattern_result is not None:
        stderr_pattern_result["exit_status"] = completed.returncode
        return stderr_pattern_result
    if completed.returncode in {137, -9} or "Cannot allocate memory" in stderr:
        return {
            "kind": "no_proxy",
            "reason": "ffmpeg-resource-failure",
            "detail": "ffmpeg resource failure; no proxy produced",
            "exit_status": completed.returncode,
            "stderr_excerpt": stderr,
        }
    return {
        "kind": "no_proxy",
        "reason": "ffmpeg-operational-failure",
        "detail": f"ffmpeg failed without decode classification: {stderr.strip()}",
        "exit_status": completed.returncode,
        "stderr_excerpt": stderr,
    }


_DAMAGE_STDERR_PATTERNS = (
    "invalid data found",
    "moov atom not found",
    "error while decoding",
    "corrupt",
    "truncated",
)
_CAPABILITY_STDERR_PATTERNS = (
    "unknown decoder",
    "codec not currently supported",
    "could not find codec parameters",
)


def _classify_ffmpeg_stderr(stderr: str) -> tuple[str, str] | None:
    """Return the parking bucket and canonical pattern matched in ffmpeg stderr."""

    lowered = stderr.lower()
    for bucket, patterns in (
        ("damage", _DAMAGE_STDERR_PATTERNS),
        ("capability", _CAPABILITY_STDERR_PATTERNS),
    ):
        for pattern in patterns:
            if pattern in lowered:
                return bucket, pattern
    return None


def _stderr_pattern_result(stderr: str, *, origin: str = "ffmpeg-stderr") -> dict[str, Any] | None:
    """Build the factual job record for one classified stderr value."""

    classification = _classify_ffmpeg_stderr(stderr)
    if classification is None:
        return None
    bucket, matched_pattern = classification
    return {
        "kind": "stderr_pattern",
        "bucket": bucket,
        "matched_pattern": matched_pattern,
        "origin": origin,
        # Verbatim, unmodified — the record is the fact (design Part A).
        "stderr_excerpt": stderr,
        "detail": f"{origin} matched {matched_pattern!r}: {stderr.strip()}",
    }


def _granted_cpu_threads(ctx: JobContext) -> int:
    return cpu_lease_from_job(ctx.granted_leases, ctx.job.required_resources) or 1


def _observe_transcode_result(
    ctx: JobContext,
    result: dict[str, Any],
    *,
    tool_version: str,
) -> None:
    """Append only verbatim tool output and returned scalar values."""

    facts: dict[str, Any] = {"tool_version": tool_version}
    for key in ("exit_status", "stderr_excerpt", "matched_pattern", "origin"):
        if key in result:
            facts[key] = result[key]
    if len(facts) > 1:
        ctx.observe(facts)


def _read_prefix(path: Path, size: int) -> bytes:
    with path.open("rb") as fh:
        return fh.read(size)


# --- preview mode -----------------------------------------------------------------------------


class _PreviewFailure(Exception):
    """One failed step of the preview's work, settled into a result after the share test."""

    def __init__(
        self,
        settle: Callable[[], dict[str, Any]],
        *,
        cause: BaseException | None = None,
        facts: dict[str, Any] | None = None,
        tool_exit: tuple[str, str] | None = None,
    ) -> None:
        super().__init__("preview step failed")
        self.settle = settle
        self.cause = cause
        self.facts = facts or {}
        # The tool and its stderr, when the failure is a tool's exit.
        self.tool_exit = tool_exit


class _PreviewAbort(Exception):
    """Carries an error that leaves the handler as an exception, once the partial is removed."""

    def __init__(self, error: Exception) -> None:
        super().__init__(str(error))
        self.error = error


def _handle_preview(ctx: JobContext, item: IngestItem, source_path: Path) -> JobResult:
    """Make one viewing copy of an original and record it as the ``preview_v1`` fact."""

    if not source_path.is_absolute():
        raise ValueError(
            f"ingest_item id={item.id} has a metadata.source_path that is not absolute"
        )
    params = ctx.job.params
    item_id = item.id
    recorded = preview_fact(item)
    if recorded is not None:
        return JobResult(ok=True, detail="preview already recorded")
    # The inputs the result is published against, read before the selector so
    # that the selector's answer is the attempt's last read.
    # The source path is kept as it is stored, the form step 7 reads again.
    inputs = (
        item.intake_id,
        item.logical_asset_hash,
        (item.item_metadata or {}).get("source_path"),
        recorded,
    )
    relative = f"{item.intake_id}/{item.as_received_path}.preview.mp4"
    # The check before the work: the one selection rule decides the start too.
    if not any(
        entry.params.get("mode") == _PREVIEW_MODE
        for entry in derivation_entries_for_item(ctx.session, item)
    ):
        return JobResult(ok=False, superseded=True, detail="superseded: preview no longer wanted")

    if "\0" in relative or any(part in ("", ".", "..") for part in relative.split("/")):
        raise ValueError(
            f"preview name of ingest_item id={item_id} is not below its delivery's folder: "
            f"{relative!r}"
        )
    fake = os.environ.get("SUTRADHARA_FAKE_TRANSCODE") == "1"
    threads = _granted_cpu_threads(ctx)
    role = resource_role_for_job(ctx.job.kind, params)
    timeout_seconds = params.get("timeout_seconds", _PREVIEW_DEFAULT_TIMEOUT_SECONDS)
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, int)
        or timeout_seconds <= 0
    ):
        raise ValueError("transcode preview requires params.timeout_seconds (int above zero)")

    # Under ``sutra jobs run`` the boundary does not leave the caller's
    # transaction, and the work would hold SQLite's write lock for the whole
    # encode. The dialect is read from the bind, with no statement.
    sqlite = ctx.session.get_bind().dialect.name == "sqlite"
    # Nothing above writes: the boundary refuses to open after a write. Inside
    # it there is no statement and no session use.
    result = None
    with ctx.outside_transaction() as outside:
        if outside or not sqlite:
            tool_version = "1" if fake else current_tool_version("ffmpeg")
            cache_root = _job_cache_root(params)
            final_path = cache_root / relative
            partial_path = final_path.with_name(final_path.name + ".partial")
            result = _make_preview(
                source_path,
                cache_root,
                final_path,
                partial_path,
                threads=threads,
                role=role,
                timeout_seconds=timeout_seconds,
                fake=fake,
            )
    if result is None:
        return JobResult(
            ok=False,
            superseded=True,
            detail=(
                "superseded: a preview is made only under the worker (sutra worker); "
                "nothing was started"
            ),
        )
    touch_tool(ctx, "fake-transcode" if fake else "ffmpeg", tool_version)
    _observe_transcode_result(ctx, result, tool_version=tool_version)

    kind = result["kind"]
    detail = str(result["detail"])
    if kind == "share_fault":
        return JobResult(
            ok=False,
            detail=detail,
            condition=ConditionProjection(
                condition=CONDITION_BACKOFF,
                reason=REASON_SHARE_TRANSIENT,
                message=detail,
                auto_block=False,
            ),
        )
    if kind == "stderr_pattern":
        # Blocked with the stderr kept. No validity verdict: a preview that
        # cannot be made says nothing recorded about the original.
        blocked_tool = ("ffmpeg", tool_version) if result["bucket"] == "capability" else None
        return JobResult(
            ok=True,
            detail=detail,
            step_state={"transcode": result},
            condition=ConditionProjection(
                condition=CONDITION_BLOCKED,
                reason=f"stderr-pattern:{result['bucket']}",
                message=detail,
                blocked_tool=blocked_tool,
            ),
        )
    if kind == "no_video_stream":
        # A property of the file: blocked at once, never retried.
        return JobResult(
            ok=True,
            detail=detail,
            step_state={"transcode": result},
            condition=ConditionProjection(
                condition=CONDITION_BLOCKED,
                reason="no-video-stream",
                message=detail,
            ),
        )
    if kind != "ok":
        return JobResult(ok=False, detail=detail, step_state={"transcode": result})

    # The engine expired every loaded row at the boundary: read the inputs and
    # the delivery's state again from the database.
    current = ctx.session.execute(
        select(
            IngestItem.intake_id,
            IngestItem.logical_asset_hash,
            IngestItem.item_metadata,
            Intake.retention_state,
        )
        .join(Intake, Intake.intake_id == IngestItem.intake_id)
        .where(IngestItem.id == item_id)
    ).one_or_none()
    if current is not None:
        metadata = current.item_metadata or {}
        now_inputs = (
            current.intake_id,
            current.logical_asset_hash,
            metadata.get("source_path"),
            _preview_value(metadata.get("preview_v1")),
        )
    if (
        current is None
        or now_inputs != inputs
        or current.retention_state not in (RetentionState.HELD, RetentionState.RELEASED)
    ):
        # The finished file stays on the share, unrecorded.
        return JobResult(
            ok=False,
            superseded=True,
            detail="superseded: preview inputs or the delivery's state changed; nothing recorded",
        )
    record_index(
        ctx.session,
        item=item,
        index_kind=PREVIEW_INDEX_KIND,
        metadata_key="preview_v1",
        value={
            "path": relative,
            "sha256": result["preview_sha256"],
            "size": result["preview_size"],
        },
    )
    ctx.observe(
        {"preview_sha256": result["preview_sha256"], "preview_size": result["preview_size"]}
    )
    return JobResult(
        ok=True,
        detail="preview recorded",
        step_state={
            "transcode": {
                "kind": "ok",
                "mode": _PREVIEW_MODE,
                "threads": threads,
                "preview_path": str(final_path),
            }
        },
    )


@dataclass
class _PartialName:
    """What this attempt has done at the partial name; only its own file is ever removed."""

    created: bool = False
    renamed: bool = False


def _make_preview(
    source: Path,
    root: Path,
    final: Path,
    partial: Path,
    *,
    threads: int,
    role: str,
    timeout_seconds: int,
    fake: bool,
) -> dict[str, Any]:
    """Do the preview's work with no database use, and settle any failure into a result.

    On any failure the partial name is removed first, when this attempt
    created it and has not renamed it. Two errors then leave as exceptions
    (resource control unavailable; a wrong setting). Every other failure is
    first tested for a share fault and only then given its own kind.
    """

    made = _PartialName()
    try:
        return _preview_steps(
            source,
            root,
            final,
            partial,
            made,
            threads=threads,
            role=role,
            timeout_seconds=timeout_seconds,
            fake=fake,
        )
    except _PreviewAbort as abort:
        _remove_partial(partial, made)
        raise abort.error from None
    except _PreviewFailure as failure:
        _remove_partial(partial, made)
        return _settle_preview_failure(failure, source, partial)
    except Exception as exc:
        _remove_partial(partial, made)
        error = exc
        return _settle_preview_failure(
            _PreviewFailure(lambda: _preview_io_error("make the preview", final, error), cause=exc),
            source,
            partial,
        )
    except BaseException:
        _remove_partial(partial, made)
        raise


def _settle_preview_failure(
    failure: _PreviewFailure, source: Path, partial: Path
) -> dict[str, Any]:
    """The share test, once and only after a failure, then the failure's own kind.

    A share fault is told by the exception; else by a tool whose stderr holds
    the system's text for a transient share errno, asked before the probe and
    before the damage patterns; else by the probe.
    """

    said: str | None = None
    if failure.cause is not None and is_transient_share_error(failure.cause):
        said = str(failure.cause)
    elif (printed := _transient_text_printed(failure, source, partial)) is not None:
        said = printed
    elif not probe_share(*probe_configuration()):
        said = "the share probe failed"
    if said is None:
        return failure.settle()
    return {
        **failure.facts,
        "kind": "share_fault",
        "detail": f"share fault while making the preview of {source}: {said}",
    }


def _transient_text_printed(failure: _PreviewFailure, source: Path, partial: Path) -> str | None:
    """Look for the system error text outside the paths echoed by the tool."""

    if failure.tool_exit is None:
        return None
    tool, stderr = failure.tool_exit
    # One path can be a prefix of the other. Remove the longer one first.
    for path in sorted((str(source), str(partial)), key=len, reverse=True):
        stderr = stderr.replace(path, "")
    for number in sorted(TRANSIENT_SHARE_ERRNOS):
        text = os.strerror(number)
        if text in stderr:
            return f"{tool} printed '{text}'"
    return None


def _preview_steps(
    source: Path,
    root: Path,
    final: Path,
    partial: Path,
    made: _PartialName,
    *,
    threads: int,
    role: str,
    timeout_seconds: int,
    fake: bool,
) -> dict[str, Any]:
    with _io_step("check the source", source):
        try:
            regular = stat.S_ISREG(os.stat(source).st_mode)
        except (FileNotFoundError, NotADirectoryError):
            regular = False
        if not regular:
            raise _refusal("check the source", source, "not an existing regular file")
    with _io_step("open the source", source):
        source.open("rb").close()
    with _io_step("check the source", source):
        if Path(os.path.realpath(source, strict=True)).is_relative_to(root):
            raise _refusal("check the source", source, "the source is below the preview root")
    _walk_to_preview_folder(root, final)

    result: dict[str, Any] = {"kind": "ok", "detail": "preview made"}
    completed: subprocess.CompletedProcess[Any] | None = None
    if fake:
        _create_partial(source, final, partial, made)
        with _io_step("write the fake preview", partial):
            marked = _fake_preview(source, partial)
        if marked is not None:
            raise _PreviewFailure(lambda: marked)
    else:
        field_order, audio_channels = _probe_streams(source, role=role)
        command = _preview_command(
            source, partial, threads=threads, field_order=field_order, audio_channels=audio_channels
        )
        _create_partial(source, final, partial, made)
        completed = _run_preview_tool(
            "ffmpeg", command, role=role, cpu_lease=threads, timeout=timeout_seconds
        )
        if completed.returncode != 0:
            raise _tool_exit_failure("ffmpeg", completed)
        result["exit_status"] = completed.returncode

    _flush_finished_partial(partial, completed)
    with _io_step("rename the preview", final):
        os.replace(partial, final)
    made.renamed = True
    with _io_step("hash the preview", final):
        result["preview_sha256"] = sha256_file(final).hex()
        result["preview_size"] = final.stat().st_size
    return result


def _walk_to_preview_folder(root: Path, final: Path) -> None:
    """Make the final name's folder below the cache root, one level at a time.

    The root was resolved before the work and is made with its parents when it
    is missing. Each level below it is made when nothing is at its name and
    must then be a directory that is not a symbolic link.
    """

    with _io_step("make the preview root", root):
        root.mkdir(parents=True, exist_ok=True)
    level = root
    for name in final.relative_to(root).parts[:-1]:
        level = level / name
        with _io_step("make the preview folder", level):
            mode = _mode_without_following(level)
            if mode is None:
                with suppress(FileExistsError):  # a concurrent maker: look again
                    os.mkdir(level)
                mode = _mode_without_following(level)
        if mode is None or not stat.S_ISDIR(mode):
            raise _refusal(
                "make the preview folder", level, "a level of the preview folder is not a directory"
            )


def _create_partial(source: Path, final: Path, partial: Path, made: _PartialName) -> None:
    """Make the partial name a new file of this attempt, and refuse to write over the source.

    Refuse a hard link to the source before unlinking anything. A symbolic
    link at the partial name is checked and removed without following it.
    """

    with _io_step("check the source", source):
        before_create = os.stat(source)
    with _io_step("remove the stale partial", partial):
        try:
            stale = os.lstat(partial)
        except FileNotFoundError:
            pass
        else:
            if os.path.samestat(stale, before_create):
                raise _refusal("create the partial", partial, "the partial name is the source file")
            with suppress(FileNotFoundError):
                os.unlink(partial)
    with _io_step("create the partial", partial):
        descriptor = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o666)
        made.created = True
        try:
            created = os.fstat(descriptor)
        finally:
            _close_quietly(descriptor)
    with _io_step("check the source", source):
        original = os.stat(source)
    one_file = (original.st_dev, original.st_ino)
    if (created.st_dev, created.st_ino) == one_file:
        raise _refusal("create the partial", partial, "the partial name is the source file")
    with _io_step("check the final name", final):
        try:
            existing = os.stat(final)
        except FileNotFoundError:  # nothing there, or a link to nothing
            existing = None
    if existing is not None and (existing.st_dev, existing.st_ino) == one_file:
        raise _refusal("check the final name", final, "the final name is the source file")


def _flush_finished_partial(
    partial: Path, completed: subprocess.CompletedProcess[Any] | None
) -> None:
    """The one look at the finished partial, through one descriptor, and its fsync.

    ``completed`` is ffmpeg's exit 0, or ``None`` under the fake. A FIFO left
    at the name must not hold the open, hence ``O_NONBLOCK``.
    """

    with _io_step("look at the finished partial", partial):
        try:
            descriptor = os.open(partial, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            if completed is None:
                raise
            raise _tool_exit_failure("ffmpeg", completed) from None
    try:
        with _io_step("look at the finished partial", partial):
            found = os.fstat(descriptor)
        if not stat.S_ISREG(found.st_mode):
            raise _refusal("look at the finished partial", partial, "not a regular file")
        if found.st_nlink > 1:
            raise _refusal(
                "look at the finished partial", partial, f"the file has {found.st_nlink} names"
            )
        if completed is not None and found.st_size == 0:
            raise _tool_exit_failure("ffmpeg", completed)
        with _io_step("flush the preview", partial):
            os.fsync(descriptor)
    finally:
        _close_quietly(descriptor)


def _probe_streams(source: Path, *, role: str) -> tuple[str | None, list[int | None]]:
    """Return the first video stream's field order and each audio stream's channel count."""

    ffprobe = shutil.which("ffprobe")
    if ffprobe is None:
        raise _tool_unavailable("ffprobe")
    completed = _run_preview_tool(
        "ffprobe",
        [
            ffprobe,
            "-v",
            "error",
            "-show_entries",
            "stream=codec_type,field_order,channels",
            "-of",
            "json",
            str(source),
        ],
        role=role,
        cpu_lease=1,
        timeout=_PREVIEW_PROBE_TIMEOUT_SECONDS,
    )
    if completed.returncode != 0:
        raise _tool_exit_failure("ffprobe", completed)
    # A stream listing is a JSON object whose `streams` is a list of mappings
    # that each hold `codec_type`; an empty list is a listing with no video.
    try:
        listing = json.loads(completed.stdout or "")
    except ValueError:
        listing = None
    streams = listing.get("streams") if isinstance(listing, dict) else None
    if not isinstance(streams, list) or not all(
        isinstance(stream, dict) and "codec_type" in stream for stream in streams
    ):
        facts = {"exit_status": completed.returncode, "stderr_excerpt": completed.stderr or ""}
        raise _PreviewFailure(
            lambda: {
                "kind": "no_proxy",
                "reason": "ffprobe-operational-failure",
                "detail": "ffprobe did not print the expected stream list; no preview produced",
                **facts,
            },
            facts=facts,
        )
    kinds = [stream["codec_type"] for stream in streams]
    video = [stream for stream in streams if stream["codec_type"] == "video"]
    if not video:
        raise _PreviewFailure(
            lambda: {
                "kind": "no_video_stream",
                "detail": f"no video stream in the source; ffprobe lists {kinds!r}",
                "streams": kinds,
            }
        )
    field_order = video[0].get("field_order")
    audio_channels = [
        stream.get("channels") for stream in streams if stream["codec_type"] == "audio"
    ]
    return (field_order if isinstance(field_order, str) else None), audio_channels


def _preview_command(
    source: Path,
    partial: Path,
    *,
    threads: int,
    field_order: str | None,
    audio_channels: list[int | None],
) -> list[str]:
    """The proxy's ffmpeg arguments (contract line 129 and amendment V2)."""

    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        raise _tool_unavailable("ffmpeg")
    command = [
        ffmpeg,
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-threads",
        str(threads),
        "-i",
        str(source),
    ]
    if len(audio_channels) >= 2 and audio_channels[0] == 1 and audio_channels[1] == 1:
        command += [
            "-filter_complex",
            "[0:a:0][0:a:1]amerge=inputs=2[a]",
            "-map",
            "0:v:0",
            "-map",
            "[a]",
        ]
    elif audio_channels:
        command += ["-map", "0:v:0", "-map", "0:a:0"]
    else:
        command += ["-map", "0:v:0", "-an"]
    video_filter = "scale=-2:'min(1080,ih)'"
    if field_order in _INTERLACED_FIELD_ORDERS:
        video_filter = "bwdif=mode=send_frame," + video_filter
    command += [
        "-vf",
        video_filter,
        "-c:v",
        "libx264",
        "-preset",
        "veryfast",
        "-crf",
        "23",
        "-maxrate",
        "5M",
        "-bufsize",
        "10M",
        "-pix_fmt",
        "yuv420p",
        "-force_key_frames",
        "expr:gte(t,n_forced*2)",
    ]
    if audio_channels:
        command += ["-c:a", "aac", "-b:a", "128k", "-ac", "2", "-ar", "48000"]
    command += [
        "-sn",
        "-dn",
        "-movflags",
        "+faststart",
        "-threads",
        str(threads),
        "-f",
        "mp4",
        str(partial),
    ]
    return command


def _run_preview_tool(
    tool: str,
    command: list[str],
    *,
    role: str,
    cpu_lease: int,
    timeout: int,
) -> subprocess.CompletedProcess[Any]:
    try:
        return run_managed(
            command,
            role=role,
            cpu_lease=cpu_lease,
            check=False,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=timeout,
        )
    except (ResourceControlUnavailable, ValueError) as exc:
        # Resource control is required and missing, or a setting is wrong.
        raise _PreviewAbort(exc) from exc
    except subprocess.TimeoutExpired as exc:
        raise _PreviewFailure(
            lambda: {
                "kind": "no_proxy",
                "reason": f"{tool}-timeout",
                "detail": f"{tool} timed out; no preview produced",
            },
            cause=exc,
        ) from exc
    except OSError as exc:
        error = exc
        raise _PreviewFailure(
            lambda: {
                "kind": "no_proxy",
                "reason": f"{tool}-exec-error",
                "detail": f"{tool} could not be started: {error}",
            },
            cause=exc,
        ) from exc


def _tool_unavailable(tool: str) -> _PreviewFailure:
    return _PreviewFailure(
        lambda: {
            "kind": "no_proxy",
            "reason": f"{tool}-unavailable",
            "detail": f"{tool} is unavailable; no preview produced",
        }
    )


def _tool_exit_failure(tool: str, completed: subprocess.CompletedProcess[Any]) -> _PreviewFailure:
    """A tool's non-zero exit, or ffmpeg's exit 0 with no file: classified after the share test."""

    stderr = completed.stderr or ""
    facts = {"exit_status": completed.returncode, "stderr_excerpt": stderr}

    def settle() -> dict[str, Any]:
        pattern = _stderr_pattern_result(stderr, origin=f"{tool}-stderr")
        if pattern is not None:
            pattern["exit_status"] = completed.returncode
            return pattern
        if completed.returncode in {137, -9} or "Cannot allocate memory" in stderr:
            return {
                "kind": "no_proxy",
                "reason": f"{tool}-resource-failure",
                "detail": f"{tool} resource failure; no preview produced",
                **facts,
            }
        return {
            "kind": "no_proxy",
            "reason": f"{tool}-operational-failure",
            "detail": f"{tool} failed without decode classification: {stderr.strip()}",
            **facts,
        }

    return _PreviewFailure(settle, facts=facts, tool_exit=(tool, stderr))


def _fake_preview(source: Path, partial: Path) -> dict[str, Any] | None:
    """Preview mode's stand-in for ffmpeg: write the partial, or return the decode-failure mark."""

    if _read_prefix(source, 64).startswith(b"DECODE_FAIL"):
        return _stderr_pattern_result(
            "invalid data found via fake transcode marker",
            origin="fake-transcode-marker",
        )
    partial.write_bytes(f"fake preview for {sha256_file(source).hex()}\n".encode())
    return None


@contextmanager
def _io_step(step: str, path: Path) -> Iterator[None]:
    """Turn an ``OSError`` of one named step into that step's failure."""

    try:
        yield
    except OSError as exc:
        error = exc
        raise _PreviewFailure(lambda: _preview_io_error(step, path, error), cause=exc) from exc


def _preview_io_error(step: str, path: Path, error: object) -> dict[str, Any]:
    return {
        "kind": "no_proxy",
        "reason": "preview-io-error",
        "detail": f"preview-io-error: could not {step}: {path}: {error}",
    }


def _refusal(step: str, path: Path, why: str) -> _PreviewFailure:
    """A name on the preview share that the work will not use: a ``preview-io-error``."""
    return _PreviewFailure(lambda: _preview_io_error(step, path, why))


def _mode_without_following(path: Path) -> int | None:
    """The file mode at a name, a link's own when it is a link; ``None`` when nothing is there."""
    try:
        return os.lstat(path).st_mode
    except FileNotFoundError:
        return None


def _close_quietly(descriptor: int) -> None:
    with suppress(OSError):
        os.close(descriptor)


def _remove_partial(partial: Path, made: _PartialName) -> None:
    """Remove the partial name after a failure, only while it is this attempt's own file."""
    if not made.created or made.renamed:
        return
    try:
        partial.unlink(missing_ok=True)
    except OSError:
        return
