"""Read-back verification of a file while it is received.

The receive path flushes a file to the store at every segment boundary and hands
each boundary, with the hash of the bytes that arrived up to it, to a
``Verifier``. The verifier reads the flushed part back through a second mount of
the same store, which must be CIFS, read-only and uncached, on an unbuffered
(``O_DIRECT``) descriptor, and compares hashes. A file is receipted only when the
whole of it read back equal to what arrived.

Flush precedes read, always: the verifier opens nothing and reads nothing before
the first boundary, or the end, has been handed to it.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import logging
import mmap
import os
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import sutradhara

LOG = logging.getLogger(__name__)

# Read as module attributes at use.
SEGMENT_BYTES = 64 * 1024 * 1024
BLOCK_BYTES = 4 * 1024 * 1024
ALIGN_BYTES = 4096
READER_DEADLINE_SECONDS = 180.0
JOIN_GRACE_SECONDS = 5.0

# How long a timed wait sleeps before it looks again at the call and at the reader's thread.
_WAIT_POLL_SECONDS = 0.5
# The writer waits while more than this many handed-over segments are unverified.
_UNVERIFIED_SEGMENTS_BOUND = 2

_EVENTS_LOCK = threading.Lock()


class ReadbackMountError(Exception):
    """The mount a read-back descriptor lives on is not one a read-back may trust."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class _Stopped(Exception):
    """The writer asked the reader to stop; seen between blocks."""


class InFlight(Protocol):
    """The upload count of one intake, and the lock that guards it."""

    lock: threading.Lock
    in_flight: int


def options_error(readback_root: Path | None, readback_events: Path | None) -> str | None:
    """Say why the two start-up options cannot be used as given, or return None.

    The root itself is not looked at: it may be an automount that is not there yet.
    """

    if (readback_root is None) != (readback_events is None):
        return "--readback-root and --readback-events must be given together"
    if readback_events is not None and not readback_events.parent.is_dir():
        return f"--readback-events: the parent of {readback_events} is not an existing directory"
    return None


def _read_proc(path: str) -> str:
    # ``newline="\n"``: the open translates nothing, so a "\r" the kernel wrote stays a "\r".
    with open(path, encoding="utf-8", errors="replace", newline="\n") as handle:
        return handle.read()


def _mount_row(fd: int) -> list[str] | None:
    """Return the fields of the mountinfo row that the descriptor's own mount id names.

    The row is never chosen by device number or by mount point: one mount point can
    carry two rows, two rows can share a device, and ids are reused after an unmount.

    The table is cut where the kernel cuts it and nowhere else: one LF ends a row and
    one space separates two fields. Inside a field the kernel writes a space, a tab, a
    newline and a backslash as octal escapes and every other character as it is, so any
    other white space is text of the field it stands in.
    """

    mount_id: str | None = None
    for line in _read_proc(f"/proc/self/fdinfo/{fd}").splitlines():
        if line.startswith("mnt_id:"):
            parts = line.split()
            if len(parts) > 1:
                mount_id = parts[1]
            break
    if mount_id is None:
        return None
    # The text after the last LF is an empty row: one empty field, which names no mount id.
    for line in _read_proc("/proc/self/mountinfo").split("\n"):
        fields = line.split(" ")
        if fields[0] == mount_id:
            return fields
    return None


def check_mount(fd: int, written_dev: int) -> None:
    """Raise ``ReadbackMountError`` unless ``fd`` is on a read-only, uncached CIFS mount.

    ``written_dev`` is the device of the writing mount; a descriptor on that device
    is refused. The first reason that applies is the one raised.
    """

    fields = _mount_row(fd)
    if fields is None:
        raise ReadbackMountError("no-mount-row")
    # id, parent, major:minor, root, mount point, per-mount options, optional fields..., "-",
    # filesystem type, source, superblock options.
    separator = fields.index("-", 6) if "-" in fields[6:] else len(fields)
    after = fields[separator + 1 :]
    filesystem = after[0] if after else ""
    superblock = after[2].split(",") if len(after) > 2 else []
    per_mount = fields[5].split(",") if len(fields) > 5 else []
    if filesystem != "cifs":
        raise ReadbackMountError("not-cifs")
    if "cache=none" not in superblock:
        raise ReadbackMountError("not-uncached")
    if "ro" not in per_mount and "ro" not in superblock:
        raise ReadbackMountError("not-read-only")
    if os.fstat(fd).st_dev == written_dev:
        raise ReadbackMountError("same-device")


def _event_line(event: dict[str, Any]) -> str:
    return json.dumps(event, sort_keys=True, separators=(",", ":"))


def append_event(path: Path, event: dict[str, Any]) -> None:
    """Append one whole line to the events file, creating it on first use; never rewrite it."""

    line = (_event_line(event) + "\n").encode("utf-8")
    with _EVENTS_LOCK, open(path, "ab") as handle:
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())


class _AlignedReader:
    """Sequential unbuffered reads of one file, with one running hash over all they return.

    Every offset and every length asked for is a multiple of ``ALIGN_BYTES``, into a
    page-aligned buffer. There is no fallback without ``O_DIRECT``. The one read that is
    not sequential, the second read of a last unit in ``finish``, is counted and not hashed.
    """

    def __init__(
        self,
        path: Path,
        written_dev: int,
        mount_check: Callable[[int, int], None],
        *,
        before_block: Callable[[], None],
        after_block: Callable[[], None],
    ) -> None:
        self._align = ALIGN_BYTES
        self._block = BLOCK_BYTES
        self._before_block = before_block
        self._after_block = after_block
        self.digest = hashlib.sha256()
        self.bytes_read = 0
        self.position = 0
        self.fd = os.open(path, os.O_RDONLY | os.O_DIRECT)
        try:
            mount_check(self.fd, written_dev)
            self._buffer = mmap.mmap(-1, self._block)
        except BaseException:
            with contextlib.suppress(OSError):
                os.close(self.fd)
            raise
        self._view = memoryview(self._buffer)

    def _read(self, offset: int, want: int, *, hashed: bool = True) -> int:
        self._before_block()
        window = self._view[:want]
        try:
            got = os.preadv(self.fd, [window], offset)
            if got and hashed:
                with window[:got] as part:
                    self.digest.update(part)
        finally:
            window.release()
        self.bytes_read += got
        self._after_block()
        return got

    def read_to(self, end: int) -> bool:
        """Read and hash from the position up to ``end``, a multiple of the alignment.

        False as soon as a read returns fewer bytes than asked: inside a flushed
        region that is a difference, and no further read is made.
        """

        while self.position < end:
            want = min(self._block, end - self.position)
            got = self._read(self.position, want)
            self.position += got
            if got != want:
                return False
        return True

    def finish(self, size: int) -> str | None:
        """Read from the position to the end of a file of ``size`` bytes, and past it.

        Returns ``short`` or ``long`` when the file is not ``size`` bytes long, else None.

        A file whose every byte had been read before this call is read once more at its
        last aligned unit: no read below would return its last byte, and the read after
        the end returns nothing for a file cut short since then as for a whole one.
        """

        read_whole_before = size > 0 and self.position == size
        aligned = size - size % self._align
        if not self.read_to(aligned):
            return "short"
        tail = size - aligned
        if tail:
            # The tail is shorter than one aligned unit: ask for the unit, expect the tail.
            got = self._read(aligned, self._align)
            self.position += got
            if got < tail:
                return "short"
            if got > tail:
                return "long"
        if read_whole_before:
            # Counted, not hashed (these bytes are in the hash already), and the position stays.
            got = self._read(size - self._align, self._align, hashed=False)
            if got != self._align:
                return "short"
        past = (size + self._align - 1) // self._align * self._align
        if self._read(past, self._align):
            return "long"
        return None

    def close(self) -> None:
        try:
            os.close(self.fd)
        finally:
            self._view.release()
            self._buffer.close()


@dataclass(frozen=True)
class _Step:
    """One verification step: the bytes up to ``end`` must hash to ``expected``."""

    end: int
    expected: str
    final: bool


class Verifier:
    """The read-back of one file being received.

    The writer hands over each segment boundary after the flush that made it
    durable (``hand_over``), then the end (``finish``), and always stops the
    verifier (``stop``) before it renames or removes the file and before it returns.
    A file that ends before its first boundary is read back in the calling thread;
    otherwise one daemon thread follows the writer.

    The reader reports its outcome only after it has closed its descriptor.
    """

    def __init__(
        self,
        *,
        path: Path,
        written_dev: int,
        mount_check: Callable[[int, int], None],
        events_path: Path | None,
        intake_id: str,
        relpath: str,
        is_active: Callable[[], bool],
        in_flight: InFlight,
    ) -> None:
        self._path = path
        self._written_dev = written_dev
        self._mount_check = mount_check
        self._events_path = events_path
        self._intake_id = intake_id
        self._relpath = relpath
        self._is_active = is_active
        self._in_flight = in_flight
        self._segment = SEGMENT_BYTES
        self._cond = threading.Condition()
        # Under the condition: the steps handed over and not yet verified, and the outcome.
        self._steps: deque[_Step] = deque()
        self._verified_to = 0
        self._last_block_at = time.monotonic()
        self._stop = False
        self._outcome: str | None = None  # "agreement", "difference" or "fault"
        self._raised: BaseException | None = None
        self._thread: threading.Thread | None = None
        # Under the intake's in-flight lock: the hand-off of a reader left running.
        self._reader_closed = False
        self._count_held = False
        self.readback_sha256: str | None = None

    # -- the writer's side ------------------------------------------------------------

    def hash_chunk(self, digest: Any, received: int, data: bytes) -> list[tuple[int, Any]]:
        """Update ``digest`` with ``data``, which starts at byte ``received`` of the file.

        Returns each segment boundary the chunk reaches or passes, in order, with a
        copy of the hash at that boundary. No byte is hashed twice.
        """

        crossed: list[tuple[int, Any]] = []
        end = received + len(data)
        boundary = (received // self._segment + 1) * self._segment
        cut = 0
        with memoryview(data) as view:
            while boundary <= end:
                digest.update(view[cut : boundary - received])
                crossed.append((boundary, digest.copy()))
                cut = boundary - received
                boundary += self._segment
            digest.update(view[cut:])
        return crossed

    def failed(self) -> bool:
        """Say whether a difference or a fault has been found; raise what the reader raised."""

        with self._cond:
            return self._failed_locked()

    def hand_over(self, end: int, digest: Any) -> None:
        """Give the reader the boundary ``end``; the bytes up to it have been flushed.

        Returns once at most two handed-over segments are unverified, or when the
        read-back has failed. While it waits the writer takes no further chunk.
        """

        fault: str | None = None
        with self._cond:
            if self._failed_locked():
                return
            self._steps.append(_Step(end=end, expected=digest.hexdigest(), final=False))
            if self._thread is None:
                thread = threading.Thread(target=self._run, name="sutra-readback", daemon=True)
                thread.start()
                self._thread = thread
            self._cond.notify_all()
            fault = self._wait_locked(lambda: len(self._steps) <= _UNVERIFIED_SEGMENTS_BOUND)
            self._failed_locked()
        if fault is not None:
            self._log_fault(fault)

    def finish(self, size: int, expected: str) -> bool:
        """Give the reader the end of the file; its ``size`` bytes have been flushed.

        True only when the whole file read back as ``size`` bytes hashing to
        ``expected``, with the reader's descriptor closed.
        """

        step = _Step(end=size, expected=expected, final=True)
        fault: str | None = None
        with self._cond:
            if self._failed_locked():
                return False
            self._steps.append(step)
            self._cond.notify_all()
            threaded = self._thread is not None
            if threaded:
                fault = self._wait_locked(lambda: False)
        if not threaded:
            # The file ended before its first boundary: read it back here, in the caller's thread.
            outcome = self._settle()
            with self._in_flight.lock:
                self._reader_closed = True
            with self._cond:
                self._outcome = outcome
        if fault is not None:
            self._log_fault(fault)
        with self._cond:
            self._failed_locked()
            return self._outcome == "agreement"

    def stop(self) -> bool:
        """Stop the reader and join it for at most ``JOIN_GRACE_SECONDS``.

        True when the reader has ended with its descriptor closed. A reader still
        blocked after the grace is left running, the caller must leave the file in
        place, and the upload stays counted as in flight, once, until that reader has
        closed its descriptor. Idempotent.
        """

        with self._cond:
            self._stop = True
            self._cond.notify_all()
        thread = self._thread
        if thread is None:
            return True
        with self._in_flight.lock:
            already_waited = self._count_held
        if not already_waited:
            thread.join(JOIN_GRACE_SECONDS)
        with self._in_flight.lock:
            if self._reader_closed or not thread.is_alive():
                return True
            if not self._count_held:
                self._count_held = True
                self._in_flight.in_flight += 1
                LOG.warning(
                    "read-back reader still blocked after %gs; the upload stays in flight "
                    "until it has closed its descriptor: intake_id=%s relpath=%s",
                    JOIN_GRACE_SECONDS,
                    self._intake_id,
                    self._relpath,
                )
            return False

    def _failed_locked(self) -> bool:
        if self._raised is not None:
            raise self._raised
        return self._outcome in {"difference", "fault"}

    def _wait_locked(self, done: Callable[[], bool]) -> str | None:
        """Wait, holding the condition, until ``done()`` or an outcome.

        Every wait is timed. On each wake: a failure carried from the reader, whether
        its thread is alive, whether the call is active, and progress. Returns the
        cause when the wait itself ends as a fault.
        """

        started = time.monotonic()
        while self._outcome is None and self._raised is None and not done():
            thread = self._thread
            if thread is not None and not thread.is_alive():
                raise RuntimeError("read-back reader ended without an outcome")
            if not self._is_active():
                return self._fault_locked("the call is no longer active")
            deadline = READER_DEADLINE_SECONDS
            quiet = time.monotonic() - max(started, self._last_block_at)
            if quiet >= deadline:
                return self._fault_locked(f"no block read back for {deadline:g}s")
            self._cond.wait(min(_WAIT_POLL_SECONDS, deadline - quiet))
        return None

    def _fault_locked(self, cause: str) -> str:
        self._outcome = "fault"
        self._stop = True
        self._cond.notify_all()
        return cause

    def _log_fault(self, cause: str) -> None:
        LOG.error(
            "read-back fault; the file is not receipted: intake_id=%s relpath=%s cause=%s",
            self._intake_id,
            self._relpath,
            cause,
        )

    # -- the reader's side ------------------------------------------------------------

    def _run(self) -> None:
        outcome: str | None = None
        raised: BaseException | None = None
        try:
            outcome = self._settle()
        except BaseException as exc:
            raised = exc
        finally:
            # The descriptor is closed: give back a count held for this reader, exactly once.
            with self._in_flight.lock:
                self._reader_closed = True
                if self._count_held:
                    self._in_flight.in_flight = max(0, self._in_flight.in_flight - 1)
        with self._cond:
            if self._outcome is None and self._raised is None:
                self._outcome, self._raised = outcome, raised
            elif raised is not None:
                LOG.error(
                    "read-back reader raised after the upload had moved on: "
                    "intake_id=%s relpath=%s",
                    self._intake_id,
                    self._relpath,
                    exc_info=raised,
                )
            self._cond.notify_all()

    def _settle(self) -> str | None:
        """Read back until an outcome, with the descriptor closed before returning or raising.

        ``agreement``, ``difference`` or ``fault``; None when the writer stopped the
        reader. An exception that is not a fault propagates.
        """

        try:
            return self._read_back()
        except OSError as exc:
            self._log_fault(f"{type(exc).__name__}: {exc}")
        except ReadbackMountError as exc:
            self._log_fault(f"read-back descriptor's mount: {exc.reason}")
        return "fault"

    def _read_back(self) -> str | None:
        reader: _AlignedReader | None = None
        outcome: str | None
        try:
            outcome = None
            while outcome is None:
                step = self._next_step()
                if reader is None:
                    # The first verification step: never before a flush.
                    reader = _AlignedReader(
                        self._path,
                        self._written_dev,
                        self._mount_check,
                        before_block=self._before_block,
                        after_block=self._after_block,
                    )
                kind = self._verify(reader, step)
                if kind is not None:
                    self._record_difference(kind, step, reader)
                    outcome = "difference"
                else:
                    with self._cond:
                        self._steps.popleft()
                        self._verified_to = step.end
                        self._cond.notify_all()
                    if step.final:
                        self.readback_sha256 = reader.digest.hexdigest()
                        outcome = "agreement"
        except _Stopped:
            outcome = None
        except BaseException:
            if reader is not None:
                with contextlib.suppress(OSError):
                    reader.close()
            raise
        if reader is not None:
            reader.close()
        return outcome

    def _next_step(self) -> _Step:
        with self._cond:
            while True:
                if self._stop:
                    raise _Stopped
                if self._steps:
                    return self._steps[0]
                self._cond.wait(_WAIT_POLL_SECONDS)

    def _before_block(self) -> None:
        if self._stop:
            raise _Stopped

    def _after_block(self) -> None:
        with self._cond:
            self._last_block_at = time.monotonic()
            self._cond.notify_all()

    def _verify(self, reader: _AlignedReader, step: _Step) -> str | None:
        """Return the kind of difference this step found, or None when it read back equal."""

        if step.final:
            kind = reader.finish(step.end)
            if kind is not None:
                return kind
        elif not reader.read_to(step.end):
            return "short"
        self._before_block()
        if reader.digest.hexdigest() != step.expected:
            return "mismatch"
        return None

    def _record_difference(self, kind: str, step: _Step, reader: _AlignedReader) -> None:
        """Append the event at the moment the difference is found."""

        event: dict[str, Any] = {
            "at": dt.datetime.now(dt.UTC).isoformat(),
            "intake_id": self._intake_id,
            "relpath": self._relpath,
            "kind": kind,
            "segment_start": self._verified_to,
            "segment_end": step.end,
            "expected_prefix_sha256": step.expected,
            "observed_prefix_sha256": reader.digest.hexdigest(),
            "bytes_read": reader.bytes_read,
            "service_version": sutradhara.__version__,
        }
        LOG.warning(
            "read-back difference; the file is not receipted: intake_id=%s relpath=%s "
            "kind=%s segment=%d-%d",
            self._intake_id,
            self._relpath,
            kind,
            self._verified_to,
            step.end,
        )
        if self._events_path is None:
            LOG.error("read-back event has no events file to go to: %s", _event_line(event))
            return
        try:
            append_event(self._events_path, event)
        except OSError:
            LOG.error(
                "read-back event could not be appended: %s", _event_line(event), exc_info=True
            )
