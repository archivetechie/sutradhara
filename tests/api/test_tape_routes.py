"""The tape viewer's public contract, from the owner lookup to the window log."""

import datetime as dt
import json
from itertools import product
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import grpc
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, update

from sutradhara import archive_report
from sutradhara._proto import layer5_pb2 as p
from sutradhara._proto import layer5_pb2_grpc as rpc
from sutradhara.backend.remanence import _grpc_channel_options
from sutradhara.catalog.models import Backend, Pool
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import BackendKind, BackendTier
from tests.api.conftest import auth_headers, make_api_app

URL = "/api/ui/tape"
OWNER = "unix:/private/second"
OTHER = "unix:/private/first"
POOL = "backup-tape"
NOW = "2026-12-12T10:00:00+00:00"
START = "2026-12-11T22:00:00+00:00"
END = "2026-12-12T02:00:00+00:00"
A, B, C = b"a" * 16, b"b" * 16, b"c" * 16
D = b"d" * 16
IDLE = p.DriveAssignment.DRIVE_ASSIGNMENT_STATE_IDLE
ACTIVE = p.DriveAssignment.DRIVE_ASSIGNMENT_STATE_ACTIVE
CAT = p.DRIVE_CATALOG_STATE_CATALOGED
CLEAR = dict(unprotected_bytes=0, closeout_due=False, closeout_overdue=False)
U32 = 2**32 - 1


def notice(level, kind):
    return dict(level=level, kind=kind, deliveries=kind not in ("spare", "history"))


CALM = notice("calm", "spare")
CHECK = notice("check", "other")
INV = notice("check", "inventory")
HISTORY = notice("check", "history")
LIST = notice("check", "list")
PREPARE = notice("prepare", "no_spare")
NONE = notice("urgent", "none_ready")
CLOSING = notice("urgent", "closing")
UNKNOWN = dict(
    read_at=None,
    timezone=None,
    tape_loader_label=None,
    cartridges=None,
    inventory=None,
    window=None,
    attention=CHECK,
)


def empty_history(status):
    return dict(status=status, started_at=None, ended_at=None, stop_reason=None)


def record(**changes):
    return json.dumps(
        dict(
            date="2026-12-11",
            started_at=START,
            ended_at=END,
            stop_reason="deadline",
            stop_detail="error /secret/file",
        )
        | changes
    )


def blank(key=A, label="A1", **changes):
    return p.Tape(
        **(
            dict(
                tape_uuid=key,
                voltag=label,
                kind="data",
                pool_id=POOL,
                state=p.Tape.TAPE_STATE_READY,
                block_size_bytes=1024,
                **CLEAR,
            )
            | changes
        )
    )


def drive(bay=0, key=D):
    return p.Drive(
        element_address=bay,
        drive_uuid=key,
        status=p.Drive.DRIVE_STATUS_IDLE,
        catalog_state=CAT,
        cleaning_due="none",
        fenced=False,
        host_device_path="/private/drive",
    )


class Rig:
    def reset(self):
        self.catalog = p.ListTapesResponse(tapes=[blank()])
        self.live = p.GetLiveStatusResponse(snapshot_at_utc=NOW)
        self.live.library_authority_health.status = p.ComponentHealth.STATUS_HEALTHY
        self.lib = self.live.libraries.add(managed="rem")
        self.lib.library.library_serial = "target"
        self.lib.library.product_revision = "D.00"
        self.lib.last_inventory_at.FromJsonString(END)
        self.drive = self.lib.drives.add()
        self.drive.CopyFrom(drive())
        self.slot = self.lib.slots.add(element_address=0, tape_uuid=A, voltag="A1")
        self.lib.slots.add(element_address=1)
        self.lib.import_export_ports.add(element_address=1, voltag="A1", tape_uuid=A)
        self.assignment = self.live.drive_assignments.add(
            library_serial="target", bay=0, drive_uuid=D, state=IDLE
        )
        self.tape = self.catalog.tapes[0]
        self.failure = None
        self.calls = []
        self.sql = []
        self.opens = []
        self.reads = []

    def second(self, **changes):
        self.lib.slots.add(element_address=2, tape_uuid=B, voltag="B2")
        self.catalog.tapes.append(blank(B, "B2", **changes))
        return self.catalog.tapes[-1]

    def seated(self):
        self.slot.Clear()
        self.drive.status = p.Drive.DRIVE_STATUS_LOADED
        self.drive.loaded_tape_uuid = A
        self.drive.loaded_tape_barcode = "A1"
        self.assignment.loaded_tape_uuid = A
        self.drive.MergeFrom(p.Drive(**CLEAR))

    def channel(self, target, *, options):
        self.calls.append(("channel", target, options))
        if self.failure == "channel":
            raise ValueError
        return SimpleNamespace(close=lambda: self.calls.append("close"))

    def library_stub(self, channel):
        if self.failure == "library":
            raise RuntimeError
        return SimpleNamespace(GetLiveStatus=self.status)

    def catalog_stub(self, channel):
        if self.failure == "catalog":
            raise RuntimeError
        return SimpleNamespace(ListTapes=self.list_tapes)

    def list_tapes(self, request, *, timeout):
        self.calls.append(
            (
                "list",
                type(request),
                [(f.name, v) for f, v in request.ListFields()],
                request.HasField("page_token"),
                timeout,
            )
        )
        if (
            self.failure in ("list", "both")
            or request.library_uuid
            or request.page_size
            or request.HasField("page_token")
        ):
            raise grpc.RpcError
        if self.failure == "bad_list":
            return object()
        return self.catalog

    def status(self, request, *, timeout):
        self.calls.append(("status", type(request), request.ListFields(), timeout))
        if self.failure in ("status", "both"):
            raise grpc.RpcError
        if self.failure == "bad_status":
            return object()
        return self.live

    def get(self, headers=None):
        response = self.client.get(
            URL, headers=auth_headers("viewer") if headers is None else headers
        )
        assert response.status_code == 200
        return response.json()

    def change(self, model, **changes):
        with self.engine.begin() as conn:
            conn.execute(
                update(model).where(model.id == (POOL if model is Pool else 2)).values(**changes)
            )
        self.sql.clear()


@pytest.fixture
def rig(api_engine, tmp_path, monkeypatch):
    r = Rig()
    r.engine = api_engine
    r.log = tmp_path / "window.jsonl"
    r.log.write_text(record())
    r.reset()
    with session_scope(api_engine) as session:
        for index, endpoint in enumerate((OTHER, OWNER), 1):
            session.add(
                Backend(
                    id=index,
                    name=f"archive-{index}",
                    kind=BackendKind.REM_TAPE,
                    config={"daemon_endpoint": endpoint},
                    tier=BackendTier.SELF_DESCRIBING,
                )
            )
        session.flush()
        session.add(Pool(id=POOL, backend_id=2, representation="native"))
    app = make_api_app(api_engine)
    app.state.remanence_endpoint = OTHER
    wrong = Mock(spec=["ListTapes", "GetLiveStatus"])
    wrong.ListTapes.return_value = p.ListTapesResponse()
    app.state.remanence_catalog_client = app.state.remanence_library_client = wrong
    r.client = TestClient(app)
    monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", str(r.log))
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "UTC")
    monkeypatch.setenv("SUTRA_WINDOW_LIBRARY_SERIAL", "target")
    monkeypatch.setenv("SUTRA_WINDOW_BAY", "0")
    monkeypatch.delenv("SUTRA_TAPE_LOADER_LABEL", raising=False)
    monkeypatch.setattr(grpc, "insecure_channel", r.channel)
    monkeypatch.setattr(rpc, "CatalogStub", r.catalog_stub)
    monkeypatch.setattr(rpc, "LibraryServiceStub", r.library_stub)

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromisoformat(NOW).astimezone(tz)

    monkeypatch.setattr(dt, "datetime", Clock)
    real_open = Path.open
    reader = archive_report.latest_window_line

    def track_open(path, mode="r", *args, **kwargs):
        if path == r.log and "r" in mode:
            r.opens.append(mode)
            if r.failure == "denied":
                raise PermissionError
        stream = real_open(path, mode, *args, **kwargs)
        if path == r.log and mode == "rb" and r.failure == "read_error":
            read = stream.read

            def fail_second_chunk(size):
                stream.read = Mock(side_effect=OSError())
                return read(size)

            stream.read = fail_second_chunk
        return stream

    def track_reader(path, **kwargs):
        line = reader(path, **kwargs)
        r.reads.append((kwargs.get("diagnostics"), line))
        return line

    monkeypatch.setattr(Path, "open", track_open)
    monkeypatch.setattr(archive_report, "latest_window_line", track_reader)

    @event.listens_for(api_engine, "before_cursor_execute")
    def track_sql(conn, cursor, statement, *args):
        r.sql.append(statement)

    yield r
    assert not wrong.mock_calls


CHANNEL = ("channel", OWNER, _grpc_channel_options(OWNER))
WIRE = [
    CHANNEL,
    ("list", p.ListTapesRequest, [("pool_id", POOL)], False, 3.0),
    ("status", p.GetLiveStatusRequest, [], 3.0),
    "close",
]


def test_viewer_and_wire_access_wire_denial(rig):
    for headers in (
        {},
        {"X-Authentik-Username": "user"},
        auth_headers("unknown"),
        auth_headers("restore-p2"),
        auth_headers("restore-p3"),
    ):
        response = rig.client.get(URL, headers=headers)
        assert response.status_code == 403
        assert response.json() == {
            "detail": {"error": "forbidden", "detail": "operator has no sutradhara role"}
        }
        assert not rig.calls
        assert not rig.opens
        assert not rig.sql
        assert not rig.reads


def test_viewer_and_wire_access_wire_empty_and_errors(rig, monkeypatch):
    monkeypatch.delenv("SUTRA_WINDOW_BAY")
    rig.log.unlink()
    for failure in (
        None,
        "list",
        "bad_list",
        "status",
        "bad_status",
        "both",
        "library",
        "catalog",
        "channel",
    ):
        rig.reset()
        rig.catalog.Clear()
        rig.failure = failure
        body = rig.get()
        if failure in (None, "list", "bad_list"):
            assert body == dict(
                read_at=NOW,
                timezone="UTC",
                tape_loader_label="the administrator",
                cartridges=None if failure else [],
                inventory=None,
                window=empty_history("missing"),
                attention=LIST if failure else NONE,
            )
        else:
            assert body == UNKNOWN
            assert not rig.opens
        assert rig.calls == (
            {
                "channel": [CHANNEL],
                "library": [CHANNEL, "close"],
                "catalog": [CHANNEL, "close"],
            }.get(failure, WIRE)
        )


def test_viewer_and_wire_access_wire_owner(rig):
    for config in (
        None,
        {},
        {"daemon_endpoint": OWNER, "fixture_path": "fixture"},
        {"daemon_endpoint": " "},
        {"daemon_endpoint": 42},
        {"daemon_endpoint": "https://host.example"},
    ):
        rig.change(Backend, config=config)
        assert rig.get() == UNKNOWN
        assert not rig.calls
    rig.change(Backend, kind=BackendKind.MEMORY, config={"daemon_endpoint": OWNER})
    assert rig.get() == UNKNOWN
    rig.change(Pool, id="another")
    assert rig.get() == UNKNOWN
    assert not rig.calls
    assert not rig.opens


def test_viewer_and_wire_access_wire_association(rig, monkeypatch):
    rig.catalog.Clear()
    rig.live.libraries.append(rig.lib)
    assert rig.get() == UNKNOWN
    del rig.live.libraries[-1]
    rig.lib.managed = "foreign"
    assert rig.get() == UNKNOWN
    rig.lib.managed = "rem"
    for value in ("elsewhere", "", " "):
        monkeypatch.setenv("SUTRA_WINDOW_LIBRARY_SERIAL", value)
        assert rig.get() == UNKNOWN
    assert not rig.opens


def test_viewer_and_wire_public_contract(rig):
    before = (rig.live.SerializeToString(), rig.catalog.SerializeToString(), rig.log.read_bytes())
    for headers in [auth_headers(role) for role in ("viewer", "operator", "admin", "restore")] + [
        {"X-Authentik-Groups": "sutradhara-oversight"}
    ]:
        body = rig.get(headers)
        assert body == dict(
            read_at=NOW,
            timezone="UTC",
            tape_loader_label="the administrator",
            cartridges=[
                dict(
                    barcode="A1",
                    state="ready",
                    file_recorded=False,
                    amount="unrecorded",
                    written_bytes=None,
                    location="slot",
                    address=0,
                    closing_due=False,
                    spare=True,
                    exclusion=None,
                    writing=False,
                )
            ],
            inventory=dict(
                at=END,
                stale=False,
                drives=[dict(address=0, occupancy="empty", barcode=None)],
                slots=[
                    dict(address=0, occupancy="occupied", barcode="A1"),
                    dict(address=1, occupancy="unknown", barcode=None),
                ],
            ),
            window=dict(status="finished", started_at=START, ended_at=END, stop_reason="deadline"),
            attention=CALM,
        )
        assert rig.calls == WIRE
        rig.calls.clear()
    assert len(rig.sql) == 5
    assert all(s.lstrip().upper().startswith("SELECT") for s in rig.sql)
    assert before == (
        rig.live.SerializeToString(),
        rig.catalog.SerializeToString(),
        rig.log.read_bytes(),
    )


def test_viewer_and_wire_labels(rig, monkeypatch):
    for raw in (
        " /secret/file ",
        "host.example",
        "97892b60-5fc0-46d8-bea4-e795bb5bda11",
        "A\tB",
        "A\nB",
        "A  B",
        "_a",
        "a" * 81,
        "\u0301a",
    ):
        monkeypatch.setenv("SUTRA_TAPE_LOADER_LABEL", raw)
        rig.tape.voltag = rig.slot.voltag = raw
        body = rig.get()
        assert body["tape_loader_label"] is None
        assert body["cartridges"][0]["barcode"] is None
        assert body["cartridges"][0]["location"] == "unknown"
        assert body["inventory"]["slots"][0]["barcode"] is None
        assert body["attention"] == INV
    rig.tape.voltag = rig.slot.voltag = "  2-B_c  "
    for raw in ("  Ope\u0301rateurs 夜班 ", "A" * 80, "   "):
        monkeypatch.setenv("SUTRA_TAPE_LOADER_LABEL", raw)
        body = rig.get()
        assert body["tape_loader_label"] == (raw.strip() or "the administrator")
        assert body["cartridges"][0]["barcode"] == "2-B_c"
        assert body["attention"] == CALM
    monkeypatch.setenv("SUTRA_TAPE_LOADER_LABEL", "host.example")
    assert rig.get()["attention"] == CHECK
    for raw in ("X" * 25, "\tA1", "A1\n", "Ā"):
        rig.tape.voltag = raw
        assert rig.get()["cartridges"][0]["barcode"] is None


def decision(body, spare, reason, attention):
    row = body["cartridges"][0]
    assert row["spare"] is spare
    assert row["exclusion"] == reason
    assert body["attention"] == attention
    return row


def test_spare_matrix_file_zero(rig):
    rig.tape.last_committed_tape_file = 0
    body = rig.get()
    assert body["cartridges"][0]["amount"] == "unknown"
    decision(body, False, "written", PREPARE)


def test_spare_matrix_amounts(rig):
    for file, extent, block in product((None, 0, 9), (None, 0, 2**64 - 1), (None, 0, 1024, 2**32)):
        rig.tape.CopyFrom(
            blank(last_committed_tape_file=file, written_extent_lba=extent, block_size_bytes=block)
        )
        body = rig.get()
        if file is not None or extent is not None:
            row = decision(body, False, "written", PREPARE)
            known = extent is not None and block not in (0, None)
            assert row["amount"] == ("known" if known else "unknown")
            assert row["written_bytes"] == (str(extent * block) if known else None)
        else:
            row = (
                decision(body, True, None, CALM)
                if block == 1024
                else decision(body, None, "unknown", CHECK)
            )
            assert row["amount"] == "unrecorded"
            assert row["written_bytes"] is None
        assert row["file_recorded"] is (file is not None)


def test_spare_matrix_geometry(rig):
    for k, m, n, ok in (
        (2, 1, 1, True),
        (1, 1, 1, False),
        (2, 0, 1, False),
        (2, 2, 1, True),
        (2, 3, 1, False),
        (254, 1, 1, True),
        (254, 2, 1, False),
        (2, 1, 0, False),
        (2, 1, U32 // 3, True),
        (2, 1, U32 // 3 + 1, False),
    ):
        rig.tape.CopyFrom(
            blank(
                scheme_id="rs",
                data_blocks_per_stripe=k,
                parity_blocks_per_stripe=m,
                stripes_per_neighborhood=n,
            )
        )
        decision(rig.get(), True, None, CALM) if ok else decision(rig.get(), None, "unknown", CHECK)
    fields = dict(
        scheme_id="rs",
        data_blocks_per_stripe=2,
        parity_blocks_per_stripe=1,
        stripes_per_neighborhood=1,
    )
    for name in fields:
        rig.tape.CopyFrom(blank(**fields))
        rig.tape.ClearField(name)
        decision(rig.get(), None, "unknown", CHECK)
    rig.tape.CopyFrom(blank(**(fields | {"scheme_id": " "})))
    decision(rig.get(), None, "unknown", CHECK)
    for block in (1, U32):
        rig.tape.CopyFrom(blank(block_size_bytes=block))
        decision(rig.get(), True, None, CALM)


def test_spare_matrix_list_incomplete(rig):
    for changes in (
        dict(pool_id=None),
        dict(pool_id="other"),
        dict(kind=None),
        dict(kind=""),
        dict(kind="cleaning"),
        dict(kind="unknown"),
        {},
    ):
        rig.reset()
        rig.second(**changes)
        if not changes:
            rig.catalog.next_page_token.value = b"more"
        body = rig.get()
        assert body["cartridges"] is None
        assert body["attention"] == LIST
        assert body["inventory"]["at"] == END
        assert body["window"]["stop_reason"] == "deadline"
        assert rig.calls == WIRE


def test_spare_matrix_observations(rig):
    for changes in (
        dict(open_epoch_start=0),
        dict(open_epoch_end=1),
        dict(open_epoch_start=2, open_epoch_end=2),
        dict(open_epoch_start=3, open_epoch_end=1),
    ):
        rig.tape.CopyFrom(blank(**changes))
        assert decision(rig.get(), None, "unknown", CHECK)["amount"] == "unknown"
    for changes in (dict(open_epoch_start=0, open_epoch_end=1), dict(unprotected_bytes=1)):
        rig.tape.CopyFrom(blank(**changes))
        assert decision(rig.get(), False, "written", PREPARE)["amount"] == "unknown"
    rig.tape.CopyFrom(blank())
    rig.tape.unprotected_since.FromJsonString(START)
    assert decision(rig.get(), None, "unknown", CHECK)["amount"] == "unknown"
    for changes in (
        dict(closeout_authority_error="hidden"),
        dict(closeout_due=None),
        dict(closeout_overdue=None),
        dict(unprotected_bytes=None),
    ):
        rig.tape.CopyFrom(blank(**changes))
        assert decision(rig.get(), None, "unknown", CHECK)["closing_due"] is None
    rig.tape.CopyFrom(blank(closeout_retry_reason="private"))
    decision(rig.get(), None, "unknown", CHECK)
    for changes in (dict(seal_due=""), dict(closeout_due=True), dict(closeout_overdue=True)):
        rig.tape.CopyFrom(blank(**changes))
        assert decision(rig.get(), False, "closing", CLOSING)["closing_due"] is True


def test_spare_matrix_debt_and_loaded(rig):
    rig.live.closeout_debt.append(rig.tape)
    assert decision(rig.get(), None, "unknown", CHECK)["closing_due"] is False
    rig.live.closeout_debt[0].Clear()
    decision(rig.get(), None, "unknown", CHECK)
    for changes in (
        dict(state=p.Tape.TAPE_STATE_RETIRED),
        dict(kind="cleaning"),
        dict(pool_id="else"),
        dict(assignment_generation=1),
        dict(block_size_bytes=1),
        dict(last_committed_tape_file=0),
        dict(written_extent_lba=0),
        dict(unprotected_bytes=1),
        dict(closeout_due=True),
    ):
        rig.reset()
        rig.live.closeout_debt.append(blank(**changes))
        row = decision(rig.get(), None, "unknown", CHECK)
        assert row["state"] == "ready"
        assert row["file_recorded"] is False
        if "closeout_due" in changes:
            assert row["closing_due"] is None
        if changes.keys() & {"last_committed_tape_file", "written_extent_lba", "unprotected_bytes"}:
            assert row["amount"] == "unknown"
    rig.reset()
    rig.second()
    rig.live.closeout_debt.append(blank(A, "B2"))
    assert [row["spare"] for row in rig.get()["cartridges"]] == [None, None]
    rig.reset()
    rig.seated()
    rig.drive.ClearField("closeout_due")
    assert decision(rig.get(), None, "unknown", CHECK)["closing_due"] is None
    rig.drive.closeout_due = True
    assert decision(rig.get(), None, "unknown", CHECK)["closing_due"] is None
    rig.drive.closeout_due = False
    rig.drive.unprotected_bytes = 1
    assert decision(rig.get(), None, "unknown", CHECK)["amount"] == "unknown"
    rig.tape.unprotected_bytes = 1
    decision(rig.get(), False, "written", PREPARE)


def test_spare_matrix_authority(rig):
    health = p.ComponentHealth
    for status in (health.STATUS_READ_ONLY, health.STATUS_FAILED):
        rig.live.library_authority_health.status = status
        decision(rig.get(), False, "blocked", PREPARE)
    for status in (health.STATUS_DEGRADED, health.STATUS_OTHER, 0, 99, None):
        if status is None:
            rig.live.ClearField("library_authority_health")
        else:
            rig.live.library_authority_health.status = status
        decision(rig.get(), None, "unknown", CHECK)
    rig.reset()
    rig.lib.changer_wait = " "
    decision(rig.get(), None, "unknown", CHECK)
    rig.lib.changer_wait = "wait /secret"
    decision(rig.get(), False, "blocked", PREPARE)
    rig.reset()
    for changes in (dict(retired=True), dict(retired=False, accepts_writes=False)):
        rig.change(Pool, **changes)
        decision(rig.get(), False, "blocked", PREPARE)


def test_spare_matrix_required_drive(rig, monkeypatch):
    for changes in (
        dict(fenced=True),
        dict(catalog_state=p.DRIVE_CATALOG_STATE_RETIRED),
        dict(status=p.Drive.DRIVE_STATUS_UNREACHABLE),
        dict(status=p.Drive.DRIVE_STATUS_FENCED),
        dict(status=p.Drive.DRIVE_STATUS_CLEANING),
        dict(cleaning_due="now"),
        dict(cleaning_due="periodic"),
        dict(active_alert_names=["CLEAN_NOW"]),
    ):
        rig.reset()
        rig.drive.MergeFrom(p.Drive(**changes))
        decision(rig.get(), False, "blocked", PREPARE)
    for field in ("cleaning_due", "drive_uuid", "fenced", "catalog_state"):
        rig.reset()
        rig.drive.ClearField(field)
        decision(rig.get(), None, "unknown", CHECK)
    for changes in (
        dict(cleaning_due="later"),
        dict(catalog_state=p.DRIVE_CATALOG_STATE_AMBIGUOUS),
        dict(catalog_state=p.DRIVE_CATALOG_STATE_UNCATALOGUED),
        dict(drive_uuid=b"x"),
    ):
        rig.reset()
        rig.drive.MergeFrom(p.Drive(**changes))
        decision(rig.get(), None, "unknown", CHECK)
    for status in (0, 99):
        rig.reset()
        rig.drive.status = status
        decision(rig.get(), None, "unknown", INV)
    rig.reset()
    rig.seated()
    rig.lib.drives.append(drive(1, C))
    monkeypatch.setenv("SUTRA_WINDOW_BAY", "1")
    rig.live.drive_assignments.add(library_serial="target", bay=1, state=IDLE)
    decision(rig.get(), True, None, CALM)
    rig.drive.fenced = True
    decision(rig.get(), False, "blocked", PREPARE)


def test_spare_matrix_fences(rig):
    for source in ("live", "catalog"):
        for keys, count, expected in (
            (dict(tape_uuid=A), 1, False),
            (dict(barcode=" A1 "), 1, False),
            (dict(tape_uuid=A), 0, False),
            (dict(tape_uuid=B), 1, True),
            (dict(barcode="B2"), 1, True),
            (dict(tape_uuid=B), 2, None),
            ({}, 1, None),
            (dict(tape_uuid=b"bad"), 1, None),
            (dict(barcode="/bad"), 1, None),
        ):
            rig.reset()
            reply = getattr(rig, source)
            reply.active_tape_io_fences.add(**keys)
            reply.active_tape_io_fence_count = count
            if expected is None:
                decision(rig.get(), None, "unknown", CHECK)
            elif expected:
                decision(rig.get(), True, None, CALM)
            else:
                decision(rig.get(), False, "blocked", PREPARE)
        rig.reset()
        rig.second()
        reply = getattr(rig, source)
        reply.active_tape_io_fences.add(tape_uuid=A, barcode="B2")
        reply.active_tape_io_fence_count = 1
        assert [r["exclusion"] for r in rig.get()["cartridges"]] == ["blocked", "blocked"]
        reply.active_tape_io_fences[0].ClearField("barcode")
        reply.active_tape_io_fence_count = 0
        assert [r["exclusion"] for r in rig.get()["cartridges"]] == ["blocked", "unknown"]
        rig.tape.ClearField("tape_uuid")
        reply.active_tape_io_fence_count = 1
        decision(rig.get(), None, "unknown", CHECK)


def test_levels_and_inventory_all_ready_due(rig):
    rig.tape.last_committed_tape_file = 0
    rig.tape.closeout_due = True
    body = rig.get()
    assert body["attention"]["level"] == "urgent"
    decision(body, False, "closing", CLOSING)


def test_levels_and_inventory_blanks_due(rig):
    rig.tape.seal_due = "private"
    rig.live.closeout_debt.append(rig.tape)
    rig.second(written_extent_lba=1)
    body = rig.get()
    assert body["attention"]["level"] == "urgent"
    decision(body, False, "closing", CLOSING)


def test_levels_and_inventory_priority(rig):
    rig.catalog.Clear()
    empty = rig.get()
    assert empty["attention"] == NONE
    rig.live.ClearField("library_authority_health")
    assert rig.get() == empty
    rig.reset()
    for state in range(1, 11):
        if state == p.Tape.TAPE_STATE_READY:
            continue
        rig.tape.CopyFrom(p.Tape(pool_id=POOL, kind="data", voltag="A1", tape_uuid=A, state=state))
        row = decision(rig.get(), False, "state", NONE)
        assert row["state"] == p.Tape.State.Name(state).removeprefix("TAPE_STATE_").lower()
        assert row["closing_due"] is None
    rig.second()
    decision(rig.get(), False, "state", CALM)
    rig.reset()
    for state in (0, 99):
        rig.tape.state = state
        assert decision(rig.get(), None, "unknown", CHECK)["state"] == "unknown"
    rig.reset()
    rig.tape.written_extent_lba = 1
    decision(rig.get(), False, "written", PREPARE)
    rig.drive.fenced = True
    rig.log.unlink()
    body = rig.get()
    decision(body, False, "written", PREPARE)
    assert body["window"] == empty_history("missing")
    rig.reset()
    rig.log.write_text(record(stop_reason="load a blank tape"))
    decision(rig.get(), True, None, HISTORY)
    rig.second(closeout_due=True)
    decision(rig.get(), True, None, HISTORY)
    rig.log.write_text(record())
    decision(rig.get(), True, None, CALM)
    rig.catalog.tapes[1].last_committed_tape_file = 0
    decision(rig.get(), True, None, CHECK)
    rig.lib.last_inventory_at.FromJsonString(START)
    decision(rig.get(), True, None, INV)


def test_levels_and_inventory_bay(rig, monkeypatch):
    for value in (None, "", " 0", "\uff10", "1", "-1", str(2**32)):
        if value is None:
            monkeypatch.delenv("SUTRA_WINDOW_BAY")
        else:
            monkeypatch.setenv("SUTRA_WINDOW_BAY", value)
        body = rig.get()
        assert body["inventory"] is None
        row = decision(body, None, "unknown", INV)
        assert row["location"] == "unknown"
        assert row["address"] is None
        assert row["writing"] is False
    monkeypatch.setenv("SUTRA_WINDOW_BAY", "0")
    rig.lib.drives.append(drive(0, C))
    assert rig.get()["inventory"] is None
    rig.lib.ClearField("drives")
    assert rig.get()["inventory"] is None
    rig.reset()
    rig.lib.ClearField("slots")
    decision(rig.get(), None, "unknown", INV)
    for date in (None, "2026-12-13T00:00:00Z", "bad"):
        rig.reset()
        if date is None:
            rig.lib.ClearField("last_inventory_at")
        elif date == "bad":
            rig.lib.last_inventory_at.nanos = -1
        else:
            rig.lib.last_inventory_at.FromJsonString(date)
        body = rig.get()
        assert body["inventory"]["at"] is None
        assert body["inventory"]["stale"] is None
        assert decision(body, None, "unknown", INV)["location"] == "unknown"


def test_levels_and_inventory_keys(rig):
    for side, field in (
        ("slot", "voltag"),
        ("tape", "voltag"),
        ("slot", "tape_uuid"),
        ("tape", "tape_uuid"),
    ):
        rig.reset()
        getattr(rig, side).ClearField(field)
        row = decision(
            rig.get(), True, None, (INV if side == "slot" else CHECK) if field == "voltag" else CALM
        )
        assert row["location"] == "slot"
    for key in (b"", b"short", b"\0" * 16, B):
        rig.reset()
        rig.slot.tape_uuid = key
        assert decision(rig.get(), None, "unknown", INV)["location"] == "unknown"
    rig.reset()
    rig.slot.voltag = "A10"
    decision(rig.get(), None, "unknown", INV)
    for duplicate in ("uuid", "barcode", "address", "catalog_uuid", "catalog_barcode"):
        rig.reset()
        rig.second()
        if duplicate == "uuid":
            rig.lib.slots.add(element_address=3, tape_uuid=A)
        elif duplicate == "barcode":
            rig.lib.slots.add(element_address=3, voltag=" A1 ")
        elif duplicate == "address":
            rig.lib.slots.add(element_address=0)
        elif duplicate == "catalog_uuid":
            rig.catalog.tapes.append(blank(A, "C3"))
        else:
            rig.catalog.tapes.append(blank(C, "A1"))
        body = rig.get()
        assert decision(body, None, "unknown", INV)["location"] == "unknown"
        unrelated = body["cartridges"][1]
        if duplicate == "address":
            assert unrelated["spare"] is True
        else:
            assert (unrelated["spare"], unrelated["exclusion"]) == (None, "unknown")
    rig.reset()
    rig.second()
    rig.slot.voltag = "B2"
    assert [r["location"] for r in rig.get()["cartridges"]] == ["unknown", "unknown"]


def test_levels_and_inventory_search(rig):
    rig.slot.Clear()
    row = decision(rig.get(), False, "absent", PREPARE)
    assert row["location"] == "absent"
    assert row["address"] is None
    rig.drive.status = p.Drive.DRIVE_STATUS_LOADED
    body = rig.get()
    assert body["inventory"]["drives"] == [dict(occupancy="occupied", barcode=None, address=0)]
    row = decision(body, None, "unknown", INV)
    assert (row["location"], row["address"]) == ("unknown", None)
    rig.drive.loaded_tape_barcode = "/secret"
    decision(rig.get(), None, "unknown", INV)
    rig.drive.status = p.Drive.DRIVE_STATUS_IDLE
    rig.drive.loaded_tape_barcode = "A1"
    body = rig.get()
    assert body["inventory"]["drives"] == [dict(occupancy="unknown", barcode=None, address=0)]
    decision(body, None, "unknown", INV)
    rig.reset()
    rig.seated()
    rig.drive.ClearField("loaded_tape_barcode")
    row = decision(rig.get(), True, None, INV)
    assert (row["location"], row["address"]) == ("drive", 0)
    rig.lib.drives.append(drive(1, C))
    rig.lib.drives[1].element_address = 0
    rig.drive.ClearField("element_address")
    row = decision(rig.get(), None, "unknown", INV)
    assert (row["location"], row["address"]) == ("drive", None)


def test_levels_and_inventory_activity(rig):
    rig.seated()
    row = decision(rig.get(), True, None, CALM)
    assert row["writing"] is False
    rig.live.drive_assignments.clear()
    assert decision(rig.get(), None, "unknown", CHECK)["writing"] is None
    for gap in (
        "complete",
        "foreign",
        "classification",
        "serial",
        "duplicate_serial",
        "no_drives",
        "no_assignments",
        "no_member",
        "no_uuid",
        "short",
        "no_bay",
        "duplicate_bay",
        "duplicate_uuid",
        "uncataloged",
        "duplicate_assignment",
        "extra",
        "unspecified",
        "hint",
        "mismatch",
        "active",
        "drive_session",
        "assignment_session",
        "busy",
        "idle_load",
        "loaded",
        "slot_load",
        "target_slot_load",
        "consistent_load",
        "duplicate_load",
        "load_mismatch",
    ):
        rig.reset()
        lib = rig.live.libraries.add(managed="rem")
        lib.library.library_serial = "second"
        d = lib.drives.add()
        d.CopyFrom(drive(0, C))
        assignment = rig.live.drive_assignments.add(library_serial="second", bay=0, state=IDLE)
        match gap:
            case "foreign":
                lib.managed = "foreign"
                del rig.live.drive_assignments[-1]
            case "classification":
                lib.managed = ""
            case "serial":
                lib.library.library_serial = " "
            case "duplicate_serial":
                rig.live.libraries.append(lib)
            case "no_drives":
                lib.drives.clear()
            case "no_assignments":
                rig.live.drive_assignments.clear()
            case "no_member":
                del rig.live.drive_assignments[-1]
            case "no_uuid":
                d.ClearField("drive_uuid")
            case "short":
                d.drive_uuid = b"bad"
            case "no_bay":
                d.ClearField("element_address")
            case "duplicate_bay":
                lib.drives.append(drive(0, B))
            case "duplicate_uuid":
                d.drive_uuid = D
            case "uncataloged":
                d.catalog_state = 0
            case "duplicate_assignment":
                rig.live.drive_assignments.append(assignment)
            case "extra":
                rig.live.drive_assignments.add(library_serial="third", state=IDLE)
            case "unspecified":
                assignment.state = 0
            case "hint":
                assignment.drive_uuid = D
            case "mismatch":
                assignment.bay = 3
            case "active":
                assignment.state = ACTIVE
            case "drive_session":
                d.session_id = b""
            case "assignment_session":
                assignment.current_session_id = b""
            case "busy":
                d.status = p.Drive.DRIVE_STATUS_BUSY
            case "idle_load":
                assignment.loaded_tape_uuid = B
            case "loaded":
                d.status = p.Drive.DRIVE_STATUS_LOADED
            case "consistent_load" | "duplicate_load" | "load_mismatch" | "target_slot_load":
                rig.seated()
                d.status = p.Drive.DRIVE_STATUS_LOADED
                d.loaded_tape_uuid = assignment.loaded_tape_uuid = B
                d.loaded_tape_barcode = "B2"
                if gap == "duplicate_load":
                    d.loaded_tape_uuid = assignment.loaded_tape_uuid = A
                if gap == "load_mismatch":
                    assignment.loaded_tape_uuid = A
                if gap == "target_slot_load":
                    rig.slot.tape_uuid = B
            case "slot_load":
                d.status = p.Drive.DRIVE_STATUS_LOADED
                d.loaded_tape_uuid = assignment.loaded_tape_uuid = B
                lib.slots.add(tape_uuid=B)
        body = rig.get()
        assert body["cartridges"][0]["writing"] is (
            False if gap in ("complete", "foreign", "consistent_load") else None
        ), gap
    rig.reset()
    rig.live.drive_assignments.clear()
    assert decision(rig.get(), True, None, CALM)["writing"] is None


def test_levels_and_inventory_reservations(rig):
    for gap in ("active", "session", "unmatched", "busy", "drive", "split"):
        rig.reset()
        rig.second()
        rig.assignment.loaded_tape_uuid = A
        if gap == "session":
            rig.assignment.current_session_id = b""
        elif gap == "busy":
            rig.drive.status = p.Drive.DRIVE_STATUS_BUSY
            rig.drive.loaded_tape_uuid = A
        elif gap == "drive":
            rig.drive.session_id = b""
        else:
            rig.assignment.state = ACTIVE
            if gap == "unmatched":
                rig.assignment.bay = 9
            if gap == "split":
                rig.drive.status = p.Drive.DRIVE_STATUS_LOADED
                rig.drive.loaded_tape_uuid = A
                rig.drive.loaded_tape_barcode = "B2"
        rows = rig.get()["cartridges"]
        assert [x["writing"] for x in rows] == [None, None]
        assert [x["spare"] for x in rows] == [None, None], gap
        assert rows[0]["exclusion"] == "unknown"
        assert rows[1]["exclusion"] == "unknown"
    rig.reset()
    rig.assignment.state = ACTIVE
    rig.assignment.loaded_tape_uuid = B
    rig.tape.ClearField("tape_uuid")
    assert rig.get()["cartridges"][0]["spare"] is None
    rig.reset()
    rig.drive.status = p.Drive.DRIVE_STATUS_BUSY
    body = rig.get()
    assert body["inventory"]["drives"][0]["occupancy"] == "unknown"
    assert decision(body, True, None, INV)["writing"] is None


def test_last_night_reasons(rig):
    reasons = (
        "deadline",
        "insufficient-time",
        "bay-unknown",
        "bay-busy",
        "load a blank tape",
        "tape needs its closing step",
        "file too large for one tape",
        "tape end unreadable",
        "flush failed",
        "repair failed",
        "worker not claiming",
    )
    codes = [
        "deadline",
        "insufficient_time",
        "bay_unknown",
        "bay_busy",
        "blank",
        "closing",
        "too_large",
        "torn_end",
        "flush_failed",
        "repair_failed",
        "worker",
    ]
    for i, (reason, code) in enumerate(zip(reasons, codes, strict=True)):
        rig.log.write_text(record(stop_reason=reason))
        body = rig.get()
        assert body["window"] == dict(
            status="finished" if i < 2 else "stopped",
            started_at=START,
            ended_at=END,
            stop_reason=code,
        )
        decision(body, True, None, CALM if i < 2 else HISTORY)
        assert rig.reads[-1][0] == {"status": "valid"}
        assert rig.opens == ["rb"] * (i + 1)
        assert len(rig.reads) == i + 1


def test_last_night_torn_tail(rig):
    rig.log.write_text(record() + '\n{"started_at":')
    body = rig.get()
    assert body["window"]["status"] == "torn"
    assert body["window"] == empty_history("torn")
    assert rig.opens == ["rb"]
    assert len(rig.reads) == 1
    diagnostics, line = rig.reads[0]
    assert diagnostics == {"status": "torn"}
    assert line.stop_reason == "deadline"
    for role, detail in (("viewer", None), ("admin", "error <path>")):
        response = rig.client.get("/api/ui/site", headers=auth_headers(role))
        assert response.status_code == 200
        latest = response.json()["tape_window"]["latest"]
        assert latest["stop_reason"] == "deadline"
        assert latest["stop_detail"] == detail


def test_last_night_diagnostics(rig):
    for text, expected in (
        (None, "missing"),
        (" \n\t\n", "not_reported"),
        ("denied", "unreadable"),
        ("bad", "torn"),
        ("{" + " " * 70000, "torn"),
        (record(started_at="bad"), "torn"),
        (record(ended_at="bad"), "torn"),
        (record(started_at="0001-01-01T00:00:00+12:00"), "torn"),
        ("[" * 2000, "torn"),
        ("bad\n" + record(), "valid"),
        (record(until="invalid") + "\n\n", "valid"),
        (record(started_at=START[:19]), "valid"),
    ):
        rig.reset()
        if text is None:
            rig.log.unlink()
        else:
            rig.log.write_text(text)
        if text == "denied":
            rig.failure = "denied"
        body = rig.get()
        assert rig.opens == ["rb"]
        assert len(rig.reads) == 1
        assert rig.reads[0][0] == {"status": expected}
        if expected == "valid":
            assert body["window"]["status"] == "finished"
            assert body["window"]["started_at"] == START
        else:
            assert body["window"] == empty_history(expected)
            assert body["inventory"]["stale"] is None
            assert body["attention"] == HISTORY

    rig.reset()
    rig.log.write_text(record() + " " * 70000 + "\nbad\n")
    rig.failure = "read_error"
    assert rig.get()["window"] == empty_history("unreadable")
    assert rig.reads == [({"status": "unreadable"}, None)]
    assert rig.opens == ["rb"]


def test_last_night_dates(rig, monkeypatch):
    for changes, expected in (
        (dict(stop_reason="unexpected"), "unreadable"),
        (
            dict(started_at="2026-12-10T20:00:00Z", date="2026-12-10", stop_reason="unexpected"),
            "not_reported",
        ),
        (dict(date="2026-12-12", started_at="2026-12-12T00:00:00Z"), "not_reported"),
        (dict(date="2026-12-10"), "unreadable"),
        (dict(ended_at="2026-12-11T21:59:59Z"), "unreadable"),
        (dict(ended_at="2026-12-12T10:00:01Z"), "unreadable"),
    ):
        rig.log.write_text(record() + "\n" + record(**changes))
        assert rig.get()["window"] == empty_history(expected)
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Asia/Kolkata")
    rig.log.write_text(record())
    assert rig.get()["window"] == empty_history("unreadable")
    rig.log.write_text(record(started_at="2026-12-11T20:00:00+05:30"))
    assert rig.get()["window"]["started_at"] == "2026-12-11T14:30:00+00:00"
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Invalid/Zone")
    body = rig.get()
    assert body["timezone"] is None
    assert body["window"] == empty_history("unreadable")
    decision(body, True, None, HISTORY)
    rig.log.write_text("bad")
    assert rig.get()["window"] == empty_history("torn")
    rig.log.unlink()
    assert rig.get()["window"] == empty_history("missing")
    for value in ("relative", ""):
        rig.reset()
        monkeypatch.setenv("SUTRA_WINDOW_LOG_PATH", value)
        assert rig.get()["window"] == empty_history("missing")
        assert not rig.reads
        assert not rig.opens


def test_last_night_staleness(rig):
    for offset in (-1, 0, 1):
        instant = dt.datetime.fromisoformat(END) + dt.timedelta(microseconds=offset)
        rig.lib.last_inventory_at.FromDatetime(instant)
        body = rig.get()
        assert body["inventory"]["stale"] is (offset < 0)
        decision(body, True, None, INV if offset < 0 else CALM)


def test_fr1_neon1_unmatched_active_load(rig):
    rig.seated()
    rig.tape.CopyFrom(blank(b"", "B2"))
    rig.drive.loaded_tape_uuid = rig.assignment.loaded_tape_uuid = B
    rig.drive.loaded_tape_barcode = "B2"
    rig.live.drive_assignments.add(library_serial="target", bay=9, state=ACTIVE, loaded_tape_uuid=B)
    body = rig.get()
    assert body["cartridges"][0]["spare"] is None
    assert decision(body, None, "unknown", CHECK)["writing"] is None


def test_fr1_neon2a_seal_presence(rig):
    rig.live.closeout_debt.append(blank(seal_due="full"))
    body = rig.get()
    assert body["cartridges"][0]["closing_due"] is None
    decision(body, None, "unknown", CHECK)


def test_fr1_neon2b_epoch_presence(rig):
    rig.seated()
    rig.drive.open_epoch_start = 0
    rig.drive.open_epoch_end = 1
    assert decision(rig.get(), None, "unknown", CHECK)["amount"] == "unknown"


def _other_library(rig):
    lib = rig.live.libraries.add(managed="rem")
    lib.library.library_serial = "other"
    lib.drives.append(drive(0, C))
    rig.live.drive_assignments.add(library_serial="other", bay=0, state=IDLE)
    return lib


def test_fr1_neon3_disjoint_load(rig):
    rig.seated()
    rig.drive.ClearField("loaded_tape_barcode")
    rig.slot.voltag = "A1"
    body = rig.get()
    assert body["cartridges"][0]["writing"] is None
    decision(body, None, "unknown", INV)


@pytest.mark.parametrize("source", ["fence", "debt", "active"])
def test_fr1_codex2_place_split(rig, source):
    rig.tape.ClearField("tape_uuid")
    if source == "fence":
        rig.live.active_tape_io_fences.add(tape_uuid=A, barcode="B2")
        rig.live.active_tape_io_fence_count = 1
    elif source == "debt":
        rig.live.closeout_debt.append(blank(A, "B2", written_extent_lba=10, closeout_due=True))
    else:
        d = _other_library(rig).drives[0]
        d.status = p.Drive.DRIVE_STATUS_LOADED
        d.loaded_tape_uuid = A
        d.loaded_tape_barcode = "B2"
        rig.live.drive_assignments[-1].state = ACTIVE
        rig.live.drive_assignments[-1].loaded_tape_uuid = A
    body = rig.get()
    if source == "fence":
        row = decision(body, False, "blocked", PREPARE)
    else:
        row = decision(body, None, "unknown", CHECK)
    if source != "fence":
        assert row["amount"] == "unknown"
        assert row["closing_due"] is None
    else:
        assert row["amount"] == "unrecorded"
        assert row["closing_due"] is False
    assert row["written_bytes"] is None


@pytest.mark.parametrize("evidence", ["assignment", "mount"])
def test_fr1_codex3_idle_contradiction(rig, evidence):
    if evidence == "assignment":
        rig.assignment.loaded_tape_uuid = A
    else:
        rig.drive.mount_age_seconds = 0
        rig.drive.unprotected_bytes = 1
    for listed in (True, False):
        if not listed:
            rig.slot.Clear()
        body = rig.get()
        assert body["inventory"]["drives"][0]["occupancy"] == "unknown"
        row = decision(body, None, "unknown", INV)
        assert row["writing"] is None
        assert row["location"] != "absent"


@pytest.mark.parametrize("remote", [False, True])
def test_fr1_codex4_disjoint_slots(rig, remote):
    rig.seated()
    rig.drive.ClearField("loaded_tape_barcode")
    lib = _other_library(rig) if remote else rig.lib
    lib.slots.add(element_address=2, voltag="A1")
    body = rig.get()
    assert body["cartridges"][0]["writing"] is None
    decision(body, None, "unknown", INV)


def test_fr1_codex5_split_facts(rig):
    rig.tape.written_extent_lba = 4
    rig.second()
    rig.live.closeout_debt.append(blank(A, "B2", written_extent_lba=10, closeout_due=True))
    body = rig.get()
    assert [r["amount"] for r in body["cartridges"]] == ["unknown", "unknown"]
    for row in body["cartridges"]:
        assert row["written_bytes"] is None
        assert row["closing_due"] is None
        assert row["spare"] is None
        assert row["exclusion"] == "unknown"
    assert body["attention"] == CHECK


def test_fr1_codex6_unassigned_debt(rig):
    rig.live.closeout_debt.append(blank(pool_id=None, seal_due="full"))
    decision(rig.get(), None, "unknown", CHECK)
    # Agree on the seal to isolate the missing pool.
    rig.tape.seal_due = "full"
    decision(rig.get(), None, "unknown", CHECK)


@pytest.mark.parametrize("key", [bytes(16), b"bad"])
def test_fr1_codex7_malformed_active(rig, key):
    rig.slot.ClearField("tape_uuid")
    rig.tape.ClearField("tape_uuid")
    rig.assignment.state = ACTIVE
    rig.assignment.loaded_tape_uuid = key
    assert decision(rig.get(), None, "unknown", INV)["writing"] is None
    rig.tape.tape_uuid = A
    decision(rig.get(), None, "unknown", INV)


@pytest.mark.parametrize("fault", ["slots", "drives", "barcode"])
def test_fr1_control_codex1_inventory(rig, monkeypatch, fault):
    section = "drives" if fault == "drives" else "slots"
    if fault == "drives":
        # Keep the configured bay unique while two other drives claim zero.
        monkeypatch.setenv("SUTRA_WINDOW_BAY", "1")
        rig.lib.slots.clear()
        rig.lib.slots.add(element_address=1)
        rig.lib.drives.clear()
        for uid, label in ((A, "A1"), (B, "B2")):
            rig.lib.drives.add(
                element_address=0,
                drive_uuid=uid,
                status=p.Drive.DRIVE_STATUS_LOADED,
                loaded_tape_uuid=uid,
                loaded_tape_barcode=label,
                **CLEAR,
            )
        rig.lib.drives.append(drive(1))
        rig.assignment.bay = 1
    else:
        rig.lib.slots.clear()
        rig.lib.slots.add(element_address=0, voltag="A1")
        if fault == "slots":
            rig.lib.slots.add(element_address=0, voltag="B2")
        else:
            rig.lib.slots.add(element_address=2, voltag=" A1 ")
    if fault != "barcode":
        rig.catalog.tapes.append(blank(B, "B2"))
    expected = [
        dict(address=0, occupancy="occupied", barcode="A1"),
        dict(
            address=2 if fault == "barcode" else 0,
            occupancy="occupied",
            barcode="A1" if fault == "barcode" else "B2",
        ),
    ]
    if fault == "drives":
        expected = [
            dict(address=0, occupancy="unknown", barcode=None),
            dict(address=0, occupancy="unknown", barcode=None),
            dict(address=1, occupancy="empty", barcode=None),
        ]
    body = rig.get()
    assert body["inventory"][section] == expected
    assert body["attention"] == INV
    assert len(body["cartridges"]) == len(rig.catalog.tapes)
    for row in body["cartridges"]:
        assert row["spare"] is None
        assert row["location"] == "unknown"
        assert row["address"] is None
    rig.failure = "list"
    body = rig.get()
    assert body["inventory"][section] == expected
    assert body["attention"] == LIST
    assert body["cartridges"] is None


def test_fr1_control_locations(rig):
    for missing in (None, "slot", "tape"):
        rig.reset()
        if missing:
            getattr(rig, missing).ClearField("tape_uuid")
        body = rig.get()
        assert body["inventory"]["slots"][1] == dict(address=1, occupancy="unknown", barcode=None)
        row = decision(body, True, None, CALM)
        assert (row["location"], row["address"], row["writing"]) == ("slot", 0, False)


@pytest.mark.parametrize("bridge", ["slot", "fence"])
def test_fr1_transitive_split_and_unrelated_spare(rig, bridge):
    rig.tape.ClearField("tape_uuid")
    rig.second()
    rig.lib.slots.add(element_address=3, tape_uuid=C, voltag="C3")
    rig.catalog.tapes.append(blank(C, "C3"))
    # A1 -- A (place) -- X (remote slot or fence) -- B (debt) -- B2 (catalogue).
    if bridge == "slot":
        _other_library(rig).slots.add(element_address=3, tape_uuid=A, voltag="X")
    else:
        rig.catalog.active_tape_io_fences.add(tape_uuid=A, barcode="X")
        rig.catalog.active_tape_io_fence_count = 1
    rig.live.closeout_debt.append(blank(B, "X", written_extent_lba=7, closeout_due=True))
    body = rig.get()
    first, second, unrelated = body["cartridges"]
    for row in (first, second):
        assert (row["amount"], row["closing_due"]) == ("unknown", None)
        assert (row["spare"], row["exclusion"]) == (None, "unknown")
    assert (unrelated["spare"], unrelated["exclusion"]) == (None, "unknown")
    assert body["attention"] == CHECK


def test_fr1_indirect_debt_cannot_supply_closing(rig):
    rig.tape.ClearField("tape_uuid")
    rig.live.closeout_debt.append(blank(A, None, closeout_due=True))
    row = decision(rig.get(), None, "unknown", CHECK)
    assert row["closing_due"] is None
    assert row["location"] == "slot"


def test_fr1_optional_presence_with_agreed_due(rig):
    rig.tape.CopyFrom(
        blank(
            seal_due="full",
            scheme_id="rs",
            data_blocks_per_stripe=2,
            parity_blocks_per_stripe=1,
            stripes_per_neighborhood=1,
        )
    )
    debt = rig.live.closeout_debt.add()
    for field in (
        "pool_id",
        "kind",
        "block_size_bytes",
        "scheme_id",
        "data_blocks_per_stripe",
        "parity_blocks_per_stripe",
        "stripes_per_neighborhood",
        "unprotected_bytes",
        "closeout_due",
        "closeout_overdue",
    ):
        debt.CopyFrom(rig.tape)
        debt.ClearField(field)
        decision(rig.get(), None, "unknown", CHECK)
    debt.CopyFrom(rig.tape)
    debt.unprotected_since.SetInParent()
    decision(rig.get(), None, "unknown", CHECK)


@pytest.mark.parametrize("source", ["catalog", "live"])
def test_fr1_split_fence_keeps_facts(rig, source):
    second = rig.second()
    reply = getattr(rig, source)
    reply.active_tape_io_fences.add(tape_uuid=A, barcode="B2")
    reply.active_tape_io_fence_count = 1
    body = rig.get()
    assert [row["amount"] for row in body["cartridges"]] == ["unrecorded", "unrecorded"]
    for row in body["cartridges"]:
        assert row["written_bytes"] is None
        assert row["closing_due"] is False
        assert row["spare"] is False
        assert row["exclusion"] == "blocked"
    assert body["attention"] == PREPARE
    # More specific bars still precede blocked in Combine.
    rig.tape.written_extent_lba = 4
    second.seal_due = "full"
    first, last = rig.get()["cartridges"]
    assert (first["amount"], first["written_bytes"], first["exclusion"]) == (
        "known",
        "4096",
        "written",
    )
    assert (last["closing_due"], last["exclusion"]) == (True, "closing")


def test_fr1_split_amount_only(rig):
    rig.second()
    for field in ("last_committed_tape_file", "written_extent_lba", "open_epoch_start"):
        rig.live.closeout_debt.clear()
        rig.live.closeout_debt.add(tape_uuid=A, voltag="B2", **{field: 0})
        body = rig.get()
        for row in body["cartridges"]:
            assert row["closing_due"] is None
            assert row["amount"] == "unknown"
            assert row["written_bytes"] is None
            assert (row["spare"], row["exclusion"]) == (None, "unknown")
        assert body["attention"] == CHECK


def test_fr1_split_closing_only(rig):
    rig.second()
    for fields in (dict(seal_due=""), dict(closeout_due=True), dict(closeout_overdue=True)):
        rig.live.closeout_debt.clear()
        rig.live.closeout_debt.append(blank(A, "B2", **fields))
        body = rig.get()
        for row in body["cartridges"]:
            assert row["amount"] == "unknown"
            assert row["closing_due"] is None
            assert (row["spare"], row["exclusion"]) == (None, "unknown")
        assert body["attention"] == CHECK


def test_fr1_split_fence_with_consistent_witnesses(rig):
    rig.seated()
    rig.second(seal_due="full")
    rig.live.closeout_debt.append(rig.catalog.tapes[1])
    rig.live.active_tape_io_fences.add(tape_uuid=A, barcode="B2")
    rig.live.active_tape_io_fence_count = 1
    body = rig.get()
    first, second = body["cartridges"]
    assert (first["closing_due"], second["closing_due"]) == (False, True)
    assert (first["exclusion"], second["exclusion"]) == ("blocked", "closing")
    assert [row["amount"] for row in (first, second)] == ["unrecorded", "unrecorded"]


def _withheld(row):
    assert row["amount"] == "unknown"
    assert row["written_bytes"] is None
    assert row["closing_due"] is None
    assert row["spare"] is None
    assert row["exclusion"] == "unknown"


@pytest.mark.parametrize("listed", [True, False])
@pytest.mark.parametrize("assignment", ["unspecified", "active_session", "active_other"])
def test_fr2_codex1_neon1_assigned_load(rig, assignment, listed):
    rig.assignment.state = 0 if assignment == "unspecified" else ACTIVE
    rig.assignment.loaded_tape_uuid = A
    if assignment == "active_session":
        rig.assignment.current_session_id = b"session"
    if assignment == "active_other":
        rig.tape.CopyFrom(blank(B, "B2"))
        rig.slot.Clear()
        if listed:
            rig.lib.slots.add(element_address=2, tape_uuid=B, voltag="B2")
    elif not listed:
        rig.slot.Clear()
    body = rig.get()
    assert body["inventory"]["drives"][0]["occupancy"] == "unknown"
    row = decision(body, None, "unknown", INV)
    assert row["location"] == ("slot" if listed else "unknown")
    assert row["writing"] is None
    if assignment != "active_other":
        _withheld(row)


@pytest.mark.parametrize(
    "field", ["session_id", "closeout_authority_error", "closeout_retry_reason"]
)
def test_fr2_neon1_idle_drive_evidence(rig, field):
    setattr(rig.drive, field, b"" if field == "session_id" else "")
    body = rig.get()
    assert body["inventory"]["drives"][0]["occupancy"] == "unknown"
    assert body["attention"] == INV
    assert body["cartridges"][0]["writing"] is None


def test_fr2_codex2_assigned_mount(rig):
    rig.assignment.loaded_tape_uuid = A
    rig.drive.mount_age_seconds = 0
    rig.drive.unprotected_bytes = 1
    rig.drive.closeout_due = True
    body = rig.get()
    _withheld(body["cartridges"][0])
    assert body["attention"] == INV


def test_fr2_codex3_uncatalogued_duplicate(rig):
    rig.drive.status = p.Drive.DRIVE_STATUS_LOADED
    rig.drive.loaded_tape_uuid = rig.assignment.loaded_tape_uuid = B
    rig.drive.loaded_tape_barcode = "B2"
    _other_library(rig).slots.add(element_address=2, tape_uuid=B, voltag="B2")
    body = rig.get()
    assert decision(body, None, "unknown", CHECK)["writing"] is None


@pytest.mark.parametrize("source", ["remote", "slot", "debt", "duplicate"])
def test_fr2_codex4_neon2_fence_on_contradiction(rig, source):
    fence = rig.live.active_tape_io_fences.add()
    rig.live.active_tape_io_fence_count = 1
    if source in ("remote", "duplicate"):
        rig.tape.ClearField("tape_uuid")
        fence.tape_uuid = A
        if source == "remote":
            rig.slot.tape_uuid = B
            _other_library(rig).slots.add(element_address=2, tape_uuid=A, voltag="A1")
        else:
            rig.lib.slots.add(element_address=2, tape_uuid=A, voltag="B2")
    else:
        rig.second()
        fence.tape_uuid = B
        fence.barcode = "B2"
        if source == "slot":
            rig.slot.voltag = "B2"
            del rig.lib.slots[-1]
        else:
            rig.live.closeout_debt.append(blank(A, "B2"))
    body = rig.get()
    for row in body["cartridges"]:
        assert row["spare"] is None
        _withheld(row)
    assert body["attention"]["level"] == "check"


def test_fr2_codex5_catalogue_split(rig):
    rig.tape.written_extent_lba = 4
    rig.catalog.tapes.append(blank(A, "B2", written_extent_lba=10, closeout_due=True))
    body = rig.get()
    for row in body["cartridges"]:
        _withheld(row)
    assert body["attention"] == INV


@pytest.mark.parametrize("case", ["codex6", "neon3a", "neon3b_seal", "neon3b_blank", "neon3c"])
def test_fr2_split_debt(rig, case):
    if case in ("codex6", "neon3a"):
        rig.tape.written_extent_lba = 4
        debt = rig.live.closeout_debt.add(tape_uuid=A, voltag="B2", block_size_bytes=2048)
        if case == "codex6":
            debt.seal_due = "full"
        else:
            rig.second()
    elif case == "neon3c":
        rig.second()
        rig.slot.voltag = "B2"
        rig.live.closeout_debt.append(blank(B, None, written_extent_lba=10, closeout_due=True))
    else:
        second = rig.second()
        if case == "neon3b_seal":
            rig.tape.seal_due = second.seal_due = "full"
        rig.live.closeout_debt.add(tape_uuid=A, voltag="B2")
    body = rig.get()
    for row in body["cartridges"]:
        _withheld(row)
    assert body["attention"]["level"] == "check"


def test_fr2_codex7_fence_to_other_pool(rig):
    rig.tape.written_extent_lba = 4
    rig.tape.seal_due = "full"
    rig.live.closeout_debt.append(
        blank(B, "B2", pool_id="other", written_extent_lba=10, seal_due="full")
    )
    rig.live.active_tape_io_fences.add(tape_uuid=A, barcode="B2")
    rig.live.active_tape_io_fence_count = 1
    body = rig.get()
    row = body["cartridges"][0]
    assert row["written_bytes"] == "4096"
    assert row["amount"] == "known"
    assert row["closing_due"] is True
    decision(body, False, "closing", CLOSING)


@pytest.mark.parametrize(("label", "uuid"), [(None, None), (None, bytes(16)), ("A1", bytes(16))])
def test_fr2_neon4_active_barcode(rig, label, uuid):
    if label is None:
        rig.tape.ClearField("voltag")
        rig.slot.ClearField("voltag")
    other = _other_library(rig).drives[0]
    other.status = p.Drive.DRIVE_STATUS_BUSY
    other.loaded_tape_barcode = "B2"
    if uuid is not None:
        other.loaded_tape_uuid = uuid
    body = rig.get()
    assert decision(body, None, "unknown", INV if label is None else CHECK)["writing"] is None


def test_fr2_console_c1_recorded_split(rig):
    rig.tape.last_committed_tape_file = 0
    rig.live.closeout_debt.add(tape_uuid=A, voltag="B2", written_extent_lba=10)
    rig.live.active_tape_io_fences.add(tape_uuid=A)
    rig.live.active_tape_io_fence_count = 1
    body = rig.get()
    row = decision(body, None, "unknown", CHECK)
    assert row["file_recorded"] is True
    _withheld(row)


def test_fr2_fresh_barcode_in_session(rig):
    rig.drive.status = p.Drive.DRIVE_STATUS_LOADED
    rig.drive.loaded_tape_barcode = "B2"
    rig.drive.session_id = rig.assignment.current_session_id = C
    rig.assignment.state = ACTIVE
    body = rig.get()
    assert body["inventory"]["drives"] == [dict(address=0, occupancy="occupied", barcode="B2")]
    assert body["attention"] == CHECK
    assert [
        (row["barcode"], row["location"], row["spare"], row["exclusion"])
        for row in body["cartridges"]
    ] == [("A1", "slot", None, "unknown")]


def _check_withheld_answer(body):
    """Check the visible evidence used by console b47aecf's indexInventory/checkEvidence."""
    rows = body["cartridges"]
    labels = [r["barcode"] for r in rows if r["barcode"] is not None]
    assert len(labels) == len(set(labels))
    assert rows
    for row in rows:
        assert (row["spare"], row["exclusion"], row["closing_due"]) == (None, "unknown", None)

    inventory = body["inventory"]
    fault = not inventory or any(row["location"] == "unknown" for row in rows)
    if inventory:
        fault |= not inventory["at"] or inventory["stale"] is True
        seen = set()
        for kind in ("drives", "slots"):
            places = inventory[kind]
            addresses = {place["address"] for place in places}
            fault |= not places or None in addresses or len(addresses) != len(places)
            for place in places:
                if place["occupancy"] == "occupied":
                    label = place["barcode"]
                    fault |= label is None or label in seen
                    seen.add(label)
                else:
                    assert place["barcode"] is None
                    fault |= kind == "drives" and place["occupancy"] == "unknown"
    assert body["attention"] == (INV if fault else CHECK)


@pytest.mark.parametrize("duplicate", ["both", "uuid", "bay"])
def test_fr3_duplicate_drive(rig, duplicate):
    rig.slot.Clear()
    rig.lib.drives.append(drive(1, C))
    rig.live.drive_assignments.add(library_serial="target", bay=1, drive_uuid=C, state=IDLE)
    bay = 2 if duplicate == "uuid" else 1
    loaded = rig.lib.drives.add()
    loaded.CopyFrom(drive(bay, B if duplicate == "bay" else C))
    loaded.status = p.Drive.DRIVE_STATUS_LOADED
    loaded.loaded_tape_uuid = A
    loaded.loaded_tape_barcode = "A1"
    loaded.MergeFrom(p.Drive(**CLEAR))
    body = rig.get()
    assert body["inventory"]["drives"] == [
        dict(address=0, occupancy="empty", barcode=None),
        dict(address=1, occupancy="unknown", barcode=None),
        dict(address=bay, occupancy="unknown", barcode=None),
    ]
    _check_withheld_answer(body)


@pytest.mark.parametrize("conflict", ["other_bay", "other_load", "idle_without_load"])
def test_fr3_assignment_conflict(rig, conflict):
    rig.seated()
    if conflict == "other_bay":
        rig.live.drive_assignments.add(
            library_serial="target", bay=1, drive_uuid=D, state=ACTIVE, current_session_id=C
        )
    elif conflict == "other_load":
        rig.assignment.loaded_tape_uuid = B
    else:
        rig.assignment.ClearField("loaded_tape_uuid")
    body = rig.get()
    assert body["inventory"]["drives"] == [dict(address=0, occupancy="unknown", barcode=None)]
    _check_withheld_answer(body)


def test_fr3_duplicate_catalogue_barcode(rig):
    rig.second()
    rig.catalog.tapes.append(blank(C, "A1"))
    body = rig.get()
    rows = body["cartridges"]
    assert [row["barcode"] for row in rows] == [None, "B2", None]
    assert [row["location"] for row in rows] == ["unknown", "slot", "unknown"]
    assert [row["amount"] for row in rows] == ["unknown", "unrecorded", "unknown"]
    _check_withheld_answer(body)


@pytest.mark.parametrize("status", ["LOADED", "BUSY"])
def test_fr3_hidden_inventory_fault(rig, status):
    if status == "LOADED":
        rig.tape.written_extent_lba = 4
        rig.live.closeout_debt.append(blank(A, "C3"))
    rig.drive.status = getattr(p.Drive, f"DRIVE_STATUS_{status}")
    rig.drive.loaded_tape_uuid = bytes(16)
    rig.drive.loaded_tape_barcode = "B2"
    body = rig.get()
    assert body["attention"] == CHECK
    assert body["inventory"]["drives"] == [dict(address=0, occupancy="occupied", barcode="B2")]
    assert body["cartridges"][0]["location"] == "slot"
    _check_withheld_answer(body)


@pytest.mark.parametrize("source", ["configured", "second", "slot_debt"])
def test_fr3_clean_other_pool(rig, source):
    if source == "slot_debt":
        rig.lib.slots.add(element_address=2, tape_uuid=B, voltag="B2")
        rig.live.closeout_debt.append(blank(B, "B2", pool_id="other"))
    else:
        if source == "second":
            rig.lib.drives.append(drive(1, C))
            rig.live.drive_assignments.add(library_serial="target", bay=1, drive_uuid=C, state=IDLE)
        loaded = rig.lib.drives[-1]
        loaded.status = p.Drive.DRIVE_STATUS_LOADED
        loaded.loaded_tape_uuid = rig.live.drive_assignments[-1].loaded_tape_uuid = B
        loaded.loaded_tape_barcode = "B2"
    row = decision(rig.get(), True, None, CALM)
    assert (row["barcode"], row["location"], row["writing"]) == ("A1", "slot", False)
    assert row["closing_due"] is False


def test_fr3_clean_other_pool_split_fence(rig):
    rig.tape.ClearField("tape_uuid")
    rig.live.closeout_debt.append(blank(B, "B2", pool_id="other"))
    rig.live.active_tape_io_fences.add(tape_uuid=A, barcode="B2")
    rig.live.active_tape_io_fence_count = 1
    row = decision(rig.get(), False, "blocked", PREPARE)
    assert (row["amount"], row["closing_due"]) == ("unrecorded", False)


def test_fr3_remote_contradiction_keeps_unrelated_amount(rig):
    rig.second(written_extent_lba=4, closeout_due=True)
    lib = _other_library(rig)
    lib.slots.add(element_address=1, tape_uuid=C, voltag="C3")
    lib.slots.add(element_address=2, tape_uuid=C, voltag="C3")
    body = rig.get()
    _check_withheld_answer(body)
    first, second = body["cartridges"]
    assert first["amount"] == "unrecorded"
    assert (second["amount"], second["written_bytes"]) == ("known", "4096")


def test_fr3_hint_implicates_both_bays(rig):
    rig.seated()
    rig.lib.drives.append(drive(1, C))
    rig.live.drive_assignments.add(library_serial="target", bay=1, drive_uuid=D, state=IDLE)
    body = rig.get()
    assert body["inventory"]["drives"] == [
        dict(address=bay, occupancy="unknown", barcode=None) for bay in (0, 1)
    ]
    _check_withheld_answer(body)


@pytest.mark.parametrize("fault", ["missing_uuid", "debt_disagreement"])
def test_fr3_other_pool_not_cleared_by_missing_match(rig, fault):
    if fault == "missing_uuid":
        rig.drive.status = p.Drive.DRIVE_STATUS_LOADED
        rig.drive.loaded_tape_barcode = "B2"
    else:
        rig.lib.slots.add(element_address=2, tape_uuid=B, voltag="B2")
        for extent in (1, 2):
            rig.live.closeout_debt.append(
                blank(B, "B2", pool_id="other", written_extent_lba=extent)
            )
    body = rig.get()
    _check_withheld_answer(body)
    assert body["attention"] == CHECK


@pytest.mark.parametrize(
    ("changes", "amount", "key", "label"),
    [
        (dict(written_extent_lba=4), "unknown", B, "B2"),
        (dict(state=p.Tape.TAPE_STATE_RETIRED), "unrecorded", C, "C3"),
    ],
    ids=["written", "retired"],
)
def test_fr4_matched_debt_conflict(rig, changes, amount, key, label):
    rig.catalog.tapes.append(blank(key, label))
    rig.lib.slots.add(element_address=2, tape_uuid=key, voltag=label)
    rig.live.closeout_debt.append(blank(A, "A1", **changes))

    body = rig.get()
    rows = body["cartridges"]
    assert [(r["barcode"], r["amount"]) for r in rows] == [("A1", amount), (label, "unrecorded")]
    assert body["attention"] == CHECK
    _check_withheld_answer(body)


def test_fr4_agreeing_debt_keeps_unrelated_spare(rig):
    rig.second()
    rig.live.closeout_debt.append(rig.tape)

    body = rig.get()
    assert decision(body, None, "unknown", CHECK)["closing_due"] is False
    other = body["cartridges"][1]
    assert other["barcode"] == "B2"
    assert other["spare"] is True
    assert other["exclusion"] is None
    assert other["closing_due"] is False
