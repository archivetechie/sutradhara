"""ROW144 production admission contracts, kept red at the pre-admission base.

These tests drive real receive, CLI, HTTP, planner, upload and adoption entries.
Names and expected diagnostic lines are independent of the admission code.
Filesystem snapshots exclude only access time, which inspection may change.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import stat
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest
from click.testing import CliRunner
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara._proto import intake_pb2
from sutradhara.api.store import IdempotencyRecord
from sutradhara.cli.main import cli
from sutradhara.grpc import servicer
from sutradhara_receive import cli as receive_cli
from sutradhara_receive import core, member_name
from tests.api.conftest import api_engine as api_engine
from tests.api.conftest import make_api_app, post_headers
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import client as client
from tests.api.test_incoming_routes import folder, post, queue_result, short_refusal
from tests.api.test_incoming_routes import site as site
from tests.api.test_receive import _prepare_roots
from tests.test_grpc_servicer import _Abort, _authorize_receive_intent, _c1_state, _c1_upload
from tests.test_grpc_servicer import c1_receive as c1_receive
from tests.test_intake_adopt import _cli_args
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

BAD_NAMES = (b"back\\slash.bin", b"bad_\xff.bin", b"control_\x01.bin")
BAD_LINES = (
    r'cannot receive "back\\slash.bin": the name "back\\slash.bin" contains "\", which Windows does not allow in a name',
    r'cannot receive "bad_\xff.bin": the name "bad_\xff.bin" is not valid UTF-8',
    r'cannot receive "control_\x01.bin": the name "control_\x01.bin" contains a control character, which Windows does not allow in a name',
)
MESSAGE = "\n".join(BAD_LINES)
ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "packages/sutradhara-receive/target/debug/sutra-receive"
NAME_TABLE = ROOT / "packages/sutradhara-receive/rust/tests/data/receivable_names.json"


class _Observer(core.AtomicWriteObserver):
    """Adapt a test callback to the existing native/Python observer protocol."""

    def __init__(self, callback):
        self.callback = callback

    def before_rename(self, temporary, final):
        self.callback(temporary, final)


def _name_batch(paths):
    batch = []
    for path in paths:
        parts = tuple(path.split(b"/"))
        batch.append((parts, tuple(core.escape_member_name(part) for part in parts), True))
    return batch


@pytest.mark.parametrize("case", json.loads(NAME_TABLE.read_text()), ids=lambda case: case["id"])
@pytest.mark.parametrize("implementation", ["bridge", "fallback"])
def test_row144_name_table_native_and_twin(monkeypatch, case, implementation):
    assert core._native is not None
    batch = _name_batch([bytes.fromhex(raw) for raw in case["entries"]])
    if implementation == "fallback":
        monkeypatch.setattr(core, "_native", None)
        monkeypatch.setattr(member_name, "_native", None)
    if case["verdict"] == "accept":
        core._check_receivable_names(batch)
    else:
        with pytest.raises(core.ReceiveError) as caught:
            core._check_receivable_names(batch)
        assert str(caught.value).split("\n") == case["lines"]


def _parity_corpus():
    cases = [[b"a" + bytes([byte]) + b"b.bin"] for byte in [*range(32), 127, 255]]
    cases += [[b"a" + bytes([byte]) + b"b.bin"] for byte in b'<>:"\\|?*']
    cases += [
        [prefix + digit + b".mov"]
        for prefix in [b"COM", b"LPT"]
        for digit in [bytes([d]) for d in range(49, 58)]
        + ["¹".encode(), "²".encode(), "³".encode()]
    ]
    cases += [
        [name]
        for name in [
            b"CON",
            b"prn.txt",
            b"Aux.tar.gz",
            b"nul",
            b"trail.",
            b"trail ",
            b"literal\\x41",
            b"a" * 255,
            b"a" * 256,
            "😀".encode() * 127 + b"a",
            "😀".encode() * 128,
            b"bad_\xc0\xaf",
            b"bad_\xff_\x01",
            b"parent\\x41/leaf.bin",
            b"Edit.fcpbundle.tar",
        ]
    ]
    cases += [
        [name.encode() for name in group]
        for group in [
            ["Café", "Cafe\u0301"],
            ["a\u0085b", "a\u2028b"],
            ["日本語.mov"],
            ["Reel/a.mov", "reel/b.mov", "reel/c.mov"],
            ["Reel/a?.mov", "reel/b.mov"],
            ["a", "A/b.mov"],
            ["\u03b1\u03c2.mov", "\u03b1\u03c3.mov"],
            ["ß.mov", "SS.mov"],
            ["ß/a.mov", "ẞ/b.mov"],
            ["ᾳ/a.mov", "ᾼ/b.mov"],
        ]
    ]
    cases.append(list(BAD_NAMES))
    return cases


@pytest.mark.parametrize("paths", _parity_corpus())
def test_row144_native_fallback_name_parity(monkeypatch, paths):
    assert core._native is not None
    batch = _name_batch(paths)
    messages = []
    for absent in [False, True]:
        with monkeypatch.context() as patch:
            if absent:
                patch.setattr(core, "_native", None)
                patch.setattr(member_name, "_native", None)
            try:
                core._check_receivable_names(batch)
            except core.ReceiveError as exc:
                messages.append(str(exc))
            else:
                messages.append(None)
    assert messages[0] == messages[1]


@pytest.mark.parametrize("implementation", ["bridge", "fallback"])
def test_row144_diagnostics_stay_on_one_line(monkeypatch, implementation):
    assert core._native is not None
    if implementation == "fallback":
        monkeypatch.setattr(core, "_native", None)
        monkeypatch.setattr(member_name, "_native", None)
    with pytest.raises(core.ReceiveError) as caught:
        core._check_receivable_names(_name_batch(["bad\u0085\u2028?.bin".encode()]))
    assert str(caught.value) == (
        r'cannot receive "bad\u0085\u2028?.bin": the name "bad\u0085\u2028?.bin" '
        'contains "?", which Windows does not allow in a name'
    )
    assert len(str(caught.value).splitlines()) == 1


def _snapshot(root):
    """Record each entry's identity and bytes, without following symlinks."""
    if not root.exists():
        return None
    result = {}
    for path in [root, *sorted(root.rglob("*"))]:
        info = path.lstat()
        content = None
        if stat.S_ISREG(info.st_mode):
            content = path.read_bytes()
        elif stat.S_ISLNK(info.st_mode):
            content = os.fsencode(os.readlink(path))
        result[os.fsencode(path.relative_to(root))] = (
            info.st_mode,
            info.st_ino,
            info.st_size,
            info.st_mtime_ns,
            content,
        )
    return result


def _bad_source(source):
    source.mkdir(exist_ok=True, parents=True)
    (source / "00-ordinary.bin").write_bytes(b"first ordinary entry")
    for raw in BAD_NAMES:
        (source / os.fsdecode(raw)).write_bytes(b"refused payload")
    return source


def _select_route(monkeypatch, route):
    assert core._native is not None, "the provisioned native branch must run"
    if route == "twin":
        monkeypatch.setattr(core, "_native", None)
        monkeypatch.setattr(member_name, "_native", None)
    elif route == "python-copy":
        original = core._stat_snapshot

        def observed_snapshot(path):
            return original(path)

        monkeypatch.setattr(core, "_stat_snapshot", observed_snapshot)


def test_row144_f5_twin_route_disables_native_codec(monkeypatch):
    """The production twin route must exercise the Python codec as well as admission."""
    _select_route(monkeypatch, "twin")
    assert core._native is None
    assert member_name._native is None


@pytest.mark.parametrize("implementation", ["bridge", "fallback"])
@pytest.mark.parametrize(
    ("raw", "display", "reason"),
    [
        (b"CON.tar", r"\x43ON.tar", 'uses the reserved Windows device name "CON"'),
        (b"Shots.", r"Shots\x2e", "ends with a dot, which Windows does not allow"),
        (b"Shots ", r"Shots\x20", "ends with a space, which Windows does not allow"),
        (
            b"a" * 256,
            "short-display",
            "is 256 UTF-16 code units long, and Windows allows at most 255",
        ),
    ],
)
def test_row144_f1_predicates_use_decoded_bytes(monkeypatch, implementation, raw, display, reason):
    """Display text may differ from the bytes and cannot determine admission."""
    if implementation == "fallback":
        monkeypatch.setattr(core, "_native", None)
        monkeypatch.setattr(member_name, "_native", None)
    with pytest.raises(core.ReceiveError) as caught:
        core._check_receivable_names([((raw,), (display,), True)])
    assert str(caught.value) == f'cannot receive "{display}": the name "{display}" {reason}'


@pytest.mark.parametrize("route", ["native", "twin"])
@pytest.mark.parametrize("refused", [False, True])
def test_row144_f4_minter_runs_after_admission_with_existing_landing(
    tmp_path, monkeypatch, route, refused
):
    """A minter may enumerate the admitted landing, and is never called on refusal."""
    _select_route(monkeypatch, route)
    source, landing = tmp_path / "source", tmp_path / "landing"
    if refused:
        _bad_source(source)
    else:
        source.mkdir()
        (source / "clip.mov").write_bytes(b"payload")
    before = _snapshot(source), _snapshot(landing)
    calls = []

    def mint(operator, started_at, landing_root):
        calls.append(landing_root)
        assert list(landing_root.iterdir()) == []
        return "row144-f4"

    kwargs = dict(landing=landing, source_kind="card", operator="op", intake_id_minter=mint)
    if refused:
        with pytest.raises(core.ReceiveError) as caught:
            core.receive_source(source, **kwargs)
        assert str(caught.value) == MESSAGE
        assert calls == []
        assert (_snapshot(source), _snapshot(landing)) == before
    else:
        result = core.receive_source(source, **kwargs)
        assert calls == [landing.resolve()]
        assert result.intake_id == "row144-f4"
        assert (result.intake_dir / "data/clip.mov").read_bytes() == b"payload"
        assert core.validate_bag(result.intake_dir).valid


@pytest.mark.parametrize("implementation", ["bridge", "fallback"])
def test_row144_f1_decoded_collision_and_acceptable_escape(monkeypatch, implementation):
    """Spelling affects neither collision identity nor acceptance of an ordinary name."""
    if implementation == "fallback":
        monkeypatch.setattr(core, "_native", None)
        monkeypatch.setattr(member_name, "_native", None)
    core._check_receivable_names([((b"Good.tar",), (r"\x47ood.tar",), True)])
    batch = [
        ((b"Reel", b"a.mov"), (r"\x52eel", "a.mov"), True),
        ((b"reel", b"b.mov"), ("reel", "b.mov"), True),
    ]
    with pytest.raises(core.ReceiveError) as caught:
        core._check_receivable_names(batch)
    assert str(caught.value) == (
        r'cannot receive "reel/b.mov": the name "reel" and "\x52eel" in "\x52eel/a.mov" '
        "are one name to Windows, which ignores letter case"
    )


@pytest.mark.parametrize("route", ["native", "twin", "python-copy"])
def test_row144_g1_planned_file_directory_conflict_precedes_writes(tmp_path, monkeypatch, route):
    """NFC output identity catches conflicts between distinct original spellings."""
    _select_route(monkeypatch, route)
    source, landing = tmp_path / "source", tmp_path / "landing"
    source.mkdir()
    (source / "Café").write_bytes(b"file")
    (source / "Cafe\u0301").mkdir()
    (source / "Cafe\u0301/clip.mov").write_bytes(b"child")
    before = _snapshot(source), _snapshot(landing)
    with pytest.raises(core.ReceiveError) as caught:
        core.receive_source(source, landing=landing, source_kind="card", operator="op")
    assert (_snapshot(source), _snapshot(landing)) == before
    assert "are one name to Windows, which ignores letter case" in str(caught.value)
    assert not landing.exists()


@pytest.mark.parametrize("case", ["long-s-package", "sharp-s-files"])
def test_row144_g2_native_preflight_uses_rust_scan(tmp_path, monkeypatch, case):
    """A custom minter cannot switch native package detection or collision folding."""
    _select_route(monkeypatch, "native")
    source, landing = tmp_path / "source", tmp_path / "landing"
    source.mkdir()
    if case == "long-s-package":
        (source / "Project.photo\u017flibrary").mkdir()
        (source / "Project.photo\u017flibrary/CON.txt").write_bytes(b"refused")
    else:
        (source / "ß.mov").write_bytes(b"sharp s")
        (source / "SS.mov").write_bytes(b"two letters")
    before = _snapshot(source), _snapshot(landing)
    calls = []

    def mint(operator, started_at, root):
        calls.append(root)
        assert list(root.iterdir()) == []
        return "row144-g2"

    kwargs = dict(landing=landing, source_kind="card", operator="op", intake_id_minter=mint)
    if case == "long-s-package":
        with pytest.raises(core.ReceiveError) as caught:
            core.receive_source(source, **kwargs)
        assert calls == []
        assert (_snapshot(source), _snapshot(landing)) == before
        assert str(caught.value) == (
            'cannot receive "Project.photo\u017flibrary/CON.txt": the name "CON.txt" '
            'uses the reserved Windows device name "CON"'
        )
    else:
        result = core.receive_source(source, **kwargs)
        assert calls == [landing.resolve()]
        assert (result.intake_dir / "data/ß.mov").read_bytes() == b"sharp s"
        assert (result.intake_dir / "data/SS.mov").read_bytes() == b"two letters"
        assert core.validate_bag(result.intake_dir).valid


@pytest.mark.parametrize("role", ["source", "landing"])
def test_row144_g3_native_minter_preserves_unrepresentable_paths(tmp_path, monkeypatch, role):
    """The native callback wrapper also refuses marker paths before its mkdir."""
    _select_route(monkeypatch, "native")
    raw_parent = tmp_path / os.fsdecode(b"raw_\xff")
    source = (raw_parent if role == "source" else tmp_path) / "source"
    landing = (raw_parent if role == "landing" else tmp_path) / "landing"
    source.mkdir(parents=True)
    (source / "clip.mov").write_bytes(b"payload")
    before = _snapshot(source), _snapshot(landing)
    calls = []

    def mint(operator, started_at, root):
        calls.append(root)
        return "row144-g3"

    with pytest.raises(core.ReceiveError) as caught:
        core.receive_source(
            source, landing=landing, source_kind="card", operator="op", intake_id_minter=mint
        )
    assert (
        str(caught.value) == f"cannot receive: {role} path is not valid UTF-8 for receiving marker"
    )
    assert calls == []
    assert (_snapshot(source), _snapshot(landing)) == before


def test_row144_h2_native_refuses_non_utf8_filesystem_encoding(tmp_path, monkeypatch):
    """Native receive refuses the process encoding before resolving or minting."""
    _select_route(monkeypatch, "native")
    source, landing = tmp_path / "source", tmp_path / "landing"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"payload")
    before = _snapshot(source), _snapshot(landing)
    calls = []

    def mint(operator, started_at, root):
        calls.append(root)
        return "row144-h2"

    monkeypatch.setattr("sys.getfilesystemencoding", lambda: "latin-1")
    with pytest.raises(core.ReceiveError) as caught:
        core.receive_source(
            source, landing=landing, source_kind="card", operator="op", intake_id_minter=mint
        )
    assert str(caught.value) == "cannot receive: receive needs a UTF-8 filesystem encoding"
    assert calls == []
    assert (_snapshot(source), _snapshot(landing)) == before
    assert not landing.exists()


@pytest.mark.parametrize("implementation", ["native", "fallback"])
def test_row144_h3_direct_batch_uses_decoded_identity(monkeypatch, implementation):
    """Diagnostic spelling must not merge distinct decoded directory witnesses."""
    assert core._native is not None
    if implementation == "fallback":
        monkeypatch.setattr(core, "_native", None)
        monkeypatch.setattr(member_name, "_native", None)
    batch = [
        ((b"K", b"a"), ("K", "a"), True),
        ((b"k", b"b"), ("K", "b"), True),
    ]
    with pytest.raises(core.ReceiveError) as caught:
        core._check_receivable_names(batch)
    assert str(caught.value) == (
        'cannot receive "K/b": the name "K" and "K" in "K/a" '
        "are one name to Windows, which ignores letter case"
    )


def _partial(source, landing):
    """Interrupt a real receive at its first payload atomic publication."""
    source.mkdir()
    (source / "00-ordinary.bin").write_bytes(b"first ordinary entry")

    def interrupt(temporary, final):
        if final.name == "00-ordinary.bin":
            raise RuntimeError("row144 deliberate interruption")

    with pytest.raises((core.ReceiveError, RuntimeError), match="row144 deliberate interruption"):
        core.receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="op",
            atomic_observer=_Observer(interrupt),
        )
    partials = [path for path in landing.iterdir() if (path / ".receiving.json").exists()]
    assert len(partials) == 1
    partial = partials[0]
    assert not (partial / "intake.json").exists()
    (partial / "data" / "stale.bin").write_bytes(b"must not be pruned")
    _bad_source(source)
    return partial.name


@pytest.mark.parametrize("route", ["native", "twin", "python-copy"])
@pytest.mark.parametrize("verify", ["staged", "blocking"])
@pytest.mark.parametrize("state", ["absent", "existing", "resume"])
@pytest.mark.parametrize("callbacks", [False, True])
def test_row144_local_receive_entry_matrix(tmp_path, monkeypatch, route, verify, state, callbacks):
    _select_route(monkeypatch, route)
    source, landing = tmp_path / "source", tmp_path / "landing"
    resume = _partial(source, landing) if state == "resume" else None
    if state != "resume":
        _bad_source(source)
    if state == "existing":
        sibling = landing / "other-delivery"
        sibling.mkdir(parents=True)
        (sibling / "keep").write_bytes(b"unrelated")
    before = _snapshot(source), _snapshot(landing)
    publications, completed = [], []
    kwargs = {}
    if callbacks:
        kwargs = dict(
            atomic_observer=_Observer(
                lambda temporary, final: publications.append((temporary, final))
            ),
            after_copy_hook=lambda data, receipts: completed.append((data, receipts)),
        )
    with pytest.raises(core.ReceiveError) as caught:
        core.receive_source(
            None if resume else source,
            landing=landing,
            source_kind="card",
            operator="op",
            resume=resume,
            verify=verify,
            **kwargs,
        )
    assert str(caught.value) == MESSAGE
    assert (_snapshot(source), _snapshot(landing)) == before
    assert publications == []
    assert completed == []


@pytest.mark.parametrize("route", ["native", "twin"])
@pytest.mark.parametrize("entry", ["runner", "python-main", "sutra", "binary"])
@pytest.mark.parametrize("invocation", ["source", "fake-source", "resume"])
def test_row144_cli_entry_matrix(tmp_path, monkeypatch, capsys, route, entry, invocation):
    if entry == "binary" and route == "twin":
        # A Rust executable always uses Rust. Still execute it; never skip a branch.
        route = "native"
    _select_route(monkeypatch, route)
    source, landing = tmp_path / "source", tmp_path / "landing"
    resume = _partial(source, landing) if invocation == "resume" else None
    if resume is None:
        _bad_source(source)
    before = _snapshot(source), _snapshot(landing)
    arguments = ["--landing", str(landing), "--source-kind", "card", "--operator", "op"]
    if resume:
        arguments += ["--resume", resume]
    elif invocation == "fake-source":
        arguments += ["--fake-source", str(source)]
    else:
        arguments.insert(0, str(source))
    if entry == "runner":
        with pytest.raises(receive_cli.ReceiveCliRuntimeError) as caught:
            receive_cli.run_receive_command(
                source if invocation == "source" else None,
                fake_source=source if invocation == "fake-source" else None,
                landing=landing,
                source_kind="card",
                operator="op",
                resume=resume,
            )
        assert str(caught.value) == MESSAGE
    elif entry == "python-main":
        assert receive_cli.main(arguments) == 1
        assert capsys.readouterr().err == f"error: {MESSAGE}\n"
    elif entry == "sutra":
        result = CliRunner().invoke(cli, ["receive", *arguments])
        assert result.exit_code == 1
        assert MESSAGE in result.output
    else:
        assert BINARY.is_file()
        result = subprocess.run([str(BINARY), *arguments], capture_output=True, text=True)
        assert result.returncode == 1
        assert MESSAGE in result.stderr
    assert (_snapshot(source), _snapshot(landing)) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_http_local_receive(api_engine, tmp_path, monkeypatch, route):
    _select_route(monkeypatch, route)
    _prepare_roots(tmp_path, monkeypatch)
    source = _bad_source(tmp_path / "sources" / "card-a")
    landing = tmp_path / "landings" / "main"
    before = _snapshot(source), _snapshot(landing)
    with TestClient(make_api_app(api_engine)) as client:
        response = client.post(
            "/api/receive",
            headers=post_headers("operator"),
            json={
                "sourceId": "card-a",
                "landingId": "main",
                "artifactclass": "s-masters",
                "idempotencyKey": str(uuid4()),
            },
        )
    assert response.status_code == 400
    assert response.json()["detail"] == MESSAGE
    assert (_snapshot(source), _snapshot(landing)) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_planner_entry_matrix(tmp_path, monkeypatch, route):
    _select_route(monkeypatch, route)
    source = _bad_source(tmp_path / "source")
    before = _snapshot(source)
    with pytest.raises(core.ReceiveError) as caught:
        core.plan_payload_units(source)
    assert str(caught.value) == MESSAGE
    assert _snapshot(source) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_grpc_planned_delivery_preflight(tmp_path, monkeypatch, route):
    _select_route(monkeypatch, route)
    source = _bad_source(tmp_path / "source")
    starts = []
    before = _snapshot(source)

    def client_preflight():
        plan = core.plan_payload_units(source)
        starts.append(plan)  # The client would invoke StartIntake only after obtaining a plan.

    with pytest.raises(core.ReceiveError) as caught:
        client_preflight()
    assert str(caught.value) == MESSAGE
    assert starts == []
    assert _snapshot(source) == before


@pytest.mark.parametrize(
    ("wire", "line"),
    list(zip([r"back\\slash.bin", r"bad_\xff.bin", r"control_\x01.bin"], BAD_LINES, strict=True)),
)
@pytest.mark.parametrize("prior_upload", [False, True])
def test_row144_grpc_decoded_relpath_refused(c1_receive, monkeypatch, wire, line, prior_upload):
    service, context, request = c1_receive
    if prior_upload:
        _c1_upload(service, context, request)
    opened = []
    original = Path.open

    def observe_open(path, mode="r", *args, **kwargs):
        if any(flag in mode for flag in "wax+") and path.is_relative_to(
            service.config.landing_root
        ):
            opened.append((path, mode))
        return original(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", observe_open)

    def chunks():
        yield intake_pb2.FileChunk(
            intake_id=request.intake_id,
            relpath=wire,
            data=b"refused",
            offset=0,
            file_size=20,
            is_last=False,
        )
        pytest.fail("naming refusal consumed a further upload chunk")

    with pytest.raises(_Abort) as caught:
        service.UploadFile(chunks(), context)
    assert caught.value.details == line
    assert opened == []
    assert _c1_state(service, request.intake_id) == "aborted"
    assert not (service.config.landing_root / request.intake_id).exists()


@pytest.mark.parametrize("route", ["native", "twin"])
@pytest.mark.parametrize("entry", ["core", "cli"])
def test_row144_adoption_entry_matrix(adopt_site, monkeypatch, route, entry):
    _select_route(monkeypatch, route)
    site = adopt_site
    _bad_source(site.source)
    before = _snapshot(site.source), _snapshot(site.landing)
    if entry == "core":
        with pytest.raises(adopt.AdoptionRefused) as caught:
            adopt.adopt_intake(site.source, **site.kwargs())
        message = str(caught.value)
    else:
        result = CliRunner().invoke(cli, _cli_args(site))
        assert result.exit_code != 0
        message = result.output
    for line in BAD_LINES:
        assert line in message
    assert (_snapshot(site.source), _snapshot(site.landing)) == before


def test_row144_incoming_http_admission(client, site, monkeypatch):

    _bad_source(site.source)
    before = _snapshot(site.source), _snapshot(site.landing)
    observed = []
    inventory = adopt._inventory

    def observe_inventory(*args, **kwargs):
        try:
            return inventory(*args, **kwargs)
        except adopt.AdoptionRefused as exc:
            observed.append(str(exc))
            raise

    monkeypatch.setattr(adopt, "_inventory", observe_inventory)
    row = folder(client, site)
    assert row["state"] == "refused"
    assert row["eligible"] is False
    assert observed
    for line in BAD_LINES:
        assert line in observed[-1]
    response = post(
        client,
        {
            "folder_id": site.source.name,
            "revision": "0" * 64,
            "name": "Named delivery",
        },
    )
    assert response.status_code == 202
    assert queue_result(response) == {
        **short_refusal("folder_contents", site.source.name),
        "problems": [r"back\slash.bin", r"bad_\xff.bin", "control_\x01.bin"],
        "problem_count": 3,
        "problem_reasons": [
            r'the name "back\\slash.bin" contains "\", which Windows does not allow in a name; the archive cannot receive its name',
            r'the name "bad_\xff.bin" is not valid UTF-8; its name has a line break, a control character or a character the archive cannot store; the archive cannot receive its name',
            r'the name "control_\x01.bin" contains a control character, which Windows does not allow in a name; its name has a line break, a control character or a character the archive cannot store; the archive cannot receive its name',
        ],
    }
    assert str(site.base) not in response.text
    assert (_snapshot(site.source), _snapshot(site.landing)) == before


@pytest.mark.parametrize("route", ["native", "twin", "progress"])
def test_row144_validate_escaped_landed_name_is_invalid(tmp_path, monkeypatch, route):
    _select_route(monkeypatch, "twin" if route == "twin" else "native")
    source = tmp_path / "source"
    source.mkdir()
    (source / "ordinary.bin").write_bytes(b"payload")
    bag = core.receive_source(
        source, landing=tmp_path / "landing", source_kind="card", operator="op"
    ).intake_dir
    assert core.validate_bag(bag).valid
    physical = bag / "data" / r"bad_\xff.bin"
    (bag / "data" / "ordinary.bin").rename(physical)
    core.write_bagit_files(
        bag,
        entries={r"bad_\xff.bin": hashlib.sha256(b"payload").hexdigest()},
        metadata=core.read_bag_info(bag / "bag-info.txt"),
    )
    progress = []
    result = core.validate_bag(
        bag,
        progress=(lambda done, total: progress.append((done, total)))
        if route == "progress"
        else None,
    )
    assert result.valid is False
    assert r"bad_\xff.bin" in str(result.details()) or r"bad_\\xff.bin" in str(result.details())
    if route == "progress":
        assert progress


@pytest.mark.parametrize("route", ["native", "twin", "python-copy"])
@pytest.mark.parametrize("verify", ["staged", "blocking"])
def test_row144_receivable_positive(tmp_path, monkeypatch, route, verify):
    _select_route(monkeypatch, route)
    source = tmp_path / "source"
    source.mkdir()
    for name in ["Cafe\u0301.mov", "日本語.bin", "plain.bin"]:
        (source / name).write_bytes(name.encode())
    package = source / "Edit.fcpbundle"
    package.mkdir()
    (package / os.fsdecode(b"member_\xff_\x01")).write_bytes(b"tar interior")
    before = _snapshot(source)
    result = core.receive_source(
        source,
        landing=tmp_path / "landing",
        source_kind="card",
        operator="op",
        verify=verify,
    )
    assert core.validate_bag(result.intake_dir).valid
    assert (result.intake_dir / "data" / "Café.mov").read_bytes() == "Cafe\u0301.mov".encode()
    assert (result.intake_dir / "data" / "日本語.bin").read_bytes() == "日本語.bin".encode()
    assert (result.intake_dir / "data" / "Edit.fcpbundle.tar").is_file()
    assert _snapshot(source) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_collision_first_then_all_names(tmp_path, monkeypatch, route):
    _select_route(monkeypatch, route)
    source = _bad_source(tmp_path / "source")
    for name in ["Café.mov", "Cafe\u0301.mov"]:
        (source / name).write_bytes(b"collision")
    landing = tmp_path / "landing"
    before = _snapshot(source), _snapshot(landing)
    with pytest.raises(core.CollisionError, match="canonical receive path collision:"):
        core.receive_source(source, landing=landing, source_kind="card", operator="op")
    assert (_snapshot(source), _snapshot(landing)) == before
    (source / "Cafe\u0301.mov").rename(source / "distinct.mov")
    before = _snapshot(source), _snapshot(landing)
    with pytest.raises(core.ReceiveError) as caught:
        core.receive_source(source, landing=landing, source_kind="card", operator="op")
    assert str(caught.value) == MESSAGE
    assert (_snapshot(source), _snapshot(landing)) == before


@pytest.mark.parametrize("route", ["native", "twin"])
@pytest.mark.parametrize("entry", ["receive", "runner", "adopt", "adopt-cli"])
def test_row144_more_than_fifty_names(adopt_site, monkeypatch, route, entry):
    _select_route(monkeypatch, route)
    site = adopt_site
    names = [f"bad-{index:02d}?" for index in range(51)]
    for name in names:
        (site.source / name).write_bytes(b"refused")
    expected = [
        f'cannot receive "{name}": the name "{name}" contains "?", which Windows does not allow in a name'
        for name in names
    ]
    before = _snapshot(site.source), _snapshot(site.landing)
    if entry == "adopt-cli":
        result = CliRunner().invoke(cli, _cli_args(site))
        assert result.exit_code != 0
        message = result.output
    else:

        def produce():
            if entry == "adopt":
                return adopt.adopt_intake(site.source, **site.kwargs())
            producer = receive_cli.run_receive_command if entry == "runner" else core.receive_source
            return producer(site.source, landing=site.landing, source_kind="card", operator="op")

        with pytest.raises(
            (core.ReceiveError, receive_cli.ReceiveCliRuntimeError, adopt.AdoptionRefused)
        ) as caught:
            produce()
        message = str(caught.value)
    for line in expected:
        assert line in message
    assert (_snapshot(site.source), _snapshot(site.landing)) == before


@pytest.mark.parametrize("route", ["native", "twin"])
@pytest.mark.parametrize("kind", ["parent", "root-package", "nested-package"])
@pytest.mark.parametrize(
    ("raw", "spelling", "reason"),
    [
        (b"bad_\xff", r"bad_\xff", "is not valid UTF-8"),
        (b"back\\slash", r"back\\slash", r'contains "\", which Windows does not allow in a name'),
        (
            b"control_\x01",
            r"control_\x01",
            "contains a control character, which Windows does not allow in a name",
        ),
    ],
)
def test_row144_parent_and_package_names(tmp_path, monkeypatch, route, kind, raw, spelling, reason):
    _select_route(monkeypatch, route)
    source = tmp_path / "source"
    source.mkdir()
    if kind == "parent":
        parent = source / os.fsdecode(raw)
        parent.mkdir()
        for leaf in ["a.bin", "b.bin"]:
            (parent / leaf).write_bytes(b"refused")
        expected = "\n".join(
            f'cannot receive "{spelling}/{leaf}": the name "{spelling}" {reason}'
            for leaf in ["a.bin", "b.bin"]
        )
    else:
        package = source / os.fsdecode(raw + b".fcpbundle")
        package.mkdir()
        (package / "member.bin").write_bytes(b"refused")
        if kind == "root-package":
            source = package
            if raw == b"back\\slash":
                spelling = r"back\slash"
        spelling += ".fcpbundle.tar"
        expected = f'cannot receive "{spelling}": the name "{spelling}" {reason}'
    landing = tmp_path / "landing"
    before = _snapshot(source), _snapshot(landing)
    with pytest.raises(core.ReceiveError) as caught:
        core.receive_source(source, landing=landing, source_kind="card", operator="op")
    assert str(caught.value) == expected
    assert (_snapshot(source), _snapshot(landing)) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_adoption_admission_before_minted_and_hash(adopt_site, monkeypatch, route):
    """Initial naming refusal precedes the activity minter, hashing and all moves."""
    _select_route(monkeypatch, route)
    site = adopt_site
    _bad_source(site.source)
    before = _snapshot(site.source), _snapshot(site.landing)
    calls = []
    original_hash, original_rename = adopt.hash_payload_tree, adopt._rename

    def hashing(*args, **kwargs):
        calls.append("hash")
        return original_hash(*args, **kwargs)

    def renaming(*args, **kwargs):
        calls.append("rename")
        return original_rename(*args, **kwargs)

    monkeypatch.setattr(adopt, "hash_payload_tree", hashing)
    monkeypatch.setattr(adopt, "_rename", renaming)
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(
            site.source, minted=lambda identifier: calls.append(identifier), **site.kwargs()
        )
    for line in BAD_LINES:
        assert line in str(caught.value)
    assert calls == []
    assert (_snapshot(site.source), _snapshot(site.landing)) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_adoption_pre_move_rechecks_shared_names(adopt_site, monkeypatch, route):
    """A name introduced after hashing is refused before the source rename."""
    _select_route(monkeypatch, route)
    site = adopt_site
    original_hash, original_rename = adopt.hash_payload_tree, adopt._rename
    moves = []

    def hashing(*args, **kwargs):
        receipts = original_hash(*args, **kwargs)
        _bad_source(site.source)
        return receipts

    def renaming(*args, **kwargs):
        moves.append(args)
        return original_rename(*args, **kwargs)

    monkeypatch.setattr(adopt, "hash_payload_tree", hashing)
    monkeypatch.setattr(adopt, "_rename", renaming)
    with pytest.raises(adopt.AdoptionFailed) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    for line in BAD_LINES:
        assert line in str(caught.value)
    assert moves == []
    assert site.source.is_dir()


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_inventory_shared_names_keep_access_errors(adopt_site, monkeypatch, route):
    """Inspection retains full names and access errors, including unstatable paths."""
    _select_route(monkeypatch, route)
    site = adopt_site
    _bad_source(site.source)
    (site.source / "CON").mkdir()
    before = _snapshot(site.source), _snapshot(site.landing)
    original = adopt._lstat

    def denied(path):
        if path.name == os.fsdecode(b"bad_\xff.bin"):
            raise PermissionError(errno.EACCES, "inventory stat denial")
        return original(path)

    monkeypatch.setattr(adopt, "_lstat", denied)
    messages = []
    for open_probe in (True, False):
        with pytest.raises(adopt.AdoptionRefused) as caught:
            adopt.inspect_folder(
                site.source, label=site.source.name, open_probe=open_probe, **site.kwargs()
            )
        messages.append(str(caught.value))
        for line in BAD_LINES:
            assert line in messages[-1]
        assert (
            'cannot receive "CON": the name "CON" uses the reserved Windows device name "CON"'
            in messages[-1]
        )
        assert "inventory stat denial" in messages[-1]
        assert set(caught.value.problems) == {"CON", *(os.fsdecode(name) for name in BAD_NAMES)}
    assert messages[0] == messages[1]
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert str(caught.value) == messages[0]
    assert (_snapshot(site.source), _snapshot(site.landing)) == before


def test_row144_grpc_backstop_matches_explicit_abort(c1_receive, monkeypatch):
    """A malicious upload aborts prior good bytes and its intent, just like AbortIntake."""
    service, context, refused = c1_receive
    _c1_upload(service, context, refused)
    _authorize_receive_intent(service.config.engine, key="explicit-abort", device_id="mac-1")
    explicit = service.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="explicit-abort",
            source_plan_digest="b" * 64,
            artifactclass="pre-archive-backup",
            source_kind="card",
        ),
        context,
    )
    _c1_upload(service, context, intake_pb2.CommitIntakeRequest(intake_id=explicit.intake_id))
    service.AbortIntake(intake_pb2.AbortIntakeRequest(intake_id=explicit.intake_id), context)
    writes = []
    original_open, original_receipt = servicer.open_incoming, servicer._append_receipt

    def incoming(*args, **kwargs):
        writes.append("incoming")
        return original_open(*args, **kwargs)

    def receipt(*args, **kwargs):
        writes.append("receipt")
        return original_receipt(*args, **kwargs)

    monkeypatch.setattr(servicer, "open_incoming", incoming)
    monkeypatch.setattr(servicer, "_append_receipt", receipt)
    with pytest.raises(_Abort) as caught:
        _c1_upload(service, context, refused, relpath=r"bad_\xff.bin", payload=b"must not write")
    assert caught.value.details == BAD_LINES[1]
    assert writes == []
    with Session(service.config.engine) as session:
        states = dict(
            session.execute(select(IdempotencyRecord.intake_id, IdempotencyRecord.status)).all()
        )
    for identifier in (refused.intake_id, explicit.intake_id):
        assert _c1_state(service, identifier) == "aborted"
        assert states[identifier] == "aborted"
        assert not (service.config.landing_root / identifier).exists()


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_adoption_quote_in_display_keeps_problem_attribution(adopt_site, monkeypatch, route):
    """A refused quoted name cannot attribute its diagnostic to an ordinary prefix."""
    _select_route(monkeypatch, route)
    site = adopt_site
    name = 'ok": the name "x'
    (site.source / "ok").write_bytes(b"valid")
    (site.source / name).write_bytes(b"refused")
    with pytest.raises(adopt.AdoptionRefused) as caught:
        adopt.adopt_intake(site.source, **site.kwargs())
    assert caught.value.problems == (name,)
    assert (
        'cannot receive "ok": the name "x": the name "ok": the name "x" '
        'contains """, which Windows does not allow in a name'
    ) in str(caught.value)


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_planner_positive_units_and_package_metadata(tmp_path, monkeypatch, route):
    """Both planners preserve positive names, bytes and opaque package interiors."""
    _select_route(monkeypatch, route)
    source = tmp_path / "source"
    source.mkdir()
    payloads = {"Cafe\u0301.mov": b"nfd", "日本語.bin": b"unicode", "ordinary.bin": b"plain"}
    for name, payload in payloads.items():
        (source / name).write_bytes(payload)
    package = source / "Edit.fcpbundle"
    package.mkdir()
    (package / os.fsdecode(b"member_\xff_\x01")).write_bytes(b"opaque member")
    before = _snapshot(source)
    plan = core.plan_payload_units(source)
    units = {unit.relpath: unit for unit in plan.units}
    assert set(units) == {"Café.mov", "日本語.bin", "ordinary.bin", "Edit.fcpbundle.tar"}
    for name, payload in {
        "Café.mov": b"nfd",
        "日本語.bin": b"unicode",
        "ordinary.bin": b"plain",
    }.items():
        assert b"".join(units[name].byte_chunks(1024)) == payload
    unit = units["Edit.fcpbundle.tar"]
    tar_bytes = b"".join(unit.byte_chunks(1024))
    index = unit.package_index(hashlib.sha256(tar_bytes).hexdigest())
    assert index["logical_member_path"] == "Edit.fcpbundle"
    assert index["stored_member_path"] == "Edit.fcpbundle.tar"
    assert unit.is_package
    assert plan.rejected == ()
    assert _snapshot(source) == before


@pytest.mark.parametrize("route", ["native", "twin"])
@pytest.mark.parametrize("kind", ["parent", "root-package", "nested-package"])
@pytest.mark.parametrize(
    ("raw", "spelling", "reason"),
    [
        (b"bad_\xff", r"bad_\xff", "is not valid UTF-8"),
        (b"back\\slash", r"back\\slash", r'contains "\", which Windows does not allow in a name'),
        (
            b"control_\x01",
            r"control_\x01",
            "contains a control character, which Windows does not allow in a name",
        ),
    ],
)
def test_row144_planner_parent_package_admission(
    tmp_path, monkeypatch, route, kind, raw, spelling, reason
):
    """Planner adapters preserve original bytes before package-name conversion."""
    _select_route(monkeypatch, route)
    source = tmp_path / "source"
    source.mkdir()
    (source / "000-ordinary.bin").write_bytes(b"ordinary")
    suffix = b".fcpbundle" if kind != "parent" else b""
    directory = source / os.fsdecode(raw + suffix)
    directory.mkdir()
    (directory / "clip.mov").write_bytes(b"payload")
    if kind == "root-package":
        source = directory
        if raw == b"back\\slash":
            spelling = r"back\slash"
    component = spelling + (".fcpbundle.tar" if kind != "parent" else "")
    entry = component + ("/clip.mov" if kind == "parent" else "")
    before = _snapshot(tmp_path)
    with pytest.raises(core.ReceiveError) as caught:
        core.plan_payload_units(source)
    assert str(caught.value) == f'cannot receive "{entry}": the name "{component}" {reason}'
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_planner_collision_retry_and_uncapped_lines(tmp_path, monkeypatch, route):
    """Collision precedence survives the full planner naming rule and its uncapped output."""
    _select_route(monkeypatch, route)
    source = _bad_source(tmp_path / "source")
    for name in ("Café.mov", "Cafe\u0301.mov"):
        (source / name).write_bytes(b"collision")
    before = _snapshot(source)
    with pytest.raises(core.CollisionError, match="canonical receive path collision:"):
        core.plan_payload_units(source)
    assert _snapshot(source) == before
    (source / "Cafe\u0301.mov").rename(source / "renamed.mov")
    before = _snapshot(source)
    with pytest.raises(core.ReceiveError) as caught:
        core.plan_payload_units(source)
    assert str(caught.value) == MESSAGE
    assert _snapshot(source) == before
    for raw in BAD_NAMES:
        (source / os.fsdecode(raw)).unlink()
    names = [f"bad-{i:02d}?" for i in range(51)]
    for name in names:
        (source / name).write_bytes(b"refused")
    before = _snapshot(source)
    with pytest.raises(core.ReceiveError) as caught:
        core.plan_payload_units(source)
    assert str(caught.value).splitlines() == [
        f'cannot receive "{name}": the name "{name}" contains "?", which Windows does not allow in a name'
        for name in names
    ]
    assert _snapshot(source) == before


@pytest.mark.parametrize("route", ["native", "twin"])
def test_row144_planned_grpc_positive(c1_receive, tmp_path, monkeypatch, route):
    """Plan before starting a delivery, then upload, commit and verify its real bytes."""
    _select_route(monkeypatch, route)
    service, context, _ = c1_receive
    source = tmp_path / "positive-source"
    source.mkdir()
    (source / "Cafe\u0301.mov").write_bytes(b"nfd")
    (source / "日本語.bin").write_bytes(b"unicode")
    before = _snapshot(source)
    plan = core.plan_payload_units(source)
    _authorize_receive_intent(service.config.engine, key="planned-positive", device_id="mac-1")
    started = service.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key="planned-positive",
            source_plan_digest=core.source_plan_digest(plan),
            artifactclass="pre-archive-backup",
            source_kind="card",
        ),
        context,
    )
    request = intake_pb2.CommitIntakeRequest(
        intake_id=started.intake_id,
        receive_facts=intake_pb2.ReceiveFacts(canonicalization_version="receive-bagit-path-v2"),
    )
    for unit in plan.units:
        _c1_upload(
            service,
            context,
            request,
            relpath=unit.relpath,
            payload=b"".join(unit.byte_chunks(1024)),
        )
    assert service.CommitIntake(request, context).status == "verifying"
    bag = service.config.landing_root / started.intake_id
    assert core.validate_bag(bag).valid
    assert (bag / "data" / "Café.mov").read_bytes() == b"nfd"
    assert (bag / "data" / "日本語.bin").read_bytes() == b"unicode"
    assert _snapshot(source) == before


def test_row144_incoming_fifty_name_display_full_count(client, site):
    """Listing/detail keep capped diagnostics; POST gives the short per-item refusal."""
    from sutradhara.api import routes_incoming as incoming
    from tests.api.test_incoming_routes import LIST, enrich

    names = tuple(f"bad-{i:02d}?" for i in range(51))
    for name in reversed(names):
        (site.source / name).write_bytes(b"refused")
    before = _snapshot(site.source), _snapshot(site.landing)
    reasons = {
        name: f'the name "{name}" contains "?", which Windows does not allow in a name'
        for name in names
    }
    expected = incoming._refusal("folder_contents", problems=names, problem_reasons=reasons)
    listing = client.get(LIST)
    assert listing.status_code == 200
    listed = next(row for row in listing.json()["folders"] if row["id"] == site.source.name)
    assert listed["state"] == "unchecked"
    assert listed["refusal"] is None
    enriched = enrich(client, listed["id"])
    detailed = folder(client, site)
    for row in (enriched, detailed):
        assert row["state"] == "refused"
        assert row["eligible"] is False
        assert row["refusal"] == expected
        assert row["refusal"]["problems"] == list(names[:50])
        assert row["refusal"]["problem_count"] == 51
    response = post(
        client,
        {
            "folder_id": site.source.name,
            "revision": "0" * 64,
            "name": "Named delivery",
        },
    )
    assert response.status_code == 202
    assert queue_result(response) == {
        **short_refusal("folder_contents", site.source.name),
        "problems": expected["problems"],
        "problem_count": expected["problem_count"],
        "problem_reasons": [reasons[name] for name in names[:50]],
    }
    assert str(site.base) not in response.text
    assert (_snapshot(site.source), _snapshot(site.landing)) == before
