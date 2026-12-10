"""U4-S7: public per-item reasons survive incoming views and the real queue press."""

import errno

import pytest

from sutradhara import intake_adopt as adopt
from sutradhara.api import routes_incoming as incoming
from tests.api.test_incoming_routes import detail
from tests.api.test_incoming_routes import site as site
from tests.api.test_receive_queue import app as app
from tests.api.test_receive_queue import client as client
from tests.api.test_receive_queue import dispatcher, submit
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

NAME_REASON = 'the name "Day 2 " ends with a space, which Windows does not allow'


def _answers(client, app, site, monkeypatch):
    # Listing enrichment and selected-folder detail both carry a refusal body.
    for params in ({"purpose": "listing"}, {}):
        response = client.get(detail(site.source.name), params=params)
        assert response.status_code == 200, response.text
        assert "secret error" not in response.text
        assert str(site.base) not in response.text
        yield response.json()["folder"]["refusal"]
    with dispatcher(app, monkeypatch, paused=True):
        response = submit(client, {"folder_id": site.source.name, "revision": "0" * 64, "name": ""})
        assert response.status_code == 202, response.text
        assert "secret error" not in response.text
        assert str(site.base) not in response.text
        outcome = response.json()["items"][0]
        assert outcome["disposition"] == "refused"
        yield outcome


def _deny_stat(monkeypatch, path):
    original = adopt._lstat

    def denied(candidate):
        if candidate == path:
            raise PermissionError(errno.EACCES, "secret error", str(candidate))
        return original(candidate)

    monkeypatch.setattr(adopt, "_lstat", denied)


def test_share_reasons_align_and_redact_in_listing_detail_and_press(client, app, site, monkeypatch):
    (site.source / "Day 2 ").mkdir()
    (site.source / "Day 2 " / "clip.mov").write_bytes(b"video")
    (site.source / "link").symlink_to("clip.mov")
    denied = site.source / "denied.mov"
    denied.write_bytes(b"video")
    _deny_stat(monkeypatch, denied)
    for body in _answers(client, app, site, monkeypatch):
        assert body["problems"] == ["Day 2 ", "Day 2 /clip.mov", "denied.mov", "link"]
        assert body["problem_count"] == 4
        assert body["problem_reasons"] == [
            NAME_REASON,
            NAME_REASON,
            "the archive could not read it",
            "it is a link or alias, which the archive does not receive",
        ]


def test_empty_source_reason_in_listing_detail_and_press(client, app, site, monkeypatch):
    (site.source / "clip.mov").unlink()
    for body in _answers(client, app, site, monkeypatch):
        assert body["problems"] == ["."]
        assert body["problem_count"] == 1
        assert body["problem_reasons"] == ["the folder holds no files"]


def test_name_reason_precedes_other_problem_clauses(client, app, site, monkeypatch):
    denied = site.source / "Day 2 "
    denied.write_bytes(b"video")
    _deny_stat(monkeypatch, denied)
    for body in _answers(client, app, site, monkeypatch):
        assert body["problems"] == ["Day 2 "]
        assert body["problem_reasons"] == [NAME_REASON + "; the archive could not read it"]


def test_refusal_reasons_use_raw_keys_and_share_the_problem_cap():
    raw = "bad_\udcff"
    paths = tuple([raw, *(f"path-{i:02}" for i in reversed(range(60)))])
    body = incoming._refusal(
        "folder_contents",
        problems=paths,
        problem_reasons={raw: "known reason", "path-00": "first reason"},
    )
    assert body["problems"] == [r"bad_\xff", *(f"path-{i:02}" for i in range(49))]
    assert body["problem_count"] == 61
    assert body["problem_reasons"] == ["known reason", "first reason", *([None] * 48)]


@pytest.mark.parametrize("code", ["refused", "name_taken", "still_being_written"])
def test_no_problem_reasons_without_problems(code):
    assert incoming._refusal(code)["problem_reasons"] == []


@pytest.mark.parametrize("fault", ["stat", "traversal"])
def test_fr1_unreadable_inventory_does_not_claim_empty(client, app, site, monkeypatch, fault):
    """No observed regular file is not proof of emptiness when enumeration failed."""
    if fault == "stat":
        _deny_stat(monkeypatch, site.source / "clip.mov")
        paths = [".", "clip.mov"]
        reasons = [None, "the archive could not read it"]
    else:
        scan = adopt.os.scandir

        def denied(path):
            if path == site.source:
                raise PermissionError(errno.EACCES, "secret error", str(path))
            return scan(path)

        monkeypatch.setattr(adopt.os, "scandir", denied)
        paths = ["."]
        reasons = ["the archive could not read it"]
    for body in _answers(client, app, site, monkeypatch):
        assert body["problems"] == paths
        assert body["problem_reasons"] == reasons


def test_fr1_receiving_folder_name_is_not_blamed_on_items(client, app, site, monkeypatch):
    site.landing = site.landing.rename(site.landing.with_name(site.landing.name + "\n"))
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(site.landing))
    for body in _answers(client, app, site, monkeypatch):
        assert body["problems"] == [".", "clip.mov", "empty"]
        assert body["problem_reasons"] == [
            "the archive's receiving folder has a name the archive cannot store; ask the archive administrator",
            None,
            None,
        ]


def test_fr1_top_level_data_file_is_an_item(client, app, site, monkeypatch):
    (site.source / "data").write_bytes(b"video")
    for body in _answers(client, app, site, monkeypatch):
        assert body["problems"] == ["data"]
        assert body["problem_reasons"] == ["a top-level item may not be named data"]


def test_fr1_package_suffix_names_the_shared_folder_rule(client, app, site, monkeypatch):
    (site.source / "Edit.fcpbundle").mkdir()
    for body in _answers(client, app, site, monkeypatch):
        assert body["problems"] == ["Edit.fcpbundle"]
        assert body["problem_reasons"] == [
            "its name marks it as an app or media library package, which the archive does not receive from a shared folder"
        ]


def test_fr1_nested_mount_public_clause():
    """Formatter fallback: this unprivileged sandbox cannot create a test mount."""
    assert adopt._public_problem_clause("nested different-device directory") == (
        "it is another drive or volume mounted inside the folder"
    )
