"""NAME-CHECK-1 on the command line: adoption refuses a held name; a label is fixed once received."""

from __future__ import annotations

import errno
from pathlib import Path

import pytest
from click.testing import CliRunner
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.catalog.models import Intake
from sutradhara.catalog.types import IntakeStatus
from sutradhara.cli.main import cli
from tests.test_intake_adopt import _cli_args, _tree, _watch
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template


def _register(site, path):
    return CliRunner().invoke(
        cli,
        [
            "intake",
            "register",
            str(path),
            "--cache-root",
            str(site.previews),
            "--cloud-backend",
            "none",
        ],
    )


def test_cli_adopt_refuses_a_name_a_delivery_already_has(adopt_site):
    """T7: the basename is the name, compared without regard to capitals."""
    site = adopt_site
    assert site.source.name == "Finished Folder"
    first = CliRunner().invoke(cli, _cli_args(site))
    assert first.exit_code == 0, first.output
    assert [event.event for event in _watch(site)] == ["intake-registered"]
    landed = sorted(path.name for path in site.landing.iterdir())
    site.source = site.share / "finished folder"
    site.source.mkdir()
    (site.source / "clip.mov").write_bytes(b"second bytes")
    before = _tree(site.source)
    result = CliRunner().invoke(cli, _cli_args(site))
    assert result.exit_code == 2, result.output
    assert (
        "refused: Another delivery already has this name (capital letters are ignored). "
        "Choose another name."
    ) in result.stderr
    assert " ".join(adopt.NAME_TAKEN_REFUSAL) in result.stderr
    assert _tree(site.source) == before
    assert sorted(path.name for path in site.landing.iterdir()) == landed


def test_registering_again_keeps_the_label_first_stored(adopt_site):
    """T8: a quarantined delivery registered again keeps its label, whatever bag-info says."""
    site = adopt_site
    site.source = site.source.rename(site.share / "Alpha")
    adopted = CliRunner().invoke(cli, _cli_args(site))
    assert adopted.exit_code == 0, adopted.output
    (package,) = site.landing.iterdir()
    clip = package / "data" / "clip.mov"
    assert clip.read_bytes() == b"original bytes"
    clip.write_bytes(b"changed! bytes")

    def stored():
        with Session(site.engine) as session:
            intake = session.get(Intake, package.name)
            return intake.status, intake.label

    first = _register(site, package)
    assert first.exit_code == 1, first.output
    assert stored() == (IntakeStatus.QUARANTINED, "Alpha")
    info = package / "bag-info.txt"
    text = info.read_text(encoding="utf-8")
    assert text.count("Label: Alpha\n") == 1
    info.write_text(text.replace("Label: Alpha\n", "Label: Beta\n"), encoding="utf-8")
    second = _register(site, package)
    assert second.exit_code == 1, second.output
    assert stored() == (IntakeStatus.QUARANTINED, "Alpha")


def test_landing_root_that_cannot_be_listed_for_names_refuses(adopt_site, monkeypatch):
    """R4: a failed listing of the landing root is `adoption_residue`, and nothing moves."""
    site = adopt_site
    real = adopt.os.scandir
    listings = []

    def scandir(path):
        if Path(path) == site.landing:
            listings.append(path)
            # The first listing is the residue check's; the second reads the names held.
            if len(listings) == 2:
                raise PermissionError(errno.EACCES, "listing denied")
        return real(path)

    before = _tree(site.share)
    # `adopt.os` is the `os` module: the replacement is in place only while adoption runs.
    with monkeypatch.context() as patch:
        patch.setattr(adopt.os, "scandir", scandir)
        with pytest.raises(adopt.AdoptionRefused) as caught:
            adopt.adopt_intake(site.source, **site.kwargs())
    assert caught.value.code == "adoption_residue"
    assert "listing error" in str(caught.value)
    assert len(listings) == 2
    assert _tree(site.share) == before
