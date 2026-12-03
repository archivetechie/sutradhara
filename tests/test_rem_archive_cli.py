"""Tests for the shared Remanence archive-build CLI adapter."""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

from sutradhara.rem_archive_cli import (
    recipient_registry_ids,
    resolve_rem_bin,
    run_rem_archive_build,
    run_rem_archive_scan,
)


def test_recipient_registry_ids_requires_v2_and_reconstructs_registry_ids() -> None:
    report = {
        "format_version": 2,
        "recipient_epochs": [
            {"epoch_id": "1" * 32, "label": "archive"},
            {"epoch_id": "2" * 32, "label": "recovery"},
        ],
    }

    assert recipient_registry_ids(report, failure_label="test report") == (
        "archive-" + "1" * 32,
        "recovery-" + "2" * 32,
    )
    with pytest.raises(RuntimeError, match="format_version 2"):
        recipient_registry_ids(
            {**report, "format_version": 1},
            failure_label="test report",
        )


def test_rem_bin_resolver_uses_env_override(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rem = _write_executable(tmp_path / "custom-rem")
    monkeypatch.setenv("REM_BIN", str(rem))
    monkeypatch.setenv("PATH", "")

    assert resolve_rem_bin() == str(rem)


def test_rem_bin_resolver_uses_path_lookup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rem = _write_executable(tmp_path / "rem")
    monkeypatch.delenv("REM_BIN", raising=False)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))

    assert resolve_rem_bin() == str(rem)


def test_rem_bin_resolver_uses_home_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    home = tmp_path / "home"
    rem = _write_executable(home / "remanence" / "target" / "release" / "rem")
    monkeypatch.delenv("REM_BIN", raising=False)
    monkeypatch.setenv("PATH", "")
    monkeypatch.setenv("HOME", str(home))

    assert resolve_rem_bin() == str(rem)


def test_rem_bin_resolver_missing_binary_is_actionable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("REM_BIN", raising=False)
    monkeypatch.setenv("PATH", "")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))

    with pytest.raises(FileNotFoundError, match="Set REM_BIN"):
        resolve_rem_bin()


def test_run_rem_archive_build_uses_current_flags(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rem = _write_executable(tmp_path / "rem")
    rules = tmp_path / "rules.rem"
    rules.write_text("blob **/\n", encoding="utf-8")
    recipients = [tmp_path / "archive.raor", tmp_path / "recovery.raor"]
    for recipient in recipients:
        recipient.write_bytes(b"public")
    inputs = [tmp_path / "intake"]
    inputs[0].mkdir()
    output = tmp_path / "out.rem-object"
    manifest = tmp_path / "manifest.json"
    captured: dict[str, list[str]] = {}

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured["cmd"] = cmd
        assert kwargs == {
            "role": "medium",
            "cpu_lease": None,
            "capture_output": True,
            "text": True,
            "check": False,
        }
        output.write_bytes(b"rem-object bytes")
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps({"files": [], "stored_digest": "unused"}) + "\n",
            stderr="",
        )

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake_run)

    result = run_rem_archive_build(
        inputs=inputs,
        ruleset=rules,
        output_path=output,
        manifest_path=manifest,
        rem_bin=rem,
        recipients=recipients,
        failure_label="test rem build",
    )

    cmd = captured["cmd"]
    assert cmd[:3] == [str(rem), "archive", "build"]
    assert "--out" in cmd
    assert "--output" not in cmd
    assert "--inputs" in cmd
    assert cmd[cmd.index("--inputs") + 1 :] == [str(inputs[0])]
    assert [cmd[index + 1] for index, value in enumerate(cmd) if value == "--recipient"] == [
        str(path) for path in recipients
    ]
    assert "--encrypt" not in cmd
    assert "--key-file" not in cmd
    assert "--key-id" not in cmd
    assert result.stored_digest == hashlib.sha256(b"rem-object bytes").digest()


def test_run_rem_archive_build_uses_map_flags(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rem = _write_executable(tmp_path / "rem")
    source_map = tmp_path / "source-map.tsv"
    source_root = tmp_path / "source"
    source_root.mkdir()
    source_map.write_text(
        "archive_path\tsource_path\tsha256\tsize\tingest_item_id\n",
        encoding="utf-8",
    )
    output = tmp_path / "out.rem-object"
    captured: dict[str, list[str]] = {}

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured["cmd"] = cmd
        assert kwargs["role"] == "medium"
        assert kwargs["cpu_lease"] is None
        output.write_bytes(b"map rem-object bytes")
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps({"files": [], "stored_digest": "unused"}) + "\n",
            stderr="",
        )

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake_run)

    run_rem_archive_build(
        map_path=source_map,
        source_root=source_root,
        map_sha256="a" * 64,
        output_path=output,
        rem_bin=rem,
    )

    cmd = captured["cmd"]
    assert "--map" in cmd
    assert cmd[cmd.index("--map") + 1] == str(source_map)
    assert "--source-root" in cmd
    assert cmd[cmd.index("--source-root") + 1] == str(source_root)
    assert "--map-sha256" in cmd
    assert cmd[cmd.index("--map-sha256") + 1] == "a" * 64
    assert "--inputs" not in cmd
    assert "--rules" not in cmd


def test_run_rem_archive_build_rejects_map_inputs_mix(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="cannot be combined"):
        run_rem_archive_build(
            inputs=[tmp_path / "input"],
            map_path=tmp_path / "source-map.tsv",
            source_root=tmp_path,
            output_path=tmp_path / "out.rem-object",
        )


def test_run_rem_archive_build_failure_includes_command_and_stderr(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rem = _write_executable(tmp_path / "rem")
    output = tmp_path / "out.rem-object"

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        assert kwargs["role"] == "medium"
        return subprocess.CompletedProcess(cmd, 2, stdout="", stderr="bad flag")

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake_run)

    with pytest.raises(RuntimeError, match="bad flag"):
        run_rem_archive_build(
            inputs=[tmp_path],
            ruleset=None,
            output_path=output,
            rem_bin=rem,
            failure_label="test rem build",
        )


def test_run_rem_archive_scan_uses_current_flags(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rem = _write_executable(tmp_path / "rem")
    rules = tmp_path / "rules.rem"
    rules.write_text("blob **/\n", encoding="utf-8")
    source = tmp_path / "intake"
    source.mkdir()
    captured: dict[str, list[str]] = {}

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured["cmd"] = cmd
        assert kwargs == {
            "role": "medium",
            "cpu_lease": None,
            "capture_output": True,
            "text": True,
            "check": False,
        }
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout=json.dumps({"scan": {"clusters": []}}) + "\n",
            stderr="",
        )

    monkeypatch.setattr("sutradhara.rem_archive_cli.run_managed", fake_run)

    assert run_rem_archive_scan(inputs=[source], ruleset=rules, rem_bin=rem) == {
        "scan": {"clusters": []}
    }

    cmd = captured["cmd"]
    assert cmd[:4] == [str(rem), "archive", "build", "--scan-only"]
    assert "--scan-out" not in cmd
    assert "--inputs" in cmd
    assert cmd[cmd.index("--inputs") + 1 :] == [str(source)]


def _write_executable(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755)
    return path


# --- FLUSH-NAMED-W: decode only the first complete formatter record -----------


def test_operator_words_nested_stderr_is_part_of_the_tool_words():
    """A stderr= fragment inside stderr is data, including its escaped quotes."""
    from sutradhara.rem_archive_cli import operator_words

    stderr = "error: diagnostic contains stderr='x' and \\\"quoted\\\" detail"
    text = f"failed: command='rem archive build' stdout='' stderr={stderr!r}"
    assert operator_words(text) == stderr


def test_operator_words_accepts_double_quoted_literals():
    """All three fields may use double quotes and backslash escapes."""
    from sutradhara.rem_archive_cli import operator_words

    text = 'failed: command="rem \\"archive\\" build" stdout="" stderr="error: can\'t open\\ninput"'
    assert operator_words(text) == "error: can't open input"


def test_operator_words_empty_stderr_has_no_words():
    """Empty and whitespace-only stderr do not add a said field."""
    from sutradhara.rem_archive_cli import operator_words

    for stderr in ("", " \n\t "):
        assert operator_words(f"command='rem' stdout='' stderr={stderr!r}") is None


def test_operator_words_excludes_suffix_and_later_records():
    """Guidance and another record cannot replace or extend the first stderr."""
    from sutradhara.rem_archive_cli import operator_words

    text = "command='rem' stdout='' stderr='first error'; supply --key-epoch archive-next"
    text += " command='later rem' stdout='' stderr='later error'"
    assert operator_words(text) == "first error"


def test_operator_words_reads_engine_last_error_and_folds_before_cutting():
    """Engine prefixes and traceback suffixes stay out; all whitespace folds."""
    from sutradhara.rem_archive_cli import operator_words

    stderr = " \tfirst\nsecond\r\n" + "x" * 600
    text = f"RuntimeError: command='rem' stdout='noise' stderr={stderr!r}\n\nTraceback (most recent call last):\n details"
    assert operator_words(text) == ("first second " + "x" * 600)[:500]


def test_operator_words_stderr_alone_is_not_a_record():
    """A lone stderr field supplies no trustworthy formatter record."""
    from sutradhara.rem_archive_cli import operator_words

    assert operator_words("stderr='x'") is None


# --- FLUSH-NAMED fix round 1 -------------------------------------------------


def test_fix1_operator_words_shows_nonprintable_characters_as_escapes():
    """Decoded controls are inert visible text, while printable Unicode survives."""
    from sutradhara.rem_archive_cli import operator_words

    stderr = " \tÉrror \x1b[31m\u202e\x07\n details "
    record = f"command='rem' stdout='' stderr={stderr!r}"
    assert operator_words(record) == r"Érror \x1b[31m\u202e\x07 details"
    long_stderr = "x" * 497 + "\x1b" + "end"
    assert (
        operator_words(f"command='rem' stdout='' stderr={long_stderr!r}")
        == ("x" * 497 + r"\x1b" + "end")[:500]
    )


@pytest.mark.parametrize("field", ["command", "stdout", "stderr"])
def test_fix1_operator_words_skips_malformed_candidates(field):
    """Every literal must be valid; a malformed candidate cannot hide a later one."""
    from sutradhara.rem_archive_cli import operator_words

    values = {"command": "'rem'", "stdout": "''", "stderr": "'untrusted'"}
    values[field] = r"'\N'"
    malformed = " ".join(f"{name}={value}" for name, value in values.items())
    valid = "command='rem' stdout='' stderr='valid reason'"
    assert operator_words(malformed + " " + valid) == "valid reason"
    empty = "command='rem' stdout='' stderr='  '"
    assert operator_words(empty + " " + valid) is None


def test_fix1_operator_words_rejects_an_invalid_stdout_literal():
    """An otherwise plausible record is untrusted when its stdout is malformed."""
    from sutradhara.rem_archive_cli import operator_words

    assert operator_words(r"command='rem' stdout='\N' stderr='untrusted'") is None
