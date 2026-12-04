"""CAM-PROXY-1 T1: the shared, strict camera-rule configuration loader."""

from __future__ import annotations

import dataclasses
import json

import pytest

DEFAULT = {
    "name": "sony-sub",
    "proxy_folder": "SUB",
    "proxy_name": "{stem}S##",
    "original_folder": "CLIP",
    "original_name": "{stem}",
}


@pytest.mark.parametrize("raw", [None, ""])
def test_cam_t1_default(raw: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    from sutradhara.jobs.reconcilers.camera_proxy import load_camera_proxy_rules

    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    rules = load_camera_proxy_rules(raw)
    assert tuple(dataclasses.asdict(rule) for rule in rules) == (DEFAULT,)
    assert [field.name for field in dataclasses.fields(rules[0])] == list(DEFAULT)
    with pytest.raises(dataclasses.FrozenInstanceError):
        rules[0].name = "changed"  # type: ignore[misc]


def test_cam_t1_disabled_and_changed_values(monkeypatch: pytest.MonkeyPatch) -> None:
    from sutradhara.jobs.reconcilers.camera_proxy import load_camera_proxy_rules

    monkeypatch.delenv("SUTRADHARA_CAMERA_PROXY_RULES", raising=False)
    assert load_camera_proxy_rules("[]") == ()
    changed = {**DEFAULT, "name": "dot", "original_folder": ".", "proxy_name": "{stem}"}
    raw = json.dumps([changed])
    rules = load_camera_proxy_rules(raw)
    assert tuple(dataclasses.asdict(rule) for rule in rules) == (changed,)
    assert load_camera_proxy_rules(raw) is rules
    assert dataclasses.asdict(load_camera_proxy_rules(None)[0]) == DEFAULT


_BAD_RULES = [
    ("missing-key", {key: value for key, value in DEFAULT.items() if key != "name"}),
    ("unknown-key", {**DEFAULT, "extra": "x"}),
    *((f"non-string-{key}", {**DEFAULT, key: 3}) for key in DEFAULT),
    *(
        (f"proxy-folder-{i}", {**DEFAULT, "proxy_folder": value})
        for i, value in enumerate(("", ".", "..", "a/b", "a\0b"))
    ),
    *(
        (f"original-folder-{i}", {**DEFAULT, "original_folder": value})
        for i, value in enumerate(("", "..", "a/b", "a\0b"))
    ),
    *(
        (f"{key}-{i}", {**DEFAULT, key: value})
        for key in ("proxy_name", "original_name")
        for i, value in enumerate(
            ("", "literal", "{stem}{stem}", "{stem}/x", "{stem}{x}", "{stem}}")
        )
    ),
    ("original-hash", {**DEFAULT, "original_name": "{stem}#"}),
    *(
        (f"name-{i}", {**DEFAULT, "name": value})
        for i, value in enumerate(("", "UPPER", "-start", "under_score", "a" * 41, "a\n"))
    ),
]


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(value, id=name)
        for name, value in (
            ("bad-json", "["),
            ("object", "{}"),
            ("null", "null"),
            ("string", '"rules"'),
            ("number", "1"),
            ("non-object", "[null]"),
            ("duplicate", json.dumps([DEFAULT, DEFAULT])),
            *((name, json.dumps([rule])) for name, rule in _BAD_RULES),
        )
    ],
)
def test_cam_t1_refusals(raw: str) -> None:
    from sutradhara.jobs.reconcilers.camera_proxy import (
        CameraProxyRulesError,
        load_camera_proxy_rules,
    )

    assert issubclass(CameraProxyRulesError, ValueError)
    with pytest.raises(CameraProxyRulesError, match=r"^SUTRADHARA_CAMERA_PROXY_RULES: "):
        load_camera_proxy_rules(raw)


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(
            json.dumps([DEFAULT]).replace('"name": "sony-sub"', '"name": NaN, "name": "sony-sub"'),
            id="NaN-repeated-key",
        ),
        pytest.param("[Infinity]", id="Infinity"),
        pytest.param("[-Infinity]", id="negative-Infinity"),
    ],
)
def test_cam_f1_non_json_constants(raw: str) -> None:
    """Reject non-JSON tokens before discarded repeated keys can hide them."""
    from sutradhara.jobs.reconcilers.camera_proxy import (
        CameraProxyRulesError,
        load_camera_proxy_rules,
    )

    with pytest.raises(
        CameraProxyRulesError,
        match=r"^SUTRADHARA_CAMERA_PROXY_RULES: expected a JSON array of rule objects$",
    ):
        load_camera_proxy_rules(raw)


def test_cam_f1_repeated_keys_remain_valid_json() -> None:
    from sutradhara.jobs.reconcilers.camera_proxy import load_camera_proxy_rules

    raw = json.dumps([DEFAULT]).replace('"name": "sony-sub"', '"name": "old", "name": "sony-sub"')
    assert tuple(dataclasses.asdict(rule) for rule in load_camera_proxy_rules(raw)) == (DEFAULT,)
