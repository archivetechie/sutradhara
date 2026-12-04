"""Camera-owned proxy rules for the derivation selection funnel.

``SUTRADHARA_CAMERA_PROXY_RULES`` is a JSON array of five-string rule objects.
Unset or empty uses ``sony-sub``: ``SUB/{stem}S##`` beside ``CLIP/{stem}``.
An empty array disables the rules. Folder and name layouts are configuration;
this shared loader also serves the site's installation check.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from functools import cache

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from sutradhara.catalog.models import AssetDerivation, IngestItem
from sutradhara.catalog.types import MediaKind
from sutradhara.intake import media_kind_for_path

_PREFIX = "SUTRADHARA_CAMERA_PROXY_RULES: "
_FIELDS = {"name", "proxy_folder", "proxy_name", "original_folder", "original_name"}
_MAX_LIKE_BASES = 32
_MAX_LIKE_PATTERN_BYTES = 1_000


@dataclass(frozen=True)
class CameraProxyRule:
    """One named camera layout, preserving the configured order and case."""

    name: str
    proxy_folder: str
    proxy_name: str
    original_folder: str
    original_name: str


class CameraProxyRulesError(ValueError):
    """The camera-rule setting does not conform to the shared configuration schema."""


_DEFAULT = (CameraProxyRule("sony-sub", "SUB", "{stem}S##", "CLIP", "{stem}"),)


def _reject_json_constant(value: str) -> None:
    """Reject the non-JSON numeric constants accepted by Python's decoder by default."""
    raise ValueError(f"non-JSON constant {value}")


@cache
def load_camera_proxy_rules(raw: str | None) -> tuple[CameraProxyRule, ...]:
    """Validate and parse once per distinct setting value; never read the environment here."""
    if raw is None or raw == "":
        return _DEFAULT
    try:
        value = json.loads(raw, parse_constant=_reject_json_constant)
    except (ValueError, RecursionError) as exc:
        raise CameraProxyRulesError(_PREFIX + "expected a JSON array of rule objects") from exc
    if not isinstance(value, list):
        raise CameraProxyRulesError(_PREFIX + "expected a JSON array of rule objects")
    rules: list[CameraProxyRule] = []
    names: set[str] = set()
    for index, obj in enumerate(value):
        if (
            not isinstance(obj, dict)
            or set(obj) != _FIELDS
            or not all(isinstance(field, str) for field in obj.values())
        ):
            raise CameraProxyRulesError(
                _PREFIX + f"rule {index} must have exactly the five string fields {sorted(_FIELDS)}"
            )
        rule = CameraProxyRule(**obj)
        if re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", rule.name) is None:
            raise CameraProxyRulesError(_PREFIX + f"rule {index} has an invalid name")
        if rule.name in names:
            raise CameraProxyRulesError(_PREFIX + f"duplicate name {rule.name!r}")
        names.add(rule.name)
        for field in ("proxy_folder", "original_folder"):
            folder = getattr(rule, field)
            if (
                not folder
                or folder == ".."
                or (folder == "." and field != "original_folder")
                or "/" in folder
                or "\0" in folder
            ):
                raise CameraProxyRulesError(_PREFIX + f"rule {rule.name!r}: invalid {field}")
        for field in ("proxy_name", "original_name"):
            template = getattr(rule, field)
            remainder = template.replace("{stem}", "")
            if (
                template.count("{stem}") != 1
                or "/" in template
                or "{" in remainder
                or "}" in remainder
                or (field == "original_name" and "#" in template)
            ):
                raise CameraProxyRulesError(_PREFIX + f"rule {rule.name!r}: invalid {field}")
        rules.append(rule)
    return tuple(rules)


@dataclass(frozen=True)
class _CameraProxyMatch:
    """One pure name match; original presence is a separate catalogue decision."""

    rule: CameraProxyRule
    ancestors: tuple[str, ...]
    received_folder: str
    original_base: str


@cache
def _proxy_pattern(template: str) -> re.Pattern[str]:
    """Compile literal template text, one nonempty stem, and ASCII digit slots."""
    expression = re.escape(template).replace(re.escape("{stem}"), "([^/]+)")
    return re.compile(expression.replace(r"\#", "[0-9]"))


def _matching_rules(path: str, rules: tuple[CameraProxyRule, ...]) -> tuple[_CameraProxyMatch, ...]:
    """Match a received path without normalising its ancestors or reading any catalogue."""
    parts = tuple(path.split("/"))
    if len(parts) < 2 or not rules:
        return ()
    folder = parts[-2]
    eligible = [rule for rule in rules if folder.casefold() == rule.proxy_folder.casefold()]
    if not eligible or media_kind_for_path(path) != MediaKind.VIDEO:
        return ()
    base = parts[-1].rsplit(".", 1)[0]
    matches = []
    for rule in eligible:
        match = _proxy_pattern(rule.proxy_name).fullmatch(base)
        if match is not None:
            matches.append(
                _CameraProxyMatch(
                    rule, parts[:-2], folder, rule.original_name.replace("{stem}", match[1])
                )
            )
    return tuple(matches)


def _original_base_pattern(base: str) -> str:
    """A LIKE superset of a received original base, with all wildcard text escaped."""
    escaped = base.replace("!", "!!").replace("%", "!%").replace("_", "!_")
    return f"%/{escaped}.%"


def _safe_original_base_patterns(bases: set[str]) -> tuple[str, ...] | None:
    """Use LIKE only within bounded SQL depth, pattern size and UTF-8 binding limits.

    None omits the entire optional LIKE filter; Python still checks all rules.
    These are query safety bounds, not restrictions on accepted configuration.
    """
    if len(bases) > _MAX_LIKE_BASES:
        return None
    patterns = []
    for base in sorted(bases):
        pattern = _original_base_pattern(base)
        try:
            encoded = pattern.encode("utf-8")
        except UnicodeEncodeError:
            return None
        if len(encoded) > _MAX_LIKE_PATTERN_BYTES:
            return None
        patterns.append(pattern)
    return tuple(patterns)


def _present_rules(
    session: Session,
    intake_id: str,
    matches: dict[int, tuple[int, tuple[_CameraProxyMatch, ...]]],
    *,
    minimum_size: int,
) -> dict[int, str]:
    """Read originals as columns once, independently of any profile reader's rows.

    The SQL is only a superset: Python compares received ancestors and bases
    exactly, folds only the configured sibling folder, and enforces size and
    distinctness per occurrence. Two indexes avoid rescanning the intake for
    every proxy and rule; neither index depends on an artifact class.
    For one occurrence, SQL always narrows size and, when safe, the possible
    original bases; many occurrences share the original intake-wide statement.
    """
    if not matches:
        return {}
    by_parent: dict[tuple[tuple[str, ...], str], list[tuple[int, int]]] = {}
    by_folder: dict[tuple[tuple[str, ...], str, str], list[tuple[int, int]]] = {}
    statement = select(IngestItem.id, IngestItem.as_received_path, IngestItem.size_bytes).where(
        IngestItem.intake_id == intake_id,
        IngestItem.size_bytes >= minimum_size,
        ~select(AssetDerivation.id)
        .where(AssetDerivation.derived_item_id == IngestItem.id)
        .correlate(IngestItem)
        .exists(),
    )
    if len(matches) == 1:
        proxy_size, candidates = next(iter(matches.values()))
        statement = statement.where(IngestItem.size_bytes > proxy_size)
        patterns = _safe_original_base_patterns(
            {candidate.original_base for candidate in candidates}
        )
        if patterns is not None:
            statement = statement.where(
                or_(
                    *(
                        IngestItem.as_received_path.ilike(pattern, escape="!")
                        for pattern in patterns
                    )
                )
            )
    rows = session.execute(statement)
    for item_id, path, size in rows:
        parts = tuple(path.split("/"))
        if parts[-1].startswith("._") or media_kind_for_path(path) != MediaKind.VIDEO:
            continue
        base = parts[-1].rsplit(".", 1)[0]
        by_parent.setdefault((parts[:-1], base), []).append((item_id, size))
        if len(parts) >= 2:
            by_folder.setdefault((parts[:-2], parts[-2].casefold(), base), []).append(
                (item_id, size)
            )
    skips: dict[int, str] = {}
    for proxy_id, (proxy_size, candidates) in matches.items():
        for candidate in candidates:
            if candidate.rule.original_folder == ".":
                originals = by_parent.get(
                    ((*candidate.ancestors, candidate.received_folder), candidate.original_base),
                    (),
                )
            else:
                originals = by_folder.get(
                    (
                        candidate.ancestors,
                        candidate.rule.original_folder.casefold(),
                        candidate.original_base,
                    ),
                    (),
                )
            if any(item_id != proxy_id and size > proxy_size for item_id, size in originals):
                skips[proxy_id] = candidate.rule.name
                break
    return skips
