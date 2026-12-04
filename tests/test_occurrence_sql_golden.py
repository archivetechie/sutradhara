"""Pin coverage SQL, positional binds and values captured from unchanged f488e8e.

These expectations are embedded: the test needs neither Git nor order evidence.
"""

import json

from sqlalchemy import event
from sqlalchemy.orm import Session

from sutradhara import occurrence
from sutradhara.catalog.session import create_all, make_engine
from tests.test_occurrence_coverage import _copy, _intake, _item, _member
from tests.test_retention import _add_pool


def _capture():
    engine = make_engine("sqlite:///:memory:")
    create_all(engine)
    snapshots = {}

    def compiled(statement):
        value = statement.compile(dialect=engine.dialect)
        return {"sql": str(value), "positiontup": value.positiontup, "params": value.params}

    def before_execute(_conn, clause, _multiparams, _params, _options):
        if len(getattr(clause, "_group_by_clauses", ())):
            snapshots["grouped"] = compiled(clause)

    with Session(engine) as session:
        intake = _intake(session, "golden-delivery")
        pool = _add_pool(session, artifactclass="original", pool_id="golden-pool")
        item = _item(session, intake, "golden.mov", size=17)
        _copy(session, _member(session, item), pool)
        required = occurrence._required_pools(session, intake)
        snapshots["covering"] = compiled(occurrence._covering_query(required))
        event.listen(engine, "before_execute", before_execute)
        try:
            coverage = occurrence._occurrence_coverages(session, (intake,))
        finally:
            event.remove(engine, "before_execute", before_execute)
        assert coverage[intake.intake_id].verified.files == 1
    engine.dispose()
    return snapshots


GOLDEN = json.loads(r"""{
  "covering": {
    "sql": "WITH required_pools AS \n(SELECT json_extract(anon_1.value, ?) AS artifactclass, json_extract(anon_1.value, ?) AS pool_id, json_extract(anon_1.value, ?) AS backend_id \nFROM json_each(?) AS anon_1)\n SELECT copy.id \nFROM asset_locator JOIN copy ON copy.id = asset_locator.copy_id JOIN bundle ON bundle.id = asset_locator.bundle_id, ingest_item, required_pools \nWHERE asset_locator.logical_asset_hash = ingest_item.logical_asset_hash AND asset_locator.member_path = (ingest_item.intake_id || ? || CASE WHEN (json_type(ingest_item.metadata, ?) = ? AND json_extract(ingest_item.metadata, ?) != ?) THEN json_extract(ingest_item.metadata, ?) ELSE ingest_item.as_received_path END) AND (asset_locator.pool_id || ?) = required_pools.pool_id AND (copy.pool_id || ?) = required_pools.pool_id AND copy.backend_id + ? = required_pools.backend_id AND copy.bundle_id = asset_locator.bundle_id AND bundle.status = ? AND (EXISTS (SELECT bundle_member.id \nFROM bundle_member \nWHERE bundle_member.logical_asset_hash = ingest_item.logical_asset_hash AND bundle_member.bundle_id = asset_locator.bundle_id AND bundle_member.artifactclass = ingest_item.artifactclass AND bundle_member.member_path = (ingest_item.intake_id || ? || CASE WHEN (json_type(ingest_item.metadata, ?) = ? AND json_extract(ingest_item.metadata, ?) != ?) THEN json_extract(ingest_item.metadata, ?) ELSE ingest_item.as_received_path END))) AND copy.health = ? AND copy.deleted_at IS NULL AND copy.last_measured_digest IS NOT NULL AND copy.last_measured_digest = copy.integrity_hash",
    "positiontup": [
      "json_extract_1",
      "json_extract_2",
      "json_extract_3",
      "json_each_1",
      "param_1",
      "json_type_1",
      "json_type_2",
      "json_extract_4",
      "json_extract_5",
      "json_extract_4",
      "pool_id_1",
      "pool_id_2",
      "backend_id_1",
      "status_1",
      "param_1",
      "json_type_1",
      "json_type_2",
      "json_extract_4",
      "json_extract_5",
      "json_extract_4",
      "health_1"
    ],
    "params": {
      "json_extract_1": "$[0]",
      "json_extract_2": "$[1]",
      "json_extract_3": "$[2]",
      "json_each_1": "[[\"original\", \"golden-pool\", 1]]",
      "param_1": "/data/",
      "json_type_1": "$.stored_member_path",
      "json_type_2": "text",
      "json_extract_4": "$.stored_member_path",
      "json_extract_5": "",
      "pool_id_1": "",
      "pool_id_2": "",
      "backend_id_1": 0,
      "status_1": "sealed",
      "health_1": "ok"
    }
  },
  "grouped": {
    "sql": "WITH required_pools AS \n(SELECT json_extract(anon_5.value, ?) AS artifactclass, json_extract(anon_5.value, ?) AS pool_id, json_extract(anon_5.value, ?) AS backend_id \nFROM json_each(?) AS anon_5)\n SELECT anon_1.intake_id, anon_1.bucket, count(*) AS count_1, sum(anon_1.size_bytes) AS sum_1 \nFROM (SELECT ingest_item.intake_id AS intake_id, ingest_item.size_bytes AS size_bytes, CASE WHEN (EXISTS (SELECT bundle_member.id \nFROM bundle_member JOIN bundle ON bundle.id = bundle_member.bundle_id \nWHERE bundle_member.logical_asset_hash = ingest_item.logical_asset_hash AND (bundle_member.artifactclass || ?) = ingest_item.artifactclass AND bundle_member.member_path = (ingest_item.intake_id || ? || CASE WHEN (json_type(ingest_item.metadata, ?) = ? AND json_extract(ingest_item.metadata, ?) != ?) THEN json_extract(ingest_item.metadata, ?) ELSE ingest_item.as_received_path END) AND bundle.status = ? AND (EXISTS (SELECT ? AS anon_2 \nFROM json_each(bundle.review_summary, ?) AS anon_3 \nWHERE json_extract(anon_3.value, ?) = bundle_member.member_path AND json_extract(anon_3.value, ?) = bundle_member.artifactclass)))) THEN ? WHEN ((EXISTS (SELECT ? AS anon_4 \nFROM required_pools \nWHERE required_pools.artifactclass = ingest_item.artifactclass)) AND NOT (EXISTS (SELECT ? AS anon_4 \nFROM required_pools \nWHERE required_pools.artifactclass = ingest_item.artifactclass AND NOT (EXISTS (SELECT copy.id \nFROM asset_locator JOIN copy ON copy.id = asset_locator.copy_id JOIN bundle ON bundle.id = asset_locator.bundle_id \nWHERE asset_locator.logical_asset_hash = ingest_item.logical_asset_hash AND asset_locator.member_path = (ingest_item.intake_id || ? || CASE WHEN (json_type(ingest_item.metadata, ?) = ? AND json_extract(ingest_item.metadata, ?) != ?) THEN json_extract(ingest_item.metadata, ?) ELSE ingest_item.as_received_path END) AND (asset_locator.pool_id || ?) = required_pools.pool_id AND (copy.pool_id || ?) = required_pools.pool_id AND copy.backend_id + ? = required_pools.backend_id AND copy.bundle_id = asset_locator.bundle_id AND bundle.status = ? AND (EXISTS (SELECT bundle_member.id \nFROM bundle_member \nWHERE bundle_member.logical_asset_hash = ingest_item.logical_asset_hash AND bundle_member.bundle_id = asset_locator.bundle_id AND bundle_member.artifactclass = ingest_item.artifactclass AND bundle_member.member_path = (ingest_item.intake_id || ? || CASE WHEN (json_type(ingest_item.metadata, ?) = ? AND json_extract(ingest_item.metadata, ?) != ?) THEN json_extract(ingest_item.metadata, ?) ELSE ingest_item.as_received_path END))) AND copy.health = ? AND copy.deleted_at IS NULL AND copy.last_measured_digest IS NOT NULL AND copy.last_measured_digest = copy.integrity_hash))))) THEN ? WHEN (EXISTS (SELECT bundle_member.id \nFROM bundle_member JOIN bundle ON bundle.id = bundle_member.bundle_id \nWHERE bundle_member.logical_asset_hash = ingest_item.logical_asset_hash AND (bundle_member.artifactclass || ?) = ingest_item.artifactclass AND bundle_member.member_path = (ingest_item.intake_id || ? || CASE WHEN (json_type(ingest_item.metadata, ?) = ? AND json_extract(ingest_item.metadata, ?) != ?) THEN json_extract(ingest_item.metadata, ?) ELSE ingest_item.as_received_path END) AND (bundle.status NOT IN (__[POSTCOMPILE_status_3])))) THEN ? ELSE ? END AS bucket \nFROM ingest_item \nWHERE ingest_item.intake_id IN (__[POSTCOMPILE_intake_id_1]) AND NOT (EXISTS (SELECT asset_derivation.id \nFROM asset_derivation \nWHERE asset_derivation.derived_item_id = ingest_item.id))) AS anon_1 GROUP BY anon_1.intake_id, anon_1.bucket",
    "positiontup": [
      "json_extract_5",
      "json_extract_6",
      "json_extract_7",
      "json_each_2",
      "artifactclass_1",
      "param_1",
      "json_type_1",
      "json_type_2",
      "json_extract_1",
      "json_extract_2",
      "json_extract_1",
      "status_1",
      "param_2",
      "json_each_1",
      "json_extract_3",
      "json_extract_4",
      "param_3",
      "param_4",
      "param_4",
      "param_5",
      "json_type_3",
      "json_type_4",
      "json_extract_8",
      "json_extract_9",
      "json_extract_8",
      "pool_id_1",
      "pool_id_2",
      "backend_id_1",
      "status_2",
      "param_5",
      "json_type_3",
      "json_type_4",
      "json_extract_8",
      "json_extract_9",
      "json_extract_8",
      "health_1",
      "param_6",
      "artifactclass_1",
      "param_1",
      "json_type_1",
      "json_type_2",
      "json_extract_1",
      "json_extract_2",
      "json_extract_1",
      "status_3",
      "param_7",
      "param_8",
      "intake_id_1"
    ],
    "params": {
      "artifactclass_1": "",
      "param_1": "/data/",
      "json_type_1": "$.stored_member_path",
      "json_type_2": "text",
      "json_extract_1": "$.stored_member_path",
      "json_extract_2": "",
      "status_1": "held",
      "param_2": 1,
      "json_each_1": "$.quarantined_members",
      "json_extract_3": "$.member_path",
      "json_extract_4": "$.artifactclass",
      "param_3": "quarantined",
      "param_4": 1,
      "json_extract_5": "$[0]",
      "json_extract_6": "$[1]",
      "json_extract_7": "$[2]",
      "json_each_2": "[[\"original\", \"golden-pool\", 1]]",
      "param_5": "/data/",
      "json_type_3": "$.stored_member_path",
      "json_type_4": "text",
      "json_extract_8": "$.stored_member_path",
      "json_extract_9": "",
      "pool_id_1": "",
      "pool_id_2": "",
      "backend_id_1": 0,
      "status_2": "sealed",
      "health_1": "ok",
      "param_6": "verified",
      "status_3": [
        "void",
        "aborted"
      ],
      "param_7": "enqueued",
      "param_8": "not_enqueued",
      "intake_id_1": [
        "golden-delivery"
      ]
    }
  }
}""")


def test_occurrence_sql_golden() -> None:
    actual = _capture()
    assert actual.keys() == GOLDEN.keys()
    for name in GOLDEN:
        assert actual[name]["sql"] == GOLDEN[name]["sql"], name
        assert actual[name]["positiontup"] == GOLDEN[name]["positiontup"], name
        assert actual[name]["params"] == GOLDEN[name]["params"], name
