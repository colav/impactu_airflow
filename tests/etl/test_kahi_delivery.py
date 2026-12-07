import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import mongomock
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from load.kahi_delivery import dehydration as dh  # noqa: E402
from load.kahi_delivery import packaging as pk  # noqa: E402
from load.kahi_delivery import quality_metrics as qm  # noqa: E402

# --- names -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_db", "reference", "expected"),
    [
        ("kahi_dev_092026_2", date(2026, 9, 28), "kahi_dev_W04092026_DH"),
        ("kahi_dev_112026", date(2026, 11, 23), "kahi_dev_W04112026_DH"),
        ("kahi_dev_W04112026_DH", date(2026, 12, 1), "kahi_dev_W01122026_DH"),
        ("kahi_custom", date(2026, 12, 31), "kahi_custom_W05122026_DH"),
    ],
)
def test_default_target_name(source_db, reference, expected):
    assert dh.default_target_name(source_db, reference) == expected


def test_default_target_name_rejects_bad_week():
    with pytest.raises(ValueError):
        dh.default_target_name("kahi_dev_112026", date(2026, 11, 23), 6)


def test_validate_names_requires_three_different_databases():
    with pytest.raises(ValueError):
        dh.validate_names("kahi_dev_112026", "kahi_dev_112026", "kahi_dev_W04112026_DH")
    dh.validate_names("kahi_dev_112026", "kahi_calculations_dev_112026", "kahi_dev_W04112026_DH")


def test_stage_dir_follows_the_release_month():
    assert pk.stage_dir_for(date(2026, 11, 23)) == "run_11_2026"


# --- dehydration -----------------------------------------------------------------------


def test_snapshot_fails_on_missing_collections():
    db: Any = mongomock.MongoClient().kahi_dev_112026
    db.works.insert_one({"_id": 1})
    with pytest.raises(RuntimeError, match="Missing collections"):
        dh.collection_snapshot(db, ("works", "person"))
    assert dh.collection_snapshot(db, ("works",)) == {"works": {"documents": 1, "indexes": 1}}


def test_unpublished_collections_leave_out_staging():
    db: Any = mongomock.MongoClient().kahi_calculations_dev_112026
    for name in ("affiliations", "person", "person_topics_tmp", "person_topics_runs"):
        db[name].insert_one({"_id": 1})
    assert dh.unpublished_collections(db, dh.CALCULATIONS_COLLECTIONS_TO_PUBLISH) == [
        "person_topics_runs",
        "person_topics_tmp",
    ]


def test_person_stages_remove_identity_documents_and_anonymize():
    stages = dh.dehydration_stages("person")
    assert stages[0]["$set"]["related_works"] == []
    identity_filter = stages[0]["$set"]["external_ids"]["$cond"][1]["$filter"]["cond"]
    assert "Cédula de Ciudadanía" in identity_filter["$not"][0]["$in"][1]
    assert stages[1]["$set"]["marital_status"] is None
    assert dh.dehydration_stages("subjects") == []
    assert "authors" in dh.dehydration_stages("works")[0]["$set"]


def _person_target(**person: Any) -> tuple[Any, Any, dict[str, Any]]:
    client: Any = mongomock.MongoClient()
    source, target = client.kahi_dev_112026, client.kahi_dev_W04112026_DH
    doc = {"_id": "0001802676", "related_works": [], **person}
    source.person.insert_one(dict(doc))
    target.person.insert_one(dict(doc))
    return source, target, {"person": {"documents": 1, "indexes": 1}}


def test_verify_copy_accepts_a_clean_person():
    source, target, snapshot = _person_target(
        external_ids=[
            {"source": "scienti", "provenance": "scienti", "id": {"COD_RH": "0001802676"}}
        ],
        birthplace={"country": "Colombia"},
        marital_status=None,
    )
    dh.verify_copy(source, target, snapshot)


@pytest.mark.parametrize(
    ("person", "message"),
    [
        (
            {"external_ids": [{"source": "Cédula de Ciudadanía", "id": "71000000"}]},
            "identity documents",
        ),
        ({"birthplace": {"country": "Colombia", "city": "Medellín"}}, "birthplace"),
        ({"marital_status": "Casado"}, "marital status"),
    ],
)
def test_verify_copy_rejects_personal_data(person, message):
    source, target, snapshot = _person_target(**person)
    with pytest.raises(RuntimeError, match=message):
        dh.verify_copy(source, target, snapshot)


def test_verify_copy_rejects_count_mismatch():
    source, target, snapshot = _person_target()
    target.person.insert_one({"_id": "extra", "related_works": []})
    with pytest.raises(RuntimeError, match="Count mismatch"):
        dh.verify_copy(source, target, snapshot)


# --- quality metrics -------------------------------------------------------------------


def test_build_provenance_counts_exact_and_subset_combinations():
    raw = [
        {"_id": ["openalex", "scienti"], "count": 3},
        {"_id": ["scienti", "openalex"], "count": 2},  # $setIntersection order is unspecified
        {"_id": ["openalex"], "count": 4},
        {"_id": [], "count": 1},
    ]
    result = qm.build_provenance(raw, ("openalex", "scienti"))
    assert result["exclusive_intersection"] == {"openalex_scienti": 5, "openalex": 4, "none": 1}
    assert result["intersection"] == {"openalex": 9, "scienti": 5, "openalex_scienti": 5}


def test_prepare_backfill_keeps_history_position_and_news_count():
    recomputed = {"db_update": 1790716409, "computed_at": 1796241687, "news_count": None}
    existing = {"db_update": 1790716409, "computed_at": 1790777130, "news_count": 26869}
    assert qm.prepare_backfill(recomputed, existing) == {
        "db_update": 1790716409,
        "computed_at": 1790777130,
        "news_count": 26869,
    }
    with pytest.raises(RuntimeError, match="no record"):
        qm.prepare_backfill(recomputed, None)


def test_store_quality_metrics_upserts_by_release():
    impactu: Any = mongomock.MongoClient().impactu
    doc: dict[str, Any] = {key: {} for key in qm.REQUIRED_KEYS}
    doc |= {"db_update": 1795194163, "computed_at": 1}
    qm.store_quality_metrics(impactu, doc)
    qm.store_quality_metrics(impactu, doc | {"computed_at": 2})
    assert impactu.quality_metrics.count_documents({}) == 1
    assert impactu.quality_metrics.find_one()["computed_at"] == 2
    with pytest.raises(ValueError, match="without"):
        qm.store_quality_metrics(impactu, {"db_update": 1})


def test_last_db_update_is_the_latest_log_time():
    db: Any = mongomock.MongoClient().kahi_dev_112026
    assert qm.last_db_update(db) == 0
    db.log.insert_many(
        [
            {"_id": "openalex_works", "time": 1795000000},
            {"_id": "impactu_postcalculations", "time": 1795194163},
        ]
    )
    assert qm.last_db_update(db) == 1795194163


# --- packaging -------------------------------------------------------------------------


def test_mongo_uri_without_database_keeps_options():
    uri = "mongodb://user:p%40ss@host.docker.internal:27017/institutional_data?authSource=admin"
    assert (
        pk.mongo_uri_without_database(uri)
        == "mongodb://user:p%40ss@host.docker.internal:27017/?authSource=admin"
    )


def test_mongodump_command_excludes_unpublished_collections(tmp_path):
    archive = tmp_path / "kahi_calculations_dev_112026.archive.gz"
    command = pk.mongodump_command(
        "/usr/bin/mongodump",
        "/tmp/x/mongodump.yaml",
        "kahi_calculations_dev_112026",
        archive,
        ["person_topics_runs", "person_topics_tmp"],
    )
    assert command[:4] == [
        "/usr/bin/mongodump",
        "--config=/tmp/x/mongodump.yaml",
        "--db",
        "kahi_calculations_dev_112026",
    ]
    assert command[-4:] == [
        "--excludeCollection",
        "person_topics_runs",
        "--excludeCollection",
        "person_topics_tmp",
    ]
    assert not any("mongodb://" in part for part in command)


def test_write_checksums_uses_sha256sum_format(tmp_path):
    archive = tmp_path / "kahi_dev_W04112026_DH.archive.gz"
    archive.write_bytes(b"kahi")
    checksums = pk.write_checksums(tmp_path, [archive])
    digest = "56fcba3b7367e167cae8128edab6db8ed99914beede5b1dc17ca9faab490161e"
    assert checksums == {archive.name: digest}
    assert (tmp_path / "SHA256SUMS").read_text() == f"{digest}  {archive.name}\n"


def test_rsync_copies_the_directory_into_the_stage_subdirectory(tmp_path):
    delivery = tmp_path / "kahi_dev_W04112026_DH_delivery_20261120_141337"
    copy = pk.rsync_command("/tmp/s/ssh_config", delivery, "run_11_2026")
    assert copy[-2:] == [str(delivery), "stage:run_11_2026/"]
    assert "--partial" in copy and "--delete" not in copy
    verify = pk.rsync_command("/tmp/s/ssh_config", delivery, "/run_11_2026/", verify=True)
    assert {"--checksum", "--dry-run", "--itemize-changes"} <= set(verify)
    assert verify[-1] == "stage:run_11_2026/"


def test_differing_files_ignores_directory_lines():
    output = (
        ".d..t...... kahi_dev_W04112026_DH_delivery_20261120_141337/\n"
        ">fc.t...... kahi_dev_W04112026_DH_delivery_20261120_141337/SHA256SUMS\n"
        "<f+++++++++ kahi_dev_W04112026_DH_delivery_20261120_141337/manifest.json\n"
    )
    assert pk.differing_files(output) == [
        "kahi_dev_W04112026_DH_delivery_20261120_141337/SHA256SUMS",
        "kahi_dev_W04112026_DH_delivery_20261120_141337/manifest.json",
    ]
    assert pk.differing_files("") == []


def test_stage_ssh_config_verifies_host_keys_and_removes_the_key():
    conn = SimpleNamespace(
        conn_id="ssh_kahi_stage_dev",
        host="colav.co",
        login="airflow-stage",
        port=None,
        extra_dejson={"private_key": "KEY", "known_hosts": "colav.co ssh-ed25519 AAAA"},
    )
    with pk.stage_ssh_config(conn) as config_path:
        config = Path(config_path).read_text()
        key_path = Path(config_path).parent / "id_key"
        assert key_path.read_text() == "KEY\n"
        assert oct(key_path.stat().st_mode & 0o777) == "0o600"
    assert "StrictHostKeyChecking yes" in config and "User airflow-stage" in config
    assert not key_path.exists()


def test_stage_ssh_config_requires_key_and_known_hosts():
    conn = SimpleNamespace(conn_id="ssh_kahi_stage_dev", extra_dejson={"private_key": "KEY"})
    with pytest.raises(ValueError, match="known_hosts"), pk.stage_ssh_config(conn):
        pass


def test_manifest_records_quality_metrics_and_stage():
    manifest = pk.build_manifest(
        started_at="2026-11-20T13:53:12-05:00",
        finished_at="2026-11-20T14:40:00-05:00",
        source_db="kahi_dev_112026",
        target_db="kahi_dev_W04112026_DH",
        calculations_db="kahi_calculations_dev_112026",
        snapshot={},
        calculations_snapshot={},
        calculations_unpublished=["person_topics_runs"],
        transformation={},
        archives={},
        quality_metrics={"db_update": 1795194163, "computed_at": 1796237260},
        stage="run_11_2026/kahi_dev_W04112026_DH_delivery_20261120_141337",
    )
    assert manifest["quality_metrics"] == {
        "file": "quality_metrics.json",
        "computed_on": "kahi_dev_W04112026_DH",
        "db_update": 1795194163,
        "computed_at": 1796237260,
    }
    assert manifest["stage"].startswith("run_11_2026/")
