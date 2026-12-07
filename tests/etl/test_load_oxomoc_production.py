import sys
from pathlib import Path
from typing import Any

import mongomock
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dags import load_oxomoc_colombia_production as sync  # noqa: E402


def test_collections_to_sync_skips_working_collections():
    names = [
        "dspace_car_records",
        "dspace_car_previous",
        "dspace_car_records__sync_tmp",
        "system.views",
        "dspace_car_identifiers",
    ]
    assert sync.collections_to_sync(names) == ["dspace_car_identifiers", "dspace_car_records"]


def test_shrinking_collections_blocks_lost_records_unless_allowed():
    # 24-nov: udem had been dropped locally while production kept 5,253 records.
    local = {"dspace_car_records": 7811, "dspace_udea_records": 49000}
    remote = {
        "dspace_car_records": 7811,
        "dspace_udem_records": 5253,
        "dspace_udea_records": 49812,
        "dspace_udem_identifiers": 5282,
    }

    assert sync.shrinking_collections(local, remote) == [
        ("dspace_udea_records", 49000, 49812),
        ("dspace_udem_records", 0, 5253),
    ]
    assert sync.shrinking_collections(local, remote, ["dspace_udem", "dspace_udea"]) == []


def test_changed_collections_include_missing_and_different_ones():
    names = ["a", "b", "c"]
    local = {"a": "1", "b": "2", "c": "3"}
    assert sync.changed_collections(names, local, {"a": "1", "b": "x"}) == ["b", "c"]


def test_copy_collection_replaces_target_through_temporary_collection():
    client: Any = mongomock.MongoClient()
    source, target = client.local_db, client.production_db
    source.dspace_car_records.insert_many(
        [{"_id": "oai:sie.car.gov.co:20.500.11786/40027", "version": "2025-02-25"}, {"_id": "b"}]
    )
    source.dspace_car_records.create_index([("version", 1)], name="version_1")
    target.dspace_car_records.insert_one(
        {"_id": "oai:sie.car.gov.co:20.500.11786/40027", "version": "2024-12-29"}
    )
    target.dspace_car_records__sync_tmp.insert_one({"_id": "leftover"})

    assert sync.copy_collection(source, target, "dspace_car_records", batch_size=1) == 2
    assert target.dspace_car_records.find_one({"_id": "oai:sie.car.gov.co:20.500.11786/40027"})[
        "version"
    ] == ("2025-02-25")
    assert target.dspace_car_records.count_documents({}) == 2
    assert "dspace_car_records__sync_tmp" not in target.list_collection_names()
    assert "version_1" in target.dspace_car_records.index_information()


def test_copy_collection_copies_empty_collections():
    client: Any = mongomock.MongoClient()
    source, target = client.local_db, client.production_db
    source.create_collection("dspace_aunar_records")
    target.dspace_aunar_records.insert_one({"_id": "old"})

    assert sync.copy_collection(source, target, "dspace_aunar_records") == 0
    assert target.dspace_aunar_records.count_documents({}) == 0


def test_build_ssh_config_verifies_both_hosts_and_uses_the_jump():
    config = sync.build_ssh_config(
        host="master.colav.co",
        user="airflow-sync",
        port=22,
        jump_host="colav.co",
        jump_user="airflow-sync",
        jump_port=22,
        key_path="/tmp/k/id_key",
        known_hosts_path="/tmp/k/known_hosts",
    )
    jump, production = config.split("Host production\n")
    assert "HostName colav.co" in jump and "HostName master.colav.co" in production
    assert "ProxyJump jump" in production and "ExitOnForwardFailure yes" in production
    for block in (jump, production):
        assert "StrictHostKeyChecking yes" in block
        assert "IdentityFile /tmp/k/id_key" in block
        assert "ForwardAgent no" in block


def test_production_tunnel_requires_key_known_hosts_and_jump():
    class Conn:
        conn_id = "ssh_oxomoc_production"
        host, login, port = "master.colav.co", "airflow-sync", 22
        extra_dejson = {"private_key": "x", "jump_host": "colav.co"}

    with pytest.raises(ValueError, match="known_hosts"), sync.production_tunnel(Conn()):
        pass


def test_sync_task_passes_typed_params(monkeypatch):
    seen: dict[str, Any] = {}
    monkeypatch.setattr(sync, "sync_to_production", lambda **kwargs: seen.update(kwargs) or {})
    sync.sync_task(
        {
            "mongo_conn_id": "mongodb_default",
            "mongo_db": "oxomoc_colombia",
            "ssh_conn_id": "ssh_oxomoc_production",
            "target_db": "oxomoc_colombia",
            "allow_shrink": None,
            "dry_run": False,
        }
    )
    assert seen["dry_run"] is False and seen["allow_shrink"] == []


def test_dspace_capture_triggers_the_copy_after_every_main_harvest():
    from dags.dspace_capture import dag

    trigger: Any = dag.get_task("trigger_load_oxomoc_colombia_production")
    harvests = {task_id for task_id in dag.task_ids if task_id.startswith("harvest_dspace_")}
    assert trigger.upstream_task_ids == harvests
    assert str(trigger.trigger_rule) in ("all_done", "TriggerRule.ALL_DONE")
    assert trigger.trigger_dag_id == sync.DAG_ID
