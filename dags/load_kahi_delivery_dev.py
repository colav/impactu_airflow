"""Package a Kahi release for dev and send it to the stage directory of colav.co.

Steps, triggered by hand once a release (``kahi_dev_<MMYYYY>``) and its calculations
database are final:

1. ``plan``: check the databases and collections, and fix the names of the dehydrated copy
   (``kahi_dev_W<week><MMYYYY>_DH``), the delivery directory and the stage directory.
2. ``stop_if_dry_run``: with ``dry_run`` the run ends after logging the plan.
3. ``dehydrate``: copy the delivery collections without personal data and verify them
   (``load.kahi_delivery.dehydration``).
4. ``quality_metrics``: metrics of the dehydrated copy, which is exactly what dev serves,
   into ``quality_metrics.json``. Publishing them in ``impactu.quality_metrics`` is a
   separate step, once the release is restored on the server
   (``python -m load.kahi_delivery.quality_metrics publish``).
5. ``package``: gzipped mongodump archives of the copy and of the published calculations
   collections, ``SHA256SUMS`` and ``manifest.json``.
6. ``transfer``: rsync to ``<stage root>/<stage_dir>/`` and checksum comparison.

The SSH connection (``ssh_conn_id``) holds ``host`` / ``login`` (e.g. ``colav.co`` /
``airflow-stage``), optional ``port``, ``extra.private_key`` and ``extra.known_hosts``. The
account's key may only run ``rrsync -no-del`` on the stage root
(``scripts/setup_airflow_stage_account.sh``).
"""

from __future__ import annotations

import logging
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import Param

from config.notifications import completion_callbacks

DAG_ID = "load_kahi_delivery_dev"


def _client(mongo_conn_id: str) -> Any:
    from airflow.providers.mongo.hooks.mongo import MongoHook

    return MongoHook(mongo_conn_id).get_conn()


def _mongo_uri(mongo_conn_id: str) -> str:
    """URI for mongodump: the hook passes ``extra`` options to MongoClient, not in its URI."""
    from urllib.parse import urlencode

    from airflow.providers.mongo.hooks.mongo import MongoHook

    hook = MongoHook(mongo_conn_id)
    options = {k: v for k, v in hook.extras.items() if not isinstance(v, dict)}
    return f"{hook.uri}?{urlencode(options)}" if options else str(hook.uri)


def plan_task(params: dict[str, Any]) -> dict[str, Any]:
    """Validate the inputs and fix every name of the run (returned through XCom)."""
    from airflow.exceptions import AirflowFailException

    from load.kahi_delivery import dehydration as dh
    from load.kahi_delivery.packaging import stage_dir_for

    log = logging.getLogger(__name__)
    reference_date = (
        date.fromisoformat(params["reference_date"]) if params["reference_date"] else date.today()
    )
    source_db, calculations_db = params["source_db"], params["calculations_db"]
    target_db = params["target_db"] or dh.default_target_name(
        source_db, reference_date, params["release_week"] or None
    )
    dh.validate_names(source_db, calculations_db, target_db)

    client = _client(params["mongo_conn_id"])
    databases = set(client.list_database_names())
    missing = [name for name in (source_db, calculations_db) if name not in databases]
    if missing:
        raise AirflowFailException(f"Databases not found: {missing}")
    target_existed = target_db in databases
    if target_existed and not params["drop_target"]:
        raise AirflowFailException(
            f"{target_db} already exists; rerun with drop_target to replace it"
        )
    if not shutil.which("mongodump"):
        raise AirflowFailException("mongodump is not installed in the worker image")

    snapshot = dh.collection_snapshot(client[source_db], dh.COLLECTIONS_TO_COPY)
    calculations_snapshot = dh.collection_snapshot(
        client[calculations_db], dh.CALCULATIONS_COLLECTIONS_TO_PUBLISH
    )
    delivery_root = Path(params["delivery_root"])
    delivery_root.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now().astimezone()
    plan = {
        "source_db": source_db,
        "calculations_db": calculations_db,
        "target_db": target_db,
        "target_existed": target_existed,
        "reference_date": reference_date.isoformat(),
        "snapshot": snapshot,
        "calculations_snapshot": calculations_snapshot,
        "calculations_unpublished": dh.unpublished_collections(
            client[calculations_db], dh.CALCULATIONS_COLLECTIONS_TO_PUBLISH
        ),
        "delivery_dir": str(delivery_root / f"{target_db}_delivery_{started_at:%Y%m%d_%H%M%S}"),
        "stage_dir": params["stage_dir"] or stage_dir_for(reference_date),
        "started_at": started_at.isoformat(),
    }
    free_gb = shutil.disk_usage(delivery_root).free / 1024**3
    log.info("Plan: %s", {k: v for k, v in plan.items() if "snapshot" not in k})
    for name, values in snapshot.items():
        log.info("%s.%s: %d documents", source_db, name, values["documents"])
    log.info("Free space in %s: %.0f GB", delivery_root, free_gb)
    return plan


def continue_unless_dry_run(params: dict[str, Any]) -> bool:
    return not params["dry_run"]


def dehydrate_task(params: dict[str, Any], ti: Any) -> None:
    """Create and verify the dehydrated copy.

    A copy left by a previous try of this run is replaced; one that existed before the
    run is only replaced with ``drop_target`` (checked by ``plan``).
    """
    from load.kahi_delivery import dehydration as dh

    plan = ti.xcom_pull(task_ids="plan")
    client = _client(params["mongo_conn_id"])
    target_db = plan["target_db"]
    if target_db in client.list_database_names():
        logging.getLogger(__name__).info("Dropping %s before copying", target_db)
        client.drop_database(target_db)
    source, target = client[plan["source_db"]], client[target_db]
    dh.copy_collections(source, target, plan["snapshot"])
    dh.copy_indexes(source, target, tuple(plan["snapshot"]))
    dh.verify_copy(source, target, plan["snapshot"])


def quality_metrics_task(params: dict[str, Any], ti: Any) -> dict[str, Any] | None:
    """Write ``quality_metrics.json`` of the dehydrated copy in the delivery directory."""
    from load.kahi_delivery.packaging import QUALITY_METRICS_FILE
    from load.kahi_delivery.quality_metrics import compute_quality_metrics, write_quality_metrics

    if params["skip_quality_metrics"]:
        return None
    plan = ti.xcom_pull(task_ids="plan")
    delivery_dir = Path(plan["delivery_dir"])
    delivery_dir.mkdir(parents=True, exist_ok=True)
    doc = compute_quality_metrics(_client(params["mongo_conn_id"])[plan["target_db"]])
    write_quality_metrics(doc, delivery_dir / QUALITY_METRICS_FILE)
    return {"db_update": doc["db_update"], "computed_at": doc["computed_at"]}


def package_task(params: dict[str, Any], ti: Any) -> dict[str, Any]:
    """Archives, ``SHA256SUMS`` and ``manifest.json`` of the delivery."""
    from load.kahi_delivery import dehydration as dh
    from load.kahi_delivery import packaging as pk

    plan = ti.xcom_pull(task_ids="plan")
    delivery_dir = Path(plan["delivery_dir"])
    delivery_dir.mkdir(parents=True, exist_ok=True)
    client = _client(params["mongo_conn_id"])
    uri = _mongo_uri(params["mongo_conn_id"])
    target_db, calculations_db = plan["target_db"], plan["calculations_db"]
    excluded = {
        target_db: dh.unpublished_collections(client[target_db], tuple(plan["snapshot"])),
        calculations_db: plan["calculations_unpublished"],
    }
    archives = []
    for db_name in (target_db, calculations_db):
        archive = delivery_dir / f"{db_name}.archive.gz"
        pk.dump_database(uri, db_name, archive, excluded[db_name])
        archives.append(archive)
    checksums = pk.write_checksums(delivery_dir, archives)
    manifest = pk.build_manifest(
        started_at=plan["started_at"],
        finished_at=datetime.now().astimezone().isoformat(),
        source_db=plan["source_db"],
        target_db=target_db,
        calculations_db=calculations_db,
        snapshot=plan["snapshot"],
        calculations_snapshot=plan["calculations_snapshot"],
        calculations_unpublished=plan["calculations_unpublished"],
        transformation={
            "person.related_works": [],
            "person_anonymization": dh.PERSON_ANONYMIZATION,
            "identity_documents_removed": {
                "sources": list(dh.IDENTITY_DOCUMENT_SOURCES),
                "from": ["person.external_ids"]
                + [f"{name}.authors.external_ids" for name in dh.AUTHOR_COLLECTIONS],
            },
        },
        archives={
            a.name: {"bytes": a.stat().st_size, "sha256": checksums[a.name]} for a in archives
        },
        quality_metrics=ti.xcom_pull(task_ids="quality_metrics"),
        stage=f"{plan['stage_dir']}/{delivery_dir.name}",
    )
    pk.write_json(delivery_dir / "manifest.json", manifest)
    sizes = {a.name: f"{a.stat().st_size / 1024**3:.2f} GB" for a in archives}
    logging.getLogger(__name__).info("Delivery %s ready: %s", delivery_dir, sizes)
    return sizes


def transfer_task(params: dict[str, Any], ti: Any) -> str:
    """rsync the delivery to the stage host and verify it by checksum."""
    from airflow.sdk import BaseHook

    from load.kahi_delivery.packaging import transfer_delivery

    plan = ti.xcom_pull(task_ids="plan")
    conn = BaseHook.get_connection(params["ssh_conn_id"])
    delivery_dir = Path(plan["delivery_dir"])
    transfer_delivery(conn, delivery_dir, plan["stage_dir"])
    return f"{conn.host}:{plan['stage_dir']}/{delivery_dir.name}"


default_args = {
    "owner": "impactu",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(hours=1),
}


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Dehydrate a Kahi release, compute its quality metrics, package it and stage it",
    schedule=None,
    max_active_runs=1,
    catchup=False,
    is_paused_upon_creation=True,
    params={
        "source_db": Param("", type="string", minLength=1, description="e.g. kahi_dev_112026"),
        "calculations_db": Param(
            "", type="string", minLength=1, description="e.g. kahi_calculations_dev_112026"
        ),
        "reference_date": Param(
            "",
            type="string",
            description="YYYY-MM-DD for the copy and stage names; empty means today",
        ),
        "release_week": Param(
            0, type="integer", minimum=0, maximum=5, description="0 derives it from the date"
        ),
        "target_db": Param(
            "", type="string", description="Empty derives kahi_dev_W<ww><mmyyyy>_DH"
        ),
        "drop_target": Param(False, type="boolean", description="Replace an existing copy"),
        "skip_quality_metrics": Param(False, type="boolean"),
        "delivery_root": Param("/opt/airflow/data/kahi_delivery", type="string"),
        "stage_dir": Param("", type="string", description="Empty means run_<MM>_<YYYY>"),
        "mongo_conn_id": Param("mongodb_default", type="string"),
        "ssh_conn_id": Param("ssh_kahi_stage_dev", type="string"),
        "dry_run": Param(False, type="boolean", description="Only validate and log the plan"),
    },
    **completion_callbacks(),
) as dag:
    plan = PythonOperator(task_id="plan", python_callable=plan_task, retries=0)
    gate = ShortCircuitOperator(task_id="stop_if_dry_run", python_callable=continue_unless_dry_run)
    dehydrate = PythonOperator(task_id="dehydrate", python_callable=dehydrate_task)
    metrics = PythonOperator(task_id="quality_metrics", python_callable=quality_metrics_task)
    package = PythonOperator(task_id="package", python_callable=package_task)
    transfer = PythonOperator(task_id="transfer", python_callable=transfer_task)
    plan >> gate >> dehydrate >> metrics >> package >> transfer
