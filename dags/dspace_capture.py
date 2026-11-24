from __future__ import annotations

import contextlib
import functools
import importlib.util
import logging
import os
import sys
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.providers.standard.operators.python import PythonOperator

from config.notifications import completion_callbacks

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "oxomoc_colombia_config.py")


def load_config(path: str = CONFIG_PATH) -> dict:
    spec = importlib.util.spec_from_file_location("oxomoc_config", path)
    if spec is None or spec.loader is None:
        raise FileNotFoundError(f"Cannot load config module from {path}")

    cfg = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cfg)
    return getattr(cfg, "endpoints", {}) or {}


IDENTITY_FIELDS = ("ror", "openalex_source")


def persist_repository_identity(
    client, mongo_db: str, endpoint_name: str, cfg: dict[str, Any]
) -> int:
    """Persist the configured repository metadata (ROR, OpenAlex source) in its
    Oxomoc identity document; Kahi reads it from there."""
    values = {field: str(cfg.get(field) or "").strip() for field in IDENTITY_FIELDS if field in cfg}
    if not values:
        return 0
    result = client[mongo_db][f"{endpoint_name}_identity"].update_one({}, {"$set": values})
    return int(result.matched_count)


def persist_repository_ror(client, mongo_db: str, endpoint_name: str, ror: str | None) -> int:
    """Persist the configured repository ROR in its Oxomoc identity document."""
    return persist_repository_identity(client, mongo_db, endpoint_name, {"ror": ror})


USER_AGENT = "ImpactU-CoLaV/1.0 (+https://impactu.colav.co)"


def set_oai_user_agent(user_agent: str = USER_AGENT) -> None:
    """Identify the harvester in every OAI-PMH request; pyoai hardcodes "pyoai"."""
    from oaipmh import client as oai_client  # type: ignore[import-untyped]

    current = oai_client.retrieveFromUrlWaiting
    if getattr(current, "_colav_user_agent", None) == user_agent:
        return
    original = getattr(current, "__wrapped__", current)

    @functools.wraps(original)
    def retrieve(request, *args, **kwargs):
        request.add_header("User-Agent", user_agent)
        return original(request, *args, **kwargs)

    setattr(retrieve, "_colav_user_agent", user_agent)  # noqa: B010
    oai_client.retrieveFromUrlWaiting = retrieve


def ensure_oxomoc_import():
    try:
        import oxomoc  # noqa: F401
    except Exception:
        # try to load local ../Oxomoc if present
        repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        oxomoc_path = os.path.abspath(os.path.join(repo_root, "..", "Oxomoc"))
        if os.path.isdir(oxomoc_path):
            sys.path.insert(0, oxomoc_path)
        else:
            # also try an egg-style package path
            sys.path.insert(0, os.path.abspath(os.path.join(repo_root, "..")))

    # Monkeypatch lxml XPathElementEvaluator.evaluate if missing (compatibility across lxml versions)
    try:
        from lxml import etree as _etree

        if not hasattr(_etree.XPathElementEvaluator, "evaluate"):

            def _evaluate(self, expr, **kwargs):
                return self.xpath(expr, **kwargs)

            _etree.XPathElementEvaluator.evaluate = _evaluate
    except Exception:
        # best-effort: ignore if lxml not available yet
        pass

    with contextlib.suppress(ImportError):
        set_oai_user_agent()


def resolve_mongo(
    mongo_conn_id: str | None, mongodb_uri: str | None, mongo_db: str | None
) -> tuple[str | None, str | None]:
    """Resolve the MongoDB URI and database from the Airflow connection when not given."""
    if not mongo_conn_id or (mongodb_uri is not None and mongo_db is not None):
        return mongodb_uri, mongo_db

    hook = MongoHook(mongo_conn_id=mongo_conn_id)
    # hook.connection exposes the Airflow Connection
    conn = getattr(hook, "connection", None)
    uri = None
    try:
        if conn and hasattr(conn, "get_uri"):
            uri = conn.get_uri()
    except Exception:
        uri = None

    # Normalize common alternate schemes to what pymongo expects
    if isinstance(uri, str):
        if uri.startswith("mongo+srv://"):
            uri = uri.replace("mongo+srv://", "mongodb+srv://", 1)
        elif uri.startswith("mongo://"):
            uri = uri.replace("mongo://", "mongodb://", 1)

    # If URI not available, build from host/port/login/password/schema
    if not uri and conn:
        host = getattr(conn, "host", None)
        port = getattr(conn, "port", None)
        login = getattr(conn, "login", None)
        password = getattr(conn, "password", None)
        schema = getattr(conn, "schema", None)
        if host:
            creds = (f"{login}:{password}@" if password else f"{login}@") if login else ""
            uri = f"mongodb://{creds}{host}"
            if port:
                uri += f":{port}"
            if schema:
                uri += f"/{schema}"

    # Fallback to existing mongodb_uri value (may be None)
    mongodb_uri = uri or mongodb_uri

    if mongo_db is None:
        mongo_db = getattr(conn, "schema", None)
        if not mongo_db:
            raise ValueError(
                "MongoDB database not provided. Set `mongo_db` in the DAG op_kwargs or connection schema."
            )
    return mongodb_uri, mongo_db


def preflight_endpoint(url: str, metadata_prefix: str) -> None:
    """Fail loudly when the OAI-PMH endpoint cannot be harvested.

    Oxomoc prints these errors and returns normally, which left the Airflow task green
    while nothing was harvested.
    """
    ensure_oxomoc_import()
    from oaipmh.client import Client  # type: ignore[import-untyped]

    client = Client(url, force_http_get=True)
    try:
        client.identify()
    except Exception as err:
        raise RuntimeError(f"OAI-PMH Identify failed for {url}: {err!r}") from err
    try:
        formats = [fmt[0] for fmt in client.listMetadataFormats()]
    except Exception as err:
        raise RuntimeError(f"OAI-PMH ListMetadataFormats failed for {url}: {err!r}") from err
    if metadata_prefix not in formats:
        raise RuntimeError(
            f"metadataPrefix {metadata_prefix!r} is not offered by {url} (offered: {formats})"
        )


# GetRecord failures worth retrying in the next run: network errors, throttling and server
# errors. Oxomoc marks a failed record as downloaded, so without this it is never retried.
RETRYABLE_ERROR_PATTERN = (
    r"Connection reset|timed out|Remote end closed|UNEXPECTED_EOF|Waited too often"
    r"|Temporary failure|HTTP Error (403|429|5\d\d)"
)


def requeue_retryable_errors(db: Any, endpoint_name: str) -> int:
    """Mark records whose GetRecord failed with a retryable error as pending again.

    Their documents are removed from ``{endpoint}_errors``; a new failure inserts a new one.
    """
    errors = db[f"{endpoint_name}_errors"]
    query = {"item_type": "record", "msg": {"$regex": RETRYABLE_ERROR_PATTERN}}
    identifiers = errors.distinct("identifier", query)
    if not identifiers:
        return 0
    db[f"{endpoint_name}_identifiers"].update_many(
        {"_id": {"$in": identifiers}}, {"$set": {"downloaded": False}}
    )
    errors.delete_many({**query, "identifier": {"$in": identifiers}})
    return len(identifiers)


def format_db_name(mongo_db: str, metadata_format: str) -> str:
    """Database holding an extra metadata format, e.g. ``oxomoc_colombia_xoai``.

    A separate database keeps the ``dspace_*_records`` names of the main one, which Kahi
    discovers automatically, free of collections in another format.
    """
    return f"{mongo_db}_{metadata_format}"


def sync_format_checkpoint(source_db: Any, target_db: Any, endpoint_name: str) -> int:
    """Copy the identifiers listed by the main checkpoint into the extra-format checkpoint.

    Only identifiers missing in the target are inserted (as pending), mirroring how Oxomoc
    extends its own checkpoint, so the extra format never repeats the ListIdentifiers pass.
    The identity document is copied so the repository ROR travels with the records.
    """
    source = source_db[f"{endpoint_name}_identifiers"]
    target = target_db[f"{endpoint_name}_identifiers"]
    existing = {doc["_id"] for doc in target.find({}, {"_id": 1})}
    inserted = 0
    batch: list[dict[str, Any]] = []
    for doc in source.find({}, {"datestamp": 1, "deleted": 1}):
        if doc["_id"] in existing:
            continue
        batch.append(
            {
                "_id": doc["_id"],
                "datestamp": doc.get("datestamp"),
                "deleted": bool(doc.get("deleted", False)),
                "downloaded": False,
            }
        )
        if len(batch) == 1000:
            target.insert_many(batch, ordered=False)
            inserted += len(batch)
            batch = []
    if batch:
        target.insert_many(batch, ordered=False)
        inserted += len(batch)

    identity = source_db[f"{endpoint_name}_identity"].find_one({}, {"_id": 0})
    if identity:
        target_db[f"{endpoint_name}_identity"].replace_one({}, identity, upsert=True)
    return inserted


def strip_xoai_license(record: dict[str, Any]) -> dict[str, Any]:
    """Drop the base64 deposit-license text from a parsed xoai GetRecord response.

    The bitstream entries of the LICENSE bundle (name, size, url) are kept.
    """
    try:
        metadata = record["OAI-PMH"]["GetRecord"]["record"]["metadata"]["metadata"]
        elements = metadata["element"]
    except (KeyError, TypeError):
        return record
    if isinstance(elements, dict):
        elements = [elements]
    if isinstance(elements, list):
        metadata["element"] = [
            element
            for element in elements
            if not (isinstance(element, dict) and element.get("@name") == "license")
        ]
    return record


def install_xoai_license_filter() -> None:
    """Make the Oxomoc harvester strip the license text before storing each record."""
    import types

    from oxomoc import harvester

    current = harvester.xmltodict
    if getattr(current, "_colav_strip_license", False):
        return
    original_parse = current.parse

    def parse(*args, **kwargs):
        return strip_xoai_license(original_parse(*args, **kwargs))

    harvester.xmltodict = types.SimpleNamespace(parse=parse, _colav_strip_license=True)


def harvest_counts(db: Any, endpoint_name: str) -> dict[str, int]:
    """Snapshot of the checkpoint and output collections of one endpoint."""
    return {
        "pending": db[f"{endpoint_name}_identifiers"].count_documents(
            {"downloaded": False, "deleted": False}
        ),
        "records": db[f"{endpoint_name}_records"].count_documents({}),
        "invalid": db[f"{endpoint_name}_invalid"].count_documents({}),
        "errors": db[f"{endpoint_name}_errors"].count_documents({}),
    }


def check_harvest_outcome(
    endpoint_name: str, before: dict[str, int], after: dict[str, int]
) -> dict[str, int]:
    """Return the harvest delta, raising when pending records could not be downloaded."""
    delta = {key: after[key] - before[key] for key in before}
    if before["pending"] == 0:
        return delta
    stored = delta["records"] + delta["invalid"]
    if after["pending"] == before["pending"]:
        raise RuntimeError(
            f"{endpoint_name}: no record was processed ({before['pending']} pending); "
            "see the task log for the Oxomoc error"
        )
    if stored == 0 and delta["errors"] > 0:
        raise RuntimeError(
            f"{endpoint_name}: every GetRecord request failed "
            f"({delta['errors']} new documents in {endpoint_name}_errors)"
        )
    return delta


def run_endpoint(
    endpoint_name: str,
    mongo_conn_id: str = "mongodb_default",
    mongodb_uri: str | None = None,
    mongo_db: str | None = None,
    jobs: int | None = None,
    metadata_format: str | None = None,
):
    """Task function: download the records pending in the endpoint checkpoint.

    With ``metadata_format`` the records are harvested in that format into the database
    ``format_db_name(mongo_db, metadata_format)``, whose checkpoint ``sync_extra_format`` fills.
    """
    ensure_oxomoc_import()
    # Import inside function to avoid hard import-time dependency for CI/static tools
    from oxomoc.harvester import OxomocHarvester
    from pymongo import MongoClient

    mongodb_uri, mongo_db = resolve_mongo(mongo_conn_id, mongodb_uri, mongo_db)

    endpoints = load_config()
    if endpoint_name not in endpoints:
        raise ValueError(f"Endpoint {endpoint_name} not found in config")

    endpoint_cfg = endpoints[endpoint_name]
    # The upstream create_checkpoint task already listed the identifiers; letting Oxomoc
    # create the checkpoint again would repeat the full ListIdentifiers pass.
    harvest_cfg = {
        **endpoint_cfg,
        "checkpoint": {**endpoint_cfg.get("checkpoint", {}), "enabled": False},
    }
    if mongo_db is None:
        raise ValueError("MongoDB database not resolved")
    if metadata_format:
        harvest_cfg["metadataPrefix"] = metadata_format
        mongo_db = format_db_name(mongo_db, metadata_format)
        if metadata_format == "xoai":
            install_xoai_license_filter()

    log = logging.getLogger(__name__)
    client: Any = MongoClient(mongodb_uri)
    try:
        db = client[mongo_db]
        if f"{endpoint_name}_identifiers" not in db.list_collection_names():
            raise RuntimeError(
                f"{endpoint_name}: checkpoint collection {endpoint_name}_identifiers not found; "
                "create_checkpoint did not succeed"
            )
        # Fail fast on an unreachable endpoint instead of timing out on every pending record.
        preflight_endpoint(endpoint_cfg["url"], harvest_cfg.get("metadataPrefix", "oai_dc"))
        requeued = requeue_retryable_errors(db, endpoint_name)
        if requeued:
            log.info("%s: %d failed records queued again", endpoint_name, requeued)
        before = harvest_counts(db, endpoint_name)
        log.info("%s before harvest: %s", endpoint_name, before)

        harvester = OxomocHarvester(
            {endpoint_name: harvest_cfg}, mongo_db=mongo_db, mongodb_uri=mongodb_uri
        )
        harvester.run(jobs=jobs)

        after = harvest_counts(db, endpoint_name)
        log.info("%s after harvest: %s", endpoint_name, after)
        delta = check_harvest_outcome(endpoint_name, before, after)
        log.info("%s harvest delta: %s", endpoint_name, delta)
    finally:
        client.close()


def create_checkpoint(
    endpoint_name: str,
    mongo_conn_id: str = "mongodb_default",
    mongodb_uri: str | None = None,
    mongo_db: str | None = None,
):
    """Create or update the checkpoint for a given endpoint using oxomoc checkpoint classes."""
    ensure_oxomoc_import()
    from oxomoc.checkpoint import OxomocCheckPoint

    mongodb_uri, mongo_db = resolve_mongo(mongo_conn_id, mongodb_uri, mongo_db)

    endpoints = load_config()
    if endpoint_name not in endpoints:
        raise ValueError(f"Endpoint {endpoint_name} not found in config")

    cfg = endpoints[endpoint_name]
    ckp_cfg = cfg.get("checkpoint", {})
    enabled = ckp_cfg.get("enabled", False)
    if not enabled:
        # nothing to do
        return

    metadata = cfg.get("metadataPrefix", "oai_dc")
    preflight_endpoint(cfg["url"], metadata)

    log = logging.getLogger(__name__)
    ckp = OxomocCheckPoint(mongodb_uri)

    # Always call the non-selective create signature; selective mode removed.
    ckp.create(cfg["url"], mongo_db, endpoint_name, metadata)
    if mongo_db and any(field in cfg for field in IDENTITY_FIELDS):
        matched = persist_repository_identity(ckp.client, mongo_db, endpoint_name, cfg)
        if matched == 0:
            log.warning(
                "ROR/OpenAlex source were not persisted because %s_identity does not exist",
                endpoint_name,
            )


def sync_extra_format(
    endpoint_name: str,
    metadata_format: str,
    mongo_conn_id: str = "mongodb_default",
    mongodb_uri: str | None = None,
    mongo_db: str | None = None,
):
    """Task function: extend the checkpoint of an extra metadata format."""
    from pymongo import MongoClient

    mongodb_uri, mongo_db = resolve_mongo(mongo_conn_id, mongodb_uri, mongo_db)
    if mongo_db is None:
        raise ValueError("MongoDB database not resolved")
    client: Any = MongoClient(mongodb_uri)
    try:
        source_db = client[mongo_db]
        if f"{endpoint_name}_identifiers" not in source_db.list_collection_names():
            raise RuntimeError(f"{endpoint_name}: checkpoint {endpoint_name}_identifiers not found")
        target_name = format_db_name(mongo_db, metadata_format)
        inserted = sync_format_checkpoint(source_db, client[target_name], endpoint_name)
        logging.getLogger(__name__).info(
            "%s: %d identifiers queued in %s", endpoint_name, inserted, target_name
        )
    finally:
        client.close()


default_args = {
    "owner": "impactu",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=30),
}


with DAG(
    dag_id="dspace_capture",
    default_args=default_args,
    description="Twice-monthly harvest (1st and 15th) of DSpace endpoints using oxomoc library",
    schedule="0 3 1,15 * *",
    # A run can outlast the 15-day interval; never harvest the same repositories twice at once.
    max_active_runs=1,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=True,
    params={"mongo_conn_id": "mongodb_default", "mongo_db": "oxomoc_colombia"},
    **completion_callbacks(),
) as dag:
    endpoints = load_config()

    for name, cfg in endpoints.items():
        if not cfg.get("enabled", False):
            continue

        create_task_id = f"create_checkpoint_{name}"
        harvest_task_id = f"harvest_{name}"

        create_task = PythonOperator(
            task_id=create_task_id,
            python_callable=create_checkpoint,
            op_kwargs={
                "endpoint_name": name,
                "mongo_conn_id": "{{ params.mongo_conn_id }}",
                "mongo_db": "{{ params.mongo_db }}",
            },
        )

        harvest_task = PythonOperator(
            task_id=harvest_task_id,
            python_callable=run_endpoint,
            op_kwargs={
                "endpoint_name": name,
                "mongo_conn_id": "{{ params.mongo_conn_id }}",
                "mongo_db": "{{ params.mongo_db }}",
            },
            trigger_rule="all_done",
        )

        create_task >> harvest_task

        # Extra formats run after the main harvest so a repository never gets two
        # concurrent harvesters (each one applies its own rate limit).
        for metadata_format in cfg.get("extra_formats", []):
            format_kwargs = {
                "endpoint_name": name,
                "metadata_format": metadata_format,
                "mongo_conn_id": "{{ params.mongo_conn_id }}",
                "mongo_db": "{{ params.mongo_db }}",
            }
            sync_task = PythonOperator(
                task_id=f"sync_{metadata_format}_{name}",
                python_callable=sync_extra_format,
                op_kwargs=format_kwargs,
            )
            format_task = PythonOperator(
                task_id=f"harvest_{metadata_format}_{name}",
                python_callable=run_endpoint,
                op_kwargs=format_kwargs,
            )
            harvest_task >> sync_task >> format_task
