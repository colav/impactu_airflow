from __future__ import annotations

import contextlib
import functools
import importlib.util
import logging
import os
import sys
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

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

# Waits on HTTP 429 mirror how pyoai waits on HTTP 503: Retry-After, else two minutes, 5 times.
THROTTLE_RETRIES = 5
THROTTLE_WAIT_DEFAULT = 120.0
THROTTLE_WAIT_MAX = 600.0


class OaiRequestPolicy:
    """Pacing and HTTP 429 handling for the OAI-PMH requests of the current task process.

    Oxomoc applies the endpoint ``rate_limit`` only to GetRecord, so the ListIdentifiers pass
    of the checkpoint ran unthrottled and lost every listed identifier on the first HTTP 429.
    The checkpoint task enables both behaviours; the harvest task keeps Oxomoc's own limit and
    lets a 429 fail fast, since ``requeue_retryable_errors`` retries that record next run.
    """

    def __init__(self) -> None:
        self.min_interval = 0.0
        self.retry_throttled = False
        self.sleep: Callable[[float], None] = time.sleep
        self.clock: Callable[[], float] = time.monotonic
        self._last: float | None = None

    def configure(
        self, rate_limit: dict[str, float] | None = None, retry_throttled: bool = False
    ) -> None:
        """Set the minimum spacing (``{"calls": n, "secs": s}``) and whether 429 is retried."""
        self.min_interval = float(rate_limit["secs"]) / rate_limit["calls"] if rate_limit else 0.0
        self.retry_throttled = retry_throttled
        self._last = None

    def wait_turn(self) -> None:
        """Sleep until ``min_interval`` has passed since the previous request."""
        if self.min_interval <= 0:
            return
        now = self.clock()
        if self._last is not None and now - self._last < self.min_interval:
            self.sleep(self._last + self.min_interval - now)
            now = self._last + self.min_interval
        self._last = now

    def call(self, retrieve: Callable[..., Any], request: Any, *args: Any, **kwargs: Any) -> Any:
        """Run one pyoai request, waiting and retrying on HTTP 429 when enabled."""
        from urllib.error import HTTPError

        attempts = THROTTLE_RETRIES + 1 if self.retry_throttled else 1
        attempt = 0
        while True:
            attempt += 1
            self.wait_turn()
            try:
                return retrieve(request, *args, **kwargs)
            except HTTPError as err:
                if err.code != 429 or attempt >= attempts:
                    raise
                delay = retry_after_seconds(err.headers.get("Retry-After") if err.headers else None)
                logging.getLogger(__name__).warning(
                    "HTTP 429 from %s; waiting %.0f s (retry %d of %d)",
                    request.get_full_url(),
                    delay,
                    attempt,
                    THROTTLE_RETRIES,
                )
                self.sleep(delay)


def retry_after_seconds(value: str | None) -> float:
    """Seconds to wait from a Retry-After header in seconds; the default otherwise."""
    try:
        seconds = float(value) if value is not None else THROTTLE_WAIT_DEFAULT
    except ValueError:
        seconds = THROTTLE_WAIT_DEFAULT
    return min(max(seconds, 1.0), THROTTLE_WAIT_MAX)


REQUEST_POLICY = OaiRequestPolicy()


def set_oai_user_agent(user_agent: str = USER_AGENT) -> None:
    """Route every pyoai request through ``REQUEST_POLICY`` with our User-Agent.

    pyoai hardcodes the "pyoai" User-Agent and only waits on HTTP 503.
    """
    from oaipmh import client as oai_client  # type: ignore[import-not-found,import-untyped]

    current = oai_client.retrieveFromUrlWaiting
    if getattr(current, "_colav_user_agent", None) == user_agent:
        return
    original = getattr(current, "__wrapped__", current)

    @functools.wraps(original)
    def retrieve(request, *args, **kwargs):
        request.add_header("User-Agent", user_agent)
        return REQUEST_POLICY.call(original, request, *args, **kwargs)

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
    from oaipmh.client import Client  # type: ignore[import-not-found,import-untyped]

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


NULL_NAMESPACES = ("", "null", "none")


def is_valid_oai_identifier(identifier: Any) -> bool:
    """Reject ``oai:<empty|null|none>:...`` identifiers, as the Oxomoc runtime fix does.

    Misconfigured DSpace servers emit them next to the valid ``oai:<host>:...`` form of the
    same item, which would create duplicates.
    """
    if not identifier or not isinstance(identifier, str):
        return False
    parts = identifier.split(":")
    return not (
        len(parts) >= 3 and parts[0] == "oai" and parts[1].strip().lower() in NULL_NAMESPACES
    )


def naive_utc(value: Any) -> Any:
    """Datetimes as naive UTC, the form pymongo returns, so stored and listed ones compare."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def checkpoint_change(
    stored: dict[str, Any], datestamp: Any, deleted: bool
) -> tuple[str, dict[str, Any]] | None:
    """Compare a stored checkpoint entry with the repository's current header.

    Returns ``(kind, fields to set)`` or ``None`` when nothing changed:

    - ``deleted``: the repository now marks it deleted. Only the flag changes; the record
      already harvested is kept.
    - ``modified`` / ``restored``: a newer datestamp, or a deleted item that is back. It is
      queued again with ``modified`` so ``stash_modified_records`` replaces the old version.
    """
    datestamp = naive_utc(datestamp)
    if deleted:
        if stored.get("deleted"):
            return None
        return "deleted", {"deleted": True, "datestamp": datestamp}
    old = naive_utc(stored.get("datestamp"))
    if stored.get("deleted"):
        kind = "restored"
    elif isinstance(old, datetime) and isinstance(datestamp, datetime) and datestamp > old:
        kind = "modified"
    else:
        return None
    return kind, {"datestamp": datestamp, "deleted": False, "downloaded": False, "modified": True}


def merge_listed_identifiers(
    collection: Any,
    headers: Iterable[Any],
    label: str = "",
    batch_size: int = 1000,
) -> dict[str, int]:
    """Bring the checkpoint collection in line with one ListIdentifiers pass.

    New identifiers are queued; changed ones are updated through ``checkpoint_change``.
    Oxomoc only inserted new identifiers, and only after the whole listing, so a repository
    that changed a record was never harvested again and a listing cut by the server saved
    nothing. Writes go in batches and the pending batch is flushed even when the listing
    fails, so the next run resumes from what was saved.
    """
    from pymongo import UpdateOne

    log = logging.getLogger(__name__)
    known = {doc["_id"]: doc for doc in collection.find({}, {"datestamp": 1, "deleted": 1})}
    counts = dict.fromkeys(("listed", "new", "modified", "restored", "deleted", "skipped"), 0)
    ops: list[Any] = []

    def flush() -> None:
        if ops:
            collection.bulk_write(ops, ordered=False)
            ops.clear()

    try:
        for header in headers:
            counts["listed"] += 1
            if counts["listed"] % 1000 == 0:
                log.info("%s: %d identifiers listed", label, counts["listed"])
            identifier = header.identifier()
            if not is_valid_oai_identifier(identifier):
                counts["skipped"] += 1
                continue
            datestamp = naive_utc(header.datestamp())
            deleted = bool(header.isDeleted())
            stored = known.get(identifier)
            if stored is None:
                entry = {
                    "datestamp": datestamp,
                    "deleted": deleted,
                    "setspec": header.setSpec(),
                    "downloaded": False,
                }
                ops.append(UpdateOne({"_id": identifier}, {"$setOnInsert": entry}, upsert=True))
                known[identifier] = entry
                counts["new"] += 1
            else:
                change = checkpoint_change(stored, datestamp, deleted)
                if change is None:
                    continue
                kind, fields = change
                ops.append(UpdateOne({"_id": identifier}, {"$set": fields}))
                stored.update(fields)
                counts[kind] += 1
            if len(ops) >= batch_size:
                flush()
    finally:
        flush()
    return counts


def refresh_repository_identity(db: Any, endpoint_name: str, oai_client: Any) -> None:
    """Store the repository's Identify response as its single identity document.

    The document keeps its ``_id``: a new one on every run changed the collection's
    ``dbHash``, so load_oxomoc_colombia_production copied every identity each time.
    """
    identity = oai_client.identify()
    info = {
        "repository_name": identity.repositoryName(),
        "admin_emails": identity.adminEmails(),
        "base_url": identity.baseURL(),
        "protocol_version": identity.protocolVersion(),
        "earliest_datestamp": identity.earliestDatestamp(),
        "granularity": identity.granularity(),
    }
    collection = db[f"{endpoint_name}_identity"]
    current = collection.find_one({}, {"_id": 1})
    if current is None:
        collection.insert_one(info)
        return
    collection.replace_one({"_id": current["_id"]}, info)
    collection.delete_many({"_id": {"$ne": current["_id"]}})


OUTPUT_KINDS = ("records", "invalid")


def stash_modified_records(db: Any, endpoint_name: str) -> int:
    """Move the stored version of records queued again because the repository changed them.

    Oxomoc inserts each record and silently keeps the existing one on a duplicate key, so the
    old version must leave ``{endpoint}_records`` / ``_invalid`` for the new one to be stored.
    It waits in ``{endpoint}_previous`` until ``restore_unreplaced_records`` runs.
    """
    from pymongo import UpdateOne

    identifiers = db[f"{endpoint_name}_identifiers"].distinct(
        "_id", {"modified": True, "downloaded": False, "deleted": False}
    )
    previous = db[f"{endpoint_name}_previous"]
    moved = 0
    for start in range(0, len(identifiers), 1000):
        chunk = identifiers[start : start + 1000]
        for kind in OUTPUT_KINDS:
            source = db[f"{endpoint_name}_{kind}"]
            docs = list(source.find({"_id": {"$in": chunk}}))
            if not docs:
                continue
            # Copy first, delete after: an interruption in between leaves a duplicate, never a gap.
            previous.bulk_write(
                [UpdateOne({"_id": d["_id"]}, {"$set": {kind: d}}, upsert=True) for d in docs],
                ordered=False,
            )
            source.delete_many({"_id": {"$in": [d["_id"] for d in docs]}})
            moved += len(docs)
    return moved


def restore_unreplaced_records(db: Any, endpoint_name: str) -> dict[str, int]:
    """Settle ``{endpoint}_previous`` after a harvest.

    A record whose new version arrived (in ``_records`` or ``_invalid``) drops its old version
    and its ``modified`` flag. Otherwise the old version goes back, so a failed GetRecord never
    leaves a hole; the identifier keeps ``modified`` and is retried in a later run.
    """
    previous = db[f"{endpoint_name}_previous"]
    outcome = {"replaced": 0, "restored": 0}
    for doc in previous.find():
        identifier = doc["_id"]
        arrived = any(
            db[f"{endpoint_name}_{kind}"].count_documents({"_id": identifier}, limit=1)
            for kind in OUTPUT_KINDS
        )
        if arrived:
            db[f"{endpoint_name}_identifiers"].update_one(
                {"_id": identifier}, {"$unset": {"modified": ""}}
            )
            outcome["replaced"] += 1
        else:
            for kind in OUTPUT_KINDS:
                if kind in doc:
                    db[f"{endpoint_name}_{kind}"].replace_one(
                        {"_id": identifier}, doc[kind], upsert=True
                    )
            outcome["restored"] += 1
        previous.delete_one({"_id": identifier})
    return outcome


def format_db_name(mongo_db: str, metadata_format: str) -> str:
    """Database holding an extra metadata format, e.g. ``oxomoc_colombia_xoai``.

    A separate database keeps the ``dspace_*_records`` names of the main one, which Kahi
    discovers automatically, free of collections in another format.
    """
    return f"{mongo_db}_{metadata_format}"


def sync_format_checkpoint(source_db: Any, target_db: Any, endpoint_name: str) -> dict[str, int]:
    """Copy the identifiers listed by the main checkpoint into the extra-format checkpoint.

    Identifiers missing in the target are inserted as pending, and the changes found by the
    main listing (newer datestamp, deleted or restored) are applied with ``checkpoint_change``,
    so the extra format never repeats the ListIdentifiers pass.
    The identity document is copied so the repository ROR travels with the records.
    """
    from pymongo import UpdateOne

    source = source_db[f"{endpoint_name}_identifiers"]
    target = target_db[f"{endpoint_name}_identifiers"]
    existing = {doc["_id"]: doc for doc in target.find({}, {"datestamp": 1, "deleted": 1})}
    inserted = updated = 0
    batch: list[dict[str, Any]] = []
    updates: list[Any] = []
    for doc in source.find({}, {"datestamp": 1, "deleted": 1}):
        stored = existing.get(doc["_id"])
        if stored is not None:
            change = checkpoint_change(stored, doc.get("datestamp"), bool(doc.get("deleted")))
            if change is not None:
                updates.append(UpdateOne({"_id": doc["_id"]}, {"$set": change[1]}))
            if len(updates) == 1000:
                target.bulk_write(updates, ordered=False)
                updated += len(updates)
                updates = []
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
    if updates:
        target.bulk_write(updates, ordered=False)
        updated += len(updates)

    identity = source_db[f"{endpoint_name}_identity"].find_one({}, {"_id": 0})
    if identity:
        target_db[f"{endpoint_name}_identity"].replace_one({}, identity, upsert=True)
    return {"inserted": inserted, "updated": updated}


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
        # Oxomoc's rate_limit paces GetRecord; a 429 fails fast and is requeued next run.
        REQUEST_POLICY.configure()
        # Fail fast on an unreachable endpoint instead of timing out on every pending record.
        preflight_endpoint(endpoint_cfg["url"], harvest_cfg.get("metadataPrefix", "oai_dc"))
        leftover = restore_unreplaced_records(db, endpoint_name)
        if any(leftover.values()):
            log.info("%s: settled an interrupted harvest: %s", endpoint_name, leftover)
        requeued = requeue_retryable_errors(db, endpoint_name)
        if requeued:
            log.info("%s: %d failed records queued again", endpoint_name, requeued)
        stashed = stash_modified_records(db, endpoint_name)
        if stashed:
            log.info("%s: %d records changed in the repository set aside", endpoint_name, stashed)
        before = harvest_counts(db, endpoint_name)
        log.info("%s before harvest: %s", endpoint_name, before)

        harvester = OxomocHarvester(
            {endpoint_name: harvest_cfg}, mongo_db=mongo_db, mongodb_uri=mongodb_uri
        )
        try:
            harvester.run(jobs=jobs)
            after = harvest_counts(db, endpoint_name)
        finally:
            settled = restore_unreplaced_records(db, endpoint_name)
        if stashed:
            log.info("%s changed records: %s", endpoint_name, settled)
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
    """Task function: list the repository identifiers and update the endpoint checkpoint.

    Replaces ``OxomocCheckPoint.create`` (see ``merge_listed_identifiers``). The listing is
    paced with the optional ``list_rate_limit`` of the endpoint and waits on HTTP 429.
    """
    ensure_oxomoc_import()
    from oaipmh.client import Client  # type: ignore[import-not-found,import-untyped]
    from pymongo import MongoClient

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

    if mongo_db is None:
        raise ValueError("MongoDB database not resolved")
    metadata = cfg.get("metadataPrefix", "oai_dc")
    REQUEST_POLICY.configure(cfg.get("list_rate_limit"), retry_throttled=True)
    preflight_endpoint(cfg["url"], metadata)

    log = logging.getLogger(__name__)
    client: Any = MongoClient(mongodb_uri)
    try:
        db = client[mongo_db]
        oai = Client(cfg["url"], force_http_get=True)
        # Identity first: a listing cut by the server no longer leaves it without its ROR.
        refresh_repository_identity(db, endpoint_name, oai)
        if any(field in cfg for field in IDENTITY_FIELDS):
            persist_repository_identity(client, mongo_db, endpoint_name, cfg)
        log.info("%s: listing identifiers from %s", endpoint_name, cfg["url"])
        counts = merge_listed_identifiers(
            db[f"{endpoint_name}_identifiers"],
            oai.listIdentifiers(metadataPrefix=metadata),
            label=endpoint_name,
        )
        log.info("%s checkpoint: %s", endpoint_name, counts)
    finally:
        client.close()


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
        counts = sync_format_checkpoint(source_db, client[target_name], endpoint_name)
        logging.getLogger(__name__).info("%s: %s in %s", endpoint_name, counts, target_name)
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
    harvest_tasks = []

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
        harvest_tasks.append(harvest_task)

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

    # Copy oxomoc_colombia to production once every main-format harvest has finished,
    # failed ones included: blocked repositories fail every run. The target DAG refuses
    # to copy when a repository would lose records. Extra formats live in another database.
    trigger_production = TriggerDagRunOperator(
        task_id="trigger_load_oxomoc_colombia_production",
        trigger_dag_id="load_oxomoc_colombia_production",
        wait_for_completion=False,
        trigger_rule="all_done",
        retries=0,
    )
    harvest_tasks >> trigger_production
