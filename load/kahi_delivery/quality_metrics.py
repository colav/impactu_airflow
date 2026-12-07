"""Quality metrics of a Kahi release, stored in ``impactu.quality_metrics``.

The backend (``GET /info/quality``) serves every document of that collection as is,
ordered by ``computed_at``. dev (colav.co) and prod (master.colav.co) serve different
releases, so the metrics are computed once per release into a JSON file, which travels
in the delivery package, and that same file is published to each environment when the
release reaches it::

    python -m load.kahi_delivery.quality_metrics compute --db kahi_dev_W04112026_DH --out qm.json
    python -m load.kahi_delivery.quality_metrics publish --metrics qm.json --target dev

``publish`` refuses to store metrics of a release other than the one the target serves.
``--backfill`` recomputes a past release: it replaces the existing record, keeps its
``computed_at`` (the history order) and saves the replaced document first.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import socket
import subprocess
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from itertools import combinations
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

WORKS_SOURCES = ("ciarp", "dspace", "minciencias", "openalex", "scholar", "scienti")
WORKS_TYPE_SOURCES = ("scienti", "minciencias", "openalex")
PERSON_SOURCES = ("minciencias", "openalex", "orcid", "scholar", "scienti", "staff")
AFFILIATIONS_SOURCES = ("minciencias", "openalex", "ror", "scienti", "staff", "wikidata")
SOURCES_SOURCES = ("doaj", "openalex", "publindex", "scienti", "scimago")
# Identity documents are removed from the dehydrated copies, so authors are identified by
# the CvLAC code (COD_RH) reported by ScienTI and by the institutional staff records.
CVLAC_ID = {"source": "scienti", "provenance": "scienti"}
REQUIRED_KEYS = (
    "db_update",
    "computed_at",
    "works_collection",
    "person_collection",
    "affiliations_collection",
    "sources_collection",
)
# Appended to ``ssh -N -L <port>:127.0.0.1:27017`` to reach each environment's MongoDB.
SSH_TARGETS = {"dev": ["colav.co"], "prod": ["-J", "colav.co", "master.colav.co"]}


def _facet_n(result: dict[str, Any], key: str) -> int:
    """``n`` of a ``$count`` facet; 0 when the facet matched nothing."""
    items = result.get(key) or []
    return int(items[0].get("n", 0)) if items else 0


def _by_id(result: dict[str, Any], key: str) -> dict[str, int]:
    """``{_id: count}`` of a grouping facet."""
    return {item["_id"]: item["count"] for item in result.get(key, [])}


def _provenance_facet(sources: tuple[str, ...]) -> list[dict[str, Any]]:
    combo = {"$setIntersection": [{"$ifNull": ["$updated.source", []]}, list(sources)]}
    return [{"$project": {"combo": combo}}, {"$group": {"_id": "$combo", "count": {"$sum": 1}}}]


def _external_ids_facet() -> list[dict[str, Any]]:
    sources = {
        "$setUnion": [
            {"$map": {"input": {"$ifNull": ["$external_ids", []]}, "as": "e", "in": "$$e.source"}},
            [],
        ]
    }
    return [
        {"$project": {"sources": sources}},
        {"$unwind": "$sources"},
        {"$group": {"_id": "$sources", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]


def _count(match: dict[str, Any]) -> list[dict[str, Any]]:
    return [{"$match": match}, {"$count": "n"}]


def _scalars(result: dict[str, Any], non_scalar: tuple[str, ...]) -> dict[str, Any]:
    return {key: _facet_n(result, key) for key in result if key not in non_scalar}


def build_provenance(
    raw_items: list[dict[str, Any]], all_sources: tuple[str, ...]
) -> dict[str, Any]:
    """Source combinations of the documents.

    - ``exclusive_intersection``: documents in exactly this combination and no other.
    - ``intersection``: documents in at least these sources (single sources included).
    """
    src_set = set(all_sources)
    exact: dict[frozenset[str], int] = {}
    none_count = 0
    for item in raw_items:
        combo = frozenset(s for s in item["_id"] if s in src_set)
        if combo:
            exact[combo] = exact.get(combo, 0) + item["count"]
        else:
            none_count += item["count"]
    exclusive = {"_".join(sorted(combo)): count for combo, count in exact.items()}
    if none_count:
        exclusive["none"] = none_count
    intersection: dict[str, int] = {}
    for size in range(1, len(all_sources) + 1):
        for subset in combinations(sorted(all_sources), size):
            wanted = frozenset(subset)
            count = sum(c for combo, c in exact.items() if wanted <= combo)
            if count > 0:
                intersection["_".join(subset)] = count
    return {
        "exclusive_intersection": dict(sorted(exclusive.items(), key=lambda x: x[1], reverse=True)),
        "intersection": dict(sorted(intersection.items(), key=lambda x: x[1], reverse=True)),
    }


def _aggregate_facets(collection: Any, facets: dict[str, Any]) -> dict[str, Any]:
    return next(collection.aggregate([{"$facet": facets}], allowDiskUse=True), {})


def works_metrics(db: Any) -> dict[str, Any]:
    without_impactu = {"types": {"$not": {"$elemMatch": {"source": "impactu"}}}}
    normalizable = {
        "$gt": [
            {
                "$size": {
                    "$filter": {
                        "input": {"$ifNull": ["$types", []]},
                        "as": "t",
                        "cond": {"$in": ["$$t.source", list(WORKS_TYPE_SOURCES)]},
                    }
                }
            },
            0,
        ]
    }
    type_sources = {"$setUnion": [{"$map": {"input": "$types", "as": "t", "in": "$$t.source"}}, []]}
    result = _aggregate_facets(
        db["works"],
        {
            "with_doi": _count({"doi": {"$nin": [None, ""]}}),
            "with_abstract": _count({"abstracts.0": {"$exists": True}}),
            "with_primary_topic": _count({"primary_topic": {"$nin": [None, {}]}}),
            "with_year_published": _count({"year_published": {"$ne": None}}),
            "with_source": _count({"source.id": {"$nin": [None, ""]}}),
            "open_access_status_known": _count({"open_access.is_open_access": {"$ne": None}}),
            "with_apc_paid": _count({"apc.paid.value": {"$ne": None}}),
            "with_citations": _count({"citations_count_openalex": {"$gt": 0}}),
            "with_ranking_minciencias": _count(
                {"ranking": {"$elemMatch": {"source": "minciencias"}}}
            ),
            "with_research_groups": _count({"groups.0": {"$exists": True}}),
            "provenance_breakdown": _provenance_facet(WORKS_SOURCES),
            "impactu_types": [
                {"$unwind": "$types"},
                {"$match": {"types.source": "impactu"}},
                {"$group": {"_id": "$types.type", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
            ],
            "without_impactu_no_types": _count(
                {"$or": [{"types": {"$exists": False}}, {"types": []}]}
            ),
            "without_impactu_normalization_skipped": _count(
                {"$and": [without_impactu, {"$expr": normalizable}]}
            ),
            "without_impactu_by_source": [
                {"$match": {"$and": [without_impactu, {"types.0": {"$exists": True}}]}},
                {"$project": {"sources": type_sources}},
                {"$unwind": "$sources"},
                {"$group": {"_id": "$sources", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
            ],
        },
    )
    metrics = _scalars(
        result,
        (
            "provenance_breakdown",
            "impactu_types",
            "without_impactu_no_types",
            "without_impactu_normalization_skipped",
            "without_impactu_by_source",
        ),
    )
    metrics["provenance_breakdown"] = build_provenance(
        result.get("provenance_breakdown", []), WORKS_SOURCES
    )
    # A work has at most one impactu type (checked on kahi_dev_112026), so this counts works.
    assigned = sum(item["count"] for item in result.get("impactu_types", []))
    metrics["total"] = db["works"].estimated_document_count()
    metrics["types_breakdown"] = {
        "with_impactu_total": assigned,
        "without_impactu_total": metrics["total"] - assigned,
        "impactu": [
            {"type": item["_id"], "count": item["count"]}
            for item in result.get("impactu_types", [])
        ],
        "without_impactu": {
            "no_types": _facet_n(result, "without_impactu_no_types"),
            "normalization_skipped": _facet_n(result, "without_impactu_normalization_skipped"),
            "by_source": _by_id(result, "without_impactu_by_source"),
        },
    }
    return metrics


def person_metrics(db: Any) -> dict[str, Any]:
    result = _aggregate_facets(
        db["person"],
        {
            "with_citations": _count(
                {"citations_count": {"$elemMatch": {"source": "openalex", "count": {"$gt": 0}}}}
            ),
            "with_hindex": _count({"h_index": {"$gt": 0}}),
            "with_cvlac": _count({"external_ids": {"$elemMatch": CVLAC_ID}}),
            "with_strong_id_total": _count(
                {"$or": [{"external_ids": {"$elemMatch": CVLAC_ID}}, {"updated.source": "staff"}]}
            ),
            "provenance_breakdown": _provenance_facet(PERSON_SOURCES),
            "external_ids_breakdown": _external_ids_facet(),
        },
    )
    metrics = _scalars(
        result, ("provenance_breakdown", "external_ids_breakdown", "with_strong_id_total")
    )
    metrics["provenance_breakdown"] = build_provenance(
        result.get("provenance_breakdown", []), PERSON_SOURCES
    )
    metrics["external_ids_breakdown"] = _by_id(result, "external_ids_breakdown")
    metrics["with_orcid"] = metrics["external_ids_breakdown"].get("orcid", 0)
    metrics["with_staff"] = metrics["provenance_breakdown"]["intersection"].get("staff", 0)
    # total counts each author once, even with both identifiers.
    metrics["with_strong_id"] = {
        "total": _facet_n(result, "with_strong_id_total"),
        "cvlac": metrics["with_cvlac"],
        "staff": metrics["with_staff"],
    }
    metrics["total"] = db["person"].estimated_document_count()
    return metrics


def affiliations_metrics(db: Any) -> dict[str, Any]:
    colombian = {"addresses": {"$elemMatch": {"country_code": "CO"}}}
    result = _aggregate_facets(
        db["affiliations"],
        {
            "with_country": _count({"addresses.0": {"$exists": True}}),
            "with_year_established": _count({"year_established": {"$ne": None}}),
            "with_products": _count({"products_count": {"$gt": 0}}),
            "with_citations": _count({"citations_count_openalex": {"$gt": 0}}),
            "with_hindex": _count({"h_index": {"$gt": 0}}),
            "with_relations": _count({"relations.0": {"$exists": True}}),
            "colombian": _count(colombian),
            "colombian_without_minciencias_id": _count(
                {
                    "$and": [
                        colombian,
                        {"external_ids": {"$not": {"$elemMatch": {"source": "minciencias"}}}},
                    ]
                }
            ),
            "research_groups": _count({"ranking.0": {"$exists": True}}),
            "provenance_breakdown": _provenance_facet(AFFILIATIONS_SOURCES),
            "types_breakdown": [
                {"$unwind": "$types"},
                {
                    "$match": {
                        "types.source": {"$in": ["ror", "staff", "minciencias", "scienti"]},
                        "types.type": {"$nin": ["Funder", "funder"]},
                    }
                },
                {"$group": {"_id": {"$toLower": "$types.type"}, "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
            ],
            "external_ids_breakdown": _external_ids_facet(),
        },
    )
    metrics = _scalars(
        result, ("provenance_breakdown", "types_breakdown", "external_ids_breakdown")
    )
    metrics["provenance_breakdown"] = build_provenance(
        result.get("provenance_breakdown", []), AFFILIATIONS_SOURCES
    )
    metrics["types_breakdown"] = _by_id(result, "types_breakdown")
    metrics["external_ids_breakdown"] = _by_id(result, "external_ids_breakdown")
    metrics["total"] = db["affiliations"].estimated_document_count()
    return metrics


def sources_metrics(db: Any) -> dict[str, Any]:
    def grouped(field: str) -> list[dict[str, Any]]:
        return [
            {"$match": {field: {"$nin": [None, ""]}}},
            {"$group": {"_id": f"${field}", "count": {"$sum": 1}}},
            {"$sort": {"count": -1}},
        ]

    # open_access_status was a string and became {value, source} in 11/2026.
    status = {"$ifNull": ["$open_access_status.value", "$open_access_status"]}
    result = _aggregate_facets(
        db["sources"],
        {
            "with_publisher": _count({"publisher.name": {"$nin": [None, ""]}}),
            "with_apc": _count({"apc.charges": {"$gt": 0}}),
            "with_ranking": _count({"ranking.0": {"$exists": True}}),
            "with_products": _count({"products_count": {"$gt": 0}}),
            "with_topics": _count({"topics.0": {"$exists": True}}),
            "with_licenses": _count({"licenses.0": {"$exists": True}}),
            "with_publindex": _count({"updated": {"$elemMatch": {"source": "publindex"}}}),
            "open_access_breakdown": [
                {"$project": {"status": status}},
                {"$match": {"status": {"$type": "string"}}},
                {"$group": {"_id": "$status", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
            ],
            "scimago_quartiles_breakdown": grouped("scimago_best_quartile"),
            "source_types_breakdown": [
                {"$unwind": "$types"},
                {"$match": {"types.source": "openalex"}},
                {"$group": {"_id": "$types.type", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
            ],
            "license_type_breakdown": [
                {"$unwind": "$licenses"},
                {"$group": {"_id": "$licenses.type", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
            ],
            "provenance_breakdown": _provenance_facet(SOURCES_SOURCES),
            "external_ids_breakdown": _external_ids_facet(),
        },
    )
    breakdowns = (
        "open_access_breakdown",
        "scimago_quartiles_breakdown",
        "source_types_breakdown",
        "license_type_breakdown",
        "external_ids_breakdown",
    )
    metrics = _scalars(result, (*breakdowns, "provenance_breakdown"))
    metrics["provenance_breakdown"] = build_provenance(
        result.get("provenance_breakdown", []), SOURCES_SOURCES
    )
    for key in breakdowns:
        metrics[key] = _by_id(result, key)
    metrics["total"] = db["sources"].estimated_document_count()
    return metrics


def last_db_update(db: Any) -> int:
    """``time`` of the latest ``log`` entry: the release identifier; 0 when empty."""
    doc = db["log"].find_one(sort=[("time", -1)], projection={"time": 1})
    return int(doc["time"]) if doc else 0


def compute_quality_metrics(db: Any) -> dict[str, Any]:
    """Document stored in ``impactu.quality_metrics`` for the Kahi release in ``db``."""
    db_update = last_db_update(db)
    if not db_update:
        raise RuntimeError(f"{db.name}.log is empty: the release cannot be identified")
    log.info("Computing quality metrics for %s (db_update=%d)", db.name, db_update)
    doc: dict[str, Any] = {"db_update": db_update}
    for key, compute in (
        ("works_collection", works_metrics),
        ("person_collection", person_metrics),
        ("affiliations_collection", affiliations_metrics),
        ("sources_collection", sources_metrics),
    ):
        started = time.monotonic()
        doc[key] = compute(db)
        log.info("  %s: %.0f s", key, time.monotonic() - started)
    # News travel inside the release since news_linking; older releases have none (None, not 0).
    names = set(db.list_collection_names())
    doc["news_count"] = (
        db["news_urls_collection"].estimated_document_count()
        if "news_urls_collection" in names
        else None
    )
    doc["projects_count"] = db["projects"].estimated_document_count()
    doc["patents_count"] = db["patents"].estimated_document_count()
    doc["computed_at"] = int(datetime.now(tz=UTC).timestamp())
    return doc


def write_quality_metrics(doc: dict[str, Any], path: Path) -> None:
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def store_quality_metrics(impactu_db: Any, doc: dict[str, Any]) -> None:
    """Insert or replace the record of ``doc["db_update"]``."""
    missing = [key for key in REQUIRED_KEYS if key not in doc]
    if missing:
        raise ValueError(f"quality metrics document without {missing}")
    impactu_db["quality_metrics"].replace_one({"db_update": doc["db_update"]}, doc, upsert=True)


def prepare_backfill(doc: dict[str, Any], existing: dict[str, Any] | None) -> dict[str, Any]:
    """``doc`` ready to replace ``existing`` without moving it in the history."""
    if not existing:
        raise RuntimeError(f"no record with db_update={doc['db_update']} to backfill")
    prepared = {**doc, "computed_at": existing["computed_at"]}
    if prepared.get("news_count") is None and existing.get("news_count") is not None:
        # Releases before news_linking: keep the count the record had.
        prepared["news_count"] = existing["news_count"]
    return prepared


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@contextlib.contextmanager
def ssh_tunnel(
    ssh_target: list[str], remote_port: int = 27017, timeout: float = 60
) -> Iterator[str]:
    """Forward a free local port to ``127.0.0.1:remote_port`` on the server; yields a URI."""
    port = _free_port()
    command = [
        "ssh",
        "-N",
        "-o",
        "BatchMode=yes",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "ServerAliveInterval=30",
        "-L",
        f"127.0.0.1:{port}:127.0.0.1:{remote_port}",
        *ssh_target,
    ]
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + timeout
        while True:
            if process.poll() is not None:
                raise RuntimeError(
                    f"ssh exited with code {process.returncode}: {' '.join(command)}"
                )
            try:
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise RuntimeError(
                        f"ssh tunnel did not open port {port} within {timeout:.0f} s"
                    ) from None
                time.sleep(0.5)
        yield f"mongodb://127.0.0.1:{port}/?directConnection=true"
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


def publish_quality_metrics(
    doc: dict[str, Any],
    mongo_uri: str,
    kahi_db_name: str = "kahi",
    impactu_db_name: str = "impactu",
    force: bool = False,
    dry_run: bool = False,
    backfill_dir: Path | None = None,
) -> None:
    """Store ``doc`` where ``mongo_uri`` points, only if that server serves the release."""
    from pymongo import MongoClient

    client: Any = MongoClient(mongo_uri, serverSelectionTimeoutMS=20000)
    try:
        records = client[impactu_db_name]["quality_metrics"]
        existing = records.find_one({"db_update": doc["db_update"]})
        print("existing record:", f"computed_at={existing['computed_at']}" if existing else "none")
        if backfill_dir:
            doc = prepare_backfill(doc, existing)
            print(
                f"backfill keeps computed_at={doc['computed_at']}, news_count={doc['news_count']}"
            )
        else:
            served = last_db_update(client[kahi_db_name])
            print(f"served {kahi_db_name} db_update={served}; metrics db_update={doc['db_update']}")
            if served != doc["db_update"] and not force:
                raise RuntimeError(
                    f"{kahi_db_name} serves db_update={served}, not {doc['db_update']}: the "
                    "metrics belong to another release (use --force to store them anyway)"
                )
        if dry_run:
            print("DRY RUN - nothing was written")
            return
        if backfill_dir:
            backfill_dir.mkdir(parents=True, exist_ok=True)
            backup = (
                backfill_dir
                / f"replaced_{impactu_db_name}_{doc['db_update']}_{int(time.time())}.json"
            )
            backup.write_text(
                json.dumps(existing, ensure_ascii=False, indent=2, default=str) + "\n",
                encoding="utf-8",
            )
            print(f"replaced record saved in {backup}")
        store_quality_metrics(client[impactu_db_name], doc)
        print(
            f"stored; {impactu_db_name}.quality_metrics has {records.count_documents({})} records"
        )
    finally:
        client.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compute and publish ImpactU quality metrics.")
    commands = parser.add_subparsers(dest="command", required=True)

    compute = commands.add_parser("compute", help="Metrics of Kahi databases into JSON files.")
    compute.add_argument("--db", required=True, nargs="+", help="e.g. kahi_dev_W04112026_DH")
    output = compute.add_mutually_exclusive_group(required=True)
    output.add_argument("--out", type=Path, help="JSON file (one database).")
    output.add_argument("--out-dir", type=Path, help="Directory for quality_metrics_<db>.json.")
    compute.add_argument("--mongo-uri", default="mongodb://localhost:27017")

    publish = commands.add_parser(
        "publish", help="Store a metrics JSON in impactu.quality_metrics."
    )
    publish.add_argument("--metrics", required=True, type=Path)
    where = publish.add_mutually_exclusive_group(required=True)
    where.add_argument("--target", choices=sorted(SSH_TARGETS), help="Through an SSH tunnel.")
    where.add_argument("--mongo-uri", help="Direct connection instead of a tunnel.")
    publish.add_argument("--kahi-db", default="kahi", help="Kahi database served by the target.")
    publish.add_argument("--force", action="store_true", help="Skip the db_update check.")
    publish.add_argument(
        "--backfill",
        action="store_true",
        help="Recompute a past release: replace its record keeping its computed_at.",
    )
    publish.add_argument("--backup-dir", type=Path, default=Path("quality_metrics_backfill"))
    publish.add_argument("--dry-run", action="store_true")

    args = parser.parse_args(argv)
    if args.command == "compute":
        from pymongo import MongoClient

        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
        if args.out and len(args.db) > 1:
            raise SystemExit("--out takes one database; use --out-dir")
        outputs = (
            [args.out]
            if args.out
            else [args.out_dir / f"quality_metrics_{n}.json" for n in args.db]
        )
        client: Any = MongoClient(args.mongo_uri)
        available = set(client.list_database_names())
        for name, out in zip(args.db, outputs, strict=True):
            if name not in available:
                raise SystemExit(f"database {name} does not exist")
            if out.exists():
                raise SystemExit(f"{out} already exists")
        for name, out in zip(args.db, outputs, strict=True):
            doc = compute_quality_metrics(client[name])
            out.parent.mkdir(parents=True, exist_ok=True)
            write_quality_metrics(doc, out)
            print(f"OK - {out} (db_update={doc['db_update']})", flush=True)
        return 0

    doc = json.loads(args.metrics.read_text(encoding="utf-8"))
    options: dict[str, Any] = {
        "kahi_db_name": args.kahi_db,
        "force": args.force,
        "dry_run": args.dry_run,
        "backfill_dir": args.backup_dir if args.backfill else None,
    }
    if args.mongo_uri:
        publish_quality_metrics(doc, args.mongo_uri, **options)
    else:
        with ssh_tunnel(SSH_TARGETS[args.target]) as uri:
            publish_quality_metrics(doc, uri, **options)
    print("OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
