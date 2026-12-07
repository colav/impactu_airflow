"""Dehydrated copy of a Kahi release: the delivery collections without personal data.

The copy keeps the documents and indexes of ``COLLECTIONS_TO_COPY`` and changes only:

- ``person.related_works`` is emptied.
- Identity documents (``IDENTITY_DOCUMENT_SOURCES``) are removed from ``person.external_ids``
  and from every ``authors[].external_ids`` of ``AUTHOR_COLLECTIONS``.
- ``person`` is anonymized: ``birthplace`` keeps only ``country`` and ``marital_status``
  becomes null. Sex, degrees, names, public profiles, metrics and the staff ranking stay.

The source database is never modified.
"""

from __future__ import annotations

import logging
import re
from datetime import date
from typing import Any

log = logging.getLogger(__name__)

COLLECTIONS_TO_COPY = (
    "affiliations",
    "events",
    "log",
    # ImpactU news, linked to person without identity documents by the news_linking
    # stage of impactu_postcalculations.
    "news_media_collection",
    "news_professors_collection",
    "news_urls_collection",
    "patents",
    "person",
    "projects",
    "sources",
    "subjects",
    "works",
)
IDENTITY_DOCUMENT_SOURCES = (
    "Cédula de Ciudadanía",
    "Cédula de Extranjería",
    "Passport",
    "Pasaporte",
    "Tarjeta de Identidad",
)
AUTHOR_COLLECTIONS = ("works", "projects", "patents", "events")
PERSON_ANONYMIZATION = {"birthplace": "only country", "marital_status": None}
# Only these calculations collections are published; staging and run logs stay out.
CALCULATIONS_COLLECTIONS_TO_PUBLISH = ("affiliations", "person")


def week_of_month(value: date) -> int:
    """Seven-day block of the month, starting at one (1-7 is 1, 29-31 is 5)."""
    return ((value.day - 1) // 7) + 1


def database_prefix(source_db: str) -> str:
    """Remove a standard Kahi release suffix while preserving custom names."""
    without_dehydrated = re.sub(r"_W\d{8}_DH$", "", source_db)
    return re.sub(r"_\d{6}(?:_\d+)?$", "", without_dehydrated)


def default_target_name(
    source_db: str, reference_date: date, release_week: int | None = None
) -> str:
    """``<prefix>_W<week><MM><YYYY>_DH``, e.g. ``kahi_dev_W04112026_DH``."""
    week = release_week or week_of_month(reference_date)
    if not 1 <= week <= 5:
        raise ValueError("week must be between 1 and 5")
    return f"{database_prefix(source_db)}_W{week:02d}{reference_date:%m%Y}_DH"


def validate_names(source_db: str, calculations_db: str, target_db: str) -> None:
    """Fail unless the three database names are non-empty and different."""
    names = (source_db, calculations_db, target_db)
    if any(not isinstance(name, str) or not name.strip() for name in names):
        raise ValueError("database names must be non-empty strings")
    if len(set(names)) != len(names):
        raise ValueError("source, calculations and target databases must differ")


def collection_snapshot(db: Any, names: tuple[str, ...]) -> dict[str, dict[str, int]]:
    """Documents and indexes of each collection in ``names``; fails if one is missing."""
    missing = sorted(set(names) - set(db.list_collection_names()))
    if missing:
        raise RuntimeError(f"Missing collections in {db.name}: {missing}")
    return {
        name: {
            "documents": db[name].count_documents({}),
            "indexes": len(list(db[name].list_indexes())),
        }
        for name in names
    }


def unpublished_collections(db: Any, published: tuple[str, ...]) -> list[str]:
    """Collections of ``db`` outside ``published``.

    mongodump has no include list for several collections in one archive, so the
    publication list is enforced by excluding everything else.
    """
    return sorted(set(db.list_collection_names()) - set(published))


def _without_identity_documents(path: str) -> dict[str, Any]:
    """Keep ``path`` as it is unless it is an array; then drop identity documents."""
    return {
        "$cond": [
            {"$isArray": path},
            {
                "$filter": {
                    "input": path,
                    "as": "external_id",
                    "cond": {
                        "$not": [{"$in": ["$$external_id.source", list(IDENTITY_DOCUMENT_SOURCES)]}]
                    },
                }
            },
            path,
        ]
    }


def dehydration_stages(name: str) -> list[dict[str, Any]]:
    """Aggregation stages that remove what the delivery must not carry from ``name``."""
    if name == "person":
        return [
            {
                "$set": {
                    "related_works": [],
                    "external_ids": _without_identity_documents("$external_ids"),
                }
            },
            {
                "$set": {
                    "birthplace": {
                        "$cond": [
                            {
                                "$and": [
                                    {"$eq": [{"$type": "$birthplace"}, "object"]},
                                    {"$ne": [{"$type": "$birthplace.country"}, "missing"]},
                                ]
                            },
                            {"country": "$birthplace.country"},
                            {
                                "$cond": [
                                    {"$eq": [{"$type": "$birthplace"}, "object"]},
                                    {},
                                    "$birthplace",
                                ]
                            },
                        ]
                    },
                    "marital_status": None,
                }
            },
        ]
    if name in AUTHOR_COLLECTIONS:
        author = {
            "$cond": [
                {
                    "$and": [
                        {"$eq": [{"$type": "$$author"}, "object"]},
                        {"$isArray": "$$author.external_ids"},
                    ]
                },
                {
                    "$mergeObjects": [
                        "$$author",
                        {"external_ids": _without_identity_documents("$$author.external_ids")},
                    ]
                },
                "$$author",
            ]
        }
        return [
            {
                "$set": {
                    "authors": {
                        "$cond": [
                            {"$isArray": "$authors"},
                            {"$map": {"input": "$authors", "as": "author", "in": author}},
                            "$authors",
                        ]
                    }
                }
            }
        ]
    return []


def copy_collections(source: Any, target: Any, snapshot: dict[str, dict[str, int]]) -> None:
    """Copy each collection of ``snapshot`` into ``target`` with ``$out``, dehydrated."""
    for name, expected in snapshot.items():
        log.info("Copying %s (%d documents)", name, expected["documents"])
        pipeline = [{"$match": {}}, *dehydration_stages(name)]
        pipeline.append({"$out": {"db": target.name, "coll": name}})
        list(source[name].aggregate(pipeline, allowDiskUse=True))
        copied = target[name].count_documents({})
        if copied != expected["documents"]:
            raise RuntimeError(
                f"Count mismatch for {name}: source={expected['documents']}, target={copied}"
            )


def copy_indexes(source: Any, target: Any, names: tuple[str, ...]) -> None:
    """Recreate the source indexes of ``names`` in ``target``."""
    for name in names:
        for index in source[name].list_indexes():
            if index["name"] == "_id_":
                continue
            options = {k: v for k, v in index.items() if k not in {"v", "key", "ns"}}
            target[name].create_index(list(index["key"].items()), **options)


def verify_copy(source: Any, target: Any, snapshot: dict[str, dict[str, int]]) -> None:
    """Fail unless counts and indexes match and no personal data reached ``target``."""
    actual = set(target.list_collection_names())
    if actual != set(snapshot):
        raise RuntimeError(
            f"Unexpected target collections: actual={sorted(actual)}, expected={sorted(snapshot)}"
        )
    for name, expected in snapshot.items():
        target_count = target[name].count_documents({})
        if expected["documents"] != target_count:
            raise RuntimeError(
                f"Count mismatch for {name}: {expected['documents']} != {target_count}"
            )
        source_indexes = {i["name"]: list(i["key"].items()) for i in source[name].list_indexes()}
        target_indexes = {i["name"]: list(i["key"].items()) for i in target[name].list_indexes()}
        if source_indexes != target_indexes:
            raise RuntimeError(f"Index mismatch for {name}")
    identity = {"$in": list(IDENTITY_DOCUMENT_SOURCES)}
    for name in AUTHOR_COLLECTIONS:
        if name in snapshot and target[name].count_documents(
            {"authors.external_ids.source": identity}
        ):
            raise RuntimeError(f"Dehydrated {name} authors still carry identity documents")
    if "person" not in snapshot:
        return
    if target.person.count_documents({"external_ids.source": identity}):
        raise RuntimeError("Dehydrated persons still carry identity documents")
    if target.person.count_documents(
        {
            "$or": [
                {"birthplace.city": {"$exists": True}},
                {"birthplace.state": {"$exists": True}},
                {"marital_status": {"$ne": None}},
            ]
        }
    ):
        raise RuntimeError("Dehydrated persons still carry birthplace city/state or marital status")
    if target.person.count_documents({"related_works.0": {"$exists": True}}):
        raise RuntimeError("Dehydrated persons still contain related works")
    if target.person.count_documents({"related_works": {"$exists": False}}):
        raise RuntimeError("Dehydrated persons are missing related_works")
