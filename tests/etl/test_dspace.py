import sys
from pathlib import Path
from typing import Any

import mongomock
from mongomock.collection import BulkOperationBuilder

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from config.oxomoc_colombia_config import endpoints  # noqa: E402
from dags.dspace_capture import persist_repository_identity, persist_repository_ror  # noqa: E402

# Workaround for mongomock bug with pymongo 4.x bulk_write
# https://github.com/mongomock/mongomock/issues/812
_builder_cls: Any = BulkOperationBuilder
if hasattr(_builder_cls, "add_update") and not getattr(_builder_cls, "_colav_patched", False):
    _original_add_update = _builder_cls.add_update

    def _patched_add_update(self, filter, doc, upsert=False, multi=False, **kwargs):
        kwargs.pop("sort", None)
        return _original_add_update(self, filter, doc, upsert, multi, **kwargs)

    _builder_cls.add_update = _patched_add_update
    _builder_cls._colav_patched = True


def test_persist_repository_ror_enriches_identity_document():
    client: Any = mongomock.MongoClient()
    client.oxomoc_colombia.dspace_fucsalud_identity.insert_one(
        {"base_url": "https://repositorio.fucsalud.edu.co/oai/request"}
    )

    matched = persist_repository_ror(
        client,
        "oxomoc_colombia",
        "dspace_fucsalud",
        "https://ror.org/02yr3f298",
    )

    identity = client.oxomoc_colombia.dspace_fucsalud_identity.find_one()
    assert matched == 1
    assert identity["ror"] == "https://ror.org/02yr3f298"


def test_persist_repository_ror_does_not_create_missing_identity():
    client: Any = mongomock.MongoClient()

    matched = persist_repository_ror(
        client, "oxomoc_colombia", "dspace_missing", "https://ror.org/example"
    )

    assert matched == 0
    assert client.oxomoc_colombia.dspace_missing_identity.count_documents({}) == 0


def test_corrected_repository_rors_are_stable():
    expected = {
        "dspace_uniandes": "https://ror.org/02mhbdp94",
        "dspace_pedagogica": "https://ror.org/04cmc9894",
        "dspace_udes": "https://ror.org/04n6qsf08",
        "dspace_uac": "https://ror.org/05gqfsf87",
        "dspace_usta": "https://ror.org/01x628269",
        "dspace_lasalle": "https://ror.org/0474gxy81",
        "dspace_univalle": "https://ror.org/00jb9vg53",
        "dspace_ibero": "https://ror.org/04331z002",
        "dspace_uniajc": "https://ror.org/030v7ct83",
        "dspace_universidadean": "https://ror.org/00tncsy16",
        "dspace_minciencias": "https://ror.org/03fd5ne08",
        "dspace_uajs": "https://ror.org/03ven1671",
        "dspace_icanh": "https://ror.org/04nagxm86",
    }

    assert {name: endpoints[name]["ror"] for name in expected} == expected
    assert "dspace_upn" not in endpoints
    for name in ("dspace_ccb", "dspace_car", "dspace_artesaniasdecolombia", "dspace_cinde"):
        assert endpoints[name]["ror"] == ""


def test_persist_repository_identity_stores_ror_and_openalex_source():
    client: Any = mongomock.MongoClient()
    client.oxomoc_colombia.dspace_areandina_identity.insert_one(
        {"base_url": "https://digitk.areandina.edu.co"}
    )

    matched = persist_repository_identity(
        client,
        "oxomoc_colombia",
        "dspace_areandina",
        {
            "ror": "https://ror.org/01hb6tn62",
            "openalex_source": "https://openalex.org/S7407055425",
            "url": "x",
        },
    )

    identity = client.oxomoc_colombia.dspace_areandina_identity.find_one()
    assert matched == 1
    assert identity["ror"] == "https://ror.org/01hb6tn62"
    assert identity["openalex_source"] == "https://openalex.org/S7407055425"
    assert "url" not in identity


def test_configured_openalex_sources_are_openalex_source_ids():
    configured = {
        name: cfg["openalex_source"]
        for name, cfg in endpoints.items()
        if cfg.get("openalex_source")
    }
    assert len(configured) >= 68
    assert all(value.startswith("https://openalex.org/S") for value in configured.values())
    assert configured["dspace_areandina"] == "https://openalex.org/S7407055425"


def _counts(pending: int, records: int, invalid: int = 0, errors: int = 0) -> dict[str, int]:
    return {"pending": pending, "records": records, "invalid": invalid, "errors": errors}


def test_harvest_counts_reads_checkpoint_and_outputs():
    from dags.dspace_capture import harvest_counts

    db: Any = mongomock.MongoClient()["oxomoc_colombia"]
    db.dspace_x_identifiers.insert_many(
        [
            {"_id": "a", "downloaded": False, "deleted": False},
            {"_id": "b", "downloaded": 1, "deleted": False},
            {"_id": "c", "downloaded": False, "deleted": True},
        ]
    )
    db.dspace_x_records.insert_one({"_id": "b"})
    assert harvest_counts(db, "dspace_x") == _counts(1, 1)


def test_harvest_outcome_fails_when_nothing_was_processed():
    import pytest

    from dags.dspace_capture import check_harvest_outcome

    with pytest.raises(RuntimeError, match="no record was processed"):
        check_harvest_outcome("dspace_udea", _counts(401, 45785), _counts(401, 45785))


def test_harvest_outcome_fails_when_every_request_errored():
    import pytest

    from dags.dspace_capture import check_harvest_outcome

    with pytest.raises(RuntimeError, match="every GetRecord request failed"):
        check_harvest_outcome("dspace_usta", _counts(10, 5, 0, 2), _counts(0, 5, 0, 12))


def test_harvest_outcome_accepts_progress_and_empty_checkpoints():
    from dags.dspace_capture import check_harvest_outcome

    delta = check_harvest_outcome("dspace_unal", _counts(127, 70359, 0, 0), _counts(2, 70480, 1, 3))
    assert delta == {"pending": -125, "records": 121, "invalid": 1, "errors": 3}
    assert check_harvest_outcome("dspace_x", _counts(0, 9), _counts(0, 9))["records"] == 0


def test_set_oai_user_agent_replaces_pyoai_header_once(monkeypatch):
    import types
    import urllib.request

    from dags.dspace_capture import USER_AGENT, set_oai_user_agent

    seen = []
    fake_client = types.ModuleType("oaipmh.client")
    fake_client.retrieveFromUrlWaiting = lambda request, **kw: seen.append(  # type: ignore[attr-defined]
        request.get_header("User-agent")
    )
    fake_pkg = types.ModuleType("oaipmh")
    fake_pkg.client = fake_client  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "oaipmh", fake_pkg)
    monkeypatch.setitem(sys.modules, "oaipmh.client", fake_client)

    set_oai_user_agent()
    set_oai_user_agent()  # idempotent: no double wrapping
    request = urllib.request.Request("https://x/oai", headers={"User-Agent": "pyoai"})
    fake_client.retrieveFromUrlWaiting(request)  # type: ignore[attr-defined]

    assert seen == [USER_AGENT]
    assert USER_AGENT.startswith("ImpactU-CoLaV/")


def test_sync_format_checkpoint_queues_only_new_identifiers():
    from dags.dspace_capture import format_db_name, sync_format_checkpoint

    client: Any = mongomock.MongoClient()
    source = client.oxomoc_colombia
    target = client[format_db_name("oxomoc_colombia", "xoai")]
    source.dspace_udea_identifiers.insert_many(
        [
            {
                "_id": "oai:bibliotecadigital.udea.edu.co:10495/32339",
                "downloaded": 1,
                "deleted": False,
            },
            {"_id": "oai:x:2", "downloaded": 1, "deleted": True},
            {"_id": "oai:x:3", "downloaded": False, "deleted": False},
        ]
    )
    source.dspace_udea_identity.insert_one(
        {"repository_name": "UdeA", "ror": "https://ror.org/03bp5hc83"}
    )
    target.dspace_udea_identifiers.insert_one({"_id": "oai:x:3", "downloaded": 1, "deleted": False})

    assert target.name == "oxomoc_colombia_xoai"
    assert sync_format_checkpoint(source, target, "dspace_udea") == {"inserted": 2, "updated": 0}
    new = target.dspace_udea_identifiers.find_one(
        {"_id": "oai:bibliotecadigital.udea.edu.co:10495/32339"}
    )
    assert new["downloaded"] is False and new["deleted"] is False
    assert target.dspace_udea_identifiers.find_one({"_id": "oai:x:2"})["deleted"] is True
    assert target.dspace_udea_identifiers.find_one({"_id": "oai:x:3"})["downloaded"] == 1
    assert target.dspace_udea_identity.find_one()["ror"] == "https://ror.org/03bp5hc83"
    assert sync_format_checkpoint(source, target, "dspace_udea") == {"inserted": 0, "updated": 0}


XOAI_RECORD = """<OAI-PMH><GetRecord><record><header><identifier>oai:x:1</identifier></header>
<metadata><metadata xmlns="http://www.lyncode.com/xoai">
<element name="dc"><element name="title"><field name="value">Titulo</field></element></element>
<element name="bundles"><element name="bundle"><field name="name">LICENSE</field>
<element name="bitstreams"><element name="bitstream"><field name="name">license.txt</field>
</element></element></element></element>
<element name="license"><field name="bin">Tk9URTogUExBQ0UgWU9VUiBPV04gTElDRU5TRSBIRVJF</field></element>
</metadata></metadata></record></GetRecord></OAI-PMH>"""


def test_strip_xoai_license_keeps_metadata_and_license_bitstream():
    import pytest

    xmltodict = pytest.importorskip("xmltodict")
    from dags.dspace_capture import strip_xoai_license

    record = strip_xoai_license(xmltodict.parse(XOAI_RECORD))
    elements = record["OAI-PMH"]["GetRecord"]["record"]["metadata"]["metadata"]["element"]
    assert [e["@name"] for e in elements] == ["dc", "bundles"]
    assert "license.txt" in str(elements[1])
    assert "Tk9URT" not in str(record)
    dim: dict[str, Any] = {"OAI-PMH": {"GetRecord": {"record": {"metadata": {"dim:dim": {}}}}}}
    assert strip_xoai_license(dim) == dim


def test_requeue_retryable_errors_resets_only_transient_failures():
    from dags.dspace_capture import harvest_counts, requeue_retryable_errors

    db: Any = mongomock.MongoClient().oxomoc_colombia
    db.dspace_unilibre_identifiers.insert_many(
        [
            {"_id": "oai:repository.unilibre.edu.co:10901/7809", "downloaded": 1, "deleted": False},
            {"_id": "oai:x:2", "downloaded": 1, "deleted": False},
            {"_id": "oai:x:3", "downloaded": 1, "deleted": False},
        ]
    )
    db.dspace_unilibre_errors.insert_many(
        [
            {
                "identifier": "oai:repository.unilibre.edu.co:10901/7809",
                "item_type": "record",
                "msg": "<urlopen error [Errno 104] Connection reset by peer>",
            },
            {"identifier": "oai:x:2", "item_type": "record", "msg": "HTTP Error 500: 500"},
            {"identifier": "oai:x:3", "item_type": "record", "msg": "HTTP Error 404: Not Found"},
        ]
    )

    assert requeue_retryable_errors(db, "dspace_unilibre") == 2
    assert harvest_counts(db, "dspace_unilibre")["pending"] == 2
    assert [e["identifier"] for e in db.dspace_unilibre_errors.find()] == ["oai:x:3"]
    assert db.dspace_unilibre_identifiers.find_one({"_id": "oai:x:3"})["downloaded"] == 1
    assert requeue_retryable_errors(db, "dspace_unilibre") == 0


def test_preflight_endpoint_raises_on_identify_and_prefix_errors(monkeypatch):
    import pytest

    from dags import dspace_capture

    class FakeClient:
        fail_identify = False

        def __init__(self, url: str, force_http_get: bool = True) -> None:
            self.url = url

        def identify(self) -> None:
            if FakeClient.fail_identify:
                raise ValueError("XMLSyntaxError")

        def listMetadataFormats(self) -> list[tuple[str, str, str]]:  # noqa: N802
            return [("oai_dc", "", ""), ("dim", "", "")]

    fake_module = type(sys)("oaipmh.client")
    fake_module.Client = FakeClient  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "oaipmh.client", fake_module)
    monkeypatch.setattr(dspace_capture, "ensure_oxomoc_import", lambda: None)

    dspace_capture.preflight_endpoint("https://x/server/oai/request", "dim")
    with pytest.raises(RuntimeError, match="not offered"):
        dspace_capture.preflight_endpoint("https://x/server/oai/request", "xoai")
    FakeClient.fail_identify = True
    with pytest.raises(RuntimeError, match="Identify failed"):
        dspace_capture.preflight_endpoint("https://x/oai/request", "dim")


class FakeHeader:
    """pyoai header as returned by ListIdentifiers."""

    def __init__(self, identifier: str, datestamp: Any, deleted: bool = False) -> None:
        self._identifier, self._datestamp, self._deleted = identifier, datestamp, deleted

    def identifier(self) -> str:
        return self._identifier

    def datestamp(self) -> Any:
        return self._datestamp

    def isDeleted(self) -> bool:  # noqa: N802
        return self._deleted

    def setSpec(self) -> list[str]:  # noqa: N802
        return []


CAR_MODIFIED = "oai:sie.car.gov.co:20.500.11786/40027"
CAR_RESTORED = "oai:sie.car.gov.co:20.500.11786/34055"


def test_merge_listed_identifiers_queues_new_and_changed_records():
    from datetime import datetime

    from dags.dspace_capture import merge_listed_identifiers

    collection: Any = mongomock.MongoClient().oxomoc_colombia.dspace_car_identifiers
    collection.insert_many(
        [
            {"_id": CAR_MODIFIED, "datestamp": datetime(2024, 12, 29, 8, 1, 14), "downloaded": 1},
            {"_id": CAR_RESTORED, "datestamp": datetime(2022, 9, 20), "deleted": True},
            {"_id": "oai:x:same", "datestamp": datetime(2024, 1, 1), "deleted": False},
            {"_id": "oai:x:gone", "datestamp": datetime(2024, 1, 1), "downloaded": 1},
        ]
    )
    for doc in collection.find():
        collection.update_one({"_id": doc["_id"]}, {"$set": {"deleted": doc.get("deleted", False)}})
    headers = [
        FakeHeader(CAR_MODIFIED, datetime(2025, 2, 25, 16, 3, 56)),
        FakeHeader(CAR_RESTORED, datetime(2025, 2, 26, 19, 20, 55)),
        FakeHeader("oai:x:same", datetime(2024, 1, 1)),
        FakeHeader("oai:x:gone", datetime(2025, 3, 1), deleted=True),
        FakeHeader("oai:x:new", datetime(2025, 3, 2)),
        FakeHeader("oai:null:10726/3020", datetime(2025, 3, 2)),
    ]

    counts = merge_listed_identifiers(collection, headers, label="dspace_car", batch_size=2)

    assert counts == {
        "listed": 6,
        "new": 1,
        "modified": 1,
        "restored": 1,
        "deleted": 1,
        "skipped": 1,
    }
    modified = collection.find_one({"_id": CAR_MODIFIED})
    assert modified["datestamp"] == datetime(2025, 2, 25, 16, 3, 56)
    assert modified["downloaded"] is False and modified["modified"] is True
    restored = collection.find_one({"_id": CAR_RESTORED})
    assert restored["deleted"] is False and restored["modified"] is True
    gone = collection.find_one({"_id": "oai:x:gone"})
    assert gone["deleted"] is True and gone["downloaded"] == 1 and "modified" not in gone
    assert "modified" not in collection.find_one({"_id": "oai:x:same"})
    assert collection.find_one({"_id": "oai:x:new"})["downloaded"] is False
    assert collection.count_documents({"_id": "oai:null:10726/3020"}) == 0
    assert merge_listed_identifiers(collection, headers)["new"] == 0


def test_merge_listed_identifiers_saves_progress_when_the_listing_is_cut():
    import urllib.error
    from datetime import datetime

    import pytest

    from dags.dspace_capture import merge_listed_identifiers

    def listing():
        yield FakeHeader("oai:ridum.umanizales.edu.co:20.500.12746/1", datetime(2025, 1, 1))
        yield FakeHeader("oai:ridum.umanizales.edu.co:20.500.12746/2", datetime(2025, 1, 2))
        raise urllib.error.HTTPError("https://ridum", 429, "Too Many Requests", {}, None)  # type: ignore[arg-type]

    collection: Any = mongomock.MongoClient().oxomoc_colombia.dspace_umanizales_identifiers
    with pytest.raises(urllib.error.HTTPError):
        merge_listed_identifiers(collection, listing())
    assert collection.count_documents({"downloaded": False}) == 2


def test_stash_and_restore_keep_the_old_version_when_the_new_one_fails():
    from dags.dspace_capture import (
        harvest_counts,
        restore_unreplaced_records,
        stash_modified_records,
    )

    db: Any = mongomock.MongoClient().oxomoc_colombia
    db.dspace_car_identifiers.insert_many(
        [
            {"_id": CAR_MODIFIED, "downloaded": False, "deleted": False, "modified": True},
            {"_id": "oai:x:failed", "downloaded": False, "deleted": False, "modified": True},
            {"_id": "oai:x:other", "downloaded": 1, "deleted": False},
        ]
    )
    db.dspace_car_records.insert_many(
        [
            {"_id": CAR_MODIFIED, "version": "2024-12-29"},
            {"_id": "oai:x:failed", "version": "old"},
            {"_id": "oai:x:other", "version": "old"},
        ]
    )

    assert stash_modified_records(db, "dspace_car") == 2
    assert harvest_counts(db, "dspace_car")["records"] == 1
    # Harvest: the modified record arrives in its new version, the other GetRecord fails.
    db.dspace_car_records.insert_one({"_id": CAR_MODIFIED, "version": "2025-02-25"})
    db.dspace_car_identifiers.update_many({}, {"$set": {"downloaded": 1}})

    assert restore_unreplaced_records(db, "dspace_car") == {"replaced": 1, "restored": 1}
    assert db.dspace_car_records.find_one({"_id": CAR_MODIFIED})["version"] == "2025-02-25"
    assert db.dspace_car_records.find_one({"_id": "oai:x:failed"})["version"] == "old"
    assert "modified" not in db.dspace_car_identifiers.find_one({"_id": CAR_MODIFIED})
    assert db.dspace_car_identifiers.find_one({"_id": "oai:x:failed"})["modified"] is True
    assert db.dspace_car_previous.count_documents({}) == 0
    assert harvest_counts(db, "dspace_car")["records"] == 3


def test_sync_format_checkpoint_propagates_changes_to_the_extra_format():
    from datetime import datetime

    from dags.dspace_capture import sync_format_checkpoint

    client: Any = mongomock.MongoClient()
    source, target = client.oxomoc_colombia, client.oxomoc_colombia_xoai
    source.dspace_car_identifiers.insert_many(
        [
            {"_id": CAR_MODIFIED, "datestamp": datetime(2025, 2, 25), "deleted": False},
            {"_id": "oai:x:gone", "datestamp": datetime(2025, 3, 1), "deleted": True},
            {"_id": "oai:x:same", "datestamp": datetime(2024, 1, 1), "deleted": False},
        ]
    )
    target.dspace_car_identifiers.insert_many(
        [
            {"_id": CAR_MODIFIED, "datestamp": datetime(2024, 12, 29), "deleted": False},
            {"_id": "oai:x:gone", "datestamp": datetime(2024, 1, 1), "deleted": False},
            {"_id": "oai:x:same", "datestamp": datetime(2024, 1, 1), "deleted": False},
        ]
    )
    target.dspace_car_identifiers.update_many({}, {"$set": {"downloaded": 1}})

    assert sync_format_checkpoint(source, target, "dspace_car") == {"inserted": 0, "updated": 2}
    modified = target.dspace_car_identifiers.find_one({"_id": CAR_MODIFIED})
    assert modified["downloaded"] is False and modified["modified"] is True
    assert target.dspace_car_identifiers.find_one({"_id": "oai:x:gone"})["deleted"] is True
    assert target.dspace_car_identifiers.find_one({"_id": "oai:x:same"})["downloaded"] == 1


def _throttled(retry_after: str | None) -> Any:
    import urllib.error

    headers = {"Retry-After": retry_after} if retry_after else {}
    return urllib.error.HTTPError("https://ridum", 429, "Too Many Requests", headers, None)  # type: ignore[arg-type]


def test_request_policy_paces_requests_and_waits_on_429():
    import urllib.request

    import pytest

    from dags.dspace_capture import OaiRequestPolicy, retry_after_seconds

    now = [0.0]
    sleeps: list[float] = []
    policy = OaiRequestPolicy()

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    policy.clock = lambda: now[0]
    policy.sleep = fake_sleep
    policy.configure({"calls": 1, "secs": 2}, retry_throttled=True)
    request = urllib.request.Request("https://ridum.umanizales.edu.co/server/oai/request")
    responses: list[Any] = [_throttled("7"), "page 1", "page 2"]

    def retrieve(req: Any) -> Any:
        response = responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    assert policy.call(retrieve, request) == "page 1"
    assert policy.call(retrieve, request) == "page 2"
    assert sleeps == [7.0, 2.0]

    policy.configure()  # harvest task: no pacing, 429 is not retried
    responses[:] = [_throttled(None)]
    with pytest.raises(Exception, match="429"):
        policy.call(retrieve, request)
    assert retry_after_seconds(None) == 120.0
    assert retry_after_seconds("Wed, 21 Oct 2026 07:28:00 GMT") == 120.0
    assert retry_after_seconds("3600") == 600.0


def test_create_checkpoint_keeps_identity_and_progress_when_listing_fails(monkeypatch):
    from datetime import datetime

    import pymongo
    import pytest

    from dags import dspace_capture

    client: Any = mongomock.MongoClient()

    class FakeIdentity:
        def repositoryName(self) -> str:  # noqa: N802
            return "RIDUM"

        def adminEmails(self) -> list[str]:  # noqa: N802
            return []

        def baseURL(self) -> str:  # noqa: N802
            return "https://ridum.umanizales.edu.co/server/oai/request"

        def protocolVersion(self) -> str:  # noqa: N802
            return "2.0"

        def earliestDatestamp(self) -> datetime:  # noqa: N802
            return datetime(2015, 1, 1)

        def granularity(self) -> str:
            return "YYYY-MM-DDThh:mm:ssZ"

    class FakeClient:
        def __init__(self, url: str, force_http_get: bool = True) -> None:
            pass

        def identify(self) -> FakeIdentity:
            return FakeIdentity()

        def listIdentifiers(self, metadataPrefix: str):  # noqa: N802, N803
            yield FakeHeader("oai:ridum.umanizales.edu.co:20.500.12746/1", datetime(2025, 1, 1))
            raise _throttled(None)

    fake_module = type(sys)("oaipmh.client")
    fake_module.Client = FakeClient  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "oaipmh.client", fake_module)
    monkeypatch.setattr(pymongo, "MongoClient", lambda uri: client)
    monkeypatch.setattr(dspace_capture, "ensure_oxomoc_import", lambda: None)
    monkeypatch.setattr(dspace_capture, "preflight_endpoint", lambda url, prefix: None)
    cfg = {
        **endpoints["dspace_umanizales"],
        "checkpoint": {"enabled": True},
    }
    monkeypatch.setattr(dspace_capture, "load_config", lambda: {"dspace_umanizales": cfg})

    try:
        with pytest.raises(Exception, match="429"):
            dspace_capture.create_checkpoint(
                "dspace_umanizales",
                mongo_conn_id=None,  # type: ignore[arg-type]
                mongodb_uri="mongodb://localhost",
                mongo_db="oxomoc_colombia",
            )
        assert dspace_capture.REQUEST_POLICY.min_interval == 2.0
        assert dspace_capture.REQUEST_POLICY.retry_throttled is True
    finally:
        dspace_capture.REQUEST_POLICY.configure()

    db = client.oxomoc_colombia
    identity = db.dspace_umanizales_identity.find_one()
    assert identity["repository_name"] == "RIDUM"
    assert identity["ror"] == endpoints["dspace_umanizales"]["ror"]
    assert db.dspace_umanizales_identity.count_documents({}) == 1
    assert db.dspace_umanizales_identifiers.count_documents({"downloaded": False}) == 1


def test_refresh_repository_identity_keeps_one_document_and_its_id():
    from dags.dspace_capture import persist_repository_identity, refresh_repository_identity

    class FakeIdentity:
        def repositoryName(self) -> str:  # noqa: N802
            return "SIE - CAR"

        def adminEmails(self) -> list[str]:  # noqa: N802
            return []

        def baseURL(self) -> str:  # noqa: N802
            return "https://sie.car.gov.co/server/oai/request"

        def protocolVersion(self) -> str:  # noqa: N802
            return "2.0"

        def earliestDatestamp(self) -> None:  # noqa: N802
            return None

        def granularity(self) -> str:
            return "YYYY-MM-DDThh:mm:ssZ"

    class FakeClient:
        def identify(self) -> FakeIdentity:
            return FakeIdentity()

    client: Any = mongomock.MongoClient()
    db = client.oxomoc_colombia
    db.dspace_car_identity.insert_many([{"repository_name": "old"}, {"repository_name": "dup"}])
    first_id = db.dspace_car_identity.find_one()["_id"]

    snapshots = []
    for _ in range(2):
        refresh_repository_identity(db, "dspace_car", FakeClient())
        persist_repository_identity(client, "oxomoc_colombia", "dspace_car", {"ror": ""})
        snapshots.append(list(db.dspace_car_identity.find()))

    assert len(snapshots[0]) == 1 and snapshots[0] == snapshots[1]
    assert snapshots[1][0]["_id"] == first_id
    assert snapshots[1][0]["repository_name"] == "SIE - CAR"
