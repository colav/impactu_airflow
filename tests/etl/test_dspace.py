import sys
from pathlib import Path
from typing import Any

import mongomock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from config.oxomoc_colombia_config import endpoints  # noqa: E402
from dags.dspace_capture import persist_repository_identity, persist_repository_ror  # noqa: E402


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
    assert sync_format_checkpoint(source, target, "dspace_udea") == 2
    new = target.dspace_udea_identifiers.find_one(
        {"_id": "oai:bibliotecadigital.udea.edu.co:10495/32339"}
    )
    assert new["downloaded"] is False and new["deleted"] is False
    assert target.dspace_udea_identifiers.find_one({"_id": "oai:x:2"})["deleted"] is True
    assert target.dspace_udea_identifiers.find_one({"_id": "oai:x:3"})["downloaded"] == 1
    assert target.dspace_udea_identity.find_one()["ror"] == "https://ror.org/03bp5hc83"
    assert sync_format_checkpoint(source, target, "dspace_udea") == 0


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
