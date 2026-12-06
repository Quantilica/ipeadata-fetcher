"""Metadados da origem no sidecar: o OData não manda data, o catálogo manda."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import httpx2
import pytest
from quantilica.cli.sdk import FetcherApp
from quantilica.core.http import HttpClient
from quantilica.core.manifests import read_sidecar_source_meta

from ipeadata_fetcher import backfill
from ipeadata_fetcher.catalog import _series_to_entries
from ipeadata_fetcher.client import IpeadataClient
from ipeadata_fetcher.plugin import fetcher

URL = "https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='X')"
BODY = json.dumps({"value": [{"VALDATA": "2024-01-01", "VALVALOR": 1}]}).encode()


def _client(headers: dict[str, str] | None = None) -> IpeadataClient:
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, content=BODY, headers=headers or {})

    http = HttpClient(attempts=1, transport=httpx2.MockTransport(handler))
    return IpeadataClient(client=http)


def test_download_resource_grava_source_meta_com_a_data_do_catalogo(tmp_path) -> None:
    dest = tmp_path / "X@20260930.json"
    when = dt.datetime(2026, 9, 30, 13, 0, tzinfo=dt.UTC)
    _client(
        {"Content-Type": "application/json", "Date": "Wed, 02 Dec 2026 10:00:00 GMT"}
    ).download_resource(URL, dest, source_modified=when, modified_source="catalogo")
    meta = read_sidecar_source_meta(dest)
    assert meta is not None
    assert meta.last_modified == "2026-09-30T13:00:00Z"
    assert meta.modified_source == "catalogo"
    assert meta.content_type == "application/json"
    assert meta.server_date == "2026-12-02T10:00:00Z"
    assert meta.requested_url == URL
    # O arquivo não muda: o conteúdo é o do servidor, byte a byte.
    assert dest.read_bytes() == BODY


def test_download_resource_nao_deixa_remote_nos_metadados_gerais(tmp_path) -> None:
    dest = tmp_path / "X.json"
    _client().download_resource(URL, dest)
    sidecar = json.loads((tmp_path / "X.json.manifest.json").read_text())
    assert "remote_last_modified" not in sidecar["metadata"]
    assert sidecar["sha256"]


def test_download_resource_sem_data_registra_coleta(tmp_path) -> None:
    dest = tmp_path / "X.json"
    _client().download_resource(URL, dest)
    meta = read_sidecar_source_meta(dest)
    assert meta is not None
    assert meta.last_modified is None
    assert meta.modified_source == "coleta"


def test_last_modified_do_servidor_vence_a_data_do_catalogo(tmp_path) -> None:
    dest = tmp_path / "X.json"
    _client(
        {"Last-Modified": "Sun, 06 Dec 2026 09:30:00 GMT", "ETag": '"abc"'}
    ).download_resource(
        URL,
        dest,
        source_modified=dt.datetime(2020, 1, 1, tzinfo=dt.UTC),
        modified_source="catalogo",
    )
    meta = read_sidecar_source_meta(dest)
    assert meta is not None
    assert meta.last_modified == "2026-12-06T09:30:00Z"
    assert meta.modified_source == "header"
    assert meta.etag == '"abc"'


def test_entradas_do_catalogo_levam_a_data_como_metadado() -> None:
    com, sem = _series_to_entries(
        [
            {"SERCODIGO": "A", "SERATUALIZACAO": "2026-09-30T10:00:00.000-03:00"},
            {"SERCODIGO": "B", "SERATUALIZACAO": None},
        ]
    )
    assert com["source_modified"] == "2026-09-30T10:00:00.000-03:00"
    assert com["modified_source"] == "catalogo"
    assert "source_modified" not in sem
    assert "modified_source" not in sem


def test_catalog_origin_normaliza_para_utc() -> None:
    got = backfill.catalog_origin("2026-09-30T10:00:00.000-03:00")
    assert got == {
        "source_modified": dt.datetime(2026, 9, 30, 13, 0, tzinfo=dt.UTC),
        "modified_source": "catalogo",
    }
    assert backfill.catalog_origin("2026-09-30T10:00:00")["source_modified"] == (
        dt.datetime(2026, 9, 30, 10, 0, tzinfo=dt.UTC)
    )
    assert backfill.catalog_origin("") == {}
    assert backfill.catalog_origin(None) == {}
    assert backfill.catalog_origin("ontem") == {}


def test_backfill_passa_a_seratualizacao_ao_download(tmp_path: Path) -> None:
    seen: dict[str, dict[str, Any]] = {}

    class Api:
        def download_resource(self, url: str, dest: Path, **kw: Any) -> None:
            code = url.split("SERCODIGO='")[1].split("'")[0]
            seen[code] = kw
            Path(dest).write_text('{"value": [{"v": 1}]}')

    series = [
        {"SERCODIGO": "A", "SERATUALIZACAO": "2026-09-30T10:00:00.000-03:00"},
        {"SERCODIGO": "B"},
    ]
    backfill.run_backfill(series, Api(), tmp_path, today="20261206", workers=1)
    assert seen["A"] == {
        "source_modified": dt.datetime(2026, 9, 30, 13, 0, tzinfo=dt.UTC),
        "modified_source": "catalogo",
    }
    assert seen["B"] == {}


@pytest.mark.skipif(
    not hasattr(FetcherApp, "_source_origin_kwargs"),
    reason="exige um quantilica-cli que repassa os metadados da origem",
)
class TestSync:
    def _entry(self, **extra: Any) -> dict[str, Any]:
        (entry,) = _series_to_entries(
            [
                {
                    "SERCODIGO": "X",
                    "BASNOME": "Social",
                    "SERATUALIZACAO": "2026-09-30T10:00:00.000-03:00",
                    **extra,
                }
            ]
        )
        return entry

    def test_sync_grava_a_data_do_catalogo(self, tmp_path, monkeypatch) -> None:
        monkeypatch.setattr(fetcher, "client", _client().client)
        out = fetcher.download_entry(self._entry(), tmp_path, force=True)
        meta = read_sidecar_source_meta(out)
        assert meta is not None
        assert meta.last_modified == "2026-09-30T13:00:00Z"
        assert meta.modified_source == "catalogo"

    def test_sem_data_no_catalogo_vale_coleta(self, tmp_path, monkeypatch) -> None:
        monkeypatch.setattr(fetcher, "client", _client().client)
        entry = self._entry(SERATUALIZACAO=None)
        out = fetcher.download_entry(entry, tmp_path, force=True)
        meta = read_sidecar_source_meta(out)
        assert meta is not None
        assert meta.last_modified is None
        assert meta.modified_source == "coleta"


def test_manifest_url_e_a_pedida_mesmo_com_redirecionamento(tmp_path) -> None:
    final = "https://www.ipeadata.gov.br/api/odata4/outro"

    def handler(request: httpx2.Request) -> httpx2.Response:
        if request.url.path.endswith("ValoresSerie(SERCODIGO='X')"):
            return httpx2.Response(302, headers={"Location": final})
        return httpx2.Response(200, content=BODY)

    http = HttpClient(attempts=1, transport=httpx2.MockTransport(handler))
    dest = tmp_path / "X.json"
    IpeadataClient(client=http).download_resource(URL, dest)
    sidecar = json.loads((tmp_path / "X.json.manifest.json").read_text())
    assert sidecar["url"] == URL
    meta = read_sidecar_source_meta(dest)
    assert meta is not None and meta.requested_url == URL
