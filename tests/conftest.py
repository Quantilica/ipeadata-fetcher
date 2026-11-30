"""Pytest configuration and fixtures for ipeadata-fetcher."""

from __future__ import annotations

import pytest

from ipeadata_fetcher import catalog

_SERIES_OFFLINE = [
    {
        "SERCODIGO": "PRECOS_IPCAG",
        "SERNOME": "IPCA - geral - índice",
        "BASNOME": "Macroeconômico",
        "PERNOME": "Mensal",
        "SERSTATUS": "A",
    },
    {
        "SERCODIGO": "ADH_IDHM",
        "SERNOME": "IDHM",
        "BASNOME": "Regional",
        "PERNOME": "Decenal",
        "SERSTATUS": "A",
    },
]


@pytest.fixture(autouse=True)
def catalogo_offline(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sem rede por padrão: o catálogo OData (~4.000 séries) vem de uma lista curta.

    Sem isto, ``list`` e ``sync padrao`` baixam e renderizam o catálogo inteiro (rede
    e segundos de tabela). Os testes que precisam de outro conteúdo trocam a função
    de novo com ``monkeypatch``; os marcados ``network`` seguem com a real.
    """
    if request.node.get_closest_marker("network"):
        return
    monkeypatch.setattr(catalog, "_fetch_all_series", lambda: _SERIES_OFFLINE)
