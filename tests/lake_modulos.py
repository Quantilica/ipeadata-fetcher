"""A fachada ``ipeadata_fetcher.lake`` e os seus módulos, para os testes."""

from __future__ import annotations

import importlib
from typing import Any

import pytest

NOMES = (
    "lake",
    "lake_comum",
    "lake_grupos",
    "lake_periodicidade",
    "lake_pulo",
    "lake_rodapes",
    "lake_selecao",
    "lake_series",
    "lake_valores",
)


def remendar(monkeypatch: pytest.MonkeyPatch, nome: str, valor: Any) -> None:
    """Troca ``nome`` em todo módulo do lake que o tem.

    Cada módulo enxerga os próprios globais: trocar só na fachada não muda o que o
    código dos outros chama.
    """
    modulos = [importlib.import_module(f"ipeadata_fetcher.{m}") for m in NOMES]
    donos = [m for m in modulos if nome in vars(m)]
    assert donos, nome
    for modulo in donos:
        monkeypatch.setattr(modulo, nome, valor)
