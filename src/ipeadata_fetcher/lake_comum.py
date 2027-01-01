"""Constantes, logger, contratos e a leitura básica do JSON.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

import json
import logging
import re
import unicodedata
from functools import cache
from pathlib import Path
from typing import Any

from quantilica.analytics.lake_comum import load_packaged_contract
from quantilica.analytics.schema import DataContract

logger = logging.getLogger("ipeadata_fetcher.lake")
SOURCE_ID = "ipeadata"
_DIMENSOES_BRUTO = ("metadados", "series", "temas", "territorios", "paises")
DATASETS = ["series", "temas", "territorios", "paises", "valores", "valores_regional"]


#: Partição dos valores: a primeira chave e a periodicidade vêm da série (ou do nível
#: territorial da linha) e ``ano`` vem da data de cada observação.
VALORES_KEYS = {
    "valores": ["base", "periodicidade", "ano"],
    "valores_regional": ["nivel", "periodicidade", "ano"],
}


#: Versões gravadas em cada membro de grupo; subir uma reconverte os valores.
#: ``CONVERTER_VERSION`` sobe também quando muda o que decide o destino de uma série
#: sem que o bruto mude: a partição (chaves, ``ano``, periodicidade), o dataset
#: (``valores`` ou ``valores_regional``) ou o nome do grupo. O build sem mudança
#: confere o destino registrado só pela pasta do bruto e pelos metadados; sem o
#: aumento, o lake gravado com a regra antiga nunca seria reorganizado.
CONTRACT_VERSION = 3
CONVERTER_VERSION = "1"
CONTRACTS_PACKAGE = "ipeadata_fetcher"


@cache
def contrato(dataset_id: str) -> DataContract:
    """Devolve o contrato de colunas empacotado de ``dataset_id`` (com cache).

    O contrato é ``contratos/<dataset_id>.columns.toml`` dentro do pacote, lido por
    :mod:`importlib.resources` para funcionar também a partir de um wheel. A versão de
    ``valores`` e ``valores_regional`` é ``CONTRACT_VERSION``.

    Raises:
        FileNotFoundError: O dataset não tem contrato empacotado.
        ContratoInvalido: O contrato quebra as regras de um contrato tipado.
    """
    return load_packaged_contract(CONTRACTS_PACKAGE, dataset_id)


#: Corte, em caracteres, da mensagem de erro no relatório da conversão.
ERROR_LIMIT = 600


def _norm_col(col_name: str) -> str:
    s = unicodedata.normalize("NFKD", col_name)
    s = s.encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-z0-9]+", "_", s.lower()).strip("_")


def _read_json_items(file_path: Path) -> list[dict[str, Any]]:
    """Read JSON file and return items list (handles OData wrapping)."""
    with open(file_path, encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        items = data.get("value", [])
        if isinstance(items, list):
            return items
    elif isinstance(data, list):
        return data
    return []


def _partition_value(value: Any, *, lower: bool = False) -> str | None:
    """Valor de partição seguro (sem acento/espaço/barra); ``None`` se vazio.

    ``None`` vira ``__HIVE_DEFAULT_PARTITION__`` (quarentena) no lake.
    """
    if value is None:
        return None
    text = unicodedata.normalize("NFKD", str(value))
    text = text.encode("ascii", "ignore").decode("ascii").strip()
    text = re.sub(r"[^A-Za-z0-9\-]+", "_", text).strip("_")
    if not text:
        return None
    return text.lower() if lower else text
