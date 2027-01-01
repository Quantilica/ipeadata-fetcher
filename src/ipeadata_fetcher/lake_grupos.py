"""Nome e identificação dos grupos de valores.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from quantilica.analytics.lake import output_id

from ipeadata_fetcher.lake_comum import VALORES_KEYS


def _slug(value: Any) -> str:
    return "sem" if value is None else str(value)


def _chave_do_grupo(dataset: str, p1: str | None, per: str | None) -> str:
    """Nome do arquivo agrupado, sem o ano (que está na pasta ``ano=``)."""
    return "_".join([dataset, _slug(p1), _slug(per)])


def _saidas_da_serie(
    dataset: str, destinos: Sequence[tuple[str | None, str | None, int | None]]
) -> list[str]:
    """Grupos do lake (``output_id``) que uma série com estes destinos alimenta."""
    keys = VALORES_KEYS[dataset]
    return sorted(
        {
            output_id(
                {keys[0]: p1, keys[1]: per, keys[2]: ano},
                _chave_do_grupo(dataset, p1, per),
            )
            for p1, per, ano in destinos
        }
    )
