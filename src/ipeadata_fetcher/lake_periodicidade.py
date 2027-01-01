"""Periodicidade de cada série, dos metadados.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import polars as pl
from quantilica.analytics.lake import origin_matches, sha256_file
from quantilica.core.lake import file_key

from ipeadata_fetcher.lake_comum import (
    _partition_value,
    _read_json_items,
    contrato,
    logger,
)


def _periodicidades(meta_items: list[dict[str, Any]]) -> dict[str, str | None]:
    """``SERCODIGO -> periodicidade`` (``PERNOME`` do OData) normalizada."""
    result: dict[str, str | None] = {}
    for item in meta_items:
        code = item.get("SERCODIGO")
        if code:
            result[str(code)] = _partition_value(
                item.get("PERNOME") or item.get("SERPERIODICIDADE"), lower=True
            )
    return result


def _periodicidades_do_df(df: pl.DataFrame) -> dict[str, str | None]:
    """Como ``_periodicidades``, mas sobre a dimensão ``series`` já no lake.

    O Parquet da dimensão tem ``codigo_serie`` e ``nome_periodicidade`` (o ``SERCODIGO``
    e o ``PERNOME`` do JSON), então dá o mesmo mapa sem reabrir o bruto.
    """
    result: dict[str, str | None] = {}
    for row in df.select("codigo_serie", "nome_periodicidade").iter_rows(named=True):
        code = row.get("codigo_serie")
        if code:
            result[str(code)] = _partition_value(
                row.get("nome_periodicidade"), lower=True
            )
    return result


class _Periodicidades:
    """``SERCODIGO -> periodicidade``, calculada só quando alguém precisa.

    ``barata`` evita abrir o JSON de metadados: se a dimensão ``series`` do lake
    já foi gravada a partir deste mesmo bruto (sha256 do rodapé), lê o mapa dela.
    Se não, ou se qualquer leitura falha, cai em ``bruta``, que lê os JSON.
    """

    def __init__(
        self, arquivos: Sequence[Path], series_dir: Path, *, force: bool
    ) -> None:
        self.arquivos = list(arquivos)
        self.series_dir = series_dir
        self.force = force
        self._bruta: dict[str, str | None] | None = None
        self._barata: dict[str, str | None] | None = None

    def bruta(self) -> dict[str, str | None]:
        if self._bruta is None:
            result: dict[str, str | None] = {}
            for raw_file in self.arquivos:
                result.update(_periodicidades(_read_json_items(raw_file)))
            self._bruta = result
        return self._bruta

    def barata(self) -> dict[str, str | None]:
        if self._barata is not None:
            return self._barata
        if self._bruta is not None:
            return self._bruta
        if not self.force:
            try:
                self._barata = self._do_lake()
            except Exception as exc:
                logger.debug("Ipeadata: metadados relidos do bruto (%s)", exc)
        if self._barata is None:
            self._barata = self.bruta()
        return self._barata

    def _do_lake(self) -> dict[str, str | None]:
        result: dict[str, str | None] = {}
        for raw_file in self.arquivos:
            key = file_key(raw_file)
            if not origin_matches(
                self.series_dir,
                key,
                sha256_file(raw_file),
                contract_version=contrato("series").version,
                contract=contrato("series"),
            ):
                raise LookupError(f"{key}: dimensão series do lake desatualizada")
            partes = [
                p
                for p in sorted(self.series_dir.glob("*.parquet"))
                if re.fullmatch(rf"{re.escape(key)}(-\d{{3}})?\.parquet", p.name)
            ]
            df = pl.concat(
                [pl.read_parquet(p, hive_partitioning=False) for p in partes],
                how="diagonal_relaxed",
            )
            result.update(_periodicidades_do_df(df))
        return result
