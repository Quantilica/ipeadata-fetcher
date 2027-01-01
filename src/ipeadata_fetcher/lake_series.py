"""Uma série: leitura, tipagem pelo contrato e fatias por grupo.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
from quantilica.analytics.lake_tipos import conform_polars
from quantilica.core.lake import file_key

from ipeadata_fetcher.lake_comum import (
    _norm_col,
    _partition_value,
    _read_json_items,
    contrato,
    logger,
)


@dataclass
class _Prepared:
    """Uma série pronta para o lake: linhas normalizadas e destino de cada uma."""

    #: linhas tipadas pelo contrato, mais as colunas de partição (``chave``,
    #: ``periodicidade`` e ``ano``)
    df: pl.DataFrame
    dataset: str
    periodicidade: str | None
    #: coluna da primeira chave de partição em ``df`` (``base`` ou ``nivel``)
    chave: str
    #: contagem de valores que viraram nulo por falha de conversão, na série toda
    cast_nulls: dict[str, int] = field(default_factory=dict)
    cast_report: dict[str, dict[str, Any]] = field(default_factory=dict)
    #: colunas do contrato que o bruto não trouxe
    missing: list[str] = field(default_factory=list)


def _year(data: pl.Expr) -> pl.Expr:
    """Ano (int) dos 4 primeiros caracteres de ``data``; nulo se não for AAAA-."""
    return (
        pl.when(data.str.contains(r"^\d{4}-"))
        .then(data.str.slice(0, 4).cast(pl.Int64, strict=False))
        .otherwise(None)
    )


def _prepare_series(
    raw_file: Path,
    pastas: set[str],
    periodicidades: dict[str, str | None],
    *,
    quiet: bool = False,
) -> _Prepared | None:
    """Lê o JSON de uma série e o tipa pelo contrato; ``None`` sem nada a converter.

    Antes do contrato, o conversor fixa o que o JSON não garante: o texto das colunas
    de texto, ``valvalor`` em ``Float64`` quando numérico (séries só com valores
    inteiros inferiam ``Int64``, e um grupo guarda um esquema só). O ``ano`` da partição
    sai de ``valdata`` (o contrato lê a data com o fuso). O resultado tem as
    colunas do contrato, na ordem dele, e as de partição (``base`` ou ``nivel``,
    ``periodicidade`` e ``ano``).

    Raises:
        TiposError: A série tem uma chave que o contrato não declara ou um valor que
            não converte (acima da tolerância do contrato).
    """
    log = logger.debug if quiet else logger.warning
    items = _read_json_items(raw_file)
    if not items:
        log(
            "Ipeadata %s/%s: série sem nenhum valor (lista vazia); nada a converter",
            raw_file.parent.name,
            raw_file.name,
        )
        return None
    df = pl.DataFrame(items, infer_schema_length=None)
    df = df.rename({c: _norm_col(c) for c in df.columns})
    if "valdata" not in df.columns or "valvalor" not in df.columns:
        log(
            "Ipeadata %s/%s: resposta sem VALDATA e VALVALOR; série ignorada",
            raw_file.parent.name,
            raw_file.name,
        )
        return None

    # Tipos: texto nas colunas de texto; valvalor decimal se numérico (ou todo nulo).
    textos = [
        c for c in ("sercodigo", "valdata", "nivnome", "tercodigo") if c in df.columns
    ]
    df = df.with_columns(*(pl.col(c).cast(pl.Utf8) for c in textos))
    if df.schema["valvalor"].is_numeric() or df.schema["valvalor"] == pl.Null:
        df = df.with_columns(pl.col("valvalor").cast(pl.Float64))

    # 1. Data: ``valdata`` segue como veio (``AAAA-MM-DDT00:00:00-03:00``); o contrato a
    #    lê com ``ymd_zero``. O ``valvalor`` segue como veio (número ou, se a série
    #    for alfanumérica, texto que o contrato recusa).
    # 2. Clean empty strings in nivnome and tercodigo to null
    for col in ("nivnome", "tercodigo"):
        if col in df.columns:
            df = df.with_columns(
                pl.when(pl.col(col).str.strip_chars() == "")
                .then(None)
                .otherwise(pl.col(col))
                .alias(col)
            )
        else:
            df = df.with_columns(pl.lit(None).cast(pl.Utf8).alias(col))

    # Determine whether regional or macro/social:
    has_nivel = df.select(pl.col("nivnome").is_not_null().any()).item()
    is_regional = "regional" in pastas or bool(has_nivel)

    # Periodicidade vem dos metadados da serie, nunca fixa.
    sercodigo = file_key(raw_file)
    if "sercodigo" in df.columns:
        codes = df["sercodigo"].drop_nulls().unique().to_list()
        if len(codes) == 1:
            sercodigo = str(codes[0])
    periodicidade = periodicidades.get(sercodigo)
    if periodicidade is None:
        log(
            "Ipeadata %s: sem periodicidade nos metadados; particao de "
            "quarentena periodicidade=__HIVE_DEFAULT_PARTITION__",
            raw_file.name,
        )
    df = df.with_columns(
        pl.lit(periodicidade, dtype=pl.Utf8).alias("periodicidade"),
        _year(pl.col("valdata")).alias("ano"),
    )
    invalidas = df["ano"].null_count()
    if invalidas:
        # Nunca vai para uma pasta de quarentena de ano: a série é erro de leitura.
        raise ValueError(
            f"{invalidas} linha(s) sem data AAAA-MM-DD em VALDATA "
            f"(de {df.height}); série não convertida"
        )
    if is_regional:
        # Nivel territorial real por linha (um arquivo mistura
        # Municipios, AMC..., Estados, Brasil).
        df = df.with_columns(
            pl.col("nivnome")
            .map_elements(_partition_value, return_dtype=pl.Utf8)
            .alias("nivel")
        )
        if not quiet and df["nivel"].null_count():
            logger.warning(
                "Ipeadata %s: %d linha(s) sem NIVNOME na particao de "
                "quarentena nivel=__HIVE_DEFAULT_PARTITION__",
                raw_file.name,
                df["nivel"].null_count(),
            )
        return _tipar(df, "valores_regional", periodicidade, "nivel")
    base = "social" if "social" in pastas else "macro"
    return _tipar(
        df.with_columns(pl.lit(base).alias("base")), "valores", periodicidade, "base"
    )


def _tipar(
    df: pl.DataFrame, dataset: str, periodicidade: str | None, chave: str
) -> _Prepared:
    """Aplica o contrato do dataset às colunas de dados; as de partição seguem junto."""
    chaves = [chave, "periodicidade", "ano"]
    conformado = conform_polars(df.drop(chaves), contrato(dataset))
    tipado = conformado.data
    assert isinstance(tipado, pl.DataFrame)
    return _Prepared(
        tipado.with_columns(df.select(chaves)),
        dataset,
        periodicidade,
        chave,
        dict(conformado.cast_nulls),
        dict(conformado.cast_report),
        list(conformado.missing),
    )


@dataclass
class _Serie:
    """O que se sabe de uma série do bruto antes de escrever qualquer grupo."""

    raw_file: Path
    key: str
    sha256: str
    pastas: set[str]
    dataset: str
    #: (primeira chave, periodicidade, ano) -> número de linhas
    destinos: dict[tuple[str | None, str | None, int | None], int]
    #: grupos (``output_id``) que as linhas da série ocupam: vai no rodapé de cada
    #: grupo em que ela é membro, para o próximo build saber se algum falta
    saidas: list[str] = field(default_factory=list)
    #: falhas de conversão da série toda (``Conformed``), gravadas em cada grupo dela
    cast_nulls: dict[str, int] = field(default_factory=dict)
    cast_report: dict[str, dict[str, Any]] = field(default_factory=dict)
    missing: list[str] = field(default_factory=list)
    ok: bool = True
    escrita: bool = False


class _Slices:
    """Fatias por grupo de cada série, em Parquet temporário, geradas sob demanda.

    Uma série entra em um grupo por ano; reler e normalizar o JSON para cada ano seria
    quadrático. A primeira vez que um grupo pede a série, ela é lida uma vez e
    gravada em fatias (uma por destino); os grupos seguintes só leem a fatia. O
    diretório sai ao fim da conversão.
    """

    def __init__(self, periodicidades: dict[str, str | None]) -> None:
        self._tmp = tempfile.TemporaryDirectory(
            prefix="ipeadata-",
            dir=os.environ.get("QUANTILICA_LAKE_SCRATCH") or None,
        )
        self.periodicidades = periodicidades
        self._done: dict[Path, dict[tuple, Path]] = {}

    def close(self) -> None:
        self._tmp.cleanup()

    def get(self, serie: _Serie, destino: tuple) -> Path:
        fatias = self._done.get(serie.raw_file)
        if fatias is None:
            prepared = _prepare_series(
                serie.raw_file, serie.pastas, self.periodicidades, quiet=True
            )
            if prepared is None:
                raise ValueError(f"{serie.raw_file.name}: sem linhas na releitura")
            fatias = {}
            pasta = Path(self._tmp.name) / f"{len(self._done):06d}"
            pasta.mkdir()
            df = prepared.df
            chaves = [prepared.chave, "periodicidade", "ano"]
            for i, (valores, part) in enumerate(
                df.partition_by(chaves, as_dict=True, maintain_order=True).items()
            ):
                path = pasta / f"{i:05d}.parquet"
                part.drop(chaves).write_parquet(path, compression="zstd")
                fatias[valores] = path
            self._done[serie.raw_file] = fatias
        return fatias[destino]
