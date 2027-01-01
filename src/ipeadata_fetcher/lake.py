"""Universal Hive Parquet Lake converter for ipeadata-fetcher.

O Parquet é tipado (``quantilica.schema_version`` 2). Cada dataset tem um contrato de
colunas, empacotado em ``contratos/<dataset_id>.columns.toml`` e lido por
:func:`contrato`: ele dá o nome de cada coluna no lake, casa-a com a chave do JSON
(``nome_na_fonte``) e diz como é lida (``data`` como ``date``, ``valor`` como
``float64``, instantes em UTC, indicadores lógicos). Os códigos (série, tema,
território, país) ficam como texto. Uma chave do JSON que o contrato não declara é
erro, e um valor que não converte, além da tolerância do contrato, também.

Nas séries de valores, ``VALDATA`` chega como a meia-noite com o fuso de Brasília
(``2020-01-01T00:00:00-03:00``, ou ``-02:00`` no horário de verão); o contrato a lê
direto com o formato ``ymd_zero``, que guarda a data local escrita (sem converter o
fuso) e recusa uma hora diferente de zero. O ``ano`` da partição sai dos 4 primeiros
caracteres do mesmo texto.

Este módulo é a porta de entrada: guarda o :class:`IpeadataLakeConverter` e reexporta
os nomes dos módulos ``lake_*``.
"""

from __future__ import annotations

import json  # noqa: F401
import logging  # noqa: F401
import os  # noqa: F401
import re  # noqa: F401
import tempfile  # noqa: F401
import unicodedata  # noqa: F401
from collections.abc import Sequence
from contextlib import ExitStack, suppress  # noqa: F401
from dataclasses import dataclass, field  # noqa: F401
from functools import cache  # noqa: F401
from pathlib import Path, PurePosixPath  # noqa: F401
from typing import Any  # noqa: F401

try:
    import polars as pl
    import pyarrow.parquet as pq  # noqa: F401
    from quantilica.analytics.lake import (
        META_MEMBERS,  # noqa: F401
        ConvertResult,
        GroupMember,  # noqa: F401
        LakeWriter,
        footer_from_metadata,  # noqa: F401
        origin_matches,  # noqa: F401
        output_id,  # noqa: F401
        sha256_file,  # noqa: F401
    )
    from quantilica.analytics.lake_comum import load_packaged_contract, one_line  # noqa: F401
    from quantilica.analytics.lake_tipos import conform_polars  # noqa: F401
    from quantilica.analytics.schema import DataContract  # noqa: F401
    from quantilica.core.lake import (
        HIVE_DEFAULT_PARTITION,  # noqa: F401
        SCHEMA_VERSION,
        DatasetDescriptor,
        Planned,
        encode_partition_value,  # noqa: F401
        file_key,
        parse_partition_path,  # noqa: F401
        partition_dir,  # noqa: F401
        partition_types_for,
        select_current,  # noqa: F401
    )
    from quantilica.core.manifests import MANIFEST_SIDECAR_SUFFIX
except ImportError as exc:
    raise ImportError(
        "ipeadata_fetcher.lake requer o extra 'analysis': "
        "uv add 'ipeadata-fetcher[analysis]' "
        "--index https://index.quantilica.com/simple/"
    ) from exc

from ipeadata_fetcher.lake_comum import (
    _DIMENSOES_BRUTO,  # noqa: F401
    CONTRACT_VERSION,  # noqa: F401
    CONTRACTS_PACKAGE,  # noqa: F401
    CONVERTER_VERSION,  # noqa: F401
    DATASETS,  # noqa: F401
    ERROR_LIMIT,  # noqa: F401
    SOURCE_ID,  # noqa: F401
    VALORES_KEYS,  # noqa: F401
    _norm_col,  # noqa: F401
    _partition_value,  # noqa: F401
    _read_json_items,  # noqa: F401
    contrato,  # noqa: F401
    logger,  # noqa: F401
)
from ipeadata_fetcher.lake_grupos import (
    _chave_do_grupo,  # noqa: F401
    _saidas_da_serie,  # noqa: F401
    _slug,  # noqa: F401
)
from ipeadata_fetcher.lake_periodicidade import (
    _Periodicidades,  # noqa: F401
    _periodicidades,  # noqa: F401
    _periodicidades_do_df,  # noqa: F401
)
from ipeadata_fetcher.lake_pulo import (
    _nunca_lida,  # noqa: F401
    _pular_sem_ler_bruto,  # noqa: F401
)
from ipeadata_fetcher.lake_rodapes import (
    _drop_stale_groups,  # noqa: F401
    _footer,  # noqa: F401
    _lake_state,  # noqa: F401
    _LakeState,  # noqa: F401
    _old_layout_leftovers,  # noqa: F401
    _prune_empty_dirs,  # noqa: F401
    _remove_legacy_series,  # noqa: F401
)
from ipeadata_fetcher.lake_selecao import (
    _PRIORIDADE_PASTAS,  # noqa: F401
    _TAMANHO_DE_RESPOSTA_VAZIA,  # noqa: F401
    _brutos,  # noqa: F401
    _mais_recente_entre_pastas,  # noqa: F401
    _Selecao,  # noqa: F401
    _selecionar_brutos,  # noqa: F401
    _sem_valores,  # noqa: F401
)
from ipeadata_fetcher.lake_series import (
    _prepare_series,  # noqa: F401
    _Prepared,  # noqa: F401
    _Serie,  # noqa: F401
    _Slices,  # noqa: F401
    _tipar,  # noqa: F401
    _year,  # noqa: F401
)
from ipeadata_fetcher.lake_valores import (
    ALLOW_PRUNE_ENV,  # noqa: F401
    MAX_MISSING_ABS,  # noqa: F401
    MAX_MISSING_FRAC,  # noqa: F401
    _convert_valores,  # noqa: F401
)


def _with_ativa(df: pl.DataFrame) -> pl.DataFrame:
    """Coluna ``ativa`` (bool) de ``serstatus``: ``A`` ou ausente é ativa."""
    if "serstatus" not in df.columns:
        return df.with_columns(pl.lit(True).alias("ativa"))
    status = pl.col("serstatus").cast(pl.Utf8).str.strip_chars().str.to_uppercase()
    return df.with_columns(
        status.is_in(["A", ""]).fill_null(True).alias("ativa"),
    )


class IpeadataLakeConverter:
    """Converts Ipeadata JSON snapshots and series into Universal Hive Parquet Lake."""

    def __init__(self, source_id: str = SOURCE_ID) -> None:
        self.source_id = source_id

    def datasets(self) -> list[str]:
        """Return available dataset identifiers."""
        return list(DATASETS)

    def inventory(self, input_dir: Path) -> list[Planned]:
        """O que o conversor faz com cada bruto, para a cobertura da auditoria.

        Usa a mesma seleção de :meth:`convert` (``_selecionar_brutos``):

        * dimensões vigentes geram o Parquet do dataset de mesmo nome (``metadados``
          e ``series`` vão para ``series``);
        * versão antiga (há outra mais nova na mesma pasta) e cópia de uma série
          que tem outra mais recente em outra pasta (``macro/`` e ``series/``, por
          exemplo) são ``superado``: a série tem um destino só no lake, com a cópia
          mais recente;
        * resposta sem nenhum valor (``{"value": []}``) não tem linha para gravar:
          ``nao_tabular``, o motivo mais próximo que o contrato oferece;
        * as demais séries devem gerar Parquet; o dataset (``valores`` ou
          ``valores_regional``) só se sabe lendo as linhas e fica em aberto.

        Sidecars ``*.manifest.json`` não entram. O arquivo de estado do fetcher
        (nome com ``_`` na frente) é ``nao_tabular``.
        """
        input_path = Path(input_dir)
        if not input_path.is_dir():
            return []
        selecao = _selecionar_brutos(input_path)
        planned: list[Planned] = [
            Planned(f, skip_reason="superado") for f in selecao.antigos
        ]
        planned += [Planned(f, skip_reason="superado") for f in selecao.repetidos]
        for f in selecao.dimensoes:
            stem = file_key(f).lower()
            dataset = "series" if stem in ("metadados", "series") else stem
            planned.append(Planned(f, dataset=dataset))
        for f in selecao.valores:
            if _sem_valores(f):
                planned.append(Planned(f, skip_reason="nao_tabular"))
            else:
                planned.append(Planned(f))
        planned += [
            Planned(f, skip_reason="nao_tabular")
            for f in input_path.rglob("_*.json")
            if f.is_file() and not f.name.endswith(MANIFEST_SIDECAR_SUFFIX)
        ]
        return planned

    def convert(
        self,
        input_dir: Path,
        lake_dir: Path,
        *,
        datasets: Sequence[str] | None = None,
        force: bool = False,
    ) -> ConvertResult:
        res = ConvertResult()
        input_path = Path(input_dir)
        lake_path = Path(lake_dir)

        if not input_path.is_dir():
            res.errors.append(f"diretório '{input_path}' não existe")
            return res

        target_datasets = set(datasets or DATASETS)

        # Initialize writers for dimensions (unpartitioned)
        writers: dict[str, LakeWriter] = {}
        for dim in ("series", "temas", "territorios", "paises"):
            if dim in target_datasets:
                desc = DatasetDescriptor(
                    source_id=self.source_id,
                    dataset_id=dim,
                    alias=dim,
                    partition_keys=[],
                    partition_types={},
                    schema_version=SCHEMA_VERSION,
                )
                writers[dim] = LakeWriter(
                    lake_path / self.source_id / dim, desc, force=force
                )

        # Initialize writers for values
        if "valores" in target_datasets:
            desc_val = DatasetDescriptor(
                source_id=self.source_id,
                dataset_id="valores",
                alias="valores",
                partition_keys=VALORES_KEYS["valores"],
                partition_types=partition_types_for(VALORES_KEYS["valores"]),
                schema_version=SCHEMA_VERSION,
            )
            writers["valores"] = LakeWriter(
                lake_path / self.source_id / "valores", desc_val, force=force
            )

        if "valores_regional" in target_datasets:
            desc_reg = DatasetDescriptor(
                source_id=self.source_id,
                dataset_id="valores_regional",
                alias="valores_regional",
                partition_keys=VALORES_KEYS["valores_regional"],
                partition_types=partition_types_for(VALORES_KEYS["valores_regional"]),
                schema_version=SCHEMA_VERSION,
            )
            writers["valores_regional"] = LakeWriter(
                lake_path / self.source_id / "valores_regional", desc_reg, force=force
            )

        # Find current raw files (a mesma seleção que ``inventory`` declara)
        selecao = _selecionar_brutos(input_path)
        pastas_da_serie = selecao.pastas_da_serie
        for repetido in selecao.repetidos:
            logger.info(
                "Ipeadata %s/%s: há cópia mais recente da série em outra pasta; "
                "ignorada",
                repetido.parent.name,
                repetido.name,
            )
        active_files = sorted(selecao.dimensoes + selecao.valores)

        # Periodicidade real de cada serie, do arquivo de metadados (PERNOME): só é
        # lida (do lake ou do bruto) se algum dataset de valores está no alvo.
        periodicidades = _Periodicidades(
            [f for f in active_files if file_key(f).lower() in ("metadados", "series")],
            lake_path / self.source_id / "series",
            force=force,
        )

        # First convert dimensions
        for raw_file in active_files:
            stem = file_key(raw_file).lower()
            dim_key = None
            if stem in ("metadados", "series"):
                dim_key = "series"
            elif stem in ("temas", "territorios", "paises"):
                dim_key = stem

            if dim_key and dim_key in writers:
                # Já no lake com este sha256: nem abre o JSON. A dimensão segue
                # contada como convertida a cada execução (ver CHANGELOG).
                try:
                    em_dia = writers[dim_key].is_current(
                        raw_file, contract=contrato(dim_key)
                    )
                except OSError as exc:
                    logger.debug("Ipeadata %s: sha256 indisponível (%s)", raw_file, exc)
                    em_dia = False
                if em_dia:
                    res.converted += 1
                    continue
                items = _read_json_items(raw_file)
                if not items:
                    continue
                try:
                    df = pl.DataFrame(items, infer_schema_length=None)
                    df = df.rename({c: _norm_col(c) for c in df.columns})
                    if dim_key == "series":
                        df = _with_ativa(df)
                    writers[dim_key].write_polars(
                        df,
                        src=raw_file,
                        contract=contrato(dim_key),
                        converter="ipeadata-fetcher",
                    )
                    res.converted += 1
                except Exception as exc:
                    res.errors.append(
                        f"Erro ao converter dimensão {dim_key} ({raw_file.name}): "
                        f"{one_line(exc, ERROR_LIMIT)}"
                    )

        # Valores: um Parquet por (dataset, base|nivel, periodicidade, ano), com todas
        # as séries que têm observações naquele ano. Uma tarefa só de dimensões não
        # abre nenhuma série (antes lia todas para descartar o resultado).
        if any(d in writers for d in VALORES_KEYS):
            _convert_valores(
                [
                    f
                    for f in active_files
                    if file_key(f).lower() not in _DIMENSOES_BRUTO and f.is_file()
                ],
                writers,
                periodicidades,
                pastas_da_serie,
                res,
            )

        return res


converter = IpeadataLakeConverter()
