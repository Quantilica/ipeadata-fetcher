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
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import unicodedata
from collections.abc import Sequence
from contextlib import ExitStack, suppress
from dataclasses import dataclass, field
from functools import cache
from importlib import resources
from pathlib import Path, PurePosixPath
from typing import Any

try:
    import polars as pl
    import pyarrow.parquet as pq
    from quantilica.analytics.lake import (
        META_MEMBERS,
        ConvertResult,
        GroupMember,
        LakeWriter,
        footer_from_metadata,
        origin_matches,
        output_id,
        sha256_file,
    )
    from quantilica.analytics.lake_tipos import conform_polars
    from quantilica.analytics.schema import DataContract
    from quantilica.core.lake import (
        HIVE_DEFAULT_PARTITION,
        SCHEMA_VERSION,
        DatasetDescriptor,
        Planned,
        encode_partition_value,
        file_key,
        parse_partition_path,
        partition_dir,
        partition_types_for,
        select_current,
    )
    from quantilica.core.manifests import MANIFEST_SIDECAR_SUFFIX
except ImportError as exc:
    raise ImportError(
        "ipeadata_fetcher.lake requer o extra 'analysis': "
        "uv add 'ipeadata-fetcher[analysis]' "
        "--index https://index.quantilica.com/simple/"
    ) from exc

logger = logging.getLogger(__name__)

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
CONTRACTS_DIR = "contratos"
CONTRACT_SUFFIX = ".columns.toml"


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
    recurso = (
        resources.files(CONTRACTS_PACKAGE)
        / CONTRACTS_DIR
        / f"{dataset_id}{CONTRACT_SUFFIX}"
    )
    if not recurso.is_file():
        raise FileNotFoundError(
            f"sem contrato de colunas empacotado para {dataset_id!r}"
        )
    return DataContract.from_toml(recurso.read_text(encoding="utf-8"))


def _uma_linha(exc: BaseException, limite: int = 600) -> str:
    """A mensagem de erro numa linha só, para que a coluna e os exemplos da falha de
    conversão não se percam (o motor lista as colunas nas linhas depois da primeira)."""
    partes = [linha.strip() for linha in str(exc).splitlines() if linha.strip()]
    texto = " ".join(partes) if partes else repr(exc)
    return texto if len(texto) <= limite else texto[: limite - 1] + "…"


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


#: Pastas do bruto que guardam valores; em empate de carimbo vence a primeira.
_PRIORIDADE_PASTAS = ("regional", "social", "macro", "series")


def _mais_recente_entre_pastas(files: Sequence[Path]) -> tuple[list[Path], list[Path]]:
    """Uma só cópia por série, mesmo que ela exista em mais de uma pasta.

    ``select_current`` escolhe a versão mais recente dentro de cada pasta, mas a
    mesma série (``SERCODIGO``) pode ter arquivo em ``macro/`` e ``series/``, ou
    em ``series/``, ``regional/`` e ``social/``. Todas as cópias vão para o mesmo
    destino do lake (``<SERCODIGO>.parquet``), e a última pasta em ordem
    alfabética sobrescrevia as outras, mesmo sendo a mais antiga. Aqui vence o
    carimbo (``@AAAAMMDD[THHMMSS]``) mais recente; sem carimbo, a cópia perde
    de qualquer outra. Devolve ``(mantidos, descartados)``.
    """
    por_nome = {}
    for f in files:
        por_nome.setdefault(f.name, []).append(f)
    # ``select_current`` ordena as versões pelo carimbo do nome: passa só os
    # nomes, numa pasta única, para compará-las entre as pastas.
    vencedores = {
        PurePosixPath(n).name
        for n in select_current([PurePosixPath("v") / nome for nome in por_nome])
    }
    por_chave: dict[str, list[Path]] = {}
    for nome in vencedores:
        for f in por_nome[nome]:
            por_chave.setdefault(file_key(f), []).append(f)

    def prioridade(f: Path) -> tuple[int, str]:
        pasta = f.parent.name.lower()
        rank = (
            _PRIORIDADE_PASTAS.index(pasta)
            if pasta in _PRIORIDADE_PASTAS
            else len(_PRIORIDADE_PASTAS)
        )
        return rank, str(f)

    mantidos = {min(fs, key=prioridade) for fs in por_chave.values()}
    return (
        [f for f in files if f in mantidos],
        [f for f in files if f not in mantidos],
    )


@dataclass
class _Selecao:
    """Quais brutos o conversor lê e quais deixa de fora, e por quê."""

    #: dimensões vigentes (``metadados``, ``series``, ``temas``...)
    dimensoes: list[Path]
    #: uma cópia vigente por série de valores
    valores: list[Path]
    #: cópias vigentes de uma série que tem outra, mais recente, em outra pasta
    repetidos: list[Path]
    #: versões antigas (há outra mais nova na mesma pasta)
    antigos: list[Path]
    #: pastas em que cada série existe (decide o destino no lake)
    pastas_da_serie: dict[str, set[str]]


def _brutos(input_path: Path) -> list[Path]:
    """Os JSON do bruto que podem ser dados.

    Os sidecars ``.manifest.json`` acompanham o bruto e não são dados, e o estado
    interno do fetcher (``_seratualizacao.json``) tampouco. Pasta ou arquivo oculto
    (nome com ponto, abaixo da entrada) também não: é onde o ``sync`` baixa antes de
    guardar, e uma execução interrompida pode deixar cópias ali.
    """
    return [
        f
        for f in input_path.rglob("*.json")
        if f.is_file()
        and not f.name.endswith(MANIFEST_SIDECAR_SUFFIX)
        and not f.name.startswith("_")
        and not any(parte.startswith(".") for parte in f.relative_to(input_path).parts)
    ]


def _selecionar_brutos(input_path: Path) -> _Selecao:
    """Separa o bruto em dimensões, séries a converter, cópias repetidas e antigas."""
    todos = _brutos(input_path)
    vigentes = select_current(todos)
    atuais = set(vigentes)
    antigos = [f for f in todos if f not in atuais]
    dimensoes = [f for f in vigentes if file_key(f).lower() in _DIMENSOES_BRUTO]
    candidatos = [f for f in vigentes if f not in dimensoes]
    # Pastas em que cada série existe: o destino no lake depende delas e não
    # da pasta da cópia que venceu, para não mudar de partição (e duplicar
    # linhas) quando a cópia mais nova passa de uma pasta para outra.
    pastas: dict[str, set[str]] = {}
    for f in candidatos:
        pastas.setdefault(file_key(f), set()).add(f.parent.name.lower())
    # A mesma série em mais de uma pasta tem um só destino no lake: fica a
    # cópia mais recente.
    valores, repetidos = _mais_recente_entre_pastas(candidatos)
    return _Selecao(dimensoes, valores, repetidos, antigos, pastas)


#: Resposta vazia do OData (``{"value": []}``) cabe em poucas centenas de bytes;
#: só os arquivos menores que isto são abertos para ver se têm valores.
_TAMANHO_DE_RESPOSTA_VAZIA = 4096


def _sem_valores(f: Path) -> bool:
    """O JSON tem a lista de valores vazia? Só abre o arquivo se for pequeno."""
    try:
        if f.stat().st_size > _TAMANHO_DE_RESPOSTA_VAZIA:
            return False
        return not _read_json_items(f)
    except (OSError, ValueError):
        return False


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
                        f"{_uma_linha(exc)}"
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


ALLOW_PRUNE_ENV = "IPEADATA_FETCHER_ALLOW_PRUNE"
#: Série ausente do bruto além de ``max(25, 2%)`` dos membros conhecidos: visão parcial.
MAX_MISSING_ABS = 25
MAX_MISSING_FRAC = 0.02


@dataclass
class _LakeState:
    """O que o lake de um dataset já tem, lido dos rodapés."""

    #: arquivo agrupado -> chaves das séries membros
    groups: dict[Path, set[str]]
    #: chaves dos Parquets por série do layout antigo
    legacy: set[str]
    #: arquivo agrupado -> entrada de cada membro (sha256, versões, linhas)
    entries: dict[Path, dict[str, dict[str, Any]]] = field(default_factory=dict)

    @property
    def known(self) -> set[str]:
        return set().union(*self.groups.values()) if self.groups else set()


def _lake_state(dataset_dir: Path, dataset: str) -> _LakeState:
    groups: dict[Path, set[str]] = {}
    legacy: set[str] = set()
    entries: dict[Path, dict[str, dict[str, Any]]] = {}
    if not dataset_dir.is_dir():
        return _LakeState(groups, legacy, entries)
    for path in sorted(dataset_dir.rglob("*.parquet")):
        if ".tmp" in path.relative_to(dataset_dir).parts:
            continue
        meta = _footer(path)
        if (
            meta is None
            or meta.get("quantilica.source_id") != SOURCE_ID
            or meta.get("quantilica.dataset_id") != dataset
        ):
            continue
        if META_MEMBERS in meta:
            entries[path] = json.loads(meta[META_MEMBERS])
            groups[path] = set(entries[path])
        elif key := meta.get("quantilica.file_key"):
            legacy.add(key)
    return _LakeState(groups, legacy, entries)


def _convert_valores(
    raw_files: Sequence[Path],
    writers: dict[str, LakeWriter],
    periodicidades: _Periodicidades,
    pastas_da_serie: dict[str, set[str]],
    res: ConvertResult,
) -> None:
    """Valores das séries em grupos por ano (``LakeWriter.write_group``).

    Primeiro lê cada série uma vez e só guarda onde suas linhas caem (dataset,
    base ou nível, periodicidade e ano). A lista de membros de um grupo é, então,
    o conjunto das séries vigentes com linhas naquele destino e ano: uma série
    revisada que perdeu as linhas de um ano sai do grupo daquele ano, e a que
    entrou nele passa a constar. Só então escreve: o grupo cujos membros não mudaram
    é pulado sem reescrever, e do que mudou só a série alterada é relida.

    Proteções contra perda de dados:

    * Uma série que não pode ser lida (JSON ilegível, versão vigente vazia ou sem
      ``VALDATA``/``VALVALOR`` mas já presente no lake, linhas sem data
      ``AAAA-MM-DD``) é erro e **falha de leitura da chave**: os grupos do lake que
      a têm como membro não descartam membros (``prune=False``) nem são removidos, e
      os Parquets antigos dela ficam. Série vazia que nunca teve linhas no lake só
      é pulada.
    * Se o bruto vê bem menos séries do que o lake conhece (mais de
      ``max(25, 2%)`` dos membros de um dataset ausentes), é visão parcial: nada é
      descartado nem removido nesta execução (``IPEADATA_FETCHER_ALLOW_PRUNE=1``
      libera) e a execução termina com erro explicando.
    """
    presenca: set[str] = set()
    estados: dict[str, _LakeState] = {}
    for dataset, writer in writers.items():
        if dataset in VALORES_KEYS:
            estados[dataset] = _lake_state(writer.dataset_dir, dataset)
            presenca |= estados[dataset].known | estados[dataset].legacy

    # Visão parcial do bruto: séries que o lake conhece e o bruto não tem mais.
    todas = {file_key(f) for f in raw_files}
    trava: set[str] = set()
    avisos_trava: list[str] = []
    if os.environ.get(ALLOW_PRUNE_ENV) != "1":
        for dataset, estado in estados.items():
            conhecidas = estado.known
            ausentes = conhecidas - todas
            limite = max(MAX_MISSING_ABS, MAX_MISSING_FRAC * len(conhecidas))
            if len(ausentes) > limite:
                trava.add(dataset)
                avisos_trava.append(
                    f"ipeadata/{dataset}: {len(ausentes)} das {len(conhecidas)} séries "
                    f"do lake não estão no bruto (limite {limite:g}); parece visão "
                    "parcial do bruto. Nenhuma série foi descartada ou removida do "
                    f"lake nesta execução. Se o bruto está certo, rode com "
                    f"{ALLOW_PRUNE_ENV}=1."
                )

    # Build sem mudança: decide pelos rodapés do lake e pelos sidecars, sem abrir
    # o JSON de nenhuma série já registrada.
    try:
        registradas = _pular_sem_ler_bruto(
            raw_files, writers, periodicidades, pastas_da_serie, estados, trava, res
        )
    except Exception as exc:
        # Hash ou leitura que falha (montagem de rede, arquivo sumido): o caminho
        # completo relê tudo e reporta o erro de cada série, como antes.
        logger.debug("Ipeadata: caminho rápido abandonado (%s)", exc)
        registradas = None
    if registradas is not None:
        res.errors.extend(avisos_trava)
        for dataset, writer in writers.items():
            if dataset not in VALORES_KEYS:
                continue
            if dataset not in trava:
                _remove_legacy_series(writer.dataset_dir, dataset, registradas)
            for path in _old_layout_leftovers(writer.dataset_dir):
                res.errors.append(
                    f"ipeadata/{dataset}: Parquet do layout antigo (por série, fora "
                    f"de ano=) mantido, confira e apague à mão se for resíduo: {path}"
                )
        return

    periodicidades_do_bruto = periodicidades.bruta()
    series: list[_Serie] = []
    falhas: set[str] = set()  # chaves de séries que não puderam ser lidas
    for raw_file in raw_files:
        key = file_key(raw_file)
        pastas = pastas_da_serie.get(key, set())
        try:
            prepared = _prepare_series(raw_file, pastas, periodicidades_do_bruto)
            if prepared is None:
                if key in presenca:
                    falhas.add(key)
                    res.errors.append(
                        f"Erro ao converter série {raw_file.name}: a versão vigente "
                        "não tem valores (lista vazia ou sem VALDATA/VALVALOR) mas a "
                        "série já está no lake; nada foi removido"
                    )
                else:
                    res.skipped += 1
                continue
            if prepared.dataset not in writers:
                continue
            contagem = prepared.df.group_by(
                [prepared.chave, "periodicidade", "ano"]
            ).len()
            destinos = {(p1, per, ano): n for p1, per, ano, n in contagem.iter_rows()}
            series.append(
                _Serie(
                    raw_file,
                    key,
                    sha256_file(raw_file),
                    pastas,
                    prepared.dataset,
                    destinos,
                    _saidas_da_serie(prepared.dataset, list(destinos)),
                    prepared.cast_nulls,
                    prepared.cast_report,
                    prepared.missing,
                )
            )
        except Exception as exc:
            res.errors.append(
                f"Erro ao converter série {raw_file.name}: {_uma_linha(exc)}"
            )
            falhas.add(key)

    res.errors.extend(avisos_trava)

    grupos: dict[tuple[str, str | None, str | None, int | None], list[_Serie]] = {}
    for serie in sorted(series, key=lambda x: x.key):
        for p1, per, ano in serie.destinos:
            grupos.setdefault((serie.dataset, p1, per, ano), []).append(serie)

    slices = _Slices(periodicidades_do_bruto)
    planned: dict[str, set[Path]] = {d: set() for d in writers}
    dataset_failed: set[str] = set()
    # Uma conexão DuckDB por writer para todos os grupos da conversão (``session()``
    # a abre na primeira escrita), em vez de uma por grupo; fechadas ao fim daqui,
    # nunca mantidas abertas depois da conversão.
    sessions = ExitStack()
    for dataset, writer in writers.items():
        if dataset in VALORES_KEYS:
            sessions.enter_context(writer.session())
    try:
        for (dataset, p1, per, ano), membros in sorted(
            grupos.items(), key=lambda kv: tuple(map(_slug, kv[0]))
        ):
            writer = writers.get(dataset)
            if writer is None:
                continue
            keys = VALORES_KEYS[dataset]
            partitions = {keys[0]: p1, keys[1]: per, keys[2]: ano}
            # Sem o ano no nome: o mesmo nome em cada ``ano=`` é o que a auditoria do
            # lake reconhece como uma série repartida por ano das linhas.
            group_key = _chave_do_grupo(dataset, p1, per)
            alvo = (
                partition_dir(writer.dataset_dir, partitions) / f"{group_key}.parquet"
            )
            planned[dataset].add(alvo)

            def fatia(serie: _Serie, destino=(p1, per, ano)):
                return lambda: slices.get(serie, destino)

            group = [
                GroupMember(
                    s.raw_file,
                    fatia(s),
                    key=s.key,
                    sha256=s.sha256,
                    origin_outputs=s.saidas,
                    contract=contrato(dataset),
                    cast_nulls=s.cast_nulls,
                    cast_report=s.cast_report,
                    missing_columns=s.missing,
                )
                for s in membros
            ]
            # Sem descartar membros se o bruto é visão parcial, ou se o arquivo que
            # já existe tem como membro uma série que não pôde ser lida agora.
            prune = dataset not in trava and not (
                estados[dataset].groups.get(alvo, set()) & falhas
            )
            options = {
                "partitions": partitions,
                "contract_version": CONTRACT_VERSION,
                "converter_version": CONVERTER_VERSION,
                "prune": prune,
            }
            try:
                if not writer.is_current_group(group_key, group, **options):
                    result = writer.write_group(
                        group_key,
                        group,
                        converter="ipeadata-fetcher",
                        sort_by=["codigo_serie", "data"],
                        **options,
                    )
                    for s in membros:
                        if s.key in result.written:
                            s.escrita = True
            except Exception as exc:
                dataset_failed.add(dataset)
                for s in membros:
                    s.ok = False
                res.errors.append(
                    f"Erro ao converter grupo {group_key}: {_uma_linha(exc)}"
                )
    finally:
        try:
            slices.close()
        finally:
            sessions.close()

    for s in series:
        if s.escrita:
            res.converted += 1
        else:
            res.skipped += 1 if s.ok else 0
    ok_keys = {s.key for s in series if s.ok}
    for dataset, writer in writers.items():
        if dataset not in VALORES_KEYS:
            continue
        if dataset not in trava:
            _remove_legacy_series(writer.dataset_dir, dataset, ok_keys - falhas)
            if dataset not in dataset_failed:
                _drop_stale_groups(
                    writer.dataset_dir, dataset, planned[dataset], ok_keys, falhas
                )
        for path in _old_layout_leftovers(writer.dataset_dir):
            res.errors.append(
                f"ipeadata/{dataset}: Parquet do layout antigo (por série, fora de "
                f"ano=) mantido, confira e apague à mão se for resíduo: {path}"
            )


def _nunca_lida() -> pl.DataFrame:
    raise AssertionError("membro lido durante a checagem de grupo em dia")


def _pular_sem_ler_bruto(
    raw_files: Sequence[Path],
    writers: dict[str, LakeWriter],
    periodicidades: _Periodicidades,
    pastas_da_serie: dict[str, set[str]],
    estados: dict[str, _LakeState],
    trava: set[str],
    res: ConvertResult,
) -> set[str] | None:
    """Decide só por stat, sidecars e rodapés se os valores já estão no lake.

    Devolve as chaves das séries registradas nos datasets do alvo (contadas em
    ``res.skipped``), ou ``None`` se algo exige ler os dados (``res`` fica
    intacto). Só vale o "tudo em dia" quando:

    * cada série do bruto está registrada nos membros de grupos de **um** dataset,
      com o sha256 atual (do sidecar, sem ler o arquivo, calculado uma vez por série
      e repassado ao writer) e as versões do conversor;
    * o destino registrado bate com o que não depende dos dados: a pasta do bruto
      (``regional``, ``social``) e a periodicidade dos metadados, lida da dimensão
      ``series`` do lake quando ela vem deste mesmo bruto; uma série em
      ``valores_regional`` que não está em ``regional`` só pula se algum registro
      tem ``nivel`` (prova do NIVNOME nos dados, que o mesmo sha256 mantém);
    * cada arquivo agrupado do lake passa em ``LakeWriter.is_current_group`` com
      os membros que seus próprios rodapés listam (sem órfãos);
    * a série sem registro algum não é do layout antigo e, relida, é vazia ou de
      outro dataset (só essas são abertas).

    Com ``force`` ou qualquer dúvida devolve ``None`` e o caminho completo roda.
    """
    if not writers or any(w.force for w in writers.values()):
        return None
    alvo = [d for d in writers if d in VALORES_KEYS]
    if not alvo:
        return None
    raiz = writers[alvo[0]].dataset_dir.parent
    todos = {d: estados.get(d) or _lake_state(raiz / d, d) for d in VALORES_KEYS}
    legacy: set[str] = set().union(*(estados[d].legacy for d in alvo))

    por_chave = {file_key(f): f for f in raw_files}
    if len(por_chave) != len(raw_files):
        return None
    registros: dict[str, list[tuple[str, Path, dict[str, Any]]]] = {}
    for dataset, estado in todos.items():
        for path, entradas in estado.entries.items():
            for key, entrada in entradas.items():
                registros.setdefault(key, []).append((dataset, path, entrada))

    digests: dict[str, str] = {}

    def sha(key: str) -> str:
        if key not in digests:
            digests[key] = sha256_file(por_chave[key])
        return digests[key]

    meus: set[str] = set()
    #: grupos que o rodapé declara para cada série do alvo (``origin_outputs``)
    declaradas: dict[str, list[str]] = {}
    sem_registro: list[Path] = []
    mapa: dict[str, str | None] | None = None
    for key, raw_file in por_chave.items():
        regs = registros.get(key)
        if not regs:
            if key in legacy:
                return None
            sem_registro.append(raw_file)
            continue
        if len({d for d, _, _ in regs}) > 1:
            return None
        dataset = regs[0][0]
        digest = sha(key)
        pastas = pastas_da_serie.get(key, set())
        if "regional" in pastas and dataset != "valores_regional":
            return None
        if mapa is None:
            mapa = periodicidades.barata()
        esperada = encode_partition_value(mapa.get(key))
        # Fora de ``regional``, só o NIVNOME nos dados mantém a série em
        # ``valores_regional`` (uma série de ``social`` sem ele vai para ``valores``
        # com ``base=social``; ``macro`` e ``series`` idem). A partição ``nivel``
        # registrada prova o NIVNOME, e o sha256 igual garante que os dados são os
        # mesmos; sem prova (tudo em ``__HIVE_DEFAULT_PARTITION__``), só os dados
        # dizem e vale o caminho completo.
        precisa_nivel = dataset == "valores_regional" and "regional" not in pastas
        prova_nivel = False
        for _, path, entrada in regs:
            if (
                entrada.get("origin_sha256") != digest
                or entrada.get("contract_version") != CONTRACT_VERSION
                or entrada.get("converter_version") != CONVERTER_VERSION
            ):
                return None
            try:
                partes = parse_partition_path(path, raiz / dataset)
            except ValueError:
                return None
            if partes.get(VALORES_KEYS[dataset][1]) != esperada:
                return None
            if partes.get(VALORES_KEYS[dataset][0]) not in (
                None,
                HIVE_DEFAULT_PARTITION,
            ):
                prova_nivel = True
            if dataset == "valores" and partes.get("base") != (
                "social" if "social" in pastas else "macro"
            ):
                return None
        if precisa_nivel and not prova_nivel:
            return None
        if dataset in writers:
            # Todos os grupos que a série ocupa existem? Um build que falhou num
            # grupo deixa os outros em dia; só a declaração do rodapé enxerga o que
            # faltou. Sem ela (lake gravado antes), reconverte uma vez.
            writer = writers[dataset]
            if not writer.origin_complete(
                por_chave[key],
                contract_version=CONTRACT_VERSION,
                converter_version=CONVERTER_VERSION,
                digest=digest,
            ):
                return None
            saidas = writer.origin_outputs(por_chave[key], digest=digest)
            if not saidas:
                return None
            declaradas[key] = saidas
            meus.add(key)

    # Cada arquivo agrupado dos datasets do alvo, conferido pelo mesmo teste do
    # write_group (sha256 dos membros já conhecido: nada é lido nem calculado).
    for dataset in alvo:
        writer = writers[dataset]
        chaves = VALORES_KEYS[dataset]
        for path, entradas in todos[dataset].entries.items():
            try:
                partes = parse_partition_path(path, writer.dataset_dir)
                if (
                    list(partes) != chaves
                    or partes[chaves[2]] == HIVE_DEFAULT_PARTITION
                ):
                    return None
                partitions: dict[str, Any] = {
                    chaves[0]: None
                    if partes[chaves[0]] == HIVE_DEFAULT_PARTITION
                    else partes[chaves[0]],
                    chaves[1]: None
                    if partes[chaves[1]] == HIVE_DEFAULT_PARTITION
                    else partes[chaves[1]],
                    chaves[2]: int(partes[chaves[2]]),
                }
            except ValueError:
                return None
            if partition_dir(writer.dataset_dir, partitions) != path.parent:
                return None
            group_key = _chave_do_grupo(
                dataset, partitions[chaves[0]], partitions[chaves[1]]
            )
            if path.name != f"{group_key}.parquet":
                return None
            membros = [
                GroupMember(
                    por_chave[k],
                    _nunca_lida,
                    key=k,
                    sha256=sha(k),
                    origin_outputs=declaradas.get(k),
                    contract=contrato(dataset),
                )
                for k in entradas
                if k in por_chave
            ]
            if not membros:
                return None
            if not writer.is_current_group(
                group_key,
                membros,
                partitions=partitions,
                contract_version=CONTRACT_VERSION,
                converter_version=CONVERTER_VERSION,
                prune=dataset not in trava,
            ):
                return None

    # Sem registro: vazia (conta como pulada) ou de outro dataset (nem conta).
    vazias = 0
    for raw_file in sem_registro:
        key = file_key(raw_file)
        try:
            prepared = _prepare_series(
                raw_file, pastas_da_serie.get(key, set()), periodicidades.barata()
            )
        except Exception:
            return None
        if prepared is None:
            vazias += 1
        elif prepared.dataset in writers:
            return None
    res.skipped += len(meus) + vazias
    return meus


def _old_layout_leftovers(dataset_dir: Path) -> list[Path]:
    """Parquets que não estão numa pasta ``ano=``: resíduo do layout por série."""
    if not dataset_dir.is_dir():
        return []
    achados = []
    for path in sorted(dataset_dir.rglob("*.parquet")):
        partes = path.relative_to(dataset_dir).parts[:-1]
        if ".tmp" in partes or any(p.startswith("ano=") for p in partes):
            continue
        achados.append(path)
    return achados


def _footer(path: Path) -> dict[str, str] | None:
    try:
        return footer_from_metadata(pq.ParquetFile(path).metadata)
    except Exception:
        return None


def _prune_empty_dirs(directory: Path, stop: Path) -> None:
    while directory != stop and directory.is_dir():
        with suppress(OSError):
            directory.rmdir()
        if directory.exists():
            return
        directory = directory.parent


def _remove_legacy_series(dataset_dir: Path, dataset: str, keys: set[str]) -> int:
    """Apaga os Parquets por série do layout anterior (``<chave>/periodicidade=/``).

    Antes, cada série tinha o próprio ``<SERCODIGO>.parquet`` direto na pasta da
    periodicidade (``base=macro/periodicidade=mensal/``, ``nivel=Estados/...``).
    Todas as linhas da série estão agora nos grupos por ano, então esse arquivo,
    escrito por este dataset e não agrupado, sai. Só de séries cujos grupos foram
    todos escritos ou conferidos nesta execução (``keys``). Devolve quantos apagou.
    """
    removed = 0
    for path in sorted(dataset_dir.glob("*/*/*.parquet")):
        meta = _footer(path)
        if (
            meta is None
            or meta.get("quantilica.source_id") != SOURCE_ID
            or meta.get("quantilica.dataset_id") != dataset
            or META_MEMBERS in meta
            or meta.get("quantilica.file_key") not in keys
            or meta.get("quantilica.file_key") != path.stem
        ):
            continue
        path.unlink()
        removed += 1
        _prune_empty_dirs(path.parent, dataset_dir)
    return removed


def _drop_stale_groups(
    dataset_dir: Path,
    dataset: str,
    planned: set[Path],
    keys: set[str],
    falhas: set[str],
) -> list[Path]:
    """Apaga arquivos agrupados que nenhum grupo atual gera, sem perder linhas.

    Um grupo que sai do plano (a série mudou de periodicidade ou de nível, ou
    perdeu todas as linhas de um ano numa revisão) deixaria as linhas antigas em
    duplicidade com o novo destino. Só é apagado se todos os membros dele são
    séries lidas e escritas nesta execução (``keys``: as linhas estão nos grupos
    novos) e nenhum falhou na leitura (``falhas``); senão fica, com aviso.
    """
    gone: list[Path] = []
    for path in sorted(dataset_dir.glob("*/*/ano=*/*.parquet")):
        if path in planned:
            continue
        meta = _footer(path)
        if (
            meta is None
            or meta.get("quantilica.source_id") != SOURCE_ID
            or meta.get("quantilica.dataset_id") != dataset
            or META_MEMBERS not in meta
        ):
            continue
        membros = json.loads(meta[META_MEMBERS])
        if all(k in keys for k in membros) and not set(membros) & falhas:
            path.unlink()
            gone.append(path)
            logger.info("Ipeadata: grupo obsoleto %s removido", path)
            _prune_empty_dirs(path.parent, dataset_dir)
        else:
            logger.warning(
                "Ipeadata: %s fora do plano, com séries ausentes, ilegíveis ou não "
                "escritas; mantido",
                path,
            )
    return gone


converter = IpeadataLakeConverter()
