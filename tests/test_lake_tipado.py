"""Parquet tipado do lake do Ipeadata (contratos de colunas): tipos, nomes e falhas."""

from __future__ import annotations

import datetime as dt
import json
from importlib import resources
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("quantilica.analytics.lake")

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from quantilica.analytics.lake import check_dataset  # noqa: E402
from quantilica.analytics.lake_nomes import (  # noqa: E402
    nome_conforma,
    tipo_logico_de_arrow,
    tipos_logicos_esperados,
)
from quantilica.analytics.schema import DataContract  # noqa: E402

from ipeadata_fetcher.lake import (  # noqa: E402
    CONTRACT_VERSION,
    DATASETS,
    SOURCE_ID,
    contrato,
    converter,
)

from .lake_modulos import remendar  # noqa: E402

DATE = "date32[day]"
TS = "timestamp[us, tz=UTC]"

ESQUEMAS: dict[str, dict[str, str]] = {
    "series": {
        "codigo_serie": "string",
        "nome_serie": "string",
        "descricao_serie": "string",
        "data_hora_atualizacao": TS,
        "nome_base": "string",
        "sigla_fonte": "string",
        "nome_fonte": "string",
        "url_fonte": "string",
        "nome_periodicidade": "string",
        "nome_unidade": "string",
        "nome_multiplicador": "string",
        "status_serie": "string",
        "codigo_tema": "string",
        "codigo_pais": "string",
        "e_numerica": "bool",
        "ativa": "bool",
    },
    "temas": {
        "codigo_tema": "string",
        "codigo_tema_pai": "string",
        "nome_tema": "string",
    },
    "territorios": {
        "nome_nivel_territorial": "string",
        "codigo_territorio": "string",
        "nome_territorio": "string",
        "nome_padrao_territorio": "string",
        "e_capital": "bool",
        "area_territorio": "double",
        "e_nivel_amc": "bool",
    },
    "paises": {"codigo_pais": "string", "nome_pais": "string"},
    "valores": {
        "codigo_serie": "string",
        "data": DATE,
        "valor": "double",
        "nome_nivel_territorial": "string",
        "codigo_territorio": "string",
        "_origem": "string",
    },
    "valores_regional": {
        "codigo_serie": "string",
        "data": DATE,
        "valor": "double",
        "nome_nivel_territorial": "string",
        "codigo_territorio": "string",
        "_origem": "string",
    },
}

SERIES = {
    "value": [
        {
            "SERCODIGO": "PRECOS_IPCAG",
            "SERNOME": "IPCA",
            "SERCOMENTARIO": "Comentário <b>com HTML</b>",
            "SERATUALIZACAO": "2026-06-16T17:02:02.603-03:00",
            "BASNOME": "Macroeconômico",
            "FNTSIGLA": "IBGE",
            "FNTNOME": "Instituto Brasileiro de Geografia e Estatística",
            "FNTURL": "www.ibge.gov.br",
            "PERNOME": "Mensal",
            "UNINOME": "Índice",
            "MULNOME": " ",
            "SERSTATUS": "A",
            "TEMCODIGO": 33,
            "PAICODIGO": "BRA",
            "SERNUMERICA": True,
        },
        {
            "SERCODIGO": "ADH_IDHM",
            "SERNOME": "IDHM",
            "SERCOMENTARIO": None,
            "SERATUALIZACAO": "2026-06-16T17:02:02-03:00",
            "BASNOME": "Social",
            "FNTSIGLA": "PNUD",
            "FNTNOME": "Programa das Nações Unidas",
            "FNTURL": "",
            "PERNOME": "Decenal",
            "UNINOME": "Índice",
            "MULNOME": "mil",
            "SERSTATUS": None,
            "TEMCODIGO": 5,
            "PAICODIGO": None,
            "SERNUMERICA": True,
        },
    ]
}
TEMAS = {
    "value": [
        {"TEMCODIGO": 28, "TEMCODIGO_PAI": None, "TEMNOME": "Agropecuária"},
        {"TEMCODIGO": 33, "TEMCODIGO_PAI": 28, "TEMNOME": "Preços"},
    ]
}
TERRITORIOS = {
    "value": [
        {
            "NIVNOME": "Municípios",
            "TERCODIGO": "3550308",
            "TERNOME": "São Paulo",
            "TERNOMEPADRAO": "SAO PAULO",
            "TERCAPITAL": True,
            "TERAREA": 1521.11,
            "NIVAMC": False,
        },
        {
            "NIVNOME": "Brasil",
            "TERCODIGO": "0",
            "TERNOME": "Brasil",
            "TERNOMEPADRAO": "BRASIL",
            "TERCAPITAL": False,
            "TERAREA": 8531507.6,
            "NIVAMC": False,
        },
        {
            "NIVNOME": "",
            "TERCODIGO": "",
            "TERNOME": "(não definido)",
            "TERNOMEPADRAO": "(NAO DEFINIDO)",
            "TERCAPITAL": None,
            "TERAREA": None,
            "NIVAMC": None,
        },
    ]
}
PAISES = {
    "value": [
        {"PAICODIGO": "BRA", "PAINOME": "Brasil"},
        {"PAICODIGO": "WRLD", "PAINOME": "Mundial"},
    ]
}


def _write(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def _row(code: str, data: str, valor: Any, niv: str = "", ter: str = "") -> dict:
    return {
        "SERCODIGO": code,
        "VALDATA": f"{data}T00:00:00-03:00",
        "VALVALOR": valor,
        "NIVNOME": niv,
        "TERCODIGO": ter,
    }


def _bruto(raiz: Path) -> Path:
    """Um bruto de cada dataset, no formato do fetcher."""
    _write(raiz / "dimensoes" / "metadados@20261101.json", SERIES)
    _write(raiz / "dimensoes" / "temas@20261101.json", TEMAS)
    _write(raiz / "dimensoes" / "territorios@20261101.json", TERRITORIOS)
    _write(raiz / "dimensoes" / "paises@20261101.json", PAISES)
    _write(
        raiz / "macro" / "PRECOS_IPCAG@20261105.json",
        {
            "value": [
                _row("PRECOS_IPCAG", "2024-01-01", 105.5),
                _row("PRECOS_IPCAG", "2024-02-01", 106),
                _row("PRECOS_IPCAG", "2024-03-01", None),
                _row("PRECOS_IPCAG", "2025-01-01", 0.123456789012345),
            ]
        },
    )
    _write(
        raiz / "social" / "ADH_IDHM@20261105.json",
        {
            "value": [
                _row("ADH_IDHM", "1991-01-01", 0.5, "Municípios", "3550308"),
                _row("ADH_IDHM", "1991-01-01", 0.55, "Estados", "35"),
            ]
        },
    )
    return raiz


@pytest.fixture
def bruto(tmp_path: Path) -> Path:
    return _bruto(tmp_path / "raw")


@pytest.fixture
def lake(bruto: Path, tmp_path: Path) -> Path:
    destino = tmp_path / "lake"
    resultado = converter.convert(bruto, destino)
    assert resultado.errors == []
    return destino


def _parquets(lake: Path, dataset: str) -> list[Path]:
    return sorted((lake / SOURCE_ID / dataset).rglob("*.parquet"))


def _linhas(lake: Path, dataset: str) -> list[dict[str, Any]]:
    saida: list[dict[str, Any]] = []
    for arquivo in _parquets(lake, dataset):
        saida.extend(pq.read_table(arquivo).to_pylist())
    return saida


# --- contratos empacotados -------------------------------------------------------


def test_contratos_cobrem_todos_os_datasets() -> None:
    assert set(ESQUEMAS) == set(DATASETS)


@pytest.mark.parametrize("dataset", DATASETS)
def test_contrato_empacotado_e_achado_pelo_importlib_resources(dataset: str) -> None:
    recurso = (
        resources.files("ipeadata_fetcher") / "contratos" / f"{dataset}.columns.toml"
    )
    assert recurso.is_file()

    contract = contrato(dataset)

    assert isinstance(contract, DataContract)
    assert contract.dataset_id == dataset
    assert contract.version == (
        CONTRACT_VERSION if dataset.startswith("valores") else 2
    )
    assert contract.conformado
    assert contract.colunas_extras == "erro"
    assert contrato(dataset) is contract  # cache


def test_a_versao_dos_contratos_de_valores_e_a_do_conversor() -> None:
    assert contrato("valores").version == CONTRACT_VERSION
    assert contrato("valores_regional").version == CONTRACT_VERSION


def test_nenhum_contrato_orfao() -> None:
    pasta = resources.files("ipeadata_fetcher") / "contratos"
    nomes = {
        item.name.removesuffix(".columns.toml")
        for item in pasta.iterdir()
        if item.name.endswith(".columns.toml")
    }
    assert nomes == set(DATASETS)


def test_contrato_inexistente_e_erro() -> None:
    with pytest.raises(FileNotFoundError, match="nao-existe"):
        contrato("nao-existe")


@pytest.mark.parametrize("dataset", DATASETS)
def test_definicao_nomes_e_descricoes(dataset: str) -> None:
    contract = contrato(dataset)

    contract.check_definition()
    for f in contract.fields:
        assert f.description, f"{dataset}.{f.name} sem descricao"
        assert f.description.rstrip().endswith("."), f"{dataset}.{f.name}"
        assert f.nome_na_fonte, f"{dataset}.{f.name} sem nome_na_fonte"
        assert nome_conforma(f.name), f"{dataset}.{f.name} fora do padrão"
        if f.tipo and f.tipo.startswith(("decimal", "float", "int")):
            assert f.unidade, f"{dataset}.{f.name} sem unidade"
            assert f.separador_decimal == ".", f"{dataset}.{f.name}"


@pytest.mark.parametrize("dataset", DATASETS)
def test_contrato_sobrevive_a_ida_e_volta_pelo_toml(dataset: str) -> None:
    contract = contrato(dataset)

    de_novo = DataContract.from_toml(contract.to_toml())

    assert de_novo.sha256() == contract.sha256()
    assert [f.name for f in de_novo.fields] == [f.name for f in contract.fields]


# --- uma conversão por dataset ---------------------------------------------------


@pytest.mark.parametrize("dataset", DATASETS)
def test_nomes_e_tipos_do_contrato(lake: Path, dataset: str) -> None:
    arquivos = _parquets(lake, dataset)
    assert arquivos
    for arquivo in arquivos:
        esquema = pq.read_schema(arquivo)
        assert {f.name: str(f.type) for f in esquema} == ESQUEMAS[dataset]
        # ordem das colunas = ordem do contrato (e _origem, do motor, no fim)
        nomes = [f.name for f in contrato(dataset).fields]
        assert esquema.names[: len(nomes)] == nomes
        for f in esquema:
            assert not pa.types.is_large_string(f.type), f.name
            assert not pa.types.is_null(f.type), f.name
            assert not pa.types.is_dictionary(f.type), f.name
            previsto = tipos_logicos_esperados(f.name)
            if previsto is not None:
                assert tipo_logico_de_arrow(str(f.type)) in previsto, f.name
    assert check_dataset(lake / SOURCE_ID / dataset) == []


@pytest.mark.parametrize("dataset", DATASETS)
def test_rodape_com_contrato_versao_e_conversor(lake: Path, dataset: str) -> None:
    arquivo = _parquets(lake, dataset)[0]
    meta = {k.decode(): v.decode() for k, v in pq.read_schema(arquivo).metadata.items()}
    assert meta["quantilica.schema_version"] == "2"
    if dataset not in ("valores", "valores_regional"):
        # o arquivo agrupado guarda a versão em cada membro (veja o teste seguinte)
        assert meta["quantilica.contract.version"] == "2"
    assert meta["quantilica.contract.id"] == dataset
    assert meta["quantilica.contract.sha256"] == contrato(dataset).sha256()
    assert meta["quantilica.source_id"] == SOURCE_ID
    assert not json.loads(meta.get("quantilica.cast_nulls", "{}"))
    descritor = json.loads(
        (lake / SOURCE_ID / dataset / "_dataset.json").read_text(encoding="utf-8")
    )
    assert descritor["schema_version"] == 2


def test_membros_do_grupo_registram_o_contrato(lake: Path) -> None:
    [arquivo] = [
        p
        for p in _parquets(lake, "valores")
        if "ano=2024" in p.parts and "periodicidade=mensal" in p.parts
    ]
    meta = {k.decode(): v.decode() for k, v in pq.read_schema(arquivo).metadata.items()}
    membros = json.loads(meta["quantilica.members"])
    assert set(membros) == {"PRECOS_IPCAG"}
    assert membros["PRECOS_IPCAG"]["contract_id"] == "valores"
    assert membros["PRECOS_IPCAG"]["contract_sha256"] == contrato("valores").sha256()
    assert membros["PRECOS_IPCAG"]["contract_version"] == CONTRACT_VERSION


def test_series_tipada(lake: Path) -> None:
    linhas = {r["codigo_serie"]: r for r in _linhas(lake, "series")}
    ipca, adh = linhas["PRECOS_IPCAG"], linhas["ADH_IDHM"]
    # SERATUALIZACAO com fuso -03:00 vira UTC
    assert ipca["data_hora_atualizacao"] == dt.datetime(
        2026, 6, 16, 20, 2, 2, 603000, tzinfo=dt.UTC
    )
    assert adh["data_hora_atualizacao"] == dt.datetime(
        2026, 6, 16, 20, 2, 2, tzinfo=dt.UTC
    )
    assert ipca["codigo_tema"] == "33"  # código é texto
    assert ipca["e_numerica"] is True
    assert (ipca["ativa"], adh["ativa"]) == (True, True)  # sem status: ativa
    assert ipca["nome_multiplicador"] is None  # a fonte manda um espaço
    assert adh["nome_multiplicador"] == "mil"
    assert adh["codigo_pais"] is None
    assert adh["status_serie"] is None
    assert ipca["descricao_serie"] == "Comentário <b>com HTML</b>"


def test_temas_territorios_e_paises(lake: Path) -> None:
    temas = {r["codigo_tema"]: r for r in _linhas(lake, "temas")}
    assert temas["28"]["codigo_tema_pai"] is None
    assert temas["33"]["codigo_tema_pai"] == "28"
    territorios = {r["codigo_territorio"]: r for r in _linhas(lake, "territorios")}
    assert territorios["3550308"]["e_capital"] is True
    assert territorios["3550308"]["area_territorio"] == 1521.11
    assert territorios["0"]["nome_territorio"] == "Brasil"
    # o território "não definido" tem os códigos vazios (texto vazio vira nulo) e os
    # indicadores nulos
    indefinido = territorios[None]
    assert indefinido["nome_nivel_territorial"] is None
    assert indefinido["e_capital"] is None and indefinido["area_territorio"] is None
    assert {r["codigo_pais"] for r in _linhas(lake, "paises")} == {"BRA", "WRLD"}


def test_valores_tipados_e_data_sem_deslocar_o_fuso(lake: Path) -> None:
    todas = _linhas(lake, "valores")
    por_data = {r["data"]: r for r in todas}
    assert set(por_data) == {
        dt.date(2024, 1, 1),
        dt.date(2024, 2, 1),
        dt.date(2024, 3, 1),
        dt.date(2025, 1, 1),
    }
    assert por_data[dt.date(2024, 1, 1)]["valor"] == 105.5
    assert por_data[dt.date(2024, 2, 1)]["valor"] == 106.0  # inteiro na fonte
    assert por_data[dt.date(2024, 3, 1)]["valor"] is None
    assert por_data[dt.date(2025, 1, 1)]["valor"] == 0.123456789012345  # sem arredondar
    assert {r["_origem"] for r in todas} == {"PRECOS_IPCAG"}
    assert {r["nome_nivel_territorial"] for r in todas} == {None}


def _linhas_do_ano(lake: Path, dataset: str, ano: int) -> list[dict[str, Any]]:
    saida: list[dict[str, Any]] = []
    for arquivo in _parquets(lake, dataset):
        if f"ano={ano}" in arquivo.parts:
            saida.extend(pq.read_table(arquivo).to_pylist())
    return saida


def test_valores_regional_guarda_nivel_e_territorio_como_texto(lake: Path) -> None:
    linhas = {r["codigo_territorio"]: r for r in _linhas(lake, "valores_regional")}
    assert set(linhas) == {"3550308", "35"}
    assert linhas["3550308"]["nome_nivel_territorial"] == "Municípios"
    assert linhas["35"]["valor"] == 0.55
    assert linhas["35"]["data"] == dt.date(1991, 1, 1)


def test_data_com_horario_de_verao_continua_a_mesma_data(tmp_path: Path) -> None:
    raiz = _bruto(tmp_path / "raw")
    _write(
        raiz / "macro" / "PRECOS_IPCAG@20261106.json",
        {
            "value": [
                {
                    **_row("PRECOS_IPCAG", "2024-01-01", 1.0),
                    "VALDATA": "2024-01-01T00:00:00-02:00",
                },
                {
                    **_row("PRECOS_IPCAG", "2024-02-01", 2.0),
                    "VALDATA": "2024-02-01T00:00:00-03:00",
                },
            ]
        },
    )

    resultado = converter.convert(raiz, tmp_path / "lake")

    assert resultado.errors == []
    datas = sorted(
        r["data"] for r in _linhas_do_ano(tmp_path / "lake", "valores", 2024)
    )
    assert datas == [dt.date(2024, 1, 1), dt.date(2024, 2, 1)]


# --- falhas ------------------------------------------------------------------------


def test_chave_nova_na_serie_de_valores_falha_com_a_coluna(tmp_path: Path) -> None:
    raiz = _bruto(tmp_path / "raw")
    _write(
        raiz / "macro" / "PRECOS_IPCAG@20261106.json",
        {"value": [{**_row("PRECOS_IPCAG", "2024-01-01", 1.0), "VALNOVO": 1}]},
    )

    resultado = converter.convert(raiz, tmp_path / "lake")

    [erro] = [e for e in resultado.errors if "PRECOS_IPCAG" in e]
    assert "valnovo" in erro.lower()
    assert "não declara" in erro


def test_chave_nova_na_dimensao_falha_com_a_coluna(tmp_path: Path) -> None:
    raiz = _bruto(tmp_path / "raw")
    novo = {"value": [{**TEMAS["value"][0], "TEMNOVO": "x"}]}
    _write(raiz / "dimensoes" / "temas@20261102.json", novo)

    resultado = converter.convert(raiz, tmp_path / "lake", datasets=["temas"])

    [erro] = resultado.errors
    assert "temas@20261102.json" in erro
    assert "temnovo" in erro.lower()
    assert not _parquets(tmp_path / "lake", "temas")


def test_valor_que_nao_e_numero_derruba_a_serie(tmp_path: Path) -> None:
    raiz = _bruto(tmp_path / "raw")
    linhas = [_row("PRECOS_IPCAG", f"2024-{m:02d}-01", "n/d") for m in range(1, 13)]
    _write(raiz / "macro" / "PRECOS_IPCAG@20261106.json", {"value": linhas})

    resultado = converter.convert(raiz, tmp_path / "lake")

    [erro] = [e for e in resultado.errors if "PRECOS_IPCAG" in e]
    assert "valor" in erro
    assert not [
        p
        for p in _parquets(tmp_path / "lake", "valores")
        if "periodicidade=mensal" in p.parts
    ]


def test_data_impossivel_derruba_a_serie(tmp_path: Path) -> None:
    raiz = _bruto(tmp_path / "raw")
    linhas = [_row("PRECOS_IPCAG", "2024-02-30", 1.0)] * 20
    _write(raiz / "macro" / "PRECOS_IPCAG@20261106.json", {"value": linhas})

    resultado = converter.convert(raiz, tmp_path / "lake")

    [erro] = [e for e in resultado.errors if "PRECOS_IPCAG" in e]
    assert "data" in erro


def test_hora_diferente_de_zero_na_data_derruba_a_serie(tmp_path: Path) -> None:
    raiz = _bruto(tmp_path / "raw")
    linhas = [
        {
            **_row("PRECOS_IPCAG", "2024-02-01", 1.0),
            "VALDATA": "2024-02-01T03:00:00-03:00",
        }
    ] * 20
    _write(raiz / "macro" / "PRECOS_IPCAG@20261106.json", {"value": linhas})

    resultado = converter.convert(raiz, tmp_path / "lake")

    [erro] = [e for e in resultado.errors if "PRECOS_IPCAG" in e]
    assert "data" in erro


def test_serie_sem_valdata_continua_ignorada(tmp_path: Path) -> None:
    raiz = _bruto(tmp_path / "raw")
    _write(
        raiz / "macro" / "PRECOS_IPCAG@20261106.json",
        {"value": [{"SERCODIGO": "PRECOS_IPCAG", "VALVALOR": 1.0}]},
    )

    resultado = converter.convert(raiz, tmp_path / "lake")

    assert resultado.errors == []
    assert resultado.skipped >= 1


# --- retomada ----------------------------------------------------------------------


def test_segunda_conversao_pula_tudo(bruto: Path, lake: Path) -> None:
    de_novo = converter.convert(bruto, lake)

    assert de_novo.errors == []
    assert de_novo.skipped == 2  # as duas séries de valores


def test_contrato_editado_reconverte_dimensao_e_valores(
    bruto: Path, lake: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    antes = {p: p.stat().st_mtime_ns for p in _parquets(lake, "valores")}
    editados = {
        dataset: DataContract.from_toml(
            contrato(dataset)
            .to_toml()
            .replace(
                f"contract_version = {contrato(dataset).version}",
                f"contract_version = {contrato(dataset).version + 1}",
            )
        )
        for dataset in ("series", "valores")
    }
    remendar(
        monkeypatch,
        "contrato",
        lambda dataset: editados.get(dataset, contrato.__wrapped__(dataset)),
    )
    remendar(monkeypatch, "CONTRACT_VERSION", CONTRACT_VERSION + 1)

    refeito = converter.convert(bruto, lake, datasets=["series", "valores"])

    assert refeito.errors == []
    assert refeito.skipped == 0  # a série de macro foi reescrita
    depois = {p: p.stat().st_mtime_ns for p in _parquets(lake, "valores")}
    assert all(depois[p] != antes[p] for p in antes)
    [arquivo] = _parquets(lake, "series")
    meta = {k.decode(): v.decode() for k, v in pq.read_schema(arquivo).metadata.items()}
    assert meta["quantilica.contract.version"] == "3"
