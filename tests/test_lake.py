"""Tests for ipeadata-fetcher lake converter."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import polars as pl
from quantilica.analytics.lake import check_dataset

from ipeadata_fetcher.lake import converter


def test_converter_metadata() -> None:
    assert converter.source_id == "ipeadata"
    datasets = converter.datasets()
    assert "series" in datasets
    assert "valores" in datasets
    assert "valores_regional" in datasets


def test_converter_empty_dir(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    lake_dir = tmp_path / "lake"
    lake_dir.mkdir()

    res = converter.convert(raw_dir, lake_dir)
    assert res.converted == 0
    assert not res.errors


def test_converter_entrada_ausente_e_erro(tmp_path: Path) -> None:
    res = converter.convert(tmp_path / "nao-existe", tmp_path / "lake")
    assert res.converted == 0
    assert len(res.errors) == 1
    assert "não existe" in res.errors[0]


def test_convert_ipeadata_end_to_end(tmp_path: Path) -> None:
    """Test conversion of dimensions and series values to Lake Hive."""
    raw_dir = tmp_path / "raw"
    dim_dir = raw_dir / "dimensoes"
    macro_dir = raw_dir / "macro"
    reg_dir = raw_dir / "regional"
    dim_dir.mkdir(parents=True)
    macro_dir.mkdir(parents=True)
    reg_dir.mkdir(parents=True)

    lake_dir = tmp_path / "lake"
    lake_dir.mkdir()

    # 1. Dimension snapshot: metadados (converted to 'series')
    metadados_payload = {
        "value": [
            {
                "SERCODIGO": "PRECOS_IPCAG",
                "SERNOME": "IPCA Geral",
                "BASNOME": "Macroeconômico",
                "PERNOME": "Mensal",
            },
            {
                "SERCODIGO": "DFEDUCM",
                "SERNOME": "Despesa com Educação",
                "BASNOME": "Regional",
                "PERNOME": "Mensal",
            },
        ]
    }
    meta_file = dim_dir / "metadados@20261101.json"
    meta_file.write_text(json.dumps(metadados_payload), encoding="utf-8")

    # 2. Macro series values (converted to 'valores', base=macro/periodicidade=mensal)
    macro_payload = {
        "value": [
            {
                "SERCODIGO": "PRECOS_IPCAG",
                "VALDATA": "2024-01-01T00:00:00-02:00",
                "VALVALOR": 105.5,
                "NIVNOME": "",
                "TERCODIGO": "",
            },
            {
                "SERCODIGO": "PRECOS_IPCAG",
                "VALDATA": "2024-02-01T00:00:00-03:00",
                "VALVALOR": 106.2,
                "NIVNOME": "",
                "TERCODIGO": "",
            },
        ]
    }
    macro_file = macro_dir / "PRECOS_IPCAG@20261101.json"
    macro_file.write_text(json.dumps(macro_payload), encoding="utf-8")

    # 3. Regional series values (converted to 'valores_regional')
    reg_payload = {
        "value": [
            {
                "SERCODIGO": "DFEDUCM",
                "VALDATA": "2024-01-01T00:00:00-02:00",
                "VALVALOR": 1500000.0,
                "NIVNOME": "Municípios",
                "TERCODIGO": "3550308",
            }
        ]
    }
    reg_file = reg_dir / "DFEDUCM@20261101.json"
    reg_file.write_text(json.dumps(reg_payload), encoding="utf-8")

    # Run conversion
    res = converter.convert(raw_dir, lake_dir)
    assert res.converted == 3
    assert not res.errors

    lake_ipea = lake_dir / "ipeadata"

    # Verify series (dimension)
    ds_series = lake_ipea / "series"
    errors_series = check_dataset(ds_series)
    assert not errors_series, f"errors in series: {errors_series}"
    (part_series,) = list(ds_series.glob("*.parquet"))
    df_s = pl.read_parquet(part_series)
    assert df_s["codigo_serie"][0] == "PRECOS_IPCAG"

    # Verify valores (macro)
    ds_val = lake_ipea / "valores"
    errors_val = check_dataset(ds_val)
    assert not errors_val, f"errors in valores: {errors_val}"
    (part_val,) = list(
        (ds_val / "base=macro" / "periodicidade=mensal" / "ano=2024").glob("*.parquet")
    )
    df_v = pl.read_parquet(part_val)
    assert df_v.height == 2
    # Verify date slicing without timezone shift
    assert df_v["data"].to_list() == [dt.date(2024, 1, 1), dt.date(2024, 2, 1)]
    assert df_v["valor"].to_list() == [105.5, 106.2]
    assert df_v["nome_nivel_territorial"].to_list() == [None, None]

    # Verify valores_regional
    ds_reg = lake_ipea / "valores_regional"
    errors_reg = check_dataset(ds_reg)
    assert not errors_reg, f"errors in valores_regional: {errors_reg}"
    (part_reg,) = list(
        (ds_reg / "nivel=Municipios" / "periodicidade=mensal" / "ano=2024").glob(
            "*.parquet"
        )
    )
    df_r = pl.read_parquet(part_reg)
    assert df_r["data"][0] == dt.date(2024, 1, 1)
    assert df_r["valor"][0] == 1500000.0
    assert df_r["codigo_territorio"][0] == "3550308"


# --- Regressão D4: periodicidade/nivel vêm dos metadados/linhas, não fixos -----
META = {
    "value": [
        {"SERCODIGO": "PRECOS_IPCAG", "BASNOME": "Macroeconômico", "PERNOME": "Mensal"},
        {"SERCODIGO": "PIB_ANUAL", "BASNOME": "Macroeconômico", "PERNOME": "Anual"},
        {"SERCODIGO": "ADH_IDHM", "BASNOME": "Social", "PERNOME": "Decenal"},
        {"SERCODIGO": "DIARIA_X", "BASNOME": "Macroeconômico", "PERNOME": "Diária"},
    ]
}


def _write(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def _row(
    code: str, date: str, value: float | None, niv: str = "", ter: str = ""
) -> dict:
    return {
        "SERCODIGO": code,
        "VALDATA": f"{date}T00:00:00-03:00",
        "VALVALOR": value,
        "NIVNOME": niv,
        "TERCODIGO": ter,
    }


def test_periodicidade_comes_from_metadata(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    _write(
        raw / "macro" / "PIB_ANUAL@20261101.json",
        {"value": [_row("PIB_ANUAL", "2020-01-01", 1.0)]},
    )
    _write(
        raw / "macro" / "DIARIA_X@20261101.json",
        {"value": [_row("DIARIA_X", "2020-01-02", 2.0)]},
    )
    res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors
    ds = tmp_path / "lake" / "ipeadata" / "valores"
    assert not check_dataset(ds)
    assert (ds / "base=macro" / "periodicidade=anual").is_dir()
    assert (ds / "base=macro" / "periodicidade=diaria").is_dir()
    assert not (ds / "base=macro" / "periodicidade=mensal").exists()


def test_valores_nulos_no_inicio_nao_quebram_a_serie(
    tmp_path: Path,
) -> None:
    """Séries antigas começam com centenas de valores nulos antes do primeiro número."""
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    # 150 nulos (mais que as 100 linhas que o Polars olha por padrão para deduzir o
    # tipo), todos em 1800: cada ano distinto seria um grupo a converter.
    primeiro = dt.date(1800, 1, 1)
    linhas = [
        _row("PIB_ANUAL", (primeiro + dt.timedelta(days=i)).isoformat(), None)
        for i in range(150)
    ]
    linhas.append(_row("PIB_ANUAL", "2050-01-01", 18.4837))
    _write(raw / "macro" / "PIB_ANUAL@20261101.json", {"value": linhas})
    res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors
    assert not check_dataset(tmp_path / "lake" / "ipeadata" / "valores")


def test_regional_nivel_is_per_row_and_periodicidade_real(tmp_path: Path) -> None:
    """ADH_IDHM real mistura Municípios/Estados/Brasil e é decenal."""
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    _write(
        raw / "social" / "ADH_IDHM@20261101.json",
        {
            "value": [
                _row("ADH_IDHM", "1991-01-01", 0.5, "Municípios", "4118402"),
                _row("ADH_IDHM", "1991-01-01", 0.6, "Municípios", "3550308"),
                _row("ADH_IDHM", "1991-01-01", 0.55, "Estados", "41"),
                _row("ADH_IDHM", "1991-01-01", 0.53, "AMC 91-00", "99"),
            ]
        },
    )
    res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    ds = tmp_path / "lake" / "ipeadata" / "valores_regional"
    assert not check_dataset(ds)
    parts = sorted(p.name for p in ds.glob("nivel=*"))
    assert parts == ["nivel=AMC_91-00", "nivel=Estados", "nivel=Municipios"]
    for p in ds.glob("nivel=*"):
        assert (p / "periodicidade=decenal" / "ano=1991").is_dir()
    mun = pl.read_parquet(
        next(
            (ds / "nivel=Municipios" / "periodicidade=decenal" / "ano=1991").glob(
                "*.parquet"
            )
        )
    )
    assert mun.height == 2


def test_series_without_metadata_goes_to_quarantine_not_mensal(
    tmp_path: Path, caplog
) -> None:
    raw = tmp_path / "raw"
    _write(
        raw / "macro" / "SEM_META@20261101.json",
        {"value": [_row("SEM_META", "2020-01-01", 1.0)]},
    )
    with caplog.at_level("WARNING"):
        res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    ds = tmp_path / "lake" / "ipeadata" / "valores" / "base=macro"
    assert [p.name for p in ds.iterdir()] == [
        "periodicidade=__HIVE_DEFAULT_PARTITION__"
    ]
    assert "sem periodicidade nos metadados" in caplog.text


def test_series_dimension_gets_ativa_column(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw" / "dimensoes"
    raw_dir.mkdir(parents=True)
    lake_dir = tmp_path / "lake"
    lake_dir.mkdir()
    payload = {
        "value": [
            {"SERCODIGO": "A", "SERNOME": "a", "SERSTATUS": "A", "PERNOME": "Mensal"},
            {"SERCODIGO": "I", "SERNOME": "i", "SERSTATUS": "I", "PERNOME": "Mensal"},
            {"SERCODIGO": "N", "SERNOME": "n", "SERSTATUS": None, "PERNOME": "Mensal"},
        ]
    }
    (raw_dir / "metadados@20261101.json").write_text(json.dumps(payload))
    res = converter.convert(tmp_path / "raw", lake_dir, datasets=["series"])
    assert not res.errors
    df = pl.read_parquet(next((lake_dir / "ipeadata" / "series").rglob("*.parquet")))
    assert df.schema["ativa"] == pl.Boolean
    assert dict(zip(df["codigo_serie"], df["ativa"], strict=True)) == {
        "A": True,
        "I": False,
        "N": True,
    }
    # o status original continua no lake
    assert "status_serie" in df.columns


def test_series_without_serstatus_column_defaults_to_ativa(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw" / "dimensoes"
    raw_dir.mkdir(parents=True)
    lake_dir = tmp_path / "lake"
    lake_dir.mkdir()
    payload = {"value": [{"SERCODIGO": "A", "SERNOME": "a", "PERNOME": "Mensal"}]}
    (raw_dir / "metadados@20261101.json").write_text(json.dumps(payload))
    converter.convert(tmp_path / "raw", lake_dir, datasets=["series"])
    df = pl.read_parquet(next((lake_dir / "ipeadata" / "series").rglob("*.parquet")))
    assert df["ativa"].to_list() == [True]


def _valores(tmp_path: Path, dataset: str = "valores") -> pl.DataFrame:
    ds = tmp_path / "lake" / "ipeadata" / dataset
    return pl.read_parquet(ds / "**" / "*.parquet")


def test_mesma_serie_em_duas_pastas_vence_a_mais_recente(tmp_path: Path) -> None:
    """Cópia nova em ``macro/`` não pode ser sobrescrita pela antiga em ``series/``."""
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    novas = [_row("PIB_ANUAL", f"20{n:02d}-01-01", float(n)) for n in range(10, 13)]
    _write(raw / "macro" / "PIB_ANUAL@20261106.json", {"value": novas})
    _write(raw / "series" / "PIB_ANUAL@20261102.json", {"value": novas[:2]})
    res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    assert res.converted == 2  # metadados + uma só cópia da série
    assert _valores(tmp_path).height == 3


def test_mesma_serie_em_duas_pastas_vence_a_mais_recente_pasta_ordem_inversa(
    tmp_path: Path,
) -> None:
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    linhas = [_row("PIB_ANUAL", f"20{n:02d}-01-01", float(n)) for n in range(10, 13)]
    _write(raw / "macro" / "PIB_ANUAL@20261102.json", {"value": linhas[:2]})
    _write(raw / "series" / "PIB_ANUAL@20261106T101500.json", {"value": linhas})
    res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    assert res.converted == 2
    assert _valores(tmp_path).height == 3


def test_serie_regional_em_series_e_regional_converte_uma_vez(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    novas = [
        _row("ADH_IDHM", "1991-01-01", 0.5, "Municípios", "1"),
        _row("ADH_IDHM", "1991-01-01", 0.6, "Municípios", "2"),
    ]
    _write(raw / "regional" / "ADH_IDHM@20261105.json", {"value": novas})
    _write(raw / "series" / "ADH_IDHM@20261104.json", {"value": novas[:1]})
    _write(raw / "social" / "ADH_IDHM@20261103.json", {"value": novas[:1]})
    res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    assert res.converted == 2
    assert _valores(tmp_path, "valores_regional").height == 2


def test_series_vazia_avisa_e_conta_como_pulada(tmp_path: Path, caplog) -> None:
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    _write(raw / "macro" / "PIB_ANUAL@20261106.json", {"value": []})
    _write(
        raw / "macro" / "PRECOS_IPCAG@20261106.json",
        {"value": [_row("PRECOS_IPCAG", "2020-01-01", 1.0)]},
    )
    with caplog.at_level("WARNING"):
        res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    assert res.skipped == 1
    assert res.converted == 2
    assert "PIB_ANUAL@20261106.json" in caplog.text
    assert "sem nenhum valor" in caplog.text


def test_sidecar_de_manifesto_nao_conta_como_serie_pulada(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    arquivo = raw / "macro" / "PRECOS_IPCAG@20261106.json"
    _write(arquivo, {"value": [_row("PRECOS_IPCAG", "2020-01-01", 1.0)]})
    _write(arquivo.with_name(arquivo.name + ".manifest.json"), {"sha256": "x"})
    res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    assert res.skipped == 0
    assert res.converted == 2


def test_arquivo_de_estado_do_backfill_nao_e_serie(tmp_path: Path, caplog) -> None:
    raw = tmp_path / "raw"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    _write(raw / "series" / "_seratualizacao.json", {"PIB_ANUAL": "2026-11-01"})
    _write(
        raw / "macro" / "PIB_ANUAL@20261106.json",
        {"value": [_row("PIB_ANUAL", "2020-01-01", 1.0)]},
    )
    with caplog.at_level("WARNING"):
        res = converter.convert(raw, tmp_path / "lake")
    assert not res.errors, res.errors
    assert (res.converted, res.skipped) == (2, 0)
    assert "_seratualizacao" not in caplog.text


def test_destino_nao_muda_quando_a_copia_vencedora_troca_de_pasta(
    tmp_path: Path,
) -> None:
    """Série em ``series/`` e ``regional/``: sempre o mesmo dataset e partição."""
    raw = tmp_path / "raw"
    lake = tmp_path / "lake"
    _write(raw / "dimensoes" / "metadados@20261101.json", META)
    # sem NIVNOME nas linhas: só a pasta indica que a série é regional
    _write(
        raw / "regional" / "ADH_IDHM@20261101.json",
        {"value": [_row("ADH_IDHM", "1991-01-01", 0.5)]},
    )
    _write(
        raw / "series" / "ADH_IDHM@20261102.json",
        {"value": [_row("ADH_IDHM", "1991-01-01", 0.5)]},
    )
    assert not converter.convert(raw, lake).errors
    # a cópia mais nova passa a ser a de regional/
    _write(
        raw / "regional" / "ADH_IDHM@20261105.json",
        {
            "value": [
                _row("ADH_IDHM", "1991-01-01", 0.5),
                _row("ADH_IDHM", "2000-01-01", 0.6),
            ]
        },
    )
    assert not converter.convert(raw, lake).errors
    arquivos = list((lake / "ipeadata").glob("valores*/**/*.parquet"))
    assert arquivos and all("valores_regional" in a.parts for a in arquivos)
    assert sum(pl.read_parquet(a).height for a in arquivos) == 2
