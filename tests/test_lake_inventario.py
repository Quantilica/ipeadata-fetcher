"""Inventário do bruto: o que o conversor não grava, dito à auditoria do lake.

A auditoria cobra um Parquet de cada arquivo bruto vigente de fonte com conversor.
O conversor do Ipeadata deixa de gravar, de propósito, a cópia de uma série que tem
outra mais recente em outra pasta (``macro/`` e ``series/``), a versão antiga e a
resposta sem nenhum valor; ``inventory`` declara isso, como os demais fetchers.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

pytest.importorskip("quantilica.analytics.lake")

import pyarrow.parquet as pq  # noqa: E402
from quantilica.analytics import lake_audit  # noqa: E402
from quantilica.analytics.lake import META_MEMBERS, output_id  # noqa: E402
from quantilica.core.lake import file_key  # noqa: E402

import ipeadata_fetcher.lake as lake_mod  # noqa: E402
from ipeadata_fetcher.lake import converter  # noqa: E402

from .lake_fixtures import (  # noqa: E402
    ANOS_ADH_CURTO,
    ANOS_PIB_CURTO,
    _write,
    build_raw,
)
from .lake_modulos import remendar  # noqa: E402


@pytest.fixture
def raw(tmp_path: Path) -> Path:
    base = tmp_path / "entrada" / "ipeadata"
    build_raw(base, ANOS_PIB_CURTO, ANOS_ADH_CURTO)
    return base


def _motivos(raw: Path) -> dict[str, str | None]:
    return {
        p.path.relative_to(raw).as_posix(): p.skip_reason
        for p in converter.inventory(raw)
    }


def test_inventario_declara_o_que_o_conversor_nao_grava(raw: Path) -> None:
    motivos = _motivos(raw)

    # série sem nenhum valor e arquivo de estado do fetcher: nada a gravar
    assert motivos["macro/VAZIA@20261105.json"] == "nao_tabular"
    assert motivos["series/_seratualizacao.json"] == "nao_tabular"
    # versão antiga na mesma pasta
    assert motivos["series/PRECOS_INPC@20261101.json"] == "superado"
    # cópia mais antiga em outra pasta: a série tem um destino só, com a mais nova
    assert motivos["series/PRECOS_IPCAG@20261101.json"] == "superado"
    # o que vale é esperado em Parquet
    assert motivos["macro/PRECOS_IPCAG@20261105.json"] is None
    assert motivos["series/PRECOS_INPC@20261105.json"] is None
    assert motivos["regional/ADH_IDHM@20261105.json"] is None
    assert motivos["dimensoes/metadados@20261101.json"] is None


def test_inventario_nao_lista_sidecar_de_manifesto(raw: Path) -> None:
    _write(raw / "macro" / "PRECOS_ANO@20261105.json.manifest.json", {"sha256": "x"})

    assert not [m for m in _motivos(raw) if m.endswith(".manifest.json")]


def test_inventario_de_pasta_ausente_e_vazio(tmp_path: Path) -> None:
    assert converter.inventory(tmp_path / "nao-existe") == []


def test_inventario_e_conversao_usam_a_mesma_selecao(raw: Path, tmp_path: Path) -> None:
    """Toda série que o inventário espera em Parquet é membro de algum grupo do
    lake, e nenhuma que ele dá como ignorada entra lá."""
    lake = tmp_path / "lake"
    assert not converter.convert(raw, lake).errors
    membros: set[str] = set()
    for dataset in ("valores", "valores_regional"):
        for path in (lake / "ipeadata" / dataset).rglob("*.parquet"):
            meta = pq.ParquetFile(path).metadata.metadata
            membros |= set(json.loads(meta[META_MEMBERS.encode()]))

    esperadas = {
        file_key(rel)
        for rel, motivo in _motivos(raw).items()
        if motivo is None and not rel.startswith("dimensoes/")
    }
    ignoradas = {file_key(rel) for rel, motivo in _motivos(raw).items() if motivo}

    assert esperadas == membros
    # PRECOS_IPCAG e PRECOS_INPC têm uma cópia vigente e uma ignorada
    assert (ignoradas - esperadas) == {"VAZIA", "_seratualizacao"}


def test_auditoria_sem_inventario_cobra_o_que_o_conversor_ignora(
    raw: Path, tmp_path: Path
) -> None:
    """Sem o inventário (só a heurística), a cópia antiga em outra pasta e a série
    vazia são ``sem_parquet``: o defeito do build completo de produção."""
    lake = tmp_path / "lake"
    assert not converter.convert(raw, lake).errors

    report = lake_audit(
        lake, input_dir=raw.parent, converters={}, readers=False, rehash=True
    )

    faltam = {f.path for f in report.findings if f.category == "sem_parquet"}
    assert "ipeadata/series/PRECOS_IPCAG@20261101.json" in faltam
    assert "ipeadata/macro/VAZIA@20261105.json" in faltam


def test_auditoria_com_inventario_nao_cobra_parquet_do_que_se_ignora(
    raw: Path, tmp_path: Path
) -> None:
    lake = tmp_path / "lake"
    assert not converter.convert(raw, lake).errors

    report = lake_audit(
        lake,
        input_dir=raw.parent,
        converters={"ipeadata": converter},
        readers=False,
        rehash=True,
    )

    assert not [f for f in report.findings if f.category == "sem_parquet"], (
        report.to_text()
    )
    # a auditoria só conta os vigentes: a cópia de PRECOS_IPCAG em ``series/`` é
    # vigente na pasta dela (a versão antiga de PRECOS_INPC, não)
    assert report.ignored == {"superado": 1, "nao_tabular": 2}


def test_serie_grande_nao_e_aberta_para_ver_se_esta_vazia(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    grande = tmp_path / "GRANDE@20261105.json"
    grande.write_text(" " * (lake_mod._TAMANHO_DE_RESPOSTA_VAZIA + 1))
    remendar(
        monkeypatch,
        "_read_json_items",
        lambda f: pytest.fail(f"abriu {f}"),
    )

    assert lake_mod._sem_valores(grande) is False


def test_resposta_vazia_com_so_espacos_e_sem_valores(tmp_path: Path) -> None:
    vazio = tmp_path / "X@20261105.json"
    vazio.write_text('{\n  "value":[\n    \n  ]\n}\n')
    cheio = tmp_path / "Y@20261105.json"
    cheio.write_text('{"value":[{"SERCODIGO":"Y"}]}')
    quebrado = tmp_path / "Z@20261105.json"
    quebrado.write_text("{")

    assert lake_mod._sem_valores(vazio) is True
    assert lake_mod._sem_valores(cheio) is False
    # JSON ilegível não é "vazio": a conversão reporta o erro
    assert lake_mod._sem_valores(quebrado) is False


def test_cada_membro_declara_todos_os_grupos_que_a_serie_ocupa(
    raw: Path, tmp_path: Path
) -> None:
    """Uma série regional vai para um grupo por (nível, periodicidade, ano) e o
    rodapé de cada grupo lista todos eles (``outputs``): é a declaração que deixa
    a auditoria saber que as várias cópias de um bruto são saídas dele, não
    duplicatas."""
    lake = tmp_path / "lake"
    assert not converter.convert(raw, lake).errors
    base = lake / "ipeadata" / "valores_regional"

    onde: set[str] = set()
    declaradas: list[list[str]] = []
    for path in base.rglob("*.parquet"):
        meta = pq.ParquetFile(path).metadata.metadata
        entradas = json.loads(meta[META_MEMBERS.encode()])
        if "ADH_IDHM" not in entradas:
            continue
        partes = {
            k: v
            for k, v in (p.split("=", 1) for p in path.relative_to(base).parts[:-1])
        }
        proprio = output_id(partes, path.stem)
        onde.add(proprio)
        declaradas.append(entradas["ADH_IDHM"]["outputs"])
        assert proprio in entradas["ADH_IDHM"]["outputs"]

    assert len(onde) > 3  # vários níveis e anos
    assert all(d == sorted(onde) for d in declaradas)


def test_copia_do_bruto_continua_convertendo_igual(raw: Path, tmp_path: Path) -> None:
    """A seleção do bruto foi extraída de ``convert``: o lake não mudou."""
    a, b = tmp_path / "a", tmp_path / "b"
    assert not converter.convert(raw, a).errors
    copia = tmp_path / "copia" / "ipeadata"
    shutil.copytree(raw, copia)
    assert not converter.convert(copia, b).errors

    def arquivos(lake: Path) -> list[str]:
        return sorted(p.relative_to(lake).as_posix() for p in lake.rglob("*.parquet"))

    assert arquivos(a) == arquivos(b)
