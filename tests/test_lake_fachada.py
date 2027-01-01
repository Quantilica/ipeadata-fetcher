"""``ipeadata_fetcher.lake`` continua sendo a porta de entrada do conversor."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

import pytest

pytest.importorskip("polars")
pytest.importorskip("quantilica.analytics")

from ipeadata_fetcher import lake  # noqa: E402

from .lake_modulos import NOMES  # noqa: E402

_PASTA = Path(lake.__file__).parent

#: o que o módulo único definia; quem importa da fachada conta com eles
_DEFINIDOS = """
    ALLOW_PRUNE_ENV CONTRACTS_PACKAGE CONTRACT_VERSION CONVERTER_VERSION
    DATASETS ERROR_LIMIT IpeadataLakeConverter MAX_MISSING_ABS MAX_MISSING_FRAC
    SOURCE_ID VALORES_KEYS _DIMENSOES_BRUTO _LakeState _PRIORIDADE_PASTAS
    _Periodicidades _Prepared _Selecao _Serie _Slices _TAMANHO_DE_RESPOSTA_VAZIA
    _brutos _chave_do_grupo _convert_valores _drop_stale_groups _footer
    _lake_state _mais_recente_entre_pastas _norm_col _nunca_lida
    _old_layout_leftovers _partition_value _periodicidades _periodicidades_do_df
    _prepare_series _prune_empty_dirs _pular_sem_ler_bruto _read_json_items
    _remove_legacy_series _saidas_da_serie _selecionar_brutos _sem_valores _slug
    _tipar _with_ativa _year contrato converter logger
""".split()


def test_fachada_tem_todos_os_nomes_do_modulo_unico() -> None:
    assert [n for n in _DEFINIDOS if not hasattr(lake, n)] == []


def test_fachada_reexporta_o_mesmo_objeto_que_os_modulos_usam() -> None:
    for nome in NOMES[1:]:
        modulo = importlib.import_module(f"ipeadata_fetcher.{nome}")
        for definido, objeto in vars(modulo).items():
            if definido in _DEFINIDOS:
                assert getattr(lake, definido) is objeto, (nome, definido)


def test_modulos_do_lake_estao_todos_na_lista_e_abaixo_de_mil_linhas() -> None:
    arquivos = sorted(_PASTA.glob("lake*.py"))
    assert sorted(a.stem for a in arquivos) == sorted(NOMES)
    for arquivo in arquivos:
        assert len(arquivo.read_text(encoding="utf-8").splitlines()) < 1000, arquivo


def test_um_so_logger_e_o_nome_publico_da_classe() -> None:
    assert lake.logger.name == "ipeadata_fetcher.lake"
    assert lake.IpeadataLakeConverter.__module__ == "ipeadata_fetcher.lake"
    assert type(lake.converter) is lake.IpeadataLakeConverter


def test_modulos_nao_importam_a_fachada() -> None:
    for nome in NOMES[1:]:
        arvore = ast.parse((_PASTA / f"{nome}.py").read_text(encoding="utf-8"))
        for no in ast.walk(arvore):
            if isinstance(no, ast.ImportFrom):
                assert no.module != "ipeadata_fetcher.lake", nome
