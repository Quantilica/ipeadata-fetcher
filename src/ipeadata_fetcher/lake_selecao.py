"""Quais brutos o conversor lê e quais deixa de fora.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from quantilica.core.lake import file_key, select_current
from quantilica.core.manifests import MANIFEST_SIDECAR_SUFFIX

from ipeadata_fetcher.lake_comum import _DIMENSOES_BRUTO, _read_json_items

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
