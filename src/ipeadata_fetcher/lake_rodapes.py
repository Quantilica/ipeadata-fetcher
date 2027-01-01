"""O que o lake já tem, lido dos rodapés, e a limpeza do que sobrou.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

import json
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from quantilica.analytics.lake import META_MEMBERS, footer_from_metadata

from ipeadata_fetcher.lake_comum import SOURCE_ID, logger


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
