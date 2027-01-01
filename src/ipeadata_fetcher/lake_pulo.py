"""Caminho rápido: valores já em dia, sem abrir o JSON.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import polars as pl
from quantilica.analytics.lake import (
    ConvertResult,
    GroupMember,
    LakeWriter,
    sha256_file,
)
from quantilica.core.lake import (
    HIVE_DEFAULT_PARTITION,
    encode_partition_value,
    file_key,
    parse_partition_path,
    partition_dir,
)

from ipeadata_fetcher.lake_comum import (
    CONTRACT_VERSION,
    CONVERTER_VERSION,
    VALORES_KEYS,
    contrato,
)
from ipeadata_fetcher.lake_grupos import _chave_do_grupo
from ipeadata_fetcher.lake_periodicidade import _Periodicidades
from ipeadata_fetcher.lake_rodapes import _lake_state, _LakeState
from ipeadata_fetcher.lake_series import _prepare_series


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
