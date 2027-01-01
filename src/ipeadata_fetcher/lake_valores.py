"""Valores das séries em grupos por ano.

Parte de :mod:`ipeadata_fetcher.lake`, que reexporta estes nomes.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from contextlib import ExitStack
from pathlib import Path

from quantilica.analytics.lake import (
    ConvertResult,
    GroupMember,
    LakeWriter,
    sha256_file,
)
from quantilica.analytics.lake_comum import one_line
from quantilica.core.lake import file_key, partition_dir

from ipeadata_fetcher.lake_comum import (
    CONTRACT_VERSION,
    CONVERTER_VERSION,
    ERROR_LIMIT,
    VALORES_KEYS,
    contrato,
    logger,
)
from ipeadata_fetcher.lake_grupos import _chave_do_grupo, _saidas_da_serie, _slug
from ipeadata_fetcher.lake_periodicidade import _Periodicidades
from ipeadata_fetcher.lake_pulo import _pular_sem_ler_bruto
from ipeadata_fetcher.lake_rodapes import (
    _drop_stale_groups,
    _lake_state,
    _LakeState,
    _old_layout_leftovers,
    _remove_legacy_series,
)
from ipeadata_fetcher.lake_series import _prepare_series, _Serie, _Slices

ALLOW_PRUNE_ENV = "IPEADATA_FETCHER_ALLOW_PRUNE"


#: Série ausente do bruto além de ``max(25, 2%)`` dos membros conhecidos: visão parcial.
MAX_MISSING_ABS = 25
MAX_MISSING_FRAC = 0.02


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
                f"Erro ao converter série {raw_file.name}: {one_line(exc, ERROR_LIMIT)}"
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
                    f"Erro ao converter grupo {group_key}: {one_line(exc, ERROR_LIMIT)}"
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
