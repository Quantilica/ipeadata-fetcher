"""Série regerada sem mudança de dado: o serviço OData não ordena as observações.

O ``ValoresSerie(...)`` do Ipeadata devolve as observações de uma série sem ordem
estável: duas requisições do mesmo dado, sem revisão nenhuma, chegam com as mesmas
linhas em ordem diferente e, portanto, com sha256 diferente. Como o bruto é
versionado pelo sha256, cada coleta virava uma versão "nova" que era o mesmo dado.

Este módulo compara o **conteúdo canônico**, não os bytes:

* :func:`hash_canonico` lê o JSON da resposta (``{"@odata.context": ..., "value":
  [...]}``) e devolve um sha256 que não depende da ordem das observações. Cada
  observação entra por um texto canônico do seu próprio JSON (chaves ordenadas;
  números pelos dígitos e pelo expoente, sem passar por ``float``: ``12306.0`` e
  ``12306`` diferem, ``1.5`` e ``1.50`` também; mas ``1.0`` e ``1.0E0``, que são
  a mesma notação do mesmo valor, e um caractere escrito como escape Unicode ou
  literal dão igual); os resumos de todas as
  observações são ordenados e somados ao envelope. Observações repetidas contam
  tantas vezes quanto aparecem. Qualquer valor revisado, observação a mais ou a
  menos e qualquer campo do envelope mudam o hash;
* :func:`reconciliar` compara o arquivo recém-baixado com a versão vigente. Se o
  hash canônico é o mesmo, o arquivo novo é descartado, a versão anterior continua
  intacta (nem reordenada nem reescrita) e o sidecar dela registra a conferência
  (``verified_at``); se difere, a versão nova é guardada com o hash canônico no
  sidecar, para a próxima comparação não reler o arquivo anterior. Um arquivo de
  dado que não tem sidecar válido ao lado nunca é substituído: a série falha com
  :class:`ConflitoDeVersaoError`. Os casos estão na docstring de
  :func:`reconciliar`.

A normalização serve só para comparar: o bruto guardado é o que a fonte mandou.
"""

from __future__ import annotations

import contextlib
import functools
import hashlib
import json
import logging
import os
import re
import shutil
import time
from dataclasses import dataclass, replace
from decimal import Decimal
from json.encoder import encode_basestring_ascii
from pathlib import Path
from typing import Any

from quantilica.core.files import write_text_atomic
from quantilica.core.lake import file_key
from quantilica.core.manifests import (
    DownloadManifest,
    manifest_sidecar_path,
    mark_sidecar_verified,
    read_manifest_sidecar,
    write_manifest_sidecar,
)

__all__ = [
    "NORMALIZADOR",
    "RASCUNHO_PREFIXO",
    "ConflitoDeVersaoError",
    "Reconciliacao",
    "hash_canonico",
    "limpar_rascunhos",
    "reconciliar",
    "versao_vigente",
]

logger = logging.getLogger(__name__)

NORMALIZADOR = "ipeadata-odata-json-v1;observacoes=ordenadas;envelope=mantido"
"""Nome da regra, gravado em ``DownloadManifest.normalizer`` ao lado do
``content_sha256``: um hash só é comparado com outro da mesma regra."""

_CARIMBO = re.compile(r"@(\d{8})(?:T(\d{6}))?")
_ESPACO = re.compile(r"[ \t\n\r]*")
_CHUNK = 1 << 20


class _Constante(str):
    """``NaN``, ``Infinity`` ou ``-Infinity`` como vieram no texto."""

    __slots__ = ()


_RESUMO = functools.partial(hashlib.blake2b, digest_size=16)
"""Resumo de 16 bytes de cada observação: a ordenação é pelos resumos (chave total
e determinística) e o arquivo de 100 MB não precisa guardar o texto de cada linha."""

_Ordens = dict[tuple[str, ...], tuple[tuple[str, str], ...]]

_DECODER = json.JSONDecoder(
    parse_float=Decimal, parse_int=Decimal, parse_constant=_Constante
)
"""Números viram ``Decimal``: guardam os dígitos e o expoente (``1.50`` e ``1.5``
são diferentes, ``12306.0`` e ``12306`` também), mas não a grafia do expoente
(``1.0`` e ``1.0E0`` são iguais)."""


def _canon(valor: Any, ordens: _Ordens) -> str:
    """Texto canônico (JSON compacto, chaves ordenadas, ASCII) de um valor.

    ``ordens`` guarda, por conjunto de chaves na ordem em que vieram, as chaves
    ordenadas já com as aspas e os dois-pontos: as observações de uma série têm
    todas as mesmas chaves, então a ordenação se paga uma vez.
    """
    tipo = type(valor)
    if tipo is str:
        return encode_basestring_ascii(valor)
    if tipo is Decimal:
        return str(valor)
    if valor is None:
        return "null"
    if tipo is bool:
        return "true" if valor else "false"
    if tipo is dict:
        chaves = tuple(valor)
        ordem = ordens.get(chaves)
        if ordem is None:
            ordem = ordens[chaves] = tuple(
                (chave, encode_basestring_ascii(chave) + ":")
                for chave in sorted(chaves)
            )
        partes = []
        for chave, quoted in ordem:
            item = valor[chave]
            tipo_item = type(item)
            if tipo_item is str:
                partes.append(quoted + encode_basestring_ascii(item))
            elif tipo_item is Decimal:
                partes.append(quoted + str(item))
            elif item is None:
                partes.append(quoted + "null")
            else:
                partes.append(quoted + _canon(item, ordens))
        return "{" + ",".join(partes) + "}"
    if tipo is list:
        return "[" + ",".join(_canon(item, ordens) for item in valor) + "]"
    return str.__str__(valor)  # _Constante


def _proximo(texto: str, i: int) -> int:
    return _ESPACO.match(texto, i).end()  # type: ignore[union-attr]


def _caractere(texto: str, i: int) -> str:
    return texto[i : i + 1]


def _canonico_do_texto(texto: str) -> str:
    """Hash canônico de ``texto`` (ver :func:`hash_canonico`)."""
    ordens: _Ordens = {}
    i = _proximo(texto, 0)
    if _caractere(texto, i) != "{":
        raise ValueError("a resposta não é um objeto JSON")
    i = _proximo(texto, i + 1)
    envelope: list[str] = []
    observacoes: list[bytes] | None = None
    if _caractere(texto, i) == "}":
        raise ValueError("objeto sem o campo 'value'")
    while True:
        chave, i = _DECODER.raw_decode(texto, _proximo(texto, i))
        if type(chave) is not str:
            raise ValueError("chave de objeto que não é texto")
        i = _proximo(texto, i)
        if _caractere(texto, i) != ":":
            raise ValueError("esperava ':' depois da chave")
        i = _proximo(texto, i + 1)
        if chave == "value":
            if observacoes is not None:
                raise ValueError("campo 'value' repetido")
            if _caractere(texto, i) != "[":
                raise ValueError("o campo 'value' não é uma lista")
            observacoes, i = _observacoes_canonicas(texto, i + 1, ordens)
        else:
            valor, i = _DECODER.raw_decode(texto, i)
            envelope.append(f"{encode_basestring_ascii(chave)}:{_canon(valor, ordens)}")
        i = _proximo(texto, i)
        sep = _caractere(texto, i)
        i += 1
        if sep == "}":
            break
        if sep != ",":
            raise ValueError("esperava ',' ou '}' no objeto")
    if _proximo(texto, i) != len(texto):
        raise ValueError("texto depois do fim do JSON")
    if observacoes is None:
        raise ValueError("objeto sem o campo 'value'")
    envelope.sort()
    observacoes.sort()
    digest = hashlib.sha256()
    digest.update(f"{NORMALIZADOR}\n{len(observacoes)}\n".encode("ascii"))
    digest.update("\x1f".join(envelope).encode("ascii") + b"\n")
    digest.update(b"".join(observacoes))
    return digest.hexdigest()


def _observacoes_canonicas(
    texto: str, i: int, ordens: _Ordens
) -> tuple[list[bytes], int]:
    """O texto canônico de cada observação do array que começa em ``i``."""
    observacoes: list[bytes] = []
    i = _proximo(texto, i)
    if _caractere(texto, i) == "]":
        return observacoes, i + 1
    decode = _DECODER.raw_decode
    espaco = _ESPACO.match
    juntar = observacoes.append
    resumir = _RESUMO
    try:
        while True:
            observacao, i = decode(texto, i)
            juntar(resumir(_canon(observacao, ordens).encode("ascii")).digest())
            sep = texto[i]
            if sep not in ",]":
                i = espaco(texto, i).end()  # type: ignore[union-attr]
                sep = texto[i]
            i += 1
            if sep == "]":
                return observacoes, i
            if sep != ",":
                raise ValueError("esperava ',' ou ']' na lista de observações")
            if texto[i] in " \t\n\r":
                i = espaco(texto, i).end()  # type: ignore[union-attr]
    except IndexError:
        raise ValueError("JSON truncado na lista de observações") from None


def hash_canonico(path: Path) -> str:
    """Sha256 do conteúdo de uma resposta OData, sem depender da ordem das linhas.

    Args:
        path: O arquivo JSON (``{"@odata.context": ..., "value": [...]}``).

    Returns:
        str: O hash canônico, em hexadecimal.

    Raises:
        ValueError: O arquivo não é JSON, não é UTF-8 ou não tem o formato OData
            esperado (objeto com o campo ``value`` em lista). ``OSError`` se o
            arquivo não abre.
    """
    texto = path.read_bytes().decode("utf-8-sig")
    try:
        return _canonico_do_texto(texto)
    except RecursionError as exc:  # aninhamento absurdo
        raise ValueError("JSON aninhado demais") from exc


def _sha256_arquivo(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def _carimbo(path: Path) -> str:
    achado = _CARIMBO.search(path.name)
    if achado is None:
        return ""
    return f"{achado[1]}{achado[2] or '000000'}"


_SUFIXO_SIDECAR = ".manifest.json"

RASCUNHO_PREFIXO = ".reverificacao-"
"""Pasta de trabalho (dentro da pasta de dados) em que cada série é baixada antes
de ser comparada com a versão guardada; o conversor do lake deste pacote ignora
pastas que começam com ponto."""

IDADE_RASCUNHO = 24 * 3600.0
"""Só uma pasta de trabalho mais velha que isto (segundos) é de uma execução morta."""


def limpar_rascunhos(raiz: Path, *, agora: float | None = None) -> list[Path]:
    """Apaga as pastas de trabalho que execuções interrompidas deixaram em ``raiz``.

    Só as do prefixo :data:`RASCUNHO_PREFIXO` e só as que ficaram sem mudar por mais
    de um dia, para não tocar na de uma execução em andamento.

    Returns:
        list[Path]: As pastas apagadas.
    """
    limite = (time.time() if agora is None else agora) - IDADE_RASCUNHO
    apagadas: list[Path] = []
    try:
        candidatas = list(raiz.iterdir())
    except OSError:
        return apagadas
    for pasta in candidatas:
        if not pasta.name.startswith(RASCUNHO_PREFIXO) or pasta.is_symlink():
            continue
        try:
            if not pasta.is_dir() or pasta.stat().st_mtime >= limite:
                continue
        except OSError:
            continue
        shutil.rmtree(pasta, ignore_errors=True)
        apagadas.append(pasta)
        logger.info("pasta de trabalho antiga removida: %s", pasta.name)
    return apagadas


def versao_vigente(path: Path) -> Path | None:
    """A versão vigente do arquivo lógico de ``path``: a de maior carimbo.

    Considera a mesma chave e extensão na pasta e o próprio ``path``, se existe. Uma
    versão existe pelo dado ou só pelo sidecar: onde o dado é apagado depois do
    envio, o sidecar fica e é ele que diz o que estava guardado. O caminho devolvido
    pode, então, não existir como arquivo de dados. Se a fonte volta a servir um
    carimbo menor que o de uma versão que já existe, a vigente continua sendo a de
    maior carimbo, e é com ela que a cópia nova é comparada.
    """
    pasta = path.parent
    if not pasta.is_dir():
        return None
    chave = file_key(path.name)
    sufixo = path.suffix.lower()
    candidatos: set[Path] = set()
    for p in pasta.iterdir():
        if p.name.startswith(".") or not p.is_file() or p.name.endswith(".tmp"):
            continue
        dado = (
            p.with_name(p.name[: -len(_SUFIXO_SIDECAR)])
            if p.name.endswith(_SUFIXO_SIDECAR)
            else p
        )
        if dado.suffix.lower() == sufixo and file_key(dado.name) == chave:
            candidatos.add(dado)
    return max(candidatos, key=lambda p: (_carimbo(p), p == path), default=None)


class ConflitoDeVersaoError(RuntimeError):
    """A cópia nova não pode ser guardada sem sobrescrever o que pode ser único.

    Levantada por :func:`reconciliar`: o ``sync`` conta a série entre os erros e
    segue com as demais; nada na pasta de dados é tocado.
    """


@dataclass(frozen=True)
class _Versao:
    """O que há no disco para um nome de versão: o dado, o sidecar, os dois ou nenhum.

    ``problema`` diz, quando há dado, por que o sidecar não o descreve (ausente,
    ilegível, declara outro ``sha256``) ou por que o dado não pôde ser lido. Dado
    com ``problema`` não tem descrição confiável e pode ser a única cópia daquele
    conteúdo: nunca é sobrescrito.
    """

    path: Path
    dado: bool
    sidecar: bool
    manifest: DownloadManifest | None
    sha: str | None
    problema: str | None

    @property
    def protegido(self) -> bool:
        return self.dado and self.problema is not None

    @property
    def sidecar_valido(self) -> bool:
        """Há um sidecar legível que descreve o dado ao lado (ou que vale sozinho)."""
        return self.manifest is not None and not self.protegido

    @property
    def existe(self) -> bool:
        return self.dado or self.sidecar


def _examinar(path: Path) -> _Versao:
    dado = path.is_file()
    sidecar = manifest_sidecar_path(path).is_file()
    manifest = read_manifest_sidecar(path) if sidecar else None
    sha: str | None = None
    problema: str | None = None
    if dado:
        try:
            sha = _sha256_arquivo(path)
        except OSError as exc:
            problema = f"não pôde ser lido ({exc.strerror or type(exc).__name__})"
        if problema is None:
            if manifest is None:
                problema = "tem um sidecar ilegível" if sidecar else "não tem sidecar"
            elif not manifest.sha256 or manifest.sha256.lower() != sha:
                problema = (
                    "não é o que o sidecar declara "
                    f"(sha256 {manifest.sha256 or 'nenhum'})"
                )
    return _Versao(path, dado, sidecar, manifest, sha, problema)


CHAVE_HASH_DE = "content_sha256_de"
"""Chave de ``metadata`` do sidecar: o ``sha256`` do arquivo a que o ``content_sha256``
se refere. O hash canônico só vale para o sidecar cujo ``sha256`` é esse."""


def _hash_gravado(manifest: DownloadManifest | None) -> str | None:
    """O hash canônico que o sidecar registra, se é desta regra e é do mesmo arquivo.

    Um sidecar sem a ligação com o ``sha256`` (gravado antes dela, ou editado depois)
    vale como "sem hash".
    """
    if manifest is None or manifest.normalizer != NORMALIZADOR:
        return None
    de = manifest.metadata.get(CHAVE_HASH_DE)
    if (
        not manifest.content_sha256
        or not manifest.sha256
        or not isinstance(de, str)
        or de.lower() != manifest.sha256.lower()
    ):
        return None
    return manifest.content_sha256


@dataclass(frozen=True)
class Reconciliacao:
    """Resultado de :func:`reconciliar`.

    Attributes:
        status: ``new`` (não havia versão), ``changed`` (o dado mudou, ou a versão
            anterior não pôde ser comparada) ou ``skipped`` (o mesmo dado).
        mantido: O arquivo que fica como versão vigente.
        motivo: Explicação curta, para o log.
    """

    status: str
    mantido: Path
    motivo: str = ""

    @property
    def skipped(self) -> bool:
        """Verdadeiro quando o arquivo novo só repetia o dado da versão anterior."""
        return self.status == "skipped"


def _gravar_hash(path: Path, hash_: str) -> None:
    """Grava ``content_sha256``, ``normalizer`` e a ligação com o ``sha256`` no sidecar.

    A data de modificação e o modo do sidecar fazem parte do que quem o consome pode
    usar para confiar nele (o ``sha256`` declarado vale enquanto o dado não é mais
    novo que o sidecar): a regravação os preserva.
    """
    sidecar = manifest_sidecar_path(path)
    try:
        original = sidecar.stat()
        payload = json.loads(sidecar.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    if not isinstance(payload, dict):
        return
    metadata = payload.get("metadata")
    payload["metadata"] = {
        **(metadata if isinstance(metadata, dict) else {}),
        CHAVE_HASH_DE: payload.get("sha256"),
    }
    payload["content_sha256"] = hash_
    payload["normalizer"] = NORMALIZADOR
    write_text_atomic(
        sidecar, json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    )
    with contextlib.suppress(OSError):
        os.utime(sidecar, ns=(original.st_atime_ns, original.st_mtime_ns))
    with contextlib.suppress(OSError):
        os.chmod(sidecar, original.st_mode & 0o7777)


def _promover(novo: Path, destino: Path, hash_: str | None) -> None:
    """Move o arquivo baixado e o sidecar dele para ``destino``."""
    manifest = read_manifest_sidecar(novo)
    sidecar_novo = manifest_sidecar_path(novo)
    destino.parent.mkdir(parents=True, exist_ok=True)
    os.replace(novo, destino)
    if manifest is None:
        return
    manifest = replace(manifest, path=str(destino.absolute()))
    if hash_ is not None:
        manifest = replace(
            manifest,
            content_sha256=hash_,
            normalizer=NORMALIZADOR,
            metadata={**manifest.metadata, CHAVE_HASH_DE: manifest.sha256},
        )
    write_manifest_sidecar(destino, manifest)
    sidecar_novo.unlink(missing_ok=True)


def reconciliar(novo: Path, destino: Path) -> Reconciliacao:
    """Decide se ``novo`` (recém-baixado, com sidecar) só repete a versão vigente.

    O arquivo novo ainda não está no lugar: ``destino`` é onde ele ficaria. A
    comparação é sempre com a versão vigente (a de maior carimbo; ver
    :func:`versao_vigente`), que existe pelo dado ou só pelo sidecar. Se a cópia nova
    tem o mesmo conteúdo canônico, ``novo`` e o sidecar dele são apagados e a vigente
    não é tocada, a não ser pelo registro da conferência (``verified_at``) no sidecar
    dela, quando o sidecar a descreve. Sem o dado da vigente (só o sidecar), a
    comparação é com o ``content_sha256`` do sidecar, se foi gravado por esta regra;
    sem ele, a cópia nova entra como versão nova, já com o hash.

    **Quando ``destino`` é substituído** (``os.replace`` do arquivo e do sidecar):
    quando não existe nada nele; quando ele é a vigente, tem um sidecar legível que
    descreve o dado (ou só o sidecar existe) e o conteúdo da cópia nova é diferente (a
    versão nova ocupa o nome, como no download comum; guardar a versão anterior cabe a
    quem registra as versões fora deste pacote); e quando um carimbo menor volta a
    servir exatamente o dado que o sidecar de ``destino``, sem dado, descreve.

    **Quando nunca é substituído**: dado no destino sem sidecar válido (sem sidecar,
    sidecar ilegível, sidecar que declara outro ``sha256``) ou que não pôde ser lido,
    porque sem descrição confiável ele pode ser a única cópia do que tem. Nesses
    casos: bytes idênticos aos da cópia nova e sidecar ausente ou ilegível, a cópia
    nova só entrega o sidecar dela, que descreve exatamente aquele arquivo (um
    sidecar legível que declara outro ``sha256`` nunca é regravado); mesmas
    observações, a cópia nova é descartada (com um aviso no log); conteúdo diferente,
    :class:`ConflitoDeVersaoError`. Também não é substituído um destino mais velho
    que a vigente (o carimbo recuou): se a cópia nova é igual ao que ele já tem, é
    descartada; se difere, :class:`ConflitoDeVersaoError`.

    Args:
        novo: O arquivo baixado (fora da pasta de dados).
        destino: Onde ele fica na pasta de dados.

    Returns:
        Reconciliacao: O que foi decidido e qual arquivo ficou vigente.

    Raises:
        ConflitoDeVersaoError: A cópia nova não pode ser guardada sem sobrescrever
            ou mascarar um arquivo que pode ser único.
    """
    hash_novo = _hash_ou_none(novo)
    caminho_vigente = versao_vigente(destino)
    if caminho_vigente is None:
        _promover(novo, destino, hash_novo)
        return Reconciliacao("new", destino, "primeira versão")
    vigente = _examinar(caminho_vigente)
    alvo = vigente if caminho_vigente == destino else _examinar(destino)

    if vigente.protegido:
        if vigente.path == destino:
            return _destino_protegido(novo, vigente, hash_novo)
        if _mesmo_conteudo(vigente, hash_novo):
            return _descartar_protegido(novo, vigente, "mesmas observações")
    else:
        hash_vigente = _hash_da_versao(vigente)
        if hash_novo is not None and hash_vigente == hash_novo:
            _conferida(vigente, hash_novo)
            return _descartar(
                novo, vigente.path, "mesmo conteúdo, outra ordem das linhas"
            )
    return _guardar(novo, alvo, vigente, hash_novo)


def _hash_da_versao(versao: _Versao) -> str | None:
    """O hash canônico de uma versão com descrição válida, ou ``None`` se não há."""
    if not versao.dado:
        return _hash_gravado(versao.manifest)
    try:
        return _hash_gravado(versao.manifest) or hash_canonico(versao.path)
    except (OSError, ValueError) as exc:
        logger.warning("%s: versão ilegível (%s)", versao.path.name, exc)
        return None


def _mesmo_conteudo(versao: _Versao, hash_novo: str | None) -> bool:
    try:
        return hash_novo is not None and hash_canonico(versao.path) == hash_novo
    except (OSError, ValueError):
        return False


def _conferida(versao: _Versao, hash_: str) -> None:
    """Registra no sidecar que a versão foi conferida com a fonte (nunca num parado)."""
    if versao.manifest is None or versao.protegido:
        return
    if _hash_gravado(versao.manifest) != hash_:
        _gravar_hash(versao.path, hash_)
    mark_sidecar_verified(versao.path)


def _descartar(novo: Path, mantido: Path, motivo: str) -> Reconciliacao:
    """Apaga a cópia nova (e o sidecar dela): a versão ``mantido`` continua."""
    novo.unlink(missing_ok=True)
    with contextlib.suppress(OSError):
        manifest_sidecar_path(novo).unlink(missing_ok=True)
    logger.info("%s: %s; mantida %s", novo.name, motivo, mantido.name)
    return Reconciliacao("skipped", mantido, motivo)


def _guardar(
    novo: Path, alvo: _Versao, vigente: _Versao, hash_novo: str | None
) -> Reconciliacao:
    """Guarda ``novo`` em ``alvo`` (o destino) sem perder dado que pode ser único."""
    if alvo.protegido:
        return _destino_protegido(novo, alvo, hash_novo)
    if alvo.existe and vigente.path != alvo.path:
        # O carimbo recuou e o destino já existe.
        if hash_novo is not None and _hash_da_versao(alvo) == hash_novo:
            _conferida(alvo, hash_novo)
            return _descartar(
                novo, alvo.path, f"igual ao que já existe em {alvo.path.name}"
            )
        # Só o dado exato que o sidecar do destino descreve volta.
        devolve = (
            not alvo.dado
            and alvo.manifest is not None
            and bool(alvo.manifest.sha256)
            and _sha256_arquivo(novo) == alvo.manifest.sha256.lower()
        )
        if not devolve:
            declarado = alvo.manifest.sha256 if alvo.manifest else "?"
            raise ConflitoDeVersaoError(
                f"{alvo.path.name}: a fonte voltou a servir esta série com um carimbo "
                f"menor que o da versão vigente ({vigente.path.name}), e o conteúdo "
                "novo difere dela e do que o sidecar de destino descreve (sha256 "
                f"{declarado}). Nada foi sobrescrito e a cópia nova foi descartada. "
                "Confira o catálogo da fonte antes de coletar esta série de novo."
            )
    _promover(novo, alvo.path, hash_novo)
    return Reconciliacao("changed", alvo.path, "o conteúdo difere")


def _destino_protegido(
    novo: Path, versao: _Versao, hash_novo: str | None
) -> Reconciliacao:
    """Dado no destino sem sidecar válido: o dado nunca é sobrescrito.

    Sem descrição confiável o arquivo pode ser a única cópia do que tem. Bytes
    idênticos aos da cópia nova: o dado fica e, se o sidecar está ausente ou
    ilegível, recebe o sidecar da cópia nova (que o descreve exatamente). Mesmas
    observações: a cópia nova é descartada. Senão a série falha.
    """
    if versao.sha is not None and _sha256_arquivo(novo) == versao.sha:
        if versao.manifest is None:
            _gravar_sidecar_da_copia(novo, versao.path, versao.sha, hash_novo)
            logger.warning(
                "%s: o arquivo local (sha256 %s) %s; gravado o sidecar da cópia nova, "
                "que o descreve",
                versao.path.name,
                versao.sha,
                versao.problema,
            )
            return Reconciliacao(
                "skipped", versao.path, "mesmo arquivo; sidecar gravado ao lado"
            )
        return _descartar_protegido(novo, versao, "mesmo arquivo")
    if _mesmo_conteudo(versao, hash_novo):
        return _descartar_protegido(novo, versao, "mesmas observações")
    raise ConflitoDeVersaoError(
        f"{versao.path.name}: o arquivo local (sha256 {versao.sha or '?'}) "
        f"{versao.problema}, e é diferente do que a fonte serve agora. Nada foi "
        "sobrescrito e a cópia nova foi descartada. Registre ou preserve o arquivo "
        "local (com um sidecar válido) antes de coletar esta série de novo."
    )


def _descartar_protegido(novo: Path, versao: _Versao, o_que: str) -> Reconciliacao:
    """Descarta a cópia nova que repete o dado local sem sidecar válido, com aviso."""
    logger.warning(
        "%s: o arquivo local (sha256 %s) %s: não está descrito por um sidecar válido; "
        "a cópia nova (%s) foi descartada e nada foi gravado",
        versao.path.name,
        versao.sha or "?",
        versao.problema,
        o_que,
    )
    return _descartar(
        novo, versao.path, f"{o_que} que o arquivo já existente em {versao.path.name}"
    )


def _gravar_sidecar_da_copia(
    novo: Path, destino: Path, sha: str, hash_novo: str | None
) -> None:
    """Grava ao lado de ``destino`` o sidecar da cópia nova, de bytes idênticos."""
    manifest = read_manifest_sidecar(novo)
    if manifest is not None:
        manifest = replace(manifest, path=str(destino.absolute()), sha256=sha)
        if hash_novo is not None:
            manifest = replace(
                manifest,
                content_sha256=hash_novo,
                normalizer=NORMALIZADOR,
                metadata={**manifest.metadata, CHAVE_HASH_DE: sha},
            )
        write_manifest_sidecar(destino, manifest)
    novo.unlink(missing_ok=True)
    with contextlib.suppress(OSError):
        manifest_sidecar_path(novo).unlink(missing_ok=True)


def _hash_ou_none(path: Path) -> str | None:
    try:
        return hash_canonico(path)
    except (OSError, ValueError) as exc:
        logger.warning("%s: não foi possível normalizar (%s)", path.name, exc)
        return None
