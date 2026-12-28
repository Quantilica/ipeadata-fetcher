"""Série regerada em outra ordem: o hash canônico e o fluxo do ``sync``.

O OData do Ipeadata devolve as observações de uma série sem ordem estável. As
fixtures ``areacolbatata_ordem_a.json`` e ``_b.json`` são um recorte de 11
observações reais de ``AREACOLBATATA`` (com valores nulos), as mesmas linhas em
duas ordens, no mesmo layout que o servidor devolve.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any

import httpx2
import pytest
from quantilica.cli.sdk import FetcherApp
from quantilica.core.http import HttpClient
from quantilica.core.manifests import read_manifest_sidecar
from quantilica.core.retry import RetryError
from quantilica.core.sidecar import read_sidecar_verified_at

from ipeadata_fetcher.catalog import _series_to_entries
from ipeadata_fetcher.plugin import RAZAO_REGERADO, fetcher
from ipeadata_fetcher.regeneracao import (
    NORMALIZADOR,
    ConflitoDeVersaoError,
    hash_canonico,
    reconciliar,
)

FIXTURES = Path(__file__).parent / "fixtures"
CONTEXTO = (
    '"@odata.context":"http://www.ipeadata.gov.br/api/odata4/'
    '$metadata#Collection(Ipeadata.OData4.Models.Valor)"'
)


def _obs(valor: str = "12306.0", territorio: str = "3", **extra: str) -> str:
    campos = {
        "SERCODIGO": '"X"',
        "VALDATA": '"1931-01-01T00:00:00-02:00"',
        "VALVALOR": valor,
        "NIVNOME": '"Regi\\u00f5es"',
        "TERCODIGO": f'"{territorio}"',
    }
    campos.update(extra)
    return "{" + ",".join(f'"{k}":{v}' for k, v in campos.items()) + "}"


def _doc(*observacoes: str, contexto: str = CONTEXTO) -> bytes:
    return f'{{{contexto},"value":[{",".join(observacoes)}]}}'.encode()


def _hash(tmp_path: Path, corpo: bytes | str, nome: str = "x.json") -> str:
    arquivo = tmp_path / nome
    if isinstance(corpo, str):
        arquivo.write_text(corpo, encoding="utf-8")
    else:
        arquivo.write_bytes(corpo)
    return hash_canonico(arquivo)


# -- hash canônico ------------------------------------------------------------


def test_mesmas_observacoes_em_outra_ordem_tem_o_mesmo_hash_canonico() -> None:
    a = FIXTURES / "areacolbatata_ordem_a.json"
    b = FIXTURES / "areacolbatata_ordem_b.json"
    assert hashlib.sha256(a.read_bytes()).hexdigest() != (
        hashlib.sha256(b.read_bytes()).hexdigest()
    )
    assert hash_canonico(a) == hash_canonico(b)


def test_valor_revisado_muda_o_hash(tmp_path: Path) -> None:
    base = _hash(tmp_path, _doc(_obs("1.0"), _obs("2.0", "4")))
    revisado = _hash(tmp_path, _doc(_obs("1.0"), _obs("2.5", "4")))
    assert base != revisado


def test_observacao_a_mais_ou_a_menos_muda_o_hash(tmp_path: Path) -> None:
    base = _hash(tmp_path, _doc(_obs("1.0"), _obs("2.0", "4")))
    assert base != _hash(tmp_path, _doc(_obs("1.0"), _obs("2.0", "4"), _obs("3", "5")))
    assert base != _hash(tmp_path, _doc(_obs("1.0")))
    assert base != _hash(tmp_path, _doc())


def test_observacoes_repetidas_contam_quantas_vezes_aparecem(tmp_path: Path) -> None:
    x, y = _obs("1.0"), _obs("2.0", "4")
    assert _hash(tmp_path, _doc(x, x, y)) == _hash(tmp_path, _doc(y, x, x))
    assert _hash(tmp_path, _doc(x, x, y)) != _hash(tmp_path, _doc(x, y, y))
    assert _hash(tmp_path, _doc(x, x, y)) != _hash(tmp_path, _doc(x, y))


def test_nulos_sao_um_valor_proprio(tmp_path: Path) -> None:
    nulo = _hash(tmp_path, _doc(_obs("null")))
    assert nulo == _hash(tmp_path, _doc(_obs("null")))
    assert nulo != _hash(tmp_path, _doc(_obs("0")))
    assert nulo != _hash(tmp_path, _doc(_obs('"null"')))
    # Campo ausente e campo nulo não são a mesma observação.
    sem_valor = '{"SERCODIGO":"X","VALDATA":"1931-01-01T00:00:00-02:00"}'
    com_nulo = '{"SERCODIGO":"X","VALDATA":"1931-01-01T00:00:00-02:00","VALVALOR":null}'
    assert _hash(tmp_path, _doc(sem_valor)) != _hash(tmp_path, _doc(com_nulo))


def test_numero_compara_pelo_texto_nao_pelo_valor(tmp_path: Path) -> None:
    assert _hash(tmp_path, _doc(_obs("12306.0"))) != _hash(
        tmp_path, _doc(_obs("12306"))
    )
    assert _hash(tmp_path, _doc(_obs("1.5"))) != _hash(tmp_path, _doc(_obs("1.50")))
    assert _hash(tmp_path, _doc(_obs("5"))) != _hash(tmp_path, _doc(_obs('"5"')))
    # 17 dígitos significativos: o mesmo double com texto diferente continua diferente.
    assert _hash(tmp_path, _doc(_obs("0.1000000000000000055"))) != _hash(
        tmp_path, _doc(_obs("0.1"))
    )


def test_mesma_notacao_do_mesmo_valor_da_igual(tmp_path: Path) -> None:
    assert _hash(tmp_path, _doc(_obs("1.0"))) == _hash(tmp_path, _doc(_obs("1.0E0")))
    assert _hash(tmp_path, _doc(_obs("0.0001"))) == _hash(tmp_path, _doc(_obs("1E-4")))
    escapado = _doc(_obs()).replace(b"\\u00f5", "õ".encode())
    assert _hash(tmp_path, _doc(_obs())) == _hash(tmp_path, escapado)


def test_layout_e_ordem_das_chaves_nao_mudam_o_hash(tmp_path: Path) -> None:
    compacto = _doc(_obs("1.0"), _obs("2.0", "4"))
    pretty = json.dumps(json.loads(compacto), indent=4, ensure_ascii=False)
    assert _hash(tmp_path, compacto) == _hash(tmp_path, pretty)
    invertido = (
        '{"TERCODIGO":"3","NIVNOME":"Regiões","VALVALOR":12306.0,'
        '"VALDATA":"1931-01-01T00:00:00-02:00","SERCODIGO":"X"}'
    )
    assert _hash(tmp_path, _doc(invertido)) == _hash(tmp_path, _doc(_obs()))


def test_envelope_faz_parte_da_comparacao(tmp_path: Path) -> None:
    base = _hash(tmp_path, _doc(_obs()))
    outro_contexto = _doc(_obs(), contexto='"@odata.context":"http://outro/"')
    assert base != _hash(tmp_path, outro_contexto)
    extra = f'{{{CONTEXTO},"@odata.count":1,"value":[{_obs()}]}}'
    assert base != _hash(tmp_path, extra)
    # A ordem das chaves do envelope não importa.
    invertido = f'{{"value":[{_obs()}],{CONTEXTO}}}'
    assert base == _hash(tmp_path, invertido)


def test_bom_nao_muda_o_hash(tmp_path: Path) -> None:
    corpo = _doc(_obs())
    assert _hash(tmp_path, corpo) == _hash(
        tmp_path, b"\xef\xbb\xbf" + corpo, "bom.json"
    )


@pytest.mark.parametrize(
    "corpo",
    [
        b"",
        b"<html>manutencao</html>",
        b'[{"VALVALOR": 1}]',
        b'{"@odata.context": "x"}',
        b'{"value": {"a": 1}}',
        b'{"value": [{"a": 1}',
        b'{"value": [{"a": 1},]}',
        b'{"value": [], "value": []}',
        b'{"value": []} lixo',
        b'{"value": [1] "x": 2}',
        b"\xff\xfe\x00",
        b"{}",
    ],
)
def test_formato_inesperado_levanta_value_error(tmp_path: Path, corpo: bytes) -> None:
    arquivo = tmp_path / "x.json"
    arquivo.write_bytes(corpo)
    with pytest.raises(ValueError):
        hash_canonico(arquivo)


def test_lista_vazia_e_valida(tmp_path: Path) -> None:
    assert _hash(tmp_path, _doc()) == _hash(
        tmp_path, f'{{ {CONTEXTO} , "value" : [ ] }}'
    )


# -- reconciliar --------------------------------------------------------------


def _guardar(destino: Path, corpo: bytes, **sidecar: Any) -> None:
    """Uma versão já guardada: arquivo e sidecar, como o download deixa."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_bytes(corpo)
    payload = {
        "source_id": "ipeadata",
        "dataset_id": "regional",
        "url": "https://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='X')",
        "fetched_at": "2026-12-01T00:00:00Z",
        "sha256": hashlib.sha256(corpo).hexdigest(),
        "size_bytes": len(corpo),
        "path": str(destino),
        "manifest_version": 2,
        "metadata": {},
        **sidecar,
    }
    destino.with_name(destino.name + ".manifest.json").write_text(json.dumps(payload))


def test_anterior_ilegivel_vale_como_diferente(tmp_path: Path) -> None:
    destino = tmp_path / "regional" / "X@20261006.json"
    _guardar(destino, b"<html>quebrado</html>")
    novo_dir = tmp_path / ".rascunho"
    novo = novo_dir / "regional" / "X@20261006.json"
    _guardar(novo, _doc(_obs()))

    feito = reconciliar(novo, destino)

    assert feito.status == "changed" and feito.mantido == destino
    assert destino.read_bytes() == _doc(_obs())
    assert not novo.exists()


def test_sem_sidecar_na_anterior_ainda_compara(tmp_path: Path) -> None:
    destino = tmp_path / "regional" / "X@20261006.json"
    destino.parent.mkdir()
    destino.write_bytes(_doc(_obs("1.0"), _obs("2.0", "4")))
    novo = tmp_path / ".rascunho" / "regional" / "X@20261006.json"
    _guardar(novo, _doc(_obs("2.0", "4"), _obs("1.0")))

    feito = reconciliar(novo, destino)

    assert feito.skipped and feito.mantido == destino
    assert (
        not novo.exists() and not novo.with_name(novo.name + ".manifest.json").exists()
    )
    assert not destino.with_name(destino.name + ".manifest.json").exists()


# -- sync (download_entry) ----------------------------------------------------

pytestmark_sync = pytest.mark.skipif(
    not hasattr(FetcherApp, "_source_origin_kwargs"),
    reason="exige um quantilica-cli que repassa os metadados da origem",
)


def _servir(monkeypatch: pytest.MonkeyPatch, corpos: list[bytes]) -> list[str]:
    """O cliente do ``fetcher`` devolve um corpo por GET, na ordem; HEAD dá 404."""
    pedidos: list[str] = []
    fila = iter(corpos)

    def handler(request: httpx2.Request) -> httpx2.Response:
        pedidos.append(request.method)
        if request.method == "HEAD":
            return httpx2.Response(404)
        return httpx2.Response(200, content=next(fila))

    http = HttpClient(attempts=1, transport=httpx2.MockTransport(handler))
    monkeypatch.setattr(fetcher, "client", http)
    return pedidos


def _servir_por_codigo(
    monkeypatch: pytest.MonkeyPatch, corpos: dict[str, bytes]
) -> None:
    """O corpo do GET depende da série pedida (``SERCODIGO='X'`` na URL)."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        if request.method == "HEAD":
            return httpx2.Response(404)
        codigo = request.url.path.split("SERCODIGO='")[1].split("'")[0]
        return httpx2.Response(200, content=corpos[codigo])

    http = HttpClient(attempts=1, transport=httpx2.MockTransport(handler))
    monkeypatch.setattr(fetcher, "client", http)


def _entrada(atualizacao: str = "2026-10-06T09:30:05.000-03:00") -> dict[str, Any]:
    (entrada,) = _series_to_entries(
        [{"SERCODIGO": "X", "BASNOME": "Regional", "SERATUALIZACAO": atualizacao}]
    )
    return entrada


def _arquivos(raiz: Path) -> list[str]:
    return sorted(str(p.relative_to(raiz)) for p in raiz.rglob("*") if p.is_file())


@pytestmark_sync
class TestSync:
    def test_primeira_versao_grava_o_hash_canonico_no_sidecar(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _servir(monkeypatch, [_doc(_obs("1.0"), _obs("2.0", "4"))])

        saida = fetcher.download_entry(_entrada(), tmp_path, force=True)

        assert saida == tmp_path / "regional" / "X@20261006.json"
        manifest = read_manifest_sidecar(saida)
        assert manifest is not None
        assert manifest.sha256 == hashlib.sha256(saida.read_bytes()).hexdigest()
        assert manifest.content_sha256 == hash_canonico(saida)
        assert manifest.normalizer == NORMALIZADOR
        assert manifest.path == str(saida)
        assert fetcher.download_skip_reason(_entrada(), saida) is None
        assert _arquivos(tmp_path) == [
            "regional/X@20261006.json",
            "regional/X@20261006.json.manifest.json",
        ]

    def test_pasta_de_saida_atras_de_um_link_simbolico(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        real = tmp_path / "real"
        real.mkdir()
        link = tmp_path / "link"
        link.symlink_to(real, target_is_directory=True)
        primeiro = _doc(_obs("1.0"), _obs("2.0", "4"))
        segundo = _doc(_obs("2.0", "4"), _obs("1.0"))
        _servir(monkeypatch, [primeiro, segundo])

        saida = fetcher.download_entry(_entrada(), link, force=True)
        de_novo = fetcher.download_entry(_entrada(), link, force=True)

        assert saida == real / "regional" / "X@20261006.json"
        assert de_novo == saida
        assert saida.read_bytes() == primeiro
        assert _arquivos(real) == [
            "regional/X@20261006.json",
            "regional/X@20261006.json.manifest.json",
        ]

    def test_mesmas_observacoes_em_outra_ordem_nao_geram_versao_nova(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        primeiro = _doc(_obs("1.0"), _obs("2.0", "4"), _obs("null", "5"))
        segundo = _doc(_obs("null", "5"), _obs("1.0"), _obs("2.0", "4"))
        _servir(monkeypatch, [primeiro, segundo])
        saida = fetcher.download_entry(_entrada(), tmp_path, force=True)
        sidecar = saida.with_name(saida.name + ".manifest.json")
        antes = json.loads(sidecar.read_text())
        assert read_sidecar_verified_at(saida) is None

        de_novo = fetcher.download_entry(_entrada(), tmp_path, force=True)

        assert de_novo == saida
        assert saida.read_bytes() == primeiro  # nem reordenado nem reescrito
        depois = json.loads(sidecar.read_text())
        assert depois["sha256"] == antes["sha256"]
        assert depois["fetched_at"] == antes["fetched_at"]
        assert depois["content_sha256"] == antes["content_sha256"]
        assert read_sidecar_verified_at(saida) is not None
        assert fetcher.download_skip_reason(_entrada(), de_novo) == RAZAO_REGERADO
        assert fetcher.download_skip_reason(_entrada(), de_novo) is None  # uma vez só
        assert _arquivos(tmp_path) == [
            "regional/X@20261006.json",
            "regional/X@20261006.json.manifest.json",
        ]

    def test_valor_revisado_vira_versao_nova(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        primeiro = _doc(_obs("1.0"), _obs("2.0", "4"))
        revisado = _doc(_obs("2.0", "4"), _obs("1.5"))
        _servir(monkeypatch, [primeiro, revisado])
        saida = fetcher.download_entry(_entrada(), tmp_path, force=True)

        de_novo = fetcher.download_entry(_entrada(), tmp_path, force=True)

        assert de_novo == saida
        assert saida.read_bytes() == revisado
        manifest = read_manifest_sidecar(saida)
        assert manifest is not None
        assert manifest.sha256 == hashlib.sha256(revisado).hexdigest()
        assert manifest.content_sha256 == hash_canonico(saida)
        assert fetcher.download_skip_reason(_entrada(), de_novo) is None

    def test_observacao_a_mais_vira_versao_nova(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        primeiro = _doc(_obs("1.0"))
        maior = _doc(_obs("1.0"), _obs("3.0", "5"))
        _servir(monkeypatch, [primeiro, maior])
        saida = fetcher.download_entry(_entrada(), tmp_path, force=True)

        fetcher.download_entry(_entrada(), tmp_path, force=True)

        assert saida.read_bytes() == maior
        assert fetcher.download_skip_reason(_entrada(), saida) is None

    def test_carimbo_novo_com_o_mesmo_dado_mantem_a_versao_anterior(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        primeiro = _doc(_obs("1.0"), _obs("2.0", "4"))
        _servir(monkeypatch, [primeiro, _doc(_obs("2.0", "4"), _obs("1.0"))])
        antiga = fetcher.download_entry(_entrada(), tmp_path, force=True)

        mantida = fetcher.download_entry(
            _entrada("2026-11-04T09:30:05.000-03:00"), tmp_path, force=True
        )

        assert mantida == antiga
        assert antiga.read_bytes() == primeiro
        assert fetcher.download_skip_reason(_entrada(), mantida) == RAZAO_REGERADO
        assert _arquivos(tmp_path) == [
            "regional/X@20261006.json",
            "regional/X@20261006.json.manifest.json",
        ]

    def test_carimbo_novo_com_dado_novo_fica_ao_lado_da_anterior(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        primeiro = _doc(_obs("1.0"))
        revisado = _doc(_obs("1.5"))
        _servir(monkeypatch, [primeiro, revisado])
        antiga = fetcher.download_entry(_entrada(), tmp_path, force=True)

        nova = fetcher.download_entry(
            _entrada("2026-11-04T09:30:05.000-03:00"), tmp_path, force=True
        )

        assert nova.name == "X@20261104.json"
        assert antiga.read_bytes() == primeiro and nova.read_bytes() == revisado
        assert fetcher.download_skip_reason(_entrada(), nova) is None

    def test_anterior_ilegivel_nao_quebra_o_sync(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        destino = tmp_path / "regional" / "X@20261006.json"
        _guardar(destino, b"\xff\xfe nao e json")
        corpo = _doc(_obs("1.0"))
        _servir(monkeypatch, [corpo])

        saida = fetcher.download_entry(_entrada(), tmp_path, force=True)

        assert saida == destino and destino.read_bytes() == corpo
        assert fetcher.download_skip_reason(_entrada(), saida) is None

    def test_o_resumo_do_sync_nao_conta_a_serie_regerada(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        a = _doc(_obs("1.0"), _obs("2.0", "4"))
        b = _doc(_obs("2.0", "4"), _obs("1.0"))
        _servir(monkeypatch, [a, b])
        fetcher.download_datasets([_entrada()], tmp_path, workers=1, force=True)
        assert fetcher.last_download_stats.skipped_items == []

        fetcher.download_datasets([_entrada()], tmp_path, workers=1, force=True)

        assert fetcher.last_download_stats.skipped_items == [("X", RAZAO_REGERADO)]

    def test_dry_run_nao_cria_pasta_de_trabalho(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pedidos = _servir(monkeypatch, [])
        saida = fetcher.download_entry(_entrada(), tmp_path, dry_run=True)
        assert saida == tmp_path / "regional" / "X@20261006.json"
        assert list(tmp_path.iterdir()) == [] and pedidos == []

    def test_falha_no_download_nao_deixa_pasta_de_trabalho(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def handler(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(500)

        http = HttpClient(attempts=1, transport=httpx2.MockTransport(handler))
        monkeypatch.setattr(fetcher, "client", http)
        with pytest.raises(RetryError):
            fetcher.download_entry(_entrada(), tmp_path, force=True)
        assert not [p for p in tmp_path.iterdir() if p.name.startswith(".")]


# -- bruto efêmero, sidecar parado, resíduo ------------------------------------


def _sidecar(path: Path) -> Path:
    return path.with_name(path.name + ".manifest.json")


def _so_sidecar(destino: Path, corpo: bytes, **extra: Any) -> None:
    """A versão vigente numa máquina em que o dado é apagado depois do envio."""
    _guardar(destino, corpo, **extra)
    destino.unlink()


def _com_hash(destino: Path, corpo: bytes, **extra: Any) -> None:
    _guardar(destino, corpo, **extra)
    base = destino.parent / "tmp-hash.json"
    base.write_bytes(corpo)
    hash_ = hash_canonico(base)
    base.unlink()
    carga = json.loads(_sidecar(destino).read_text())
    carga.update(content_sha256=hash_, normalizer=NORMALIZADOR)
    carga["metadata"] = {"content_sha256_de": carga["sha256"]}
    _sidecar(destino).write_text(json.dumps(carga))


def _novo(tmp_path: Path, corpo: bytes) -> tuple[Path, Path]:
    destino = tmp_path / "regional" / "X@20261006.json"
    novo = tmp_path / ".rascunho" / "regional" / "X@20261006.json"
    _guardar(novo, corpo)
    return novo, destino


class TestDadoApagado:
    A = _doc(_obs("1.0"), _obs("2.0", "4"))
    A_EMBARALHADO = _doc(_obs("2.0", "4"), _obs("1.0"))

    def test_hash_igual_no_sidecar_descarta_a_copia_nova(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A_EMBARALHADO)
        _com_hash(destino, self.A)
        destino.unlink()
        antes = json.loads(_sidecar(destino).read_text())

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == destino
        assert not destino.exists() and not novo.exists()
        assert not _sidecar(novo).exists()
        depois = json.loads(_sidecar(destino).read_text())
        assert depois["sha256"] == antes["sha256"]
        assert depois["fetched_at"] == antes["fetched_at"]
        assert read_sidecar_verified_at(destino) is not None

    def test_sidecar_sem_hash_vira_versao_nova_com_hash(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A_EMBARALHADO)
        _so_sidecar(destino, self.A)

        feito = reconciliar(novo, destino)

        assert feito.status == "changed"
        assert destino.read_bytes() == self.A_EMBARALHADO
        manifest = read_manifest_sidecar(destino)
        assert manifest is not None
        assert manifest.content_sha256 == hash_canonico(destino)
        assert manifest.normalizer == NORMALIZADOR

    def test_hash_diferente_no_sidecar_vira_versao_nova(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, _doc(_obs("9.0")))
        _com_hash(destino, self.A)
        destino.unlink()

        feito = reconciliar(novo, destino)

        assert feito.status == "changed"
        assert destino.read_bytes() == _doc(_obs("9.0"))
        assert read_sidecar_verified_at(destino) is None

    def test_hash_de_outra_regra_nao_e_comparado(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A_EMBARALHADO)
        _com_hash(destino, self.A)
        carga = json.loads(_sidecar(destino).read_text())
        carga["normalizer"] = "outra-regra"
        _sidecar(destino).write_text(json.dumps(carga))
        destino.unlink()

        assert reconciliar(novo, destino).status == "changed"

    def test_com_varios_carimbos_vale_o_sidecar_mais_novo(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A_EMBARALHADO)
        pasta = destino.parent
        _com_hash(pasta / "X@20260101.json", self.A_EMBARALHADO)
        (pasta / "X@20260101.json").unlink()
        _com_hash(pasta / "X@20261001.json", _doc(_obs("7.0")))
        (pasta / "X@20261001.json").unlink()

        feito = reconciliar(novo, destino)

        # O vigente é o de 20261001 (outro dado): o de 20260101 não conta.
        assert feito.status == "changed"

    def test_com_varios_carimbos_o_mais_novo_com_o_mesmo_dado_descarta(
        self, tmp_path: Path
    ) -> None:
        novo, destino = _novo(tmp_path, self.A_EMBARALHADO)
        pasta = destino.parent
        _com_hash(pasta / "X@20260101.json", _doc(_obs("7.0")))
        (pasta / "X@20260101.json").unlink()
        _com_hash(pasta / "X@20261001.json", self.A)
        (pasta / "X@20261001.json").unlink()

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == pasta / "X@20261001.json"
        assert read_sidecar_verified_at(pasta / "X@20261001.json") is not None
        assert read_sidecar_verified_at(pasta / "X@20260101.json") is None

    @pytestmark_sync
    def test_sync_com_o_dado_apagado_depois_do_envio(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _servir(monkeypatch, [self.A, self.A_EMBARALHADO])
        saida = fetcher.download_entry(_entrada(), tmp_path, force=True)
        saida.unlink()  # o envio apagou o dado e deixou o sidecar

        de_novo = fetcher.download_entry(_entrada(), tmp_path, force=True)

        assert de_novo == saida and not saida.exists()
        assert fetcher.download_skip_reason(_entrada(), de_novo) == RAZAO_REGERADO
        assert _arquivos(tmp_path) == ["regional/X@20261006.json.manifest.json"]


class TestSidecarIntegro:
    def test_regravacao_preserva_mtime_e_modo(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, _doc(_obs("2.0", "4"), _obs("1.0")))
        _guardar(destino, _doc(_obs("1.0"), _obs("2.0", "4")))
        sidecar = _sidecar(destino)
        sidecar.chmod(0o600)
        os.utime(sidecar, ns=(1_700_000_000 * 10**9, 1_700_000_000 * 10**9))

        assert reconciliar(novo, destino).skipped

        stat = sidecar.stat()
        assert stat.st_mtime_ns == 1_700_000_000 * 10**9
        assert stat.st_mode & 0o7777 == 0o600
        carga = json.loads(sidecar.read_text())
        assert carga["content_sha256"] and carga["verified_at"]


class TestSidecarParado:
    """Dado local cujo sidecar declara outro sha256: é a única cópia, não se toca."""

    LOCAL = _doc(_obs("1.0"), _obs("2.0", "4"))

    def _preparar(self, tmp_path: Path, novo_corpo: bytes) -> tuple[Path, Path, Path]:
        novo, destino = _novo(tmp_path, novo_corpo)
        _guardar(destino, self.LOCAL)
        sidecar = _sidecar(destino)
        carga = json.loads(sidecar.read_text())
        carga["sha256"] = "ab" * 32  # o sidecar descreve outro conteúdo
        sidecar.write_text(json.dumps(carga))
        sidecar.chmod(0o640)
        os.utime(sidecar, ns=(1_700_000_000 * 10**9, 1_700_000_000 * 10**9))
        return novo, destino, sidecar

    def _estado(self, destino: Path, sidecar: Path) -> tuple[Any, ...]:
        stat = sidecar.stat()
        return (
            destino.read_bytes(),
            sidecar.read_bytes(),
            stat.st_mtime_ns,
            stat.st_mode & 0o7777,
        )

    def test_copia_nova_diferente_falha_sem_tocar_em_nada(self, tmp_path: Path) -> None:
        novo, destino, sidecar = self._preparar(tmp_path, _doc(_obs("9.0")))
        antes = self._estado(destino, sidecar)

        with pytest.raises(ConflitoDeVersaoError) as exc:
            reconciliar(novo, destino)

        assert self._estado(destino, sidecar) == antes
        mensagem = str(exc.value)
        assert hashlib.sha256(self.LOCAL).hexdigest() in mensagem
        assert "ab" * 32 in mensagem and "X@20261006.json" in mensagem
        assert "preserve" in mensagem
        assert _arquivos(tmp_path / "regional") == [
            "X@20261006.json",
            "X@20261006.json.manifest.json",
        ]

    def test_copia_nova_ilegivel_tambem_falha(self, tmp_path: Path) -> None:
        novo, destino, sidecar = self._preparar(tmp_path, b"<html>manutencao</html>")
        antes = self._estado(destino, sidecar)
        with pytest.raises(ConflitoDeVersaoError):
            reconciliar(novo, destino)
        assert self._estado(destino, sidecar) == antes

    def test_mesmo_hash_canonico_e_pulada_sem_gravar_nada(self, tmp_path: Path) -> None:
        novo, destino, sidecar = self._preparar(
            tmp_path, _doc(_obs("2.0", "4"), _obs("1.0"))
        )
        antes = self._estado(destino, sidecar)

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == destino
        assert self._estado(destino, sidecar) == antes
        carga = json.loads(sidecar.read_text())
        assert "verified_at" not in carga and "content_sha256" not in carga
        assert not novo.exists()

    @pytestmark_sync
    def test_sync_conta_o_erro_e_segue_com_as_outras_series(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        local = tmp_path / "regional" / "X@20261006.json"
        _guardar(local, self.LOCAL)
        carga = json.loads(_sidecar(local).read_text())
        carga["sha256"] = "ab" * 32
        _sidecar(local).write_text(json.dumps(carga))
        (outra,) = _series_to_entries(
            [{"SERCODIGO": "Y", "BASNOME": "Regional", "SERATUALIZACAO": "2026-10-06"}]
        )
        # X (primeira da fila) chega diferente; Y é série nova.
        _servir_por_codigo(
            monkeypatch, {"X": _doc(_obs("9.0")), "Y": _doc(_obs("5.0"))}
        )

        baixadas, total, erros = fetcher.download_datasets(
            [_entrada(), outra], tmp_path, workers=1, force=True
        )

        assert total == 2 and baixadas == 1
        assert [e[0] for e in erros] == ["X"]
        assert "sha256" in erros[0][1] and "ab" * 32 in erros[0][1]
        assert local.read_bytes() == self.LOCAL
        assert (tmp_path / "regional" / "Y@20261006.json").is_file()

    @pytestmark_sync
    def test_sync_lista_a_serie_reordenada_como_pulada(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        local = tmp_path / "regional" / "X@20261006.json"
        _guardar(local, self.LOCAL)
        carga = json.loads(_sidecar(local).read_text())
        carga["sha256"] = "ab" * 32
        _sidecar(local).write_text(json.dumps(carga))
        _servir(monkeypatch, [_doc(_obs("2.0", "4"), _obs("1.0"))])

        fetcher.download_datasets([_entrada()], tmp_path, workers=1, force=True)

        assert fetcher.last_download_stats.skipped_items == [("X", RAZAO_REGERADO)]
        assert local.read_bytes() == self.LOCAL


class TestResiduo:
    def test_conversor_do_lake_ignora_pasta_oculta(self, tmp_path: Path) -> None:
        from ipeadata_fetcher.lake import _selecionar_brutos

        bruto = tmp_path / "bruto"
        (bruto / "regional").mkdir(parents=True)
        (bruto / "regional" / "X@20261006.json").write_text("{}")
        residuo = bruto / ".reverificacao-abc123" / "regional"
        residuo.mkdir(parents=True)
        (residuo / "X@20261201.json").write_text("{}")
        (bruto / "regional" / ".oculto@20261201.json").write_text("{}")

        selecao = _selecionar_brutos(bruto)

        assert [p.relative_to(bruto).as_posix() for p in selecao.valores] == [
            "regional/X@20261006.json"
        ]

    def test_conversor_funciona_com_a_propria_entrada_numa_pasta_oculta(
        self, tmp_path: Path
    ) -> None:
        from ipeadata_fetcher.lake import _selecionar_brutos

        bruto = tmp_path / ".dados" / "bruto"
        (bruto / "regional").mkdir(parents=True)
        (bruto / "regional" / "X@20261006.json").write_text("{}")
        assert len(_selecionar_brutos(bruto).valores) == 1

    def test_sync_limpa_pastas_de_trabalho_antigas(self, tmp_path: Path) -> None:
        antiga = tmp_path / ".reverificacao-velha"
        recente = tmp_path / ".reverificacao-nova"
        outra = tmp_path / ".outra-coisa"
        for pasta in (antiga, recente, outra):
            (pasta / "regional").mkdir(parents=True)
            (pasta / "regional" / "X@20261006.json").write_text("{}")
        dois_dias = time.time() - 2 * 86400
        os.utime(antiga, (dois_dias, dois_dias))
        os.utime(outra, (dois_dias, dois_dias))

        fetcher.download_datasets([], tmp_path, workers=1)

        assert not antiga.exists()
        assert recente.exists() and outra.exists()


class TestCarimboQueRecua:
    """A fonte volta a servir um carimbo menor que o da versão vigente."""

    A = _doc(_obs("1.0"), _obs("2.0", "4"))
    A_EMBARALHADO = _doc(_obs("2.0", "4"), _obs("1.0"))
    D = _doc(_obs("7.0"))

    def _montar(self, tmp_path: Path, novo_corpo: bytes) -> tuple[Path, Path, Path]:
        """Destino ``@20261006`` só com o sidecar de A; vigente ``@20261105`` com D."""
        novo, destino = _novo(tmp_path, novo_corpo)
        _com_hash(destino, self.A)
        destino.unlink()
        vigente = destino.parent / "X@20261105.json"
        _com_hash(vigente, self.D)
        return novo, destino, vigente

    def test_a_volta_a_um_dado_antigo_nao_da_igual_a_vigente(
        self, tmp_path: Path
    ) -> None:
        """A é diferente da vigente D: a conferência vai para o destino, não para D."""
        novo, destino, vigente = self._montar(tmp_path, self.A_EMBARALHADO)

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == destino
        assert "@20261105" not in feito.motivo
        assert read_sidecar_verified_at(destino) is not None
        assert read_sidecar_verified_at(vigente) is None
        assert not destino.exists()  # só o sidecar, como estava

    def test_dado_diferente_do_destino_e_da_vigente_falha(self, tmp_path: Path) -> None:
        novo, destino, vigente = self._montar(tmp_path, _doc(_obs("5.5")))
        antes = (_sidecar(destino).read_bytes(), vigente.read_bytes())

        with pytest.raises(ConflitoDeVersaoError, match="carimbo menor"):
            reconciliar(novo, destino)

        assert (_sidecar(destino).read_bytes(), vigente.read_bytes()) == antes
        assert not destino.exists()
        assert read_sidecar_verified_at(vigente) is None

    def test_dado_exato_com_hash_no_sidecar_e_pulado(self, tmp_path: Path) -> None:
        novo, destino, vigente = self._montar(tmp_path, self.A)

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == destino
        assert not destino.exists() and vigente.read_bytes() == self.D

    def test_o_dado_exato_do_sidecar_sem_hash_volta(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A)
        _so_sidecar(destino, self.A)  # sidecar sem hash canônico
        _com_hash(destino.parent / "X@20261105.json", self.D)

        feito = reconciliar(novo, destino)

        assert feito.status == "changed" and feito.mantido == destino
        assert destino.read_bytes() == self.A
        assert (destino.parent / "X@20261105.json").read_bytes() == self.D

    def test_igual_a_vigente_e_pulado_mesmo_com_destino_diferente(
        self, tmp_path: Path
    ) -> None:
        novo, destino, vigente = self._montar(tmp_path, _doc(_obs("7.0")))

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == vigente
        assert read_sidecar_verified_at(vigente) is not None
        assert not destino.exists()

    def test_destino_com_dado_tambem_nao_e_sobrescrito(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, _doc(_obs("3.0")))
        _com_hash(destino, self.A)
        _com_hash(destino.parent / "X@20261105.json", self.D)
        antes = destino.read_bytes()

        with pytest.raises(ConflitoDeVersaoError):
            reconciliar(novo, destino)

        assert destino.read_bytes() == antes

    def test_destino_livre_com_vigente_mais_nova_grava_normalmente(
        self, tmp_path: Path
    ) -> None:
        novo, destino = _novo(tmp_path, self.A)
        _com_hash(destino.parent / "X@20261105.json", self.D)

        assert reconciliar(novo, destino).status == "changed"
        assert destino.read_bytes() == self.A


class TestHashAmarradoAoSha:
    """O ``content_sha256`` só vale para o arquivo (``sha256``) a que se refere."""

    A = _doc(_obs("1.0"), _obs("2.0", "4"))
    D = _doc(_obs("7.0"))

    def test_hash_de_outro_arquivo_no_sidecar_nao_conta(self, tmp_path: Path) -> None:
        """Sidecar com o sha256 de D e o content_sha256 de A: chega A, é versão nova."""
        novo, destino = _novo(tmp_path, _doc(_obs("2.0", "4"), _obs("1.0")))
        _com_hash(destino, self.A)
        carga = json.loads(_sidecar(destino).read_text())
        carga["sha256"] = hashlib.sha256(self.D).hexdigest()
        carga["metadata"] = {}
        _sidecar(destino).write_text(json.dumps(carga))
        destino.unlink()

        assert reconciliar(novo, destino).status == "changed"

    def test_hash_ligado_a_outro_sha_nao_conta(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, _doc(_obs("2.0", "4"), _obs("1.0")))
        _com_hash(destino, self.A)
        carga = json.loads(_sidecar(destino).read_text())
        carga["sha256"] = hashlib.sha256(self.D).hexdigest()  # a ligação ficou em A
        _sidecar(destino).write_text(json.dumps(carga))
        destino.unlink()

        assert reconciliar(novo, destino).status == "changed"

    def test_sidecar_antigo_sem_a_ligacao_vale_como_sem_hash(
        self, tmp_path: Path
    ) -> None:
        novo, destino = _novo(tmp_path, _doc(_obs("2.0", "4"), _obs("1.0")))
        _com_hash(destino, self.A)
        carga = json.loads(_sidecar(destino).read_text())
        carga["metadata"] = {}
        _sidecar(destino).write_text(json.dumps(carga))
        destino.unlink()

        assert reconciliar(novo, destino).status == "changed"

    def test_com_dado_o_hash_sem_ligacao_e_recalculado(self, tmp_path: Path) -> None:
        """Hash antigo e errado no sidecar: com o dado, o arquivo é relido."""
        novo, destino = _novo(tmp_path, _doc(_obs("2.0", "4"), _obs("1.0")))
        _guardar(destino, self.A)
        carga = json.loads(_sidecar(destino).read_text())
        carga.update(content_sha256="f" * 64, normalizer=NORMALIZADOR)
        _sidecar(destino).write_text(json.dumps(carga))

        feito = reconciliar(novo, destino)

        assert feito.skipped
        manifest = read_manifest_sidecar(destino)
        assert manifest is not None
        assert manifest.content_sha256 == hash_canonico(destino)
        assert manifest.metadata["content_sha256_de"] == manifest.sha256

    def test_versao_nova_grava_a_ligacao(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A)
        reconciliar(novo, destino)
        manifest = read_manifest_sidecar(destino)
        assert manifest is not None
        assert manifest.metadata["content_sha256_de"] == manifest.sha256


class TestDadoSemSidecarValido:
    """Dado sem sidecar válido não tem descrição confiável: nunca se sobrescreve."""

    LOCAL = _doc(_obs("1.0"), _obs("2.0", "4"))
    REORDENADO = _doc(_obs("2.0", "4"), _obs("1.0"))
    OUTRO = _doc(_obs("9.0"))

    def _sem_sidecar(self, tmp_path: Path, novo_corpo: bytes) -> tuple[Path, Path]:
        novo, destino = _novo(tmp_path, novo_corpo)
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_bytes(self.LOCAL)
        return novo, destino

    def _arquivos_do_destino(self, destino: Path) -> list[str]:
        return _arquivos(destino.parent)

    def test_conteudo_diferente_sem_sidecar_falha_e_o_dado_fica(
        self, tmp_path: Path
    ) -> None:
        novo, destino = self._sem_sidecar(tmp_path, self.OUTRO)
        antes = destino.stat().st_mtime_ns

        with pytest.raises(ConflitoDeVersaoError, match="não tem sidecar") as exc:
            reconciliar(novo, destino)

        assert hashlib.sha256(self.LOCAL).hexdigest() in str(exc.value)
        assert (
            destino.read_bytes() == self.LOCAL and destino.stat().st_mtime_ns == antes
        )
        assert self._arquivos_do_destino(destino) == ["X@20261006.json"]

    @pytest.mark.parametrize("lixo", [b"", b'{"sha256": "ab', b"[]", b"null"])
    def test_sidecar_ilegivel_falha_e_nada_e_tocado(
        self, tmp_path: Path, lixo: bytes
    ) -> None:
        novo, destino = self._sem_sidecar(tmp_path, self.OUTRO)
        _sidecar(destino).write_bytes(lixo)

        with pytest.raises(ConflitoDeVersaoError, match="sidecar ilegível"):
            reconciliar(novo, destino)

        assert destino.read_bytes() == self.LOCAL
        assert _sidecar(destino).read_bytes() == lixo

    @pytest.mark.skipif(os.geteuid() == 0, reason="root lê qualquer arquivo")
    def test_dado_que_nao_se_le_e_protegido(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.OUTRO)
        _guardar(destino, self.LOCAL)
        destino.chmod(0)
        try:
            with pytest.raises(ConflitoDeVersaoError, match="não pôde ser lido"):
                reconciliar(novo, destino)
        finally:
            destino.chmod(0o600)
        assert destino.read_bytes() == self.LOCAL

    @pytest.mark.parametrize("lixo", [None, b"{"])
    def test_bytes_identicos_recebem_o_sidecar_da_copia_nova(
        self, tmp_path: Path, lixo: bytes | None
    ) -> None:
        novo, destino = self._sem_sidecar(tmp_path, self.LOCAL)
        if lixo is not None:
            _sidecar(destino).write_bytes(lixo)
        antes = destino.stat().st_mtime_ns

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == destino
        assert (
            destino.read_bytes() == self.LOCAL and destino.stat().st_mtime_ns == antes
        )
        manifest = read_manifest_sidecar(destino)
        assert manifest is not None
        assert manifest.sha256 == hashlib.sha256(self.LOCAL).hexdigest()
        assert manifest.path == str(destino)
        assert manifest.content_sha256 == hash_canonico(destino)
        assert manifest.metadata["content_sha256_de"] == manifest.sha256
        assert not novo.exists() and not _sidecar(novo).exists()
        assert self._arquivos_do_destino(destino) == [
            "X@20261006.json",
            "X@20261006.json.manifest.json",
        ]

    def test_bytes_identicos_com_sidecar_legivel_de_outro_sha_nao_gravam(
        self, tmp_path: Path
    ) -> None:
        novo, destino = _novo(tmp_path, self.LOCAL)
        _guardar(destino, self.LOCAL)
        carga = json.loads(_sidecar(destino).read_text())
        carga["sha256"] = "cd" * 32
        _sidecar(destino).write_text(json.dumps(carga))
        antes = _sidecar(destino).read_bytes()

        feito = reconciliar(novo, destino)

        assert feito.skipped
        assert _sidecar(destino).read_bytes() == antes

    def test_outra_ordem_sem_sidecar_e_pulada_com_aviso(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        novo, destino = self._sem_sidecar(tmp_path, self.REORDENADO)

        with caplog.at_level("WARNING"):
            feito = reconciliar(novo, destino)

        assert feito.skipped and not _sidecar(destino).exists()
        assert destino.read_bytes() == self.LOCAL
        aviso = " ".join(r.getMessage() for r in caplog.records)
        assert hashlib.sha256(self.LOCAL).hexdigest() in aviso
        assert "não tem sidecar" in aviso and "sidecar válido" in aviso

    def test_descarte_com_sidecar_parado_deixa_aviso_com_os_dois_sha(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        novo, destino = _novo(tmp_path, self.REORDENADO)
        _guardar(destino, self.LOCAL)
        carga = json.loads(_sidecar(destino).read_text())
        carga["sha256"] = "cd" * 32
        _sidecar(destino).write_text(json.dumps(carga))

        with caplog.at_level("WARNING"):
            reconciliar(novo, destino)

        aviso = " ".join(r.getMessage() for r in caplog.records)
        assert hashlib.sha256(self.LOCAL).hexdigest() in aviso and "cd" * 32 in aviso

    def test_destino_parado_com_vigente_maior_nao_diz_mesmo_conteudo_da_vigente(
        self, tmp_path: Path
    ) -> None:
        novo, destino = self._sem_sidecar(tmp_path, self.REORDENADO)
        _com_hash(destino.parent / "X@20261105.json", self.OUTRO)

        feito = reconciliar(novo, destino)

        assert feito.skipped and feito.mantido == destino
        assert "X@20261006.json" in feito.motivo
        assert "mesmo conteúdo" not in feito.motivo


class TestInterrupcao:
    """O processo morre depois de gravar o dado e antes de gravar o sidecar."""

    def _morrer(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from ipeadata_fetcher import regeneracao

        def falha(*_a: Any, **_k: Any) -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr(regeneracao, "write_manifest_sidecar", falha)

    def test_destino_novo_fica_sem_sidecar_e_a_rodada_seguinte_o_grava(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        b = _doc(_obs("1.0"), _obs("2.0", "4"))
        novo, destino = _novo(tmp_path, b)
        with monkeypatch.context() as m:
            self._morrer(m)
            with pytest.raises(KeyboardInterrupt):
                reconciliar(novo, destino)
        assert destino.read_bytes() == b and not _sidecar(destino).exists()

        # Rodada seguinte: os mesmos bytes recebem o sidecar da cópia nova.
        novo2 = tmp_path / ".rascunho2" / "regional" / "X@20261006.json"
        _guardar(novo2, b)
        assert reconciliar(novo2, destino).skipped
        manifest = read_manifest_sidecar(destino)
        assert manifest is not None and manifest.sha256 == hashlib.sha256(b).hexdigest()

    def test_destino_novo_outra_ordem_fica_protegido_e_pulado(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        b = _doc(_obs("1.0"), _obs("2.0", "4"))
        novo, destino = _novo(tmp_path, b)
        with monkeypatch.context() as m:
            self._morrer(m)
            with pytest.raises(KeyboardInterrupt):
                reconciliar(novo, destino)

        novo2 = tmp_path / ".rascunho2" / "regional" / "X@20261006.json"
        _guardar(novo2, _doc(_obs("2.0", "4"), _obs("1.0")))
        assert reconciliar(novo2, destino).skipped
        assert destino.read_bytes() == b and not _sidecar(destino).exists()

    def test_sobre_sidecar_antigo_fica_parado_e_protegido(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        a, b = _doc(_obs("1.0")), _doc(_obs("5.0"))
        novo, destino = _novo(tmp_path, b)
        _com_hash(destino, a)
        with monkeypatch.context() as m:
            self._morrer(m)
            with pytest.raises(KeyboardInterrupt):
                reconciliar(novo, destino)
        assert destino.read_bytes() == b  # dado B com o sidecar de A: parado

        # B de novo (mesmos bytes): pulada, sem gravar nada no sidecar parado.
        novo2 = tmp_path / ".rascunho2" / "regional" / "X@20261006.json"
        _guardar(novo2, b)
        antes = _sidecar(destino).read_bytes()
        assert reconciliar(novo2, destino).skipped
        assert _sidecar(destino).read_bytes() == antes
        # Conteúdo diferente: conflito, nada sobrescrito.
        novo3 = tmp_path / ".rascunho3" / "regional" / "X@20261006.json"
        _guardar(novo3, _doc(_obs("8.0")))
        with pytest.raises(ConflitoDeVersaoError):
            reconciliar(novo3, destino)
        assert destino.read_bytes() == b


class TestFalsoConflitoDepoisDoRecuo:
    A = _doc(_obs("1.0"), _obs("2.0", "4"))
    A_EMBARALHADO = _doc(_obs("2.0", "4"), _obs("1.0"))
    D = _doc(_obs("7.0"))

    def test_a_cada_rodada_o_mesmo_dado_e_pulado(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A)
        _com_hash(destino.parent / "X@20261105.json", self.D)

        assert reconciliar(novo, destino).status == "changed"
        assert destino.read_bytes() == self.A

        outro = tmp_path / ".rascunho2" / "regional" / "X@20261006.json"
        _guardar(outro, self.A_EMBARALHADO)
        feito = reconciliar(outro, destino)

        assert feito.skipped and feito.mantido == destino
        assert destino.read_bytes() == self.A
        assert read_sidecar_verified_at(destino) is not None
        assert read_sidecar_verified_at(destino.parent / "X@20261105.json") is None

    def test_depois_de_uma_devolucao_tambem(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A)
        _so_sidecar(destino, self.A)  # sidecar sem hash canônico
        _com_hash(destino.parent / "X@20261105.json", self.D)
        assert reconciliar(novo, destino).status == "changed"  # a devolução

        outro = tmp_path / ".rascunho2" / "regional" / "X@20261006.json"
        _guardar(outro, self.A_EMBARALHADO)

        assert reconciliar(outro, destino).skipped

    def test_destino_parado_nunca_recebe_verified_at(self, tmp_path: Path) -> None:
        novo, destino = _novo(tmp_path, self.A_EMBARALHADO)
        _guardar(destino, self.A)
        carga = json.loads(_sidecar(destino).read_text())
        carga["sha256"] = "ef" * 32
        _sidecar(destino).write_text(json.dumps(carga))
        _com_hash(destino.parent / "X@20261105.json", self.D)

        assert reconciliar(novo, destino).skipped
        assert "verified_at" not in json.loads(_sidecar(destino).read_text())


@pytestmark_sync
class TestResumoDeConflitos:
    def test_conflitos_ganham_linha_propria_e_aviso_com_a_lista(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        local = tmp_path / "regional" / "X@20261006.json"
        local.parent.mkdir(parents=True)
        local.write_bytes(_doc(_obs("1.0")))  # sem sidecar
        _servir_por_codigo(monkeypatch, {"X": _doc(_obs("9.0"))})

        with caplog.at_level("WARNING"):
            _, _, erros = fetcher.download_datasets(
                [_entrada()], tmp_path, workers=1, force=True
            )

        assert [e[0] for e in erros] == ["X"]
        saida = capsys.readouterr().out
        assert "1 série(s) com conflito de versão" in saida and "X" in saida
        assert any(
            "conflito de versão" in r.getMessage() and "X" in r.getMessage()
            for r in caplog.records
        )

    def test_sem_conflito_nao_imprime_a_linha(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        _servir_por_codigo(monkeypatch, {"X": _doc(_obs("9.0"))})
        fetcher.download_datasets([_entrada()], tmp_path, workers=1, force=True)
        assert "conflito de versão" not in capsys.readouterr().out
