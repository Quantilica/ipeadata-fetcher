"""Typer plugin for quantilica-cli integration."""

from __future__ import annotations

import contextvars
import datetime as dt
import functools
import glob
import inspect
import logging
import os
import shutil
import tempfile
import threading
import typing
from pathlib import Path
from typing import Any

import typer
from quantilica.cli.sdk import CheckPlanItem, FetcherApp, make_resolve_groups
from quantilica.cli.ui import get_console
from quantilica.core.http import HostPolicy, HttpClient
from quantilica.core.registry import FetcherInfo
from quantilica.core.sync import FreshnessPolicy

from .backfill import (
    STATE_NAME,
    StateLockedError,
    load_state,
    rebuild_state,
    run_backfill,
)
from .catalog import GROUP_ALIASES, GROUPS, is_ativa
from .catalog import list_datasets as _catalog_list_datasets
from .client import IpeadataClient
from .constants import ODATA_HOST
from .regeneracao import (
    RASCUNHO_PREFIXO,
    ConflitoDeVersaoError,
    Reconciliacao,
    limpar_rascunhos,
    reconciliar,
)
from .storage import DataRepository

# O SDK espera ``alias -> lista de grupos``; passar a string crua faria ``list("all")``
# virar ['a', 'l', 'l'] ("Grupo desconhecido: 'a'").
logger = logging.getLogger(__name__)

ALIASES: dict[str, list[str]] = {
    alias: [canon] for alias, canon in GROUP_ALIASES.items()
}
resolve_groups = make_resolve_groups(GROUPS, ALIASES)


# ``--somente-ativas`` chega ao ``list_datasets`` (chamado pelo SDK só com o grupo)
# por uma variável de contexto, definida durante o comando.
_SOMENTE_ATIVAS: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "ipeadata_somente_ativas", default=False
)


def list_datasets(group: str | None = None) -> list[dict[str, Any]]:
    """Catálogo do grupo, sem as séries inativas se ``--somente-ativas``."""
    return _catalog_list_datasets(group, somente_ativas=_SOMENTE_ATIVAS.get())


def _stamp_from_entry(entry: dict[str, Any]) -> dt.date | None:
    """Data de versão da série (``SERATUALIZACAO``), se disponível.

    O OData do Ipeadata não responde ``HEAD``; sem este carimbo o caminho cairia
    na data de hoje e o modo plano Postgres nunca casaria a versão, forçando
    re-download diário das ~4 mil séries.
    """
    raw = entry.get("seratualizacao")
    if not raw:
        return None
    try:
        return dt.datetime.fromisoformat(str(raw)).date()
    except (TypeError, ValueError):
        return None


def path_builder(
    output_dir: Path, entry: dict[str, Any], last_modified: dt.date | None
) -> Path:
    """Build local storage path for a dataset entry."""
    stamp = _stamp_from_entry(entry) or last_modified
    return DataRepository(output_dir).path_for_entry(entry, last_modified=stamp)


@functools.lru_cache(maxsize=4)
def _load_state_cached(path: str, mtime_ns: int, size: int) -> dict[str, str]:
    return load_state(Path(path))


def _state_of(output_dir: Path) -> dict[str, str]:
    """Estado do ``backfill``, relido só quando o arquivo muda."""
    path = Path(output_dir) / "series" / STATE_NAME
    try:
        st = path.stat()
    except OSError:
        return {}
    return _load_state_cached(str(path), st.st_mtime_ns, st.st_size)


def inativa_ja_baixada(entry: dict[str, Any], output_dir: Path) -> bool:
    """Série inativa (``SERSTATUS != A``) que já foi baixada alguma vez.

    Série inativa não muda mais: baixa-se uma vez e o ``sync``/``check`` não a
    rebaixam, mesmo que a ``SERATUALIZACAO`` do catálogo mude. "Já baixada" é
    qualquer versão local (``<grupo>/<SERCODIGO>@*.json`` ou o sidecar
    ``.manifest.json`` dela) ou a presença no estado do ``backfill``
    (``series/_seratualizacao.json``). Série ativa e entrada sem ``ativa``
    (dimensões) nunca entram aqui.
    """
    if entry.get("ativa", True):
        return False
    code = str(entry.get("id", ""))
    if not code:
        return False
    group_dir = Path(output_dir) / str(entry.get("group", "default"))
    pattern = glob.escape(code) + "@*"
    if any(group_dir.glob(pattern)):
        return True
    return code in _state_of(output_dir)


RAZAO_REGERADO = "regerado-sem-mudanca"
"""Motivo, no resumo do ``sync``, de uma série que chegou com o mesmo dado."""


class IpeadataFetcherApp(FetcherApp):
    """``FetcherApp`` do Ipeadata.

    O que muda em relação ao SDK: o OData devolve as observações de uma série sem
    ordem estável, então a mesma série baixada duas vezes chega com as linhas em
    outra ordem e outro sha256, sem dado novo. ``download_entry`` baixa a série
    numa pasta de trabalho, compara o conteúdo canônico
    (:mod:`ipeadata_fetcher.regeneracao`) com o da versão guardada e só a coloca na
    pasta de dados se o dado mudou; senão a cópia nova é descartada e a versão
    guardada, que não é tocada, registra a conferência (``verified_at``).
    """

    # O OData não manda ``Last-Modified`` nem ``ETag``. As séries levam a data do
    # catálogo (``source_modified``, procedência "catalogo"); o que não tem
    # data (dimensões, série sem ``SERATUALIZACAO``) registra "coleta".
    default_modified_source = "coleta"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._reconciliacoes: dict[str, Reconciliacao] = {}
        self._conflitos: dict[str, str] = {}
        self._lock = threading.Lock()

    def conflitos(self) -> dict[str, str]:
        """As séries que falharam por conflito de versão desde o último ``limpar``."""
        with self._lock:
            return dict(self._conflitos)

    def limpar_conflitos(self) -> None:
        with self._lock:
            self._conflitos.clear()

    def download_entry(
        self,
        entry: dict[str, Any],
        output_dir: Path,
        *,
        dry_run: bool = False,
        progress: Any = None,
        force: bool = False,
    ) -> Path:
        """Baixa a série e descarta a cópia que só reordenou as observações."""
        if dry_run:
            return super().download_entry(
                entry, output_dir, dry_run=True, progress=progress, force=force
            )
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        # O download devolve o caminho já resolvido; a pasta de trabalho tem de estar
        # na mesma forma para o caminho relativo dentro dela valer no destino.
        output_dir = output_dir.resolve()
        rascunho = Path(tempfile.mkdtemp(prefix=RASCUNHO_PREFIXO, dir=output_dir))
        try:
            kwargs: dict[str, Any] = {"dry_run": False, "progress": progress}
            if force:
                kwargs["force"] = True
            baixado = super().download_entry(entry, rascunho, **kwargs)
            destino = output_dir / baixado.relative_to(rascunho)
            feito = reconciliar(baixado, destino)
        except ConflitoDeVersaoError as exc:
            with self._lock:
                self._conflitos[str(entry.get("id", "?"))] = str(exc)
            raise
        finally:
            shutil.rmtree(rascunho, ignore_errors=True)
        with self._lock:
            self._reconciliacoes[str(feito.mantido)] = feito
        return feito.mantido

    def download_skip_reason(self, entry: dict[str, Any], path: Path) -> str | None:
        """Série que só chegou em outra ordem não conta como baixada."""
        with self._lock:
            feito = self._reconciliacoes.pop(str(path), None)
        if feito is not None and feito.skipped:
            return RAZAO_REGERADO
        return None


fetcher = IpeadataFetcherApp(
    name="ipeadata",
    help="Séries econômicas, sociais e regionais do Ipeadata",
    info=FetcherInfo(
        id="ipeadata",
        nome="Ipeadata",
        orgao="Instituto de Pesquisa Econômica Aplicada (Ipea)",
        licenca=(
            "Sem licença declarada; dados públicos pela Lei 12.527/2011 (LAI) "
            "e Decreto 8.777/2016"
        ),
        homepage="http://www.ipeadata.gov.br",
        cadencia="daily",
        dominio="macroeconomia",
    ),
    groups_dict=GROUPS,
    aliases_dict=ALIASES,
    list_datasets=list_datasets,
    path_builder=path_builder,
    default_output=Path("/data/ipeadata"),
    freshness_policy=FreshnessPolicy.REMOTE_ONLY,
    client=HttpClient(
        timeout=420.0,
        attempts=4,
        retry_base_delay=2.0,
        emulate_browser=True,
        host_policies={
            ODATA_HOST: HostPolicy(
                min_interval=0.25,
                max_concurrency=2,
                backoff_base=2.0,
            )
        },
    ),
)


def _ipeadata_check_entry(entry: dict[str, Any], output_dir: Path) -> CheckPlanItem:
    """Veredito de frescor sem rede (o plano Postgres decide o skip).

    O OData do Ipeadata não responde ``HEAD`` (404) e tem ~4 mil séries: sondar
    cada uma no ``check`` levava mais de 20 min. O veredito local (arquivo ou
    sidecar presente) mantém o ``check`` barato; com ``CRON_PLAN_MODE=postgres``
    o plano em ``ingest.file_version`` reclassifica cada item para ``skip``.
    """
    dataset = str(entry.get("group") or "series")
    eid = str(entry.get("id", "unknown"))
    local = path_builder(output_dir, entry, None)
    sidecar = local.with_name(local.name + ".manifest.json")
    exists = local.exists() or sidecar.exists()
    inativa = not exists and inativa_ja_baixada(entry, output_dir)
    exists = exists or inativa
    return CheckPlanItem(
        dataset=dataset,
        id=eid,
        url=str(entry.get("url", "")),
        partition=str(entry.get("tema")) if entry.get("tema") is not None else None,
        local_path=str(local),
        remote_etag=None,
        remote_last_modified=None,
        remote_size=None,
        local_exists=exists,
        action="skip-up-to-date" if exists else "download",
        reason=(
            "inativa-baixada" if inativa else "local-exists" if exists else "not-probed"
        ),
        entry=dict(entry),
    )


fetcher.check_entry = _ipeadata_check_entry  # type: ignore[method-assign]

_sdk_download_datasets = fetcher.download_datasets


def _download_datasets(
    entries: list[dict[str, Any]],
    output_dir: Path,
    workers: int = 4,
    *,
    force: bool = False,
) -> tuple[int, int, list[tuple[str, str]]]:
    """``sync``: séries inativas já baixadas ficam de fora (``--force`` rebaixa).

    Antes de começar, apaga as pastas de trabalho que uma execução morta deixou.
    """
    limpar_rascunhos(Path(output_dir))
    fetcher.limpar_conflitos()
    if not force:
        pendentes = [e for e in entries if not inativa_ja_baixada(e, output_dir)]
        puladas = len(entries) - len(pendentes)
        if puladas:
            get_console().print(
                f"[dim]{puladas} série(s) inativa(s) já baixada(s): puladas "
                "(--force rebaixa).[/dim]"
            )
        entries = pendentes
    resultado = _sdk_download_datasets(entries, output_dir, workers, force=force)
    _relatar_conflitos(fetcher.conflitos())
    return resultado


def _relatar_conflitos(conflitos: dict[str, str]) -> None:
    """Uma linha própria no resumo, e as séries no log, para os conflitos de versão."""
    if not conflitos:
        return
    lista = ", ".join(sorted(conflitos))
    get_console().print(
        f"{len(conflitos)} série(s) com conflito de versão (arquivo local protegido, "
        f"nada sobrescrito): {lista}",
        markup=False,
        highlight=False,
        soft_wrap=True,
    )
    logger.warning(
        "conflito de versão em %d série(s), nada foi sobrescrito: %s",
        len(conflitos),
        lista,
    )


fetcher.download_datasets = _download_datasets  # type: ignore[method-assign]


def convert(
    input_dir: Path,
    lake_dir: Path,
    *,
    dataset: list[str] | None = None,
    force: bool = False,
) -> Any:
    """Converte arquivos brutos de ipeadata para o lake Hive (Parquet)."""
    try:
        from ipeadata_fetcher import lake
    except ImportError as exc:
        raise ImportError(
            "Conversão para o lake requer o extra 'analysis'. "
            "Instale com: quantilica install ipeadata --extra analysis"
        ) from exc
    return lake.converter.convert(input_dir, lake_dir, datasets=dataset, force=force)


def _add_somente_ativas(command_name: str) -> None:
    """Acrescenta ``--somente-ativas`` ao comando ``command_name`` do SDK."""
    info = next(
        c
        for c in fetcher.app.registered_commands
        if c.callback is not None and c.callback.__name__ == command_name
    )
    original = info.callback
    if original is None:  # inalcançável: o filtro acima só aceita comando com callback
        raise RuntimeError(f"comando {command_name!r} sem callback")
    # As anotações do SDK são strings (``from __future__ import annotations``) e
    # só resolvem nos globais dele: resolve-as aqui para o Typer não as perder.
    hints = typing.get_type_hints(original, include_extras=True)
    sig = inspect.signature(original)
    sig = sig.replace(
        parameters=[
            p.replace(annotation=hints.get(p.name, p.annotation))
            for p in sig.parameters.values()
        ],
        return_annotation=inspect.Signature.empty,
    )
    option = inspect.Parameter(
        "somente_ativas",
        inspect.Parameter.KEYWORD_ONLY,
        default=typer.Option(
            False,
            "--somente-ativas",
            help="Ignora as séries inativas (SERSTATUS diferente de A); "
            "padrão: baixa todas",
        ),
        annotation=bool,
    )

    @functools.wraps(original)
    def wrapper(*args: Any, somente_ativas: bool = False, **kwargs: Any) -> Any:
        token = _SOMENTE_ATIVAS.set(somente_ativas)
        try:
            return original(*args, **kwargs)
        finally:
            _SOMENTE_ATIVAS.reset(token)

    del wrapper.__wrapped__  # o Typer deve ver a assinatura nova, não a original
    wrapper.__signature__ = sig.replace(  # type: ignore[attr-defined]
        parameters=[*sig.parameters.values(), option]
    )
    wrapper.__annotations__ = {
        **{k: v for k, v in hints.items() if k != "return"},
        "somente_ativas": bool,
    }
    info.callback = wrapper


_add_somente_ativas("sync")
_add_somente_ativas("check")

fetcher.command_convert(convert)
fetcher.command_pipeline(convert)


# Backfill command with filtering options
_backfill_options = {
    "regional": typer.Option(False, "--regional", help="Apenas séries regionais"),
    "base": typer.Option(None, "--base", help="Filtrar por base"),
    "theme": typer.Option(None, "--theme", help="Filtrar por tema (TEMCODIGO)"),
    "source": typer.Option(None, "--source", help="Filtrar por fonte"),
    "all_bases": typer.Option(False, "--all", help="Todas as bases"),
    "somente_ativas": typer.Option(
        False,
        "--somente-ativas",
        help="Ignora as séries inativas (SERSTATUS diferente de A)",
    ),
}


def _default_data_dir() -> Path:
    """Padrão XDG quando ``DATA_DIR`` não está definido."""
    xdg = os.environ.get("XDG_DATA_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".local" / "share"
    return base / "quantilica"


@fetcher.app.command(
    name="backfill",
    help="Carga histórica exaustiva de séries do Ipeadata (JSON). Diferente do "
    "sync, trata as séries inativas como as demais (use --somente-ativas para "
    "excluí-las); o sync só baixa uma inativa na primeira vez",
)
def _backfill_command(
    regional: bool = _backfill_options["regional"],
    base: str | None = _backfill_options["base"],
    theme: int | None = _backfill_options["theme"],
    source: str | None = _backfill_options["source"],
    all_bases: bool = _backfill_options["all_bases"],
    somente_ativas: bool = _backfill_options["somente_ativas"],
    output: Path | None = typer.Option(None, "--output", "-o"),  # noqa: B008
    resume: bool = typer.Option(  # noqa: B008
        True,
        "--resume/--restart",
        help="--resume rebaixa só séries cuja SERATUALIZACAO mudou; "
        "--restart rebaixa tudo",
    ),
    workers: int = typer.Option(  # noqa: B008
        3, "--workers", min=1, help="Downloads simultâneos (limite por host)"
    ),
    verbose: bool = typer.Option(False, "--verbose"),  # noqa: B008
    rebuild: bool = typer.Option(  # noqa: B008
        False,
        "--rebuild-state",
        help="Reconstrói o _seratualizacao.json a partir dos arquivos e sidecars "
        "já baixados (caminho canônico por SERATUALIZACAO), sem baixar nada",
    ),
) -> None:
    """Carga histórica exaustiva de séries do Ipeadata (JSON)."""
    from ipeadata_fetcher.catalog import _fetch_all_series

    console = get_console()

    def say(message: str) -> None:
        # Texto dinâmico (códigos, mensagens de erro): sem interpretar markup.
        console.print(message, markup=False, highlight=False, soft_wrap=True)

    all_series = _fetch_all_series()

    # Mapping from user-friendly base names to BASNOME values
    BASE_MAP = {
        "macro": "Macroeconômico",
        "social": "Social",
        "regional": "Regional",
    }

    if regional:
        all_series = [
            s for s in all_series if (s.get("BASNOME") or "").lower() == "regional"
        ]
    elif base:
        target_base = BASE_MAP.get(base.lower(), base)
        all_series = [
            s
            for s in all_series
            if (s.get("BASNOME") or "").lower() == target_base.lower()
        ]

    # Filter by theme and source (explicit filters)
    if theme is not None:
        all_series = [s for s in all_series if s.get("TEMCODIGO") == theme]
    if source:
        all_series = [
            s for s in all_series if (s.get("FNTSIGLA") or s.get("FONTE")) == source
        ]

    # Sem filtros explícitos: todas as séries (exaustivo). `--all` fica
    # redundante e é mantido só por compatibilidade.
    all_series = [s for s in all_series if "SERCODIGO" in s]
    if somente_ativas:
        all_series = [s for s in all_series if is_ativa(s.get("SERSTATUS"))]
    if not all_series:
        say("Nenhuma série corresponde aos filtros.")
        raise typer.Exit(0)

    raiz = Path(os.environ.get("DATA_DIR") or _default_data_dir()).expanduser()
    base_dir = output or (raiz / "ipeadata")
    out_dir = base_dir / "series"
    today = dt.date.today().strftime("%Y%m%d")

    # Mesmo layout do `sync`: <grupo>/<SERCODIGO>@<SERATUALIZACAO>.json
    from ipeadata_fetcher.catalog import _series_to_entries

    entries_by_code = {e["id"]: e for e in _series_to_entries(all_series)}

    def _path_for(code: str) -> Path:
        return path_builder(base_dir, entries_by_code[code], None)

    if rebuild:
        try:
            rebuilt = rebuild_state(all_series, out_dir, _path_for)
        except StateLockedError as exc:
            say(f"ERRO: {exc}")
            raise typer.Exit(2) from None
        say(
            f"Estado reconstruído: {len(rebuilt.found)} série(s) com arquivo ou "
            f"sidecar na versão atual, {len(rebuilt.missing)} sem (serão "
            f"baixadas), {len(rebuilt.undated)} sem SERATUALIZACAO; "
            f"{rebuilt.state_size} série(s) no estado."
        )
        return

    say(f"Verificando {len(all_series)} séries ({workers} workers)...")
    client = IpeadataClient(workers=workers)
    try:
        report = run_backfill(
            all_series,
            client,
            out_dir,
            today=today,
            workers=workers,
            resume=resume,
            progress=say if verbose else None,
            path_for=_path_for,
        )
    except StateLockedError as exc:
        say(f"ERRO: {exc}")
        raise typer.Exit(2) from None
    say(
        f"Concluído: {len(report.downloaded)} baixada(s), "
        f"{len(report.unchanged)} sem mudança (SERATUALIZACAO), "
        f"{len(report.empty)} vazia(s), {len(report.failed)} falha(s)."
    )
    for code in report.empty:
        say(f"ERRO série vazia: {code}")
    for code, msg in report.failed.items():
        say(f"ERRO {code}: {msg}")
    for msg in report.state_save_errors:
        say(f"AVISO checkpoint do estado falhou: {msg}")
    if report.errors:
        raise typer.Exit(1)


app = fetcher.app
