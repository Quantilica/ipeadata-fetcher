"""HTTP client for Ipeadata OData v4 API."""

from __future__ import annotations

import dataclasses
import datetime as dt
import logging
from pathlib import Path
from typing import Any

from quantilica.core.dates import isoformat_utc
from quantilica.core.exceptions import CorruptPayloadError
from quantilica.core.http import HostPolicy, HttpClient
from quantilica.core.logging import get_logger
from quantilica.core.manifests import (
    DownloadManifest,
    SourceMetadata,
    parse_remote_datetime,
)

from .constants import (
    METADADOS_URL,
    ODATA_BASE_URL,
    ODATA_HOST,
    PAISES_URL,
    TEMAS_URL,
    TERRITORIOS_URL,
    valores_serie_url,
)

logger = get_logger(__name__)


class IpeadataClient:
    """Client for querying Ipeadata OData v4 API."""

    def __init__(
        self,
        *,
        base_url: str = ODATA_BASE_URL,
        client: HttpClient | None = None,
        logger: logging.Logger | None = None,
        workers: int | None = None,
        min_interval: float = 0.25,
        deadline: float | None = 1200.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        # Otimização: desabilita HEAD (endpoint OData não suporta → 404)
        # Aumenta attempts/timeout para GETs lentos do OData
        policies = (
            {
                ODATA_HOST: HostPolicy(
                    min_interval=min_interval,
                    max_concurrency=max(1, workers),
                    deadline=deadline,
                )
            }
            if workers is not None
            else None
        )
        self.client = client or HttpClient(
            follow_redirects=False,
            http2=False,
            emulate_browser=True,
            host_policies=policies,
            attempts=4,
            timeout=300.0,
            retry_base_delay=2.0,
        )
        self.logger = logger or get_logger(__name__)

    def _get_odata_values(self, url: str) -> list[dict[str, Any]]:
        """Fetch OData endpoint and unwrap 'value' array.

        ``{"value": []}`` é resposta válida (lista vazia). Qualquer outra forma (JSON
        que não é objeto, ``value`` ausente ou que não é lista) é formato inesperado
        e levanta ``CorruptPayloadError``: nunca vira lista vazia, para o catálogo
        não zerar em silêncio.
        """
        data = self.client.get_json(url)
        if not isinstance(data, dict):
            raise CorruptPayloadError(
                f"Resposta OData inesperada em {url}: esperado objeto JSON, "
                f"veio {type(data).__name__}"
            )
        items = data.get("value")
        if not isinstance(items, list):
            raise CorruptPayloadError(
                f"Resposta OData inesperada em {url}: campo 'value' "
                f"{'ausente' if items is None else 'não é lista'} "
                f"(chaves: {sorted(data)[:10]})"
            )
        return items

    def get_metadados(self) -> list[dict[str, Any]]:
        """Fetch all series metadata."""
        return self._get_odata_values(METADADOS_URL)

    def get_temas(self) -> list[dict[str, Any]]:
        """Fetch themes dimension."""
        return self._get_odata_values(TEMAS_URL)

    def get_territorios(self) -> list[dict[str, Any]]:
        """Fetch territories dimension."""
        return self._get_odata_values(TERRITORIOS_URL)

    def get_paises(self) -> list[dict[str, Any]]:
        """Fetch countries dimension."""
        return self._get_odata_values(PAISES_URL)

    def get_valores_serie(self, sercodigo: str) -> list[dict[str, Any]]:
        """Fetch values for a single series by code."""
        url = valores_serie_url(sercodigo)
        return self._get_odata_values(url)

    def download_resource(
        self,
        url: str,
        dest: Path,
        *,
        manifest_path: Path | None = None,
        force: bool = False,
        source_modified: dt.datetime | None = None,
        modified_source: str | None = None,
    ) -> Path:
        """Download raw JSON endpoint with SHA-256 manifest; returns the file path.

        Bypasses HEAD freshness check (Ipeadata OData returns 404 on HEAD).
        Uses GET streaming to capture headers for manifest.

        The sidecar's ``source_meta`` records what the server sent (``ETag``,
        ``Last-Modified``, ``Content-Type``, ``Content-Length``, ``Date``) and
        the URL asked for. ``source_modified`` is the date the catalogue gives
        for the series (``SERATUALIZACAO``), with ``modified_source``
        (``"catalogo"``); it is used only when the server sends no
        ``Last-Modified``, which the OData endpoint does not. With no date at
        all the provenance is ``"coleta"``.
        """
        import hashlib

        from quantilica.core.files import ensure_parent, write_stream_atomic
        from quantilica.core.manifests import write_manifest_sidecar

        target = Path(dest)
        ensure_parent(target)

        # Direct GET streaming - bypass HEAD freshness check entirely
        # Ipeadata OData returns 404 on HEAD, but GET works
        sha256 = hashlib.sha256()
        size_bytes = 0
        response_headers: dict[str, str | None] = {}
        final_url = url

        def _stream(cb):
            nonlocal size_bytes, final_url
            with self.client.stream("GET", url) as response:
                response.raise_for_status()
                # Capture headers from the streaming GET response
                for name in (
                    "Last-Modified",
                    "ETag",
                    "Content-Length",
                    "Content-Type",
                    "Date",
                ):
                    response_headers[name] = response.headers.get(name)
                final_url = str(getattr(response, "url", None) or url)
                for chunk in response.iter_bytes():
                    sha256.update(chunk)
                    size_bytes += len(chunk)
                    cb(chunk)

        write_stream_atomic(
            dest,
            lambda w: _stream(w),
            validate=lambda p: None,  # JSON payload validation happens in backfill
        )

        manifest = DownloadManifest.from_digest(
            source_id="ipeadata",
            dataset_id="series",
            url=final_url,
            sha256=sha256.hexdigest(),
            size_bytes=size_bytes,
            path=str(target.absolute()),
            producer="ipeadata-fetcher",
        )
        manifest = dataclasses.replace(
            manifest,
            source_meta=_source_meta(
                response_headers,
                requested_url=url,
                source_modified=source_modified,
                modified_source=modified_source,
            ),
        )
        write_manifest_sidecar(target, manifest)
        return target


def _iso(value: str | None) -> str | None:
    """HTTP-date or ISO text as ISO 8601 UTC, or ``None`` if unparseable."""
    parsed = parse_remote_datetime(value)
    return isoformat_utc(parsed) if parsed is not None else None


def _source_meta(
    headers: dict[str, str | None],
    *,
    requested_url: str,
    source_modified: dt.datetime | None,
    modified_source: str | None,
) -> SourceMetadata:
    """``SourceMetadata`` of a GET: the server's date wins over the caller's."""
    last_modified = _iso(headers.get("Last-Modified"))
    origin: str | None
    if last_modified is not None:
        origin = "header"
    elif source_modified is not None:
        if source_modified.tzinfo is None:
            source_modified = source_modified.replace(tzinfo=dt.UTC)
        last_modified, origin = isoformat_utc(source_modified), modified_source
    else:
        origin = modified_source or "coleta"
    length: int | None = None
    try:
        length = int(headers.get("Content-Length") or 0) or None
    except ValueError:
        length = None
    return SourceMetadata(
        etag=(headers.get("ETag") or "").strip() or None,
        last_modified=last_modified,
        content_type=(headers.get("Content-Type") or "").strip() or None,
        content_length=length,
        requested_url=requested_url,
        server_date=_iso(headers.get("Date")),
        modified_source=origin,
    )
