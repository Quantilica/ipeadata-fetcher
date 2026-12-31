"""Shared types and helper constructors for ipeadata-fetcher catalogs."""

from __future__ import annotations

from dataclasses import dataclass
from functools import partial

from quantilica.core import catalog
from quantilica.core.catalog import GroupInfo as GroupInfo


@dataclass(frozen=True)
class DatasetEntry(catalog.DatasetEntry):
    """Represents a single dataset entry to be downloaded."""

    source: str = "ipeadata"
    # Carimbo ``AAAAMMDD`` fixo no nome do arquivo. Para recursos sem data de
    # versão na fonte (sem ``Last-Modified``, ``HEAD`` 404): sem ele o caminho
    # cairia na data de hoje e o recurso seria rebaixado todo dia. O arquivo é
    # substituído no mesmo caminho quando muda (o ingest versiona por sha256).
    fixed_stamp: str | None = None


static_dataset = partial(catalog.static_dataset, entry_cls=DatasetEntry)
