"""Shared types and helper constructors for ipeadata-fetcher catalogs."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class DatasetEntry:
    """Represents a single dataset entry to be downloaded."""

    id: str
    base_id: str
    name: str
    url: str
    ext: str
    group: str
    source: str = "ipeadata"
    year: int | None = None
    quarter: int | None = None
    month: int | None = None
    slug: str | None = None
    # Carimbo ``AAAAMMDD`` fixo no nome do arquivo. Para recursos sem data de
    # versão na fonte (sem ``Last-Modified``, ``HEAD`` 404): sem ele o caminho
    # cairia na data de hoje e o recurso seria rebaixado todo dia. O arquivo é
    # substituído no mesmo caminho quando muda (o ingest versiona por sha256).
    fixed_stamp: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert entry to dict."""
        return asdict(self)


@dataclass(frozen=True)
class GroupInfo:
    """Represents a logical group of dataset entries."""

    name: str
    entries: list[DatasetEntry]

    def to_dict(self) -> dict[str, Any]:
        """Convert group to dict."""
        return {
            "name": self.name,
            "entries": [e.to_dict() for e in self.entries],
        }


def static_dataset(
    group: str,
    *,
    id: str,
    name: str,
    url: str,
    ext: str = "csv",
    fixed_stamp: str | None = None,
) -> DatasetEntry:
    """Construct a static (single-file) dataset entry."""
    return DatasetEntry(
        id=id,
        base_id=id,
        name=name,
        url=url,
        ext=ext,
        group=group,
        fixed_stamp=fixed_stamp,
    )
