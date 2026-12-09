"""Política de frescor declarada e estabilidade do nome da série.

O OData do Ipeadata não responde ``HEAD``: a política é ``REMOTE_ONLY`` e a data de
versão vem da própria série (``SERATUALIZACAO``, no catálogo) ou de um carimbo fixo
das dimensões. Sem esse carimbo, o caminho cairia na data de hoje e o ``sync``
baixaria as ~4 mil séries todo dia. Estes testes (offline) travam a política e o
nome estável.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

from quantilica.core.sync import FreshnessPolicy

from ipeadata_fetcher.plugin import (
    _stamp_from_entry,
    fetcher,
    path_builder,
)

_INSTANT = dt.date(2026, 10, 28)


def _entry(**extra) -> dict:
    entry = {
        "id": "pib",
        "base_id": "pib",
        "group": "macro",
        "ext": "csv",
        "year": None,
    }
    entry.update(extra)
    return entry


def test_freshness_policy_declared() -> None:
    assert fetcher.freshness_policy == FreshnessPolicy.REMOTE_ONLY
    assert fetcher.freshness_policy != FreshnessPolicy.HEAD_OR_MANIFEST


def test_stamp_sai_da_serie_e_ignora_valor_ilegivel() -> None:
    assert _stamp_from_entry(_entry(seratualizacao="2026-10-28T00:00:00")) == _INSTANT
    assert _stamp_from_entry(_entry(seratualizacao="ilegivel")) is None
    assert _stamp_from_entry(_entry()) is None


def test_nome_estavel_com_a_data_da_serie(tmp_path: Path) -> None:
    entry = _entry(seratualizacao="2026-10-28T00:00:00")

    first = path_builder(tmp_path, entry, None)
    second = path_builder(tmp_path, entry, None)

    assert first == second
    assert first.name == "pib@20261028.csv"
    assert first.parent.name == "macro"


def test_carimbo_fixo_das_dimensoes_vence_o_last_modified(tmp_path: Path) -> None:
    entry = _entry(fixed_stamp="20260101")

    path = path_builder(tmp_path, entry, dt.date(2026, 11, 3))

    assert path.name == "pib@20260101.csv"
