from __future__ import annotations

from collections.abc import Iterable

import sqlalchemy as sa
from sqlalchemy.sql.selectable import SelectBase


def select_all_columns(
    selectable: sa.FromClause | SelectBase,
) -> sa.Select:
    """
    Build ``SELECT *`` from a selectable while making any subquery boundary
    explicit for SQLAlchemy 2.x.
    """
    if isinstance(selectable, SelectBase):
        selectable = selectable.subquery()
    return sa.select(*selectable.c)


def sorted_ids(ids: Iterable[int]) -> list[int]:
    """
    Return concept IDs as a sorted, de-duplicated list for ``.in_()``.

    Resolver and value-set IDs arrive as sets whose iteration order depends
    on database row order, so the compiled ``IN (...)`` list would otherwise
    change between processes. Sorting keeps materialized-view SQL
    byte-identical across runs.
    """
    return sorted(set(ids))
