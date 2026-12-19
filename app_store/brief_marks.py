"""Highlights the user marks in the market / losers brief viewer (``app.brief_marks``).

``kind = 'note'`` rows are notes from outside sources added on /brief-highlights:
``source = 'external'``, ``section`` = where it came from (name or URL), ``quote`` = ``context`` = text.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import text

from app_store.artifacts import BRIEF_KINDS, BRIEF_SOURCES
from app_store.db import SCHEMA, engine

_COLS = "id, date, kind, source, pos, section, context, quote"


def _row(r: Any) -> dict[str, Any]:
    d = dict(r._mapping)
    d["date"] = d["date"].isoformat()
    return d


def list_marks(date: str | None = None) -> list[dict[str, Any]]:
    """Newest date first; within a date daily, losers, then notes; brief order within each."""
    where = "WHERE date = :date" if date else ""
    sql = f"""
        SELECT {_COLS} FROM {SCHEMA}.brief_marks {where}
        ORDER BY date DESC, CASE kind WHEN 'daily' THEN 0 WHEN 'losers' THEN 1 ELSE 2 END, source, pos, id
    """
    with engine().connect() as conn:
        return [_row(r) for r in conn.execute(text(sql), {"date": date})]


def add_marks(date: str, kind: str, source: str, marks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Insert ``marks`` ([{pos, section, context, quote}]) for one brief (or notes); skip empty quotes."""
    if kind == "note":
        source = "external"
    elif kind not in BRIEF_KINDS or source not in BRIEF_SOURCES:
        raise ValueError(f"bad brief kind/source: {kind}/{source}")
    rows = [
        {
            "date": date, "kind": kind, "source": source,
            "pos": int(m.get("pos") or 0),
            "section": (m.get("section") or "").strip() or None,
            "context": (m.get("context") or "").strip(),
            "quote": (m.get("quote") or "").strip(),
        }
        for m in marks
        if (m.get("quote") or "").strip() and (m.get("context") or "").strip()
    ]
    if not rows:
        return []
    sql = text(f"""
        INSERT INTO {SCHEMA}.brief_marks (date, kind, source, pos, section, context, quote)
        VALUES (:date, :kind, :source, :pos, :section, :context, :quote)
        RETURNING {_COLS}
    """)
    with engine().begin() as conn:
        return [_row(conn.execute(sql, r).one()) for r in rows]


def delete_mark(mark_id: int) -> bool:
    with engine().begin() as conn:
        res = conn.execute(text(f"DELETE FROM {SCHEMA}.brief_marks WHERE id = :id"), {"id": mark_id})
    return res.rowcount > 0
