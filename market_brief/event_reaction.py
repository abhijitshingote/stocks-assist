"""Price reaction for narratives events, from OHLC.

The brief-quoted move in ``moves`` is a headline number (often pre-market, sometimes from
the prior session) and says nothing about what happened next. For each ticker an event
names we record the close-to-close % change on the session the news repriced it (day 0)
and over the following ``SESSIONS_FWD`` sessions, plus ``BENCHMARK`` over the same two
windows for context. Events that name no ticker (CPI, Fed) carry only the benchmark.
"""

from __future__ import annotations

import logging
import re
from typing import Any

from sqlalchemy import text

from daily_screener.utils.db import get_session

logger = logging.getLogger(__name__)

BENCHMARK = "SPY"
SESSIONS_FWD = 3
MAX_LEGS = 4
# How far from the stated date to look for the repricing session (brief dates lag or lead
# the tape: a pre-market brief quotes a move that prints that session, or the day before).
ANCHOR_SEARCH = 1

SYM_RE = re.compile(r"^([A-Z][A-Z.\-]{0,6})\b")
PCT_RE = re.compile(r"([+\-−]?\d+(?:\.\d+)?)%")

Series = tuple[list[str], list[float]]


def _series(session, symbols: list[str]) -> dict[str, Series]:
    """Daily closes per symbol, oldest first. Stocks from ``ohlc``, ETFs from ``index_prices``."""
    out: dict[str, Series] = {}
    if not symbols:
        return out
    rows = session.execute(
        text("SELECT ticker, date::text, close FROM ohlc WHERE ticker = ANY(:syms) ORDER BY ticker, date"),
        {"syms": symbols},
    ).fetchall()
    missing = set(symbols) - {r[0] for r in rows}
    if missing:
        rows += session.execute(
            text(
                "SELECT symbol, date::text, close_price FROM index_prices "
                "WHERE symbol = ANY(:syms) AND close_price IS NOT NULL ORDER BY symbol, date"
            ),
            {"syms": sorted(missing)},
        ).fetchall()
    for sym, d, c in rows:
        dates, closes = out.setdefault(sym, ([], []))
        dates.append(d)
        closes.append(float(c))
    return out


def _index_on_or_after(dates: list[str], d: str) -> int | None:
    return next((i for i, x in enumerate(dates) if x >= d), None)


def _changes(series: Series, session: str) -> dict[str, float] | None:
    """``day0_pct`` (prior close → session close) and ``fwd_pct`` (session close → +N closes)."""
    dates, closes = series
    i = _index_on_or_after(dates, session)
    if i is None or i == 0 or dates[i] != session or not closes[i - 1]:
        return None
    out = {"day0_pct": round(100 * (closes[i] / closes[i - 1] - 1), 2)}
    j = i + SESSIONS_FWD
    if j < len(closes) and closes[i]:
        out["fwd_pct"] = round(100 * (closes[j] / closes[i] - 1), 2)
    return out


def _quoted_moves(event: dict[str, Any]) -> dict[str, float | None]:
    """``{"RXO": 23.4, "CHRW": -14.0}`` from the brief-quoted move strings, order preserved."""
    out: dict[str, float | None] = {}
    for m in event.get("moves") or []:
        sym = SYM_RE.match(m.strip())
        if not sym or sym.group(1) in out:
            continue
        pct = PCT_RE.search(m)
        out[sym.group(1)] = float(pct.group(1).replace("−", "-")) if pct else None
    return out


class _Measurer:
    def __init__(self, session) -> None:
        self.bench = _series(session, [BENCHMARK]).get(BENCHMARK)
        if self.bench is None:
            logger.warning("No %s prices; reactions will be unmeasured", BENCHMARK)

    def candidates(self, stated: str) -> list[str]:
        """Sessions within ``ANCHOR_SEARCH`` of the stated date, nearest first."""
        sess = self.bench[0] if self.bench else []
        i = _index_on_or_after(sess, stated)
        if i is None:
            return []
        order = [i] + [i + o for d in range(1, ANCHOR_SEARCH + 1) for o in (-d, d)]
        return [sess[j] for j in order if 0 <= j < len(sess)]

    def pick_session(self, stated: str, series: Series, quoted: float | None) -> str:
        """The session the news repriced: the nearby one whose actual move matches the
        brief-quoted number. Without a usable match keep the stated date rather than
        chase an unrelated move."""
        cands = self.candidates(stated)
        if quoted is None:
            return cands[0]
        tolerance = max(3.0, abs(quoted) * 0.5)
        best: tuple[float, str] | None = None
        for c in cands:
            ch = _changes(series, c)
            if ch is None:
                continue
            gap = abs(ch["day0_pct"] - quoted)
            if gap <= tolerance and (best is None or gap < best[0]):
                best = (gap, c)
        return best[1] if best else cands[0]

    def measure(self, event: dict[str, Any], prices: dict[str, Series]) -> dict[str, Any] | None:
        if self.bench is None or not event.get("date") or not self.candidates(event["date"]):
            return None
        quoted = _quoted_moves(event)
        syms = [s for s in quoted if s in prices and s != BENCHMARK][:MAX_LEGS]
        lead = prices[syms[0]] if syms else self.bench
        session = self.pick_session(event["date"], lead, quoted.get(syms[0]) if syms else None)
        legs = [{"sym": s, **ch} for s in syms if (ch := _changes(prices[s], session))]
        bench = _changes(self.bench, session)
        return {"session": session, "legs": legs, "benchmark": {"sym": BENCHMARK, **bench} if bench else None}


def measure_events(events: list[dict[str, Any]]) -> None:
    """Attach ``reaction`` (session, per-ticker legs, benchmark) to each event, in place."""
    session = get_session()
    try:
        m = _Measurer(session)
        prices = _series(session, sorted({s for e in events for s in _quoted_moves(e)}))
        for e in events:
            e["reaction"] = m.measure(e, prices)
    finally:
        session.close()
