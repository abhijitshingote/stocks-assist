"""Measured market reaction for narratives events.

The brief-quoted move in ``moves`` is a headline number (often pre-market, sometimes
from the prior session); it says nothing about whether the move stuck. For each event we
measure the stocks the event actually names, in a window anchored at the event itself:

* day 0 — the session the news repriced, excess over ``BENCHMARK``
* forward — the next ``SESSIONS_FWD`` sessions from that close, excess over ``BENCHMARK``

Both are also expressed in sigma (the name's own prior-``VOL_LOOKBACK`` daily vol), so 2%
in a utility and 2% in a recent IPO aren't read the same way. A verdict then says whether
the initial repricing held, extended, faded or reversed.

Scope comes from the tickers already quoted in ``moves``; events that name none (macro:
CPI, Fed) are measured on the benchmark itself.
"""

from __future__ import annotations

import logging
import math
import re
import statistics
from typing import Any

from sqlalchemy import text

from daily_screener.utils.db import get_session

logger = logging.getLogger(__name__)

BENCHMARK = "SPY"
SESSIONS_FWD = 3
VOL_LOOKBACK = 20
# Below this many sigma a move is tape noise, not a reaction.
SIGMA_NOISE = 1.0
MAX_LEGS = 4
# How far from the stated date to look for the repricing session (brief dates lag or lead
# the tape: a pre-market brief quotes a move that prints that session, or the day before).
ANCHOR_SEARCH = 1


def _series(session, symbols: list[str]) -> dict[str, tuple[list[str], list[float]]]:
    """Daily closes per symbol, oldest first. Stocks from ``ohlc``, ETFs from ``index_prices``."""
    out: dict[str, tuple[list[str], list[float]]] = {}
    if not symbols:
        return out
    rows = session.execute(
        text("SELECT ticker, date::text, close FROM ohlc WHERE ticker = ANY(:syms) ORDER BY ticker, date"),
        {"syms": symbols},
    ).fetchall()
    for sym, d, c in rows:
        dates, closes = out.setdefault(sym, ([], []))
        dates.append(d)
        closes.append(float(c))
    missing = [s for s in symbols if s not in out]
    if missing:
        rows = session.execute(
            text(
                "SELECT symbol, date::text, close_price FROM index_prices "
                "WHERE symbol = ANY(:syms) AND close_price IS NOT NULL ORDER BY symbol, date"
            ),
            {"syms": missing},
        ).fetchall()
        for sym, d, c in rows:
            dates, closes = out.setdefault(sym, ([], []))
            dates.append(d)
            closes.append(float(c))
    return out


def _index_on_or_after(dates: list[str], d: str) -> int | None:
    for i, x in enumerate(dates):
        if x >= d:
            return i
    return None


def _ret(closes: list[float], i: int, k: int) -> float | None:
    """Return over ``k`` sessions ending at ``i`` (k<0 looks back, k>0 forward from i)."""
    j = i + k
    if j < 0 or j >= len(closes) or closes[i] == 0:
        return None
    return closes[j] / closes[i] - 1 if k > 0 else closes[i] / closes[j] - 1


def _sigma(closes: list[float], i: int) -> float | None:
    """Stdev of daily returns over the ``VOL_LOOKBACK`` sessions before ``i``."""
    lo = max(1, i - VOL_LOOKBACK)
    rets = [closes[n] / closes[n - 1] - 1 for n in range(lo, i) if closes[n - 1]]
    if len(rets) < 5:
        return None
    return statistics.pstdev(rets) or None


def _verdict(d0_sig: float, fwd_sig: float, d0: float, fwd: float) -> str:
    """How the repricing behaved over the forward window, in the name's own vol units."""
    if abs(d0_sig) < SIGMA_NOISE:
        return "delayed" if abs(fwd_sig) >= SIGMA_NOISE else "muted"
    if abs(fwd_sig) < SIGMA_NOISE:
        return "held"
    if (fwd > 0) == (d0 > 0):
        return "extended"
    return "reversed" if abs(fwd) >= abs(d0) else "faded"


class _Measurer:
    def __init__(self, session) -> None:
        self.session = session
        series = _series(session, [BENCHMARK])
        self.bench = series.get(BENCHMARK)
        if self.bench is None:
            logger.warning("No %s prices; reactions will be unmeasured", BENCHMARK)

    def leg(
        self, sym: str, closes: list[float], dates: list[str], anchor: str, *, excess: bool = True
    ) -> dict[str, Any] | None:
        """Day-0 and forward return for one name. ``excess`` strips the benchmark's own move."""
        i = _index_on_or_after(dates, anchor)
        if i is None or i == 0 or dates[i] != anchor:
            return None
        sd = _sigma(closes, i)
        r0, fwd = _ret(closes, i, -1), _ret(closes, i, SESSIONS_FWD)
        if sd is None or r0 is None:
            return None
        b0, bfwd = self.bench_returns(anchor) if excess else (0.0, 0.0)
        d0 = r0 - (b0 or 0.0)
        leg = {"sym": sym, "day0_pct": round(100 * d0, 2), "day0_sigma": round(d0 / sd, 1)}
        if fwd is not None:
            f = fwd - (bfwd or 0.0)
            leg["fwd_pct"] = round(100 * f, 2)
            leg["fwd_sigma"] = round(f / (sd * math.sqrt(SESSIONS_FWD)), 1)
        return leg

    def bench_returns(self, anchor: str) -> tuple[float | None, float | None]:
        if self.bench is None:
            return None, None
        dates, closes = self.bench
        i = _index_on_or_after(dates, anchor)
        if i is None or i == 0:
            return None, None
        return _ret(closes, i, -1), _ret(closes, i, SESSIONS_FWD)

    def sessions(self) -> list[str]:
        return self.bench[0] if self.bench else []

    def anchor_candidates(self, stated: str) -> list[str]:
        """Sessions within ``ANCHOR_SEARCH`` of the stated date, nearest first."""
        sess = self.sessions()
        i = _index_on_or_after(sess, stated)
        if i is None:
            return []
        order = [i] + [i + o for d in range(1, ANCHOR_SEARCH + 1) for o in (-d, d)]
        return [sess[j] for j in order if 0 <= j < len(sess)]

    def measure(self, event: dict[str, Any], prices: dict[str, tuple[list[str], list[float]]]) -> dict[str, Any]:
        stated = event["date"]
        quoted = _quoted_moves(event)
        syms = [s for s in quoted if s in prices][:MAX_LEGS]
        # No ticker named (CPI, Fed, geopolitics): the market itself is the subject, measured raw.
        scope = "stock" if syms else "market"
        excess = scope == "stock"
        if not syms:
            if self.bench is None:
                return {"verdict": "unmeasured", "scope": scope}
            syms, prices = [BENCHMARK], {BENCHMARK: self.bench}
        if not stated or not self.anchor_candidates(stated):
            return {"verdict": "unmeasured", "scope": scope, "basket": syms}

        anchor = self.pick_anchor(stated, syms[0], prices[syms[0]], quoted.get(syms[0]), excess=excess)
        legs = [
            leg for s in syms
            if (leg := self.leg(s, prices[s][1], prices[s][0], anchor, excess=excess))
        ]
        if not legs:
            return {"verdict": "unmeasured", "scope": scope, "basket": syms}

        # The subject of the headline carries the verdict; a deal's acquirer or a sector's
        # other side stays visible as its own leg instead of averaging the signal away.
        primary = legs[0]
        sess = self.sessions()
        out = {
            "scope": scope,
            "benchmark": BENCHMARK if excess else None,
            "anchor": anchor,
            "anchor_lag": sess.index(anchor) - sess.index(self.anchor_candidates(stated)[0]),
            "basket": [x["sym"] for x in legs],
            "day0_pct": primary["day0_pct"],
            "day0_sigma": primary["day0_sigma"],
            "split": len({x["day0_pct"] > 0 for x in legs}) > 1,
            "legs": legs,
        }
        if "fwd_pct" not in primary:
            out["verdict"] = "pending"  # forward window hasn't closed yet
            return out
        out["fwd_pct"] = primary["fwd_pct"]
        out["fwd_sigma"] = primary["fwd_sigma"]
        out["verdict"] = _verdict(
            primary["day0_sigma"], primary["fwd_sigma"], primary["day0_pct"], primary["fwd_pct"]
        )
        return out

    def pick_anchor(
        self,
        stated: str,
        sym: str,
        series: tuple[list[str], list[float]],
        quoted: float | None,
        *,
        excess: bool,
    ) -> str:
        """The session the news repriced.

        Brief dates slip by a session (a pre-market brief quotes a move that prints that
        day, or recaps the prior close), so when the brief quotes a number we take the
        nearby session whose actual move matches it. Without a usable match we keep the
        stated date rather than chase an unrelated move.
        """
        candidates = self.anchor_candidates(stated)
        if quoted is None:
            return candidates[0]
        tolerance = max(3.0, abs(quoted) * 0.5)
        best: tuple[float, str] | None = None
        for cand in candidates:
            leg = self.leg(sym, series[1], series[0], cand, excess=excess)
            if leg is None:
                continue
            gap = abs(leg["day0_pct"] - quoted)
            if gap <= tolerance and (best is None or gap < best[0]):
                best = (gap, cand)
        return best[1] if best else candidates[0]


SYM_RE = re.compile(r"^([A-Z][A-Z.\-]{0,6})\b")
PCT_RE = re.compile(r"([+\-−]?\d+(?:\.\d+)?)%")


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


def _event_syms(event: dict[str, Any]) -> list[str]:
    return list(_quoted_moves(event))


def measure_events(events: list[dict[str, Any]]) -> None:
    """Attach a measured ``reaction`` to each event, in place."""
    session = get_session()
    try:
        m = _Measurer(session)
        wanted = sorted({s for e in events for s in _event_syms(e)})
        prices = _series(session, wanted)
        for e in events:
            e["reaction"] = m.measure(e, prices)
    finally:
        session.close()
