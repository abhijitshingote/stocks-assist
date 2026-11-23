"""R1D losers universe from DB for ``market_brief.px_losers``: bottom dr_1 by cap bucket, largest
$ market-cap decline, and industry / sector / ETF breadth."""

from __future__ import annotations

import logging
import statistics
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import asc

from daily_screener.utils.db import get_session
from market_brief import config

logger = logging.getLogger(__name__)

_CAP_LABELS = {
    "mega": "Mega cap",
    "large": "Large cap",
    "mid": "Mid cap",
    "small": "Small cap",
    "mid_small": "Mid & small cap",
    "cap_lost": "$ market cap lost",
}


@dataclass
class LosersSlice:
    cap_bucket: str
    label: str
    selection: list[dict[str, Any]] = field(default_factory=list)


def _round(v: Any, places: int = 2) -> float | None:
    if v is None:
        return None
    try:
        return round(float(v), places)
    except (TypeError, ValueError):
        return None


def _fmt_pct(v: float | None, *, bold_threshold: float = 10.0) -> str:
    if v is None:
        return "—"
    text = f"{v:+.1f}%"
    if abs(v) >= bold_threshold:
        return f"**{text}**"
    return text


def _fmt_num(v: float | None, *, bold_threshold: float | None = None) -> str:
    if v is None:
        return "—"
    text = f"{v:.1f}"
    if bold_threshold is not None and v >= bold_threshold:
        return f"**{text}**"
    return text


def _fmt_mcap(v: int | float | None) -> str:
    if v is None:
        return "—"
    v = float(v)
    if v >= 1_000_000_000_000:
        return f"${v / 1_000_000_000_000:.1f}T"
    if v >= 1_000_000_000:
        return f"${v / 1_000_000_000:.1f}B"
    if v >= 1_000_000:
        return f"${v / 1_000_000:.0f}M"
    return f"${v:,.0f}"


def _fmt_price(v: float | None) -> str:
    if v is None:
        return "—"
    return f"${v:,.2f}" if v < 1000 else f"${v:,.0f}"


def _cap_change(market_cap: Any, dr_1: Any) -> float | None:
    """$ change in market cap over the session; ``market_cap`` is post-move."""
    if market_cap is None or dr_1 is None or dr_1 <= -100:
        return None
    return float(market_cap) * float(dr_1) / (100.0 + float(dr_1))


def _fmt_bn(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{'+' if v >= 0 else '−'}${abs(v) / 1e9:,.1f}B"


def _fmt_vol_mult(v: float | None) -> str:
    if v is None:
        return "—"
    text = f"{v:.1f}×"
    if v >= 2.0:
        return f"**{text}**"
    return text


def _selection_row(
    *,
    ticker: str,
    cap_bucket: str,
    rank: int,
    row: Any,
) -> dict[str, Any]:
    return {
        "ticker": ticker,
        "rank": rank,
        "slice_id": "r1d_losers",
        "cap_bucket": cap_bucket,
        "sort_key": "dr_1",
        "sort_value": _round(getattr(row, "dr_1", None)),
        "company_name": getattr(row, "company_name", None),
        "sector": getattr(row, "sector", None),
        "industry": getattr(row, "industry", None),
        "market_cap": getattr(row, "market_cap", None),
        "current_price": _round(getattr(row, "current_price", None)),
        "dr_1": _round(getattr(row, "dr_1", None)),
        "dr_5": _round(getattr(row, "dr_5", None)),
        "ti65": _round(getattr(row, "ti65", None)),
        "vol_vs_10d_avg": _round(getattr(row, "vol_vs_10d_avg", None)),
        "cap_change": _cap_change(getattr(row, "market_cap", None), getattr(row, "dr_1", None)),
    }


def _apply_cap_filter(query, model, cap_bucket: str):
    cat = config.MARKET_CAP_CATEGORIES.get(cap_bucket)
    if not cat:
        return query
    query = query.filter(model.market_cap >= cat["min"])
    if cat["max"] is not None:
        query = query.filter(model.market_cap < cat["max"])
    return query


def _apply_liquidity_metrics(query, model):
    query = query.filter(model.avg_vol_10d >= config.LIQUIDITY_MIN_AVG_VOL_10D)
    query = query.filter(model.dollar_volume >= config.LIQUIDITY_MIN_DOLLAR_VOLUME)
    query = query.filter(model.current_price >= config.LIQUIDITY_MIN_PRICE)
    return query


def _apply_industry_exclude_metrics(query, model):
    excluded = config.EXCLUDED_INDUSTRIES | config.LOSERS_EXCLUDED_INDUSTRIES
    if excluded:
        query = query.filter(~model.industry.in_(list(excluded)))
    return query


def _query_bottom_r1d(session, cap_bucket: str, limit: int) -> list[dict[str, Any]]:
    from models import StockMetrics

    q = session.query(StockMetrics).filter(
        StockMetrics.dr_1.isnot(None),
        StockMetrics.market_cap.isnot(None),
    )
    q = _apply_cap_filter(q, StockMetrics, cap_bucket)
    q = _apply_liquidity_metrics(q, StockMetrics)
    q = _apply_industry_exclude_metrics(q, StockMetrics)
    q = q.order_by(asc(StockMetrics.dr_1)).limit(limit)
    rows = q.all()
    out: list[dict[str, Any]] = []
    for i, row in enumerate(rows, start=1):
        out.append(
            _selection_row(
                ticker=row.ticker,
                cap_bucket=cap_bucket,
                rank=i,
                row=row,
            )
        )
    return out


def _liquid_rows(session, min_cap: int) -> list[Any]:
    """Liquid names >= ``min_cap`` with a dr_1, one share class per company (most liquid kept)."""
    from models import StockMetrics

    q = session.query(StockMetrics).filter(
        StockMetrics.dr_1.isnot(None),
        StockMetrics.market_cap >= min_cap,
    )
    q = _apply_liquidity_metrics(q, StockMetrics)
    q = _apply_industry_exclude_metrics(q, StockMetrics)
    seen: set[str] = set()
    out = []
    for row in q.order_by(StockMetrics.dollar_volume.desc()).all():
        key = (row.company_name or row.ticker).lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(row)
    return out


def _query_cap_lost(rows: list[Any], exclude: set[str], limit: int) -> list[dict[str, Any]]:
    ranked = sorted(
        (r for r in rows
         if r.market_cap >= config.LOSERS_CAP_LOST_MIN_CAP and r.dr_1 < 0 and r.ticker not in exclude),
        key=lambda r: _cap_change(r.market_cap, r.dr_1) or 0.0,
    )
    return [
        {**_selection_row(ticker=r.ticker, cap_bucket="cap_lost", rank=i, row=r), "sort_key": "cap_change"}
        for i, r in enumerate(ranked[:limit], start=1)
    ]


def _group_stats(rows: list[Any]) -> dict[str, Any]:
    moves = [float(r.dr_1) for r in rows]
    worst = sorted(rows, key=lambda r: r.dr_1)[:3]
    return {
        "n": len(rows),
        "median_1d": round(statistics.median(moves), 2),
        "pct_down": round(100.0 * sum(m < 0 for m in moves) / len(moves)),
        "cap_change": sum(_cap_change(r.market_cap, r.dr_1) or 0.0 for r in rows),
        "worst": [(r.ticker, round(float(r.dr_1), 1)) for r in worst],
    }


def build_breadth(session_date: str) -> dict[str, Any]:
    """Market breadth, sector + weakest-industry stats (stock_metrics), sector/theme ETF moves."""
    from market_brief.tape import _fetch_index

    session = get_session()
    try:
        rows = _liquid_rows(session, config.LOSERS_BREADTH_MIN_CAP)
        etfs = [q for s in config.LOSERS_ETFS if (q := _fetch_index(session, s, session_date))]
    finally:
        session.close()
    if not rows:
        return {}
    moves = [float(r.dr_1) for r in rows]
    by_sector: dict[str, list[Any]] = defaultdict(list)
    by_industry: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for r in rows:
        by_sector[r.sector or "—"].append(r)
        by_industry[(r.industry or "—", r.sector or "—")].append(r)
    industries = [
        {"industry": ind, "sector": sec, **_group_stats(rs)}
        for (ind, sec), rs in by_industry.items() if len(rs) >= config.LOSERS_BREADTH_MIN_N
    ]
    industries.sort(key=lambda d: d["median_1d"])
    sectors = sorted(({"sector": s, **_group_stats(rs)} for s, rs in by_sector.items()),
                     key=lambda d: d["median_1d"])
    return {
        "universe": {
            "n": len(rows),
            "advancers": sum(m > 0 for m in moves),
            "decliners": sum(m < 0 for m in moves),
            "median_1d": round(statistics.median(moves), 2),
            "down_5": sum(m <= -5 for m in moves),
            "up_5": sum(m >= 5 for m in moves),
            "cap_change": sum(_cap_change(r.market_cap, r.dr_1) or 0.0 for r in rows),
        },
        "etfs": [{"symbol": q.ticker, "pct": round(q.pct_change, 2), "close": q.close} for q in etfs],
        "sectors": sectors,
        "industries": industries,
    }


def probe_industries(breadth: dict[str, Any]) -> list[dict[str, Any]]:
    """Weak industries ranked by median 1D × √n, so broad selloffs beat 4-name groups."""
    weak = [d for d in breadth.get("industries") or []
            if d["median_1d"] <= config.LOSERS_INDUSTRY_PROBE_MAX_MEDIAN]
    weak.sort(key=lambda d: d["median_1d"] * d["n"] ** 0.5)
    return weak[: config.LOSERS_INDUSTRY_PROBES]


def render_breadth_markdown(breadth: dict[str, Any]) -> str:
    if not breadth:
        return "# Breadth\n\n(no stock_metrics rows)\n"
    u = breadth["universe"]
    cap = config.LOSERS_BREADTH_MIN_CAP / 1e9
    lines = [
        "# Breadth",
        "",
        f"Liquid US stocks >= ${cap:.0f}B (one share class per company, "
        f"{', '.join(sorted(config.EXCLUDED_INDUSTRIES)) or 'no'} industry excluded): "
        f"**{u['n']}** names · advancers {u['advancers']} / decliners {u['decliners']} · "
        f"median 1D {u['median_1d']:+.2f}% · <= -5%: {u['down_5']} · >= +5%: {u['up_5']} · "
        f"net market cap change {_fmt_bn(u['cap_change'])}.",
        "",
    ]
    if breadth["etfs"]:
        lines += ["## Index, sector & theme ETFs (close-to-close)", "",
                  " · ".join(f"{e['symbol']} {e['pct']:+.2f}%" for e in breadth["etfs"]), ""]
    head = "| {k} | n | Median 1D | % down | $ cap chg | Worst |"
    sep = "|---|--:|--:|--:|--:|---|"

    def row(name: str, d: dict[str, Any]) -> str:
        worst = ", ".join(f"{t} {m:+.1f}%" for t, m in d["worst"])
        return (f"| {name} | {d['n']} | {d['median_1d']:+.2f}% | {d['pct_down']}% | "
                f"{_fmt_bn(d['cap_change'])} | {worst} |")

    lines += ["## Sectors (weakest first)", "", head.format(k="Sector"), sep]
    lines += [row(d["sector"], d) for d in breadth["sectors"]]
    lines += ["", f"## Weakest industries (n >= {config.LOSERS_BREADTH_MIN_N}, by median 1D)", "",
              head.format(k="Industry (sector)"), sep]
    lines += [row(f"{d['industry']} ({d['sector']})", d)
              for d in breadth["industries"][: config.LOSERS_BREADTH_ROWS]]
    lines.append("")
    return "\n".join(lines)


def _build_lineage(
    asof: str,
    slices: list[LosersSlice],
) -> dict[str, Any]:
    assignments: dict[str, dict[str, Any]] = {}
    for sl in slices:
        for row in sl.selection:
            sym = row["ticker"].upper()
            assignments[sym] = {
                "section": f"r1d_losers/{sl.cap_bucket}",
                "cap_bucket": sl.cap_bucket,
                "label": sl.label,
                "rank": row["rank"],
                **{k: row[k] for k in row if k not in ("ticker", "rank", "cap_bucket")},
            }
    return {
        "asof": asof,
        "source": "stock_metrics (DB) — bottom dr_1 + largest $ market cap lost",
        "cap_buckets": list(config.LOSERS_CAP_BUCKETS),
        "excludes_micro": True,
        "top_n_by_bucket": dict(config.LOSERS_TOP_N),
        "cap_lost_n": config.LOSERS_CAP_LOST_N,
        "unique_tickers": len(assignments),
        "by_ticker": {
            sym: {
                "section": data["section"],
                "label": data["label"],
                "rank": data["rank"],
                "dr_1": data.get("dr_1"),
                "dr_5": data.get("dr_5"),
                "sector": data.get("sector"),
                "industry": data.get("industry"),
                "market_cap": data.get("market_cap"),
                "company_name": data.get("company_name"),
                "vol_vs_10d_avg": data.get("vol_vs_10d_avg"),
                "cap_change": data.get("cap_change"),
            }
            for sym, data in sorted(assignments.items())
        },
        "slices": [
            {
                "cap_bucket": sl.cap_bucket,
                "label": sl.label,
                "ticker_count": len(sl.selection),
                "tickers": [r["ticker"] for r in sl.selection],
            }
            for sl in slices
        ],
    }


def render_losers_markdown(slices: list[LosersSlice], lineage: dict[str, Any]) -> str:
    """Markdown table of R1D bottom names — passed to the losers synthesis."""
    n = lineage.get("unique_tickers", 0)
    tops = ", ".join(f"{b} top {config.LOSERS_TOP_N[b]}" for b in config.LOSERS_CAP_BUCKETS)
    lines = [
        "# R1D Losers",
        "",
        f"**{n}** symbols — bottom `dr_1` by cap bucket (micro excluded; {tops}) plus the "
        f"{config.LOSERS_CAP_LOST_N} largest $ market-cap declines >= "
        f"${config.LOSERS_CAP_LOST_MIN_CAP / 1e9:.0f}B not already listed.",
        "",
        "Bold = |1D| ≥10%.",
        "",
    ]

    cap_order = {cap: i for i, cap in enumerate((*config.LOSERS_CAP_BUCKETS, "cap_lost"))}
    for sl in sorted(slices, key=lambda s: cap_order.get(s.cap_bucket, 99)):
        if not sl.selection:
            continue
        lines.append(f"## {sl.label}")
        lines.append("")
        lines.append(
            "| # | Ticker | 1D | 5D | Sector | Industry | Vol× | Mkt cap | $ cap chg | Price |"
        )
        lines.append(
            "|--:|--------|---:|---:|--------|----------|-----:|--------:|----------:|------:|"
        )
        for display_rank, row in enumerate(sl.selection, start=1):
            lines.append(
                "| {rank} | **{ticker}** | {d1} | {d5} | {sec} | {ind} | {vol} | {mcap} | {chg} | {px} |".format(
                    rank=display_rank,
                    ticker=row["ticker"],
                    d1=_fmt_pct(row.get("dr_1")),
                    d5=_fmt_pct(row.get("dr_5"), bold_threshold=15.0),
                    sec=(row.get("sector") or "—")[:24],
                    ind=(row.get("industry") or "—")[:24],
                    vol=_fmt_vol_mult(row.get("vol_vs_10d_avg")),
                    mcap=_fmt_mcap(row.get("market_cap")),
                    chg=_fmt_bn(row.get("cap_change")),
                    px=_fmt_price(row.get("current_price")),
                )
            )
        lines.append("")

    lines.append("## Master list (A–Z)")
    lines.append("")
    lines.append("| Ticker | Mkt cap | 1D | 5D | Sector |")
    lines.append("|--------|--------:|---:|---:|--------|")
    for sym, data in sorted((lineage.get("by_ticker") or {}).items()):
        lines.append(
            "| **{t}** | {cap} | {d1} | {d5} | {sec} |".format(
                t=sym,
                cap=_fmt_mcap(data.get("market_cap")),
                d1=_fmt_pct(data.get("dr_1")),
                d5=_fmt_pct(data.get("dr_5"), bold_threshold=15.0),
                sec=(data.get("sector") or "—")[:28],
            )
        )
    lines.append("")
    return "\n".join(lines)


def build_losers_universe(
    asof: str,
) -> tuple[list[LosersSlice], dict[str, Any], list[str]]:
    """Return (slices, lineage, sorted symbols)."""
    session = get_session()
    try:
        slices: list[LosersSlice] = []
        for cap in config.LOSERS_CAP_BUCKETS:
            limit = config.LOSERS_TOP_N[cap]
            label = f"Bottom {limit} · 1D return · {_CAP_LABELS.get(cap, cap)}"
            slices.append(
                LosersSlice(
                    cap_bucket=cap,
                    label=label,
                    selection=_query_bottom_r1d(session, cap, limit),
                )
            )
        taken = {r["ticker"] for sl in slices for r in sl.selection}
        cap_lost = _query_cap_lost(_liquid_rows(session, config.LOSERS_CAP_LOST_MIN_CAP), taken,
                                   config.LOSERS_CAP_LOST_N)
        slices.append(LosersSlice(
            cap_bucket="cap_lost",
            label=f"Top {config.LOSERS_CAP_LOST_N} · $ market cap lost · not in 1D slices",
            selection=cap_lost,
        ))
    finally:
        session.close()

    lineage = _build_lineage(asof, slices)
    fetch_symbols = sorted((lineage.get("by_ticker") or {}).keys())
    logger.info(
        "losers universe: %d symbols (%s, cap_lost=%d)",
        len(fetch_symbols),
        ", ".join(f"{cap}={config.LOSERS_TOP_N[cap]}" for cap in config.LOSERS_CAP_BUCKETS),
        len(cap_lost),
    )
    return slices, lineage, fetch_symbols
