# Frontend Component Catalog

> Living document — when the agent asks "which component do you want to change?", name the **Component Name** below and it will know exactly which file(s) to edit.
>
> Stack / data / API / pipelines: `README/ARCHITECTURE.md`.

---

## Viewports

| Tier    | Width       | Behavior |
|---------|-------------|----------|
| Phone   | ≤ 640px     | Dedicated mobile site at `/m/*`; separate Jinja templates |
| Tablet  | 641–1024px  | Desktop layout with tighter spacing; responsive overrides in `responsive.css` |
| Desktop | ≥ 1025px    | Full layout; content max-width capped at ~1400px and centered |

---

## Global Shell Components (every desktop page)

### Nav Bar
| | |
|---|---|
| **File** | `templates/base.html` |
| **CSS** | Inline `<style>` in `base.html` (`.nav-*` selectors) |
| **Layout** | Single ~42px row; all page links in a Menu overlay panel (no scroll strip / no wrap into the bar); short `thru Aug 7` next to logo. Panel rows: Daily / Weekly / Screeners / Abi / Research / Ops |
| **Responsive** | `static/css/responsive.css` (minor indicator tweaks); Menu panel owned by `base.html` |
| **Used by** | All desktop pages via `{% extends "base.html" %}` |

### Ticker Search Box
| | |
|---|---|
| **File** | `templates/base.html` — `<input id="navTickerInput">` + JS `initNavSearch()` |
| **Used by** | All desktop pages |

### Market Indicators Strip  *(VIX / 10-Year)*
| | |
|---|---|
| **File** | `templates/base.html` — `#navVix`, `#navTen` + JS fetch |
| **Used by** | All desktop pages |

### Theme Toggle  *(dark/light)*
| | |
|---|---|
| **File** | `templates/base.html` — `#themeToggle` button + `initTheme()` JS |
| **Used by** | All desktop pages |

---

## Shared Tokens

### Design Tokens
| | |
|---|---|
| **File** | `static/css/tokens.css` |
| **Contains** | `:root` color palette (`--bg-dark`, `--accent-green`, …), typography vars, `--screener-accent` |
| **Light theme** | `body.light-theme { … }` overrides in the same file |

### Shared Components CSS
| | |
|---|---|
| **File** | `static/css/components.css` |
| **Contains** | Global reset, Card, Btn, utility classes, Watchlist Button, Dislike Button, Ticker Notes Panel/Modal, Dislike Modal |

---

## Action Buttons & Modals  *(global, all screener pages)*

### Watchlist Button
| | |
|---|---|
| **CSS class** | `.abi-wl-btn` / `.abi-wl-btn.in-watchlist` |
| **CSS file** | `static/css/components.css` |
| **JS logic** | `window._wlToggle()` in `templates/base.html` |
| **Screener hook** | `window._screener_toggleWatchlist()` in `static/js/desktop/screener-app.js` |
| **Used by** | All desktop screener pages via the shared shell |

### Weekly Disposition  *(Pass / Buy / Short)*
| | |
|---|---|
| **HTML** | `templates/desktop/_weekly_disp_btns.html` via `detail_header_extras` |
| **CSS class** | `.wr-disp` / `.disp-buy` / `.disp-short` / `.in-trades` (selected ticker's `abi_trades` side) |
| **JS** | `DesktopScreener.init({ weeklyDisposition })` in `screener-app.js` |
| **Used by** | `/weekly-review` (`true`), the 4 source pages (`vsg90` / `strong` / `top520` / `fastrs`), Rev Accel (`revaccel`, weekly scope; not in the Weekly Review union), and Daily Review (`daily`) |
| **Behavior** | Pass → `app.passes`. Weekly: cycle Sat ET → Friday. Daily (`scope=daily`): current NYSE session → next open 9:30 ET. Buy/Short → `app.trades`; clicking the lit (`.in-trades`) side again DELETEs the trade. Row drops. Source pages also hide current-cycle passes on load. Daily also hides current weekly-cycle passes. Watchlist/trades rows show by default with `W`/`T` badge (Weekly fetches `?include_listed=1`); Watch/Buy/Short tag the row instead of dropping it. `− Watch/Trades` chip (default off, session-only) hides them and restores drop-on-Watch/Buy/Short. |

### Why? (copy research prompt)
| | |
|---|---|
| **CSS class** | `.abi-wl-btn` / `.abi-wl-btn.copied` |
| **JS logic** | `window._copyWhyPrompt(ticker, company, btn)` in `templates/base.html` |
| **Copies** | Research prompt: what `{TICKER}` does + why it moved [up/down]; 2-sentence company/verticals summary, 2-3 sentence move, 5-6 dated/sourced driver bullets |
| **Used by** | Stock detail + all desktop screener pages (header, after Exclude) |

### Dislike Button
| | |
|---|---|
| **CSS class** | `.abi-dl-btn` / `.abi-dl-btn.is-disliked` |
| **CSS file** | `static/css/components.css` |
| **JS logic** | `window._dlOpen()` / `window._dlOpenForTicker()` in `templates/base.html` |
| **Used by** | All desktop screener pages |

### Ticker Notes Panel
| | |
|---|---|
| **HTML** | `templates/desktop/_ticker_notes_panel.html` (`#tickerNotesPanel`) — inserted above `#chartsContainer` |
| **CSS class** | `.ticker-notes-panel` / `.ticker-notes-panel.open` |
| **CSS file** | `static/css/components.css` |
| **JS logic** | `window._notesOpen()` in `templates/base.html` prefers `#tickerNotesPanel`; falls back to `.wl-modal-overlay` on pages without a chart. Panel opens in rendered markdown view (`marked.parse`, `breaks: true`) even when empty; **Edit** switches to textarea. Save stays in view. |
| **Screener hook** | `window._screener_openNotes()` in `static/js/desktop/screener-app.js`. Notes button or **N** toggles the panel. `_screener_openNotes(true)` opens in edit. Switching ticker closes it. Nav hide is **Shift+N**. |
| **Used by** | All desktop screener pages + `stock.html`. Modal fallback: `daily_shortlist.html` |

### Dislike Modal
| | |
|---|---|
| **CSS class** | `.wl-modal.dl-theme` |
| **CSS file** | `static/css/components.css` |
| **JS logic** | `window._dlOpen()` in `templates/base.html`. Modal radios: `kind=temporary` (30d) / `kind=permanent`. `abi-exclude-changed` event drops the ticker from the current screener list. |

---

## Desktop Screener Components

One layout system for all 15 desktop screener pages: shared shell + `screener.css` + `DesktopScreener.init(config)`.

| Page | Template | Route |
|------|----------|-------|
| Daily Review | `daily_review.html` | `/daily-review` |
| Weekly Review | `weekly_review.html` | `/weekly-review` |
| Abi Trades | `abi_trades.html` | `/abi-trades` |
| Main View | `main_view.html` | `/main-view` |
| Vol Spike & Gaps | `volspike_gapper.html` | `/volspike-gapper` |
| Vol Spike & Gaps (90d) | `volspike_gapper_90d.html` | `/volspike-gapper-90d` |
| Strong Stocks | `strong_stocks.html` | `/strong-stocks` |
| Top Returns | `top_performance.html` | `/top-performance` |
| Top 5D/20D | `top_returns_5_20.html` | `/top-returns-5-20` |
| High Growth | `high_sales_growth.html` | `/high-sales-growth` |
| Rev Accel | `rev_accel.html` | `/rev-accel` |
| Slow/Fast RS | `rs_screener.html` | `/rs-screener` |
| Fast RS | `fast_rs.html` | `/fast-rs` |
| Top Losers | `top_losers.html` | `/top-losers` |
| All Stocks | `all_stocks.html` | `/all-stocks` |
| Technical | `technical_screener.html` | `/technical-screener` |
| Abi Watchlist | `abi_watchlist.html` | `/abi-watchlist` |

### Screener Page  *(shared shell)*
| | |
|---|---|
| **HTML** | `templates/desktop/_screener_shell.html` |
| **CSS** | `static/css/screener.css` |
| **JS engine** | `static/js/desktop/screener-app.js` — `DesktopScreener.init(config)` |
| **VSG event label** | `static/js/vsg-event.js` — `VsgEvent.extraHtml` / `magStr` / `badge`. Loaded from `base.html` (desktop) and `mobile/_page_libs.html` (with `util`). |
| **Jinja slots** | `screener_label`, `screener_stats_label`, `show_cap_tabs`, `show_sector_bar`, `topbar_extra_controls`, `below_topbar_extra`, `detail_header_extras`, `subchart_top`, `subchart_bottom`, `left_header_extra`. Shell always includes `#screenerExcludes` (Biotech exclude chip). |
| **Config params** | `endpoint`, `endpointFn`, `capFilter`, `defaultSort`, `accentCss`, `listValueFn`, `listExtraFn`, `listPrefixFn`, `groupByFn`, `groupLabelFn`, `groupCollapseStorageKey`, `onListRendered`, `extraControlsHtml`, `sortFn`, `filterFn`, `renderListFn` (escape hatch), `updateMetricsFn`, `prependMetricsFn`, `onChartLoaded`, `onTimeframeChange`, `onReady`, `onStockSelected`, `resortOnStarChange`, `seedWatchlistFromData`, `removeOnUnwatch`, `weeklyDisposition`. Shared `− Biotech` chip is AND-ed with `filterFn`. |
| **Used by** | All desktop screener templates above (thin wrappers) |

### Cap Tab Strip
| | |
|---|---|
| **CSS class** | `.cap-tabs` / `.cap-tab` / `.cap-tab.active` |
| **CSS file** | `static/css/screener.css` |
| **Accent color** | `var(--screener-accent)` — set per page via `DesktopScreener.init({ accentCss })` |
| **JS** | `screener-app.js` |
| **Hide** | `{% set show_cap_tabs = false %}` before the shell include |

### Sector / Industry Filter
| | |
|---|---|
| **CSS class** | `.si-bar` / `.si-tab` / `.industry-bar` |
| **CSS file** | `static/css/screener.css` |
| **JS** | `renderSectorTabs()` / `renderIndustryTabs()` in `screener-app.js` |
| **Hide** | `{% set show_sector_bar = false %}` before the shell include |

### Stock List Panel
| | |
|---|---|
| **CSS class** | `.tp-left` / `.stock-list` / `.stock-item.two-row` / `.list-extra` / `.day-group-*` |
| **CSS file** | `static/css/screener.css` |
| **JS** | Canonical `stockRowHtml()` + `renderList()` in `screener-app.js`. Page hooks: `listValueFn`, `listExtraFn`, `listPrefixFn`, `groupByFn`. Prefer those over `renderListFn`. |

### Stock Detail Panel Header
| | |
|---|---|
| **CSS class** | `.chart-ticker-info`, `.chart-timeframes` |
| **CSS file** | `static/css/screener.css` |
| **HTML** | `templates/desktop/_screener_shell.html` — `#detailHeader` (`#detailTi65` / `#detailLowFloat` populated by `screener-app.js`) |

### Price Chart
| | |
|---|---|
| **File** | `static/js/stock-chart.js` — `StockChart` class |
| **CSS** | `.chart-panel`, `.charts-container` in `screener.css` |
| **Config** | `CHART_CONFIG` constant in `stock-chart.js` |
| **Chart notes** | Click identity overlay (ticker/name/sector). Gold lines under sector/industry; no click to read. Store: `app.chart_notes`, ≤5 lines × 80 chars. Separate from Abi ticker notes panel. |
| **Chart levels** | Horizontal price lines (`series.createPriceLine`). Legend `+ Line` toggles draw mode (Esc exits); Shift+click works without it. Click plot adds a line, click within 6px of one removes it. Tap via `pointerdown/up` (touch never fires `click`). Store: `user_data/abi_chart_levels.json`, ≤20 per ticker. |
| **Used by** | All screener pages, `stock.html` detail page |

### News Panel
| | |
|---|---|
| **File** | `static/js/stock-news-shared.js` — `StockNewsShared.createNewsPanel()` |
| **CSS** | `.tp-stack-panel`, `.tp-news-inner`, `.news-load-btn` in `screener.css`; `.news-*` in `benzinga-news.css` (name is historical; sources are FMP + Yahoo + Seeking Alpha) |
| **Used by** | All screener pages |
| **Stack collapse** | `#tpNewsCollapseBtn` toggles `.collapsed` on `#tpNewsStack` |

### Metrics Panel
| | |
|---|---|
| **CSS class** | `.tp-metrics-stack` / `.ms-section` / `.ms-item` / `.ms-val` |
| **CSS file** | `static/css/screener.css` |
| **JS** | `updateMetrics()` in `screener-app.js` |
| **Stack collapse** | `#tpMetricsHead` toggles `.collapsed` on `#tpMetricsStack` |

### Right Column Collapse
| | |
|---|---|
| **HTML** | `#tpColToggle` on `#tpRightColumn` in `_screener_shell.html` |
| **CSS** | `.tp-right-column.col-collapsed` in `screener.css` |
| **JS** | `setupColumnToggle()` in `screener-app.js` |
| **Persistence** | `localStorage['tpColCollapsed']` |
| **Effect** | Collapses news+metrics to a thin rail so the chart column expands |

### Rev Accel Metrics  *(quarterly YoY bars + accel/TTM/fwd sections)*
| | |
|---|---|
| **JS** | `static/js/rev-accel.js` — `RevAccel.metricsHtml(stock, msItem)`, `SORTS`, `FILTERS`, `sortBy`, `passes`. Shared desktop + mobile |
| **CSS** | `static/css/rev-accel.css` (`.ra-bars` / `.ra-col` / `.ra-bar.pos\|.neg`) |
| **Hook** | Desktop `prependMetricsFn` in `static/js/desktop/rev-accel.js`; mobile `prependMetricsFn` in `static/js/mobile/pages/rev-accel.js` |
| **Used by** | `/rev-accel`, `/m/rev-accel` |

### Tags Strip
| | |
|---|---|
| **CSS class** | `.ms-tags` / `.tag-pill` (and modifiers: `.high-growth`, `.spike`, `.gapper`, `.event`, `.ti65-tag`) |
| **CSS file** | `static/css/screener.css` |
| **JS** | `updateTagsStrip()` in `screener-app.js` |

---

## Card Grid Components

### Theme Card Grid
| | |
|---|---|
| **File** | `templates/themes.html` |
| **CSS** | `static/css/card-grid.css` + `.theme-card-*` overrides inline |
| **Accent** | `--card-grid-accent: var(--accent-purple)` set in `themes.html` |

### ETF Card Grid
| | |
|---|---|
| **File** | `templates/etfs.html` |
| **CSS** | `static/css/card-grid.css` + `.etf-card-*` overrides inline |
| **Accent** | `--card-grid-accent: var(--accent-blue)` set in `etfs.html` |

---

## Other Pages

### Mega Pulse
| | |
|---|---|
| **File** | `templates/mega_pulse.html` |
| **CSS** | `static/css/mega-pulse.css` |
| **JS** | `static/js/mega-pulse-shared.js` + `static/js/desktop/mega-pulse.js` |
| **Route** | `/mega-pulse` |
| **Data** | `/api/frontend/all-stocks`, client filter `market_cap ≥ $100B` |
| **Layout** | Sector rows × 3 lanes (Down / Nonchalant / Up) on `dr_1`/`dr_5`/`dr_20` vs thresh |

### Market Brief Viewer
| | |
|---|---|
| **File** | `templates/market_brief.html` |
| **Route** | `/market-brief` (`/market-brief-px` → 301) |
| **Config** | `brief_cfg` = `MARKET_BRIEF_CFG` in `frontend/app.py` (Jinja → JS `BRIEF_CFG`): `pageTitle`, `apiBase`, `showLosers`, `pdfPrefix`, `outputDir`, `runEta`, `sourceLabels`, `stageLabels`, `modelLabels` |
| **Source** | Content from `app.briefs`. `.brief-source-badge` (`PX` / `BZ`, `L` = losers brief) on date items and the losers header; `#brief-source-toggle` (`.view-toggle`, hidden unless the date has 2 sources) reloads with `?source=` |
| **Status** | Date list + progress banner read the scratch `status.json` (`status`, `stage`, `detail`, `error`) and `run_costs.json` via `<apiBase>/<date>/costs` (3s poll while running); losers via `/api/frontend/market-brief-losers/<date>/costs` |
| **Highlights** | `static/js/brief_marks.js` — `BriefMarks.attach(contentEl, getCtx)` (desktop + mobile): text selection → `.bm-pop` "★ Remember" → `mark.bm-hl`; click a highlight → Remove. Re-applied whenever the content element's children are replaced. Daily vs losers by `.losers-brief-section`. `?date=` opens a date, `?mark=` scrolls to + flashes a mark. CSS `static/css/brief_marks.css` |

### Brief Highlights
| | |
|---|---|
| **File** | `templates/brief_highlights.html` (desktop) + `templates/mobile/brief_highlights.html`; shared body `templates/_brief_highlights_body.html` |
| **CSS** | `static/css/brief_marks.css` (`.bm-*`; mobile overrides under `.bm-mobile`) |
| **JS** | `static/js/brief_highlights.js` — `BriefHighlights.init({ rootId, mobile })` |
| **Route** | `/brief-highlights`, `/m/brief-highlights` |
| **Data** | `/api/frontend/brief-marks` → backend `/api/brief-marks` (`app.brief_marks`, no LLM); Remove → `DELETE /api/frontend/brief-marks/<id>` |
| **Layout** | Brief dates newest first (`.bm-day`, links to the brief), marks in brief order (`.bm-row`): quote (→ `/market-brief?date=&mark=`), `L` badge for losers brief, section, `context` toggle (block text, quote marked). Filters: search `#bmSearch` (quote/context/section), kind `#bmKind` All/Daily/Losers/Notes (`localStorage.bmKind`). `#bmAddNote` "+ Note" → `#bmNoteForm` (date, source, text) → `POST` `kind: 'note'`; notes render as `.bm-row.note` (purple bar, `NOTE` badge, source linked when a URL) |

### Narratives
| | |
|---|---|
| **File** | `templates/narratives.html` (desktop) + `templates/mobile/narratives.html`; shared body `templates/_narratives_body.html` |
| **CSS** | `static/css/narratives.css` (`.nv-*`; mobile overrides under `.nv-mobile`) |
| **JS** | `static/js/narratives.js` — `Narratives.init({ rootId, mobile })`, shared desktop + mobile |
| **Route** | `/narratives`, `/m/narratives` |
| **Data** | `/api/frontend/narratives` → backend `/api/narratives` (latest `app.pipeline_runs` narratives `events.json` + scratch `status.json`); Rebuild → `/api/frontend/narratives/generate` |
| **Layout** | Ledger `#nvList`: sticky column header `.nv-cols`, weeks newest first (`.nv-week`), one `.nv-row` per event — date (+ `priced <session>` when it differs) · headline + brief `why` · price table `.nv-px` (ticker, day 0 %, next 3d %; grey `SPY` row from `reaction.benchmark`; brief-quoted `moves` as text when unpriced). Grade = left bar (yellow major, blue notable) + headline weight; `.nv-pin` ★ = event covers a brief highlight. Filter: grade `#nvGrade` (`localStorage.nvGrade`). Mobile: prices drop under the headline, column header kept |

### Theme Discovery
| | |
|---|---|
| **File** | `templates/theme_discovery.html` (desktop) + `templates/mobile/theme_discovery.html`; shared body `templates/_theme_discovery_body.html` |
| **CSS** | `static/css/theme_discovery.css` (`.td-*`; mobile overrides under `.td-mobile`) |
| **JS** | `static/js/theme_discovery.js` — `ThemeDiscovery.init({ rootId, mobile })`, shared desktop + mobile |
| **Route** | `/theme-discovery`, `/m/theme-discovery` |
| **Data** | `/api/frontend/theme-discovery?run=` → backend `/api/theme-discovery` (`app.pipeline_runs` theme_discovery `themes.json` + `run_summary.json`) |
| **Layout** | Run select · tabs: **Themes** (card per theme: `new` / `returning · first seen` / `1 stock · probe found N up` / `checklist: <layer>` tags, description, stocks table with `screener` / `probe` badge, cap, 1w/1m/3m, why it belongs; unconfirmed one-stock themes listed at the end) · **QA** (candidates with no theme + reason) · **Funnel** (pick rule, pool and picks per screener list, candidates, industry-limit drops). Mobile puts the why text on its own row |

---

## Mobile Components  *(separate /m/* site)*

> Rule: mobile consumes `static/css/tokens.css` read-only via `@import` in `static/css/mobile/tokens.css`. Mobile-only custom properties go in `static/css/mobile/tokens.css`. Never add mobile-only variables to the shared `static/css/tokens.css`.

### CSS Layer Stack

Every mobile page loads these layers in order:

| File | Contents |
|------|----------|
| `static/css/mobile/tokens.css` | `@import '../tokens.css'`; aliases `--bg-dark → --bg`, `--text-primary → --fg`, `--accent-green → --success`, etc.; mobile-only vars (radius, motion, safe-area, Inter font override) |
| `static/css/mobile/base.css` | Reset, `html/body`, `.phone`, `.app-header`, logo, search box, menu button, `header-row2` |
| `static/css/mobile/screener.css` | Filter chip/drawer, list zone, detail zone, tabs, charts panel, sector sheet, mode toggle |
| `static/css/mobile/panels.css` | Loading overlay, spinner, news tab, metrics rows, notes modal, tag pills |
| `static/css/mobile/nav.css` | Nav drawer backdrop, sheet, links, footer, drawer filter strips |
| `static/css/mobile/benzinga-overrides.css` | Dark-mode overrides for `benzinga-news.css` (must load after it) |
| `static/css/mobile/pages.css` | Utility-page layouts: master-detail, context charts, logs viewer, market brief, market news, home dashboard |

Screener pages also prepend `static/css/benzinga-news.css` before the layer stack. Utility pages append `pages.css` after the layer stack. Both handled by `templates/mobile/_mobile_styles.html`.

### Central Style Partial
| | |
|---|---|
| **File** | `templates/mobile/_mobile_styles.html` |
| **Loads** | `tokens.css` → `base.css` → `screener.css` → `panels.css` → `nav.css` → `benzinga-overrides.css` |
| **Used by** | `_shell.html` (utility pages) and `_screener_styles.html` (screener pages) |

### Central Script Partial
| | |
|---|---|
| **File** | `templates/mobile/_page_libs.html` |
| **Usage** | Set `page_libs` list in the page; always appends `nav.js` + `search.js` |
| **Tokens** | `charts`, `markdown`, `stock-chart`, `news`, `master-detail`, `util`, `screener` |
| **Used by** | `_shell.html` (utility pages) and `_screener_libs.html` (screener pages) |

---

### Mobile Page Shell  *(utility pages)*
| | |
|---|---|
| **File** | `templates/mobile/_shell.html` |
| **Extends** | `templates/mobile/_base.html` |
| **CSS** | `_mobile_styles.html` + `pages.css` (default; overrideable via `styles` block) |
| **Blocks** | `title`, `page_styles`, `body_class`, `before_header`, `content` (required), `outside_phone`, `page_scripts` |
| **Layout** | `.phone-body` (flex 1, `padding-top: var(--safe-top)`) then docked `.app-header` |
| **Used by** | All mobile utility pages |

### Mobile App Header
| | |
|---|---|
| **File** | `templates/mobile/_app_header.html` |
| **Variants** | `header_stats=true` → SA + page label + VIX/10Y/count (screener); `page_title` set → SA + title (utility); neither → SA + search + menu (stock) |
| **Layout** | Docked at bottom of `.phone` (`border-top`, `--safe-bottom` padding). Stats row above search/Nav so tappable controls sit lowest. |
| **Used by** | `_shell.html`, `_screener_shell.html` |

### Mobile Nav Drawer
| | |
|---|---|
| **File** | `templates/mobile/_nav_drawer.html` |
| **CSS** | `static/css/mobile/nav.css` |
| **JS** | `static/js/mobile/nav.js` |
| **Sections** | Home, Daily, Weekly, Screeners, Abi, Research, Ops |
| **Used by** | `_shell.html`, `_screener_shell.html` |

### Shared Detail Panel
| | |
|---|---|
| **File** | `templates/mobile/_detail_panel.html` |
| **Variables** | `detail_overlay` (screener push chrome), `detail_ticker` (default `—`), `detail_link_href` (default `#`) |
| **Actions** | Watch/Watching, Notes, Exclude/Excluded, Why? on every screener/stock page. Trades adds Remove. Watchlist adds Buy/Short (promote). Pass / Buy / Short shown when `weeklyDisposition` is set. |
| **Layout** | `.main-panel` (chart/metrics/news) on top; `.dr-detail-dock` under it — panel/TF bar, then Watch–Pass–Buy, then Back / ticker / ‹›. Sits above the page header dock. |
| **Used by** | `_screener_shell.html` (`detail_overlay=true`), `stock.html` (static, company/mcap/TI65 visible) |

### Shared Notes Modal
| | |
|---|---|
| **File** | `templates/mobile/_notes_modal.html` (`#notesModalOverlay` / `.notes-sheet`) |
| **CSS** | `.wl-modal.notes-sheet` + `.ticker-notes-view` in `panels.css` |
| **JS** | `setupNotesModal()` in `static/js/mobile/util.js`. Opens in rendered markdown view (`marked.parse`, `breaks: true`); **Edit** switches to textarea. Save stays in view. Empty shows *No Abi ticker notes*. Sheet fills the viewport. |
| **Also** | Exclude modal (`#dlModalOverlay`) — 30d vs permanent |
| **Used by** | `_screener_shell.html` (inside `.phone`), `stock.html` (via `outside_phone` block) |

---

### Mobile Screener Shell
| | |
|---|---|
| **File** | `templates/mobile/_screener_shell.html` |
| **CSS** | `_screener_styles.html` → benzinga-news.css + `_mobile_styles.html` + `screener-layout.css` |
| **Layout** | List-first cards; row tap pushes detail over `.phone-body` (`#phone.dr-open`). Cap/filter toolbar + header docked at bottom (toolbar hidden while detail is open). Filters in a sheet above the dock. No Analyze/Browse. |
| **JS engine** | `static/js/mobile/screener-app.js` |
| **Config** | `pageLabel`, `listBadgeFn`, `listMetaFn`, `listRowClassFn`, `listValueClsFn`, `subtitleFn`, `prependMetricsFn` (stock → html before standard metrics), plus existing `listValueFn` / `weeklyDisposition` / `extraFilterHtml` |
| **Script partial** | `templates/mobile/_screener_libs.html` (sets `page_libs` and calls `_page_libs.html`) |
| **Exclude** | `#screenerExcludes` filled by the engine (Biotech excluded on every page load; chip-off is session-only). AND-ed with `filterStocks`. `weeklyDisposition: 'vsg90'|'strong'|'top520'|'fastrs'|'revaccel'` hides current weekly-cycle passes. `'daily'` also hides session-scoped daily passes (until next open 9:30 ET). Any `weeklyDisposition` shows watchlist ∪ trades rows with `W`/`T` badge (`fetchStocks(cap, { includeListed: true })`) and adds a default-off `− Watch/Trades` chip that hides them. |
| **Used by** | All mobile screener pages (thin config wrappers) |

### Mobile Screener Pages

| Page | Template | Route |
|------|----------|-------|
| Daily Review | `mobile/daily_review.html` | `/m/daily-review` |
| Weekly Review | `mobile/weekly_review.html` | `/m/weekly-review` |
| Main View | `mobile/main_view.html` | `/m/main-view` |
| Vol Spike & Gaps | `mobile/volspike_gapper.html` | `/m/volspike-gapper` |
| Vol Spike & Gaps (W) | `mobile/volspike_gapper_weekly.html` | `/m/volspike-gapper-weekly` |
| Vol Spike & Gaps (M) | `mobile/volspike_gapper_monthly.html` | `/m/volspike-gapper-monthly` |
| Vol Spike & Gaps (90d) | `mobile/volspike_gapper_90d.html` | `/m/volspike-gapper-90d` |
| Strong Stocks | `mobile/strong_stocks.html` | `/m/strong-stocks` |
| Top Returns | `mobile/top_performance.html` | `/m/top-performance` |
| Top 5D/20D | `mobile/top_returns_5_20.html` | `/m/top-returns-5-20` |
| Top Losers | `mobile/top_losers.html` | `/m/top-losers` |
| High Growth | `mobile/high_sales_growth.html` | `/m/high-sales-growth` |
| Rev Accel | `mobile/rev_accel.html` | `/m/rev-accel` |
| Slow/Fast RS | `mobile/rs_screener.html` | `/m/rs-screener` |
| Fast RS | `mobile/fast_rs.html` | `/m/fast-rs` |
| All Stocks | `mobile/all_stocks.html` | `/m/all-stocks` |
| Technical | `mobile/technical_screener.html` | `/m/technical-screener` |
| Abi Watchlist | `mobile/abi_watchlist.html` | `/m/abi-watchlist` |
| Trades | `mobile/abi_trades.html` | `/m/abi-trades` |

### Mobile Utility Pages

| Page | Template | Route | `page_libs` |
|------|----------|-------|-------------|
| Dashboard | `mobile/index.html` | `/m` | `['charts']` |
| Mega Pulse | `mobile/mega_pulse.html` | `/m/mega-pulse` | `[]` |
| Context | `mobile/context.html` | `/m/context` | `['charts']` |
| Context 2 | `mobile/context2.html` | `/m/context-2` | `[]` |
| Market Brief | `mobile/market_brief.html` (`brief_cfg` → `window.BRIEF_CFG`; `#sourceToggle` PX/BZ) | `/m/market-brief` | `[]` |
| Narratives | `mobile/narratives.html` | `/m/narratives` | `[]` |
| Brief Highlights | `mobile/brief_highlights.html` | `/m/brief-highlights` | `[]` |
| Theme Discovery | `mobile/theme_discovery.html` | `/m/theme-discovery` | `[]` |
| Market News | `mobile/market_news.html` | `/m/market-news` | `['news']` |
| ETFs | `mobile/etfs.html` | `/m/etfs` | `[]` |
| Daily Shortlist | `mobile/daily_shortlist.html` | `/m/daily-shortlist` | `[]` |
| Daily Themes | `mobile/daily_themes.html` | `/m/daily-themes` | `[]` |
| Themes | `mobile/themes.html` | `/m/themes` | `[]` |
| Logs | `mobile/logs.html` | `/m/logs` | `['master-detail']` |
| Reference | `mobile/help.html` | `/m/help` | `[]` |
| Excludes | `mobile/abi_dislikes.html` | `/m/abi-dislikes` | `[]` |
| Abi Notes | `mobile/abi_general_notes.html` | `/m/abi-general-notes` | `['master-detail']` |
| Stock Detail | `mobile/stock.html` | `/m/stock/<ticker>` | `['charts','markdown','stock-chart','news','util']` |

---

### Adding a New Mobile Page

**Utility page:**
1. Create `templates/mobile/my_page.html` extending `_shell.html`; set `page_title`, `page_libs`, fill `content` and `page_scripts` blocks
2. Add CSS to `pages.css`; add JS to `static/js/mobile/pages/my-page.js`
3. Add route in `frontend/app.py` under `/m/...`
4. Add link in `templates/mobile/_nav_drawer.html`
5. Update this catalog

**Screener page (stock list + detail panel):**
1. Create a 5-line wrapper (see `volspike_gapper.html` as a template)
2. Create `static/js/mobile/pages/my-screener.js` calling `MobileScreener.init({...})`
3. Add route and nav link as above; update this catalog

---

## Adding a New Component

1. Add CSS to the appropriate file (`components.css`, `screener.css`, or `card-grid.css`)
2. Add the HTML to the appropriate partial (`_screener_shell.html`, `_nav_drawer.html`, etc.)
3. Add JS to the appropriate engine (`screener-app.js`, `base.html`)
4. Update this catalog with the new entry
