/* What moved markets — shared desktop + mobile renderer for /narratives, /m/narratives.
 * Data: /api/frontend/narratives → app.pipeline_runs (narratives/<run>, events.json)
 * Ledger: weeks newest first; per event the headline, the brief's why, and each named
 * ticker's close-to-close % on the session it repriced and over the next 3 sessions.
 */
(function () {
  'use strict';

  const API = '/api/frontend/narratives';

  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[c]));
  }

  const asDate = (d) => new Date(d + 'T12:00:00Z');
  const fmtDate = (d) => (d
    ? asDate(d).toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' })
    : '');
  const fmtRun = (d) => (d
    ? new Date(d).toLocaleString('en-US', {
      month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit',
    })
    : 'unknown');

  // Monday of the event's week, as YYYY-MM-DD.
  function weekOf(d) {
    const t = asDate(d);
    t.setUTCDate(t.getUTCDate() - ((t.getUTCDay() + 6) % 7));
    return t.toISOString().slice(0, 10);
  }

  function init(opts) {
    const root = document.getElementById(opts.rootId);
    const mobile = !!opts.mobile;
    const state = { payload: null, run: null, poll: null, grade: Number(localStorage.getItem('nvGrade')) || 1 };
    const $ = (sel) => root.querySelector(sel);
    const href = (s) => `${mobile ? '/m' : ''}/stock/${encodeURIComponent(s)}`;

    function pct(v) {
      if (v == null) return '<span class="nv-pct">—</span>';
      const cls = v > 0 ? 'up' : v < 0 ? 'down' : '';
      return `<span class="nv-pct ${cls}">${v > 0 ? '+' : ''}${Number(v).toFixed(1)}%</span>`;
    }

    function priceRow(leg, bench) {
      const sym = bench
        ? `<span class="nv-sym">${esc(leg.sym)}</span>`
        : `<a class="nv-sym" href="${href(leg.sym)}">${esc(leg.sym)}</a>`;
      return `<div class="nv-px${bench ? ' bench' : ''}">${sym}${pct(leg.day0_pct)}${pct(leg.fwd_pct)}</div>`;
    }

    // Brief-quoted moves, shown as-is when OHLC couldn't price the event.
    function quoted(e) {
      if (!e.moves || !e.moves.length) return '';
      return `<div class="nv-quoted">${e.moves.map(esc).join(' · ')}</div>`;
    }

    function prices(e) {
      const r = e.reaction;
      if (!r) return quoted(e);
      const rows = r.legs.map((l) => priceRow(l, false));
      if (r.benchmark) rows.push(priceRow(r.benchmark, true));
      return rows.join('');
    }

    function eventRow(e) {
      const r = e.reaction;
      const traded = r && r.session && r.session !== e.date ? `<span class="nv-traded">priced ${fmtDate(r.session)}</span>` : '';
      return `<article class="nv-row g${e.grade}">
        <div class="nv-when">${fmtDate(e.date)}${traded}</div>
        <div class="nv-event">
          <div class="nv-head">${e.pins && e.pins.length ? '<span class="nv-pin" title="From your brief highlights">★</span>' : ''}${esc(e.headline)}</div>
          ${e.why ? `<div class="nv-why">${esc(e.why)}</div>` : ''}
        </div>
        <div class="nv-prices">${prices(e)}</div>
      </article>`;
    }

    function setStatus(st) {
      const el = $('#nvStatus');
      const btn = $('#nvRebuild');
      const running = st && st.status === 'running';
      btn.disabled = running;
      if (running) {
        el.textContent = `rebuilding · ${st.stage || 'queued'}…`;
        el.className = 'nv-status running';
      } else if (st && st.status === 'failed') {
        el.textContent = `last rebuild failed: ${st.error || st.stage || ''}`;
        el.className = 'nv-status failed';
      } else {
        el.textContent = '';
        el.className = 'nv-status';
      }
      if (running && !state.poll) {
        state.poll = setInterval(load, 5000);
      } else if (!running && state.poll) {
        clearInterval(state.poll);
        state.poll = null;
      }
    }

    async function load() {
      try {
        const r = await fetch(API);
        const j = await r.json();
        const wasRunning = !!state.poll;
        setStatus(j.status);
        if (!state.payload || wasRunning || j.run !== state.run) {
          state.payload = j.data;
          state.run = j.run;
          render();
        }
      } catch (e) {
        $('#nvList').innerHTML = `<div class="nv-empty">Failed to load: ${esc(e.message)}</div>`;
      }
    }

    async function rebuild() {
      if (!confirm('Rebuild from all briefs? One Sonnet call, ~$0.31, ~4 min.')) return;
      const r = await fetch(API + '/generate', { method: 'POST' });
      const j = await r.json().catch(() => ({}));
      if (!r.ok && r.status !== 409) {
        alert(j.error || 'Failed to start rebuild');
        return;
      }
      setStatus({ status: 'running', stage: 'queued' });
    }

    function render() {
      root.querySelectorAll('#nvGrade .nv-chip').forEach((b) => b.classList.toggle('active', Number(b.dataset.val) === state.grade));
      const p = state.payload;
      const list = $('#nvList');
      if (!p) {
        $('#nvMeta').textContent = '';
        list.innerHTML = '<div class="nv-empty">Nothing yet. Rebuild, or run <code>python -m market_brief.narratives</code>.</div>';
        return;
      }
      const cost = p.cost_usd != null ? ` · $${Number(p.cost_usd).toFixed(2)}` : '';
      $('#nvMeta').textContent = `Last run ${fmtRun(p.generated_at)}${cost}`;

      const events = p.events
        .filter((e) => e.date && e.grade >= state.grade)
        .sort((a, b) => (b.date === a.date ? b.grade - a.grade : b.date.localeCompare(a.date)));
      if (!events.length) {
        list.innerHTML = '<div class="nv-empty">No events at this grade.</div>';
        return;
      }
      const weeks = [];
      events.forEach((e) => {
        const w = weekOf(e.date);
        if (!weeks.length || weeks[weeks.length - 1].w !== w) weeks.push({ w, events: [] });
        weeks[weeks.length - 1].events.push(e);
      });
      const head = `<div class="nv-cols"><span></span><span></span>
        <span class="nv-cols-px"><span>Ticker</span><span>Day 0</span><span>Next 3d</span></span></div>`;
      list.innerHTML = head + weeks.map((wk) => `
        <section class="nv-week">
          <div class="nv-week-label">Week of ${fmtDate(wk.w)}</div>
          ${wk.events.map(eventRow).join('')}
        </section>`).join('');
    }

    root.addEventListener('click', (ev) => {
      if (ev.target.closest('#nvRebuild')) rebuild();
      const g = ev.target.closest('#nvGrade .nv-chip');
      if (g) {
        state.grade = Number(g.dataset.val);
        localStorage.setItem('nvGrade', state.grade);
        render();
      }
    });
    load();
  }

  window.Narratives = { init };
})();
