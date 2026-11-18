/* What moved markets — shared desktop + mobile renderer for /narratives, /m/narratives.
 * Data: /api/frontend/narratives → app.pipeline_runs (narratives/<run>, events.json)
 */
(function () {
  'use strict';

  const API = '/api/frontend/narratives';
  const GRADES = { 3: 'major', 2: 'notable', 1: 'minor' };
  // Measured reaction (events.json `reaction.verdict`): did the day-0 repricing stick?
  const VERDICTS = {
    held: { badge: 'held', label: 'held', group: 'stuck' },
    extended: { badge: 'ext', label: 'extended', group: 'stuck' },
    faded: { badge: 'fade', label: 'faded', group: 'faded' },
    reversed: { badge: 'rev', label: 'reversed', group: 'faded' },
    delayed: { badge: 'late', label: 'delayed', group: 'quiet' },
    muted: { badge: 'flat', label: 'flat', group: 'quiet' },
    pending: { badge: '…', label: 'pending', group: 'quiet' },
    unmeasured: { badge: 'n/a', label: 'no price', group: 'quiet' },
  };

  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[c]));
  }

  const fmtDate = (d) => (d
    ? new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' })
    : '');
  const fmtRun = (d) => (d
    ? new Date(d).toLocaleString('en-US', {
      month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit',
    })
    : 'unknown');

  function init(opts) {
    const root = document.getElementById(opts.rootId);
    const mobile = !!opts.mobile;
    const state = {
      payload: null,
      run: null,
      poll: null,
      grade: Number(localStorage.getItem('nvGrade')) || 1,
      react: localStorage.getItem('nvReact') || 'all',
    };
    const $ = (sel) => root.querySelector(sel);
    const href = (s) => `${mobile ? '/m' : ''}/stock/${encodeURIComponent(s)}`;

    const pct = (v) => `${v > 0 ? '+' : ''}${Number(v).toFixed(1)}%`;

    function chip(m) {
      const sym = m.split(/\s+/)[0];
      const cls = /\+\d/.test(m) ? 'up' : /[-−]\d/.test(m) ? 'down' : '';
      const body = esc(m);
      return /^[A-Z][A-Z.\-]{0,6}$/.test(sym)
        ? `<a class="nv-mv ${cls}" href="${href(sym)}">${body}</a>`
        : `<span class="nv-mv ${cls}">${body}</span>`;
    }

    // Measured legs (day 0 → next 3 sessions) replace the brief-quoted move when we have them.
    function legChip(leg) {
      const cls = leg.day0_pct > 0 ? 'up' : leg.day0_pct < 0 ? 'down' : '';
      const fwd = leg.fwd_pct == null ? '' : ` \u2192 ${pct(leg.fwd_pct)}`;
      const body = `${esc(leg.sym)} ${pct(leg.day0_pct)}${fwd}`;
      return `<a class="nv-mv ${cls}" href="${href(leg.sym)}">${body}</a>`;
    }

    function moves(e) {
      const legs = (e.reaction && e.reaction.legs) || [];
      if (legs.length) return `<div class="nv-mvs">${legs.map(legChip).join('')}</div>`;
      return e.moves && e.moves.length ? `<div class="nv-mvs">${e.moves.map(chip).join('')}</div>` : '';
    }

    function verdict(e) {
      const r = e.reaction || {};
      const v = VERDICTS[r.verdict];
      if (!v) return '';
      const dir = r.day0_pct > 0 ? 'up' : r.day0_pct < 0 ? 'down' : '';
      return `<i class="nv-rx ${v.group} ${dir}">${v.badge}</i>`;
    }

    // Follow-through only: day 0 is the move the brief already quoted, and node width is tight.
    // CSS shows this on major nodes; the full pair is in the tooltip and the leg chips.
    function numbers(e) {
      const r = e.reaction || {};
      if (r.fwd_pct == null) return '';
      const v = Math.round(r.fwd_pct);
      return `<span class="nv-num">${v > 0 ? '+' : ''}${v}%</span>`;
    }

    function detail(e) {
      const r = e.reaction || {};
      const v = VERDICTS[r.verdict];
      if (!v) return '';
      const bits = [`${v.label}`];
      if (r.day0_pct != null) bits.push(`day 0 ${pct(r.day0_pct)} (${r.day0_sigma}\u03C3)`);
      if (r.fwd_pct != null) bits.push(`next 3 sessions ${pct(r.fwd_pct)} (${r.fwd_sigma}\u03C3)`);
      if (r.benchmark) bits.push(`excess vs ${r.benchmark}`);
      if (r.scope === 'market') bits.push('no ticker named, measured on the market');
      if (r.split) bits.push('legs moved opposite ways');
      if (r.anchor) bits.push(`anchored ${r.anchor}${r.anchor_lag ? ` (${r.anchor_lag > 0 ? '+' : ''}${r.anchor_lag} session)` : ''}`);
      return ` — ${bits.join('; ')}`;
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
        $('#nvGraph').innerHTML = `<div class="nv-empty">Failed to load: ${esc(e.message)}</div>`;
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
      root.querySelectorAll('#nvReact .nv-chip').forEach((b) => b.classList.toggle('active', b.dataset.val === state.react));
      const p = state.payload;
      if (!p) {
        $('#nvMeta').textContent = '';
        $('#nvGraph').innerHTML = '<div class="nv-empty">Nothing yet. Rebuild, or run <code>python -m market_brief.narratives</code>.</div>';
        return;
      }
      const w = p.window;
      const cost = p.cost_usd != null ? ` · $${Number(p.cost_usd).toFixed(2)}` : '';
      $('#nvMeta').textContent = `Last run ${fmtRun(p.generated_at)}${cost}`;

      const group = (e) => ((VERDICTS[e.reaction && e.reaction.verdict] || {}).group || 'quiet');
      const events = p.events.filter((e) => e.date && e.grade >= state.grade
        && (state.react === 'all' || group(e) === state.react));
      if (!events.length) {
        $('#nvGraph').innerHTML = '<div class="nv-empty">No events at this grade and reaction.</div>';
        return;
      }
      const node = (e) => `
        <article class="nv-node g${e.grade} rx-${group(e)}" title="${esc(e.why || e.headline)}${esc(detail(e))}">
          <span class="nv-node-date">${fmtDate(e.date)}${verdict(e)}${numbers(e)}</span>
          <span class="nv-node-head">${esc(e.headline)}</span>
          ${moves(e)}
        </article>`;
      const graph = $('#nvGraph');
      graph.className = `nv-graph grade-${state.grade}`;
      graph.innerHTML = [3, 2, 1].map((grade) => {
        const lane = events.filter((e) => e.grade === grade);
        if (!lane.length) return '';
        return `<section class="nv-lane g${grade}">
          <div class="nv-lane-label">${GRADES[grade]}</div>
          <div class="nv-nodes">${lane.map(node).join('')}</div>
        </section>`;
      }).join('');
    }

    root.addEventListener('click', (ev) => {
      if (ev.target.closest('#nvRebuild')) rebuild();
      const g = ev.target.closest('#nvGrade .nv-chip');
      if (g) {
        state.grade = Number(g.dataset.val);
        localStorage.setItem('nvGrade', state.grade);
        render();
      }
      const rx = ev.target.closest('#nvReact .nv-chip');
      if (rx) {
        state.react = rx.dataset.val;
        localStorage.setItem('nvReact', state.react);
        render();
      }
    });
    load();
  }

  window.Narratives = { init };
})();
