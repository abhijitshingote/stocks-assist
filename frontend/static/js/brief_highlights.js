/* Brief highlights — shared desktop + mobile renderer for /brief-highlights, /m/brief-highlights.
 * Data: /api/frontend/brief-marks → app.brief_marks (no LLM). Brief dates newest first, marks in
 * brief order; each links back to the brief with ?date=&mark= so the viewer scrolls to it.
 * "+ Note" adds a note from an outside source (kind 'note') under the chosen date.
 */
(function () {
  'use strict';

  const API = '/api/frontend/brief-marks';

  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[c]));
  }

  const fmtDate = (d) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', {
    weekday: 'short', month: 'short', day: 'numeric', year: 'numeric', timeZone: 'UTC',
  });

  // Context with the first occurrence of the quote wrapped in <mark>.
  function contextHtml(m) {
    const ctx = esc(m.context);
    const q = esc(m.quote);
    const at = ctx.indexOf(q);
    return at < 0 ? ctx : `${ctx.slice(0, at)}<mark>${q}</mark>${ctx.slice(at + q.length)}`;
  }

  function init(opts) {
    const root = document.getElementById(opts.rootId);
    const mobile = !!opts.mobile;
    const state = { marks: null, kind: localStorage.getItem('bmKind') || 'all', q: '' };
    const $ = (sel) => root.querySelector(sel);
    const briefHref = (m) => `${mobile ? '/m' : ''}/market-brief?date=${m.date}&mark=${m.id}`;

    function noteRow(m) {
      const src = m.section || '';
      const srcHtml = /^https?:\/\//i.test(src)
        ? `<a class="bm-section" href="${esc(src)}" target="_blank" rel="noopener">${esc(src.replace(/^https?:\/\/(www\.)?/i, '').slice(0, 60))}</a>`
        : src ? `<span class="bm-section">${esc(src)}</span>` : '';
      return `<article class="bm-row note" data-id="${m.id}">
        <div class="bm-row-main">
          <div class="bm-quote">${esc(m.quote)}</div>
          <div class="bm-src"><span class="bm-badge note">NOTE</span>${srcHtml}</div>
        </div>
        <button type="button" class="bm-link bm-del" title="Remove note">Remove</button>
      </article>`;
    }

    function row(m) {
      if (m.kind === 'note') return noteRow(m);
      const badge = m.kind === 'losers' ? '<span class="bm-badge losers" title="R1D losers brief">L</span>' : '';
      const src = m.source === 'benzinga' ? '<span class="bm-badge" title="Benzinga brief">BZ</span>' : '';
      const hasCtx = m.context && m.context !== m.quote;
      return `<article class="bm-row" data-id="${m.id}">
        <div class="bm-row-main">
          <a class="bm-quote" href="${briefHref(m)}">${esc(m.quote)}</a>
          <div class="bm-src">${badge}${src}${m.section ? `<span class="bm-section">${esc(m.section)}</span>` : ''}${
            hasCtx ? '<button type="button" class="bm-link bm-ctx-toggle">context</button>' : ''}</div>
          ${hasCtx ? `<div class="bm-ctx" hidden>${contextHtml(m)}</div>` : ''}
        </div>
        <button type="button" class="bm-link bm-del" title="Remove highlight">Remove</button>
      </article>`;
    }

    function render() {
      root.querySelectorAll('#bmKind .bm-chip').forEach((b) => b.classList.toggle('active', b.dataset.val === state.kind));
      const list = $('#bmList');
      if (!state.marks) return;
      const q = state.q.toLowerCase();
      const marks = state.marks.filter((m) => (state.kind === 'all' || m.kind === state.kind)
        && (!q || `${m.quote} ${m.context} ${m.section || ''}`.toLowerCase().includes(q)));
      const dates = new Set(state.marks.map((m) => m.date));
      const n = (k, word) => `${k} ${word}${k === 1 ? '' : 's'}`;
      $('#bmMeta').textContent = `${n(state.marks.length, 'highlight')} · ${n(dates.size, 'brief date')}`;
      if (!marks.length) {
        list.innerHTML = state.marks.length
          ? '<div class="bm-empty">No highlights match.</div>'
          : `<div class="bm-empty">No highlights yet. Select text in <a href="${mobile ? '/m' : ''}/market-brief">Market Brief</a> and tap ★ Remember, or add a note.</div>`;
        return;
      }
      const groups = [];
      marks.forEach((m) => {
        if (!groups.length || groups[groups.length - 1].date !== m.date) groups.push({ date: m.date, marks: [] });
        groups[groups.length - 1].marks.push(m);
      });
      list.innerHTML = groups.map((g) => `
        <section class="bm-day">
          <a class="bm-day-label" href="${mobile ? '/m' : ''}/market-brief?date=${g.date}">${fmtDate(g.date)}<span>${g.marks.length}</span></a>
          ${g.marks.map(row).join('')}
        </section>`).join('');
    }

    async function load() {
      try {
        const r = await fetch(API);
        const j = await r.json();
        if (!r.ok) throw new Error(j.error || `HTTP ${r.status}`);
        state.marks = j.marks || [];
        render();
      } catch (e) {
        $('#bmList').innerHTML = `<div class="bm-empty">Failed to load: ${esc(e.message)}</div>`;
      }
    }

    async function remove(id) {
      if (!confirm('Remove this highlight?')) return;
      const r = await fetch(`${API}/${id}`, { method: 'DELETE' });
      if (!r.ok && r.status !== 404) {
        alert('Failed to remove highlight');
        return;
      }
      state.marks = state.marks.filter((m) => String(m.id) !== String(id));
      render();
    }

    const form = $('#bmNoteForm');
    const today = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/New_York' });

    function toggleForm(open) {
      form.hidden = !open;
      if (open) {
        form.date.value = form.date.value || today();
        form.text.focus();
      }
    }

    form.addEventListener('submit', async (ev) => {
      ev.preventDefault();
      const text = form.text.value.trim();
      if (!text || !form.date.value) return;
      const btn = form.querySelector('button[type="submit"]');
      btn.disabled = true;
      try {
        const r = await fetch(API, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            date: form.date.value, kind: 'note', source: 'external',
            marks: [{ pos: 0, section: form.source.value.trim(), context: text, quote: text }],
          }),
        });
        const j = await r.json().catch(() => ({}));
        if (!r.ok) throw new Error(j.error || `HTTP ${r.status}`);
        form.text.value = '';
        form.source.value = '';
        toggleForm(false);
        await load();
      } catch (e) {
        alert('Failed to save note: ' + e.message);
      } finally {
        btn.disabled = false;
      }
    });

    root.addEventListener('click', (ev) => {
      if (ev.target.closest('#bmAddNote')) {
        toggleForm(form.hidden);
        return;
      }
      if (ev.target.closest('#bmNoteCancel')) {
        toggleForm(false);
        return;
      }
      const k = ev.target.closest('#bmKind .bm-chip');
      if (k) {
        state.kind = k.dataset.val;
        localStorage.setItem('bmKind', state.kind);
        render();
        return;
      }
      const t = ev.target.closest('.bm-ctx-toggle');
      if (t) {
        const ctx = t.closest('.bm-row').querySelector('.bm-ctx');
        ctx.hidden = !ctx.hidden;
        t.classList.toggle('active', !ctx.hidden);
        return;
      }
      const d = ev.target.closest('.bm-del');
      if (d) remove(d.closest('.bm-row').dataset.id);
    });
    $('#bmSearch').addEventListener('input', (ev) => {
      state.q = ev.target.value.trim();
      render();
    });
    render();
    load();
  }

  window.BriefHighlights = { init };
})();
