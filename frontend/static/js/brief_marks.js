/* Brief highlights for /market-brief + /m/market-brief: select text → "★ Remember" → app.brief_marks.
 * One mark per block (heading, paragraph, bullet, table row): the selected quote + the block's text
 * (context) + its index in that brief (pos). Marks are re-applied whenever the viewer replaces the
 * content element's children; ?mark=<id> scrolls to that highlight once it is rendered.
 */
(function () {
  'use strict';

  const API = '/api/frontend/brief-marks';
  const BLOCKS = 'h1, h2, h3, h4, p, li, tr, .tldr-item, .topic-bullet, .callout-card, .watch-item';
  const SKIP = '.losers-brief-empty, .losers-run-progress, .brief-placeholder, .generate-prompt, .usage-info, .md-item-meta, .md-empty';
  const norm = (s) => String(s || '').replace(/\s+/g, ' ').trim();

  function blockText(el) {
    if (el.tagName === 'TR') return Array.from(el.cells).map((c) => norm(c.textContent)).join(' | ');
    return norm(el.textContent);
  }

  // Widen a quote cut mid-word ("OGL Q3 rev") to whole words ("GOOGL Q3 revenue").
  function toWords(text, quote) {
    let a = text.indexOf(quote);
    if (!quote || a < 0) return quote;
    let b = a + quote.length;
    const w = (c) => /[\p{L}\p{N}]/u.test(c || '');
    while (a > 0 && w(text[a - 1]) && w(text[a])) a--;
    while (b < text.length && w(text[b]) && w(text[b - 1])) b++;
    return text.slice(a, b);
  }

  const kindOf = (el) => (el.closest('.losers-brief-section') ? 'losers' : 'daily');

  // Blocks of one brief in document order, each with the nearest heading above it.
  function blocks(root, kind) {
    let section = '';
    const out = [];
    root.querySelectorAll(BLOCKS).forEach((el) => {
      if (kindOf(el) !== kind || el.closest(SKIP)) return;
      out.push({ el, section });
      if (/^H[1-4]$/.test(el.tagName)) section = norm(el.textContent);
    });
    return out;
  }

  // Whitespace-collapsed text of a block, with each char mapped back to [textNode, offset].
  function textIndex(block) {
    const walker = document.createTreeWalker(block, NodeFilter.SHOW_TEXT);
    let s = '';
    const map = [];
    let n;
    while ((n = walker.nextNode())) {
      const v = n.nodeValue;
      for (let i = 0; i < v.length; i++) {
        const ws = /\s/.test(v[i]);
        if (ws && (!s.length || s[s.length - 1] === ' ')) continue;
        s += ws ? ' ' : v[i];
        map.push([n, i]);
      }
    }
    return { s, map };
  }

  // Table-row quotes are stored per cell, joined by ' | ' (same as blockText).
  function highlightRow(tr, quote, id) {
    const cells = Array.from(tr.cells);
    let at = 0;
    let found = false;
    quote.split(' | ').forEach((part) => {
      const i = cells.findIndex((c, ci) => ci >= at && norm(c.textContent).includes(norm(part)));
      if (i < 0) return;
      found = highlight(cells[i], part, id) || found;
      at = i + 1;
    });
    return found;
  }

  function highlight(block, quote, id) {
    if (block.tagName === 'TR') return highlightRow(block, quote, id);
    const q = norm(quote);
    const { s, map } = textIndex(block);
    const at = q ? s.indexOf(q) : -1;
    if (at < 0) return false;
    const [startNode, startOff] = map[at];
    const [endNode, endOff] = map[at + q.length - 1];
    const nodes = [];
    let on = false;
    for (const [n] of map) {
      if (n === startNode) on = true;
      if (on && nodes[nodes.length - 1] !== n) nodes.push(n);
      if (n === endNode) break;
    }
    nodes.forEach((n) => {
      const s0 = n === startNode ? startOff : 0;
      const e0 = n === endNode ? endOff + 1 : n.nodeValue.length;
      if (e0 <= s0) return;
      let mid = n;
      if (s0 > 0) mid = n.splitText(s0);
      if (e0 - s0 < mid.nodeValue.length) mid.splitText(e0 - s0);
      if (!mid.nodeValue.trim() && /^(TR|TBODY|THEAD|TABLE)$/.test(mid.parentNode.nodeName)) return;
      const m = document.createElement('mark');
      m.className = 'bm-hl';
      m.dataset.markId = id;
      mid.parentNode.insertBefore(m, mid);
      m.appendChild(mid);
    });
    return true;
  }

  function clear(root) {
    root.querySelectorAll('mark.bm-hl').forEach((m) => {
      const p = m.parentNode;
      while (m.firstChild) p.insertBefore(m.firstChild, m);
      p.removeChild(m);
      p.normalize();
    });
  }

  // Same block index and text, else the same text anywhere, else any block containing the quote.
  function locate(list, m) {
    const at = list[m.pos];
    if (at && blockText(at.el) === m.context) return at.el;
    const same = list.find((b) => blockText(b.el) === m.context);
    if (same) return same.el;
    const q = norm(m.quote.split(' | ')[0]);
    const hit = list.find((b) => norm(b.el.textContent).includes(q));
    return hit ? hit.el : null;
  }

  /* root: element whose children the viewer replaces on each render.
   * getCtx(): {date, source, losers_source} of the brief currently shown (null while nothing is). */
  function attach(root, getCtx) {
    const state = { date: null, marks: [], pending: null, anchor: null, onPop: null };
    let focusId = new URLSearchParams(location.search).get('mark');
    const pop = document.createElement('div');
    pop.className = 'bm-pop';
    pop.hidden = true;
    document.body.appendChild(pop);

    const ctx = () => getCtx() || {};
    const sourceFor = (kind, c) => (kind === 'losers' ? c.losers_source : c.source);

    function apply() {
      const c = ctx();
      if (!state.pending) hidePop();
      clear(root);
      const lists = {};
      state.marks.forEach((m) => {
        if (m.date !== c.date || m.source !== sourceFor(m.kind, c)) return;
        const list = lists[m.kind] || (lists[m.kind] = blocks(root, m.kind));
        const el = locate(list, m);
        if (el) highlight(el, m.quote, m.id);
      });
      if (focusId) {
        const el = root.querySelector(`mark.bm-hl[data-mark-id="${CSS.escape(focusId)}"]`);
        if (el) {
          focusId = null;
          el.scrollIntoView({ block: 'center' });
          root.querySelectorAll(`mark.bm-hl[data-mark-id="${el.dataset.markId}"]`).forEach((x) => x.classList.add('bm-flash'));
        }
      }
    }

    async function load() {
      const c = ctx();
      if (!c.date) return;
      if (c.date !== state.date) {
        state.date = c.date;
        state.marks = [];
        try {
          const r = await fetch(`${API}?date=${encodeURIComponent(c.date)}`);
          const j = await r.json();
          if (state.date !== c.date) return;
          state.marks = j.marks || [];
        } catch (e) {
          console.warn('brief marks load failed', e);
        }
      }
      apply();
    }

    function selectionItems() {
      const sel = window.getSelection();
      if (!sel || sel.isCollapsed || !sel.rangeCount) return null;
      const range = sel.getRangeAt(0);
      if (!root.contains(range.commonAncestorContainer)) return null;
      const c = ctx();
      if (!c.date) return null;
      const items = [];
      ['daily', 'losers'].forEach((kind) => {
        const source = sourceFor(kind, c);
        if (!source) return;
        blocks(root, kind).forEach((b, pos) => {
          if (!range.intersectsNode(b.el)) return;
          const parts = b.el.tagName === 'TR' ? Array.from(b.el.cells) : [b.el];
          const quote = parts.map((el) => {
            if (!range.intersectsNode(el)) return '';
            const sub = document.createRange();
            sub.selectNodeContents(el);
            if (el.contains(range.startContainer)) sub.setStart(range.startContainer, range.startOffset);
            if (el.contains(range.endContainer)) sub.setEnd(range.endContainer, range.endOffset);
            return toWords(norm(el.textContent), norm(sub.toString()));
          }).filter(Boolean).join(' | ');
          if (quote) items.push({ kind, source, pos, section: b.section, context: blockText(b.el), quote });
        });
      });
      return items.length ? { range: range.cloneRange(), items } : null;
    }

    function place() {
      const r = state.anchor && state.anchor();
      if (!r) return hidePop();
      const w = pop.offsetWidth;
      const h = pop.offsetHeight;
      pop.style.left = Math.max(6, Math.min(window.innerWidth - w - 6, r.left + r.width / 2 - w / 2)) + 'px';
      pop.style.top = (r.bottom + 8 + h > window.innerHeight ? r.top - h - 8 : r.bottom + 8) + 'px';
    }

    function showPop(html, anchor, onPop) {
      pop.innerHTML = html;
      pop.hidden = false;
      state.anchor = anchor;
      state.onPop = onPop;
      place();
    }

    function hidePop() {
      pop.hidden = true;
      state.pending = null;
      state.anchor = null;
      state.onPop = null;
    }

    async function save(items) {
      const c = ctx();
      const groups = {};
      items.forEach((it) => {
        const k = it.kind + '|' + it.source;
        (groups[k] = groups[k] || { kind: it.kind, source: it.source, marks: [] }).marks.push(it);
      });
      for (const g of Object.values(groups)) {
        const r = await fetch(API, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ date: c.date, kind: g.kind, source: g.source, marks: g.marks }),
        });
        const j = await r.json().catch(() => ({}));
        if (!r.ok) {
          alert(j.error || 'Failed to save highlight');
          return;
        }
        if (state.date === c.date) state.marks.push(...(j.marks || []));
      }
      window.getSelection().removeAllRanges();
      apply();
    }

    async function remove(id) {
      const r = await fetch(`${API}/${id}`, { method: 'DELETE' });
      if (!r.ok && r.status !== 404) {
        alert('Failed to remove highlight');
        return;
      }
      state.marks = state.marks.filter((m) => String(m.id) !== String(id));
      apply();
    }

    let selTimer = null;
    document.addEventListener('selectionchange', () => {
      clearTimeout(selTimer);
      selTimer = setTimeout(() => {
        const found = selectionItems();
        if (found) {
          state.pending = found.items;
          showPop('<button type="button" class="bm-pop-btn">★ Remember</button>', () => found.range.getBoundingClientRect(),
            () => save(found.items));
        } else if (state.pending) {
          hidePop();
        }
      }, 200);
    });

    root.addEventListener('click', (ev) => {
      const m = ev.target.closest('mark.bm-hl');
      if (!m) return;
      const sel = window.getSelection();
      if (sel && !sel.isCollapsed) return;
      const id = m.dataset.markId;
      showPop('<button type="button" class="bm-pop-btn remove">Remove highlight</button>', () => m.getBoundingClientRect(),
        () => remove(id));
    });

    // Keep the page selection while pressing the button (desktop); act on click.
    pop.addEventListener('mousedown', (ev) => ev.preventDefault());
    pop.addEventListener('click', (ev) => {
      if (!ev.target.closest('.bm-pop-btn') || !state.onPop) return;
      const fn = state.onPop;
      hidePop();
      fn();
    });
    document.addEventListener('mousedown', (ev) => {
      if (!pop.hidden && !pop.contains(ev.target) && !ev.target.closest('mark.bm-hl') && !state.pending) hidePop();
    });
    window.addEventListener('scroll', () => { if (!pop.hidden) place(); }, { capture: true, passive: true });
    window.addEventListener('resize', () => { if (!pop.hidden) place(); });

    new MutationObserver(load).observe(root, { childList: true });
    load();
  }

  window.BriefMarks = { attach };
})();
