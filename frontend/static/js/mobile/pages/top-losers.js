(function () {
  'use strict';
  const U = window.MobileUtil;

  const params = new URLSearchParams(location.search);
  let period = ['1', '5', '20'].includes(params.get('period')) ? params.get('period') : '1';
  let asofDate = params.get('date') || '';
  let meta = {};

  function syncUrl() {
    const q = new URLSearchParams();
    if (asofDate && asofDate !== meta.latest) q.set('date', asofDate);
    if (period !== '1') q.set('period', period);
    const qs = q.toString();
    history.replaceState(history.state, '', location.pathname + (qs ? '?' + qs : ''));
  }

  function paintControls() {
    document.querySelectorAll('[data-period]').forEach(b => b.classList.toggle('active', b.dataset.period === period));
    const dateEl = document.getElementById('tlDate');
    if (!dateEl) return;
    dateEl.value = meta.asof || '';
    if (meta.first) dateEl.min = meta.first;
    if (meta.latest) dateEl.max = meta.latest;
    document.getElementById('tlPrev').disabled = !meta.prev;
    document.getElementById('tlNext').disabled = !meta.next;
    document.getElementById('tlLatest').classList.toggle('active', !!meta.asof && meta.asof === meta.latest);
  }

  window.MobileScreener.init({
    pageTitle: 'Top Losers',
    pageLabel: 'Losers',
    fetchStocks: cap => {
      const q = new URLSearchParams({ period });
      if (asofDate) q.set('date', asofDate);
      return fetch('/api/frontend/top-losers/' + cap + '?' + q)
        .then(r => r.json())
        .then(data => {
          if (!data || data.error) return [];
          meta = data;
          asofDate = data.asof || asofDate;
          paintControls();
          syncUrl();
          return data.stocks || [];
        });
    },
    sortStocks: stocks => {
      const k = 'dr_' + period;
      return [...stocks].sort((a, b) => {
        const av = a[k], bv = b[k];
        if (av == null) return 1;
        if (bv == null) return -1;
        return av - bv;
      });
    },
    listValueFn: s => U.fmtRet(s['dr_' + period]),
    listValueClsFn: s => (s['dr_' + period] != null ? U.retCls(s['dr_' + period]) : ''),
    listMetaFn: s => (s.ret_since != null ? 'since ' + U.fmtRet(s.ret_since) : ''),
    subtitleFn: () => (meta.asof ? period + 'D · ' + meta.asof + (meta.asof === meta.latest ? '' : ' (hist)') : ''),
    extraFilterHtml:
      '<div class="strip recency-strip" role="group" aria-label="As-of session">' +
      '<span class="strip-label">Date</span>' +
      '<button type="button" class="pill recency-pill" id="tlPrev" aria-label="Previous session">‹</button>' +
      '<input type="date" class="pill" id="tlDate" style="color-scheme: dark;">' +
      '<button type="button" class="pill recency-pill" id="tlNext" aria-label="Next session">›</button>' +
      '<button type="button" class="pill recency-pill" id="tlLatest">Latest</button>' +
      '</div>' +
      '<div class="strip recency-strip" role="tablist" aria-label="Return period">' +
      '<span class="strip-label">Ret</span>' +
      '<button type="button" class="pill recency-pill" data-period="1">1D</button>' +
      '<button type="button" class="pill recency-pill" data-period="5">5D</button>' +
      '<button type="button" class="pill recency-pill" data-period="20">20D</button>' +
      '</div>',
    onSetup: app => {
      paintControls();
      const go = d => { asofDate = d || ''; app.loadData(app.currentCap); };
      document.getElementById('tlPrev').addEventListener('click', () => meta.prev && go(meta.prev));
      document.getElementById('tlNext').addEventListener('click', () => meta.next && go(meta.next));
      document.getElementById('tlLatest').addEventListener('click', () => go(meta.latest));
      document.getElementById('tlDate').addEventListener('change', e => e.target.value && go(e.target.value));
      document.querySelectorAll('[data-period]').forEach(btn => {
        btn.addEventListener('click', () => {
          if (btn.dataset.period === period) return;
          period = btn.dataset.period;
          paintControls();
          app.loadData(app.currentCap);
        });
      });
    },
  });
})();
