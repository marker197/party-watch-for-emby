/* Predictions: cycling hero card + page backdrop. */
(function () {
  const H = window.Hero;
  const container = document.querySelector('.container');
  if (!H || !container) return;
  const wrap = document.createElement('div');
  wrap.className = 'sx-wrap';
  container.prepend(wrap);
  let userId = null;

  /* ── page-level blurred backdrop (like history page) ── */
  (async function pageBg() {
    try {
      const bg = document.getElementById('bgBackdrop');
      if (!bg) return;
      const r = await H.json('/api/library/random-backdrop');
      if (r && r.emby_id) {
        const url = H.emby(r.emby_id, 'Backdrop', 1920);
        const img = new Image();
        img.onload = () => { bg.style.backgroundImage = 'url("' + url + '")'; bg.classList.add('loaded'); };
        img.src = url;
      }
    } catch (e) { /* silent */ }
  })();

  async function load(id) {
    userId = id;
    try {
      const [preds, model] = await Promise.all([
        H.json(`/ml/predictions/${id}?limit=100`),
        H.json(`/ml/model/${id}`)
      ]);
      if (id !== userId) return;
      if (!preds.length && (!model || model.status === 'no_model')) {
        wrap.innerHTML = H.card({
          cat: 'Predictions', name: 'No Model Yet',
          why: 'Train the model on your Simkl ratings to get personalised predictions.',
          stats: []
        });
        return;
      }

      /* ── build shared badges + stats (unchanged across cycles) ── */
      const badges = [];
      const high = preds.filter(p => (p.confidence || 0) >= 0.8).length;
      if (high >= 10) badges.push('🎯 ' + H.num(high) + ' High-confidence picks');
      if (model.mae != null && model.mae <= 1) badges.push('⚡ Tight predictions');
      if ((model.training_samples || 0) >= 100) badges.push('📚 100+ training samples');
      const movies = preds.filter(p => p.item_type === 'movie').length;
      const shows = preds.filter(p => p.item_type === 'show').length;
      if (movies && shows) badges.push('🎬 ' + movies + ' movies · ' + shows + ' shows');

      function fmtTrained(iso) {
        if (!iso) return '—';
        const d = new Date(iso);
        const diff = Date.now() - d.getTime();
        const mins = Math.floor(diff / 60000);
        if (mins < 60) return mins + 'm ago';
        const hrs = Math.floor(mins / 60);
        if (hrs < 24) return hrs + 'h ago';
        const days = Math.floor(hrs / 24);
        if (days < 30) return days + 'd ago';
        return d.toLocaleDateString(undefined, { day: 'numeric', month: 'short' });
      }

      const stats = [
        [H.num(preds.length), 'Predictions'],
        [model.mae != null ? '±' + model.mae.toFixed(1) : '—', 'Avg error'],
        [H.num(model.training_samples || 0), 'Trained on'],
        [fmtTrained(model.trained_at), 'Last trained']
      ];

      /* ── hero cycling: rotate top predictions with matched backdrops ── */
      const pool = preds.filter(p => p.emby_item_id).slice(0, 8);
      let idx = 0;

      function renderHero(item) {
        wrap.innerHTML = H.card({
          cat: 'Top prediction',
          name: item ? H.esc(item.title) : 'No predictions',
          why: item
            ? `Predicted <b>${item.predicted_rating.toFixed(1)}/10</b> with <b>${confLabel(item.confidence)}</b> confidence.`
            : 'Train your model to unlock predictions.',
          badges: badges,
          stats: stats
        });
        /* set backdrop to match THIS prediction */
        if (item && item.emby_item_id) {
          H.art(wrap, [H.emby(item.emby_item_id, 'Backdrop', 1920)]);
        }
      }

      /* show first immediately */
      renderHero(pool[0] || preds[0]);

      /* cycle every 8s if more than one item */
      if (pool.length > 1) {
        setInterval(() => {
          idx = (idx + 1) % pool.length;
          renderHero(pool[idx]);
        }, 8000);
      }

      /* expose data to main page script */
      window._predData = preds;
      window._modelData = model;
      window.dispatchEvent(new Event('pred-hero-ready'));
    } catch (e) { wrap.innerHTML = ''; }
  }

  function confLabel(c) {
    if (c >= 0.8) return 'high';
    if (c >= 0.5) return 'medium';
    return 'low';
  }

  /* Use #userSelect if present, otherwise fall back to SuiteUser.resolve() */
  const sel = document.getElementById('userSelect');
  if (sel) {
    H.watchUser('userSelect', load);
  } else if (window.SuiteUser) {
    SuiteUser.resolve().then(id => { if (id) load(String(id)); });
  }
})();
