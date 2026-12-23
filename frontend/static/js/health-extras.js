/* Library Health: score hero card above the report. */
(function () {
  const H = window.Hero;
  const content = document.getElementById('content');
  if (!H || !content) return;
  const wrap = document.createElement('div');
  wrap.className = 'sx-wrap';
  content.before(wrap);
  let userId = null, lib = null, issues = null, timer = null;

  function draw() {
    if (!lib || !lib.total) return;
    const badge = (n, ok, bad) => n ? { label: `⚠ ${H.num(n)} ${bad}`, cls: 'warn' } : { label: `✓ ${ok}`, cls: 'good' };
    wrap.innerHTML = H.card({
      cat: 'Library health', name: lib.matched_pct + '%',
      why: 'of your movies and shows have a provider ID (IMDb, TMDB or TVDB).',
      badges: [badge(lib.missing_posters, 'Posters Complete', 'Missing Posters'), badge(lib.missing_ids, 'All Matched', 'Missing IDs')],
      stats: [[H.num(lib.total), 'Total items'], [lib.matched_pct + '%', 'Matched'], [issues === null ? '—' : H.num(issues), 'Items in report']]
    });
    H.art(wrap, H.backdrops(lib.art));
  }

  async function report() {
    const id = userId;
    try {
      const r = await H.json('/api/library-health/' + id);
      if (id !== userId) return;
      issues = r.summary ? (r.summary.total_issues ?? null) : null;
      draw();
    } catch (e) { /* leave the figure blank */ }
  }

  async function load(id) {
    userId = id; lib = null; issues = null; wrap.innerHTML = '';
    report();
    try {
      const d = await H.json(`/api/highlights/${id}/library`);
      if (id !== userId) return;
      lib = d;
      draw();
    } catch (e) { wrap.innerHTML = ''; }
  }

  // A scan or a dismissal redraws the report, so re-read the issue count
  new MutationObserver(() => { clearTimeout(timer); timer = setTimeout(() => userId && report(), 800); })
    .observe(content, { childList: true, subtree: true });
  H.watchUser('userSelect', load);
})();
