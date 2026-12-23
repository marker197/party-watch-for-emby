/* Rewatch: most-rewatched hero card. */
(function () {
  const H = window.Hero;
  const anchor = document.getElementById('filterBar');
  if (!H || !anchor) return;
  const wrap = document.createElement('div');
  wrap.className = 'sx-wrap';
  anchor.before(wrap);
  let userId = null;

  async function load(id) {
    userId = id;
    try {
      const d = await H.json(`/api/highlights/${id}/rewatch`);
      if (id !== userId) return;
      const c = d.champion;
      if (!c) { wrap.innerHTML = ''; return; }
      wrap.innerHTML = H.card({
        cat: 'Most rewatched', name: c.title,
        why: `<b>${H.num(c.count)}</b> repeat ${c.tv ? 'episode plays' : 'viewing' + (c.count === 1 ? '' : 's')}.`,
        badges: d.badges,
        stats: [[H.num(d.total), 'Total rewatches'], [H.num(d.titles), 'Titles rewatched'], [d.rate + '%', 'Rewatch rate']]
      });
      H.art(wrap, c.emby_id ? [H.emby(c.emby_id, 'Backdrop', 1920)] : H.backdrops(d.fallback_art));
    } catch (e) { wrap.innerHTML = ''; }
  }
  H.watchUser('userSelect', load);
})();
