/* Dashboard: welcome card and a strip of the top Smart Queue items. */
(function () {
  const H = window.Hero;
  const anchor = document.querySelector('.user-selector');
  if (!H || !anchor) return;
  const wrap = document.createElement('div');
  wrap.className = 'sx-wrap';
  anchor.after(wrap);

  // Same colours as the source tags in the queue table
  const COLOURS = { watchlist: '#7B68EE', trending: '#D29922', recommended: '#4AAD6E', calendar: '#7B8CDE', friend: '#e0689f', mdb_upnext: '#2FC6D6' };
  const LABELS = { mdb_upnext: 'MDB up next' };
  let userId = null;

  const greeting = () => {
    const h = new Date().getHours();
    return h >= 5 && h < 12 ? 'Morning' : h >= 12 && h < 18 ? 'Afternoon' : 'Evening';
  };
  const userName = () => {
    const s = document.getElementById('userSelect');
    return (s.options[s.selectedIndex]?.textContent || '').replace('✓', '').trim();
  };
  const inDays = d => d === 0 ? 'Today' : d === 1 ? 'Tomorrow' : `In ${d} days`;

  function queueStrip(q) {
    if (!q.items.length) return '';
    const top = Math.max(1, ...q.items.map(i => i.score || 0));
    return `<div class="sx-card"><div class="sx-h">Up next in your Smart Queue</div><div class="sx-strip">${q.items.map(i => {
      const colour = COLOURS[i.source] || '#7D8590';
      const label = LABELS[i.source] || String(i.source || '').replace(/_/g, ' ');
      return H.tile({
        id: i.emby_id, title: i.title,
        href: H.itemLink(i.imdb_id, i.tmdb_id, i.type === 'movie' ? 'movie' : 'show'),
        sub: i.emby_id ? (i.year || '') : 'Not in library',
        extra: `<div style="color:${colour};font-weight:700;font-size:.7rem;white-space:nowrap">${H.esc(label)}</div>
          <div title="Queue score ${H.esc(Math.round((i.score || 0) * 100) / 100)}" style="height:4px;border-radius:4px;background:rgba(125,133,144,.25);margin-top:4px">
          <div style="height:4px;border-radius:4px;width:${Math.max(4, (i.score || 0) / top * 100)}%;background:${colour}"></div></div>`
      });
    }).join('')}</div></div>`;
  }

  async function load(id) {
    userId = id;
    const safe = p => p.catch(() => null);
    const [hist, queue, unrated] = await Promise.all([
      safe(H.json(`/api/highlights/${id}/history?tz=${H.tz()}`)),
      safe(H.json(`/api/highlights/${id}/queue`)),
      safe(H.json(`/api/ratings/unrated/${id}?limit=20`)),
    ]);
    if (id !== userId) return;
    const week = hist?.periods.week;
    const total = week ? week.episodes + week.movies : null;
    const unratedList = Array.isArray(unrated) ? unrated : unrated?.items;
    const unratedText = !unratedList ? '—' : unratedList.length >= 20 ? '20+' : String(unratedList.length);

    wrap.innerHTML = H.card({
      cat: 'Welcome back', name: `${greeting()}, ${userName()}`,
      why: total === null ? '' : total ? `You've watched <b>${H.num(total)}</b> thing${total === 1 ? '' : 's'} this week.` : 'Nothing watched yet this week.',
      stats: [[queue ? H.num(queue.count) : '—', 'In your queue'], [unratedText, 'Waiting for a rating'], ['…', 'Next airing']]
    }) + (queue ? queueStrip(queue) : '');
    H.art(wrap, H.backdrops(hist ? (week.art.length ? week.art : hist.fallback_art) : []));

    // Slowest source, so it fills in after the card is already on screen
    const airing = await safe(H.json(`/api/highlights/${id}/next-airing`));
    if (id !== userId) return;
    const stat = wrap.querySelectorAll('.sx-stat')[2];
    if (!stat) return;
    const n = airing?.next;
    stat.querySelector('b').textContent = n ? inDays(n.days_until_air) : '—';
    stat.querySelector('span').textContent = n
      ? `${n.title}${n.season != null && n.episode != null ? ` S${n.season}E${n.episode}` : ''}` : 'Next airing';
  }
  H.watchUser('userSelect', load);
})();
