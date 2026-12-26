/* Dashboard: welcome card, now-playing indicator, and Smart Queue strip. */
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
  let npTimer = null;

  const greeting = () => {
    const h = new Date().getHours();
    return h >= 5 && h < 12 ? 'Morning' : h >= 12 && h < 18 ? 'Afternoon' : 'Evening';
  };
  const userName = () => {
    const s = document.getElementById('userSelect');
    const opt = s.options[s.selectedIndex];
    // Prefer the display name set in settings, fall back to dropdown text
    return opt?.dataset.displayName || (opt?.textContent || '').replace('✓', '').trim();
  };
  const inDays = d => d === 0 ? 'Today' : d === 1 ? 'Tomorrow' : `In ${d} days`;

  /* ── Now Playing ── */
  function nowPlayingHtml(np) {
    if (!np || !np.length) return '';
    const p = np[0]; // show first active session
    const title = p.series_name ? H.esc(p.series_name) : H.esc(p.item_name);
    const sub = H.esc(p.user_name) + ' · ' + H.esc(p.device_name);
    const poster = p.item_id ? H.emby(p.item_id, 'Primary', 96) : '';
    const state = p.is_paused ? 'Paused' : 'Now playing';
    const dotColor = p.is_paused ? '#D29922' : '#4ade80';
    return '<div class="sx-np">'
      + (poster
        ? '<img src="' + poster + '" alt="" style="width:34px;height:48px;border-radius:4px;object-fit:cover;flex-shrink:0">'
        : '<div style="width:34px;height:48px;border-radius:4px;background:rgba(255,255,255,.08);flex-shrink:0;display:flex;align-items:center;justify-content:center"><i class="ti ti-player-play" style="font-size:16px;color:rgba(255,255,255,.5)"></i></div>')
      + '<div style="display:flex;flex-direction:column;gap:1px;min-width:0">'
      + '<div style="display:flex;align-items:center;gap:5px">'
      + '<span class="sx-np-dot" style="background:' + dotColor + '"></span>'
      + '<span style="font-size:.7rem;font-weight:600;color:' + dotColor + ';text-transform:uppercase;letter-spacing:.03em">' + state + '</span>'
      + '</div>'
      + '<span style="font-size:.82rem;font-weight:600;color:#fff;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:180px">' + title + '</span>'
      + '<span style="font-size:.72rem;color:rgba(255,255,255,.5)">' + sub + '</span>'
      + '</div></div>';
  }

  async function pollNowPlaying() {
    try {
      const r = await H.json('/api/emby/now-playing');
      const slot = wrap.querySelector('.sx-np-slot');
      if (slot) slot.innerHTML = nowPlayingHtml(r.playing);
    } catch (e) { /* silent */ }
  }

  /* ── Queue strip with hide/show toggle ── */
  function queueStrip(q) {
    if (!q.items.length) return '';
    const top = Math.max(1, ...q.items.map(i => i.score || 0));
    return '<div class="sx-card"><div class="sx-h" style="display:flex;justify-content:space-between;align-items:center">'
      + '<span>Up next in your Smart Queue</span>'
      + '<button class="sx-toggle-btn" onclick="(function(b){var c=b.closest(\'.sx-card\').querySelector(\'.sx-strip\');if(c.style.maxHeight===\'0px\'){c.style.maxHeight=c.scrollHeight+\'px\';c.style.opacity=\'1\';b.textContent=\'Hide\'}else{c.style.maxHeight=\'0px\';c.style.opacity=\'0\';b.textContent=\'Show\'}})(this)">Show</button>'
      + '</div><div class="sx-strip" style="max-height:0px;opacity:0;overflow:hidden;transition:max-height .3s ease,opacity .3s ease">' + q.items.map(i => {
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
    }).join('') + '</div></div>';
  }

  async function load(id) {
    userId = id;
    if (npTimer) { clearInterval(npTimer); npTimer = null; }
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

    // Inject Now Playing slot into stats row
    const statsRow = wrap.querySelector('.sx-stats');
    if (statsRow) {
      const slot = document.createElement('div');
      slot.className = 'sx-np-slot';
      slot.style.marginLeft = 'auto';
      statsRow.appendChild(slot);
      pollNowPlaying();
      npTimer = setInterval(pollNowPlaying, 15000);
    }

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
