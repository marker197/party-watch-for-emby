/* Filmography: actor hero card and a career map by release year. */
(function () {
  const H = window.Hero;
  if (!H) return;
  const ROLES = { Acting: 'Actor', Directing: 'Director', Writing: 'Writer', Production: 'Producer' };
  const STATES = [
    ['seen', '#4AAD6E', 'In library, watched'],
    ['unseen', '#7B68EE', 'In library, not watched'],
    ['away', '#5B9BFF', 'Watched, not in library'],
    ['missing', 'rgba(125,133,144,.35)', 'Not in library'],
  ];
  const stateOf = w => w.in_library ? (w.watched ? 'seen' : 'unseen') : (w.watched ? 'away' : 'missing');

  function career(works) {
    const years = {};
    works.forEach(w => {
      const y = parseInt((w.release_date || '').slice(0, 4), 10);
      if (y) (years[y] = years[y] || []).push(w);
    });
    const keys = Object.keys(years).map(Number);
    if (!keys.length) return '';
    const columns = [];
    for (let y = Math.min(...keys); y <= Math.max(...keys); y++) {
      const cells = (years[y] || []).map(w => {
        const colour = STATES.find(s => s[0] === stateOf(w))[1];
        const type = w.media_type === 'tv' ? 'show' : 'movie';
        const href = H.itemLink(w.imdb_id, w.id, type);
        return `<a href="${H.esc(href)}" title="${H.esc((w.title || w.name || '') + ' (' + y + ')')}" style="display:block;width:13px;height:13px;border-radius:3px;background:${colour}"></a>`;
      }).join('');
      columns.push(`<div style="display:flex;flex-direction:column;align-items:center;gap:3px;justify-content:flex-end;min-width:13px">
        ${cells}<div class="sx-dim" style="font-size:.6rem;height:28px;writing-mode:vertical-rl">${y % 5 === 0 || y === Math.min(...keys) ? y : ''}</div></div>`);
    }
    return `<div class="sx-card"><div class="sx-h">Career by release year</div>
      <div class="sx-strip career" style="gap:3px;align-items:flex-end">${columns.join('')}</div>
      <div style="display:flex;flex-wrap:wrap;gap:14px;margin-top:8px">${STATES.map(([, c, l]) =>
        `<span class="sx-dim"><i style="display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:5px;background:${c}"></i>${l}</span>`).join('')}</div></div>`;
  }

  window.FilmHero = {
    render(data, watchlisted, coverage) {
      const results = document.getElementById('results');
      const header = results && results.querySelector('.person-header');
      if (!header) return;
      const p = data.person;
      const stats = [[H.num(data.in_library), 'In library'], [H.num(data.watched || 0), 'Watched'], [H.num(data.total), 'Total credits'], [coverage + '%', 'Coverage']];
      if (watchlisted) stats.push([H.num(watchlisted), 'Watchlisted']);
      const wrap = document.createElement('div');
      wrap.className = 'sx-wrap';
      wrap.innerHTML = H.card({ cat: ROLES[p.known_for] || p.known_for || 'Filmography', name: p.name,
        photo: p.profile_path ? '/api/tmdb/image/w185' + p.profile_path : '', stats }) + career(data.works || []);
      header.before(wrap);
      // The hero carries the same figures, so the old header and tiles are hidden
      header.style.display = 'none';
      const tiles = results.querySelector('.stats-row');
      if (tiles) tiles.style.display = 'none';
      const urls = [];
      if (data.backdrop_emby_id) urls.push(H.emby(data.backdrop_emby_id, 'Backdrop', 1920));
      (data.works || []).filter(w => w.in_library && w.emby_id).slice(0, 8).forEach(w => urls.push(H.emby(w.emby_id, 'Backdrop', 1920)));
      if (!urls.length && data.backdrop_tmdb_path) urls.push('/api/tmdb/image/w1280' + data.backdrop_tmdb_path);
      H.art(wrap, urls);
      const strip = wrap.querySelector('.career');
      if (strip) strip.scrollLeft = strip.scrollWidth;
    }
  };
})();
