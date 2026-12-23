/* History page: recap hero, streak ribbon, On This Day and recent discussions. */
(function () {
  const H = window.Hero;
  const panel = document.querySelector('.content-panel');
  if (!H || !panel) return;

  const wrap = document.createElement('div');
  wrap.className = 'sx-wrap';
  wrap.style.cssText = 'max-width:1200px;margin:16px auto 0;padding:0 32px;box-sizing:border-box';
  panel.parentNode.insertBefore(wrap, panel);

  const talk = document.createElement('div');
  talk.className = 'sx-wrap';
  talk.style.cssText = 'max-width:1200px;margin:0 auto;padding:16px 32px 60px;box-sizing:border-box;display:none';
  panel.parentNode.insertBefore(talk, panel);

  let data = null, userId = null, period = 'week', view = 'history';
  const LABELS = { today: 'Today', week: 'This week', month: 'This month' };
  const hours = m => m >= 60 ? `${Math.floor(m / 60)}h ${m % 60}m` : `${m}m`;
  const plural = (n, w) => `${H.num(n)} ${w}${n === 1 ? '' : 's'}`;
  const niceDate = s => new Date(s + 'T00:00:00').toLocaleDateString('en-GB', { day: 'numeric', month: 'long', year: 'numeric' });

  function headline(p) {
    const total = p.episodes + p.movies;
    if (!total) return ['Nothing yet', `No plays ${LABELS[period].toLowerCase()}.`];
    const parts = [];
    if (p.episodes) parts.push(plural(p.episodes, 'episode'));
    if (p.movies) parts.push(plural(p.movies, 'movie'));
    return [parts.join(' · '), `<b>${H.esc(hours(p.mins))}</b> of watching ${H.esc(LABELS[period].toLowerCase())}.`];
  }

  function draw() {
    if (!data) return;
    const p = data.periods[period];
    const [name, why] = headline(p);
    const marks = [];
    if (data.streak) marks.push({ label: `🔥 ${data.streak}-day streak` });
    if (data.longest_streak > data.streak) marks.push(`🏆 Best streak ${data.longest_streak} days`);
    data.milestones.forEach(m => marks.push({ label: m.label, cls: m.fresh ? 'fresh' : '' }));

    const otd = data.on_this_day;
    const onDay = otd ? `<div class="sx-card"><div class="sx-h">📅 On this day ${otd.years === 1 ? 'last year' : otd.years + ' years ago'}
        <span class="sx-dim">· ${otd.exact ? '' : 'nearest: '}${H.esc(niceDate(otd.date))}</span></div>
        <div class="sx-strip">${otd.items.map(i => H.tile({ id: i.emby_id, title: i.title,
          sub: i.tv ? plural(i.count, 'episode') : 'Movie' })).join('')}</div>
        ${otd.more ? `<div class="sx-dim">+ ${otd.more} more</div>` : ''}</div>` : '';

    wrap.innerHTML = H.pills([['history', 'History'], ['discussions', '💬 Discussions']], view) +
      (view === 'history' ? H.pills(Object.entries(LABELS), period) +
        H.card({ cat: 'Your viewing · ' + LABELS[period], name, why, badges: p.badges,
          stats: [[H.num(p.episodes), 'Episodes'], [H.num(p.movies), 'Movies'], [H.num(p.shows), 'Shows'], [hours(p.mins), 'Watch time']] }) +
        H.badges(marks) + onDay : '');
    H.art(wrap, H.backdrops(p.art.length ? p.art : data.fallback_art));
  }

  async function discussions() {
    const forUser = userId;
    talk.innerHTML = '<div class="sx-card sx-dim">Checking MDBList for comments on your recent titles…</div>';
    try {
      const d = await H.json(`/api/highlights/${forUser}/discussions`);
      if (forUser !== userId) return;
      if (!d.items.length) {
        talk.innerHTML = `<div class="sx-card sx-dim">${H.esc(d.message || 'No comments yet on your recently watched titles.')}</div>`;
        return;
      }
      talk.innerHTML = d.items.map(i => {
        const src = H.emby(i.emby_id, 'Primary', 160);
        const when = i.date ? new Date(i.date) : null;
        return `<div class="sx-card" style="display:flex;gap:14px">
          <div class="sx-art" style="width:60px;height:90px;flex:none;margin:0">${src ? `<img src="${src}" alt="" loading="lazy" onerror="this.remove()">` : ''}</div>
          <div style="min-width:0;flex:1"><div style="font-weight:700">${i.link ? `<a href="${H.esc(i.link)}" style="color:inherit;text-decoration:none">${H.esc(i.title)}</a>` : H.esc(i.title)}</div>
          <div class="sx-dim">${H.esc(i.user)}${when && !isNaN(when) ? ' · ' + H.esc(when.toLocaleDateString('en-GB')) : ''} · ${plural(i.count, 'comment')}</div>
          <div style="font-size:.85rem;margin-top:6px;white-space:pre-wrap;overflow-wrap:anywhere">${H.esc(i.text)}</div></div></div>`;
      }).join('');
    } catch (e) {
      talk.innerHTML = '<div class="sx-card sx-dim">Could not load discussions.</div>';
    }
  }

  function show() {
    panel.style.display = view === 'history' ? '' : 'none';
    talk.style.display = view === 'discussions' ? '' : 'none';
    draw();
    if (view === 'discussions') discussions();
  }

  wrap.addEventListener('click', e => {
    const pill = e.target.closest('[data-pill]');
    if (!pill) return;
    const v = pill.dataset.pill;
    if (v === 'history' || v === 'discussions') { view = v; show(); } else { period = v; draw(); }
  });
  // Header filters belong to the history list, so using one switches back to it
  document.querySelector('.history-header')?.addEventListener('click', e => {
    if (view !== 'history' && e.target.closest('button')) { view = 'history'; show(); }
  });

  async function load(id) {
    userId = id;
    try {
      const d = await H.json(`/api/highlights/${id}/history?tz=${H.tz()}`);
      if (id !== userId) return;
      data = d;
      show();
    } catch (e) { wrap.innerHTML = ''; }
  }
  H.watchUser('userSelect', load);
})();
