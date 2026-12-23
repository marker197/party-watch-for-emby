/* Shared helpers for the hero cards. Used as window.Hero. */
(function () {
  if (window.Hero) return;
  const esc = s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
  const num = n => Number(n || 0).toLocaleString();
  const okId = id => !!id && /^[A-Za-z0-9]+$/.test(String(id));
  const emby = (id, type, width) => okId(id) ? `/api/emby/image/${id}/${type}?maxWidth=${width}` : '';
  const backdrops = ids => (ids || []).filter(okId).map(id => emby(id, 'Backdrop', 1920));

  async function json(url, options) {
    const r = await fetch(url, options);
    if (!r.ok) throw new Error('HTTP ' + r.status);
    return r.json();
  }

  /* card({cat, name, why, stats: [[value, label]], badges: [text | {label, cls}], photo})
     `why` is trusted markup: callers escape anything that came from data. */
  function card(o) {
    const stats = (o.stats || []).map(([v, l]) => `<div class="sx-stat"><b>${esc(v)}</b><span>${esc(l)}</span></div>`).join('');
    const body = `<div style="min-width:0">
        ${o.cat ? `<div class="sx-cat">${esc(o.cat)}</div>` : ''}
        <div class="sx-name">${esc(o.name)}</div>
        ${o.why ? `<div class="sx-why">${o.why}</div>` : ''}</div>`;
    const top = o.photo ? `<div class="sx-side"><img class="sx-photo" src="${esc(o.photo)}" alt="">${body}</div>` : body;
    return `<div class="sx-hero"><div class="sx-bg"></div><div class="sx-content">${top}
      ${badges(o.badges)}${stats ? `<div class="sx-stats">${stats}</div>` : ''}</div></div>`;
  }

  function badges(list) {
    if (!list || !list.length) return '';
    return `<div class="sx-badges">${list.map(b => {
      const item = typeof b === 'string' ? { label: b } : b;
      return `<span class="sx-badge ${esc(item.cls || '')}">${esc(item.label)}</span>`;
    }).join('')}</div>`;
  }

  /* Show a random image from `urls` behind the card, trying others if one is missing. */
  function art(root, urls) {
    const el = root && root.querySelector('.sx-bg');
    if (!el) return;
    const pool = (urls || []).filter(Boolean);
    const next = () => {
      if (!pool.length) return;
      const url = pool.splice(Math.floor(Math.random() * pool.length), 1)[0];
      const img = new Image();
      img.onload = () => { el.style.backgroundImage = `url("${url}")`; el.classList.add('loaded'); };
      img.onerror = next;
      img.src = url;
    };
    next();
  }

  function pills(options, active) {
    return `<div class="sx-pills">${options.map(([v, l]) =>
      `<button type="button" class="sx-pill${v === active ? ' on' : ''}" data-pill="${esc(v)}">${esc(l)}</button>`).join('')}</div>`;
  }

  /* Emby artwork, falling back to a TMDB poster, falling back to an empty box. */
  function img(id, poster, width) {
    const first = emby(id, 'Primary', width) || poster;
    if (!first) return '';
    const alt = poster && first !== poster ? ` data-alt="${esc(poster)}"` : '';
    return `<img src="${esc(first)}"${alt} alt="" loading="lazy" onerror="if(this.dataset.alt){this.src=this.dataset.alt;delete this.dataset.alt}else this.remove()">`;
  }

  function tile(o) {
    const inner = `<div class="sx-art">${img(o.id, o.poster, 300)}
      ${o.flag ? `<span class="sx-flag">${esc(o.flag)}</span>` : ''}</div>
      <div class="sx-title" title="${esc(o.title)}">${esc(o.title)}</div>${o.sub ? `<div class="sx-dim">${esc(o.sub)}</div>` : ''}${o.extra || ''}`;
    return o.href ? `<a class="sx-tile" href="${esc(o.href)}">${inner}</a>` : `<div class="sx-tile">${inner}</div>`;
  }

  const itemLink = (imdb, tmdb, type) => imdb ? `/item/${encodeURIComponent(imdb)}?type=${type}`
    : tmdb ? `/item/_?tmdb_id=${encodeURIComponent(tmdb)}&type=${type}` : '';

  /* Call back with the selected user id now and whenever the page's dropdown changes. */
  function watchUser(selectId, callback) {
    let last = '';
    const check = () => {
      const el = document.getElementById(selectId);
      const value = el && el.value;
      if (value && value !== last) { last = value; callback(value); }
    };
    check();
    setInterval(check, 500);
  }

  const tz = () => new Date().getTimezoneOffset();

  window.Hero = { esc, num, emby, backdrops, json, card, badges, art, pills, img, tile, itemLink, watchUser, tz };
})();
