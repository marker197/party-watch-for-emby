/* Lists page: hero card for the universe closest to completion, with totals. */
(function () {
  const H = window.Hero;
  const box = document.getElementById('listsHero');
  if (!H || !box) return;
  let signature = '';

  window.listsHero = function (all) {
    if (!all || !all.length) { box.innerHTML = ''; signature = ''; return; }
    const n = v => Number(v) || 0;
    const sum = key => all.reduce((t, u) => t + n(u[key]), 0);
    const total = sum('total_items'), watched = sum('watched');
    const done = all.filter(u => n(u.completion_pct) >= 100).length;
    const open = all.filter(u => n(u.total_items) && n(u.completion_pct) < 100)
      .sort((a, b) => n(b.completion_pct) - n(a.completion_pct));
    const top = open[0] || all.find(u => n(u.completion_pct) >= 100) || all[0];
    const left = n(top.total_items) - n(top.watched);
    const next = top.next_recommended;
    const stats = [[H.num(all.length), 'Universes'], [H.num(done), 'Complete'],
      [`${total ? Math.round(watched / total * 100) : 0}%`, 'Watched'],
      [H.num(Math.max(0, total - sum('in_library'))), 'Missing from library']];
    const badges = [];
    if (open.length && n(top.completion_pct) >= 80) badges.push({ label: 'Nearly there', cls: 'good' });
    if (top.playlist_enabled) badges.push({ label: 'Playlist synced' });
    const why = !open.length ? (done ? '<b>Every universe with titles is complete.</b>' : 'Add titles to a universe to start tracking it.')
      : `<b>${H.num(left)} title${left === 1 ? '' : 's'} to go.</b>${next ? ` Next up: ${H.esc(next.title)}${next.year ? ` (${H.esc(next.year)})` : ''}.` : ''}`;
    const o = { cat: open.length ? 'Closest to complete' : 'Shared universes', name: top.custom_name || top.name, why, badges, stats };
    // Only redraw when something shown has changed, so typing in search does not swap the artwork
    const sig = JSON.stringify(o);
    if (sig === signature) return;
    signature = sig;
    box.innerHTML = H.card(o);
    H.art(box, H.backdrops((top.items || []).map(i => i.emby_item_id)));
  };
  // The universes may already have arrived before this script did
  if (typeof allUniverses !== 'undefined' && allUniverses.length) window.listsHero(allUniverses);
})();

/* Universes page, Import Lists: a preview card for each Simkl custom list. */
(function () {
  const H = window.Hero;
  const section = document.getElementById('importListsSection');
  const panel = document.getElementById('panelSimkl');
  const select = document.getElementById('simklListSelect');
  if (!H || !section || !panel || !select) return;
  const grid = document.createElement('div');
  grid.style.cssText = 'display:grid;gap:12px;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));margin-bottom:14px';
  panel.insertBefore(grid, panel.children[1] || null);
  const MAX = 12;   // previews cost one Simkl request each (kept for an hour)
  let signature = '', run = 0;

  const ago = stamp => {
    const d = new Date(String(stamp).replace(' ', 'T') + 'Z');
    if (isNaN(d)) return '';
    const days = Math.floor((Date.now() - d) / 86400000);
    return days <= 0 ? 'Synced today' : days === 1 ? 'Synced yesterday' : `Synced ${days} days ago`;
  };

  async function build() {
    const mine = ++run;
    const options = [...select.querySelectorAll('option[data-listid]')];
    let synced = {};
    try {
      const d = await H.json('/api/simkl-lists/synced');
      d.synced.forEach(s => { synced[s.list_slug || s.slug] = s.last_synced; });
    } catch (e) { /* no badge */ }
    if (mine !== run) return;
    grid.innerHTML = options.map(o => {
      const when = synced[o.dataset.slug] ? ago(synced[o.dataset.slug]) : '';
      const count = (o.textContent.match(/\((\d+) items\)\s*$/) || [])[1];
      return `<button type="button" class="sx-hero" data-id="${H.esc(o.value)}" style="min-height:140px;cursor:pointer;text-align:left;font:inherit;padding:0">
        <div class="sx-bg"></div><div class="sx-content" style="padding:16px">
        <div style="font-weight:800;font-size:1.05rem;overflow-wrap:anywhere">${H.esc(o.dataset.name)}</div>
        <div class="sx-badges" data-b><span class="sx-badge">${H.esc(count ?? '?')} items</span>${when ? `<span class="sx-badge good">${H.esc(when)}</span>` : ''}</div></div></button>`;
    }).join('');
    for (const card of [...grid.children].slice(0, MAX)) {
      if (mine !== run) return;
      try {
        const d = await H.json('/api/highlights/list-preview?list_id=' + encodeURIComponent(card.dataset.id));
        const badge = document.createElement('span');
        badge.className = 'sx-badge';
        badge.textContent = `${d.in_library} in library`;
        card.querySelector('[data-b]').appendChild(badge);
        if (d.emby_id) H.art(card, [H.emby(d.emby_id, 'Backdrop', 800), H.emby(d.emby_id, 'Primary', 600)].slice(0, 1));
      } catch (e) { /* the card still works */ }
    }
  }

  grid.addEventListener('click', e => {
    const card = e.target.closest('[data-id]');
    if (!card) return;
    select.value = card.dataset.id;
    select.dispatchEvent(new Event('change', { bubbles: true }));
    select.scrollIntoView({ behavior: 'smooth', block: 'center' });
  });

  // Build once the section is open and the page's own list dropdown has filled
  setInterval(() => {
    if (section.style.display === 'none') return;
    const next = [...select.querySelectorAll('option[data-listid]')].map(o => o.value + o.textContent).join('|');
    if (next !== signature) { signature = next; build(); }
  }, 700);
})();
