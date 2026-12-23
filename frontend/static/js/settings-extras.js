/* Settings: one status card per service. Clicking a card jumps to its section. */
(function () {
  const H = window.Hero;
  const container = document.querySelector('.suite-main .container');
  if (!H || !container) return;
  const SERVICES = [['emby', 'Emby', '74,173,110', 'badgeEmby'], ['simkl', 'Simkl', '91,155,255', 'badgeSimkl'],
    ['mdblist', 'MDBList', '123,104,238', 'badgeMdblist'], ['radarr', 'Radarr', '210,153,34', 'badgeRadarr'],
    ['sonarr', 'Sonarr', '47,198,214', 'badgeSonarr'], ['sabnzbd', 'SABnzbd', '224,104,159', 'badgeSabnzbd']];
  const wrap = document.createElement('div');
  wrap.style.cssText = 'display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));margin-bottom:20px';
  wrap.innerHTML = SERVICES.map(([k, name, rgb]) =>
    `<button type="button" class="sx-card" data-k="${k}" style="text-align:left;cursor:pointer;font:inherit;background:linear-gradient(135deg,rgba(${rgb},.28),rgba(${rgb},.04)) ,var(--surface);border-color:rgba(${rgb},.45)">
      <div style="font-weight:800;font-size:1.05rem">${name}</div><div class="sx-dim" data-s>Checking…</div>
      <div style="font-size:1.5rem;font-weight:800;margin-top:8px" data-v>—</div><div class="sx-dim" data-l>&nbsp;</div></button>`).join('');
  container.prepend(wrap);

  wrap.addEventListener('click', e => {
    const card = e.target.closest('[data-k]');
    if (!card) return;
    const badge = document.getElementById(SERVICES.find(s => s[0] === card.dataset.k)[3]);
    badge?.closest('.section')?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  });

  const part = (k, sel) => wrap.querySelector(`[data-k="${k}"] ${sel}`);
  const figure = (k, value, label) => { part(k, '[data-v]').textContent = value; part(k, '[data-l]').textContent = label; };

  async function status() {
    try {
      const d = await H.json('/api/connection-status');
      SERVICES.forEach(([k]) => {
        const s = d[k];
        let text = 'Not configured';
        if (Array.isArray(s)) {
          if (s.length) {
            const up = s.filter(x => x.status === 'ok').length;
            text = up === s.length ? '● Connected' : s.every(x => x.status === 'unknown') ? '○ Not checked yet' : `▲ ${up} of ${s.length} connected`;
          }
        } else if (s) {
          text = s.status === 'ok' ? '● Connected' : s.status === 'unknown' ? '○ Not checked yet' : '▲ Disconnected';
        }
        const el = part(k, '[data-s]');
        el.textContent = text;
        el.style.color = text[0] === '●' ? 'var(--green)' : text[0] === '▲' ? 'var(--orange)' : '';
      });
    } catch (e) { /* the badges further down still show status */ }
  }

  async function figures() {
    const safe = url => H.json(url).catch(() => null);
    Promise.resolve(window.SuiteUser.resolve()).then(u => u ? safe(`/api/highlights/${u}/services`) : null).then(d => {
      if (!d) return;
      figure('emby', H.num(d.emby_items), 'movies and shows cached');
      figure('simkl', H.num(d.ratings), 'ratings stored');
      figure('mdblist', H.num(d.mdblist_lists), 'lists kept in sync');
    });
    safe('/api/arr-library').then(d => {
      if (!d) return;
      figure('radarr', H.num(new Set(d.radarr_tmdb).size), 'movies');
      figure('sonarr', H.num(new Set(d.sonarr_tvdb).size), 'series');
    });
    safe('/api/download-progress').then(d => { if (d) figure('sabnzbd', H.num(d.count), 'active downloads'); });
  }

  status();
  figures();
  setInterval(status, 15000);
})();
