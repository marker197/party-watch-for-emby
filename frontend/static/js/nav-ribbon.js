/* Quick-switch ribbon across the top of every page that has the sidebar. */
(function () {
  const main = document.querySelector('.suite-main');
  if (!main || document.getElementById('sxRibbon')) return;
  const LINKS = [['history', '/watch-history', 'History'], ['stats', '/stats', 'Stats'],
    ['taste', '/bias', 'Taste'], ['queue', '/', 'Queue'], ['health', '/library-health', 'Health']];
  const TIPS = { history: 'plays this week', stats: 'total hours', taste: 'average rating', queue: 'items queued', health: 'library issues' };

  const style = document.createElement('style');
  style.textContent = `#sxRibbon{display:flex;gap:6px;overflow-x:auto;padding:8px 20px;border-bottom:1px solid var(--border,#222838);background:var(--surface,#151820);position:relative;z-index:5}
    #sxRibbon a{display:flex;align-items:center;gap:8px;padding:5px 13px;border-radius:999px;border:1px solid var(--border,#222838);color:var(--text-dim,#7D8590);text-decoration:none;font:600 .75rem/1.4 -apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;letter-spacing:.6px;text-transform:uppercase;white-space:nowrap}
    #sxRibbon a:hover{color:var(--text,#E6EDF3);border-color:var(--accent,#7B68EE)}
    #sxRibbon a.on{background:var(--accent,#7B68EE);border-color:var(--accent,#7B68EE);color:#fff}
    #sxRibbon b:empty{display:none}
    #sxRibbon b{font-size:.68rem;background:rgba(125,133,144,.22);border-radius:999px;padding:0 7px;letter-spacing:0}
    @media(max-width:768px){#sxRibbon{padding-left:56px}}`;
  document.head.appendChild(style);

  const nav = document.createElement('nav');
  nav.id = 'sxRibbon';
  nav.setAttribute('aria-label', 'Quick links');
  nav.innerHTML = LINKS.map(([key, href, label]) =>
    `<a href="${href}" data-k="${key}" title="${TIPS[key]}"${location.pathname === href ? ' class="on" aria-current="page"' : ''}>${label}<b></b></a>`).join('');
  main.insertBefore(nav, main.firstChild);

  let current = '';
  async function fill(userId) {
    current = userId;
    try {
      const r = await fetch(`/api/highlights/${encodeURIComponent(userId)}/nav?tz=${new Date().getTimezoneOffset()}`);
      if (!r.ok || current !== userId) return;
      const d = await r.json();
      nav.querySelectorAll('a').forEach(a => {
        const v = d[a.dataset.k];
        a.querySelector('b').textContent = v === null || v === undefined ? ''
          : a.dataset.k === 'stats' ? Number(v).toLocaleString() + 'h' : Number(v).toLocaleString();
      });
    } catch (e) { /* the links still work without the figures */ }
  }

  // Follow the page's own user dropdown where there is one, else the remembered user
  let last = '';
  async function check() {
    const select = document.getElementById('userSelect');
    let id = select && /^\d+$/.test(select.value) ? select.value : '';
    if (!id && !last && window.SuiteUser && !select) id = String(await window.SuiteUser.resolve() || '');
    if (id && id !== last) { last = id; fill(id); }
  }
  setTimeout(check, 300);
  setInterval(check, 1000);
})();
