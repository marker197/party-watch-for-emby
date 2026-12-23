/* Taste Profile: identity hero card and a cloud view of the rating spread. */
(function () {
  const H = window.Hero;
  const tabs = document.querySelector('.tabs');
  const chart = document.getElementById('ratingCurveChart');
  if (!H || !tabs) return;
  const wrap = document.createElement('div');
  wrap.className = 'sx-wrap';
  tabs.before(wrap);

  const cap = s => s.replace(/\b\w/g, c => c.toUpperCase());

  function identity(genres, t) {
    const list = Object.entries(genres).filter(([g]) => g !== 'unknown').sort((a, b) => b[1].count - a[1].count);
    const all = list.reduce((s, [, v]) => s + v.count, 0);
    const topShare = all ? list.slice(0, 3).reduce((s, [, v]) => s + v.count, 0) / all : 0;
    const spread = list.filter(([, v]) => v.count >= 5).length;
    let name, why;
    if (t.differs_pct >= 25) {
      name = 'The Contrarian';
      why = `You differ from the community by 2 or more points on <b>${t.differs_pct}%</b> of titles.`;
    } else if (topShare >= 0.6 && t.average >= 7) {
      name = 'The Purist';
      why = `You know what you like: <b>${H.esc(list.slice(0, 3).map(([g]) => cap(g)).join(', '))}</b> lead the way.`;
    } else if (spread >= 10) {
      name = 'The Eclectic';
      why = `You rate widely, with <b>${spread}</b> genres seen five times or more.`;
    } else {
      name = 'The Balanced Critic';
      why = 'A steady mix, close to the crowd without simply following it.';
    }
    const badges = [];
    if (t.gap !== null && t.gap >= 0.5) badges.push('💛 Generous Rater');
    if (t.gap !== null && t.gap <= -0.5) badges.push('🧐 Tough Critic');
    if (list.length) badges.push(`🎯 ${cap(list[0][0])} Loyalist`);
    if (t.gems >= 5) badges.push('💎 Hidden Gem Hunter');
    return { name, why, badges, genres: list.length };
  }

  function cloud(t) {
    const card = chart && chart.closest('.card');
    if (!card) return;
    card.querySelector('.sx-cloudbox')?.remove();
    const box = document.createElement('div');
    box.className = 'sx-cloudbox';
    const chartBox = chart.closest('.chart-container');
    const max = Math.max(1, ...t.dist);
    const words = t.dist.map((n, i) => n ? `<span title="${n} ratings of ${i + 1}" style="font-size:${(0.9 + n / max * 3.6).toFixed(2)}rem;opacity:${(0.45 + n / max * 0.55).toFixed(2)};font-weight:800;line-height:1.1">${i + 1}<sup class="sx-dim" style="font-size:.7rem">${H.num(n)}</sup></span>` : '').join('');
    let mode = chartBox.style.display === 'none' ? 'cloud' : 'bar';
    const render = () => {
      chartBox.style.display = mode === 'bar' ? '' : 'none';
      box.innerHTML = H.pills([['bar', 'Bar'], ['cloud', 'Cloud']], mode) + (mode === 'cloud'
        ? `<div style="display:flex;flex-wrap:wrap;gap:8px 26px;justify-content:center;align-items:baseline;padding:24px 0">${words}</div>` : '');
    };
    box.onclick = e => {
      const p = e.target.closest('[data-pill]');
      if (p) { mode = p.dataset.pill; render(); }
    };
    chartBox.before(box);
    render();
  }

  async function load() {
    try {
      const user = (await window.SuiteUser.resolve()) || '1';
      const t = await H.json(`/api/highlights/${user}/taste`);
      if (!t.count) { wrap.innerHTML = ''; return; }
      cloud(t);
      const report = await H.json(`/bias/report/${user}`);
      const id = identity(report.analysis.genre_biases || {}, t);
      wrap.innerHTML = H.card({
        cat: 'Your taste', name: id.name, why: id.why, badges: id.badges,
        stats: [[t.average, 'Average rating'], [t.gap === null ? '—' : (t.gap > 0 ? '+' : '') + t.gap, 'Community gap'], [id.genres, 'Genre spread']]
      });
      H.art(wrap, H.backdrops(t.art));
    } catch (e) { /* no analysis yet: the page already says so */ }
  }

  load();
  // Refresh Analysis rewrites the figures on the page, so follow it
  const total = document.getElementById('totalRatings');
  let seen = total && total.textContent, timer = null;
  if (total) new MutationObserver(() => {
    if (total.textContent === seen) return;
    const first = seen === '—';
    seen = total.textContent;
    clearTimeout(timer);
    if (!first) timer = setTimeout(load, 500);
  }).observe(total, { childList: true, characterData: true, subtree: true });
})();
