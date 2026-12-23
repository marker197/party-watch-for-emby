/* Stats overview tab. Uses esc() and renderRankedList() from stats.html. */
(function () {
  let data = null, base = null, lists = null, seq = 0;
  let logos = {};
  const state = { heat: 'all', week: 'last', month: 'last', openTag: null, tagSlice: null, tagView: 'ribbon', vtype: 'all' };
  const COLORS = ['#FF6B5E', '#F5C518', '#FF9838', '#F0708A', '#5B9BFF', '#2FC6D6', '#B98AF5', '#D97FD9'];

  const $ = id => document.getElementById(id);
  const num = n => Number(n || 0).toLocaleString();
  const hm = m => m >= 60 ? `${Math.floor(m / 60)}h ${m % 60}m` : `${m || 0}m`;
  const dhm = m => `${Math.floor(m / 1440)} : ${Math.floor(m % 1440 / 60)} : ${m % 60}`;
  const day = s => new Date(s + 'T00:00:00').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric' });
  const title = (a, b) => `<h2 class="ov-h">${a} <span>${b}</span></h2>`;
  const empty = t => `<div class="ov-dim">${t || 'No data yet.'}</div>`;

  function poster(id, cls) {
    const img = id && /^[A-Za-z0-9]+$/.test(id)
      ? `<img src="/api/emby/image/${id}/Primary?maxWidth=300" alt="" loading="lazy" onerror="this.remove()">` : '';
    return `<div class="ov-art ${cls || ''}">${img}</div>`;
  }
  const seriesPoster = (name, cls) => poster(data.series_ids[name], cls);
  const movieId = (name, year) => data.movie_ids[`${name} (${year})`.toLowerCase()] || data.movie_ids[name.toLowerCase()];
  const moviePoster = (name, cls, year) => poster(movieId(name, year), cls);

  function bars(rows) {
    const max = Math.max(1, ...rows.map(r => r[1]));
    return rows.map(([label, v, text]) => `<div class="ov-bar"><span class="ov-bar-l" title="${esc(label)}">${esc(label)}</span>
      <span class="ov-track"><i style="width:${v / max * 100}%"></i></span><span class="ov-dim ov-bar-v">${esc(text)}</span></div>`).join('');
  }

  function toggle(group, options) {
    return `<div class="ov-row">${options.map(([v, l]) =>
      `<button type="button" class="ov-pill${state[group] === v ? ' on' : ''}" onclick="ovSet('${group}','${v}')">${l}</button>`).join('')}</div>`;
  }

  function hero() {
    const d = data, days = Math.floor(d.total_mins / 1440);
    const headline = days >= 60 ? `About ${Math.round(days / 30)} months` : `${days} days`;
    const tiles = [
      ['Titles watched', num(d.movies + d.shows), `${num(d.movies)} movies · ${num(d.shows)} shows`],
      ['Episodes', num(d.episodes), 'different episodes'],
      ['Avg rating', d.ratings.average ?? '—', `${num(d.ratings.count)} rated`],
      ['Peak year', d.peak_year?.year ?? '—', d.peak_year ? hm(d.peak_year.mins) : ''],
      ['Top weekday', d.top_weekday ?? '—', 'by watch time'],
      ['Longest streak', d.streak + 'd', 'days in a row'],
      ['Last 30 days', Math.round(d.last30_mins / 60) + 'h', 'rolling'],
      ['Watch days', d.year_days, 'this year'],
      ['Since', d.first_day ? d.first_day.slice(0, 4) : '—', d.first_day ? day(d.first_day) : ''],
    ];
    return `<div class="ov-h big"><span>${headline}</span> of watching.</div>
      <div class="ov-grid">
        <div class="ov-card ov-center"><div class="ov-green">SPENT WATCHING</div>
          <div class="ov-clock">${dhm(d.total_mins)}</div><div class="ov-dim">days · hours · minutes</div></div>
        <div class="ov-tiles">${tiles.map(([k, v, s]) =>
          `<div class="ov-card"><div class="ov-dim">${k}</div><b>${esc(v)}</b><div class="ov-dim">${esc(s)}</div></div>`).join('')}</div>
      </div>`;
  }

  function heatmap() {
    const pick = c => state.heat === 'movies' ? c[1] : state.heat === 'tv' ? c[2] : c[1] + c[2];
    const max = Math.max(1, ...data.heat.map(pick));
    const pad = (new Date(data.heat[0][0] + 'T00:00:00').getDay() + 6) % 7;
    let active = 0;
    const cells = data.heat.map(c => {
      const v = pick(c);
      if (v) active++;
      const level = v ? Math.min(4, Math.ceil(v / max * 4)) : 0;
      return `<i class="l${level}" title="${day(c[0])}: ${hm(v)}"></i>`;
    });
    return title('Your year of', 'watching') + `<div class="ov-card">
      <div class="ov-row between">${toggle('heat', [['all', 'All'], ['tv', 'TV shows'], ['movies', 'Movies']])}
        <span class="ov-dim">${active} active days in the last year</span></div>
      <div class="ov-scroll"><div class="ov-heat">${'<i class="pad"></i>'.repeat(pad)}${cells.join('')}</div></div></div>`;
  }

  const listsNote = () => `<div class="ov-card ov-dim">${lists && lists.error ? esc(lists.error) : 'Loading from Simkl and MDBList… the first time can take a little while.'}</div>`;

  function split() {
    const ok = lists && !lists.error;
    const animeMins = ok ? lists.anime_mins : 0, animeEps = ok ? lists.anime_episodes : 0;
    const names = [['completed', 'Completed'], ['watching', 'Watching'], ['plantowatch', 'Plan to watch'], ['hold', 'On hold'], ['dropped', 'Dropped']];
    const card = (cls, head, mins, line, kind) => `<div class="ov-card ov-center">
      <div class="${cls}">${head}</div><div class="ov-clock small">${dhm(mins)}</div>
      <div class="ov-dim">${data.total_mins ? Math.round(mins / data.total_mins * 100) : 0}% of total · ${line}</div>
      ${ok ? `<div class="ov-status">${names.filter(([k]) => kind !== 'movies' || (k !== 'watching' && k !== 'hold'))
        .map(([k, l]) => `<div><b>${num(lists.counts[kind][k])}</b><span class="ov-dim">${l}</span></div>`).join('')}</div>` : ''}</div>`;
    const hasAnime = ok && Object.values(lists.counts.anime).some(n => n);
    return `<div class="ov-grid">${card('ov-blue', 'Watched TV', Math.max(0, data.tv_mins - animeMins), `${num(Math.max(0, data.episodes - animeEps))} episodes`, 'shows')}
      ${hasAnime ? card('ov-green-s', 'Watched anime', animeMins, `${num(animeEps)} episodes`, 'anime') : ''}
      ${card('ov-pink', 'Watched movies', data.movie_mins, `${num(data.movies)} movies`, 'movies')}</div>`;
  }

  function almost() {
    if (!lists || lists.error) return '';
    const link = a => a.imdb ? `/item/${encodeURIComponent(a.imdb)}?type=show`
      : a.tmdb ? `/item/_?tmdb_id=${encodeURIComponent(a.tmdb)}&type=show` : '';
    return title('Almost', 'caught up') + (lists.almost.length ? `<div class="ov-strip">${lists.almost.map(a => {
      const href = link(a);
      return `<${href ? `a href="${esc(href)}"` : 'div'} class="ov-tile">
        <div class="ov-tile-art">${poster(a.emby_id, 'fill')}<span class="ov-left">${a.left} left</span></div>
        <b title="${esc(a.title)}">${esc(a.title)}</b><div class="ov-dim">${a.watched} of ${a.aired} aired</div>
        <span class="ov-track"><i style="width:${a.watched / a.aired * 100}%"></i></span></${href ? 'a' : 'div'}>`;
    }).join('')}</div>` : empty('No show you\'re watching is within 10 episodes of caught up.'));
  }

  function viewerType() {
    if (!lists || lists.error) return '';
    var mode = state.vtype; // 'all', 'tv', 'movies'
    var sum = function (k) { return lists.counts.shows[k] + lists.counts.anime[k]; };

    // Compute stats per filter
    var started, dropped, done, films, avg, name, cat, why;
    var stat = function (v, l) { return '<div class="vt-stat"><b>' + v + '</b><div>' + l + '</div></div>'; };
    var statsHtml;

    if (mode === 'movies') {
      // Movie-only viewer type
      var movieCount = data.movies || 0;
      var rewatchCount = data.repeat_plays || 0;
      var rewatchPct = movieCount ? Math.round(rewatchCount / movieCount * 100) : 0;
      avg = data.ratings.average ?? '—';
      var movieHours = Math.round(data.movie_mins / 60);

      if (rewatchPct >= 30)
        { name = 'The Rewatcher'; cat = 'COMFORT CINEMA'; why = 'You love revisiting favourites — <b>' + rewatchPct + '%</b> of your plays are rewatches.'; }
      else if (movieCount >= 200)
        { name = 'The Cinephile'; cat = 'SILVER SCREEN DEVOTEE'; why = '<b>' + num(movieCount) + '</b> movies watched. The popcorn never stops.'; }
      else if (movieHours >= 300)
        { name = 'The Marathon Runner'; cat = 'HOURS ON HOURS'; why = '<b>' + num(movieHours) + ' hours</b> of movies — you go deep.'; }
      else
        { name = 'The Casual Viewer'; cat = 'EASY GOING'; why = num(movieCount) + ' movies at your own pace.'; }

      statsHtml = stat(num(movieCount), 'MOVIES') + stat(num(movieHours) + 'h', 'WATCH TIME') + stat(avg + '★', 'YOUR AVERAGE SCORE');
    } else if (mode === 'tv') {
      // TV-only viewer type
      started = sum('completed') + sum('watching') + sum('hold') + sum('dropped');
      dropped = started ? Math.round(sum('dropped') / started * 100) : 0;
      done = started ? Math.round(sum('completed') / started * 100) : 0;
      avg = data.ratings.average ?? '—';

      if (dropped >= 20)
        { name = 'The Serial Sampler'; cat = 'QUICK TO CUT LOSSES'; why = 'Life\'s too short for a show that drags. You\'ve dropped <b>' + dropped + '%</b> and never looked back.'; }
      else if (data.binge.days >= 24)
        { name = 'The Binger'; cat = 'CAN\'T STOP WON\'T STOP'; why = 'When a show clicks you power through it. <b>' + data.binge.days + '</b> binge days this year.'; }
      else if (done >= 70)
        { name = 'The Completionist'; cat = 'SEES IT THROUGH'; why = 'What you start, you tend to finish. <b>' + done + '%</b> completion rate.'; }
      else
        { name = 'The Channel Surfer'; cat = 'ALWAYS BROWSING'; why = 'A bit of everything, always on the lookout for the next binge.'; }

      statsHtml = stat(dropped + '%', 'DROPPED') + stat(done + '%', 'SERIES COMPLETION') + stat(avg + '★', 'YOUR AVERAGE SCORE');
    } else {
      // ALL — original combined logic
      started = sum('completed') + sum('watching') + sum('hold') + sum('dropped');
      dropped = started ? Math.round(sum('dropped') / started * 100) : 0;
      done = started ? Math.round(sum('completed') / started * 100) : 0;
      films = data.total_mins ? Math.round(data.movie_mins / data.total_mins * 100) : 0;
      avg = data.ratings.average ?? '—';

      if (dropped >= 20)
        { name = 'The Serial Sampler'; cat = 'QUICK TO CUT LOSSES'; why = 'Life\'s too short for a show that drags. You\'ve dropped <b>' + dropped + '%</b> and never looked back.'; }
      else if (films >= 65)
        { name = 'The Film Buff'; cat = 'SILVER SCREEN DEVOTEE'; why = 'Most of your time goes on films — the full story, start to finish.'; }
      else if (data.binge.days >= 24)
        { name = 'The Binger'; cat = 'CAN\'T STOP WON\'T STOP'; why = 'When a show clicks you power through it. <b>' + data.binge.days + '</b> binge days this year.'; }
      else if (done >= 70)
        { name = 'The Completionist'; cat = 'SEES IT THROUGH'; why = 'What you start, you tend to finish. <b>' + done + '%</b> completion rate.'; }
      else
        { name = 'The All-Rounder'; cat = 'JACK OF ALL SCREENS'; why = 'A bit of everything, with no single habit taking over.'; }

      statsHtml = stat(dropped + '%', 'DROPPED') + stat(done + '%', 'SERIES COMPLETION') + stat(avg + '★', 'YOUR AVERAGE SCORE');
    }

    return title('Your viewer', 'type') +
      toggle('vtype', [['all', 'All'], ['tv', 'TV shows'], ['movies', 'Movies']]) +
      '<div class="vt-card">' +
        '<div class="vt-bg" id="vtBg"></div>' +
        '<div class="vt-content">' +
          '<div class="vt-cat">' + cat + '</div>' +
          '<div class="vt-name">' + name + '</div>' +
          '<div class="vt-why">' + why + '</div>' +
          '<div class="vt-stats">' + statsHtml + '</div>' +
        '</div>' +
      '</div>' + viewerTraits();
  }

  function loadVtBg() {
    var el = document.getElementById('vtBg');
    if (!el) return;
    // Build pool of all Emby IDs that could have backdrops
    var pool = [];
    var mode = state.vtype;
    if (mode !== 'movies') {
      // Add show IDs
      var addShows = function (list) {
        (list || []).forEach(function (s) {
          var id = data.series_ids[s.title];
          if (id && pool.indexOf(id) === -1) pool.push(id);
        });
      };
      addShows(data.shows_all);
      addShows(data.shows_recent);
    }
    if (mode !== 'tv') {
      // Add movie IDs
      if (data.movie_ids) {
        var keys = Object.keys(data.movie_ids);
        keys.forEach(function (k) {
          var id = data.movie_ids[k];
          if (id && pool.indexOf(id) === -1) pool.push(id);
        });
      }
    }
    if (!pool.length) return;
    // Pick a random ID from the pool
    var pick = pool[Math.floor(Math.random() * pool.length)];
    var url = '/api/emby/image/' + pick + '/Backdrop?maxWidth=1920';
    var img = new Image();
    img.onload = function () {
      el.style.backgroundImage = 'url(' + url + ')';
      el.classList.add('loaded');
    };
    img.onerror = function () {
      // If the picked item has no backdrop, try the next random one
      pool.splice(pool.indexOf(pick), 1);
      if (pool.length) {
        pick = pool[Math.floor(Math.random() * pool.length)];
        var url2 = '/api/emby/image/' + pick + '/Backdrop?maxWidth=1920';
        var img2 = new Image();
        img2.onload = function () {
          el.style.backgroundImage = 'url(' + url2 + ')';
          el.classList.add('loaded');
        };
        img2.src = url2;
      }
    };
    img.src = url;
  }

  function viewerTraits() {
    if (!lists || lists.error) return '';
    var traits = [];
    var films = data.total_mins ? Math.round(data.movie_mins / data.total_mins * 100) : 0;

    // Film vs TV
    if (films >= 60) traits.push(['film', '#5B9BFF', 'Film Buff', films + '% of your time is movies']);
    else if (films <= 30) traits.push(['tv', '#2FC6D6', 'TV Devotee', (100 - films) + '% of your time is series']);
    else traits.push(['bal', '#B98AF5', 'Best of Both', films + '% movies, ' + (100 - films) + '% TV']);

    // Concurrent shows
    var watching = lists.counts.shows.watching + lists.counts.anime.watching;
    if (watching >= 8) traits.push(['spin', '#B98AF5', 'Plate-Spinner', watching + ' shows on the go at once']);
    else if (watching >= 3) traits.push(['jug', '#FF9838', 'Juggler', watching + ' shows in progress']);
    else traits.push(['one', '#5B9BFF', 'Laser Focus', watching + ' show' + (watching !== 1 ? 's' : '') + ' at a time']);

    // Era identity
    if (lists.decades.length) {
      var totalC = 0, wSum = 0;
      lists.decades.forEach(function (d) { totalC += d.count; wSum += (d.decade + 5) * d.count; });
      var avgY = totalC ? Math.round(wSum / totalC) : 2020;
      var dec = Math.floor(avgY / 10) * 10;
      traits.push(['era', '#F5C518', dec + 's at heart', 'your library averages around ' + avgY]);
    }

    // Taste: hits vs hidden gems
    if (data.community_known) {
      var hi = data.higher.length, lo = data.lower.length;
      if (hi > lo * 1.5) traits.push(['gem', '#2FC6D6', 'Hidden Gem Hunter', 'you find value where others don\'t']);
      else if (lo > hi * 1.5) traits.push(['crit', '#FF6B5E', 'Tough Critic', 'your standards are higher than most']);
      else traits.push(['both', '#2FC6D6', 'Crowd & Niche', 'hits and hidden gems in equal measure']);
    }

    if (!traits.length) return '';
    var icons = {
      film: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><rect x="13" y="12" width="14" height="16" rx="1" fill="none" stroke="currentColor" stroke-width="1.5"/><line x1="13" y1="17" x2="27" y2="17" stroke="currentColor" stroke-width="1"/><line x1="13" y1="23" x2="27" y2="23" stroke="currentColor" stroke-width="1"/>',
      tv: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><rect x="11" y="12" width="18" height="12" rx="2" fill="none" stroke="currentColor" stroke-width="1.5"/><line x1="16" y1="28" x2="24" y2="28" stroke="currentColor" stroke-width="1.5"/>',
      bal: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><line x1="12" y1="20" x2="28" y2="20" stroke="currentColor" stroke-width="1.5"/><circle cx="15" cy="20" r="3" fill="currentColor"/><circle cx="25" cy="20" r="3" fill="currentColor"/>',
      spin: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><circle cx="20" cy="15" r="3" fill="none" stroke="currentColor" stroke-width="1.5"/><circle cx="15" cy="24" r="3" fill="none" stroke="currentColor" stroke-width="1.5"/><circle cx="25" cy="24" r="3" fill="none" stroke="currentColor" stroke-width="1.5"/>',
      jug: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><circle cx="20" cy="16" r="2.5" fill="currentColor"/><circle cx="15" cy="24" r="2.5" fill="currentColor"/><circle cx="25" cy="24" r="2.5" fill="currentColor"/>',
      one: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><circle cx="20" cy="20" r="5" fill="currentColor"/>',
      era: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><circle cx="20" cy="20" r="8" fill="none" stroke="currentColor" stroke-width="1.5"/><line x1="20" y1="20" x2="20" y2="14" stroke="currentColor" stroke-width="1.5"/><line x1="20" y1="20" x2="25" y2="22" stroke="currentColor" stroke-width="1.5"/>',
      gem: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><polygon points="20,11 23,18 30,18 24,23 26,30 20,26 14,30 16,23 10,18 17,18" fill="none" stroke="currentColor" stroke-width="1.3"/>',
      crit: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><line x1="14" y1="14" x2="26" y2="26" stroke="currentColor" stroke-width="2"/><line x1="26" y1="14" x2="14" y2="26" stroke="currentColor" stroke-width="2"/>',
      both: '<circle cx="20" cy="20" r="14" stroke="currentColor" stroke-width="2" fill="none"/><path d="M14 20 Q20 12 26 20 Q20 28 14 20Z" fill="none" stroke="currentColor" stroke-width="1.5"/>'
    };
    return '<div class="vt-traits">' + traits.map(function (t) {
      var svg = '<svg viewBox="0 0 40 40" width="40" height="40" xmlns="http://www.w3.org/2000/svg">' + (icons[t[0]] || '') + '</svg>';
      return '<div class="vt-trait"><div class="vt-trait-icon" style="color:' + t[1] + ';border-color:' + t[1] + '">' + svg + '</div><div><b>' + esc(t[2]) + '</b><div class="ov-dim">' + esc(t[3]) + '</div></div></div>';
    }).join('') + '</div>';
  }

  function shuffleTags() {
    if (!lists || !lists.tags.length) return;
    const pool = lists.tags.slice();
    for (let i = pool.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [pool[i], pool[j]] = [pool[j], pool[i]];
    }
    state.tagSlice = pool.slice(0, 30);
    state.openTag = null;
  }

  function visibleTags() {
    if (!lists || !lists.tags.length) return [];
    if (!state.tagSlice) shuffleTags();
    return state.tagSlice;
  }

  function tagPanel() {
    if (!state.openTag || !lists) return '';
    const tag = lists.tags.find(t => t.name === state.openTag);
    if (!tag || !tag.titles) return '';
    // Deduplicate by lowercase title (same title can appear from different meta entries)
    const seen = new Set();
    const unique = tag.titles.filter(t => {
      const k = t.title.toLowerCase();
      if (seen.has(k)) return false;
      seen.add(k);
      return true;
    });
    const items = unique.map(t => {
      const p = poster(t.emby_id, 'sm');
      return `<div class="ov-item">${p}<div><b>${esc(t.title)}</b>${t.year ? `<div class="ov-dim">${t.year}${t.movie ? ' · Movie' : ' · Series'}</div>` : ''}</div></div>`;
    });
    return `<div class="ov-tag-panel"><div class="ov-tag-head"><b>${esc(state.openTag)}</b> <span class="ov-dim">${unique.length} title${unique.length !== 1 ? 's' : ''}</span></div><div class="ov-grid">${items.join('')}</div></div>`;
  }

  function bindTagClicks() {
    const wrap = document.querySelector('.ov-tags-wrap');
    if (!wrap) return;
    wrap.addEventListener('click', function (e) {
      const tag = e.target.closest('.ov-tag, .ov-cloud-tag');
      if (!tag) return;
      const name = tag.dataset.tag;
      state.openTag = state.openTag === name ? null : name;
      const y = window.scrollY;
      draw();
      window.scrollTo(0, y);
    });
    const btn = document.getElementById('shuffleTagsBtn');
    if (btn) btn.addEventListener('click', function () {
      shuffleTags();
      const y = window.scrollY;
      draw();
      window.scrollTo(0, y);
    });
    const vBtn = document.getElementById('tagViewBtn');
    if (vBtn) vBtn.addEventListener('click', function () {
      state.tagView = state.tagView === 'ribbon' ? 'cloud' : 'ribbon';
      state.openTag = null;
      const y = window.scrollY;
      draw();
      window.scrollTo(0, y);
    });
  }

  function renderTags() {
    const tags = visibleTags();
    const viewBtn = `<button class="ov-shuffle-btn" id="tagViewBtn">${state.tagView === 'ribbon' ? '☁ Cloud' : '🏷 Ribbon'}</button>`;
    const shuffleBar = `<div class="ov-tag-shuffle"><button class="ov-shuffle-btn" id="shuffleTagsBtn">&#x1f500; Shuffle tags</button>${viewBtn}<span class="ov-dim">${tags.length} of ${lists.tags.length} tags</span></div>`;

    if (state.tagView === 'cloud') {
      const counts = tags.map(t => t.count);
      const maxC = Math.max(...counts), minC = Math.min(...counts);
      const range = maxC - minC || 1;
      const cloud = tags.map(t => {
        const size = 0.7 + ((t.count - minC) / range) * 1.8;  // 0.7rem to 2.5rem
        const opacity = 0.5 + ((t.count - minC) / range) * 0.5;
        return `<span class="ov-cloud-tag${state.openTag === t.name ? ' active' : ''}" data-tag="${esc(t.name)}" style="font-size:${size.toFixed(2)}rem;opacity:${opacity.toFixed(2)}">${esc(t.name)}</span>`;
      }).join('');
      return `<div class="ov-row ov-tags-wrap ov-tag-cloud">${cloud}</div>${shuffleBar}`;
    }

    const ribbon = tags.map(t => `<span class="ov-tag${state.openTag === t.name ? ' active' : ''}" data-tag="${esc(t.name)}">${esc(t.name)} <span class="ov-tag-count">${t.count}</span></span>`).join('');
    return `<div class="ov-row ov-tags-wrap">${ribbon}</div>${shuffleBar}`;
  }

  function world() {
    if (!lists) return title('Release years, tags and', 'countries') + listsNote();
    if (lists.error) return '';
    const region = new Intl.DisplayNames(['en-GB'], { type: 'region' });
    const country = c => { try { return region.of(c); } catch (e) { return c; } };
    const missing = lists.titles_seen - lists.titles_with_meta;
    return title('When your titles', 'came out') + `<div class="ov-card">${lists.decades.length ? bars(lists.decades.map(d => [d.decade + 's', d.count, num(d.count)])) : empty()}</div>`
      + title('Your top', 'tags') + (lists.tags.length ? `<div class="ov-card">${renderTags()}${tagPanel()}</div>` : empty('MDBList returned no tags.'))
      + title('Where they were', 'made') + (lists.countries.length ? `<div class="ov-card">${bars(lists.countries.map(c => [country(c.code), c.count, num(c.count)]))}</div>` : empty('MDBList returned no countries.'))
      + (missing > 0 ? `<div class="ov-dim">No MDBList details for ${num(missing)} of ${num(lists.titles_seen)} titles.</div>` : '');
  }

  function recap(kind) {
    const r = data[kind][state[kind]];
    const stat = (k, v) => `<div><div class="ov-dim">${k}</div><b class="ov-num">${v}</b></div>`;
    const items = [
      ...r.shows.map(s => `<div class="ov-item">${seriesPoster(s.title, 'sm')}<div><b>${esc(s.title)}</b><div class="ov-dim">${s.episodes} eps · ${hm(s.mins)}</div></div></div>`),
      ...r.movies.map(m => `<div class="ov-item">${moviePoster(m.title, 'sm')}<div><b>${esc(m.title)}</b><div class="ov-dim">Movie${m.mins ? ' · ' + hm(m.mins) : ''}</div></div></div>`),
    ];
    return title(`Your ${kind},`, 'recapped') + `<div class="ov-card">
      <div class="ov-row between">${toggle(kind, [['last', 'Last ' + kind], ['this', 'This ' + kind]])}
        <span class="ov-dim">${day(r.start)} – ${day(r.end)}</span></div>
      <div class="ov-row between ov-gap">${stat('Total', hm(r.mins))}${stat('TV', hm(r.tv_mins))}${stat('Movies', hm(r.movie_mins))}
        ${stat('Active days', r.active_days)}${stat('Busiest day', r.best_day ? hm(r.best_day.mins) : '—')}</div>
      ${items.length ? `<div class="ov-grid ov-gap">${items.join('')}</div>` : ''}</div>`;
  }

  function genres() {
    const g = data.genres, sum = g.reduce((a, x) => a + x.count, 0);
    if (!sum) return '';
    return title('Your top', 'genres') + `<div class="ov-card">
      <div class="ov-stack">${g.map((x, i) => `<div style="flex:${x.count};background:${COLORS[i]}">${Math.round(x.count / sum * 100)}%</div>`).join('')}</div>
      <div class="ov-row">${g.map((x, i) => `<span class="ov-dim"><i class="ov-dot" style="background:${COLORS[i]}"></i>${esc(x.name)} ${x.count}</span>`).join('')}</div></div>`;
  }

  function directors() {
    const list = (base.top_directors || []).slice(0, 6);
    const films = d => d.titles.slice(0, 5).map(t => moviePoster(t.replace(/ \(\d{4}\)$/, ''), '', (t.match(/\((\d{4})\)$/) || [])[1])).join('');
    return title('Most-watched', 'directors') + (list.length ? `<div class="ov-grid">${list.map((d, i) =>
      `<div class="ov-card"><b>${i + 1}. ${esc(d.name)}</b><div class="ov-dim">${d.count} films</div><div class="ov-films">${films(d)}</div></div>`).join('')}</div>` : empty()) +
      `<div class="ov-grid ov-gap"><div class="ov-card"><h3>Favourite actors</h3><div id="ovActors"></div></div>
        <div class="ov-card"><h3>Top studios</h3><div id="ovStudios"></div></div></div>`;
  }

  function taste() {
    let out = '';
    if (data.classics.length) {
      out += title('Your favourite', 'classics') + `<div class="ov-dim">Movies 25 years or older, by your rating</div>
        <div class="ov-posters">${data.classics.map(m => `<div>${moviePoster(m.title, '', m.year)}<div class="ov-small">★ ${m.rating} ${esc(m.title)}</div><div class="ov-dim">${m.year}</div></div>`).join('')}</div>`;
    }
    const list = (cls, head, rows) => `<div class="ov-card ${cls}"><h3>${head}</h3>${rows.length ? rows.map(r =>
      `<div class="ov-line"><span>${esc(r.title)} <span class="ov-dim">${r.mine} vs ${r.community}</span></span><b>${r.gap > 0 ? '+' : ''}${r.gap}</b></div>`).join('') : empty('None with a gap of 2 points or more.')}</div>`;
    out += title('Your taste vs the', 'community');
    out += data.community_known
      ? `<div class="ov-grid">${list('up', 'Rated higher than average', data.higher)}${list('down', 'Rated lower than average', data.lower)}</div>
         <div class="ov-dim">Compared on ${num(data.community_known)} of your ${num(data.ratings.count)} ratings.</div>`
      : empty('No community scores cached yet. Press Refresh Analysis on the Taste profile page, then come back.');
    return out;
  }

  function binge() {
    const b = data.binge;
    return title('Your binge', 'report') + `<div class="ov-grid">
      <div class="ov-card"><div class="ov-clock small">${b.days}</div><div>binge days in the last 12 months</div>
        <div class="ov-dim">4 or more episodes of one show in a day</div>
        <div class="ov-row ov-gap"><span><b>${b.average}</b> <span class="ov-dim">episodes per binge</span></span>
        <span><b>${b.weekday || '—'}</b> <span class="ov-dim">peak day</span></span></div></div>
      <div class="ov-card"><h3>Biggest single-day binges</h3>${b.biggest.length ? b.biggest.map(x =>
        `<div class="ov-item">${seriesPoster(x.title, 'sm')}<div><b>${esc(x.title)}</b><div class="ov-dim">${day(x.date)}</div></div><b class="ov-end">${x.episodes} eps</b></div>`).join('') : empty()}</div></div>`;
  }

  function networks() {
    const n = data.networks;
    return title('Your top', 'networks') + (n.length ? `<div class="ov-nets">${n.map((x, i) =>
      `<div class="${i < 2 ? 'big' : ''}" style="border-color:${COLORS[i % COLORS.length]}">${logos[x.name] ? `<span class="ov-logo"><img src="/api/tmdb/image/w154${esc(logos[x.name])}" alt="" loading="lazy" onerror="this.parentNode.remove()"></span>` : ''}<b>${esc(x.name)}</b><span class="ov-dim">${x.count} show${x.count > 1 ? 's' : ''}</span></div>`).join('')}</div>` : empty());
  }

  function habits() {
    const names = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
    const dist = data.ratings.dist, max = Math.max(1, ...dist);
    const month = m => new Date(m + '-01T00:00:00').toLocaleDateString('en-GB', { month: 'short', year: '2-digit' });
    return title('How you', 'watch and rate') + `<div class="ov-grid">
      <div class="ov-card"><h3>Day of week</h3>${bars(data.weekday_mins.map((m, i) => [names[i], m, Math.round(m / 60) + 'h']))}</div>
      <div class="ov-card"><h3>Your ratings</h3><div class="ov-hist">${dist.map((v, i) =>
        `<div title="${v} rated ${i + 1}"><i style="height:${v / max * 150}px"></i><span class="ov-dim">${i + 1}</span></div>`).join('')}</div></div>
      <div class="ov-card"><h3>First time vs rewatched</h3>${bars([['First', data.first_plays, num(data.first_plays)], ['Again', data.repeat_plays, num(data.repeat_plays)]])}</div></div>`
      + title('When you', 'watched') + `<div class="ov-grid">
      <div class="ov-card"><h3>By year</h3>${bars(data.years.map(y => [y.year, y.mins, Math.round(y.mins / 60) + 'h']))}</div>
      <div class="ov-card"><h3>Last 12 active months</h3>${bars(data.months.map(m => [month(m.month), m.mins, Math.round(m.mins / 60) + 'h']))}</div></div>`;
  }

  function ranking(head, list) {
    if (!list.length) return '';
    const [first, ...rest] = list;
    const line = s => `${s.episodes} episodes · ${hm(s.mins)}`;
    return title('Most-watched shows,', head) + `<div class="ov-card ov-top"><span class="ov-rank">1</span>
      <div><div class="ov-name">${esc(first.title)}</div><div class="ov-dim">${line(first)}</div></div>${seriesPoster(first.title, 'lg ov-end')}</div>
      <div class="ov-grid">${rest.map((s, i) => `<div class="ov-card ov-item">${seriesPoster(s.title, 'sm')}
        <div><b>${esc(s.title)}</b><div class="ov-dim">${line(s)}</div></div><span class="ov-rank small ov-end">${i + 2}</span></div>`).join('')}</div>`;
  }

  function rewatched() {
    if (!data.rewatched.length) return '';
    return title('Most-rewatched', 'movies') + `<div class="ov-grid">${data.rewatched.map(m =>
      `<div class="ov-card ov-item">${moviePoster(m.title, 'sm')}<div><b>${esc(m.title)}</b><div class="ov-dim">${m.plays} plays${m.mins ? ' · ' + hm(m.mins) : ''}</div></div></div>`).join('')}</div>`;
  }

  function draw() {
    $('ov').innerHTML = hero() + viewerType() + heatmap() + split() + almost() + recap('month') + recap('week') + genres() +
      directors() + taste() + binge() + networks() + habits() + world() +
      ranking('last 12 months', data.shows_recent) + ranking('all time', data.shows_all) + rewatched();
    const scroll = document.querySelector('#ov .ov-scroll');
    requestAnimationFrame(() => { scroll.scrollLeft = scroll.scrollWidth; }); // newest weeks first on narrow screens
    renderRankedList('ovActors', base.top_actors || [], 'name', a => a.count + ' films', true);
    renderRankedList('ovStudios', base.top_studios || [], 'name', s => s.count + ' films');
    bindTagClicks();
    loadVtBg();
  }

  window.ovSet = function (group, value) {
    state[group] = value;
    draw();
  };

  window.loadOverview = async function (userId, stats) {
    const r = await fetch(`/api/stats/${userId}/overview`);
    if (!r.ok) throw new Error(`Overview HTTP ${r.status}`);
    data = await r.json();
    base = stats;
    lists = null;
    logos = {};
    const mine = ++seq;
    draw();
    fetch(`/api/highlights/${userId}/network-logos`)
      .then(res => res.ok ? res.json() : null)
      .then(res => {
        if (mine !== seq || !res || !Object.keys(res.logos).length) return;
        logos = res.logos;
        const y = window.scrollY;
        draw();
        window.scrollTo(0, y);
      })
      .catch(() => {});
    // Simkl/MDBList sections load after the rest of the page
    fetch(`/api/stats/${userId}/lists`)
      .then(res => { if (!res.ok) throw new Error(`HTTP ${res.status}`); return res.json(); })
      .catch(e => ({ error: `Lists could not be loaded (${e.message}).` }))
      .then(res => {
        if (mine !== seq) return;
        lists = res;
        const y = window.scrollY;
        // draw() runs while the panel is visible by now; keep the reader's place
        draw();
        window.scrollTo(0, y);
      });
  };
})();
