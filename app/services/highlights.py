"""Data for the hero cards added across the suite.

Read-only. Built from the local database, the library cache and data the
suite already fetches. Nothing here writes to Emby, Simkl or MDBList.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import httpx
import structlog
from sqlalchemy import select

from app.models.schema import QueueItem, WatchHistory
from app.services.watch_stats.overview import _longest_streak, build_plays
from app.utils.library_cache import LibraryCache
from app.utils.redis_cache import get_redis

log = structlog.get_logger()

EPISODE_MILESTONES = (100, 250, 500, 1000, 2000, 3000, 4000, 5000, 7500, 10000, 15000, 20000)
MOVIE_MILESTONES = (50, 100, 250, 500, 750, 1000, 1500, 2000, 3000, 5000)


async def history_rows(db, user_id: int, tz_minutes: int = 0) -> list:
    """Watch history with watched_at shifted to the viewer's local time.

    tz_minutes follows JavaScript's getTimezoneOffset(): UTC minus local.
    """
    rows = (await db.execute(
        select(WatchHistory).where(WatchHistory.user_id == user_id)
    )).scalars().all()
    shift = timedelta(minutes=tz_minutes)
    return await name_rows([SimpleNamespace(
        item_type=r.item_type, title=r.title, series_name=r.series_name,
        season_number=r.season_number, episode_number=r.episode_number,
        watched_at=r.watched_at - shift, runtime_minutes=r.runtime_minutes,
        genres=r.genres, emby_id=r.emby_id, imdb_id=r.imdb_id,
        tmdb_id=r.tmdb_id, tvdb_id=r.tvdb_id, source=r.source,
    ) for r in rows])


async def library_item(tv: bool, name: str, ids: tuple) -> dict | None:
    """The movie or series in the library matching a title or its provider IDs.

    Imported history often has IDs but no Emby ID, and movies are not indexed
    by title alone, so IDs are needed to find them.
    """
    want = "series" if tv else "movie"
    if tv and name:
        hit = await LibraryCache.find_by_title(name)
        if hit and str(hit.get("type", "")).lower() == want:
            return hit
    for kind, value in zip(("Imdb", "Tvdb", "Tmdb"), ids):
        if value:
            hit = await LibraryCache.find_by_provider_id(kind, str(value))
            # TMDB numbers are reused between movies and shows
            if hit and str(hit.get("type", "")).lower() == want:
                return hit
    return None


def _named(value) -> str:
    value = (value or "").strip()
    return "" if value.lower() == "unknown" else value


async def name_rows(rows: list) -> list:
    """Give untitled rows their library title where their IDs identify them.

    Rows that stay untitled still count as plays; they are only left out where
    a title has to be shown.
    """
    seen: dict = {}
    for r in rows:
        tv = r.item_type == "episode"
        if _named(r.series_name if tv else r.title) or (tv and _named(r.title)):
            continue
        key = (tv, r.imdb_id, r.tvdb_id, r.tmdb_id)
        if key not in seen:
            hit = await library_item(tv, "", key[1:]) if any(key[1:]) else None
            seen[key] = (hit or {}).get("title") or ""
        if seen[key]:
            if tv:
                r.series_name = seen[key]
            else:
                r.title = seen[key]
    return rows


def title_refs(rows: list) -> dict:
    """For each title: the IDs and Emby ID its history rows carry."""
    refs: dict = {}
    for r in rows:
        tv = r.item_type == "episode"
        name = (r.series_name or r.title) if tv else r.title
        ref = refs.setdefault((tv, (name or "").lower()), {"ids": [], "emby_id": None})
        ids = (r.imdb_id, r.tvdb_id, r.tmdb_id, r.source)
        if any(ids[:3]) and ids not in ref["ids"] and len(ref["ids"]) < 6:
            ref["ids"].append(ids)
        ref["emby_id"] = ref["emby_id"] or r.emby_id
    return refs


async def _tmdb_poster(tv: bool, ids: list) -> str | None:
    """A TMDB poster for something that is not in the library (kept 30 days)."""
    from app.utils.tmdb_client import TMDB_BASE, _get_api_key

    api_key = await _get_api_key()
    if not api_key:
        return None
    r = await get_redis()
    for imdb, _tvdb, tmdb, source in ids[:3]:
        # An Emby-imported episode carries the episode's TMDB ID, not the show's
        if tv and source == "backfill_emby":
            tmdb = None
        if not imdb and not tmdb:
            continue
        key = f"highlights:poster:{'tv' if tv else 'movie'}:{imdb or tmdb}"
        path = await r.get(key)
        if path is None:
            kind = "tv" if tv else "movie"
            try:
                async with httpx.AsyncClient(timeout=8) as client:
                    async def fetch(url, **params):
                        res = await client.get(f"{TMDB_BASE}{url}", params={"api_key": api_key, **params})
                        res.raise_for_status()
                        return res.json()

                    if imdb:
                        found = await fetch(f"/find/{imdb}", external_source="imdb_id")
                        hits = found.get(f"{kind}_results") or []
                        episode = found.get("tv_episode_results") or []
                        if tv and not hits and episode:
                            hits = [await fetch(f"/tv/{int(episode[0]['show_id'])}")]
                        data = hits[0] if hits else {}
                    else:
                        data = await fetch(f"/{kind}/{int(tmdb)}")
            except Exception as e:
                log.debug("highlights.poster_failed", error=type(e).__name__)
                continue
            path = data.get("poster_path") or ""
            await r.setex(key, 30 * 86400, path)
        if path:
            return f"/api/tmdb/image/w300{path}"
    return None


async def find_art(tv: bool, name: str, refs: dict, remote: bool = False) -> tuple:
    """(Emby id, fallback poster URL) for a title. Series art beats an episode still."""
    ref = refs.get((tv, (name or "").lower())) or {"ids": [], "emby_id": None}
    for ids in ref["ids"] or [(None, None, None, None)]:
        hit = await library_item(tv, name, ids[:3])
        if hit and hit.get("emby_id"):
            return hit["emby_id"], None
    poster = await _tmdb_poster(tv, ref["ids"]) if remote else None
    return ref["emby_id"], poster


async def art_pool(plays: list[dict], refs: dict, limit: int = 8) -> list[str]:
    """Distinct artwork ids for the most recent titles."""
    out: list[str] = []
    seen: set = set()
    for p in sorted(plays, key=lambda x: x["day"], reverse=True):
        k = (p["tv"], p["name"])
        if k in seen:
            continue
        seen.add(k)
        eid, _ = await find_art(p["tv"], p["name"], refs)
        if eid:
            out.append(eid)
        if len(out) >= limit or len(seen) >= 30:
            break
    return out


def time_badges(rows: list, plays: list[dict]) -> list[str]:
    """Trait badges for one period."""
    badges: list[str] = []
    per_day: Counter = Counter(p["day"] for p in plays if p["tv"])
    if per_day:
        day, count = per_day.most_common(1)[0]
        if count >= 4:
            badges.append(f"🍿 Marathon {day.strftime('%A')}")
    # Only live playback has a trustworthy time of day (imports often do not)
    hours = [r.watched_at.hour for r in rows if r.source == "webhook"]
    if hours:
        late = sum(1 for h in hours if h >= 22 or h < 4)
        early = sum(1 for h in hours if 5 <= h < 10)
        evening = sum(1 for h in hours if 18 <= h < 22)
        if late * 2 >= len(hours):
            badges.append("🌙 Late Night Viewer")
        elif early * 2 >= len(hours):
            badges.append("🌅 Early Bird")
        elif evening * 2 >= len(hours):
            badges.append("🌆 Evening Regular")
    movies = sum(1 for p in plays if not p["tv"])
    if movies >= 3:
        badges.append("🎬 Movie Run")
    weekend = sum(1 for p in plays if p["day"].weekday() >= 5)
    if len(plays) >= 4 and weekend * 3 >= len(plays) * 2:
        badges.append("🛋 Weekend Warrior")
    return badges


def streaks(days: list[date], today: date) -> tuple[int, int]:
    """(current, longest). A streak survives until a whole day is missed."""
    if not days:
        return 0, 0
    have = set(days)
    cursor = today if today in have else today - timedelta(days=1)
    current = 0
    while cursor in have:
        current += 1
        cursor -= timedelta(days=1)
    return current, _longest_streak(sorted(have))


def milestones(plays: list[dict], today: date) -> list[dict]:
    """Highest milestone reached for different episodes and movies."""
    out = []
    for is_tv, steps, icon, word in ((True, EPISODE_MILESTONES, "📺", "episode"),
                                     (False, MOVIE_MILESTONES, "🎬", "movie")):
        first: dict = {}
        for p in sorted(plays, key=lambda x: x["day"]):
            if p["tv"] == is_tv:
                first.setdefault(p["key"], p["day"])
        dates = sorted(first.values())
        reached = [s for s in steps if s <= len(dates)]
        if not reached:
            continue
        step = reached[-1]
        out.append({"label": f"{icon} {step:,}th {word}",
                    "fresh": (today - dates[step - 1]).days <= 7})
    return out


def on_this_day(plays: list[dict], today: date) -> dict | None:
    """What was watched about a year (or two, three) ago."""
    by_day: defaultdict = defaultdict(list)
    for p in plays:
        by_day[p["day"]].append(p)
    for years in (1, 2, 3):
        try:
            target = today.replace(year=today.year - years)
        except ValueError:  # 29 February
            target = today.replace(year=today.year - years, day=28)
        for off in (0, -1, 1, -2, 2, -3, 3, -4, 4, -5, 5, -6, 6, -7, 7):
            day = target + timedelta(days=off)
            if day in by_day:
                return {"date": day, "years": years, "exact": off == 0, "plays": by_day[day]}
    return None


async def history_highlights(db, user_id: int, today: date, tz_minutes: int) -> dict:
    rows = await history_rows(db, user_id, tz_minutes)
    plays = build_plays(rows)
    refs = title_refs(rows)
    starts = {
        "today": today,
        "week": today - timedelta(days=today.weekday()),
        "month": today.replace(day=1),
    }
    periods = {}
    for key, start in starts.items():
        sel = [p for p in plays if start <= p["day"] <= today]
        sel_rows = [r for r in rows if start <= r.watched_at.date() <= today]
        periods[key] = {
            "episodes": sum(1 for p in sel if p["tv"]),
            "movies": sum(1 for p in sel if not p["tv"]),
            "shows": len({p["name"] for p in sel if p["tv"]}),
            "mins": sum(p["mins"] for p in sel),
            "badges": time_badges(sel_rows, sel),
            "art": await art_pool(sel, refs),
        }

    current, longest = streaks([p["day"] for p in plays], today)
    otd = on_this_day([p for p in plays if _named(p["name"])], today)
    if otd:
        items: dict = {}
        for p in otd["plays"]:
            entry = items.setdefault((p["tv"], p["name"]), {"title": p["name"], "tv": p["tv"],
                                                            "count": 0, "emby_id": p["emby_id"]})
            entry["count"] += 1
        top = list(items.values())[:6]
        for entry in top:
            entry["emby_id"], entry["poster"] = await find_art(entry["tv"], entry["title"], refs, remote=True)
        otd = {"date": otd["date"].isoformat(), "years": otd["years"], "exact": otd["exact"],
               "items": top, "more": max(0, len(items) - len(top))}

    return {
        "periods": periods,
        "streak": current,
        "longest_streak": longest,
        "milestones": milestones(plays, today),
        "on_this_day": otd,
        "fallback_art": await art_pool(plays, refs),
    }


def rewatch_figures(plays: list[dict]) -> dict:
    """Rewatch totals. A repeat is the same movie or episode on a later day."""
    seen: set = set()
    repeats: list[dict] = []
    plays = [p for p in plays
             if _named(p["name"]) and (not p["tv"] or p["key"][1][2] is not None)]
    for p in sorted(plays, key=lambda x: x["day"]):
        if p["key"] in seen:
            repeats.append(p)
        else:
            seen.add(p["key"])
    per_title: Counter = Counter((p["tv"], p["name"]) for p in repeats)
    ranked = per_title.most_common()
    rate = round(len(repeats) / len(plays) * 100, 1) if plays else 0

    badges = []
    total = len(repeats)
    if total >= 10 and sum(c for _, c in ranked[:3]) >= total * 0.4:
        badges.append("🛋 Comfort Rewatcher")
    if plays and rate < 5:
        badges.append("🌱 Fresh Eyes")
    if total >= 10:
        months = Counter(p["day"].month for p in repeats)
        best = max(range(1, 13), key=lambda m: sum(months[(m - 1 + i) % 12 + 1] for i in range(3)))
        if sum(months[(best - 1 + i) % 12 + 1] for i in range(3)) >= total * 0.4:
            names = [date(2000, (best - 1 + i) % 12 + 1, 1).strftime("%b") for i in (0, 2)]
            badges.append(f"🍂 Seasonal Returner ({names[0]}–{names[1]})")

    champion = None
    if ranked:
        (is_tv, name), count = ranked[0]
        emby_id = next((p["emby_id"] for p in repeats if p["name"] == name and p["tv"] == is_tv), None)
        champion = {"title": name, "tv": is_tv, "count": count, "emby_id": emby_id}
    return {"total": total, "titles": len(per_title), "rate": rate,
            "champion": champion, "badges": badges}


async def rewatch_highlights(db, user_id: int) -> dict:
    rows = await history_rows(db, user_id)
    plays = build_plays(rows)
    refs = title_refs(rows)
    out = rewatch_figures(plays)

    # Cross-reference champion with rewatch service cached suggestions
    # which have richer play_count data from Simkl/MDBList
    try:
        from app.utils.redis_cache import get_redis
        import json as _json
        r = await get_redis()
        raw = await r.get(f"rewatch:suggestions:{user_id}")
        if raw:
            suggestions = _json.loads(raw)
            # Find the item with the highest play_count
            best = None
            for s in suggestions:
                pc = s.get("play_count", 0)
                if pc and (not best or pc > best.get("play_count", 0)):
                    best = s
            # Override champion if the suggestion has a higher play count
            current_count = out["champion"]["count"] if out["champion"] else 0
            if best and best.get("play_count", 0) > current_count:
                is_tv = best.get("item_type", "movie") == "show"
                out["champion"] = {
                    "title": best["title"],
                    "tv": is_tv,
                    "count": best["play_count"],
                    "emby_id": best.get("emby_id"),
                }
    except Exception:
        pass  # Fall back to local history champion

    champ = out["champion"]
    if champ:
        champ["emby_id"], _ = await find_art(champ["tv"], champ["title"], refs)
    out["fallback_art"] = await art_pool(plays, refs)
    return out


async def queue_preview(db, user_id: int, limit: int = 5) -> dict:
    items = (await db.execute(
        select(QueueItem)
        .where(QueueItem.user_id == user_id, QueueItem.played == False)  # noqa: E712
        .order_by(QueueItem.score.desc())
    )).scalars().all()
    out = []
    for i in items[:limit]:
        meta = i.metadata_json or {}
        ids = meta.get("ids") or {}
        out.append({
            "title": i.title, "type": i.item_type, "source": i.source,
            "score": i.score, "emby_id": i.emby_item_id, "year": meta.get("year"),
            "imdb_id": ids.get("imdb"), "tmdb_id": ids.get("tmdb"),
        })
    return {"count": len(items), "items": out}


def taste_figures(ratings: list[dict]) -> dict:
    """Ten-bucket spread plus how far the user sits from community scores."""
    dist = [0] * 10
    for r in ratings:
        dist[min(10, max(1, int(r["rating"] + 0.5))) - 1] += 1
    scored = [r for r in ratings if r["community"]]
    gaps = [r["rating"] - r["community"] for r in scored]
    return {
        "count": len(ratings),
        "average": round(sum(r["rating"] for r in ratings) / len(ratings), 1) if ratings else None,
        "dist": dist,
        "known": len(scored),
        "gap": round(sum(gaps) / len(gaps), 1) if gaps else None,
        "differs_pct": round(sum(1 for g in gaps if abs(g) >= 2) / len(gaps) * 100) if gaps else 0,
        "gems": sum(1 for r in scored if r["rating"] >= 8 and r["community"] < 6.5),
    }
