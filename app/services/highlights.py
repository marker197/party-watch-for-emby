"""Data for the hero cards added across the suite.

Read-only. Built from the local database, the library cache and data the
suite already fetches. Nothing here writes to Emby, Simkl or MDBList.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import structlog
from sqlalchemy import select

from app.models.schema import QueueItem, WatchHistory
from app.services.watch_stats.overview import _longest_streak, build_plays
from app.utils.library_cache import LibraryCache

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
    return [SimpleNamespace(
        item_type=r.item_type, title=r.title, series_name=r.series_name,
        season_number=r.season_number, episode_number=r.episode_number,
        watched_at=r.watched_at - shift, runtime_minutes=r.runtime_minutes,
        genres=r.genres, emby_id=r.emby_id, imdb_id=r.imdb_id,
        tmdb_id=r.tmdb_id, source=r.source,
    ) for r in rows]


async def art_id(name: str, is_tv: bool, fallback: str | None = None) -> str | None:
    """Emby id to use for artwork. Series art beats an episode still."""
    if is_tv and name:
        item = await LibraryCache.find_by_title(name)
        if item and item.get("emby_id"):
            return item["emby_id"]
    return fallback


async def art_pool(plays: list[dict], limit: int = 8) -> list[str]:
    """Distinct artwork ids for the most recent titles."""
    out: list[str] = []
    seen: set = set()
    for p in sorted(plays, key=lambda x: x["day"], reverse=True):
        k = (p["tv"], p["name"])
        if k in seen:
            continue
        seen.add(k)
        eid = await art_id(p["name"], p["tv"], p["emby_id"])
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
            "art": await art_pool(sel),
        }

    current, longest = streaks([p["day"] for p in plays], today)
    otd = on_this_day(plays, today)
    if otd:
        items: dict = {}
        for p in otd["plays"]:
            entry = items.setdefault((p["tv"], p["name"]), {"title": p["name"], "tv": p["tv"],
                                                            "count": 0, "emby_id": p["emby_id"]})
            entry["count"] += 1
        top = list(items.values())[:6]
        for entry in top:
            entry["emby_id"] = await art_id(entry["title"], entry["tv"], entry["emby_id"])
        otd = {"date": otd["date"].isoformat(), "years": otd["years"], "exact": otd["exact"],
               "items": top, "more": max(0, len(items) - len(top))}

    return {
        "periods": periods,
        "streak": current,
        "longest_streak": longest,
        "milestones": milestones(plays, today),
        "on_this_day": otd,
        "fallback_art": await art_pool(plays),
    }


def rewatch_figures(plays: list[dict]) -> dict:
    """Rewatch totals. A repeat is the same movie or episode on a later day."""
    seen: set = set()
    repeats: list[dict] = []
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
    plays = build_plays(await history_rows(db, user_id))
    out = rewatch_figures(plays)
    champ = out["champion"]
    if champ:
        champ["emby_id"] = await art_id(champ["title"], champ["tv"], champ["emby_id"])
    out["fallback_art"] = await art_pool(plays)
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
