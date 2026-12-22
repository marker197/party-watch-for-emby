"""Stats overview page data.

Built from the local watch_history and user_ratings tables, plus Emby for
poster IDs and series studios. Community scores come from the MDBList Redis
cache only, so this never spends MDBList API quota.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

import structlog
from sqlalchemy import select

from app.models.schema import User, UserRating, WatchHistory
from app.utils.database import async_session
from app.utils.emby_client import EmbyClient
from app.utils.redis_cache import get_redis

log = structlog.get_logger()

CACHE_TTL = 600
BINGE_MIN_EPISODES = 4
DAY_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def build_plays(rows) -> list[dict]:
    """One play per title/episode per day (backfill sources overlap)."""
    seen: dict[tuple, dict] = {}
    for r in sorted(rows, key=lambda x: x.watched_at):
        is_ep = r.item_type == "episode"
        if is_ep:
            name = r.series_name or r.title or "Unknown"
            key = (name.lower(), r.season_number, r.episode_number)
        else:
            name = r.title or "Unknown"
            key = (name.lower(),)
        day = r.watched_at.date()
        k = (is_ep, key, day)
        genres = [g.strip() for g in (r.genres or "").split(",") if g.strip()]
        play = seen.get(k)
        if play is None:
            seen[k] = {
                "tv": is_ep, "name": name, "key": (is_ep, key), "day": day,
                "mins": r.runtime_minutes or 0, "genres": genres,
                "emby_id": r.emby_id,
            }
        else:
            # Fill gaps from the duplicate row
            play["mins"] = play["mins"] or (r.runtime_minutes or 0)
            play["genres"] = play["genres"] or genres
            play["emby_id"] = play["emby_id"] or r.emby_id
    return list(seen.values())


def _top_shows(plays, limit: int | None = 10) -> list[dict]:
    mins: Counter = Counter()
    eps: defaultdict = defaultdict(set)
    for p in plays:
        if p["tv"]:
            mins[p["name"]] += p["mins"]
            eps[p["name"]].add(p["key"])
    ordered = sorted(eps, key=lambda n: (mins[n], len(eps[n])), reverse=True)
    return [{"title": n, "mins": mins[n], "episodes": len(eps[n])} for n in ordered[:limit]]


def _recap(plays, start: date, end: date) -> dict:
    """Totals for start..end inclusive."""
    sel = [p for p in plays if start <= p["day"] <= end]
    days: Counter = Counter()
    movies: dict[str, dict] = {}
    for p in sel:
        days[p["day"]] += p["mins"]
        if not p["tv"]:
            movies[p["name"]] = {"title": p["name"], "mins": p["mins"], "emby_id": p["emby_id"]}
    best = days.most_common(1)
    return {
        "start": start.isoformat(), "end": end.isoformat(),
        "mins": sum(p["mins"] for p in sel),
        "tv_mins": sum(p["mins"] for p in sel if p["tv"]),
        "movie_mins": sum(p["mins"] for p in sel if not p["tv"]),
        "active_days": len(days),
        "best_day": {"date": best[0][0].isoformat(), "mins": best[0][1]} if best else None,
        "shows": _top_shows(sel, None),
        "movies": sorted(movies.values(), key=lambda m: m["mins"], reverse=True),
    }


def _longest_streak(days: list[date]) -> int:
    best = run = 0
    prev = None
    for d in days:
        run = run + 1 if prev and (d - prev).days == 1 else 1
        best = max(best, run)
        prev = d
    return best


def compute(plays: list[dict], ratings: list[dict], today: date) -> dict:
    """Pure aggregation, no I/O."""
    movie_plays = [p for p in plays if not p["tv"]]
    tv_plays = [p for p in plays if p["tv"]]
    total = sum(p["mins"] for p in plays)
    days = sorted({p["day"] for p in plays})
    year_start = today - timedelta(days=364)
    recent = [p for p in plays if p["day"] >= year_start]

    day_mins: Counter = Counter()
    weekday_mins = [0] * 7
    year_mins: Counter = Counter()
    month_mins: Counter = Counter()
    for p in plays:
        day_mins[p["day"]] += p["mins"]
        weekday_mins[p["day"].weekday()] += p["mins"]
        year_mins[p["day"].year] += p["mins"]
        month_mins[p["day"].strftime("%Y-%m")] += p["mins"]

    heat = []
    cells: defaultdict = defaultdict(lambda: [0, 0])
    for p in recent:
        cells[p["day"]][1 if p["tv"] else 0] += p["mins"] or 1
    for i in range(365):
        d = year_start + timedelta(days=i)
        m, t = cells.get(d, (0, 0))
        heat.append([d.isoformat(), m, t])

    # Genres: each movie or show counts once
    genre_titles: defaultdict = defaultdict(set)
    for p in plays:
        for g in p["genres"]:
            genre_titles[g].add((p["tv"], p["name"]))
    genres = sorted(({"name": g, "count": len(s)} for g, s in genre_titles.items()),
                    key=lambda x: x["count"], reverse=True)[:8]

    # Binges: 4+ different episodes of one show in a day
    day_show: defaultdict = defaultdict(set)
    for p in recent:
        if p["tv"]:
            day_show[(p["day"], p["name"])].add(p["key"])
    binges = [{"date": d.isoformat(), "title": n, "episodes": len(k)}
              for (d, n), k in day_show.items() if len(k) >= BINGE_MIN_EPISODES]
    binge_eps = sum(b["episodes"] for b in binges)
    binge_weekday = Counter(date.fromisoformat(b["date"]).weekday() for b in binges).most_common(1)

    plays_per_movie = Counter(p["name"] for p in movie_plays)
    movie_info = {p["name"]: p for p in movie_plays}
    rewatched = [{"title": n, "plays": c, "mins": movie_info[n]["mins"],
                  "emby_id": movie_info[n]["emby_id"]}
                 for n, c in plays_per_movie.most_common(5) if c > 1]

    # Ratings (title level only)
    dist = [0] * 10
    for r in ratings:
        dist[min(10, max(1, int(r["rating"] + 0.5))) - 1] += 1
    avg = round(sum(r["rating"] for r in ratings) / len(ratings), 1) if ratings else None
    gaps = sorted((
        {"title": r["title"], "year": r["year"], "mine": r["rating"],
         "community": round(r["community"], 1),
         "gap": round(r["rating"] - r["community"], 1)}
        for r in ratings if r["community"]
    ), key=lambda x: x["gap"])
    classics = sorted(
        (r for r in ratings
         if r["item_type"] == "movie" and r["year"] and r["year"] <= today.year - 25),
        key=lambda r: (r["rating"], r["year"]), reverse=True)[:14]

    week_start = today - timedelta(days=today.weekday())
    month_start = today.replace(day=1)
    last_month_end = month_start - timedelta(days=1)

    peak = year_mins.most_common(1)
    return {
        "total_mins": total,
        "movie_mins": sum(p["mins"] for p in movie_plays),
        "tv_mins": sum(p["mins"] for p in tv_plays),
        "movies": len({p["key"] for p in movie_plays}),
        "shows": len({p["name"] for p in tv_plays}),
        "episodes": len({p["key"] for p in tv_plays}),
        "first_day": days[0].isoformat() if days else None,
        "peak_year": {"year": peak[0][0], "mins": peak[0][1]} if peak else None,
        "top_weekday": DAY_NAMES[weekday_mins.index(max(weekday_mins))] if total else None,
        "streak": _longest_streak(days),
        "last30_mins": sum(p["mins"] for p in plays if p["day"] > today - timedelta(days=30)),
        "year_days": len({d for d in days if d.year == today.year}),
        "heat": heat,
        "week": {"last": _recap(plays, week_start - timedelta(days=7), week_start - timedelta(days=1)),
                 "this": _recap(plays, week_start, today)},
        "month": {"last": _recap(plays, last_month_end.replace(day=1), last_month_end),
                  "this": _recap(plays, month_start, today)},
        "genres": genres,
        "binge": {
            "days": len({b["date"] for b in binges}),
            "average": round(binge_eps / len(binges), 1) if binges else 0,
            "weekday": DAY_NAMES[binge_weekday[0][0]] if binge_weekday else None,
            "biggest": sorted(binges, key=lambda b: (b["episodes"], b["date"]), reverse=True)[:5],
        },
        "weekday_mins": weekday_mins,
        "years": [{"year": y, "mins": m} for y, m in sorted(year_mins.items(), reverse=True)[:8]],
        "months": [{"month": k, "mins": month_mins[k]} for k in sorted(month_mins, reverse=True)[:12]],
        "shows_recent": _top_shows(recent),
        "shows_all": _top_shows(plays),
        "rewatched": rewatched,
        "first_plays": len({p["key"] for p in plays}),
        "repeat_plays": len(plays) - len({p["key"] for p in plays}),
        "ratings": {"count": len(ratings), "average": avg, "dist": dist},
        "higher": [g for g in reversed(gaps) if g["gap"] >= 2][:8],
        "lower": [g for g in gaps if g["gap"] <= -2][:8],
        "community_known": len(gaps),
        "classics": [{"title": r["title"], "year": r["year"], "rating": r["rating"]}
                     for r in classics],
    }


async def _load_ratings(db, user_id: int) -> list[dict]:
    rows = (await db.execute(
        select(UserRating).where(UserRating.user_id == user_id,
                                 UserRating.season_number.is_(None))
    )).scalars().all()
    out = [{"title": r.title or "Unknown", "year": r.year, "rating": float(r.rating),
            "item_type": r.item_type, "community": r.simkl_rating,
            "imdb_id": r.imdb_id} for r in rows]

    # Fill community scores from the MDBList cache (no API calls)
    need = [x for x in out if not x["community"] and x["imdb_id"]]
    if need:
        try:
            from app.services.rating_bias_detector.service import RatingBiasDetectorService
            redis = await get_redis()
            saved = await redis.hmget("community_scores", [x["imdb_id"] for x in need])
            for item, score in zip(need, saved):
                if score:
                    item["community"] = float(score)
            need = [x for x in need if not x["community"]]
            keys = [f"mdblist_media_info:imdb:{'show' if x['item_type'] == 'show' else 'movie'}:{x['imdb_id']}"
                    for x in need]
            for item, raw in zip(need, await redis.mget(keys) if keys else []):
                if raw:
                    item["community"] = RatingBiasDetectorService._extract_community_rating(json.loads(raw))
        except Exception as e:
            log.warning("stats_overview.community_failed", error=str(e)[:120])
    return out


async def _emby_series(user: User) -> dict:
    """Series name (lowercase) -> {id, studios}."""
    if not user.emby_user_id:
        return {}
    emby = EmbyClient()
    try:
        resp = await emby.get_items(user_id=user.emby_user_id, item_type="Series",
                                    fields="Studios", recursive=True, limit=5000)
        return {
            (i.get("Name") or "").lower(): {
                "id": i.get("Id"),
                "studios": [s.get("Name") if isinstance(s, dict) else s
                            for s in i.get("Studios", [])],
            }
            for i in resp.get("Items", [])
        }
    except Exception as e:
        log.warning("stats_overview.series_failed", error=str(e)[:120])
        return {}
    finally:
        await emby.close()


async def _emby_movies(user: User) -> dict:
    """"title" and "title (year)" (lowercase) -> Emby id, for posters."""
    if not user.emby_user_id:
        return {}
    emby = EmbyClient()
    try:
        items = await emby.get_all_movies(user_id=user.emby_user_id, fields="ProductionYear")
        ids = {}
        for i in items:
            name = (i.get("Name") or "").lower()
            ids.setdefault(name, i.get("Id"))
            if i.get("ProductionYear"):
                ids[f"{name} ({i['ProductionYear']})"] = i.get("Id")
        return ids
    except Exception as e:
        log.warning("stats_overview.movies_failed", error=str(e)[:120])
        return {}
    finally:
        await emby.close()


async def get_overview(user: User) -> dict:
    cache_key = f"watch_stats_overview_v4:{user.id}"
    try:
        redis = await get_redis()
        cached = await redis.get(cache_key)
        if cached:
            return json.loads(cached)
    except Exception:
        pass

    async with async_session() as db:
        rows = (await db.execute(
            select(WatchHistory).where(WatchHistory.user_id == user.id)
        )).scalars().all()
        ratings = await _load_ratings(db, user.id)
        plays = build_plays(rows)

    result = compute(plays, ratings, datetime.now(timezone.utc).date())

    series = await _emby_series(user)
    # Networks: studios of the shows in watch history
    nets: Counter = Counter()
    for name in {p["name"].lower() for p in plays if p["tv"]}:
        studios = series.get(name, {}).get("studios") or []
        if studios and studios[0]:
            nets[studios[0]] += 1
    result["networks"] = [{"name": n, "count": c} for n, c in nets.most_common(12)]
    result["series_ids"] = {
        s["title"]: series[s["title"].lower()]["id"]
        for s in (result["shows_all"] + result["shows_recent"] + result["binge"]["biggest"]
                  + result["week"]["last"]["shows"] + result["week"]["this"]["shows"]
                  + result["month"]["last"]["shows"] + result["month"]["this"]["shows"])
        if s["title"].lower() in series
    }
    movie_ids = {p["name"].lower(): p["emby_id"] for p in plays
                 if not p["tv"] and p["emby_id"]}
    movie_ids.update(await _emby_movies(user))  # current library ids win
    result["movie_ids"] = movie_ids

    try:
        redis = await get_redis()
        await redis.setex(cache_key, CACHE_TTL, json.dumps(result))
    except Exception:
        pass
    return result
