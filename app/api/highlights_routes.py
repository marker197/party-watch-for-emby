"""Read-only endpoints behind the hero cards added across the suite."""

from __future__ import annotations

import asyncio
import json
import random
from datetime import datetime, timedelta, timezone

import httpx
import structlog
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.schema import User
from app.security.auth import get_current_user, require_user_ownership
from app.services import highlights
from app.services.watch_stats.overview import _load_ratings, build_plays, get_overview
from app.utils.database import get_db
from app.utils.emby_client import EmbyClient
from app.utils.library_cache import LibraryCache
from app.utils.redis_cache import get_redis

log = structlog.get_logger()

router = APIRouter()

TZ = Query(0, ge=-900, le=900)


async def _cached(key: str, ttl: int, build):
    """Read-through Redis cache. A Redis problem just means building again."""
    try:
        r = await get_redis()
        raw = await r.get(key)
        if raw:
            return json.loads(raw)
    except Exception:
        pass
    result = await build()
    try:
        r = await get_redis()
        await r.setex(key, ttl, json.dumps(result))
    except Exception:
        pass
    return result


async def _user(db: AsyncSession, current: User, user_id: int) -> User:
    require_user_ownership(current.id, user_id, "highlights")
    user = (await db.execute(select(User).where(User.id == user_id))).scalar_one_or_none()
    if not user:
        raise HTTPException(404, "User not found")
    return user


def _today(tz: int):
    return (datetime.now(timezone.utc) - timedelta(minutes=tz)).date()


@router.get("/api/highlights/{user_id}/history")
async def history(user_id: int, tz: int = TZ, db: AsyncSession = Depends(get_db),
                  current_user: User = Depends(get_current_user)):
    await _user(db, current_user, user_id)
    today = _today(tz)
    return await _cached(f"highlights:history:v2:{user_id}:{tz}:{today}", 120,
                         lambda: highlights.history_highlights(db, user_id, today, tz))


@router.get("/api/highlights/{user_id}/rewatch")
async def rewatch(user_id: int, db: AsyncSession = Depends(get_db),
                  current_user: User = Depends(get_current_user)):
    await _user(db, current_user, user_id)
    return await _cached(f"highlights:rewatch:v2:{user_id}", 600,
                         lambda: highlights.rewatch_highlights(db, user_id))


@router.get("/api/highlights/{user_id}/queue")
async def queue(user_id: int, db: AsyncSession = Depends(get_db),
                current_user: User = Depends(get_current_user)):
    await _user(db, current_user, user_id)
    return await highlights.queue_preview(db, user_id)


@router.get("/api/highlights/{user_id}/next-airing")
async def next_airing(user_id: int, db: AsyncSession = Depends(get_db),
                      current_user: User = Depends(get_current_user)):
    """The next upcoming item, from the same cached feed as Airing Soon."""
    user = await _user(db, current_user, user_id)
    try:
        from app.api.queue_routes import airing_alerts_svc
        feed = await airing_alerts_svc.get_airing_soon(user, days=30)
    except Exception as e:
        log.warning("highlights.airing_failed", error=str(e)[:120])
        return {"next": None}
    for item in feed.get("items", []):
        if (item.get("days_until_air") is not None) and item["days_until_air"] >= 0:
            return {"next": {k: item.get(k) for k in
                             ("title", "season", "episode", "days_until_air", "media_type")}}
    return {"next": None}


@router.get("/api/highlights/{user_id}/taste")
async def taste(user_id: int, db: AsyncSession = Depends(get_db),
                current_user: User = Depends(get_current_user)):
    await _user(db, current_user, user_id)

    async def build():
        ratings = await _load_ratings(db, user_id)
        out = highlights.taste_figures(ratings)
        art = []
        best = sorted(ratings, key=lambda r: r["rating"], reverse=True)[:60]
        random.shuffle(best)
        for r in best:
            item = await LibraryCache.find_by_title(r["title"], year=None if r["item_type"] == "show" else r["year"])
            if item and item.get("emby_id"):
                art.append(item["emby_id"])
            if len(art) >= 8:
                break
        out["art"] = art
        return out

    return await _cached(f"highlights:taste:{user_id}", 600, build)


@router.get("/api/highlights/{user_id}/nav")
async def nav(user_id: int, tz: int = TZ, db: AsyncSession = Depends(get_db),
              current_user: User = Depends(get_current_user)):
    """Small figures for the navigation ribbon. Local data only."""
    await _user(db, current_user, user_id)
    today = _today(tz)

    async def build():
        rows = await highlights.history_rows(db, user_id, tz)
        plays = build_plays(rows)
        week = today - timedelta(days=today.weekday())
        ratings = await _load_ratings(db, user_id)
        queued = await highlights.queue_preview(db, user_id, 0)
        issues = None
        try:
            from app.api.library_health_routes import _library_health_svc
            user = (await db.execute(select(User).where(User.id == user_id))).scalar_one()
            report = await _library_health_svc.get_report(user)
            issues = (report.get("summary") or {}).get("total_issues")
        except Exception as e:
            log.debug("highlights.nav_health_failed", error=str(e)[:120])
        return {
            "history": sum(1 for p in plays if week <= p["day"] <= today),
            "stats": round(sum(p["mins"] for p in plays) / 60),
            "taste": highlights.taste_figures(ratings)["average"],
            "queue": queued["count"],
            "health": issues,
        }

    return await _cached(f"highlights:nav:{user_id}:{tz}:{today}", 300, build)


@router.get("/api/highlights/{user_id}/library")
async def library(user_id: int, db: AsyncSession = Depends(get_db),
                  current_user: User = Depends(get_current_user)):
    """How complete the library's metadata is (provider IDs and posters)."""
    user = await _user(db, current_user, user_id)

    async def build():
        if not user.emby_user_id:
            return {"total": 0}
        emby = EmbyClient()
        try:
            resp = await emby.get_items(user_id=user.emby_user_id, item_type="Movie,Series",
                                        fields="ProviderIds", recursive=True, limit=20000)
        finally:
            await emby.close()
        items = resp.get("Items", [])
        no_ids = no_poster = 0
        for i in items:
            if not (i.get("ImageTags") or {}).get("Primary"):
                no_poster += 1
            if not i.get("ProviderIds"):
                # The bulk endpoint can omit IDs for series, so check the cache too
                hit = await LibraryCache.find_by_title(i.get("Name") or "", year=i.get("ProductionYear"))
                if not (hit and hit.get("provider_ids")):
                    no_ids += 1
        art = [i["Id"] for i in random.sample(items, min(8, len(items)))]
        return {"total": len(items), "missing_ids": no_ids, "missing_posters": no_poster,
                "matched_pct": round((len(items) - no_ids) / len(items) * 100, 1) if items else 0,
                "art": art}

    try:
        return await _cached(f"highlights:library:{user_id}", 1800, build)
    except Exception as e:
        log.warning("highlights.library_failed", error=str(e)[:120])
        raise HTTPException(502, "Could not read the Emby library")


@router.get("/api/highlights/{user_id}/services")
async def services(user_id: int, db: AsyncSession = Depends(get_db),
                   current_user: User = Depends(get_current_user)):
    """One headline figure per service, from data already held locally."""
    from app.api.mdblist_routes import _get_setting
    from app.models.schema import UserRating

    await _user(db, current_user, user_id)
    stats = await LibraryCache.get_stats()
    ratings = (await db.execute(
        select(func.count(UserRating.id))
        .where(UserRating.user_id == user_id, UserRating.season_number.is_(None))
    )).scalar() or 0
    lists = 0
    try:
        r = await get_redis()
        raw = await r.get("mdblist_synced_lists") or await _get_setting(db, "mdblist_synced_lists", "[]")
        lists = len(json.loads(raw or "[]"))
    except Exception:
        pass
    return {
        "emby_items": (stats.get("movies") or 0) + (stats.get("series") or 0),
        "ratings": ratings,
        "mdblist_lists": lists,
    }


@router.get("/api/highlights/{user_id}/discussions")
async def discussions(user_id: int, db: AsyncSession = Depends(get_db),
                      current_user: User = Depends(get_current_user)):
    """Latest MDBList comments on the titles watched most recently.

    Only called when the Discussions view is opened; cached for an hour.
    """
    from app.api.mdblist_routes import _discussion_candidates, _is_404
    from app.api.route_helpers import _get_mdblist_key
    from app.utils.mdblist_client import MDBListClient

    user = await _user(db, current_user, user_id)
    key = await _get_mdblist_key(db)
    if not key:
        return {"items": [], "message": "Add an MDBList API key in Settings to see discussions."}

    async def build():
        rows = sorted(await highlights.history_rows(db, user_id),
                      key=lambda x: x.watched_at, reverse=True)
        refs = highlights.title_refs(rows)
        titles: dict = {}
        for row in rows:
            tv = row.item_type == "episode"
            name = (row.series_name or row.title) if tv else row.title
            if name and name.lower() != "unknown" and (tv, name) not in titles:
                titles[(tv, name)] = row
            if len(titles) >= 10:
                break

        client = MDBListClient(api_key=key)

        async def one(tv, name, row):
            ref = refs.get((tv, name.lower())) or {"ids": []}
            cached = None
            for ids in ref["ids"] or [(None, None, None, None)]:
                cached = cached or await highlights.library_item(tv, name, ids[:3])
            pids = (cached or {}).get("provider_ids") or {}
            imdb = pids.get("Imdb") or pids.get("IMDB")
            tmdb = pids.get("Tmdb") or pids.get("TMDB")
            # An Emby-imported episode carries the episode's IDs, not the show's
            if not (tv and row.source == "backfill_emby"):
                imdb, tmdb = imdb or row.imdb_id, tmdb or row.tmdb_id
            provider, media_id = ("imdb", imdb) if imdb else ("tmdb", tmdb)
            if not media_id and not tv:
                return None
            candidates = await _discussion_candidates(
                provider, "show" if tv else "movie", str(media_id or ""),
                str(tmdb) if tmdb else None, row.emby_id, user)
            for prov, mt, val in candidates[:3]:
                try:
                    data = await client._get(f"/discussion/{prov}/{mt}/{val}")
                except Exception as exc:
                    if _is_404(exc):
                        continue
                    log.debug("highlights.discussion_failed", error=str(exc)[:120])
                    return None
                comments = data if isinstance(data, list) else (
                    (data or {}).get("comments") or (data or {}).get("items") or [])
                if not comments:
                    return None
                comments = sorted(comments, key=lambda c: str(c.get("created_at") or c.get("date") or ""),
                                  reverse=True)
                top = comments[0]
                emby_id, poster = await highlights.find_art(tv, name, refs, remote=True)
                return {
                    "title": name, "emby_id": emby_id, "poster": poster, "count": len(comments),
                    "user": top.get("user_name") or top.get("username") or "Anonymous",
                    "date": top.get("created_at") or top.get("date") or "",
                    "text": (top.get("content") or top.get("comment") or top.get("body") or "")[:400],
                    "link": f"/item/{imdb}?type={'show' if tv else 'movie'}" if imdb else None,
                }
            return None

        try:
            found = await asyncio.gather(*[one(tv, n, row) for (tv, n), row in titles.items()],
                                         return_exceptions=True)
        finally:
            await client.close()
        items = [f for f in found if isinstance(f, dict)]
        items.sort(key=lambda x: str(x["date"]), reverse=True)
        return {"items": items, "checked": len(titles)}

    return await _cached(f"highlights:discussions:v2:{user_id}", 3600, build)


@router.get("/api/highlights/list-preview")
async def list_preview(list_id: int = Query(..., ge=1),
                       current_user: User = Depends(get_current_user)):
    """In-library count and a cover image for one Simkl custom list."""
    async def build():
        from app.api.mdblist_routes import get_simkl_list_items_detail
        data = await get_simkl_list_items_detail(slug="", username="me", list_id=list_id)
        emby_id = None
        for item in data.get("items", []):
            if not item.get("in_library"):
                continue
            hit = None
            for kind, value in (("Imdb", item.get("imdb_id")), ("Tmdb", item.get("tmdb_id"))):
                if value and not hit:
                    hit = await LibraryCache.find_by_provider_id(kind, str(value))
            if not hit:
                hit = await LibraryCache.find_by_title(item.get("title") or "", year=item.get("year"))
            if hit and hit.get("emby_id"):
                emby_id = hit["emby_id"]
                break
        return {"total": data.get("total", 0), "in_library": data.get("in_library", 0), "emby_id": emby_id}

    return await _cached(f"highlights:list:{list_id}", 3600, build)


@router.get("/api/highlights/{user_id}/network-logos")
async def network_logos(user_id: int, db: AsyncSession = Depends(get_db),
                        current_user: User = Depends(get_current_user)):
    """TMDB logo for each network on the stats page.

    TMDB has no network search, so each network is looked up through one of
    its shows in the library. Results (including misses) are kept 30 days.
    """
    from app.utils.tmdb_client import TMDB_BASE, _get_api_key

    user = await _user(db, current_user, user_id)
    names = [n["name"] for n in (await get_overview(user)).get("networks", [])]
    api_key = await _get_api_key()
    if not names or not api_key or not user.emby_user_id:
        return {"logos": {}}

    r = await get_redis()
    saved = dict(zip(names, await r.mget([f"highlights:netlogo:{n.lower()}" for n in names])))
    todo = [n for n, v in saved.items() if v is None]
    if todo:
        emby = EmbyClient()
        try:
            resp = await emby.get_items(user_id=user.emby_user_id, item_type="Series",
                                        fields="Studios,ProviderIds", recursive=True, limit=5000)
        finally:
            await emby.close()
        shows: dict = {}
        for i in resp.get("Items", []):
            studios = i.get("Studios") or []
            if not studios:
                continue
            first = studios[0].get("Name") if isinstance(studios[0], dict) else studios[0]
            pids = i.get("ProviderIds") or {}
            tmdb = pids.get("Tmdb") or pids.get("tmdb") or pids.get("TMDB")
            if not tmdb:
                hit = await LibraryCache.find_by_title(i.get("Name") or "")
                hp = (hit or {}).get("provider_ids") or {}
                tmdb = hp.get("Tmdb") or hp.get("TMDB")
            if first and tmdb:
                shows.setdefault(first, []).append(tmdb)

        def flat(s: str) -> str:
            return "".join(c for c in s.lower() if c.isalnum())

        async with httpx.AsyncClient(timeout=10) as client:
            for name in todo:
                logo, answered = "", False
                for tmdb in shows.get(name, [])[:3]:
                    try:
                        res = await client.get(f"{TMDB_BASE}/tv/{int(tmdb)}", params={"api_key": api_key})
                        res.raise_for_status()
                    except Exception:
                        continue
                    answered = True
                    for net in res.json().get("networks", []):
                        a, b = flat(net.get("name", "")), flat(name)
                        if net.get("logo_path") and a and (a in b or b in a):
                            logo = net["logo_path"]
                            break
                    if logo:
                        break
                saved[name] = logo
                if answered:  # do not remember a miss caused by TMDB being unreachable
                    await r.setex(f"highlights:netlogo:{name.lower()}", 30 * 86400, logo)
    return {"logos": {n: v for n, v in saved.items() if v}}
