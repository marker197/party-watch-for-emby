"""Stats sections that need Simkl lists and MDBList metadata.

Simkl: list statuses, anime, episode counts and release years. Follows their
sync rules - one full pull, then only changes since the last one, and only
when /sync/activities says something moved and someone opens the page.
MDBList: its watchlist and dropped shows, plus country and keywords.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections import Counter

import structlog
from sqlalchemy import select

from app.models.schema import User, WatchHistory
from app.services.watch_stats.overview import _emby_movies, _emby_series, build_plays
from app.utils.database import async_session
from app.utils.mdblist_client import MDBListClient
from app.utils.redis_cache import get_redis
from app.utils.secure_redis import secure_get
from app.utils.simkl_client import SimklClient

log = structlog.get_logger()

TYPES = ("shows", "movies", "anime")
ACTIVITY_BLOCK = {"shows": "tv_shows", "movies": "movies", "anime": "anime"}
STATUSES = ("completed", "watching", "plantowatch", "hold", "dropped")
NOISE = re.compile(r"oscar|golden-globe|award|certified|rotten|imdb|metacritic|creditsstinger|emmy|bafta|fresh"
                   r"|trailer|blu.?ray|dvd|dolby|collection|sequel|prequel|^[248]k\b|hdr10")


def _compact(entry: dict, kind: str) -> dict | None:
    media = entry.get("movie") or entry.get("show") or entry.get("anime") or {}
    ids = media.get("ids") or {}
    sid = ids.get("simkl") or ids.get("simkl_id")
    if not sid:
        return None
    return {
        "id": str(sid), "kind": kind, "status": entry.get("status"),
        "title": media.get("title") or "Unknown", "year": media.get("year"),
        "imdb": ids.get("imdb"), "tmdb": str(ids["tmdb"]) if ids.get("tmdb") else None,
        "movie": kind == "movies" or entry.get("anime_type") == "movie",
        "watched": entry.get("watched_episodes_count") or 0,
        "total": entry.get("total_episodes_count") or 0,
        "unaired": entry.get("not_aired_episodes_count") or 0,
    }


def _merge(items: dict, response, kind: str | None = None) -> None:
    """Add a /sync/all-items response (dict by type, or a bare list) to items."""
    if isinstance(response, dict):
        blocks = [(k, response.get(k) or []) for k in TYPES]
    else:
        blocks = [(kind, response or [])]
    for k, entries in blocks:
        for e in entries:
            item = _compact(e, k)
            if item:
                items[f"{k}:{item['id']}"] = item


async def _simkl_library(user: User) -> list[dict] | None:
    """All list items, kept in Redis and topped up with changes only."""
    if not user.simkl_access_token:
        return None
    key = f"stats_simkl:{user.id}"
    redis = await get_redis()
    raw = await redis.get(key)
    snap = json.loads(raw) if raw else None
    simkl = SimklClient(access_token=user.simkl_access_token,
                        refresh_token=user.simkl_refresh_token,
                        token_expires=user.simkl_token_expires)
    try:
        act = await simkl._get_activities_cached()
        if snap and snap["all"] == act.get("all"):
            return list(snap["items"].values())
        full = {"extended": "full"}
        if not snap:
            items: dict = {}
            for kind in TYPES:
                _merge(items, await simkl._get(f"/sync/all-items/{kind}", params=full), kind)
                await asyncio.sleep(1.1)
        else:
            items = snap["items"]
            _merge(items, await simkl._get("/sync/all-items/",
                                           params={**full, "date_from": snap["all"]}))
            # Removals don't appear in a delta: compare ids for that type
            for kind in TYPES:
                block = ACTIVITY_BLOCK[kind]
                now = (act.get(block) or {}).get("removed_from_list")
                if now == snap.get("removed", {}).get(kind):
                    continue
                await asyncio.sleep(1.1)
                ids: dict = {}
                _merge(ids, await simkl._get(f"/sync/all-items/{kind}",
                                             params={"extended": "simkl_ids_only"}), kind)
                if not ids:
                    continue  # unexpected shape: keep what we have
                items = {k: v for k, v in items.items() if v["kind"] != kind or k in ids}
        snap = {
            "all": act.get("all"),
            "removed": {k: (act.get(ACTIVITY_BLOCK[k]) or {}).get("removed_from_list")
                        for k in TYPES},
            "items": items,
        }
        await redis.set(key, json.dumps(snap))
        return list(items.values())
    except Exception as e:
        log.warning("stats_lists.simkl_failed", error=str(e)[:160])
        return list(snap["items"].values()) if snap else None
    finally:
        await simkl.close()


def _ids(entry: dict) -> tuple[str | None, str | None, str]:
    """(imdb, tmdb, title) from any of MDBList's item shapes."""
    obj = entry.get("movie") or entry.get("show") or entry
    ids = obj.get("ids") if isinstance(obj.get("ids"), dict) else {}
    imdb = ids.get("imdb") or obj.get("imdb_id") or obj.get("imdbid")
    tmdb = ids.get("tmdb") or obj.get("tmdb_id") or obj.get("tmdbid")
    return imdb, str(tmdb) if tmdb else None, obj.get("title") or "Unknown"


async def _mdblist_lists(client: MDBListClient) -> dict:
    out = {"watchlist": [], "dropped": []}
    try:
        data = await client.get_watchlist() or {}
        for mtype in ("movies", "shows"):
            for e in data.get(mtype) or []:
                out["watchlist"].append((mtype == "movies", _ids(e)))
    except Exception as e:
        log.warning("stats_lists.mdblist_watchlist_failed", error=str(e)[:120])
    try:
        data = await client.get_dropped() or {}
        entries = data.get("shows") if isinstance(data, dict) else data
        out["dropped"] = [_ids(e) for e in entries or []]
    except Exception as e:
        log.warning("stats_lists.mdblist_dropped_failed", error=str(e)[:120])
    return out


def _meta_key(item: dict) -> str | None:
    ident = item["imdb"] or item["tmdb"]
    return f"{'movie' if item['movie'] else 'show'}:{ident}" if ident else None


def parse_meta(info: dict) -> dict:
    words = info.get("keywords") or info.get("keyword") or []
    names = [w.get("name") if isinstance(w, dict) else w for w in words]
    country = info.get("country")
    if isinstance(country, list):
        country = country[0] if country else None
    return {"country": (country or "").upper()[:2] or None,
            "keywords": [n for n in names if isinstance(n, str)][:60],
            "year": info.get("year") or info.get("release_year")}


async def _metadata(client: MDBListClient | None, items: list[dict]) -> dict:
    """meta key -> {country, keywords, year}. Found entries are kept for good."""
    redis = await get_redis()
    wanted = {_meta_key(i): i for i in items if _meta_key(i)}
    out: dict = {}
    if not wanted:
        return out
    keys = list(wanted)
    for k, raw in zip(keys, await redis.hmget("stats_meta", keys)):
        if raw:
            out[k] = json.loads(raw)
    if client is None:
        return out

    groups: dict = {}
    for k, item in wanted.items():
        if k in out or await redis.get(f"stats_meta_miss:{k}"):
            continue
        provider = "imdb" if item["imdb"] else "tmdb"
        groups.setdefault((provider, k.split(":")[0]), []).append(k)

    for (provider, mtype), missing in groups.items():
        for start in range(0, len(missing), 200):
            chunk = missing[start:start + 200]
            ids = [k.split(":", 1)[1] for k in chunk]
            try:
                resp = await client._post(f"/{provider}/{mtype}/",
                                          {"ids": ids, "append_to_response": ["keyword"]})
            except Exception as e:
                log.warning("stats_lists.mdblist_batch_failed", error=str(e)[:160])
                return out
            if isinstance(resp, dict):
                resp = next((v for v in resp.values() if isinstance(v, list)), [resp])
            found = {}
            for info in resp or []:
                imdb, tmdb, _ = _ids(info)
                if not imdb and str(info.get("id", "")).startswith("tt"):
                    imdb = info["id"]
                ident = imdb if provider == "imdb" else (tmdb or str(info.get("id") or ""))
                k = f"{mtype}:{ident}"
                if k in chunk:
                    found[k] = parse_meta(info)
            if found:
                await redis.hset("stats_meta", mapping={k: json.dumps(v) for k, v in found.items()})
                out.update(found)
            else:
                log.warning("stats_lists.mdblist_batch_unmatched", sent=len(chunk),
                            sample=str(resp)[:300])
            for k in set(chunk) - set(found):
                await redis.setex(f"stats_meta_miss:{k}", 86400, "1")
    return out


def compute(library: list[dict], mdb: dict, meta: dict) -> dict:
    """Pure aggregation, no I/O. `meta` is keyed by _meta_key."""
    # MDBList's dropped/watchlist are folded in on top of Simkl
    dropped = {x for d in mdb["dropped"] for x in d[:2] if x}
    for i in library:
        if not i["movie"] and (i["imdb"] in dropped or i["tmdb"] in dropped):
            i["status"] = "dropped"
    known = {x for i in library for x in (i["imdb"], i["tmdb"]) if x}
    extra = Counter(movie for movie, (imdb, tmdb, _) in mdb["watchlist"]
                    if imdb not in known and tmdb not in known)

    counts = {k: {s: 0 for s in STATUSES} for k in TYPES}
    for i in library:
        if i["status"] in STATUSES:
            counts[i["kind"]][i["status"]] += 1
    counts["movies"]["plantowatch"] += extra[True]
    counts["shows"]["plantowatch"] += extra[False]

    almost = []
    for i in library:
        left = i["total"] - i["unaired"] - i["watched"]
        if not i["movie"] and i["status"] == "watching" and i["watched"] and 0 < left <= 10:
            almost.append({"title": i["title"], "left": left, "watched": i["watched"],
                           "aired": i["total"] - i["unaired"],
                           "imdb": i["imdb"], "tmdb": i["tmdb"]})

    seen = [i for i in library
            if i["status"] in ("completed", "watching", "hold", "dropped")
            and (i["movie"] or i["watched"])]
    decades: Counter = Counter()
    countries: Counter = Counter()
    tags: Counter = Counter()
    tag_titles: dict[str, list] = {}
    with_meta = 0
    for i in seen:
        m = meta.get(_meta_key(i) or "") or {}
        year = i["year"] or m.get("year")
        if year:
            decades[int(year) // 10 * 10] += 1
        if m:
            with_meta += 1
        if m.get("country"):
            countries[m["country"]] += 1
        for w in set(m.get("keywords") or []):
            if not NOISE.search(w.lower()):
                clean = w.replace("-", " ")
                tags[clean] += 1
                tag_titles.setdefault(clean, []).append({
                    "title": i["title"], "year": i["year"],
                    "movie": i["movie"],
                })

    top_tags = tags.most_common(2000)
    return {
        "counts": counts,
        "almost": sorted(almost, key=lambda x: (x["left"], x["title"]))[:9],
        "decades": [{"decade": d, "count": c} for d, c in sorted(decades.items())],
        "countries": [{"code": k, "count": c} for k, c in countries.most_common(8)],
        "tags": [{"name": k, "count": c, "titles": tag_titles.get(k, [])}
                 for k, c in top_tags],
        "titles_seen": len(seen),
        "titles_with_meta": with_meta,
    }


async def get_lists(user: User) -> dict:
    library = await _simkl_library(user)
    if library is None:
        return {"error": "Simkl lists could not be loaded. Check the Simkl link in Settings."}

    api_key = await secure_get("mdblist_api_key")
    client = MDBListClient(api_key=api_key) if api_key else None
    try:
        mdb = await _mdblist_lists(client) if client else {"watchlist": [], "dropped": []}
        seen = [i for i in library if i["status"] != "plantowatch"]
        meta = await _metadata(client, seen)
    finally:
        if client:
            await client.close()

    result = compute(library, mdb, meta)

    # Anime watch time, so it can be split out from TV
    async with async_session() as db:
        rows = (await db.execute(
            select(WatchHistory).where(WatchHistory.user_id == user.id,
                                       WatchHistory.item_type == "episode")
        )).scalars().all()
        plays = build_plays(rows)
    anime = {i["title"].lower() for i in library if i["kind"] == "anime"}
    result["anime_mins"] = sum(p["mins"] for p in plays if p["name"].lower() in anime)
    result["anime_episodes"] = len({p["key"] for p in plays if p["name"].lower() in anime})

    # Emby IDs for posters: almost-caught-up and tag titles
    series = await _emby_series(user)
    movies = await _emby_movies(user)
    for a in result["almost"]:
        a["emby_id"] = series.get(a["title"].lower(), {}).get("id")
    for tag in result["tags"]:
        for t in tag["titles"]:
            name = t["title"].lower()
            if t["movie"]:
                t["emby_id"] = movies.get(f"{name} ({t['year']})" if t.get("year") else name) or movies.get(name)
            else:
                t["emby_id"] = series.get(name, {}).get("id")
    return result
