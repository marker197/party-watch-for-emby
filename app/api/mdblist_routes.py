"""Routes extracted from routes.py — mdblist_routes.py."""

from __future__ import annotations

from datetime import datetime, timezone

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.schema import QueueItem, Universe, UniverseItem, User
from app.utils.database import async_session as async_session_ctx, get_db
from app.utils.emby_client import EmbyClient
from app.utils.library_cache import LibraryCache
from app.utils.redis_cache import get_redis
from app.utils.secure_redis import secure_get, secure_set
from app.utils.simkl_client import SimklClient
from app.security.auth import get_current_user
from app.api.route_helpers import _first_emby_user_id, _get_mdblist_key, _get_setting, _put_setting, record_job_run
from app.api.media_routes import import_simkl_list

log = structlog.get_logger()

router = APIRouter()




@router.get("/api/mdblist/key")
async def get_mdblist_key(db: AsyncSession = Depends(get_db)):
    """Return whether an MDBList API key is configured."""
    key = await _get_mdblist_key(db)
    return {"configured": bool(key)}


@router.put("/api/mdblist/key")
async def save_mdblist_key(payload: dict, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Save or clear the MDBList API key."""
    key = (payload.get("api_key") or "").strip()
    r = await get_redis()
    if key:
        await secure_set("mdblist_api_key", key)
        await _put_setting(db, "mdblist_api_key", key)
        await db.commit()
        return {"status": "ok", "configured": True}
    else:
        await r.delete("mdblist_api_key")
        await _put_setting(db, "mdblist_api_key", "")
        await db.commit()
        return {"status": "ok", "configured": False}


@router.post("/api/mdblist/test")
async def test_mdblist_key(payload: dict, _user: User = Depends(get_current_user)):
    """Test an MDBList API key."""
    from app.utils.mdblist_client import MDBListClient
    key = (payload.get("api_key") or "").strip()
    if not key:
        raise HTTPException(400, "api_key required")
    client = MDBListClient(key)
    try:
        result = await client.test_connection()
        if result["status"] == "ok":
            return {
                "status": "ok",
                "message": (
                    f"Connected — {result['username']} "
                    f"({result['plan']}, "
                    f"{result['requests_remaining']}/{result['requests_limit']} requests left)"
                ),
            }
        return {"status": "error", "message": result.get("message", "Unknown error")}
    finally:
        await client.close()


@router.get("/api/mdblist/lists")
async def get_mdblist_lists(db: AsyncSession = Depends(get_db)):
    """Fetch all lists available to the MDBList user.
    Returns own lists (dynamic, static, private) and liked lists.
    """
    from app.utils.mdblist_client import MDBListClient
    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    client = MDBListClient(key)
    try:
        my_lists = await client.get_my_lists()
        liked_lists = await client.get_liked_lists()
    finally:
        await client.close()

    # Normalise into a unified format
    results = []
    seen_ids = set()

    for lst in (my_lists or []):
        lid = lst.get("id")
        if lid in seen_ids:
            continue
        seen_ids.add(lid)
        results.append({
            "id": lid,
            "name": lst.get("name", ""),
            "slug": lst.get("slug", ""),
            "description": lst.get("description") or "",
            "mediatype": lst.get("mediatype", ""),
            "items": lst.get("items", 0),
            "likes": lst.get("likes", 0),
            "type": lst.get("type", "static"),
            "dynamic": lst.get("dynamic", False),
            "private": lst.get("private", False),
            "owner": "self",
            "user_name": lst.get("user_name", ""),
        })

    for lst in (liked_lists or []):
        if not isinstance(lst, dict):
            continue
        lid = lst.get("id")
        if not lid or lid in seen_ids:
            continue
        seen_ids.add(lid)
        results.append({
            "id": lid,
            "name": lst.get("name", ""),
            "slug": lst.get("slug", ""),
            "description": lst.get("description") or "",
            "mediatype": lst.get("mediatype", ""),
            "items": lst.get("items", 0),
            "likes": lst.get("likes", 0),
            "type": lst.get("type", "static"),
            "dynamic": lst.get("dynamic", False),
            "private": lst.get("private", False),
            "owner": "liked",
            "user_name": lst.get("user_name", ""),
        })

    return {"lists": results}


@router.post("/api/mdblist/import")
async def import_mdblist_list(payload: dict, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Import an MDBList list into an Emby playlist.

    Payload: {"list_id": 123, "playlist_name": "...", "description": "..."}
    Resolves list items against LibraryCache, creates an Emby playlist
    with matched items in list order.
    """
    from app.utils.mdblist_client import MDBListClient

    list_id = payload.get("list_id")
    if not list_id:
        raise HTTPException(400, "list_id required")
    playlist_name = (payload.get("playlist_name") or "").strip()
    description = (payload.get("description") or "").strip()

    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    client = MDBListClient(key)
    try:
        items = await client.get_all_list_items(int(list_id))
    finally:
        await client.close()

    if not items:
        return {"status": "ok", "matched": 0, "unmatched": 0, "message": "List is empty"}

    emby = EmbyClient()
    emby_ids = []
    unmatched = []

    try:
        for entry in items:
            ids = entry.get("ids") or {}
            imdb_id = entry.get("imdb_id") or ids.get("imdb")
            tmdb_id = ids.get("tmdb") or entry.get("id")
            tvdb_id = entry.get("tvdb_id") or ids.get("tvdb")
            title = entry.get("title", "Unknown")
            mediatype = entry.get("mediatype", "movie")

            match = None

            # Try IMDB
            if imdb_id:
                match = await LibraryCache.find_by_provider_id("Imdb", str(imdb_id))

            # Try TMDB
            if not match and tmdb_id:
                match = await LibraryCache.find_by_provider_id("Tmdb", str(tmdb_id))

            # Try TVDB (shows)
            if not match and tvdb_id:
                match = await LibraryCache.find_by_provider_id("Tvdb", str(tvdb_id))

            if match and match.get("emby_id"):
                emby_ids.append(match["emby_id"])
            else:
                unmatched.append({
                    "title": title,
                    "year": entry.get("release_year"),
                    "type": mediatype,
                })

        # Create Emby playlist
        playlist_id = None
        if emby_ids:
            emby_user_id = (await _first_emby_user_id()) or None
            final_name = playlist_name or f"📋 MDB: {list_id}"
            playlist_id = await emby.recreate_playlist(
                final_name, emby_ids, user_id=emby_user_id,
            )
            if playlist_id and description:
                await emby.set_playlist_overview(
                    playlist_id, description,
                    user_id=emby_user_id,
                )
            log.info("mdblist.imported", list_id=list_id, name=final_name,
                     matched=len(emby_ids), unmatched=len(unmatched))
    finally:
        await emby.close()

    # Track the import for auto-sync
    import json as _json
    r = await get_redis()
    synced_key = "mdblist_synced_lists"
    raw = await r.get(synced_key)
    synced = _json.loads(raw) if raw else []

    # Update or add entry
    entry_found = False
    for entry in synced:
        if entry.get("list_id") == int(list_id):
            entry["playlist_name"] = playlist_name or entry.get("playlist_name", "")
            entry["description"] = description or entry.get("description", "")
            entry["last_synced"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            entry["matched"] = len(emby_ids)
            entry_found = True
            break

    if not entry_found:
        synced.append({
            "list_id": int(list_id),
            "playlist_name": playlist_name or f"📋 MDB: {list_id}",
            "description": description,
            "last_synced": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "matched": len(emby_ids),
            "auto_sync": True,
        })

    await r.set(synced_key, _json.dumps(synced))
    # Also persist to DB so it survives Redis restart
    await _put_setting(db, "mdblist_synced_lists", _json.dumps(synced))
    await db.commit()

    return {
        "status": "ok",
        "matched": len(emby_ids),
        "unmatched": len(unmatched),
        "unmatched_items": unmatched[:20],
        "playlist_id": playlist_id,
    }


# -- Simkl synced list tracking (mirrors MDBList pattern) ------------------

@router.get("/api/simkl-lists/synced")
async def get_simkl_synced(db: AsyncSession = Depends(get_db)):
    """Return Simkl lists that have been imported and are tracked for sync."""
    import json as _json
    r = await get_redis()
    raw = await r.get("simkl_synced_lists")
    if not raw:
        raw = await _get_setting(db, "simkl_synced_lists", "[]")
        if raw and raw != "[]":
            await r.set("simkl_synced_lists", raw)
    synced = _json.loads(raw) if raw else []
    return {"synced": synced}


@router.post("/api/simkl-lists/track")
async def track_simkl_list(payload: dict, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Add or update a Simkl list in synced tracking after import."""
    import json as _json
    slug = (payload.get("list_slug") or "").strip()
    if not slug:
        raise HTTPException(400, "list_slug required")

    playlist_name = (payload.get("playlist_name") or "").strip()
    description = (payload.get("description") or "").strip()
    list_id = payload.get("list_id")
    matched = payload.get("matched", 0)

    r = await get_redis()
    raw = await r.get("simkl_synced_lists")
    synced = _json.loads(raw) if raw else []

    entry_found = False
    for entry in synced:
        if entry.get("slug") == slug:
            entry["playlist_name"] = playlist_name or entry.get("playlist_name", "")
            entry["description"] = description or entry.get("description", "")
            if list_id:
                entry["list_id"] = list_id
            entry["last_synced"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            entry["matched"] = matched
            entry_found = True
            break

    if not entry_found:
        synced.append({
            "slug": slug,
            "list_id": list_id,
            "playlist_name": playlist_name or f"📋 {slug}",
            "description": description,
            "last_synced": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "matched": matched,
            "auto_sync": True,
        })

    await r.set("simkl_synced_lists", _json.dumps(synced))
    await _put_setting(db, "simkl_synced_lists", _json.dumps(synced))
    await db.commit()
    return {"status": "ok", "slug": slug}


@router.put("/api/simkl-lists/synced/{slug}/auto-sync")
async def toggle_simkl_auto_sync(slug: str, payload: dict, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Toggle auto-sync for a tracked Simkl list."""
    import json as _json
    enabled = payload.get("enabled", True)
    r = await get_redis()
    raw = await r.get("simkl_synced_lists")
    synced = _json.loads(raw) if raw else []

    for entry in synced:
        if entry.get("slug") == slug:
            entry["auto_sync"] = enabled
            break
    else:
        raise HTTPException(404, "List not tracked")

    await r.set("simkl_synced_lists", _json.dumps(synced))
    await _put_setting(db, "simkl_synced_lists", _json.dumps(synced))
    await db.commit()
    return {"status": "ok", "slug": slug, "auto_sync": enabled}


@router.delete("/api/simkl-lists/synced/{slug}")
async def remove_simkl_synced(slug: str, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Remove a Simkl list from sync tracking (does NOT delete the Emby playlist)."""
    import json as _json
    r = await get_redis()
    raw = await r.get("simkl_synced_lists")
    synced = _json.loads(raw) if raw else []

    synced = [e for e in synced if e.get("slug") != slug]

    await r.set("simkl_synced_lists", _json.dumps(synced))
    await _put_setting(db, "simkl_synced_lists", _json.dumps(synced))
    await db.commit()
    return {"status": "ok", "slug": slug}


@router.post("/api/simkl-lists/sync-all")
async def sync_all_simkl_lists(db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Re-import all auto-synced Simkl lists."""
    import json as _json
    import time as _time
    t = _time.time()
    r = await get_redis()
    raw = await r.get("simkl_synced_lists")
    if not raw:
        raw = await _get_setting(db, "simkl_synced_lists", "[]")
    synced = _json.loads(raw) if raw else []

    results = []
    try:
        for entry in synced:
            if not entry.get("auto_sync", True):
                results.append({"slug": entry["slug"], "status": "skipped", "reason": "auto_sync_off"})
                continue
            try:
                result = await import_simkl_list({
                    "list_id": entry.get("list_id"),
                    "list_slug": entry["slug"],
                    "playlist_name": entry.get("playlist_name", ""),
                    "description": entry.get("description", ""),
                })
                results.append({"slug": entry["slug"], "status": "ok", "matched": result.get("matched", 0)})
            except Exception as e:
                results.append({"slug": entry["slug"], "status": "error", "message": str(e)[:200]})
        await record_job_run("simkl_list_sync", "ok", _time.time() - t)
    except Exception as e:
        await record_job_run("simkl_list_sync", "error", _time.time() - t, str(e)[:200])
        raise

    return {"status": "ok", "results": results}


@router.get("/api/simkl-lists/popular")
async def get_simkl_popular_lists():
    """Fetch popular Simkl community lists (public endpoint, no auth needed)."""
    simkl = SimklClient()

    try:
        raw = await simkl.get_popular_lists(limit=25)
    finally:
        await simkl.close()

    results = []
    for entry in (raw or []):
        lst = entry.get("list", entry)
        u = lst.get("user", {})
        ids = lst.get("ids", {})
        results.append({
            "name": lst.get("name", ""),
            "slug": ids.get("slug", ""),
            "item_count": lst.get("item_count", 0),
            "description": lst.get("description") or "",
            "likes": lst.get("likes", 0) if "likes" in lst else entry.get("like_count", 0),
            "user_name": u.get("username", ""),
        })
    return {"lists": results}


@router.get("/api/simkl-lists/trending")
async def get_simkl_trending_lists():
    """Fetch trending Simkl community lists (public endpoint, no auth needed)."""
    simkl = SimklClient()

    try:
        raw = await simkl.get_trending_lists(limit=25)
    finally:
        await simkl.close()

    results = []
    for entry in (raw or []):
        lst = entry.get("list", entry)
        u = lst.get("user", {})
        ids = lst.get("ids", {})
        results.append({
            "name": lst.get("name", ""),
            "slug": ids.get("slug", ""),
            "item_count": lst.get("item_count", 0),
            "description": lst.get("description") or "",
            "likes": lst.get("likes", 0) if "likes" in lst else entry.get("like_count", 0),
            "user_name": u.get("username", ""),
        })
    return {"lists": results}


@router.get("/api/simkl-lists/items")
async def get_simkl_list_items_detail(
    slug: str = "", username: str = "me", list_id: int = 0,
):
    """Fetch items from a Simkl custom list with in-library/missing status.

    Accepts list_id (numeric) or falls back to slug (legacy, returns empty).
    """
    if not list_id and not slug:
        raise HTTPException(400, "list_id or slug required")

    async with async_session_ctx() as db:
        user = (await db.execute(
            select(User).where(User.simkl_access_token.isnot(None)).order_by(User.id)
        )).scalars().first()
        if not user or not user.simkl_access_token:
            raise HTTPException(400, "No Simkl-linked user found")

    simkl = SimklClient(
        access_token=user.simkl_access_token,
        refresh_token=user.simkl_refresh_token,
        token_expires=user.simkl_token_expires,
    )
    items_data = []
    try:
        if list_id:
            data = await simkl.get_custom_list_items_v2(list_id=list_id, limit=500)
            if isinstance(data, dict) and data.get("error") == "premium_only":
                return {"items": [], "total": 0, "in_library": 0, "missing": 0,
                        "message": "Custom Lists require Simkl PRO or VIP"}
            items_data = data.get("items", [])
        else:
            return {"items": [], "total": 0, "in_library": 0, "missing": 0,
                    "message": "Slug-based lookup requires V2 list_id — refresh lists"}
    finally:
        await simkl.close()

    results = []
    for entry in items_data:
        ids = entry.get("ids", {})
        title = entry.get("title", "Unknown")
        year = entry.get("year")
        item_type = entry.get("type", "")

        match = None
        if ids.get("imdb"):
            match = await LibraryCache.find_by_provider_id("Imdb", ids["imdb"])
        if not match and ids.get("tmdb"):
            match = await LibraryCache.find_by_provider_id("Tmdb", str(ids["tmdb"]))
        if not match and ids.get("tvdb"):
            match = await LibraryCache.find_by_provider_id("Tvdb", str(ids["tvdb"]))
        if not match:
            match = await LibraryCache.find_by_title(title, year=year)

        in_library = bool(match and match.get("emby_id"))
        results.append({
            "title": title,
            "year": year,
            "type": item_type,
            "in_library": in_library,
            "imdb_id": ids.get("imdb"),
            "tmdb_id": ids.get("tmdb"),
            "tvdb_id": ids.get("tvdb"),
        })

    in_lib = sum(1 for r in results if r["in_library"])
    return {"items": results, "total": len(results), "in_library": in_lib, "missing": len(results) - in_lib}


@router.get("/api/mdblist/synced")
async def get_mdblist_synced(db: AsyncSession = Depends(get_db)):
    """Return the list of MDBList lists that have been imported and are tracked for auto-sync."""
    import json as _json
    r = await get_redis()
    raw = await r.get("mdblist_synced_lists")
    if not raw:
        raw = await _get_setting(db, "mdblist_synced_lists", "[]")
        if raw and raw != "[]":
            await r.set("mdblist_synced_lists", raw)
    synced = _json.loads(raw) if raw else []
    return {"synced": synced}


@router.put("/api/mdblist/synced/{list_id}/auto-sync")
async def toggle_mdblist_auto_sync(list_id: int, payload: dict, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Toggle auto-sync on/off for a synced MDBList list."""
    import json as _json
    enabled = payload.get("enabled", True)
    r = await get_redis()
    raw = await r.get("mdblist_synced_lists")
    synced = _json.loads(raw) if raw else []

    for entry in synced:
        if entry.get("list_id") == list_id:
            entry["auto_sync"] = enabled
            break
    else:
        raise HTTPException(404, "List not tracked")

    await r.set("mdblist_synced_lists", _json.dumps(synced))
    await _put_setting(db, "mdblist_synced_lists", _json.dumps(synced))
    await db.commit()
    return {"status": "ok", "list_id": list_id, "auto_sync": enabled}


@router.delete("/api/mdblist/synced/{list_id}")
async def remove_mdblist_synced(list_id: int, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Remove a list from auto-sync tracking (does NOT delete the Emby playlist)."""
    import json as _json
    r = await get_redis()
    raw = await r.get("mdblist_synced_lists")
    synced = _json.loads(raw) if raw else []

    synced = [e for e in synced if e.get("list_id") != list_id]

    await r.set("mdblist_synced_lists", _json.dumps(synced))
    await _put_setting(db, "mdblist_synced_lists", _json.dumps(synced))
    await db.commit()
    return {"status": "ok", "list_id": list_id}


@router.post("/api/mdblist/sync-all")
async def sync_all_mdblist_lists(db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Re-import all auto-synced MDBList lists (used by the daily cron and manual refresh)."""
    import json as _json
    import time as _time
    t = _time.time()
    r = await get_redis()
    raw = await r.get("mdblist_synced_lists")
    if not raw:
        raw = await _get_setting(db, "mdblist_synced_lists", "[]")
    synced = _json.loads(raw) if raw else []

    key = await _get_mdblist_key(db)
    if not key:
        return {"status": "skipped", "reason": "no_api_key"}

    results = []
    try:
        for entry in synced:
            if not entry.get("auto_sync", True):
                results.append({"list_id": entry["list_id"], "status": "skipped", "reason": "auto_sync_off"})
                continue
            try:
                result = await import_mdblist_list(
                    {
                        "list_id": entry["list_id"],
                        "playlist_name": entry.get("playlist_name", ""),
                        "description": entry.get("description", ""),
                    },
                    db,
                )
                results.append({"list_id": entry["list_id"], "status": "ok", "matched": result.get("matched", 0)})
            except Exception as e:
                results.append({"list_id": entry["list_id"], "status": "error", "message": str(e)[:200]})
        await record_job_run("mdblist_sync", "ok", _time.time() - t)
    except Exception as e:
        await record_job_run("mdblist_sync", "error", _time.time() - t, str(e)[:200])
        raise

    return {"status": "ok", "results": results}


@router.get("/api/mdblist/items")
async def get_mdblist_list_items_detail(list_id: int, db: AsyncSession = Depends(get_db)):
    """Fetch items from an MDBList list with in-library/missing status for each item."""
    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient
    client = MDBListClient(api_key=key)

    try:
        items = await client.get_all_list_items(list_id)
    finally:
        await client.close()

    results = []
    for item in items:
        imdb_id = item.get("imdb_id") or ""
        tvdb_id = item.get("tvdb_id")
        ids = item.get("ids") or {}
        tmdb_id = ids.get("tmdb") or item.get("tmdb_id")
        title = item.get("title", "Unknown")
        year = item.get("release_year") or item.get("year")
        mediatype = item.get("mediatype", "movie")

        # Resolve against library cache
        match = None
        if imdb_id:
            match = await LibraryCache.find_by_provider_id("Imdb", imdb_id)
        if not match and tmdb_id:
            match = await LibraryCache.find_by_provider_id("Tmdb", str(tmdb_id))
        if not match and tvdb_id:
            match = await LibraryCache.find_by_provider_id("Tvdb", str(tvdb_id))

        in_library = bool(match and match.get("emby_id"))
        results.append({
            "title": title,
            "year": year,
            "type": "show" if mediatype == "show" else "movie",
            "in_library": in_library,
            "imdb_id": imdb_id or None,
            "tmdb_id": tmdb_id,
            "tvdb_id": tvdb_id,
        })

    in_lib = sum(1 for r in results if r["in_library"])
    return {"items": results, "total": len(results), "in_library": in_lib, "missing": len(results) - in_lib}


@router.get("/api/mdblist/top")
async def get_mdblist_top_lists(db: AsyncSession = Depends(get_db)):
    """Fetch top/popular public lists from MDBList."""
    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient
    client = MDBListClient(api_key=key)

    try:
        raw = await client.get_top_lists()
    finally:
        await client.close()

    results = []
    for lst in (raw or []):
        results.append({
            "name": lst.get("name", ""),
            "list_id": lst.get("id", 0),
            "item_count": lst.get("items", lst.get("item_count", 0)),
            "likes": lst.get("likes", 0),
            "user_name": lst.get("user_name", lst.get("username", "")),
            "mediatype": lst.get("mediatype", ""),
            "dynamic": lst.get("dynamic", False),
        })
    return {"lists": results}


# ═══════════════════════════════════════════════════════════════════════════


@router.get("/api/mdblist/lists/search")
async def search_mdblist_lists(
    q: str = Query(..., min_length=1, max_length=200),
    db: AsyncSession = Depends(get_db),
):
    """Search public MDBList lists by keyword."""
    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient
    client = MDBListClient(api_key=key)

    try:
        raw = await client.search_lists(query=q)
    finally:
        await client.close()

    results = []
    for lst in (raw or []):
        results.append({
            "id": lst.get("id", 0),
            "name": lst.get("name", ""),
            "slug": lst.get("slug", ""),
            "description": lst.get("description") or "",
            "mediatype": lst.get("mediatype", ""),
            "items": lst.get("items", lst.get("item_count", 0)),
            "likes": lst.get("likes", 0),
            "user_name": lst.get("user_name", lst.get("username", "")),
            "dynamic": lst.get("dynamic", False),
        })
    return {"lists": results}


# ═══════════════════════════════════════════════════════════════════════════


@router.get("/api/mdblist/media-info/{provider}/{media_type}/{media_id}")
async def get_mdblist_media_info(
    provider: str,
    media_type: str,
    media_id: str,
    db: AsyncSession = Depends(get_db),
):
    """Get enriched media info from MDBList by provider ID.

    provider: 'imdb', 'tmdb', 'tvdb', 'simkl', 'mdblist'
    media_type: 'movie' or 'show'
    media_id: the provider-specific ID (e.g. 'tt1234567' for imdb)

    Returns ratings from multiple sources, genres, runtime, certification,
    streaming info, and more — all from a single call.
    Results cached in Redis for 24 hours.
    """
    if provider not in ("imdb", "tmdb", "tvdb", "simkl", "mdblist"):
        raise HTTPException(400, f"Unsupported provider: {provider}")
    if media_type not in ("movie", "show"):
        raise HTTPException(400, f"Unsupported media type: {media_type}")

    import json as _j
    from app.utils.redis_cache import get_redis

    cache_key = f"mdblist_media_info:{provider}:{media_type}:{media_id}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            return _j.loads(cached)
    except Exception:
        pass

    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient
    client = MDBListClient(api_key=key)

    try:
        data = await client.get_media_info(provider, media_type, media_id)
    finally:
        await client.close()

    if not data:
        raise HTTPException(404, "Item not found on MDBList")

    # Cache for 24 hours
    try:
        r = await get_redis()
        await r.set(cache_key, _j.dumps(data), ex=86400)
    except Exception:
        pass

    return data


# ═══════════════════════════════════════════════════════════════════════════


def _to_collected_at(value: str | None) -> str | None:
    """Emby DateCreated ('2024-03-05T12:34:56.1234567Z') -> '2024-03-05T12:34:56Z'."""
    import re as _re
    if not value:
        return None
    m = _re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", str(value))
    return f"{m.group(1)}Z" if m else None


def _to_int(v) -> int | None:
    try:
        return int(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


async def _emby_date_created_map() -> dict[str, str]:
    """emby_id -> collected_at (ISO UTC) for every Movie and Series."""
    emby = EmbyClient()
    out: dict[str, str] = {}
    try:
        uid = await _first_emby_user_id()
        for item_type in ("Movie", "Series"):
            start = 0
            while True:
                resp = await emby.get_items(
                    user_id=uid, item_type=item_type,
                    fields="ProviderIds,DateCreated", limit=500, start_index=start,
                )
                items = resp.get("Items", [])
                for it in items:
                    d = _to_collected_at(it.get("DateCreated"))
                    if it.get("Id") and d:
                        out[it["Id"]] = d
                start += 500
                if not items or start >= resp.get("TotalRecordCount", 0):
                    break
    finally:
        await emby.close()
    return out


@router.post("/api/mdblist/collection/sync")
async def sync_mdblist_collection(
    repair_dates: bool = Query(
        False,
        description="Re-send EVERY library item with its real Emby date-added "
                    "(fixes dates previously overwritten with the sync date). "
                    "Skips the comparison.",
    ),
    remove_missing: bool = Query(
        False,
        description="Also remove MDBList collection items no longer in the Emby "
                    "library. Off by default: removal deletes media copies from "
                    "every source, including MDBList's own Emby plugin.",
    ),
    force: bool = Query(
        False,
        description="Skip the safety stop that aborts when MDBList's collection "
                    "reads back empty although it has been synced before.",
    ),
    db: AsyncSession = Depends(get_db),
    _user: User = Depends(get_current_user),
):
    """Push the Emby library to MDBList's collection — new items only.

    See _collection_sync_core for the algorithm.
    """
    api_key = await _get_mdblist_key(db)
    if not api_key:
        raise HTTPException(400, "MDBList API key not configured")
    return await _collection_sync_core(
        api_key, repair_dates=repair_dates, remove_missing=remove_missing, force=force,
    )


async def _collection_sync_core(
    api_key: str,
    repair_dates: bool = False,
    remove_missing: bool = False,
    force: bool = False,
) -> dict:
    """Push the Emby library to MDBList's collection — new items only.

    1. Reads MDBList's existing collection (cursor-paged, per media type).
    2. Compares with the Emby library by TMDB / IMDB / TVDB id, per type.
    3. Sends only the items MDBList does not have, each with its Emby
       date-added as collected_at (MDBList otherwise stamps "now").

    MDBList's POST is add-or-update, so re-sending an item overwrites its
    collected_at; sending the true date keeps repeat syncs harmless.
    Raises HTTPException on failure (callers decide how to surface it).
    """
    from app.utils.mdblist_client import MDBListClient

    # ── 1. Library + Emby dates ────────────────────────────────────────
    library = await LibraryCache.get_all_items()
    if not library:
        raise HTTPException(400, "Library cache is empty — rebuild cache first")

    try:
        dates = await _emby_date_created_map()
    except Exception as exc:
        log.error("mdblist.collection_sync.emby_dates_failed", error=str(exc))
        raise HTTPException(
            502, "Could not read date-added from Emby; aborting so items are not "
                 "stamped with today's date.")
    if not dates:
        raise HTTPException(
            502, "Emby returned no date-added values; aborting so items are not "
                 "stamped with today's date.")

    # kind -> identity -> entry   (movie / show kept apart: TMDB ids overlap)
    lib: dict[str, dict[str, dict]] = {"movie": {}, "show": {}}
    dates_missing = 0
    for item in library:
        imdb = item.get("imdb_id")
        tmdb = _to_int(item.get("tmdb_id"))
        tvdb = _to_int(item.get("tvdb_id"))
        if not (imdb or tmdb or tvdb):
            continue
        kind = "movie" if item.get("item_type") == "movie" else "show"
        ids: dict = {}
        if imdb:
            ids["imdb"] = imdb
        if tmdb:
            ids["tmdb"] = tmdb
        if tvdb:
            ids["tvdb"] = tvdb
        identity = f"tmdb:{tmdb}" if tmdb else f"imdb:{imdb}" if imdb else f"tvdb:{tvdb}"
        collected_at = dates.get(item.get("emby_id"))
        prev = lib[kind].get(identity)
        if prev:
            # Same title twice in Emby (e.g. HD + 4K copies): keep earliest date.
            if collected_at and (not prev["collected_at"] or collected_at < prev["collected_at"]):
                prev["collected_at"] = collected_at
            continue
        lib[kind][identity] = {"ids": ids, "collected_at": collected_at}

    for kind in lib:
        for e in lib[kind].values():
            if not e["collected_at"]:
                dates_missing += 1

    def _payload(e: dict) -> dict:
        out: dict = {"ids": e["ids"]}
        if e["collected_at"]:
            out["collected_at"] = e["collected_at"]
        return out

    stats: dict = {
        "library_movies": len(lib["movie"]),
        "library_shows": len(lib["show"]),
        "dates_missing": dates_missing,
        "mode": "repair_dates" if repair_dates else "new_only",
    }

    client = MDBListClient(api_key=api_key)
    try:
        add_movies: list[dict] = []
        add_shows: list[dict] = []
        rm_movies: list[dict] = []
        rm_shows: list[dict] = []

        if repair_dates:
            # ── Repair: no comparison, re-send everything with real dates ──
            add_movies = [_payload(e) for e in lib["movie"].values()]
            add_shows = [_payload(e) for e in lib["show"].values()]
            stats["mdblist_existing"] = None
        else:
            # ── 2. Read MDBList's collection ───────────────────────────
            mdb: dict[str, list[dict]] = {"movie": [], "show": []}
            reads: dict[str, dict] = {}
            try:
                for kind in ("movie", "show"):
                    if not lib[kind]:
                        continue
                    res = await client.get_collection_all(kind, extended="ids_only")
                    needs_full = (
                        res["raw_count"] == 0
                        or any(not e["ids"].get("tmdb") for e in lib[kind].values())
                    )
                    if needs_full:
                        # ids_only carries TMDB only; read full entries so IMDB /
                        # TVDB can match too (and as fallback if ids_only was empty).
                        full = await client.get_collection_all(kind, extended=None)
                        if full["entries"] or not res["entries"]:
                            res = full
                    reads[kind] = res
                    mdb[kind] = res["entries"]
            except Exception as exc:
                log.error("mdblist.collection_sync.read_failed", error=str(exc))
                raise HTTPException(502, f"Could not read MDBList collection: {exc}")

            mdb_total = sum(len(v) for v in mdb.values())
            unrecognised = [k for k, r in reads.items() if not r["recognised"]]
            truncated = [k for k, r in reads.items() if r["truncated"]]
            stats["mdblist_existing"] = mdb_total
            stats["mdblist_pages"] = {k: r["pages"] for k, r in reads.items()}
            if truncated:
                stats["read_truncated"] = truncated
                log.warning("mdblist.collection_sync.read_truncated", kinds=truncated)

            # ── Safety stops ───────────────────────────────────────────
            if unrecognised and not force:
                raise HTTPException(
                    409, "MDBList returned a collection response in a format this "
                         f"sync does not recognise ({', '.join(unrecognised)}); "
                         "nothing was sent. Check the logs for "
                         "'mdblist.collection_read_shape'.")
            if mdb_total == 0 and not force:
                try:
                    r = await get_redis()
                    previously_synced = bool(await r.get("mdblist_collection_last_sync"))
                except Exception:
                    previously_synced = False
                if previously_synced:
                    raise HTTPException(
                        409, "MDBList's collection read back empty although it has "
                             "been synced before; nothing was sent. If it really "
                             "is empty, call with force=true.")

            # ── 3. Compare (any matching id, per media type) ───────────
            for kind, target in (("movie", add_movies), ("show", add_shows)):
                have_tmdb = {e["tmdb"] for e in mdb[kind] if e["tmdb"]}
                have_imdb = {e["imdb"] for e in mdb[kind] if e["imdb"]}
                have_tvdb = {e["tvdb"] for e in mdb[kind] if e["tvdb"]}
                for e in lib[kind].values():
                    i = e["ids"]
                    if (
                        (i.get("tmdb") and i["tmdb"] in have_tmdb)
                        or (i.get("imdb") and i["imdb"] in have_imdb)
                        or (i.get("tvdb") and i["tvdb"] in have_tvdb)
                    ):
                        continue
                    target.append(_payload(e))

            # ── Optional removals ──────────────────────────────────────
            if remove_missing and not truncated and mdb_total > 0:
                for kind, target in (("movie", rm_movies), ("show", rm_shows)):
                    lib_tmdb = {e["ids"].get("tmdb") for e in lib[kind].values() if e["ids"].get("tmdb")}
                    lib_imdb = {e["ids"].get("imdb") for e in lib[kind].values() if e["ids"].get("imdb")}
                    lib_tvdb = {e["ids"].get("tvdb") for e in lib[kind].values() if e["ids"].get("tvdb")}
                    for e in mdb[kind]:
                        if (
                            (e["tmdb"] and e["tmdb"] in lib_tmdb)
                            or (e["imdb"] and e["imdb"] in lib_imdb)
                            or (e["tvdb"] and e["tvdb"] in lib_tvdb)
                        ):
                            continue
                        ids = {k: v for k, v in (("tmdb", e["tmdb"]), ("imdb", e["imdb"]), ("tvdb", e["tvdb"])) if v}
                        target.append({"ids": ids})

        stats["added_movies"] = len(add_movies)
        stats["added_shows"] = len(add_shows)
        stats["to_add"] = len(add_movies) + len(add_shows)
        stats["to_remove"] = len(rm_movies) + len(rm_shows)

        # ── 4. Push ────────────────────────────────────────────────────
        if add_movies or add_shows:
            res = await client.add_to_collection(
                movies=add_movies or None, shows=add_shows or None,
            )
            stats["post_requests"] = res["requests"]
            if res["errors"]:
                stats["post_errors"] = res["errors"][:10]
                log.warning("mdblist.collection_sync.post_errors",
                            count=len(res["errors"]), sample=res["errors"][:5])
        if rm_movies or rm_shows:
            await client.remove_from_collection(
                movies=rm_movies or None, shows=rm_shows or None,
            )

        log.info("mdblist.collection_sync", **stats)

        try:
            r = await get_redis()
            await r.set("mdblist_collection_last_sync",
                        datetime.now(timezone.utc).isoformat())
        except Exception:
            pass

        return {"status": "ok", **stats}
    finally:
        await client.close()


# ── Auto-add new Emby items to the MDBList collection ──────────────────────

_AUTO_SETTING_KEY = "mdblist_collection_auto_sync"
_AUTO_RESULT_KEY = "mdblist_collection_auto_last"
_AUTO_PENDING_KEY = "mdblist_collection_auto_pending"
_AUTO_LOCK_KEY = "mdblist_collection_auto_lock"
_AUTO_DELAY_SECONDS = 45


async def collection_auto_enabled() -> bool:
    """True when the 'auto-add new items to MDBList collection' tick box is on."""
    try:
        async with async_session_ctx() as db:
            return (await _get_setting(db, _AUTO_SETTING_KEY, "false")).lower() == "true"
    except Exception:
        return False


@router.get("/api/mdblist/collection/auto")
async def get_collection_auto(db: AsyncSession = Depends(get_db)):
    """Current auto-add setting plus the result of the last automatic run."""
    import json as _json
    enabled = (await _get_setting(db, _AUTO_SETTING_KEY, "false")).lower() == "true"
    last = None
    try:
        r = await get_redis()
        raw = await r.get(_AUTO_RESULT_KEY)
        if raw:
            last = _json.loads(raw)
    except Exception:
        pass
    return {"enabled": enabled, "last_run": last}


@router.put("/api/mdblist/collection/auto")
async def set_collection_auto(
    body: dict,
    db: AsyncSession = Depends(get_db),
    _user: User = Depends(get_current_user),
):
    """Turn automatic adding of new library items to the MDBList collection on/off."""
    enabled = bool(body.get("enabled"))
    await _put_setting(db, _AUTO_SETTING_KEY, "true" if enabled else "false")
    await db.commit()
    return {"status": "ok", "enabled": enabled}


async def schedule_collection_auto_sync(title: str = "") -> None:
    """Called from the Emby new-item webhook (only when the setting is on).

    A burst of events (e.g. 8 episodes of one series) shares one run: the first
    event takes a short-lived lock and schedules the run after a delay, giving
    Emby time to finish writing the items; later events just mark more work as
    pending and are covered by that same run.
    """
    import asyncio
    try:
        r = await get_redis()
        await r.set(_AUTO_PENDING_KEY, "1", ex=600)
        got_lock = await r.set(_AUTO_LOCK_KEY, "1", ex=300, nx=True)
    except Exception as exc:
        log.warning("mdblist.collection_auto.redis_unavailable", error=str(exc)[:120])
        return
    if not got_lock:
        log.debug("mdblist.collection_auto.already_scheduled", title=title)
        return
    asyncio.create_task(_run_collection_auto_sync(title))


async def _run_collection_auto_sync(first_title: str = "") -> None:
    """Wait for the burst to settle, then run the new-items-only sync once."""
    import asyncio
    import json as _json
    result: dict = {"at": datetime.now(timezone.utc).isoformat(), "trigger": first_title}
    r = None
    try:
        r = await get_redis()
        # Loop so items that arrive while a run is in flight get a follow-up run.
        for _ in range(3):
            await asyncio.sleep(_AUTO_DELAY_SECONDS)
            await r.delete(_AUTO_PENDING_KEY)
            async with async_session_ctx() as db:
                if (await _get_setting(db, _AUTO_SETTING_KEY, "false")).lower() != "true":
                    result["status"] = "disabled"
                    break
                api_key = await _get_mdblist_key(db)
            if not api_key:
                result.update(status="error", error="MDBList API key not configured")
                break
            try:
                stats = await _collection_sync_core(api_key)
                result.update(
                    status="ok",
                    added_movies=stats.get("added_movies", 0),
                    added_shows=stats.get("added_shows", 0),
                    post_errors=len(stats.get("post_errors", []) or []),
                )
                log.info("mdblist.collection_auto.done", **{
                    k: result[k] for k in ("added_movies", "added_shows", "post_errors")})
            except HTTPException as exc:
                result.update(status="error", error=str(exc.detail)[:300])
                log.warning("mdblist.collection_auto.failed", error=result["error"])
                break
            except Exception as exc:
                result.update(status="error", error=str(exc)[:300])
                log.warning("mdblist.collection_auto.failed", error=result["error"])
                break
            if not await r.get(_AUTO_PENDING_KEY):
                break
    finally:
        try:
            if r is not None:
                await r.set(_AUTO_RESULT_KEY, _json.dumps(result), ex=86400 * 30)
                await r.delete(_AUTO_LOCK_KEY)
        except Exception:
            pass


# ═══════════════════════════════════════════════════════════════════════════


@router.post("/api/mdblist/publish/universe/{universe_id}")
async def publish_universe_to_mdblist(
    universe_id: int,
    db: AsyncSession = Depends(get_db),
    _user: User = Depends(get_current_user),
):
    """Publish a universe as a static MDBList list.

    Creates or updates the list with items from the universe.
    Stores the MDBList list ID in Redis so future calls update rather than
    duplicate.  List name follows the pattern "🌌 {Universe Name}".
    """
    import json as _j
    from app.utils.redis_cache import get_redis

    universe = (await db.execute(
        select(Universe).where(Universe.id == universe_id)
    )).scalar_one_or_none()
    if not universe:
        raise HTTPException(404, "Universe not found")

    items = (await db.execute(
        select(UniverseItem).where(UniverseItem.universe_id == universe_id)
        .order_by(UniverseItem.release_order)
    )).scalars().all()

    if not items:
        raise HTTPException(400, "Universe has no items")

    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient
    client = MDBListClient(api_key=key)

    display_name = universe.custom_name or universe.name
    list_name = f"🌌 {display_name}"

    try:
        r = await get_redis()

        # Check if we already have a list ID for this universe
        redis_key = f"mdblist_published_list:universe:{universe_id}"
        existing_list_id = await r.get(redis_key)

        list_id = int(existing_list_id) if existing_list_id else None

        # Determine mediatype from items
        has_movies = any(i.item_type == "movie" for i in items)
        has_shows = any(i.item_type == "show" for i in items)
        mediatype = "movie" if has_movies and not has_shows else "show" if has_shows and not has_movies else "movie"

        if not list_id:
            # Create new list
            result = await client.create_static_list(
                name=list_name, mediatype=mediatype, private=False,
            )
            list_id = result.get("id")
            if not list_id:
                raise HTTPException(500, f"Failed to create list: {result}")
            await r.set(redis_key, str(list_id))
            log.info("mdblist.publish_universe.created", universe_id=universe_id, list_id=list_id)

        # Build item list for the static list
        mdb_items = []
        for item in items:
            entry: dict = {}
            if item.imdb_id:
                entry["imdb"] = item.imdb_id
            elif item.tmdb_id:
                entry["tmdb"] = int(item.tmdb_id)
            if entry:
                mdb_items.append(entry)

        if not mdb_items:
            return {"status": "ok", "list_id": list_id, "items": 0, "note": "No items with provider IDs"}

        # Clear existing items and re-add (full sync)
        try:
            existing_items = await client.get_all_list_items(list_id)
            if existing_items:
                rm_items = []
                for ei in existing_items:
                    inner = ei.get("movie") or ei.get("show") or ei
                    ids = inner.get("ids", {})
                    rm_entry: dict = {}
                    if ids.get("imdb"):
                        rm_entry["imdb"] = ids["imdb"]
                    elif ids.get("tmdb"):
                        rm_entry["tmdb"] = ids["tmdb"]
                    if rm_entry:
                        rm_items.append(rm_entry)
                if rm_items:
                    await client.modify_static_list_items(list_id, "remove", rm_items)
        except Exception:
            pass  # list might be empty or new

        await client.modify_static_list_items(list_id, "add", mdb_items)

        # Update description with completion stats
        in_lib = sum(1 for i in items if i.in_library)
        watched = sum(1 for i in items if i.watched)
        desc = f"{display_name} — {in_lib}/{len(items)} in library, {watched}/{len(items)} watched"
        try:
            await client.update_list(list_id, name=list_name)
        except Exception:
            pass

        log.info("mdblist.publish_universe.synced",
                 universe_id=universe_id, list_id=list_id, items=len(mdb_items))

        return {"status": "ok", "list_id": list_id, "items": len(mdb_items)}
    finally:
        await client.close()


@router.post("/api/mdblist/publish/smart-queue/{user_id}")
async def publish_smart_queue_to_mdblist(
    user_id: int,
    db: AsyncSession = Depends(get_db),
    _user: User = Depends(get_current_user),
):
    """Publish the current Smart Queue as a static MDBList list.

    Creates or updates a list named "📋 Smart Queue". Items are the current
    top-20 queue recommendations, refreshed on each call.
    """
    import json as _j
    from app.utils.redis_cache import get_redis

    queue_items = (await db.execute(
        select(QueueItem).where(
            QueueItem.user_id == user_id,
            QueueItem.played_at.is_(None),
        ).order_by(QueueItem.score.desc()).limit(20)
    )).scalars().all()

    if not queue_items:
        raise HTTPException(400, "Smart Queue is empty")

    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient
    client = MDBListClient(api_key=key)

    try:
        r = await get_redis()
        redis_key = f"mdblist_published_list:queue:{user_id}"
        existing_list_id = await r.get(redis_key)
        list_id = int(existing_list_id) if existing_list_id else None

        if not list_id:
            result = await client.create_static_list(
                name="📋 Smart Queue", mediatype="movie", private=False,
            )
            list_id = result.get("id")
            if not list_id:
                raise HTTPException(500, f"Failed to create list: {result}")
            await r.set(redis_key, str(list_id))

        # Build items
        mdb_items = []
        for qi in queue_items:
            entry: dict = {}
            if qi.imdb_id:
                entry["imdb"] = qi.imdb_id
            elif qi.tmdb_id:
                entry["tmdb"] = int(qi.tmdb_id)
            if entry:
                mdb_items.append(entry)

        # Clear and re-add
        try:
            existing = await client.get_all_list_items(list_id)
            if existing:
                rm_items = []
                for ei in existing:
                    inner = ei.get("movie") or ei.get("show") or ei
                    ids = inner.get("ids", {})
                    rm_entry: dict = {}
                    if ids.get("imdb"):
                        rm_entry["imdb"] = ids["imdb"]
                    elif ids.get("tmdb"):
                        rm_entry["tmdb"] = ids["tmdb"]
                    if rm_entry:
                        rm_items.append(rm_entry)
                if rm_items:
                    await client.modify_static_list_items(list_id, "remove", rm_items)
        except Exception:
            pass

        if mdb_items:
            await client.modify_static_list_items(list_id, "add", mdb_items)

        log.info("mdblist.publish_queue.synced", user_id=user_id, list_id=list_id, items=len(mdb_items))
        return {"status": "ok", "list_id": list_id, "items": len(mdb_items)}
    finally:
        await client.close()


@router.post("/api/mdblist/publish/scrobble-misses/{user_id}")
async def publish_scrobble_misses_to_mdblist(
    user_id: int,
    db: AsyncSession = Depends(get_db),
    _user: User = Depends(get_current_user),
):
    """Publish scrobble audit misses as a static MDBList list.

    Creates or updates a list named "⚠ Scrobble Misses" containing
    items found played in Emby but not tracked on Simkl.
    """
    import json as _j
    from app.utils.redis_cache import get_redis, cache_get

    # Read cached audit results
    audit = await cache_get(f"scrobble_audit:{user_id}")
    if not audit:
        raise HTTPException(400, "No scrobble audit data — run an audit first")

    missed_movies = audit.get("missed_movies", [])
    missed_episodes = audit.get("missed_episodes", [])
    if not missed_movies and not missed_episodes:
        return {"status": "ok", "items": 0, "note": "No misses to publish"}

    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(400, "MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient
    client = MDBListClient(api_key=key)

    try:
        r = await get_redis()
        redis_key = f"mdblist_published_list:scrobble_misses:{user_id}"
        existing_list_id = await r.get(redis_key)
        list_id = int(existing_list_id) if existing_list_id else None

        if not list_id:
            result = await client.create_static_list(
                name="⚠ Scrobble Misses", mediatype="movie", private=True,
            )
            list_id = result.get("id")
            if not list_id:
                raise HTTPException(500, f"Failed to create list: {result}")
            await r.set(redis_key, str(list_id))

        # Build items from misses
        mdb_items = []
        seen: set[str] = set()
        for m in missed_movies:
            imdb = m.get("imdb_id")
            tmdb = m.get("tmdb_id")
            dedup = imdb or tmdb or ""
            if dedup and dedup not in seen:
                seen.add(dedup)
                entry: dict = {}
                if imdb:
                    entry["imdb"] = imdb
                elif tmdb:
                    entry["tmdb"] = int(tmdb)
                if entry:
                    mdb_items.append(entry)

        for ep in missed_episodes:
            imdb = ep.get("imdb_id") or ep.get("series_imdb")
            if imdb and imdb not in seen:
                seen.add(imdb)
                mdb_items.append({"imdb": imdb})

        # Clear and re-add
        try:
            existing = await client.get_all_list_items(list_id)
            if existing:
                rm_items = []
                for ei in existing:
                    inner = ei.get("movie") or ei.get("show") or ei
                    ids = inner.get("ids", {})
                    rm_entry: dict = {}
                    if ids.get("imdb"):
                        rm_entry["imdb"] = ids["imdb"]
                    elif ids.get("tmdb"):
                        rm_entry["tmdb"] = ids["tmdb"]
                    if rm_entry:
                        rm_items.append(rm_entry)
                if rm_items:
                    await client.modify_static_list_items(list_id, "remove", rm_items)
        except Exception:
            pass

        if mdb_items:
            await client.modify_static_list_items(list_id, "add", mdb_items)

        log.info("mdblist.publish_scrobble_misses.synced",
                 user_id=user_id, list_id=list_id, items=len(mdb_items))
        return {"status": "ok", "list_id": list_id, "items": len(mdb_items)}
    finally:
        await client.close()


# ═══════════════════════════════════════════════════════════════════════════
# MDBList Discussion / Comments
# ═══════════════════════════════════════════════════════════════════════════
#
# MDBList returns 404 when it doesn't recognise the (provider, type, id)
# combination — e.g. an IMDB id it hasn't mapped, or an *episode* IMDB id
# sent as a show.  Mirror the watch-party fallback: try every known id for
# the item (series ids first for shows), then the opposite media type.


async def _series_ids_from_emby(emby_id: str, user: User) -> dict:
    """For an episode's Emby id, return the parent series' provider ids."""
    if not emby_id:
        return {}
    emby = EmbyClient()
    try:
        uid = getattr(user, "emby_user_id", None)
        items = await emby.get_items_by_ids([emby_id], user_id=uid)
        if not items:
            return {}
        item = items[0]
        if item.get("Type") == "Episode" and item.get("SeriesId"):
            series = await emby.get_items_by_ids([item["SeriesId"]], user_id=uid)
            item = series[0] if series else {}
        elif item.get("Type") != "Series":
            return {}
        pids = item.get("ProviderIds") or {}
        return {
            "imdb": pids.get("Imdb") or pids.get("IMDB") or pids.get("imdb"),
            "tmdb": pids.get("Tmdb") or pids.get("TMDB") or pids.get("tmdb"),
        }
    except Exception as exc:
        log.debug("mdblist.discussion.series_lookup_failed", error=str(exc)[:120])
        return {}
    finally:
        try:
            await emby.close()
        except Exception:
            pass


async def _discussion_candidates(
    provider: str, media_type: str, media_id: str,
    tmdb_id: str | None, emby_id: str | None, user: User,
) -> list[tuple[str, str, str]]:
    """Ordered, de-duplicated (provider, type, id) combos to try."""
    media_type = "show" if media_type in ("show", "episode", "tv", "series") else "movie"
    ids: list[tuple[str, str]] = []
    if media_type == "show":
        s = await _series_ids_from_emby(emby_id or "", user)
        if s.get("imdb"):
            ids.append(("imdb", str(s["imdb"])))
        if s.get("tmdb"):
            ids.append(("tmdb", str(s["tmdb"])))
    if media_id:
        ids.append((provider, media_id))
    if tmdb_id:
        ids.append(("tmdb", str(tmdb_id)))

    other = "movie" if media_type == "show" else "show"
    out: list[tuple[str, str, str]] = []
    for mt in (media_type, other):
        for prov, val in ids:
            combo = (prov, mt, val)
            if combo not in out:
                out.append(combo)
    return out


def _is_404(exc: Exception) -> bool:
    resp = getattr(exc, "response", None)
    return getattr(resp, "status_code", None) == 404


@router.get("/api/mdblist/discussion/{provider}/{media_type}/{media_id}")
async def get_discussion(
    provider: str,
    media_type: str,
    media_id: str,
    tmdb_id: str | None = Query(None),
    emby_id: str | None = Query(None),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    """Fetch existing discussion comments for a media item from MDBList."""
    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(status_code=400, detail="MDBList API key not configured")

    from app.utils.mdblist_client import MDBListClient

    candidates = await _discussion_candidates(provider, media_type, media_id, tmdb_id, emby_id, user)
    client = MDBListClient(api_key=key)
    try:
        for prov, mt, val in candidates:
            try:
                data = await client._get(f"/discussion/{prov}/{mt}/{val}")
            except Exception as exc:
                if _is_404(exc):
                    continue
                log.warning("mdblist.get_discussion.error", provider=prov, type=mt, id=val, error=str(exc)[:200])
                continue
            comments = data if isinstance(data, list) else (
                (data or {}).get("comments") or (data or {}).get("items") or []
            )
            return {"status": "ok", "comments": comments, "target": {"provider": prov, "type": mt, "id": val}}
        return {"status": "ok", "comments": [], "target": None}
    finally:
        await client.close()


@router.post("/api/mdblist/discussion/{provider}/{media_type}/{media_id}")
async def post_discussion(
    provider: str,
    media_type: str,
    media_id: str,
    payload: dict,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(get_current_user),
):
    """Post a comment to MDBList discussion, falling back across known ids."""
    key = await _get_mdblist_key(db)
    if not key:
        raise HTTPException(status_code=400, detail="MDBList API key not configured")

    comment = (payload.get("content") or "").strip()
    if not comment:
        raise HTTPException(status_code=400, detail="Comment cannot be empty")

    from app.utils.mdblist_client import MDBListClient

    candidates = await _discussion_candidates(
        provider, media_type, media_id,
        payload.get("tmdb_id"), payload.get("emby_id"), user,
    )
    client = MDBListClient(api_key=key)
    tried: list[str] = []
    try:
        for prov, mt, val in candidates:
            tried.append(f"{prov}/{mt}/{val}")
            try:
                result = await client.post_discussion(prov, mt, val, comment)
                log.info("mdblist.post_discussion.ok", provider=prov, type=mt, id=val, attempts=len(tried))
                return {"status": "ok", "result": result, "target": {"provider": prov, "type": mt, "id": val}}
            except Exception as exc:
                if _is_404(exc):
                    log.info("mdblist.post_discussion.not_found", provider=prov, type=mt, id=val)
                    continue
                log.error("mdblist.post_discussion.error", provider=prov, type=mt, id=val, error=str(exc)[:200])
                raise HTTPException(status_code=502, detail=f"MDBList rejected the comment: {str(exc)[:160]}")
        log.warning("mdblist.post_discussion.no_match", tried=tried)
        raise HTTPException(
            status_code=404,
            detail="MDBList doesn't have a discussion page for this title (tried " + ", ".join(tried) + ")",
        )
    finally:
        await client.close()
