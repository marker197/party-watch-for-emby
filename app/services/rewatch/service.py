"""
Rewatch Recommender Service

Suggests items the user has already watched and rated highly that are worth
rewatching.  Scoring factors:

  - Base pool: items rated >= threshold (default 8), last watched > N months ago
  - Seasonal boost: genre OR title-keyword matched to current month
  - Anniversary boost: watched within ±7 days of today in a prior year
  - Staleness weight: longer since last watch = higher score (capped)
  - Decay for dismissed items

Data sources (all active, merged with deduplication):
  1. MDBList ratings + history (has a rating for every watched item)
  2. Simkl ratings + history (richer metadata when available)
  3. Emby LastPlayedDate + UserRating (local fallback — single date, but PlayCount)
  Dedup priority: Simkl > MDBList > Emby (first seen wins by IMDB ID)

Output: top 30 items persisted to Redis with 24h TTL.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone, timedelta
from typing import Optional

import structlog

from app.utils.redis_cache import get_redis
from app.utils.secure_redis import secure_get, secure_set

log = structlog.get_logger()

# ---------------------------------------------------------------------------
# Seasonal genre mapping
# ---------------------------------------------------------------------------

_SEASONAL_GENRES: dict[int, list[str]] = {
    1:  ["drama", "biography"],                        # January — fresh start
    2:  ["romance", "comedy"],                         # February — Valentine's
    3:  ["adventure", "fantasy"],                       # March — spring
    4:  ["comedy", "family"],                           # April
    5:  ["action", "war"],                              # May — Memorial Day
    6:  ["adventure", "animation"],                     # June — summer
    7:  ["action", "science-fiction", "sci-fi"],        # July — blockbusters
    8:  ["adventure", "comedy"],                        # August
    9:  ["drama", "thriller"],                          # September — fall
    10: ["horror", "thriller", "mystery"],              # October — Halloween
    11: ["war", "history", "western"],                  # November
    12: ["christmas"],                                   # December — only explicit Christmas genre
}

# Title-keyword fallback: catches seasonal films whose genres are too generic
# (e.g. Die Hard = Action/Thriller but is undeniably a Christmas movie).
# All keywords are matched case-insensitively against the item title.
_SEASONAL_KEYWORDS: dict[int, list[str]] = {
    2:  ["valentine"],
    10: ["halloween", "nightmare on elm", "friday the 13th"],
    12: ["christmas", "xmas", "santa", "grinch", "scrooge", "nutcracker",
         "home alone", "die hard", "miracle on 34th", "elf", "polar express",
         "muppet christmas", "jingle", "rudolph", "frosty", "nativity",
         "it's a wonderful life", "wonderful life", "white christmas",
         "bad santa", "krampus", "gremlins", "merry", "noel"],
}


_SEASONAL_MDBLIST_KEYWORDS: dict[int, list[str]] = {
    2:  ["valentine's day", "valentine", "romance"],
    10: ["halloween", "slasher", "zombie", "ghost", "haunted house",
         "werewolf", "vampire", "witch", "supernatural horror",
         "monster", "demon", "occult", "paranormal"],
    12: ["christmas", "xmas", "santa claus", "christmas eve",
         "christmas tree", "christmas movie", "gift", "north pole",
         "reindeer", "snowman", "carol", "new year's eve"],
}


def _is_seasonal(title: str, genres: list[str], month: int,
                 mdblist_keywords: list[str] | None = None) -> bool:
    """Check if an item matches the current month's seasonal criteria.

    Checks genre list, title keywords, AND MDBList keywords so films like
    Die Hard (Action/Thriller) still get boosted in December even when their
    genres don't match.
    """
    seasonal_genres = _SEASONAL_GENRES.get(month, [])
    if any(g in seasonal_genres for g in genres):
        return True
    # Fallback: keyword match against title
    keywords = _SEASONAL_KEYWORDS.get(month, [])
    if keywords:
        title_lower = title.lower()
        if any(kw in title_lower for kw in keywords):
            return True
    # Fallback: MDBList keyword/tag match
    if mdblist_keywords:
        seasonal_mdb = _SEASONAL_MDBLIST_KEYWORDS.get(month, [])
        if seasonal_mdb:
            kw_lower = [k.lower() for k in mdblist_keywords]
            if any(sk in kw_lower for sk in seasonal_mdb):
                return True
    return False


def _provider_id(provider_ids: dict, base: str) -> str:
    """Read a provider ID from an Emby ProviderIds dict, tolerating casing.

    Emby is inconsistent: bulk ``/Users/{id}/Items`` may return ``Imdb``
    while ``search_items`` returns ``IMDB``. Check every variant.
    """
    if not provider_ids:
        return ""
    for key in (base.capitalize(), base.lower(), base.upper()):
        val = provider_ids.get(key)
        if val:
            return str(val)
    return ""


class RewatchRecommender:
    """Build and serve rewatch suggestions for a user."""
    CACHE_PREFIX = "rewatch"
    CACHE_TTL = 86400  # 24 hours
    MAX_ITEMS = 30  # Default page size

    # Scoring weights
    WEIGHT_RATING = 2.0
    WEIGHT_STALENESS = 1.5
    WEIGHT_SEASONAL = 3.0
    WEIGHT_ANNIVERSARY = 4.0

    # Staleness cap: 5 years max contribution
    MAX_STALENESS_YEARS = 5.0

    def __init__(self):
        self._emby_url = os.getenv("EMBY_URL", "")
        self._emby_key = os.getenv("EMBY_API_KEY", "")

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def get_suggestions(self, user_id: int) -> list[dict]:
        """Return cached suggestions or empty list."""
        r = await get_redis()
        raw = await r.get(f"{self.CACHE_PREFIX}:suggestions:{user_id}")
        if raw:
            return json.loads(raw)
        return []

    async def build_suggestions(self, user_id: int,
                                min_rating: int = 8,
                                min_months: int = 12,
                                seasonal: bool = True) -> list[dict]:
        """Rebuild the suggestion list for *user_id*.

        Merges candidates from all available sources (Simkl + MDBList + Emby),
        deduplicating by item_key.  Simkl is authoritative where overlap exists.
        """
        r = await get_redis()

        # Clear existing cache so refresh always rebuilds from scratch
        await r.delete(f"{self.CACHE_PREFIX}:suggestions:{user_id}")

        # Load settings overrides from Redis
        raw_settings = await r.get(f"{self.CACHE_PREFIX}:settings:{user_id}")
        if raw_settings:
            s = json.loads(raw_settings)
            min_rating = s.get("min_rating", min_rating)
            min_months = s.get("min_months", min_months)
            seasonal = s.get("seasonal", seasonal)

        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(days=min_months * 30)

        # Load dismissed item IDs
        dismissed = await self._load_dismissed(user_id)

        # Collect from all available sources and merge
        all_candidates: list[dict] = []
        sources_used: list[str] = []

        found: dict = {}  # every rating each provider returned, low ones included
        simkl_candidates = await self._candidates_from_simkl(user_id, min_rating, cutoff, found)
        if simkl_candidates:
            all_candidates.extend(simkl_candidates)
            sources_used.append("simkl")
            log.debug("rewatch.source_simkl", user_id=user_id,
                       count=len(simkl_candidates))

        mdblist_candidates = await self._candidates_from_mdblist(user_id, min_rating, cutoff, found)
        emby_candidates = await self._candidates_from_emby(user_id, min_rating, cutoff)

        # A source must not bring back something a higher-priority rating
        # puts below the cut-off: app first, then Simkl, then MDBList.
        from app.utils.app_ratings import load_app_ratings
        from app.utils.database import async_session
        async with async_session() as db:
            mine = await load_app_ratings(db, user_id)
        higher = [mine] + [found[k] for k in ("simkl",) if k in found]
        mdblist_candidates = self._apply_rating_priority(
            mdblist_candidates, higher, min_rating)
        emby_candidates = self._apply_rating_priority(
            emby_candidates,
            higher + [found[k] for k in ("mdblist",) if k in found], min_rating)

        for name, source_candidates in (("mdblist", mdblist_candidates),
                                        ("emby", emby_candidates)):
            if source_candidates:
                all_candidates.extend(source_candidates)
                sources_used.append(name)
                log.debug(f"rewatch.source_{name}", user_id=user_id,
                          count=len(source_candidates))

        if not all_candidates:
            log.debug("rewatch.no_candidates", user_id=user_id)
            await r.set(f"{self.CACHE_PREFIX}:suggestions:{user_id}",
                        json.dumps([]), ex=self.CACHE_TTL)
            return []

        # Deduplicate: prefer Simkl > MDBList > Emby by keeping first seen
        # (Simkl added first).  Match by imdb_id or item_key.
        seen_keys: set[str] = set()
        seen_imdb: set[str] = set()
        candidates: list[dict] = []
        for c in all_candidates:
            ik = c["item_key"]
            iid = c.get("imdb_id", "")
            if ik in seen_keys:
                continue
            if iid and iid in seen_imdb:
                continue
            seen_keys.add(ik)
            if iid:
                seen_imdb.add(iid)
            candidates.append(c)

        # Filter dismissed
        candidates = [c for c in candidates if c["item_key"] not in dismissed]

        # ── Fetch MDBList keywords for seasonal boosting ──
        # Batch-fetch keywords from MDBList for all candidates that have
        # an IMDb or TMDB ID. Keywords enrich seasonal detection beyond
        # genre and title matching alone.
        mdblist_keywords_map: dict[str, list[str]] = {}  # item_key -> keywords
        if seasonal:
            mdblist_keywords_map = await self._fetch_mdblist_keywords(candidates)

        # Score and tag candidates
        scored = []
        for c in candidates:
            c_keywords = mdblist_keywords_map.get(c["item_key"])
            score = self._score_candidate(c, now, seasonal, c_keywords)
            c["score"] = round(score, 2)

            # Tag anniversary items
            c["is_anniversary"] = False
            try:
                lw = datetime.fromisoformat(c["last_watched_iso"].replace("Z", "+00:00"))
                day_of_year_now = now.timetuple().tm_yday
                day_of_year_watched = lw.timetuple().tm_yday
                diff = abs(day_of_year_now - day_of_year_watched)
                diff = min(diff, 365 - diff)
                if diff <= 7 and lw.year < now.year:
                    c["is_anniversary"] = True
            except (ValueError, TypeError, KeyError):
                pass

            # Tag seasonal items (genre match, title keyword, OR MDBList keyword)
            c["is_seasonal"] = False
            if seasonal:
                item_genres = [g.lower() for g in c.get("genres", [])]
                if _is_seasonal(c.get("title", ""), item_genres, now.month,
                                c_keywords):
                    c["is_seasonal"] = True

            scored.append(c)

        # Sort: anniversary first (capped at 8), then seasonal, then rest
        # Within each group, sort by score descending
        anniversary = sorted(
            [c for c in scored if c["is_anniversary"]],
            key=lambda x: x["score"], reverse=True,
        )[:8]
        anniversary_keys = {c["item_key"] for c in anniversary}

        seasonal_items = sorted(
            [c for c in scored if c["is_seasonal"] and c["item_key"] not in anniversary_keys],
            key=lambda x: x["score"], reverse=True,
        )
        pinned_keys = anniversary_keys | {c["item_key"] for c in seasonal_items}

        rest = sorted(
            [c for c in scored if c["item_key"] not in pinned_keys],
            key=lambda x: x["score"], reverse=True,
        )

        results = anniversary + seasonal_items + rest

        # Enrich with poster URLs
        for item in results:
            item["poster_url"] = self._poster_url(item.get("emby_id"))

        # Persist
        await r.set(
            f"{self.CACHE_PREFIX}:suggestions:{user_id}",
            json.dumps(results),
            ex=self.CACHE_TTL,
        )

        source_str = "+".join(sources_used) if sources_used else "none"
        log.info("rewatch.built", user_id=user_id, sources=source_str,
                 candidates=len(candidates), results=len(results))
        return results

    async def get_item_history(self, user_id: int, item_id: str) -> dict:
        """Return full watch history for a single item (hover flyout).

        For items with a cached suggestion (which already carries last_watched),
        uses that directly.  Falls back to local DB then API sources.

        Returns: {"watches": [{"date": str, "source": str}],
                  "play_count": int, "note": str|None}
        """
        r = await get_redis()

        # Check cached suggestions for IMDB/emby resolution and fallback date
        raw_suggestions = await r.get(f"{self.CACHE_PREFIX}:suggestions:{user_id}")
        suggestion = None
        if raw_suggestions:
            for s in json.loads(raw_suggestions):
                if s.get("item_key") == item_id:
                    suggestion = s
                    break

        # Resolve the best IMDB/emby key for DB lookup
        lookup_imdb = None
        lookup_emby = None
        if suggestion:
            lookup_imdb = suggestion.get("imdb_id")
            lookup_emby = suggestion.get("emby_id")

        # Try local DB with the resolved ID
        db_result = None
        if ":" in item_id:
            provider, value = item_id.split(":", 1)
            # For simkl items, prefer IMDB lookup (simkl_id not in watch_history)
            if provider == "simkl" and lookup_imdb:
                db_result = await self._history_from_db(user_id, f"imdb:{lookup_imdb}")
            elif provider == "simkl" and lookup_emby:
                db_result = await self._history_from_db(user_id, f"emby:{lookup_emby}")
            else:
                db_result = await self._history_from_db(user_id, item_id)

        if db_result and db_result.get("watches"):
            # Dedup watches by date (same day = same watch)
            seen_dates: set[str] = set()
            deduped: list[dict] = []
            for w in db_result["watches"]:
                day = w["date"][:10] if w.get("date") else ""
                if day and day not in seen_dates:
                    seen_dates.add(day)
                    deduped.append(w)
            db_result["watches"] = deduped
            db_result["play_count"] = len(deduped)
            return db_result

        # If DB has nothing but suggestion has last_watched, use that
        if suggestion and suggestion.get("last_watched"):
            result = {
                "watches": [{"date": suggestion["last_watched"], "source": suggestion.get("source", "simkl")}],
                "play_count": 1,
                "note": None,
            }
            return result

        # Last resort: API sources (for pre-backfill state)
        simkl_result = await self._history_from_simkl(user_id, item_id)
        mdblist_result = await self._history_from_mdblist(user_id, item_id)
        emby_result = await self._history_from_emby(user_id, item_id)

        log.debug("rewatch.history_sources", user_id=user_id, item_id=item_id,
                  db=False, simkl=bool(simkl_result), mdblist=bool(mdblist_result),
                  emby=bool(emby_result))

        all_watches: list[dict] = []
        if simkl_result and simkl_result.get("watches"):
            all_watches.extend(simkl_result["watches"])
        if mdblist_result and mdblist_result.get("watches"):
            all_watches.extend(mdblist_result["watches"])
        if emby_result and emby_result.get("watches"):
            all_watches.extend(emby_result["watches"])

        deduped_all = self._deduplicate_watches(all_watches)
        deduped_all.sort(key=lambda w: w["date"], reverse=True)

        emby_play_count = emby_result.get("play_count", 0) if emby_result else 0
        mdblist_play_count = mdblist_result.get("play_count", 0) if mdblist_result else 0
        best_play_count = max(emby_play_count, mdblist_play_count)
        total_known = len(deduped_all)
        note = None
        if best_play_count > total_known and total_known > 0:
            extra = best_play_count - total_known
            note = f"{extra} additional watch{'es' if extra != 1 else ''} (dates unknown)"
        elif best_play_count > 1 and total_known == 0:
            note = f"Watched {best_play_count} times (no dates recorded)"
        play_count = max(best_play_count, total_known)

        result = {"watches": deduped_all, "play_count": play_count, "note": note}
        return result

    async def _history_from_db(self, user_id: int, item_id: str) -> dict | None:
        """Query local watch_history table for a single item."""
        from app.utils.database import async_session
        from sqlalchemy import select

        try:
            from app.models.schema import WatchHistory
        except ImportError:
            return None

        if ":" not in item_id:
            return None
        provider, value = item_id.split(":", 1)

        try:
            async with async_session() as db:
                q = select(WatchHistory).where(WatchHistory.user_id == user_id)
                if provider == "emby":
                    q = q.where(WatchHistory.emby_id == value)
                elif provider == "imdb":
                    q = q.where(WatchHistory.imdb_id == value)
                elif provider == "tmdb":
                    q = q.where(WatchHistory.tmdb_id == value)
                elif provider == "simkl":
                    q = q.where(WatchHistory.simkl_id == value)
                elif provider == "tvdb":
                    q = q.where(WatchHistory.tvdb_id == value)
                else:
                    return None

                q = q.order_by(WatchHistory.watched_at.desc())
                rows = (await db.execute(q)).scalars().all()

            if not rows:
                return None

            watches = [
                {"date": r.watched_at.strftime("%Y-%m-%d %H:%M") if r.watched_at else "",
                 "source": r.source or "db"}
                for r in rows
            ]
            return {"watches": watches, "play_count": len(watches), "note": None}
        except Exception as e:
            log.debug("rewatch.db_history_failed", user_id=user_id,
                      item_id=item_id, error=str(e)[:120])
            return None

    @staticmethod
    def _deduplicate_watches(watches: list[dict]) -> list[dict]:
        """Remove near-duplicate watch entries (within ±1 day tolerance).

        Keeps the entry with longer date string (more precision).
        """
        if not watches:
            return []

        # Parse dates for comparison
        parsed: list[tuple[datetime, dict]] = []
        for w in watches:
            try:
                date_str = w["date"]
                if len(date_str) > 10:
                    dt = datetime.strptime(date_str, "%Y-%m-%d %H:%M")
                else:
                    dt = datetime.strptime(date_str, "%Y-%m-%d")
                parsed.append((dt, w))
            except (ValueError, KeyError):
                continue

        # Sort by date
        parsed.sort(key=lambda x: x[0])

        deduped_dts: list[datetime] = []
        deduped: list[dict] = []
        for dt, w in parsed:
            is_dup = False
            for i, kept_dt in enumerate(deduped_dts):
                if abs((dt - kept_dt).total_seconds()) < 86400:
                    # Near-duplicate: keep the one with more precision
                    if len(w["date"]) > len(deduped[i]["date"]):
                        deduped[i] = w
                        deduped_dts[i] = dt
                    is_dup = True
                    break
            if not is_dup:
                deduped.append(w)
                deduped_dts.append(dt)

        return deduped

    async def dismiss(self, user_id: int, item_key: str) -> dict:
        """Dismiss an item from rewatch suggestions (DB-backed)."""
        from app.utils.database import async_session
        from app.models.schema import DismissedRewatchItem
        from sqlalchemy import select

        async with async_session() as db:
            existing = (await db.execute(
                select(DismissedRewatchItem).where(
                    DismissedRewatchItem.user_id == user_id,
                    DismissedRewatchItem.item_key == item_key,
                )
            )).scalar_one_or_none()
            if not existing:
                db.add(DismissedRewatchItem(user_id=user_id, item_key=item_key))
                await db.commit()

        # Remove from cached suggestions
        r = await get_redis()
        raw = await r.get(f"{self.CACHE_PREFIX}:suggestions:{user_id}")
        if raw:
            items = json.loads(raw)
            items = [i for i in items if i.get("item_key") != item_key]
            await r.set(f"{self.CACHE_PREFIX}:suggestions:{user_id}",
                        json.dumps(items), ex=self.CACHE_TTL)

        return {"status": "dismissed", "item_key": item_key}

    async def run_for_all_users(self):
        """Scheduler entry point — rebuild for every linked user."""
        from app.utils.database import async_session
        from app.models.schema import User
        from sqlalchemy import select

        async with async_session() as db:
            users = (await db.execute(
                select(User).where(User.simkl_access_token.isnot(None))
            )).scalars().all()

        for user in users:
            try:
                await self.build_suggestions(user.id)
            except Exception as e:
                log.warning("rewatch.build_failed", user_id=user.id,
                            error=str(e)[:200])

    # ------------------------------------------------------------------
    # Data source: Simkl
    # ------------------------------------------------------------------

    @staticmethod
    def _apply_rating_priority(candidates: list[dict], indexes: list,
                               min_rating: int) -> list[dict]:
        """Give each candidate its highest-priority rating, then re-check it."""
        kept = []
        for c in candidates:
            for index in indexes:
                rating = index.rating(c["item_type"], c.get("imdb_id"), c.get("tmdb_id"))
                if rating is not None:
                    c["rating"] = round(float(rating), 1)
                    break
            if c["rating"] >= min_rating:
                kept.append(c)
        return kept

    async def _candidates_from_simkl(self, user_id: int, min_rating: int,
                                     cutoff: datetime,
                                     found: dict | None = None) -> list[dict]:
        """Pull rated items from Simkl, cross-ref with history for dates."""
        from app.utils.database import async_session
        from app.models.schema import User
        from app.utils.simkl_client import SimklClient
        from app.utils.library_cache import LibraryCache
        from sqlalchemy import select

        async with async_session() as db:
            user = (await db.execute(
                select(User).where(User.id == user_id)
            )).scalar_one_or_none()

        if not user or not user.simkl_access_token:
            return []

        simkl = SimklClient(
            access_token=user.simkl_access_token,
            
            refresh_token=user.simkl_refresh_token,
            token_expires=user.simkl_token_expires,
        )

        try:
            from app.utils.app_ratings import load_app_ratings, simkl_rating_index
            async with async_session() as db:
                app_ratings = await load_app_ratings(db, user_id)

            # Get all ratings (movies + shows)
            ratings = await simkl.get_user_ratings("movies")
            ratings += await simkl.get_user_ratings("shows")
            if found is not None:
                found["simkl"] = simkl_rating_index(ratings)

            # Get history for last-watched dates
            history_movies = await simkl.get_history("movies", limit=10000)
            history_shows = await simkl.get_history("shows", limit=10000)

            # Build last-watched lookups:
            #   simkl_id -> most_recent_date
            #   imdb_id  -> most_recent_date (fallback)
            # /sync/all-items/ returns flat objects (no movie/show wrapper)
            # Date field can be "last_watched_at", "watched_at", or "updated_at"
            last_watched_by_simkl: dict[str, str] = {}
            last_watched_by_imdb: dict[str, str] = {}
            plays_by_simkl: dict[str, int] = {}
            plays_by_imdb: dict[str, int] = {}
            for entry in history_movies + history_shows:
                # Flat format: IDs directly on entry; wrapper format: inside movie/show
                item = entry.get("movie") or entry.get("show") or entry
                ids = item.get("ids", {})
                tid = str(ids.get("simkl") or ids.get("simkl_id") or "")
                iid = ids.get("imdb", "")
                watched_at = (
                    entry.get("last_watched_at")
                    or entry.get("watched_at")
                    or entry.get("updated_at")
                    or item.get("last_watched_at")
                    or item.get("watched_at")
                    or ""
                )
                plays = entry.get("plays") or item.get("plays") or 1
                if tid and watched_at:
                    if tid not in last_watched_by_simkl or watched_at > last_watched_by_simkl[tid]:
                        last_watched_by_simkl[tid] = watched_at
                    plays_by_simkl[tid] = max(plays_by_simkl.get(tid, 0), int(plays))
                if iid and watched_at:
                    if iid not in last_watched_by_imdb or watched_at > last_watched_by_imdb[iid]:
                        last_watched_by_imdb[iid] = watched_at
                    plays_by_imdb[iid] = max(plays_by_imdb.get(iid, 0), int(plays))

            log.debug("rewatch.simkl_history_lookup",
                      user_id=user_id,
                      ratings_count=len(ratings),
                      history_movies=len(history_movies),
                      history_shows=len(history_shows),
                      simkl_ids_mapped=len(last_watched_by_simkl),
                      imdb_ids_mapped=len(last_watched_by_imdb))

            candidates = []
            skipped_no_date = 0
            skipped_too_recent = 0
            skipped_low_rating = 0
            for rated in ratings:
                # /sync/ratings/ uses movie/show wrappers
                item = rated.get("movie") or rated.get("show") or rated
                ids = item.get("ids", {})
                simkl_id = str(ids.get("simkl") or ids.get("simkl_id") or "")
                imdb_id = ids.get("imdb", "")
                tmdb_id = str(ids.get("tmdb", ""))
                item_type = "movie" if "movie" in rated else "show"
                title = item.get("title", "Unknown")
                year = item.get("year")
                genres = [g.lower() for g in item.get("genres", [])]

                # A rating given in the app beats Simkl's, including the cut-off
                rating = app_ratings.rating(item_type, imdb_id, tmdb_id,
                                            default=rated.get("rating", 0))
                if rating < min_rating:
                    skipped_low_rating += 1
                    continue

                # Determine last watched date — try simkl_id first, then imdb fallback
                lw = last_watched_by_simkl.get(simkl_id, "")
                if not lw and imdb_id:
                    lw = last_watched_by_imdb.get(imdb_id, "")
                if not lw:
                    skipped_no_date += 1
                    continue  # Never watched according to history

                try:
                    lw_dt = datetime.fromisoformat(lw.replace("Z", "+00:00"))
                except (ValueError, TypeError):
                    continue

                if lw_dt > cutoff:
                    skipped_too_recent += 1
                    continue  # Watched too recently

                # Resolve Emby ID from library cache
                emby_id = None
                if imdb_id:
                    cached = await LibraryCache.find_by_provider_id("Imdb", imdb_id)
                    if cached:
                        emby_id = cached.get("emby_id")
                if not emby_id and tmdb_id:
                    cached = await LibraryCache.find_by_provider_id("Tmdb", tmdb_id)
                    if cached:
                        emby_id = cached.get("emby_id")

                # Determine play count from Simkl history
                pc = (plays_by_simkl.get(simkl_id, 0)
                      or plays_by_imdb.get(imdb_id, 0)
                      or 1)

                candidates.append({
                    "item_key": f"simkl:{simkl_id}",
                    "title": title,
                    "year": year,
                    "item_type": item_type,
                    "rating": rating,
                    "genres": genres,
                    "last_watched": lw_dt.strftime("%Y-%m-%d"),
                    "last_watched_iso": lw,
                    "simkl_id": simkl_id,
                    "imdb_id": imdb_id,
                    "tmdb_id": tmdb_id,
                    "emby_id": emby_id,
                    "in_library": emby_id is not None,
                    "source": "simkl",
                    "play_count": pc,
                })

            log.debug("rewatch.simkl_candidates_built",
                      user_id=user_id,
                      candidates=len(candidates),
                      skipped_low_rating=skipped_low_rating,
                      skipped_no_date=skipped_no_date,
                      skipped_too_recent=skipped_too_recent)
            return candidates
        except Exception as e:
            log.warning("rewatch.simkl_fetch_failed", user_id=user_id,
                        error=str(e)[:200])
            return []
        finally:
            await simkl.close()

    # ------------------------------------------------------------------
    # Data source: MDBList
    # ------------------------------------------------------------------

    @staticmethod
    async def _build_mdblist_client():
        """Build an MDBListClient using the stored API key, or None."""
        from app.utils.mdblist_client import MDBListClient
        r = await get_redis()
        raw = await secure_get("mdblist_api_key")
        if not raw:
            return None
        key = raw if isinstance(raw, str) else raw.decode()
        if not key:
            return None
        return MDBListClient(api_key=key)

    async def _fetch_mdblist_keywords(self, candidates: list[dict]) -> dict[str, list[str]]:
        """Batch-fetch MDBList keywords for candidates.

        Returns {item_key: [keyword_name, ...]} for items that have keywords.
        Uses the MDBList batch endpoint POST /{provider}/{media_type}/ with
        append_to_response=["keyword"].
        """
        from app.utils.redis_cache import get_redis

        mdb = await self._build_mdblist_client()
        if not mdb:
            return {}

        result: dict[str, list[str]] = {}
        r = await get_redis()

        try:
            # Group candidates by (provider, media_type) for batching
            # Only include items with IMDB or TMDB IDs
            groups: dict[tuple[str, str], list[dict]] = {}
            for c in candidates:
                imdb = c.get("imdb_id", "")
                tmdb = c.get("tmdb_id", "")
                mtype = c.get("item_type", "movie")
                if imdb:
                    groups.setdefault(("imdb", mtype), []).append(c)
                elif tmdb:
                    groups.setdefault(("tmdb", mtype), []).append(c)

            fetched = 0
            cached = 0
            for (provider, mtype), items in groups.items():
                # Check Redis cache first
                uncached: list[dict] = []
                for c in items:
                    pid = c.get("imdb_id") if provider == "imdb" else c.get("tmdb_id")
                    cache_key = f"rewatch:keywords:{provider}:{mtype}:{pid}"
                    raw = await r.get(cache_key)
                    if raw is not None:
                        kws = json.loads(raw)
                        if kws:
                            result[c["item_key"]] = kws
                        cached += 1
                    else:
                        uncached.append(c)

                if not uncached:
                    continue

                # Batch fetch in chunks of 200
                for start in range(0, len(uncached), 200):
                    chunk = uncached[start:start + 200]
                    ids = []
                    id_to_key: dict[str, str] = {}
                    for c in chunk:
                        pid = c.get("imdb_id") if provider == "imdb" else c.get("tmdb_id")
                        if pid:
                            ids.append(str(pid))
                            id_to_key[str(pid)] = c["item_key"]

                    if not ids:
                        continue

                    try:
                        resp = await mdb._post(
                            f"/{provider}/{mtype}/",
                            {"ids": ids, "append_to_response": ["keyword"]},
                        )
                    except Exception as e:
                        log.debug("rewatch.mdblist_keywords_failed",
                                  error=str(e)[:160])
                        continue

                    if isinstance(resp, dict):
                        resp = next(
                            (v for v in resp.values() if isinstance(v, list)),
                            [resp],
                        )

                    for info in resp or []:
                        words_raw = info.get("keywords") or info.get("keyword") or []
                        kw_names = []
                        for w in words_raw:
                            name = w.get("name") if isinstance(w, dict) else w
                            if isinstance(name, str):
                                kw_names.append(name)
                        kw_names = kw_names[:60]

                        # Match back to candidate
                        iids = info.get("ids") or info.get("provider_ids") or {}
                        match_id = (
                            iids.get("imdb") or iids.get("Imdb")
                            if provider == "imdb"
                            else str(iids.get("tmdb") or iids.get("Tmdb") or "")
                        )
                        if not match_id:
                            # Fallback: try top-level imdbid/id
                            mid = str(info.get("imdbid") or info.get("id") or "")
                            if mid.startswith("tt"):
                                match_id = mid
                            elif mid:
                                match_id = mid

                        item_key = id_to_key.get(str(match_id))
                        if item_key and kw_names:
                            result[item_key] = kw_names
                            fetched += 1

                        # Cache result (even empty) for 24h
                        if match_id:
                            cache_key = f"rewatch:keywords:{provider}:{mtype}:{match_id}"
                            await r.setex(cache_key, 86400,
                                          json.dumps(kw_names))

            log.debug("rewatch.mdblist_keywords",
                      candidates=len(candidates), fetched=fetched,
                      cached=cached, matched=len(result))
        except Exception as e:
            log.warning("rewatch.mdblist_keywords_error", error=str(e)[:200])
        finally:
            await mdb.close()

        return result

    async def _candidates_from_mdblist(self, user_id: int, min_rating: int,
                                       cutoff: datetime,
                                     found: dict | None = None) -> list[dict]:
        """Fallback: use MDBList /sync/watched + /sync/ratings when Simkl unavailable."""
        from app.utils.library_cache import LibraryCache

        mdb = await self._build_mdblist_client()
        if not mdb:
            log.debug("rewatch.mdblist_skipped", user_id=user_id, reason="no_api_key")
            return []

        try:
            # Fetch watched history and ratings
            watched_data = await mdb.get_watched()
            ratings_data = await mdb.get_all_ratings()

            from app.utils.database import async_session
            from app.utils.app_ratings import RatingIndex, load_app_ratings
            async with async_session() as db:
                app_ratings = await load_app_ratings(db, user_id)

            log.debug("rewatch.mdblist_raw", user_id=user_id,
                      watched_movies=len(watched_data.get("movies", [])),
                      watched_shows=len(watched_data.get("shows", [])),
                      rated_movies=len(ratings_data.get("movies", []) if isinstance(ratings_data, dict) else []),
                      rated_shows=len(ratings_data.get("shows", []) if isinstance(ratings_data, dict) else []))

            # ── Build Emby date lookup: imdb→LastPlayedDate ──
            # MDBList last_watched_at is often the sync date (not real watch date).
            # Emby's LastPlayedDate is the actual playback date.
            emby_date_lookup: dict[str, str] = {}  # imdb_id → date string
            try:
                from app.utils.database import async_session
                from app.models.schema import User
                from app.utils.emby_client import EmbyClient
                from sqlalchemy import select
                async with async_session() as db:
                    user = (await db.execute(
                        select(User).where(User.id == user_id)
                    )).scalar_one_or_none()
                if user:
                    emby = EmbyClient()
                    try:
                        for itype in ("Movie", "Series"):
                            resp = await emby.get_items(
                                user_id=user.emby_user_id,
                                item_type=itype,
                                filters="IsPlayed",
                                fields="ProviderIds,UserData,UserDataLastPlayedDate",
                                limit=5000,
                            )
                            items = resp.get("Items", []) if isinstance(resp, dict) else resp
                            for it in items:
                                lpd = (it.get("UserData") or {}).get("LastPlayedDate", "")
                                if not lpd:
                                    continue
                                pids = it.get("ProviderIds", {})
                                imdb = _provider_id(pids, "imdb")
                                if imdb:
                                    emby_date_lookup[imdb] = lpd
                                tmdb = _provider_id(pids, "tmdb")
                                if tmdb:
                                    emby_date_lookup[f"tmdb:{tmdb}"] = lpd
                    finally:
                        await emby.close()
                log.debug("rewatch.emby_date_lookup", user_id=user_id,
                          entries=len(emby_date_lookup))
            except Exception as e:
                log.debug("rewatch.emby_date_lookup_failed", error=str(e)[:120])

            # Build ratings lookup: (provider:id) -> rating
            rating_lookup: dict[str, float] = {}
            if isinstance(ratings_data, dict):
                for kind in ("movies", "shows"):
                    for item in ratings_data.get(kind, []):
                        r_val = item.get("rating")
                        if r_val is None:
                            continue
                        # MDBList wraps: {rating, movie: {ids: ...}}
                        inner = item.get("movie") or item.get("show") or item
                        ids = inner.get("ids", {})
                        for prov in ("imdb", "tmdb", "simkl", "mdblist"):
                            pid = ids.get(prov)
                            if pid:
                                rating_lookup[f"{prov}:{pid}"] = float(r_val)

            if found is not None:
                index = RatingIndex()
                for kind, item_type in (("movies", "movie"), ("shows", "show")):
                    for item in ratings_data.get(kind, []):
                        inner = item.get("movie") or item.get("show") or item
                        ids = inner.get("ids", {})
                        if item.get("rating") is not None:
                            index.add(item_type, ids.get("imdb"), ids.get("tmdb"),
                                      float(item["rating"]))
                found["mdblist"] = index

            candidates = []
            _dbg_no_date = 0
            _dbg_too_recent = 0
            _dbg_no_rating = 0
            _dbg_below_min = 0
            _dbg_total = 0
            for kind, item_type in (("movies", "movie"), ("shows", "show")):
                for entry in watched_data.get(kind, []):
                    _dbg_total += 1
                    # MDBList wraps: {last_watched_at, movie: {title, ids, year, ...}}
                    inner = entry.get("movie") or entry.get("show") or entry
                    ids = inner.get("ids", {})
                    title = inner.get("title", "Unknown")
                    year = inner.get("year")
                    genres = [g.lower() for g in inner.get("genres", [])]
                    plays = entry.get("plays", 1)

                    # Determine last watched date — try multiple field names
                    # Date fields live at the wrapper level, not inside movie/show
                    watched_at = (
                        entry.get("watched_at")
                        or entry.get("last_watched_at")
                        or entry.get("updated_at")
                        or entry.get("last_played")
                        or ""
                    )

                    # MDBList last_watched_at is often the sync date, not real watch date.
                    # Cross-reference with Emby's LastPlayedDate for more accurate data.
                    imdb_id_for_lookup = ids.get("imdb", "")
                    tmdb_id_for_lookup = str(ids.get("tmdb", "")) if ids.get("tmdb") else ""

                    emby_lpd = None
                    if imdb_id_for_lookup and imdb_id_for_lookup in emby_date_lookup:
                        emby_lpd = emby_date_lookup[imdb_id_for_lookup]
                    elif tmdb_id_for_lookup and f"tmdb:{tmdb_id_for_lookup}" in emby_date_lookup:
                        emby_lpd = emby_date_lookup[f"tmdb:{tmdb_id_for_lookup}"]

                    # Use Emby date if it's older (more likely the real watch date)
                    if emby_lpd:
                        try:
                            emby_dt = datetime.fromisoformat(
                                str(emby_lpd).replace("Z", "+00:00"))
                            if not watched_at:
                                watched_at = str(emby_lpd)
                            else:
                                mdb_dt = datetime.fromisoformat(
                                    watched_at.replace("Z", "+00:00"))
                                if emby_dt < mdb_dt:
                                    watched_at = str(emby_lpd)
                        except (ValueError, TypeError):
                            pass
                    if not watched_at:
                        _dbg_no_date += 1
                        continue
                    try:
                        lw_dt = datetime.fromisoformat(watched_at.replace("Z", "+00:00"))
                    except (ValueError, TypeError):
                        _dbg_no_date += 1
                        continue

                    if lw_dt > cutoff:
                        _dbg_too_recent += 1
                        continue  # Watched too recently

                    # Find rating from ratings lookup
                    rating = None
                    imdb_id = ids.get("imdb", "")
                    tmdb_id = str(ids.get("tmdb", "")) if ids.get("tmdb") else ""
                    simkl_id = str(ids.get("simkl") or ids.get("simkl_id") or "") if ids.get("simkl") else ""
                    mdblist_id = str(ids.get("mdblist", "")) if ids.get("mdblist") else ""

                    for key_str in (
                        f"imdb:{imdb_id}" if imdb_id else "",
                        f"tmdb:{tmdb_id}" if tmdb_id else "",
                        f"simkl:{simkl_id}" if simkl_id else "",
                        f"mdblist:{mdblist_id}" if mdblist_id else "",
                    ):
                        if key_str and key_str in rating_lookup:
                            rating = rating_lookup[key_str]
                            break

                    # A rating given in the app beats everything from MDBList
                    rating = app_ratings.rating(item_type, imdb_id, tmdb_id,
                                                default=rating)

                    # Fallback: check for rating in watched entry itself
                    if rating is None:
                        rating = entry.get("rating")
                    # Fallback: check for MDBList score (0-100 scale → 1-10)
                    if rating is None and entry.get("score") is not None:
                        try:
                            rating = round(float(entry["score"]) / 10, 1)
                        except (ValueError, TypeError):
                            pass

                    # Fallback: use Emby CommunityRating via library cache
                    if rating is None:
                        cached_item = None
                        if imdb_id:
                            cached_item = await LibraryCache.find_by_provider_id("Imdb", imdb_id)
                        if not cached_item and tmdb_id:
                            cached_item = await LibraryCache.find_by_provider_id("Tmdb", tmdb_id)
                        if cached_item:
                            rating = cached_item.get("community_rating")

                    if rating is None:
                        _dbg_no_rating += 1
                        continue
                    if float(rating) < min_rating:
                        _dbg_below_min += 1
                        continue
                    rating = float(rating)

                    # Resolve Emby ID from library cache
                    emby_id = None
                    if imdb_id:
                        cached = await LibraryCache.find_by_provider_id("Imdb", imdb_id)
                        if cached:
                            emby_id = cached.get("emby_id")
                    if not emby_id and tmdb_id:
                        cached = await LibraryCache.find_by_provider_id("Tmdb", tmdb_id)
                        if cached:
                            emby_id = cached.get("emby_id")

                    # Build item_key — prefer imdb, fall back to tmdb/mdblist
                    item_key = (
                        f"imdb:{imdb_id}" if imdb_id
                        else f"tmdb:{tmdb_id}" if tmdb_id
                        else f"mdblist:{mdblist_id}" if mdblist_id
                        else f"emby:{emby_id}" if emby_id
                        else None
                    )
                    if not item_key:
                        continue

                    candidates.append({
                        "item_key": item_key,
                        "title": title,
                        "year": year,
                        "item_type": item_type,
                        "rating": round(rating, 1),
                        "genres": genres,
                        "last_watched": lw_dt.strftime("%Y-%m-%d"),
                        "last_watched_iso": watched_at,
                        "simkl_id": simkl_id,
                        "imdb_id": imdb_id,
                        "tmdb_id": tmdb_id,
                        "emby_id": emby_id,
                        "in_library": emby_id is not None,
                        "play_count": plays,
                        "source": "mdblist",
                    })

            log.debug("rewatch.mdblist_filter_stages", user_id=user_id,
                     total=_dbg_total, no_date=_dbg_no_date,
                     too_recent=_dbg_too_recent, no_rating=_dbg_no_rating,
                     below_min=_dbg_below_min, passed=len(candidates),
                     min_rating=min_rating,
                     cutoff=cutoff.isoformat(),
                     rating_lookup_size=len(rating_lookup),
                     sample_date_fields=(
                         list(watched_data.get("movies", [{}])[0].keys())[:10]
                         if watched_data.get("movies") else "empty"
                     ))

            return candidates
        except Exception as e:
            log.warning("rewatch.mdblist_fetch_failed", user_id=user_id,
                        error=str(e)[:200])
            return []
        finally:
            await mdb.close()

    # ------------------------------------------------------------------
    # Data source: Emby
    # ------------------------------------------------------------------

    async def _candidates_from_emby(self, user_id: int, min_rating: int,
                                    cutoff: datetime) -> list[dict]:
        """Last resort: use Emby's UserData for LastPlayedDate + UserRating."""
        from app.utils.database import async_session
        from app.models.schema import User
        from app.utils.emby_client import EmbyClient
        from app.utils.library_cache import LibraryCache
        from sqlalchemy import select

        async with async_session() as db:
            user = (await db.execute(
                select(User).where(User.id == user_id)
            )).scalar_one_or_none()

        if not user:
            return []

        emby = EmbyClient()
        try:
            # Fetch played movies
            resp_movies = await emby.get_items(
                user_id=user.emby_user_id,
                item_type="Movie",
                filters="IsPlayed",
                fields="ProviderIds,Genres,ProductionYear,CommunityRating,UserData,UserDataLastPlayedDate",
                limit=5000,
            )
            movies = resp_movies.get("Items", []) if isinstance(resp_movies, dict) else resp_movies

            # Fetch played series
            resp_shows = await emby.get_items(
                user_id=user.emby_user_id,
                item_type="Series",
                filters="IsPlayed",
                fields="ProviderIds,Genres,ProductionYear,CommunityRating,UserData,UserDataLastPlayedDate",
                limit=5000,
            )
            shows = resp_shows.get("Items", []) if isinstance(resp_shows, dict) else resp_shows

            log.debug("rewatch.emby_items", user_id=user_id,
                      movies=len(movies), shows=len(shows))

            from app.utils.app_ratings import load_app_ratings
            async with async_session() as db:
                app_ratings = await load_app_ratings(db, user_id)

            candidates = []
            _emby_no_rating = 0
            _emby_below_min = 0
            _emby_no_date = 0
            _emby_too_recent = 0
            for item in (movies + shows):
                user_data = item.get("UserData", {})
                provider_ids = item.get("ProviderIds", {})
                item_type = "movie" if item.get("Type") == "Movie" else "show"
                genres = [g.lower() for g in item.get("Genres", [])]

                emby_id = item.get("Id")
                imdb_id = _provider_id(provider_ids, "imdb")
                tmdb_id = _provider_id(provider_ids, "tmdb")

                # Emby's bulk /Users/{id}/Items does not reliably return
                # ProviderIds for Series. Without an IMDB ID the dedup pass
                # can't match this against the same show from Simkl/MDBList,
                # so recover it from the library cache by title + year.
                if not imdb_id and not tmdb_id:
                    cached = await LibraryCache.find_by_title(
                        item.get("Name", ""), year=item.get("ProductionYear"),
                    )
                    if cached:
                        cached_pids = cached.get("provider_ids", {})
                        imdb_id = _provider_id(cached_pids, "imdb")
                        tmdb_id = _provider_id(cached_pids, "tmdb")
                # Rating given in the app first, then Emby's
                user_rating = app_ratings.rating(
                    item_type, imdb_id, tmdb_id,
                    default=user_data.get("Rating") or item.get("CommunityRating"),
                )

                if not user_rating:
                    _emby_no_rating += 1
                    continue
                if user_rating < min_rating:
                    _emby_below_min += 1
                    continue

                last_played = user_data.get("LastPlayedDate", "")
                if not last_played:
                    _emby_no_date += 1
                    continue

                try:
                    lp_dt = datetime.fromisoformat(last_played.replace("Z", "+00:00"))
                except (ValueError, TypeError):
                    _emby_no_date += 1
                    continue

                if lp_dt > cutoff:
                    _emby_too_recent += 1
                    continue

                item_key = f"emby:{emby_id}" if emby_id else f"imdb:{imdb_id}"

                candidates.append({
                    "item_key": item_key,
                    "title": item.get("Name", "Unknown"),
                    "year": item.get("ProductionYear"),
                    "item_type": item_type,
                    "rating": round(float(user_rating), 1),
                    "genres": genres,
                    "last_watched": lp_dt.strftime("%Y-%m-%d"),
                    "last_watched_iso": last_played,
                    "simkl_id": "",
                    "imdb_id": imdb_id,
                    "tmdb_id": tmdb_id,
                    "emby_id": emby_id,
                    "in_library": True,
                    "play_count": user_data.get("PlayCount", 1),
                    "source": "emby",
                })

            log.debug("rewatch.emby_filter_stages", user_id=user_id,
                     total=len(movies) + len(shows),
                     no_rating=_emby_no_rating, below_min=_emby_below_min,
                     no_date=_emby_no_date, too_recent=_emby_too_recent,
                     passed=len(candidates), min_rating=min_rating,
                     cutoff=cutoff.isoformat())
            return candidates
        except Exception as e:
            log.warning("rewatch.emby_fetch_failed", user_id=user_id,
                        error=str(e)[:200])
            return []
        finally:
            await emby.close()

    # ------------------------------------------------------------------
    # History lookups (for hover flyout)
    # ------------------------------------------------------------------

    async def _history_from_simkl(self, user_id: int, item_id: str) -> dict | None:
        """Fetch all watch dates for a single item from Simkl.

        item_id format: 'simkl:12345' or 'imdb:tt1234567'
        """
        from app.utils.database import async_session
        from app.models.schema import User
        from app.utils.simkl_client import SimklClient
        from sqlalchemy import select

        async with async_session() as db:
            user = (await db.execute(
                select(User).where(User.id == user_id)
            )).scalar_one_or_none()

        if not user or not user.simkl_access_token:
            return None

        simkl = SimklClient(
            access_token=user.simkl_access_token,
            
            refresh_token=user.simkl_refresh_token,
            token_expires=user.simkl_token_expires,
        )

        try:
            # Parse item_id to determine type and ID
            # We need to check both movies and shows history
            watches = []
            for kind in ("movies", "shows"):
                history = await simkl.get_history(kind, limit=10000)
                for entry in history:
                    item = entry.get("movie") or entry.get("show") or entry
                    ids = item.get("ids", {})
                    tid = str(ids.get("simkl") or ids.get("simkl_id") or "")
                    iid = ids.get("imdb", "")

                    match = (item_id == f"simkl:{tid}" or
                             item_id == f"imdb:{iid}" or
                             item_id == f"emby:{tid}")  # won't match but safe

                    if match:
                        watched_at = entry.get("watched_at", "")
                        if watched_at:
                            try:
                                dt = datetime.fromisoformat(watched_at.replace("Z", "+00:00"))
                                watches.append({
                                    "date": dt.strftime("%Y-%m-%d %H:%M"),
                                    "source": "simkl",
                                })
                            except (ValueError, TypeError):
                                pass

            watches.sort(key=lambda w: w["date"], reverse=True)
            return {
                "watches": watches,
                "play_count": len(watches),
            } if watches else None
        except Exception as e:
            log.warning("rewatch.simkl_history_failed", user_id=user_id,
                        item_id=item_id, error=str(e)[:200])
            return None
        finally:
            await simkl.close()

    async def _history_from_mdblist(self, user_id: int, item_id: str) -> dict | None:
        """Fetch watch history from MDBList /sync/watched for a single item.

        MDBList returns watched_at and plays count per item. We scan the
        full watched list and match by provider ID.
        """
        mdb = await self._build_mdblist_client()
        if not mdb:
            return None

        try:
            watched_data = await mdb.get_watched()

            # Parse the item_id to get provider and value
            if ":" not in item_id:
                return None
            provider, value = item_id.split(":", 1)

            for kind in ("movies", "shows"):
                for entry in watched_data.get(kind, []):
                    # MDBList wraps items: {watched_at, plays, movie: {ids, ...}}
                    inner = entry.get("movie") or entry.get("show") or entry
                    ids = inner.get("ids", {})

                    # Match by provider ID
                    entry_val = ids.get(provider)
                    if entry_val is not None and str(entry_val) == value:
                        watched_at = entry.get("watched_at") or entry.get("last_watched_at", "")
                        plays = entry.get("plays", 1)

                        watches = []
                        if watched_at:
                            try:
                                dt = datetime.fromisoformat(watched_at.replace("Z", "+00:00"))
                                watches.append({
                                    "date": dt.strftime("%Y-%m-%d %H:%M"),
                                    "source": "mdblist",
                                })
                            except (ValueError, TypeError):
                                pass

                        return {
                            "watches": watches,
                            "play_count": plays,
                            "note": (
                                f"Watched {plays} time{'s' if plays != 1 else ''} (MDBList)"
                                if plays > 1 and len(watches) <= 1 else None
                            ),
                        }

            return None
        except Exception as e:
            log.warning("rewatch.mdblist_history_failed", user_id=user_id,
                        item_id=item_id, error=str(e)[:200])
            return None
        finally:
            await mdb.close()

    async def _history_from_emby(self, user_id: int, item_id: str) -> dict | None:
        """Emby stores only LastPlayedDate + PlayCount (no individual dates)."""
        from app.utils.database import async_session
        from app.models.schema import User
        from app.utils.emby_client import EmbyClient
        from sqlalchemy import select

        async with async_session() as db:
            user = (await db.execute(
                select(User).where(User.id == user_id)
            )).scalar_one_or_none()

        if not user:
            return None

        # Extract the emby_id from item_key
        emby_id = None
        if item_id.startswith("emby:"):
            emby_id = item_id.split(":", 1)[1]
        else:
            # Try to resolve from library cache
            from app.utils.library_cache import LibraryCache
            if item_id.startswith("imdb:"):
                cached = await LibraryCache.find_by_provider_id("Imdb", item_id.split(":", 1)[1])
                if cached:
                    emby_id = cached.get("emby_id")
            elif item_id.startswith("simkl:"):
                # Can't resolve simkl ID to emby ID without more data
                return None

        if not emby_id:
            return None

        emby = EmbyClient()
        try:
            item = await emby.get_item_safe(emby_id, user_id=user.emby_user_id)
            if not item:
                return None

            user_data = item.get("UserData", {})
            play_count = user_data.get("PlayCount", 0)
            last_played = user_data.get("LastPlayedDate", "")

            watches = []
            if last_played:
                try:
                    dt = datetime.fromisoformat(last_played.replace("Z", "+00:00"))
                    watches.append({
                        "date": dt.strftime("%Y-%m-%d %H:%M"),
                        "source": "emby",
                    })
                except (ValueError, TypeError):
                    pass

            return {
                "watches": watches,
                "play_count": play_count,
                "note": f"Watched {play_count} time{'s' if play_count != 1 else ''}" if play_count > 1 and len(watches) == 1 else None,
            }
        except Exception as e:
            log.warning("rewatch.emby_history_failed", user_id=user_id,
                        item_id=item_id, error=str(e)[:200])
            return None
        finally:
            await emby.close()

    # ------------------------------------------------------------------
    # Scoring
    # ------------------------------------------------------------------

    def _score_candidate(self, c: dict, now: datetime, seasonal: bool,
                         mdblist_keywords: list[str] | None = None) -> float:
        """Compute recommendation score for a candidate."""
        score = 0.0

        # Rating component: higher rating = higher score
        rating = c.get("rating", 5)
        score += (rating / 10.0) * self.WEIGHT_RATING

        # Staleness component: longer since last watch = higher score (capped)
        try:
            lw = datetime.fromisoformat(c["last_watched_iso"].replace("Z", "+00:00"))
            years_since = (now - lw).days / 365.25
            capped = min(years_since, self.MAX_STALENESS_YEARS)
            score += (capped / self.MAX_STALENESS_YEARS) * self.WEIGHT_STALENESS
        except (ValueError, TypeError, KeyError):
            pass

        # Seasonal boost (genre match, title keyword, OR MDBList keyword)
        if seasonal:
            item_genres = [g.lower() for g in c.get("genres", [])]
            if _is_seasonal(c.get("title", ""), item_genres, now.month,
                            mdblist_keywords):
                score += self.WEIGHT_SEASONAL

        # Anniversary boost: watched within ±7 days of today in a prior year
        try:
            lw = datetime.fromisoformat(c["last_watched_iso"].replace("Z", "+00:00"))
            day_of_year_now = now.timetuple().tm_yday
            day_of_year_watched = lw.timetuple().tm_yday
            diff = abs(day_of_year_now - day_of_year_watched)
            # Handle year wrap (e.g. Dec 30 vs Jan 3)
            diff = min(diff, 365 - diff)
            if diff <= 7 and lw.year < now.year:
                score += self.WEIGHT_ANNIVERSARY
        except (ValueError, TypeError, KeyError):
            pass

        return score

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _poster_url(self, emby_id: str | None) -> str:
        """Construct proxied poster image URL (avoids exposing Emby API key)."""
        if not emby_id:
            return ""
        return f"/api/emby/image/{emby_id}/Primary?maxWidth=300"

    async def _load_dismissed(self, user_id: int) -> set[str]:
        """Load dismissed item keys from DB."""
        from app.utils.database import async_session
        from app.models.schema import DismissedRewatchItem
        from sqlalchemy import select

        try:
            async with async_session() as db:
                rows = (await db.execute(
                    select(DismissedRewatchItem.item_key).where(
                        DismissedRewatchItem.user_id == user_id
                    )
                )).scalars().all()
            return set(rows)
        except Exception:
            return set()
