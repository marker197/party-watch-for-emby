"""Lightweight TMDB API client — watch providers & release dates.

The API key is stored in Redis (key ``tmdb_api_key``), configured via the
settings page.  If no key is set, all methods return empty results so the
feature degrades silently.
"""

from __future__ import annotations

import httpx
import structlog

from app.utils.redis_cache import get_redis
from app.utils.secure_redis import secure_get, secure_set

log = structlog.get_logger()

TMDB_BASE = "https://api.themoviedb.org/3"
TMDB_IMAGE_BASE = "https://image.tmdb.org/t/p/w45"

# Map TMDB network/provider names to local icon slugs.
# Keys are lowercase for case-insensitive matching.
_ICON_MAP = {
    "apple tv+": "apple-tv-plus",
    "apple tv plus": "apple-tv-plus",
    "netflix": "netflix",
    "max": "max",
    "hbo": "hbo",
    "hbo max": "max",
    "disney+": "disney-plus",
    "disney plus": "disney-plus",
    "amazon prime video": "amazon-prime-video",
    "prime video": "amazon-prime-video",
    "paramount+": "paramount-plus",
    "paramount plus": "paramount-plus",
    "hulu": "hulu",
    "peacock": "peacock",
    "peacock premium": "peacock",
    "bbc iplayer": "bbc-iplayer",
    "bbc one": "bbc-iplayer",
    "bbc two": "bbc-iplayer",
    "bbc three": "bbc-iplayer",
    "itv": "itv",
    "itv1": "itv",
    "itvx": "itv",
    "channel 4": "channel-4",
    "e4": "channel-4",
    "more4": "channel-4",
    "now tv": "now-tv",
    "now": "now-tv",
    "sky atlantic": "sky-go",
    "sky go": "sky-go",
    "sky one": "sky-go",
    "sky max": "sky-go",
    "britbox": "britbox",
    "crunchyroll": "crunchyroll",
    "starz": "starz",
    "showtime": "showtime",
    "sho": "showtime",
    "mgm+": "mgm-plus",
    "mgm plus": "mgm-plus",
    "amc": "amc-plus",
    "amc+": "amc-plus",
    "amc plus": "amc-plus",
    "bet+": "bet-plus",
    "discovery+": "discovery-plus",
    "discovery plus": "discovery-plus",
    "crave": "crave",
    "stan": "stan",
    "binge": "binge",
}


def _resolve_icon(name: str) -> str:
    """Return the local icon URL for a provider/network name, or empty string."""
    slug = _ICON_MAP.get(name.lower().strip())
    if slug:
        return f"/static/provider-icons/{slug}.svg"
    return ""


async def _get_api_key() -> str | None:
    """Read the TMDB API key from Redis."""
    try:
        r = await get_redis()
        key = await secure_get("tmdb_api_key")
        return key if key else None
    except Exception:
        return None


async def get_watch_providers(
    tmdb_id: int,
    media_type: str = "movie",
    country: str = "US",
) -> list[dict]:
    """Return streaming/network info for a movie or TV show.

    For TV shows: fetches the show details to get the ``networks`` field
    (e.g. Apple TV+, HBO, Netflix).  This is where the show *airs*, not
    where it can be rented/bought.

    For movies: fetches the watch/providers endpoint for ``flatrate``
    (subscription streaming) providers in the given country.

    Returns a list of dicts: ``[{name, logo_url}]``
    """
    api_key = await _get_api_key()
    if not api_key:
        return []

    cache_key = f"tmdb_providers:{media_type}:{tmdb_id}:{country}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            import json
            return json.loads(cached)
    except Exception:
        pass

    kind = "tv" if media_type in ("tv", "show") else "movie"

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            if kind == "tv":
                # For TV: fetch show details → networks array
                resp = await client.get(
                    f"{TMDB_BASE}/tv/{tmdb_id}",
                    params={"api_key": api_key},
                )
                resp.raise_for_status()
                data = resp.json()

                providers = []
                for net in data.get("networks", []):
                    name = net.get("name", "")
                    logo_path = net.get("logo_path", "")
                    local_icon = _resolve_icon(name)
                    providers.append({
                        "name": name,
                        "logo_url": local_icon or (f"{TMDB_IMAGE_BASE}{logo_path}" if logo_path else ""),
                    })

                log.info("tmdb.networks_fetched", tmdb_id=tmdb_id,
                         networks=[p["name"] for p in providers])

            else:
                # For movies: fetch watch/providers → flatrate
                resp = await client.get(
                    f"{TMDB_BASE}/movie/{tmdb_id}/watch/providers",
                    params={"api_key": api_key},
                )
                resp.raise_for_status()
                data = resp.json()

                results_by_country = data.get("results", {})
                country_data = results_by_country.get(country.upper(), {})

                providers = []
                for p in country_data.get("flatrate", []):
                    name = p.get("provider_name", "")
                    logo_path = p.get("logo_path", "")
                    local_icon = _resolve_icon(name)
                    providers.append({
                        "name": name,
                        "logo_url": local_icon or (f"{TMDB_IMAGE_BASE}{logo_path}" if logo_path else ""),
                    })

                log.info("tmdb.providers_fetched", tmdb_id=tmdb_id,
                         country=country.upper(),
                         available_countries=list(results_by_country.keys())[:10],
                         providers_found=len(providers))

        # Cache: 24h for results with data, 2h for empty
        try:
            import json
            r = await get_redis()
            ttl = 86400 if providers else 7200
            await r.setex(cache_key, ttl, json.dumps(providers))
        except Exception:
            pass

        return providers

    except Exception as e:
        log.debug("tmdb.providers_failed", tmdb_id=tmdb_id,
                  media_type=kind, error=str(e)[:120])
        return []


# TMDB release_date type codes
_RELEASE_TYPE_THEATRICAL = {1, 2, 3}  # Premiere, Theatrical (limited), Theatrical
_RELEASE_TYPE_DIGITAL = {4}
_RELEASE_TYPE_PHYSICAL = {5}


async def get_movie_release_dates(
    tmdb_id: int,
    country: str = "us",
) -> tuple[str | None, str | None, str | None]:
    """Return (theatrical, digital, physical) date strings for a movie.

    Hits ``/movie/{id}/release_dates`` which returns typed releases per
    country.  Tries the requested country first, falls back to US.

    Returns ISO date strings (YYYY-MM-DD) or None for each slot.
    Degrades silently if no TMDB key is configured.
    """
    api_key = await _get_api_key()
    if not api_key or not tmdb_id:
        return None, None, None

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"{TMDB_BASE}/movie/{tmdb_id}/release_dates",
                params={"api_key": api_key},
            )
            resp.raise_for_status()
            data = resp.json()
    except Exception as e:
        log.debug("tmdb.release_dates_failed", tmdb_id=tmdb_id,
                  error=str(e)[:120])
        return None, None, None

    # Build lookup: country_code → list of releases
    by_country: dict[str, list[dict]] = {}
    for entry in data.get("results", []):
        cc = (entry.get("iso_3166_1") or "").lower()
        if cc:
            by_country[cc] = entry.get("release_dates", [])

    # Try requested country first, then US fallback
    countries = [country.lower()]
    if country.lower() != "us":
        countries.append("us")

    theatrical = None
    digital = None
    physical = None

    for cc in countries:
        releases = by_country.get(cc, [])
        for rel in releases:
            rtype = rel.get("type")
            rdate = (rel.get("release_date") or "")[:10]  # "2026-07-15T00:00:00.000Z" → "2026-07-15"
            if not rdate or len(rdate) < 10:
                continue

            if rtype in _RELEASE_TYPE_THEATRICAL and not theatrical:
                theatrical = rdate
            elif rtype in _RELEASE_TYPE_DIGITAL and not digital:
                digital = rdate
            elif rtype in _RELEASE_TYPE_PHYSICAL and not physical:
                physical = rdate

        if theatrical or digital or physical:
            break  # got data from this country, stop

    log.debug("tmdb.release_dates_resolved", tmdb_id=tmdb_id,
              country=country, theatrical=theatrical,
              digital=digital, physical=physical)

    return theatrical, digital, physical


# ---------------------------------------------------------------------------
# Movie details & collection lookup (for universe auto-discovery)
# ---------------------------------------------------------------------------


async def get_movie_details(tmdb_id: int) -> dict | None:
    """Return basic movie info including ``belongs_to_collection``.

    Returns ``{id, title, belongs_to_collection: {id, name} | None}``
    or None on failure.  Cached 7 days.
    """
    api_key = await _get_api_key()
    if not api_key or not tmdb_id:
        return None

    import json

    cache_key = f"tmdb_movie:{tmdb_id}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            return json.loads(cached)
    except Exception:
        pass

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"{TMDB_BASE}/movie/{tmdb_id}",
                params={"api_key": api_key},
            )
            resp.raise_for_status()
            data = resp.json()

        result = {
            "id": data.get("id"),
            "title": data.get("title"),
            "release_date": data.get("release_date"),
            "belongs_to_collection": data.get("belongs_to_collection"),
        }

        try:
            r = await get_redis()
            await r.setex(cache_key, 604800, json.dumps(result))  # 7 days
        except Exception:
            pass

        return result

    except Exception as e:
        log.debug("tmdb.movie_details_failed", tmdb_id=tmdb_id,
                  error=str(e)[:120])
        return None


async def get_collection(collection_id: int) -> dict | None:
    """Return full TMDB collection with all member movies.

    Returns ``{id, name, parts: [{id, title, release_date}, ...]}``
    sorted by release date.  Cached 7 days.
    """
    api_key = await _get_api_key()
    if not api_key or not collection_id:
        return None

    import json

    cache_key = f"tmdb_collection:{collection_id}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            return json.loads(cached)
    except Exception:
        pass

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"{TMDB_BASE}/collection/{collection_id}",
                params={"api_key": api_key},
            )
            resp.raise_for_status()
            data = resp.json()

        parts = []
        for p in data.get("parts", []):
            parts.append({
                "id": p.get("id"),
                "title": p.get("title"),
                "release_date": p.get("release_date", ""),
            })

        # Sort by release date
        parts.sort(key=lambda x: x.get("release_date") or "9999")

        result = {
            "id": data.get("id"),
            "name": data.get("name"),
            "overview": data.get("overview", ""),
            "parts": parts,
        }

        try:
            r = await get_redis()
            await r.setex(cache_key, 604800, json.dumps(result))  # 7 days
        except Exception:
            pass

        return result

    except Exception as e:
        log.debug("tmdb.collection_failed", collection_id=collection_id,
                  error=str(e)[:120])
        return None


async def get_full_details(tmdb_id: int, media_type: str = "movie") -> dict | None:
    """Return rich details including credits, keywords, budget, revenue.

    media_type: 'movie' or 'tv'
    Cached 7 days.
    """
    api_key = await _get_api_key()
    if not api_key or not tmdb_id:
        return None

    import json

    cache_key = f"tmdb_full_v3:{media_type}:{tmdb_id}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            return json.loads(cached)
    except Exception:
        pass

    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.get(
                f"{TMDB_BASE}/{media_type}/{tmdb_id}",
                params={
                    "api_key": api_key,
                    "append_to_response": "credits,keywords,recommendations",
                },
            )
            resp.raise_for_status()
            data = resp.json()

        # Extract cast (top 20)
        credits = data.get("credits", {})
        cast = []
        for p in (credits.get("cast") or [])[:20]:
            cast.append({
                "name": p.get("name"),
                "character": p.get("character"),
                "profile_path": p.get("profile_path"),
                "order": p.get("order"),
            })

        # Extract crew (directors, writers)
        crew = []
        for p in credits.get("crew") or []:
            if p.get("job") in ("Director", "Writer", "Screenplay", "Creator"):
                crew.append({
                    "name": p.get("name"),
                    "job": p.get("job"),
                    "profile_path": p.get("profile_path"),
                })

        # Keywords
        kw_obj = data.get("keywords", {})
        keywords = [k.get("name") for k in (kw_obj.get("keywords") or kw_obj.get("results") or [])]

        # Production companies
        companies = [c.get("name") for c in (data.get("production_companies") or [])]

        # Production countries
        countries = [c.get("name") for c in (data.get("production_countries") or [])]

        # Languages
        languages = [l.get("english_name") for l in (data.get("spoken_languages") or [])]

        # IMDB ID: movies have it at top level; TV needs external_ids endpoint
        result_imdb_id = data.get("imdb_id")

        result = {
            "id": data.get("id"),
            "imdb_id": result_imdb_id,
            "title": data.get("title") or data.get("name"),
            "overview": data.get("overview"),
            "tagline": data.get("tagline"),
            "release_date": data.get("release_date") or data.get("first_air_date"),
            "runtime": data.get("runtime") or (data.get("episode_run_time") or [None])[0],
            "status": data.get("status"),
            "budget": data.get("budget"),
            "revenue": data.get("revenue"),
            "poster_path": data.get("poster_path"),
            "backdrop_path": data.get("backdrop_path"),
            "genres": [g.get("name") for g in (data.get("genres") or [])],
            "certification": data.get("certification"),
            "vote_average": data.get("vote_average"),
            "vote_count": data.get("vote_count"),
            "belongs_to_collection": data.get("belongs_to_collection"),
            "production_companies": companies,
            "production_countries": countries,
            "spoken_languages": languages,
            "cast": cast,
            "crew": crew,
            "keywords": keywords,
            "number_of_seasons": data.get("number_of_seasons"),
            "number_of_episodes": data.get("number_of_episodes"),
            "networks": [n.get("name") for n in (data.get("networks") or [])],
            "recommendations": [
                {
                    "id": rec.get("id"),
                    "title": rec.get("title") or rec.get("name"),
                    "poster_path": rec.get("poster_path"),
                    "vote_average": rec.get("vote_average"),
                    "release_date": rec.get("release_date") or rec.get("first_air_date"),
                    "media_type": rec.get("media_type", media_type),
                }
                for rec in (data.get("recommendations", {}).get("results") or [])[:12]
            ],
        }

        try:
            r = await get_redis()
            await r.setex(cache_key, 604800, json.dumps(result))
        except Exception:
            pass

        return result

    except Exception as e:
        log.debug("tmdb.full_details_failed", tmdb_id=tmdb_id,
                  media_type=media_type, error=str(e)[:120])
        return None

async def get_person_details(person_name: str) -> dict | None:
    """Search for a person by name then fetch their combined credits."""
    api_key = await _get_api_key()
    if not api_key or not person_name:
        return None

    import json

    cache_key = f"tmdb_person_v1:{person_name.lower().strip()}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            return json.loads(cached)
    except Exception:
        pass

    try:
        async with httpx.AsyncClient(timeout=15) as client:
            # Step 1: search person
            search_resp = await client.get(
                f"{TMDB_BASE}/search/person",
                params={"api_key": api_key, "query": person_name},
            )
            search_resp.raise_for_status()
            results = search_resp.json().get("results", [])
            if not results:
                return None

            person = results[0]
            person_id = person["id"]

            # Step 2: get combined credits
            credits_resp = await client.get(
                f"{TMDB_BASE}/person/{person_id}/combined_credits",
                params={"api_key": api_key},
            )
            credits_resp.raise_for_status()
            credits_data = credits_resp.json()

        cast = []
        for c in credits_data.get("cast") or []:
            cast.append({
                "id": c.get("id"),
                "title": c.get("title") or c.get("name"),
                "media_type": c.get("media_type", "movie"),
                "character": c.get("character"),
                "release_date": c.get("release_date") or c.get("first_air_date"),
                "poster_path": c.get("poster_path"),
                "backdrop_path": c.get("backdrop_path"),
                "vote_average": c.get("vote_average"),
                "vote_count": c.get("vote_count", 0),
                "popularity": c.get("popularity", 0),
            })
        # Sort by popularity descending, filter out very low-vote items
        cast = sorted(
            [c for c in cast if (c.get("vote_count") or 0) >= 5],
            key=lambda x: x.get("popularity", 0),
            reverse=True,
        )

        crew = []
        for c in credits_data.get("crew") or []:
            if c.get("job") in ("Director", "Writer", "Screenplay", "Creator", "Producer", "Executive Producer"):
                crew.append({
                    "id": c.get("id"),
                    "title": c.get("title") or c.get("name"),
                    "media_type": c.get("media_type", "movie"),
                    "job": c.get("job"),
                    "release_date": c.get("release_date") or c.get("first_air_date"),
                    "poster_path": c.get("poster_path"),
                    "backdrop_path": c.get("backdrop_path"),
                    "vote_average": c.get("vote_average"),
                    "vote_count": c.get("vote_count", 0),
                    "popularity": c.get("popularity", 0),
                })
        crew = sorted(
            [c for c in crew if (c.get("vote_count") or 0) >= 5],
            key=lambda x: x.get("popularity", 0),
            reverse=True,
        )

        result = {
            "person_id": person_id,
            "name": person.get("name"),
            "profile_path": person.get("profile_path"),
            "known_for_department": person.get("known_for_department"),
            "cast": cast,
            "crew": crew,
        }

        try:
            r = await get_redis()
            await r.setex(cache_key, 86400, json.dumps(result))
        except Exception:
            pass

        return result

    except Exception as e:
        log.debug("tmdb.person_details_failed", name=person_name, error=str(e)[:120])
        return None


async def get_popular_people(limit: int = 12) -> list[dict]:
    """Return a shuffled selection of popular people from TMDB.

    Fetches 3 pages (~60 people) and caches the full pool for 6 hours.
    Each call shuffles and picks ``limit`` from the pool so the
    suggestions feel fresh on every page load.
    """
    import json
    import random

    api_key = await _get_api_key()
    if not api_key:
        return []

    cache_key = "tmdb_popular_people_v2"
    pool: list[dict] | None = None
    try:
        _r = await get_redis()
        cached = await _r.get(cache_key)
        if cached:
            pool = json.loads(cached)
    except Exception:
        pass

    if pool is None:
        try:
            all_results: list[dict] = []
            async with httpx.AsyncClient(timeout=15) as client:
                for page in range(1, 4):
                    resp = await client.get(
                        f"{TMDB_BASE}/person/popular",
                        params={"api_key": api_key, "page": page},
                    )
                    resp.raise_for_status()
                    all_results.extend(resp.json().get("results", []))

            pool = []
            seen: set[str] = set()
            for p in all_results:
                name = p.get("name")
                if not name or name in seen:
                    continue
                seen.add(name)
                pool.append({
                    "name": name,
                    "profile_path": p.get("profile_path"),
                    "known_for_department": p.get("known_for_department"),
                    "known_for": [
                        kf.get("title") or kf.get("name")
                        for kf in (p.get("known_for") or [])[:2]
                    ],
                })

            try:
                _r = await get_redis()
                await _r.setex(cache_key, 21600, json.dumps(pool))  # 6h
            except Exception:
                pass
        except Exception as e:
            log.debug("tmdb.popular_people_failed", error=str(e)[:120])
            return []

    random.shuffle(pool)
    return pool[:limit]


async def get_tv_external_ids(tmdb_id: int) -> dict | None:
    """Return a TV show's external IDs from TMDB.

    Returns ``{tvdb_id, imdb_id, tmdb_id}`` or None on failure.
    Cached 7 days — external IDs effectively never change.

    Used by the filmography Sonarr send: TMDB is the only ID available
    for shows that aren't in the Emby library, but Sonarr keys on TVDB.
    Resolving here avoids Sonarr falling back to a title search, which
    silently picks the first lookup result and can add the wrong series.
    """
    api_key = await _get_api_key()
    if not api_key or not tmdb_id:
        return None

    import json

    cache_key = f"tmdb_tv_extids:{tmdb_id}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            return json.loads(cached)
    except Exception:
        pass

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"{TMDB_BASE}/tv/{tmdb_id}/external_ids",
                params={"api_key": api_key},
            )
            resp.raise_for_status()
            data = resp.json()

        result = {
            "tmdb_id": tmdb_id,
            "tvdb_id": data.get("tvdb_id"),
            "imdb_id": data.get("imdb_id"),
        }

        try:
            r = await get_redis()
            await r.setex(cache_key, 604800, json.dumps(result))  # 7 days
        except Exception:
            pass

        return result

    except Exception as e:
        log.debug("tmdb.tv_external_ids_failed", tmdb_id=tmdb_id,
                  error=str(e)[:120])
        return None


async def search_tmdb(
    query: str,
    media_type: str = "movie",
    year: int | None = None,
) -> list[dict]:
    """Search TMDB for movies or TV shows by title.

    Returns a list of result dicts with id, title/name, release_date, etc.
    ``media_type`` should be ``"movie"`` or ``"tv"``.
    """
    api_key = await _get_api_key()
    if not api_key or not query:
        return []

    endpoint = "movie" if media_type == "movie" else "tv"
    params: dict = {"api_key": api_key, "query": query}
    if year:
        params["year" if media_type == "movie" else "first_air_date_year"] = year

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"{TMDB_BASE}/search/{endpoint}",
                params=params,
            )
            resp.raise_for_status()
            return resp.json().get("results", [])
    except Exception as e:
        log.debug("tmdb.search_failed", query=query, error=str(e)[:120])
        return []


async def get_external_ids(tmdb_id: int, media_type: str = "movie") -> dict:
    """Return external IDs (imdb_id, tvdb_id) for a movie or TV show.

    For TV shows, delegates to ``get_tv_external_ids``.  For movies,
    fetches ``/movie/{id}/external_ids``.  Cached 7 days.
    """
    if media_type == "tv":
        return await get_tv_external_ids(tmdb_id) or {}

    api_key = await _get_api_key()
    if not api_key or not tmdb_id:
        return {}

    import json

    cache_key = f"tmdb_movie_extids:{tmdb_id}"
    try:
        r = await get_redis()
        cached = await r.get(cache_key)
        if cached:
            return json.loads(cached)
    except Exception:
        pass

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"{TMDB_BASE}/movie/{tmdb_id}/external_ids",
                params={"api_key": api_key},
            )
            resp.raise_for_status()
            data = resp.json()

        result = {
            "tmdb_id": tmdb_id,
            "imdb_id": data.get("imdb_id"),
        }

        try:
            r = await get_redis()
            await r.setex(cache_key, 604800, json.dumps(result))
        except Exception:
            pass

        return result

    except Exception as e:
        log.debug("tmdb.movie_external_ids_failed", tmdb_id=tmdb_id,
                  error=str(e)[:120])
        return {}
