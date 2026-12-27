"""Rating priority: the app, then Simkl, then MDBList.

A score given in the app (UserRating.source == "user") always wins. Simkl
comes next, and MDBList only fills items neither of the other two has rated.
"""

from __future__ import annotations

from sqlalchemy import select

from app.models.schema import UserRating


def _id_keys(item_type: str, imdb_id, tmdb_id) -> list[tuple[str, str]]:
    # TMDB numbers overlap between movies and shows, so the type is part of the key
    kind = "movie" if item_type == "movie" else "show"
    keys = []
    if imdb_id:
        keys.append((kind, f"imdb:{imdb_id}"))
    if tmdb_id:
        keys.append((kind, f"tmdb:{tmdb_id}"))
    return keys


class RatingIndex:
    """Ratings looked up by item type plus IMDB or TMDB id."""

    def __init__(self) -> None:
        self._by_key: dict[tuple[str, str], dict] = {}
        self._entries: list[dict] = []

    def add(self, item_type: str, imdb_id, tmdb_id, rating, **extra) -> None:
        keys = _id_keys(item_type, imdb_id, tmdb_id)
        if not keys or rating is None:
            return
        entry = {"item_type": "movie" if item_type == "movie" else "show",
                 "imdb_id": imdb_id or "", "tmdb_id": str(tmdb_id or ""),
                 "rating": rating, **extra}
        # A later add for the same item replaces the earlier one
        for key in keys:
            old = self._by_key.get(key)
            if old is not None and old in self._entries:
                self._entries.remove(old)
        for key in keys:
            self._by_key[key] = entry
        self._entries.append(entry)

    def get(self, item_type: str, imdb_id=None, tmdb_id=None) -> dict | None:
        for key in _id_keys(item_type, imdb_id, tmdb_id):
            if key in self._by_key:
                return self._by_key[key]
        return None

    def rating(self, item_type: str, imdb_id=None, tmdb_id=None, default=None):
        entry = self.get(item_type, imdb_id, tmdb_id)
        return entry["rating"] if entry else default

    def entries(self) -> list[dict]:
        return list(self._entries)


async def load_app_ratings(db, user_id: int) -> RatingIndex:
    """Movie and show ratings the user gave in the app (episodes excluded)."""
    rows = (await db.execute(
        select(UserRating).where(
            UserRating.user_id == user_id,
            UserRating.source == "user",
            UserRating.item_type.in_(("movie", "show", "series")),
        ).order_by(UserRating.rated_at.asc().nulls_first(), UserRating.id.asc())
    )).scalars().all()

    index = RatingIndex()
    for row in rows:
        index.add(row.item_type, row.imdb_id, row.tmdb_id, row.rating,
                  title=row.title or "", genres=row.genres or [])
    return index


def simkl_rating_index(entries: list[dict]) -> RatingIndex:
    """Index the entries returned by SimklClient.get_user_ratings()."""
    index = RatingIndex()
    for entry in entries:
        item = entry.get("movie") or entry.get("show") or entry
        ids = item.get("ids") or {}
        kind = "movie" if "movie" in entry or str(entry.get("_type", "")).startswith("movie") else "show"
        if entry.get("rating"):
            index.add(kind, ids.get("imdb"), ids.get("tmdb"), entry["rating"],
                      title=item.get("title", ""),
                      genres=item.get("genres") or [])
    return index


def provider_ids(entry: dict) -> dict:
    """IMDB/TMDB ids in the shape the Simkl and MDBList rating calls expect."""
    ids: dict = {}
    if entry.get("imdb_id"):
        ids["imdb"] = entry["imdb_id"]
    if entry.get("tmdb_id"):
        try:
            ids["tmdb"] = int(entry["tmdb_id"])
        except (ValueError, TypeError):
            pass
    return ids
