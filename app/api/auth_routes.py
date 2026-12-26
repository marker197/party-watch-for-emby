"""Routes extracted from routes.py — auth_routes.py."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import structlog
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.models.schema import AppSetting, User
from app.utils.database import get_db
from app.utils.emby_client import EmbyClient
from app.utils.redis_cache import get_redis
from app.utils.secure_redis import secure_set
from app.utils.simkl_client import SimklClient
from app.security.auth import get_current_user, issue_tokens
from app.middleware.rate_limit import LIMITS, limiter
from app.api.route_helpers import VALID_PROVIDERS, _get_active_providers, _get_integration_provider, _provider_set, _put_setting

log = structlog.get_logger()

router = APIRouter()



class LinkRequest(BaseModel):
    emby_user_id: str
    emby_username: str = ""

class LinkPollRequest(BaseModel):
    emby_user_id: str
    device_code: str


@router.get("/api/integration-provider")
async def get_integration_provider(db: AsyncSession = Depends(get_db)):
    """Return the current integration provider setting."""
    provider = await _get_integration_provider(db)
    return {"provider": provider, "active": list(_provider_set(provider))}


@router.put("/api/integration-provider")
async def set_integration_provider(payload: dict, db: AsyncSession = Depends(get_db), _user: User = Depends(get_current_user)):
    """Set the integration provider: 'simkl', 'mdblist', 'both', or 'none'."""
    provider = payload.get("provider", "").strip().lower()
    if provider not in VALID_PROVIDERS:
        raise HTTPException(400, f"Invalid provider. Must be one of: {', '.join(sorted(VALID_PROVIDERS))}")

    r = await get_redis()
    await r.set("integration_provider", provider)
    # Inline upsert (can't use _put_setting — defined later in file)
    row = (await db.execute(select(AppSetting).where(AppSetting.key == "integration_provider"))).scalar_one_or_none()
    if row:
        row.value = provider
        row.updated_at = datetime.now(timezone.utc).replace(tzinfo=None)
    else:
        db.add(AppSetting(key="integration_provider", value=provider, updated_at=datetime.now(timezone.utc).replace(tzinfo=None)))
    await db.commit()

    log.info("integration_provider.changed", provider=provider)
    return {"status": "ok", "provider": provider, "active": list(_provider_set(provider))}


@router.get("/api/integration-provider/setup-required")
async def check_setup_required(db: AsyncSession = Depends(get_db)):
    """Check if first-run setup is needed (no provider configured yet)."""
    row = (await db.execute(
        select(AppSetting).where(AppSetting.key == "integration_provider")
    )).scalar_one_or_none()
    return {"setup_required": row is None}


# ═══════════════════════════════════════════════════════════════════════════



@router.post("/api/setup/test-emby")
async def setup_test_emby(payload: dict):
    """Test Emby connection with user-provided URL + API key (no auth required)."""
    import httpx

    url = (payload.get("emby_url") or "").strip().rstrip("/")
    key = (payload.get("emby_api_key") or "").strip()

    if not url or not key:
        raise HTTPException(400, "Both emby_url and emby_api_key are required.")

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            r = await client.get(
                f"{url}/System/Info/Public",
                params={"api_key": key},
            )
            r.raise_for_status()
            info = r.json()
            return {
                "status": "ok",
                "server_name": info.get("ServerName", ""),
                "version": info.get("Version", ""),
            }
    except httpx.ConnectError:
        raise HTTPException(502, f"Cannot reach {url} — check the URL and port.")
    except httpx.TimeoutException:
        raise HTTPException(504, f"Connection to {url} timed out.")
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 401:
            raise HTTPException(401, "API key rejected by Emby — check the key.")
        raise HTTPException(502, f"Emby returned HTTP {e.response.status_code}.")
    except Exception as e:
        raise HTTPException(502, f"Connection failed: {str(e)[:200]}")


@router.post("/api/setup/emby-users")
async def setup_emby_users(payload: dict):
    """Fetch the list of Emby users so the wizard can offer a picker.

    No auth required — this is part of the first-run setup flow.
    """
    import httpx

    url = (payload.get("emby_url") or "").strip().rstrip("/")
    key = (payload.get("emby_api_key") or "").strip()

    if not url or not key:
        raise HTTPException(400, "emby_url and emby_api_key are required.")

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{url}/Users",
                params={"api_key": key},
            )
            resp.raise_for_status()
            emby_users = resp.json()

        users = []
        for u in emby_users:
            is_admin = False
            policy = u.get("Policy") or {}
            if isinstance(policy, dict):
                is_admin = policy.get("IsAdministrator", False)
            users.append({
                "id": u["Id"],
                "name": u.get("Name", "Unknown"),
                "is_admin": is_admin,
            })
        # Admins first, then alphabetical
        users.sort(key=lambda x: (not x["is_admin"], x["name"].lower()))
        return {"users": users}
    except httpx.ConnectError:
        raise HTTPException(502, f"Cannot reach {url}.")
    except Exception as e:
        raise HTTPException(502, f"Failed to fetch users: {str(e)[:200]}")


@router.post("/api/setup/save")
async def setup_save_all(payload: dict, db: AsyncSession = Depends(get_db)):
    """Save all first-run wizard settings: Emby creds, provider, integration keys.

    Persists to both Redis and the DB (AppSetting table) so values survive
    container and Redis restarts. Also updates the in-memory settings object
    so EmbyClient picks up the new URL/key without a restart.
    """
    from app.config import settings
    from app.utils.secure_redis import secure_set

    emby_url = (payload.get("emby_url") or "").strip().rstrip("/")
    emby_api_key = (payload.get("emby_api_key") or "").strip()
    provider = (payload.get("provider") or "simkl").strip().lower()
    simkl_client_id = (payload.get("simkl_client_id") or "").strip()
    mdblist_client_id = (payload.get("mdblist_client_id") or "").strip()
    mdblist_client_secret = (payload.get("mdblist_client_secret") or "").strip()

    # User selected in wizard — emby_user_id + emby_username
    selected_user_id = (payload.get("emby_user_id") or "").strip()
    selected_username = (payload.get("emby_username") or "").strip()

    if not emby_url or not emby_api_key:
        raise HTTPException(400, "Emby URL and API key are required.")

    if provider not in VALID_PROVIDERS:
        raise HTTPException(400, f"Invalid provider: {provider}")

    r = await get_redis()

    # Helper to upsert an AppSetting row
    async def _upsert(key: str, value: str):
        row = (await db.execute(
            select(AppSetting).where(AppSetting.key == key)
        )).scalar_one_or_none()
        if row:
            row.value = value
            row.updated_at = datetime.now(timezone.utc).replace(tzinfo=None)
        else:
            db.add(AppSetting(
                key=key, value=value,
                updated_at=datetime.now(timezone.utc).replace(tzinfo=None),
            ))

    # 1. Emby credentials — save to Redis + DB + update in-memory
    await r.set("emby_url", emby_url)
    await r.set("emby_api_key", emby_api_key)
    await _upsert("emby_url", emby_url)
    await _upsert("emby_api_key", emby_api_key)

    settings.emby_url = emby_url
    settings.emby_api_key = emby_api_key

    # 2. Integration provider
    await r.set("integration_provider", provider)
    await _upsert("integration_provider", provider)

    # 3. Simkl client ID (if provided)
    if simkl_client_id:
        await secure_set("simkl_client_id", simkl_client_id)
        await _upsert("simkl_client_id", simkl_client_id)
        settings.simkl_client_id = simkl_client_id

    # 4. MDBList credentials (if provided)
    if mdblist_client_id:
        await secure_set("mdblist_api_key", mdblist_client_id)
        await _upsert("mdblist_api_key", mdblist_client_id)
    if mdblist_client_secret:
        await secure_set("mdblist_client_secret", mdblist_client_secret)
        await _upsert("mdblist_client_secret", mdblist_client_secret)

    await db.commit()

    # 5. Create the selected user (or fall back to first admin from Emby)
    #    get_current_user falls back to User.id=1 on LAN installs
    try:
        existing = (await db.execute(select(User).limit(1))).scalar_one_or_none()
        if not existing:
            if selected_user_id:
                # Wizard sent the user's choice
                db.add(User(
                    emby_user_id=selected_user_id,
                    emby_username=selected_username or "Admin",
                ))
                await db.commit()
                log.info("setup.default_user_created",
                         emby_user=selected_username)
            else:
                # Fallback: fetch users and pick the first admin
                import httpx
                async with httpx.AsyncClient(timeout=10.0) as client:
                    resp = await client.get(
                        f"{emby_url}/Users",
                        params={"api_key": emby_api_key},
                    )
                    resp.raise_for_status()
                    emby_users = resp.json()
                    if emby_users:
                        # Prefer admin user
                        pick = emby_users[0]
                        for u in emby_users:
                            policy = u.get("Policy") or {}
                            if isinstance(policy, dict) and policy.get("IsAdministrator"):
                                pick = u
                                break
                        db.add(User(
                            emby_user_id=pick["Id"],
                            emby_username=pick.get("Name", "Admin"),
                        ))
                        await db.commit()
                        log.info("setup.default_user_created",
                                 emby_user=pick.get("Name"))
    except Exception as e:
        log.warning("setup.default_user_skipped", error=str(e)[:200])

    log.info("setup.wizard_complete",
             provider=provider,
             emby_url=emby_url,
             simkl=bool(simkl_client_id),
             mdblist=bool(mdblist_client_id))

    return {"status": "ok", "provider": provider}



# ═══════════════════════════════════════════════════════════════════════════


class LinkRequest(BaseModel):
    emby_user_id: str
    emby_username: str = ""


class LinkPollRequest(BaseModel):
    emby_user_id: str
    device_code: str


@router.post("/auth/simkl/device-code")
@limiter.limit(LIMITS["auth"])
async def simkl_device_code(request: Request, db: AsyncSession = Depends(get_db)):
    """Start Simkl V2 device-code flow.  Returns device_code + user_code + verification_uri."""
    body = await request.json()
    emby_user_id = body.get("emby_user_id", "").strip()
    emby_username = body.get("emby_username", "").strip()
    if not emby_user_id:
        raise HTTPException(400, "emby_user_id is required")

    v2_client_id = settings.simkl_client_id_v2
    if not v2_client_id:
        raise HTTPException(400, "SIMKL_CLIENT_ID_V2 not configured — add it in Settings")

    user = (await db.execute(
        select(User).where(User.emby_user_id == emby_user_id)
    )).scalar_one_or_none()

    if not user:
        user = User(emby_user_id=emby_user_id, emby_username=emby_username)
        db.add(user)
        await db.commit()
        await db.refresh(user)

    simkl = SimklClient()
    try:
        result = await simkl.get_device_code_v2(v2_client_id)
    finally:
        await simkl.close()

    return {
        "device_code": result["device_code"],
        "user_code": result["user_code"],
        "verification_url": result.get("verification_uri", "https://simkl.com/pin"),
        "expires_in": result.get("expires_in", 900),
        "interval": result.get("interval", 5),
    }


@router.post("/auth/simkl/poll")
@limiter.limit(LIMITS["auth"])
async def simkl_poll(request: Request, db: AsyncSession = Depends(get_db)):
    """Poll for completed Simkl V2 device authorisation."""
    body = await request.json()
    device_code = body.get("device_code", "").strip()
    emby_user_id = body.get("emby_user_id", "").strip()
    if not device_code or not emby_user_id:
        raise HTTPException(400, "device_code and emby_user_id are required")

    v2_client_id = settings.simkl_client_id_v2
    if not v2_client_id:
        raise HTTPException(400, "SIMKL_CLIENT_ID_V2 not configured")

    simkl = SimklClient()
    try:
        token_data = await simkl.poll_device_token_v2(v2_client_id, None, device_code)
    finally:
        await simkl.close()

    if not token_data:
        return {"status": "pending"}

    user = (await db.execute(
        select(User).where(User.emby_user_id == emby_user_id)
    )).scalar_one_or_none()
    if not user:
        raise HTTPException(404, "User not found — call device-code first")

    # Store V2 tokens in the primary columns
    user.simkl_access_token = token_data["access_token"]
    user.simkl_refresh_token = token_data.get("refresh_token", "")
    expires_in = token_data.get("expires_in", 604800)  # 7 days default
    user.simkl_token_expires = (
        datetime.now(timezone.utc) + timedelta(seconds=expires_in)
    ).replace(tzinfo=None)

    # Fetch Simkl user ID + username using the new token
    authed = SimklClient(access_token=token_data["access_token"])
    try:
        me = await authed.get_me()
        # Dump response structure for debugging
        import json as _json
        me_summary = _json.dumps(me, default=str)[:500]
        log.info("simkl_poll.get_me_raw", response=me_summary)

        # Try nested user.ids.simkl (V1 format), then account.id, then top-level
        user_info = me.get("user", {})
        account_info = me.get("account", {})
        simkl_uid = (
            user_info.get("ids", {}).get("simkl", 0)
            or user_info.get("id", 0)
            or account_info.get("id", 0)
            or me.get("ids", {}).get("simkl", 0)
            or me.get("id", 0)
        )
        if simkl_uid:
            user.simkl_user_id = int(simkl_uid)
        user.simkl_username = (
            user_info.get("username", "")
            or user_info.get("name", "")
            or account_info.get("username", "")
            or account_info.get("name", "")
            or me.get("username", "")
            or me.get("name", "")
        )
        # Subscription tier sets the daily API allowance (free/pro/vip)
        acct_type = str(account_info.get("type") or "free").lower()
        try:
            from app.utils.redis_cache import get_redis
            await (await get_redis()).set("simkl_account_type", acct_type)
            row = (await db.execute(
                select(AppSetting).where(AppSetting.key == "simkl_account_type")
            )).scalar_one_or_none()
            if row:
                row.value = acct_type
            else:
                db.add(AppSetting(key="simkl_account_type", value=acct_type))
        except Exception as e:
            log.warning("simkl_poll.account_type_store_failed", error=str(e)[:120])
        log.info("simkl_poll.parsed_user", simkl_uid=simkl_uid,
                 username=user.simkl_username, account_type=acct_type)
    except Exception as e:
        log.warning("simkl_poll.get_me_failed", error=str(e)[:300])
    finally:
        await authed.close()

    await db.commit()

    tok = token_data["access_token"]
    tok_hint = f"{tok[:8]}\u2026{tok[-4:]}" if len(tok) > 12 else tok[:8]
    log.info("simkl_poll.linked", token_hint=tok_hint,
             simkl_user_id=user.simkl_user_id, expires_in=expires_in)

    # Issue JWT tokens to user
    tokens = await issue_tokens(user)

    return {
        "status": "linked",
        "simkl_username": user.simkl_username,
        "simkl_user_id": user.simkl_user_id,
        "access_token": tokens.access_token,
        "refresh_token": tokens.refresh_token,
        "token_type": tokens.token_type,
        "expires_in": tokens.expires_in,
    }


async def _resolve_display_name(
    user: User, source: str, redis_conn
) -> str:
    """Resolve a display name from the chosen profile source.

    Falls back to emby_username if the chosen source has no name available.
    """
    if source == "emby" or not source:
        return user.emby_username or user.emby_user_id

    if source == "simkl":
        name = user.simkl_username
        if name:
            return name
        # Fall back to emby if Simkl name not stored
        return user.emby_username or user.emby_user_id

    if source == "mdblist":
        # Try cached MDBList username first
        cached = await redis_conn.get(f"mdblist_username:{user.id}")
        if cached:
            return cached
        # Fetch from MDBList API and cache for 24h
        try:
            from app.utils.mdblist_client import MDBListClient
            from app.api.route_helpers import _get_mdblist_key
            mdb_key = await _get_mdblist_key()
            if mdb_key:
                mdb = MDBListClient(api_key=mdb_key)
                try:
                    info = await mdb.get_user()
                    mdb_name = info.get("username", "")
                    if mdb_name:
                        await redis_conn.set(
                            f"mdblist_username:{user.id}", mdb_name, ex=86400
                        )
                        return mdb_name
                finally:
                    await mdb.close()
        except Exception:
            pass
        # Fall back to emby
        return user.emby_username or user.emby_user_id

    return user.emby_username or user.emby_user_id


@router.get("/auth/users")
async def list_users(db: AsyncSession = Depends(get_db)):
    users = (await db.execute(select(User).order_by(User.id))).scalars().all()
    now = datetime.now(timezone.utc)
    r = await get_redis()
    result = []
    for u in users:
        expires = u.simkl_token_expires
        token_info = {}
        if expires:
            # DB-stored expires may be naive (pre-timezone-aware migration)
            if expires.tzinfo is None:
                expires = expires.replace(tzinfo=timezone.utc)
            delta = expires - now
            total_secs = int(delta.total_seconds())
            if total_secs > 0:
                days = total_secs // 86400
                hours = (total_secs % 86400) // 3600
                minutes = (total_secs % 3600) // 60
                token_info = {
                    "token_expires": expires.isoformat(),
                    "token_days_left": days,
                    "token_hours_left": hours,
                    "token_minutes_left": minutes,
                    "token_status": "ok" if days > 7 else "expiring_soon" if days >= 1 else "expiring_today",
                }
            else:
                token_info = {
                    "token_expires": expires.isoformat(),
                    "token_days_left": 0,
                    "token_hours_left": 0,
                    "token_minutes_left": 0,
                    "token_status": "expired",
                }
        # Resolve display name based on per-user setting
        dn_source = await r.get(f"display_name_source:{u.id}") or "emby"
        display_name = await _resolve_display_name(u, dn_source, r)
        result.append({
            "id": u.id,
            "emby_user_id": u.emby_user_id,
            "emby_username": u.emby_username,
            "simkl_username": u.simkl_username,
            "display_name": display_name,
            "display_name_source": dn_source,
            "linked": bool(u.simkl_access_token),
            **token_info,
        })
    return result


# Redis keys that hold one user's data, keyed by the internal user id.
_USER_REDIS_EXACT = (
    "queue_overflow", "queue_weights", "queue_staleness", "ml_drift",
    "scrobble_audit", "scrobble_dismissed", "scrobble_audit_dismissed",
    "rewatch:settings", "rewatch:suggestions", "rewatch_settings",
    "history_recs_v1", "continue_watching_v2", "playback_sync_v1",
    "watch_stats_v5", "watchlist_sync:last_run", "backfill_lock",
    "library_health_v2",
    "mdblist_published_list:queue", "mdblist_published_list:scrobble_misses",
)
# "<prefix>:<id>:..." families
_USER_REDIS_WILDCARD = (
    "scrobble_dedup", "scrobble_init_suppress", "airing_alerts:response",
)


@router.delete("/auth/users/{user_id}")
async def delete_user(
    user_id: int,
    db: AsyncSession = Depends(get_db),
    _user: User = Depends(get_current_user),
):
    """Remove a user and ALL of their data; other users are not touched.

    Deletes the user row and every row in every table with a ``user_id``
    column, the user's Redis keys, and their ML model files.  Afterwards the
    user-id counter is moved to the next free number, so if no users remain the
    next user linked becomes id 1 (and starts with a clean slate).
    """
    import glob
    import os
    from sqlalchemy import delete as sa_delete, text as sa_text
    from app.models.schema import WatchParty
    from app.utils.database import Base

    user = (await db.execute(select(User).where(User.id == user_id))).scalar_one_or_none()
    if not user:
        raise HTTPException(404, "User not found")
    name = user.emby_username or user.emby_user_id

    r = await get_redis()
    if await r.get(f"backfill_lock:{user_id}"):
        raise HTTPException(409, "A history import is running for this user. Wait for it to finish.")
    active = (await db.execute(
        select(WatchParty.id).where(
            WatchParty.host_user_id == user_id, WatchParty.status != "ended",
        ).limit(1)
    )).first()
    if active:
        raise HTTPException(409, "This user is hosting an active watch party. End it first.")

    # Model files recorded in the DB (read before the rows go away)
    model_paths: list[str] = []
    try:
        rows = (await db.execute(
            sa_text("SELECT model_path FROM ml_models WHERE user_id = :u"), {"u": user_id}
        )).all()
        model_paths = [row[0] for row in rows if row[0]]
    except Exception:
        await db.rollback()

    removed: dict[str, int] = {}
    try:
        # Watch parties this user hosted: their child rows first (no DB cascade
        # on these tables), then the parties themselves.
        hosted = sa_text("SELECT id FROM watch_parties WHERE host_user_id = :u")
        for child in ("watch_party_reactions", "watch_party_comments", "watch_party_participants"):
            await db.execute(
                sa_text(f"DELETE FROM {child} WHERE party_id IN ({hosted.text})"), {"u": user_id}
            )
        res = await db.execute(sa_text("DELETE FROM watch_parties WHERE host_user_id = :u"), {"u": user_id})
        if res.rowcount:
            removed["watch_parties"] = res.rowcount

        # Every table with a user_id column (children before parents).
        for table in reversed(Base.metadata.sorted_tables):
            if table.name == "users" or "user_id" not in table.c:
                continue
            res = await db.execute(sa_delete(table).where(table.c.user_id == user_id))
            if res.rowcount:
                removed[table.name] = res.rowcount

        await db.execute(sa_delete(User).where(User.id == user_id))
        await db.commit()
    except Exception as exc:
        await db.rollback()
        log.error("user_delete.failed", user_id=user_id, error=str(exc)[:200])
        raise HTTPException(500, f"Could not remove user: {str(exc)[:200]}")

    # Move the id counter to max(id)+1 (=1 when no users remain) so the next
    # user can take the lowest free id.  Safe: never lower than an existing id.
    try:
        await db.execute(sa_text(
            "SELECT setval(pg_get_serial_sequence('users','id'), "
            "COALESCE((SELECT MAX(id) FROM users), 0) + 1, false)"
        ))
        await db.commit()
    except Exception as exc:
        await db.rollback()
        log.warning("user_delete.sequence_reset_failed", error=str(exc)[:120])

    # Redis: this user's keys (exact names, then "<prefix>:<id>:*" families)
    redis_deleted = 0
    try:
        for prefix in _USER_REDIS_EXACT:
            redis_deleted += int(await r.delete(f"{prefix}:{user_id}") or 0)
        for prefix in _USER_REDIS_WILDCARD:
            async for key in r.scan_iter(match=f"{prefix}:{user_id}:*", count=200):
                redis_deleted += int(await r.delete(key) or 0)
        async for key in r.scan_iter(match=f"universe:{user_id}:*", count=200):
            redis_deleted += int(await r.delete(key) or 0)
    except Exception as exc:
        log.warning("user_delete.redis_cleanup_failed", error=str(exc)[:120])

    # ML model files
    models_dir = os.path.realpath("/app/models")
    candidates = set(model_paths)
    candidates.add(os.path.join(models_dir, f"user_{user_id}.pkl"))
    candidates.update(glob.glob(os.path.join(models_dir, f"{user_id}_v*.pkl")))
    files_deleted = 0
    for path in candidates:
        try:
            real = os.path.realpath(path)
            if real.startswith(models_dir + os.sep) and os.path.isfile(real):
                os.remove(real)
                files_deleted += 1
        except Exception:
            pass

    log.info("user_delete.done", user_id=user_id, name=name,
             tables=removed, redis_keys=redis_deleted, model_files=files_deleted)
    return {
        "status": "ok",
        "removed_user": name,
        "rows_deleted": removed,
        "redis_keys_deleted": redis_deleted,
        "model_files_deleted": files_deleted,
    }


@router.get("/auth/emby-users")
async def list_all_emby_users(db: AsyncSession = Depends(get_db)):
    """Return all Emby server users, auto-creating DB records for any missing.

    The watch party page needs every Emby user in the dropdown, not just
    those who have been through the Simkl link flow.
    """
    emby = EmbyClient()
    try:
        emby_users = await emby.get_users()
    except Exception as e:
        await emby.close()
        raise HTTPException(502, f"Could not reach Emby server: {e}")
    await emby.close()

    # Load existing DB users keyed by emby_user_id
    existing = (await db.execute(select(User))).scalars().all()
    by_emby_id = {u.emby_user_id: u for u in existing}

    created = 0
    for eu in emby_users:
        eid = eu.get("Id", "")
        if not eid:
            continue
        if eid not in by_emby_id:
            new_user = User(
                emby_user_id=eid,
                emby_username=eu.get("Name", ""),
            )
            db.add(new_user)
            by_emby_id[eid] = new_user
            created += 1
        else:
            # Update username if it changed on the Emby side
            db_user = by_emby_id[eid]
            emby_name = eu.get("Name", "")
            if emby_name and db_user.emby_username != emby_name:
                db_user.emby_username = emby_name

    if created:
        await db.commit()
        # Refresh to get auto-generated IDs
        for u in by_emby_id.values():
            await db.refresh(u)

    now = datetime.now(timezone.utc)
    r = await get_redis()
    result = []
    for u in by_emby_id.values():
        token_info = {}
        if u.simkl_token_expires:
            _exp = u.simkl_token_expires
            if _exp.tzinfo is None:
                _exp = _exp.replace(tzinfo=timezone.utc)
            delta = _exp - now
            total_secs = int(delta.total_seconds())
            if total_secs > 0:
                days = total_secs // 86400
                hours = (total_secs % 86400) // 3600
                minutes = (total_secs % 3600) // 60
                token_info = {
                    "token_status": "ok" if days > 7 else "expiring_soon" if days >= 1 else "expiring_today",
                    "token_days_left": days,
                    "token_hours_left": hours,
                    "token_minutes_left": minutes,
                }
            else:
                token_info = {
                    "token_status": "expired",
                    "token_days_left": 0,
                    "token_hours_left": 0,
                    "token_minutes_left": 0,
                }
        # Resolve display name based on per-user setting
        dn_source = await r.get(f"display_name_source:{u.id}") or "emby"
        display_name = await _resolve_display_name(u, dn_source, r)
        result.append({
            "id": u.id,
            "emby_user_id": u.emby_user_id,
            "emby_username": u.emby_username,
            "simkl_username": u.simkl_username,
            "display_name": display_name,
            "display_name_source": dn_source,
            "linked": bool(u.simkl_access_token),
            **token_info,
        })

    return result


# ═══════════════════════════════════════════════════════════════════════════
# Simkl Auth Status
# ═══════════════════════════════════════════════════════════════════════════


@router.get("/auth/simkl/status")
async def simkl_status_check(db: AsyncSession = Depends(get_db)):
    """Check Simkl auth status: configured, linked, token health."""
    v2_configured = bool(settings.simkl_client_id_v2)

    # Find any user with a Simkl link
    user = (await db.execute(
        select(User).where(User.simkl_access_token.isnot(None)).order_by(User.id)
    )).scalars().first()

    if not user:
        return {
            "v2_configured": v2_configured,
            "linked": False,
            "simkl_user_id": None,
            "simkl_username": None,
        }

    expired = False
    days_left = None
    if user.simkl_token_expires:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        delta = user.simkl_token_expires - now
        days_left = max(0, delta.days)
        expired = delta.total_seconds() <= 0

    return {
        "v2_configured": v2_configured,
        "linked": True,
        "expired": expired,
        "days_left": days_left,
        "has_refresh_token": bool(user.simkl_refresh_token),
        "simkl_user_id": user.simkl_user_id,
        "simkl_username": user.simkl_username,
        "emby_user_id": user.emby_user_id,
    }


# Keep legacy V2 URL aliases for frontend compat during transition
@router.get("/auth/simkl-v2/status")
async def simkl_v2_status_compat(db: AsyncSession = Depends(get_db)):
    """Legacy alias — redirects to /auth/simkl/status."""
    return await simkl_status_check(db)


@router.post("/auth/simkl-v2/device-code")
@limiter.limit(LIMITS["auth"])
async def simkl_v2_device_code_compat(request: Request, db: AsyncSession = Depends(get_db)):
    """Legacy alias — redirects to /auth/simkl/device-code."""
    return await simkl_device_code(request, db)


@router.post("/auth/simkl-v2/poll")
@limiter.limit(LIMITS["auth"])
async def simkl_v2_poll_compat(request: Request, db: AsyncSession = Depends(get_db)):
    """Legacy alias — redirects to /auth/simkl/poll."""
    return await simkl_poll(request, db)
