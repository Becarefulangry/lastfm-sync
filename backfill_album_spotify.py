#!/usr/bin/env python3
"""
PHASE 2: SPOTIFY ALBUM-LEVEL BACKFILL (DIRECT SUPABASE UPDATE)

Идёт от свежих скробблов вниз (начиная с 2026 и глубже), сжимает выборку
до уникальных пар (artist, album) без release_year и обогащает на уровне альбома:
- release_year
- album_id
- album_type
- primary_artist_id

Креды берутся из окружения / .env:
- SPOTIFY_BACKFILL_CLIENT_ID
- SPOTIFY_BACKFILL_CLIENT_SECRET
- SPOTIFY_BACKFILL_REFRESH_TOKEN
"""

import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
from psycopg2.extras import execute_values
import requests
from dotenv import load_dotenv

load_dotenv()

# ===== НАСТРОЙКИ =====
TABLE = "public.scrobbles"
BATCH_SIZE = int(os.environ.get("SP_ALBUM_BATCH_SIZE", "25000"))
MAX_ALBUMS = int(os.environ.get("SP_ALBUM_MAX_ALBUMS", "60"))
MIN_TRACKS_2026 = int(os.environ.get("SP_ALBUM_MIN_TRACKS_2026", "3"))
RATE_LIMIT = float(os.environ.get("SP_ALBUM_RATE_LIMIT", "2.5"))
STARTUP_DELAY_SEC = int(os.environ.get("SP_ALBUM_STARTUP_DELAY_SEC", "90"))
MAX_RUNTIME_SEC = int(os.environ.get("SP_ALBUM_MAX_RUNTIME_SEC", "2100"))
MAX_RETRY_AFTER_SEC = int(os.environ.get("SP_ALBUM_MAX_RETRY_AFTER_SEC", "600"))
MAX_429_STOPS = int(os.environ.get("SP_ALBUM_MAX_429_STOPS", "1"))
FLUSH_EVERY_ALBUMS = int(os.environ.get("SP_ALBUM_FLUSH_EVERY", "50"))
SAVE_EVERY_ALBUMS = int(os.environ.get("SP_ALBUM_SAVE_EVERY", "25"))
MARKET = os.environ.get("SP_ALBUM_MARKET", "US")

WRITE_SQL = os.environ.get("WRITE_SQL", "0") == "1"
USE_SUPABASE = os.environ.get("USE_SUPABASE", "true").lower() in ("1", "true", "yes")

STATE_PATH = Path(os.environ.get("SP_ALBUM_STATE_PATH", "phase2_spotify_album_state.json"))
CACHE_PATH = Path(os.environ.get("SP_ALBUM_CACHE_PATH", "phase2_spotify_album_cache.json"))

CLIENT_ID = os.environ.get("SPOTIFY_BACKFILL_CLIENT_ID", "").strip()
CLIENT_SECRET = os.environ.get("SPOTIFY_BACKFILL_CLIENT_SECRET", "").strip()
REFRESH_TOKEN = os.environ.get("SPOTIFY_BACKFILL_REFRESH_TOKEN", "").strip()

SPOTIFY_TOKEN_URL = "https://accounts.spotify.com/api/token"
SPOTIFY_SEARCH_URL = "https://api.spotify.com/v1/search"


def norm_key(artist: str, album: str) -> str:
    a = re.sub(r"\s+", " ", (artist or "").strip().lower())
    al = re.sub(r"\s+", " ", (album or "").strip().lower())
    return f"{a}|||{al}"


def clean_query_text(text: str) -> str:
    t = re.sub(r"\s*\([^)]*\)", "", text or "")
    t = re.sub(r"\s*\[[^\]]*\]", "", t)
    t = re.sub(r"\s*-\s*(remaster(ed)?|deluxe|expanded|edition|live|mono|stereo|version).*$", "", t, flags=re.I)
    return re.sub(r"\s+", " ", t).strip()


def extract_year(release_date: Optional[str]) -> Optional[int]:
    if not release_date:
        return None
    m = re.match(r"^(\d{4})", release_date.strip())
    if not m:
        return None
    y = int(m.group(1))
    return y if 1900 <= y <= 2030 else None


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path: Path, payload: Any) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def get_db_conn():
    if USE_SUPABASE:
        host = os.environ["SUPABASE_HOST"]
        port = int(os.environ.get("SUPABASE_PORT", "5432"))
        dbname = os.environ.get("SUPABASE_DATABASE", "postgres")
        user = os.environ["SUPABASE_USER"]
        password = os.environ["SUPABASE_PASSWORD"]
        return psycopg2.connect(
            host=host, port=port, dbname=dbname, user=user, password=password, sslmode="require"
        )
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=int(os.environ.get("PGPORT", "5432")),
        dbname=os.environ.get("PGDATABASE", "postgres"),
        user=os.environ.get("PGUSER", "postgres"),
        password=os.environ.get("PGPASSWORD", ""),
    )


class SpotifyAlbumClient:
    def __init__(self) -> None:
        if not (CLIENT_ID and CLIENT_SECRET and REFRESH_TOKEN):
            raise RuntimeError(
                "Missing Spotify backfill credentials: set SPOTIFY_BACKFILL_CLIENT_ID, "
                "SPOTIFY_BACKFILL_CLIENT_SECRET, SPOTIFY_BACKFILL_REFRESH_TOKEN"
            )
        self.session = requests.Session()
        self.access_token: Optional[str] = None
        self.token_expires_at: float = 0.0
        self.last_req_ts: float = 0.0
        self.api_calls: int = 0
        self.count_429: int = 0

    def refresh_access_token(self) -> None:
        resp = self.session.post(
            SPOTIFY_TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "refresh_token": REFRESH_TOKEN,
            },
            auth=(CLIENT_ID, CLIENT_SECRET),
            timeout=25,
        )
        resp.raise_for_status()
        data = resp.json()
        self.access_token = data["access_token"]
        expires_in = int(data.get("expires_in", 3600))
        self.token_expires_at = time.time() + max(60, expires_in - 60)

    def _ensure_token(self) -> str:
        if not self.access_token or time.time() >= self.token_expires_at:
            self.refresh_access_token()
        return self.access_token  # type: ignore[return-value]

    def _pace(self) -> None:
        elapsed = time.time() - self.last_req_ts
        if elapsed < RATE_LIMIT:
            time.sleep(RATE_LIMIT - elapsed)

    def search_album(self, artist: str, album: str) -> Tuple[str, Optional[Dict[str, Any]]]:
        """
        Возвращает (status, payload):
        - "ok": найден альбом {album_id, release_year, album_type, primary_artist_id, matched_name}
        - "not_found": альбом не найден
        - "rate_limit_abort": получен 429 (жёсткий предохранитель без эскалации бана)
        - "error": временная ошибка сети/API
        """
        queries = [f'album:"{album}" artist:"{artist}"']
        clean_al = clean_query_text(album)
        clean_ar = clean_query_text(artist)
        if clean_al and clean_ar and (clean_al != album or clean_ar != artist):
            queries.append(f'album:"{clean_al}" artist:"{clean_ar}"')

        for q in queries:
            self._pace()
            token = self._ensure_token()
            self.last_req_ts = time.time()
            self.api_calls += 1

            try:
                resp = self.session.get(
                    SPOTIFY_SEARCH_URL,
                    headers={"Authorization": f"Bearer {token}"},
                    params={"q": q, "type": "album", "limit": 5, "market": MARKET},
                    timeout=20,
                )
            except requests.RequestException as exc:
                print(f"   ⚠️ Network error on Spotify search: {exc}")
                return "error", None

            if resp.status_code == 429:
                self.count_429 += 1
                retry_after = int(resp.headers.get("Retry-After", "60"))
                print(f"   🛑 Spotify 429 (Retry-After={retry_after}s, limit={MAX_RETRY_AFTER_SEC}s)")
                return "rate_limit_abort", {"retry_after": retry_after}

            if resp.status_code == 401:
                self.refresh_access_token()
                continue

            if resp.status_code >= 500:
                print(f"   ⚠️ Spotify {resp.status_code} on query: {q}")
                return "error", None

            if resp.status_code != 200:
                return "error", None

            items = (resp.json().get("albums") or {}).get("items") or []
            if not items:
                continue

            best = self._pick_best_album(items, artist, album)
            if best:
                artists = best.get("artists") or []
                primary_artist_id = artists[0].get("id") if artists else None
                year = extract_year(best.get("release_date"))
                return "ok", {
                    "album_id": best.get("id"),
                    "release_year": year,
                    "album_type": best.get("album_type"),
                    "primary_artist_id": primary_artist_id,
                    "matched_name": best.get("name"),
                    "checked_at": datetime.now(timezone.utc).isoformat(),
                }

        return "not_found", None

    @staticmethod
    def _pick_best_album(items: List[Dict[str, Any]], artist: str, album: str) -> Optional[Dict[str, Any]]:
        ar_norm = clean_query_text(artist).lower()
        al_norm = clean_query_text(album).lower()

        scored: List[Tuple[int, Dict[str, Any]]] = []
        for item in items:
            name = clean_query_text(item.get("name") or "").lower()
            item_artists = [clean_query_text(a.get("name") or "").lower() for a in (item.get("artists") or [])]
            score = 0
            if name == al_norm:
                score += 5
            elif al_norm and (al_norm in name or name in al_norm):
                score += 2
            if ar_norm in item_artists:
                score += 5
            elif any(ar_norm and (ar_norm in ia or ia in ar_norm) for ia in item_artists):
                score += 2
            if extract_year(item.get("release_date")) is not None:
                score += 1
            scored.append((score, item))

        scored.sort(key=lambda x: x[0], reverse=True)
        top_score, top_item = scored[0]
        return top_item if top_score >= 5 else None


def fetch_album_queue(conn, seen_keys: set[str]) -> List[Dict[str, Any]]:
    sql = f"""
    WITH ranked_rows AS (
        SELECT
            id,
            artist,
            album,
            play_date,
            primary_artist_id,
            album_id,
            EXTRACT(YEAR FROM play_date)::int AS play_year
        FROM {TABLE}
        WHERE release_year IS NULL
          AND artist IS NOT NULL AND btrim(artist) <> ''
          AND album IS NOT NULL AND btrim(album) <> ''
        ORDER BY play_date DESC NULLS LAST, id DESC
        LIMIT %s
    ),
    grouped AS (
        SELECT
            artist,
            album,
            MAX(play_date) AS last_play_date,
            MAX(play_year) AS max_play_year,
            COUNT(*) AS null_rows_in_batch,
            MIN(primary_artist_id) AS known_primary_artist_id
        FROM ranked_rows
        GROUP BY artist, album
    )
    SELECT
        artist,
        album,
        last_play_date,
        max_play_year,
        null_rows_in_batch,
        known_primary_artist_id
    FROM grouped
    ORDER BY
        max_play_year DESC NULLS LAST,
        (known_primary_artist_id IS NOT NULL) DESC,
        null_rows_in_batch DESC,
        last_play_date DESC NULLS LAST
    """
    with conn.cursor() as cur:
        cur.execute(sql, (BATCH_SIZE,))
        rows = cur.fetchall()

    queue: List[Dict[str, Any]] = []
    for artist, album, last_play_date, max_play_year, null_rows, known_artist_id in rows:
        key = norm_key(artist, album)
        if key in seen_keys:
            continue
        queue.append(
            {
                "key": key,
                "artist": artist,
                "album": album,
                "last_play_date": str(last_play_date),
                "max_play_year": max_play_year,
                "null_rows_in_batch": null_rows,
                "known_primary_artist_id": known_artist_id,
            }
        )
        if len(queue) >= MAX_ALBUMS:
            break
    return queue


def flush_updates_to_db(
    conn,
    updates: List[Tuple[Optional[int], Optional[str], Optional[str], Optional[str], str, str]],
) -> int:
    if not updates or not WRITE_SQL:
        return 0

    sql = f"""
    UPDATE {TABLE} AS s
    SET
        release_year = COALESCE(s.release_year, v.release_year),
        album_id = COALESCE(s.album_id, v.album_id),
        album_type = COALESCE(s.album_type, v.album_type),
        primary_artist_id = COALESCE(s.primary_artist_id, v.primary_artist_id)
    FROM (VALUES %s) AS v(release_year, album_id, album_type, primary_artist_id, artist_norm, album_norm)
    WHERE s.release_year IS NULL
      AND lower(btrim(s.artist)) = v.artist_norm
      AND lower(btrim(s.album)) = v.album_norm
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, updates, page_size=200)
        updated = cur.rowcount
    conn.commit()
    return updated


def main() -> int:
    start_ts = time.time()
    now_utc = datetime.now(timezone.utc)
    print("=" * 64)
    print("PHASE 2: SPOTIFY ALBUM-LEVEL BACKFILL (2026 -> DOWN)")
    print(
        f"MAX_ALBUMS={MAX_ALBUMS}, RATE_LIMIT={RATE_LIMIT}s, "
        f"MAX_RUNTIME_SEC={MAX_RUNTIME_SEC}, MAX_RETRY_AFTER_SEC={MAX_RETRY_AFTER_SEC}, WRITE_SQL={int(WRITE_SQL)}"
    )
    print("=" * 64)

    state = load_json(
        STATE_PATH,
        {
            "runs": 0,
            "total_albums_checked": 0,
            "last_run_at": None,
            "ban_until": None,
            "last_aborted_by_429": False,
        },
    )

    ban_until_raw = state.get("ban_until")
    if ban_until_raw:
        try:
            ban_until_dt = datetime.fromisoformat(ban_until_raw)
            if now_utc < ban_until_dt:
                rem = (ban_until_dt - now_utc).total_seconds()
                print(f"⏸️ Активен ban_until={ban_until_raw} (осталось {rem:.0f}s) — пропускаю запросы")
                return 0
        except ValueError:
            pass

    if STARTUP_DELAY_SEC > 0:
        print(f"⏳ Startup delay: {STARTUP_DELAY_SEC}s...")
        time.sleep(STARTUP_DELAY_SEC)

    cache: Dict[str, Any] = load_json(CACHE_PATH, {})
    seen_keys = {k for k, v in cache.items() if isinstance(v, dict) and v.get("status") in ("ok", "not_found")}

    client = SpotifyAlbumClient()
    conn = get_db_conn()

    attempted = 0
    found = 0
    not_found = 0
    errors = 0
    updated_rows_total = 0
    aborted_by_429 = False
    aborted_on_album: Optional[str] = None
    last_retry_after: Optional[int] = None
    pending_updates: List[Tuple[Optional[int], Optional[str], Optional[str], Optional[str], str, str]] = []

    try:
        queue = fetch_album_queue(conn, seen_keys)
        print(f"📂 Кэш альбомов: {len(cache)} (проверенных: {len(seen_keys)}), очередь: {len(queue)}")

        for item in queue:
            if time.time() - start_ts >= MAX_RUNTIME_SEC:
                print("⏱️ Достигнут MAX_RUNTIME_SEC — штатно завершаю")
                break

            key = item["key"]
            artist = item["artist"]
            album = item["album"]

            status, payload = client.search_album(artist, album)

            if status == "rate_limit_abort":
                aborted_by_429 = True
                aborted_on_album = f"{artist} — {album}"
                retry_after = int((payload or {}).get("retry_after", 60))
                last_retry_after = retry_after
                state["ban_until"] = (datetime.now(timezone.utc) + timedelta(seconds=retry_after)).isoformat()
                print("🛑 Сработал предохранитель по Retry-After — завершаю без эскалации бана")
                break

            attempted += 1

            if status == "ok" and payload:
                found += 1
                cache[key] = {"status": "ok", **payload}
                artist_norm = re.sub(r"\s+", " ", artist.strip().lower())
                album_norm = re.sub(r"\s+", " ", album.strip().lower())
                pending_updates.append(
                    (
                        payload.get("release_year"),
                        payload.get("album_id"),
                        payload.get("album_type"),
                        payload.get("primary_artist_id") or item.get("known_primary_artist_id"),
                        artist_norm,
                        album_norm,
                    )
                )
            elif status == "not_found":
                not_found += 1
                cache[key] = {
                    "status": "not_found",
                    "checked_at": datetime.now(timezone.utc).isoformat(),
                }
            else:
                errors += 1

            if len(pending_updates) >= FLUSH_EVERY_ALBUMS:
                upd = flush_updates_to_db(conn, pending_updates)
                updated_rows_total += upd
                pending_updates.clear()

            if attempted % SAVE_EVERY_ALBUMS == 0:
                save_json(CACHE_PATH, cache)

        if pending_updates:
            upd = flush_updates_to_db(conn, pending_updates)
            updated_rows_total += upd
            pending_updates.clear()

    finally:
        save_json(CACHE_PATH, cache)
        state["runs"] = int(state.get("runs", 0)) + 1
        state["total_albums_checked"] = int(state.get("total_albums_checked", 0)) + attempted
        state["last_run_at"] = datetime.now(timezone.utc).isoformat()
        state["last_aborted_by_429"] = aborted_by_429
        state["last_retry_after_sec"] = last_retry_after
        state["aborted_on_album"] = aborted_on_album
        if not aborted_by_429:
            state["ban_until"] = None
        save_json(STATE_PATH, state)
        conn.close()

    elapsed = time.time() - start_ts
    print(
        f"📊 Итог: обработано={attempted}/{len(queue)}, API={client.api_calls}, 429={client.count_429}, "
        f"найдено={found}, not_found={not_found}, errors={errors}, "
        f"строк обновлено={updated_rows_total}, elapsed={elapsed:.1f}s, "
        f"aborted_by_429={aborted_by_429}, aborted_on={aborted_on_album}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
