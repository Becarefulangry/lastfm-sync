import os
import json
import re
import time
import requests
import psycopg2
from unidecode import unidecode
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

load_dotenv(dotenv_path="/Users/artemrostokin/lastfm-sync/.env")

# ===== НАСТРОЙКИ =====
BATCH_SIZE = int(os.environ.get('SPOTIFY_BATCH_SIZE', '100'))
RATE_LIMIT = float(os.environ.get('SPOTIFY_RATE_LIMIT', '15.0'))  # безопаснее 10
MAX_RETRIES = 3
STATE_FILE = "backfill_state.json"
INITIAL_CURSOR = 999_999_999
# =====================

DB_CONFIG = {
    'host': os.environ['SUPABASE_HOST'],
    'port': os.environ['SUPABASE_PORT'],
    'database': os.environ['SUPABASE_DATABASE'],
    'user': os.environ['SUPABASE_USER'],
    'password': os.environ['SUPABASE_PASSWORD'],
    'sslmode': 'require', 'connect_timeout': 30,
}


def _norm(s):
    if not s: return ""
    return re.sub(r'[^a-z0-9]', '', unidecode(str(s)).lower().strip())


def _match(a, b):
    na, nb = _norm(a), _norm(b)
    if not na or not nb: return False
    if na == nb: return True
    if na in nb or nb in na:
        longer, shorter = max(len(na), len(nb)), min(len(na), len(nb))
        if longer and shorter / longer >= 0.7: return True
    return False


def _extract_release_year(album):
    if not album: return None
    raw = (album.get('release_date') or '').strip()
    if len(raw) >= 4 and raw[:4].isdigit():
        try: return int(raw[:4])
        except ValueError: return None
    return None


def _extract_meta(item):
    album = item.get('album') or {}
    artists = item.get('artists') or []
    return {
        'track_id': item.get('id'),
        'album_id': album.get('id'),
        'primary_artist_id': artists[0].get('id') if artists else None,
        'isrc': (item.get('external_ids') or {}).get('isrc'),
        'album_type': album.get('album_type'),
        'release_year': _extract_release_year(album),
    }


def _try_query(headers, q, artist, track_name):
    for attempt in range(MAX_RETRIES):
        start = time.time()
        try:
            r = requests.get(
                "https://api.spotify.com/v1/search",
                headers=headers,
                params={"q": q, "type": "track", "limit": 10},
                timeout=20,
            )
        except Exception:
            time.sleep(2 ** attempt); continue

        if r.status_code == 429:
            ra_header = r.headers.get('Retry-After')
            try: ra = int(ra_header) if ra_header else 3600
            except (ValueError, TypeError): ra = 3600
            return None, ('ban', ra)

        if r.status_code == 401: return None, ('auth', None)
        if r.status_code in (502, 503, 504):
            time.sleep(2 ** attempt); continue
        if r.status_code != 200:
            time.sleep(2 ** attempt); continue

        items = r.json().get('tracks', {}).get('items', [])
        candidates = []
        for item in items:
            item_artists = item.get('artists') or []
            item_artist = item_artists[0].get('name', '') if item_artists else ''
            if _match(artist, item_artist): candidates.append(item)

        for item in candidates:
            if _match(track_name, item.get('name', '')):
                elapsed = time.time() - start
                rem = RATE_LIMIT - elapsed
                if rem > 0: time.sleep(rem)
                return _extract_meta(item), None

        if len(candidates) == 1:
            elapsed = time.time() - start
            rem = RATE_LIMIT - elapsed
            if rem > 0: time.sleep(rem)
            return _extract_meta(candidates[0]), None

        elapsed = time.time() - start
        rem = RATE_LIMIT - elapsed
        if rem > 0: time.sleep(rem)
        return None, None

    return None, ('network', None)


def search_track(token, artist, track_name):
    headers = {"Authorization": f"Bearer {token}"}
    queries = []
    if _norm(track_name) or _norm(artist):
        queries.append(f'artist:"{artist}" track:"{track_name}"')
    queries.append(f'{artist} {track_name}')

    for q in queries:
        meta, err = _try_query(headers, q, artist, track_name)
        if err is None:
            if meta is not None: return ('ok', meta)
            continue
        code, payload = err
        return (code, payload)
    return ('ok', None)


def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, encoding='utf-8') as f: return json.load(f)
    return {'last_id': 0, 'consecutive_429s': 0, 'total_processed': 0,
            'last_run_at': None, 'ban_until': None}


def save_state(state):
    tmp = STATE_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f: json.dump(state, f, indent=2)
    os.replace(tmp, STATE_FILE)


def get_token():
    r = requests.post(
        "https://accounts.spotify.com/api/token",
        data={"grant_type": "refresh_token",
              "refresh_token": os.environ["SPOTIFY_REFRESH_TOKEN"]},
        auth=(os.environ["SPOTIFY_CLIENT_ID"], os.environ["SPOTIFY_CLIENT_SECRET"]),
        timeout=30,
    )
    r.raise_for_status()
    return r.json()["access_token"]


def fetch_batch(cursor, limit):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        SELECT MAX(id) AS max_id, artist, track
        FROM public.scrobbles
        WHERE track_id IS NULL
          AND artist IS NOT NULL AND artist <> ''
          AND track IS NOT NULL AND track <> ''
        GROUP BY artist, track
        HAVING MAX(id) < %s
        ORDER BY MAX(id) DESC
        LIMIT %s
    """, (cursor, limit))
    rows = cur.fetchall()
    cur.close(); conn.close()
    return rows


def update_batch(artist, track, meta):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    try:
        cur.execute("""
            UPDATE public.scrobbles
            SET track_id = COALESCE(track_id, %s),
                album_id = COALESCE(album_id, %s),
                primary_artist_id = COALESCE(primary_artist_id, %s),
                isrc = COALESCE(isrc, %s),
                album_type = COALESCE(album_type, %s),
                release_year = COALESCE(release_year, %s)
            WHERE artist = %s AND track = %s
        """, (meta['track_id'], meta['album_id'], meta['primary_artist_id'],
              meta['isrc'], meta['album_type'], meta.get('release_year'),
              artist, track))
        conn.commit()
        return cur.rowcount
    finally:
        cur.close(); conn.close()


def _compute_backoff_seconds(consecutive: int, retry_after: int) -> int:
    """
    Exponential backoff, но с доверием Retry-After от Spotify.
    
    - consecutive=1 → max(retry_after, 30 мин)
    - consecutive=2 → max(retry_after, 2 ч)
    - consecutive>=3 → max(retry_after, 24 ч), но не больше 24 ч
    
    Spotify обычно возвращает Retry-After в секундах (16339s ≈ 4.5ч).
    Если Retry-After больше нашего backoff — доверяем Spotify.
    """
    # Базовый backoff по количеству подряд 429
    if consecutive >= 3:
        base = 24 * 3600      # 24 ч
    elif consecutive == 2:
        base = 2 * 3600       # 2 ч
    else:
        base = 30 * 60        # 30 мин

    # Доверяем Retry-After, если он больше базового, но не больше 24 ч
    final = max(retry_after, base)
    final = min(final, 24 * 3600)   # потолок — 24 ч
    return final


def main():
    print("=" * 60)
    print("BACKFILL SPOTIFY METADATA (2026 → 2010, группировка по artist+track)")
    print("=" * 60)

    state = load_state()
    now = datetime.now(timezone.utc)

    # === BAN CHECK (exponential backoff) ===
    ban_until_str = state.get('ban_until')
    if ban_until_str:
        try:
            ban_until = datetime.fromisoformat(ban_until_str.replace('Z', '+00:00'))
        except (ValueError, TypeError):
            ban_until = None

        if ban_until and ban_until > now:
            rem = (ban_until - now).total_seconds()
            print(f"🚫 BAN ACTIVE до {ban_until.isoformat()} "
                  f"(осталось {rem/3600:.1f}ч, "
                  f"consecutive={state.get('consecutive_429s', 0)})")
            print(f"   Пропускаем. total_processed={state.get('total_processed', 0)}")
            return
        else:
            # Бан истёк — чистим, но consecutive_429s НЕ сбрасываем
            # (сбросится только после чистого прогона)
            state['ban_until'] = None
            save_state(state)

    cursor = state.get('last_id', 0)
    if cursor == 0:
        cursor = INITIAL_CURSOR
        print(f"🔝 Начинаем с самых свежих (cursor={cursor})")
    else:
        print(f"🔽 Продолжаем вниз (cursor={cursor})")

    try:
        token = get_token()
    except Exception as e:
        print(f"❌ Ошибка получения токена: {e}"); return

    rows = fetch_batch(cursor, BATCH_SIZE)
    if not rows:
        print("📭 Больше нет групп без track_id — сбрасываю cursor в начало")
        state['last_id'] = 0
        state['last_run_at'] = now.isoformat()
        save_state(state)
        return

    print(f"🎯 Обрабатываю {len(rows)} групп (cursor={cursor})")
    print(f"   Ожидаемое время: ~{len(rows) * RATE_LIMIT * 1.3 / 60:.1f} мин")

    processed_groups = 0
    found_rows = 0
    found_groups = 0
    banned = False
    retry_after_from_spotify = None

    for max_id, artist, track in rows:
        status, payload = search_track(token, artist, track)

        if status == 'ban':
            retry_after_from_spotify = payload
            state['consecutive_429s'] = state.get('consecutive_429s', 0) + 1
            n = state['consecutive_429s']

            ban_sec = _compute_backoff_seconds(n, retry_after_from_spotify)
            ban_until = now + timedelta(seconds=ban_sec)
            state['ban_until'] = ban_until.isoformat()
            state['last_run_at'] = now.isoformat()
            save_state(state)

            print(f"🚫 429 (consecutive={n}, Spotify Retry-After={retry_after_from_spotify}s). "
                  f"BAN на {ban_sec/3600:.1f}ч до {state['ban_until']}")
            print(f"   Групп обработано до бана: {processed_groups}")
            banned = True
            break

        if status == 'auth':
            print(f"❌ 401 — refresh_token протух"); break

        if status == 'ok' and payload:
            try:
                n = update_batch(artist, track, payload)
                found_rows += n
                found_groups += 1
            except Exception as e:
                print(f"⚠️ Ошибка UPDATE ({artist} — {track}): {e}")
                continue

        processed_groups += 1
        state['last_id'] = max_id
        state['total_processed'] = state.get('total_processed', 0) + 1

        if processed_groups % 10 == 0:
            save_state(state)
            print(f"   ... {processed_groups} групп, {found_groups} найдено "
                  f"({found_rows} строк)", flush=True)

    # Сбрасываем счётчик 429 ТОЛЬКО после чистого прогона
    if not banned:
        state['consecutive_429s'] = 0
        state['ban_until'] = None

    state['last_run_at'] = now.isoformat()
    save_state(state)

    print(f"\n📊 Итог: {processed_groups} групп обработано")
    print(f"   Найдено: {found_groups} групп ({found_rows} строк обновлено)")
    print(f"   total_processed (групп за всё время): {state['total_processed']}")
    print(f"   Новый cursor: {state['last_id']}")
    if state.get('ban_until'):
        print(f"   ⚠️ ban_until: {state['ban_until']}")


if __name__ == '__main__':
    main()
