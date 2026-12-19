import os
import json
import re
import time
import random
import requests
import psycopg2
from unidecode import unidecode
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

load_dotenv(dotenv_path="/Users/artemrostokin/lastfm-sync/.env")

# ===== НАСТРОЙКИ =====
BATCH_SIZE = int(os.environ.get('SPOTIFY_BATCH_SIZE', '45'))
RATE_LIMIT = float(os.environ.get('SPOTIFY_RATE_LIMIT', '30.0'))
STARTUP_DELAY_SEC = int(os.environ.get('SPOTIFY_STARTUP_DELAY', '120'))
MAX_RETRIES = 3
STATE_FILE = "backfill_state.json"
NOTFOUND_FILE = "spotify_notfound_cache.json"
INITIAL_CURSOR = 999_999_999
NOTFOUND_TTL_DAYS = int(os.environ.get('NOTFOUND_TTL_DAYS', '30'))

# Браузерные заголовки + jitter (A/B тест)
# 0 = старое поведение (только Authorization)
# 1 = browser UA + Accept + Referer + jitter в sleep
USE_BROWSER_HEADERS = os.environ.get('USE_BROWSER_HEADERS', '0') == '1'

# Mid-run cooldown (для разбиения батча на блоки, например 45 -> 3x15)
# 0 = off.
COOLDOWN_AFTER = int(os.environ.get('SPOTIFY_COOLDOWN_AFTER', '15'))
COOLDOWN_SEC = int(os.environ.get('SPOTIFY_COOLDOWN_SEC', '300'))

USER_AGENTS = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/16.6 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0",
]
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
    if not s:
        return ""
    return re.sub(r'[^a-z0-9]', '', unidecode(str(s)).lower().strip())


def _match(a, b):
    na, nb = _norm(a), _norm(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    if na in nb or nb in na:
        longer, shorter = max(len(na), len(nb)), min(len(na), len(nb))
        if longer and shorter / longer >= 0.7:
            return True
    return False


def _extract_release_year(album):
    if not album:
        return None
    raw = (album.get('release_date') or '').strip()
    if len(raw) >= 4 and raw[:4].isdigit():
        try:
            return int(raw[:4])
        except ValueError:
            return None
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


# ===== BROWSER HEADERS + JITTER =====

def _build_headers(token):
    h = {"Authorization": f"Bearer {token}"}
    if USE_BROWSER_HEADERS:
        h.update({
            "User-Agent": random.choice(USER_AGENTS),
            "Accept": "application/json",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://open.spotify.com/",
            "Origin": "https://open.spotify.com",
        })
    return h


def _jitter_sleep(base_seconds):
    if base_seconds <= 0:
        return
    if not USE_BROWSER_HEADERS:
        time.sleep(base_seconds)
        return
    jittered = base_seconds * random.uniform(0.7, 1.5)
    time.sleep(max(1.0, jittered))


# ===== SPOTIFY SEARCH =====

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
            time.sleep(2 ** attempt)
            continue

        if r.status_code == 429:
            ra = r.headers.get('Retry-After')
            try:
                ra = int(ra) if ra else 3600
            except (ValueError, TypeError):
                ra = 3600
            return None, ('ban', ra)
        if r.status_code == 401:
            return None, ('auth', None)
        if r.status_code in (502, 503, 504):
            time.sleep(2 ** attempt)
            continue
        if r.status_code != 200:
            time.sleep(2 ** attempt)
            continue

        items = r.json().get('tracks', {}).get('items', [])
        candidates = []
        for item in items:
            item_artists = item.get('artists') or []
            item_artist = item_artists[0].get('name', '') if item_artists else ''
            if _match(artist, item_artist):
                candidates.append(item)

        for item in candidates:
            if _match(track_name, item.get('name', '')):
                elapsed = time.time() - start
                rem = RATE_LIMIT - elapsed
                _jitter_sleep(rem)
                return _extract_meta(item), None

        if len(candidates) == 1:
            elapsed = time.time() - start
            rem = RATE_LIMIT - elapsed
            _jitter_sleep(rem)
            return _extract_meta(candidates[0]), None

        elapsed = time.time() - start
        rem = RATE_LIMIT - elapsed
        _jitter_sleep(rem)
        return None, None

    return None, ('network', None)


def search_track(token, artist, track_name):
    headers = _build_headers(token)
    queries = []
    if _norm(track_name) or _norm(artist):
        queries.append(f'artist:"{artist}" track:"{track_name}"')
    queries.append(f'{artist} {track_name}')

    for q in queries:
        meta, err = _try_query(headers, q, artist, track_name)
        if err is None:
            if meta is not None:
                return ('ok', meta)
            continue
        code, payload = err
        return (code, payload)
    return ('ok', None)


# ===== STATE =====

def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, encoding='utf-8') as f:
            return json.load(f)
    return {
        'last_id': 0,
        'consecutive_429s': 0,
        'total_processed': 0,
        'last_run_at': None,
        'ban_until': None,
    }


def save_state(state):
    tmp = STATE_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, STATE_FILE)


# ===== NOT-FOUND CACHE =====

def load_notfound():
    if os.path.exists(NOTFOUND_FILE):
        try:
            with open(NOTFOUND_FILE, encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_notfound(cache):
    tmp = NOTFOUND_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(cache, f, ensure_ascii=False)
    os.replace(tmp, NOTFOUND_FILE)


def _notfound_expired(ts_str, now):
    if not ts_str:
        return True
    try:
        ts = datetime.fromisoformat(ts_str.replace('Z', '+00:00'))
        return (now - ts).days >= NOTFOUND_TTL_DAYS
    except Exception:
        return True


def _notfound_active(notfound, key, now):
    if key not in notfound:
        return False
    return not _notfound_expired(notfound[key], now)


# ===== SPOTIFY AUTH =====

def get_token():
    h = {}
    if USE_BROWSER_HEADERS:
        h["User-Agent"] = random.choice(USER_AGENTS)
    r = requests.post(
        "https://accounts.spotify.com/api/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": os.environ["SPOTIFY_REFRESH_TOKEN"],
        },
        auth=(os.environ["SPOTIFY_CLIENT_ID"], os.environ["SPOTIFY_CLIENT_SECRET"]),
        headers=h,
        timeout=30,
    )
    r.raise_for_status()
    return r.json()["access_token"]


# ===== DB =====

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
    cur.close()
    conn.close()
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
            WHERE artist = %s AND track = %s AND track_id IS NULL
        """, (
            meta['track_id'], meta['album_id'], meta['primary_artist_id'],
            meta['isrc'], meta['album_type'], meta.get('release_year'),
            artist, track,
        ))
        conn.commit()
        return cur.rowcount
    finally:
        cur.close()
        conn.close()


def _compute_backoff_seconds(consecutive, retry_after):
    if consecutive >= 3:
        base = 24 * 3600
    elif consecutive == 2:
        base = 2 * 3600
    else:
        base = 30 * 60
    return min(max(retry_after, base), 24 * 3600)


# ===== MAIN =====

def main():
    print("=" * 60)
    print("BACKFILL SPOTIFY METADATA (not-found cache)")
    print(f"USE_BROWSER_HEADERS = {USE_BROWSER_HEADERS} "
          f"({'browser UA + jitter' if USE_BROWSER_HEADERS else 'baseline'})")
    print(f"BATCH_SIZE = {BATCH_SIZE}, RATE_LIMIT = {RATE_LIMIT}s, "
          f"STARTUP_DELAY = {STARTUP_DELAY_SEC}s")
    if COOLDOWN_AFTER:
        print(f"COOLDOWN = {COOLDOWN_SEC}s после каждых {COOLDOWN_AFTER} групп")
    print("=" * 60)

    state = load_state()
    notfound = load_notfound()
    run_started_at = datetime.now(timezone.utc)

    if state.get('ban_until'):
        try:
            bu = datetime.fromisoformat(state['ban_until'].replace('Z', '+00:00'))
        except (ValueError, TypeError):
            bu = None
        if bu and bu > run_started_at:
            rem = (bu - run_started_at).total_seconds()
            print(f"🚫 BAN ACTIVE до {bu.isoformat()} "
                  f"(осталось {rem/3600:.1f}ч, consecutive={state.get('consecutive_429s', 0)})")
            print(f"   Пропускаем. total_processed={state.get('total_processed', 0)}")
            return
        state['ban_until'] = None
        save_state(state)

    cursor = state.get('last_id', 0)
    if cursor == 0:
        cursor = INITIAL_CURSOR
        print(f"🔝 Начинаем с самых свежих (cursor={cursor})")
    else:
        print(f"🔽 Продолжаем вниз (cursor={cursor})")

    print(f"📂 Not-found cache: {len(notfound)} записей (TTL {NOTFOUND_TTL_DAYS} дней)")

    rows = fetch_batch(cursor, BATCH_SIZE)
    if not rows:
        print("📭 Больше нет групп без track_id — сбрасываю cursor в начало")
        state['last_id'] = 0
        state['last_run_at'] = datetime.now(timezone.utc).isoformat()
        save_state(state)
        return

    if STARTUP_DELAY_SEC > 0:
        print(f"⏳ Startup delay {STARTUP_DELAY_SEC}s перед первым запросом...", flush=True)
        time.sleep(STARTUP_DELAY_SEC)

    try:
        token = get_token()
    except Exception as e:
        print(f"❌ Ошибка получения токена: {e}")
        return

    print(f"🎯 Обрабатываю {len(rows)} групп (cursor={cursor})")

    api_processed = 0
    excluded = 0
    found_groups = 0
    found_rows = 0
    banned = False
    total_progress = 0

    for max_id, artist, track in rows:
        if COOLDOWN_AFTER and total_progress > 0 and total_progress % COOLDOWN_AFTER == 0:
            save_state(state)
            save_notfound(notfound)
            print(f"☕ Mid-run cooldown {COOLDOWN_SEC}s после {total_progress} групп", flush=True)
            time.sleep(COOLDOWN_SEC)

        key = f"{artist}|{track}"

        if _notfound_active(notfound, key, run_started_at):
            excluded += 1
            total_progress += 1
            state['last_id'] = max_id
            if total_progress % 10 == 0:
                print(f"   ... {total_progress}/{len(rows)} pairs, "
                      f"{api_processed} API, {excluded} excluded, "
                      f"{found_groups} found", flush=True)
            continue

        status, payload = search_track(token, artist, track)

        if status == 'ban':
            retry_after = payload
            state['consecutive_429s'] = state.get('consecutive_429s', 0) + 1
            n = state['consecutive_429s']
            ban_sec = _compute_backoff_seconds(n, retry_after)
            ban_now = datetime.now(timezone.utc)
            ban_until = ban_now + timedelta(seconds=ban_sec)
            state['ban_until'] = ban_until.isoformat()
            state['last_run_at'] = ban_now.isoformat()
            save_state(state)
            save_notfound(notfound)
            print(f"🚫 429 (consecutive={n}, Retry-After={retry_after}s). "
                  f"BAN {ban_sec/3600:.1f}ч")
            print(f"   API до бана: {api_processed}, excluded: {excluded}")
            banned = True
            break

        if status == 'auth':
            print("❌ 401 — refresh_token протух")
            break

        api_processed += 1

        if status == 'ok' and payload:
            try:
                n = update_batch(artist, track, payload)
                found_rows += n
                found_groups += 1
            except Exception as e:
                print(f"⚠️ UPDATE failed ({artist} — {track}): {e}")
        elif status == 'ok' and not payload:
            notfound[key] = datetime.now(timezone.utc).isoformat()

        total_progress += 1
        state['last_id'] = max_id
        state['total_processed'] = state.get('total_processed', 0) + 1

        if total_progress % 10 == 0:
            save_state(state)
            save_notfound(notfound)
            print(f"   ... {total_progress}/{len(rows)} pairs, "
                  f"{api_processed} API, {excluded} excluded, "
                  f"{found_groups} found ({found_rows} строк)", flush=True)

    if not banned:
        state['consecutive_429s'] = 0
        state['ban_until'] = None

    state['last_run_at'] = datetime.now(timezone.utc).isoformat()
    save_state(state)
    save_notfound(notfound)

    print(f"\n📊 Итог: {total_progress} групп обработано")
    print(f"   API запросов: {api_processed}")
    print(f"   Excluded (notfound cache): {excluded}")
    print(f"   Найдено: {found_groups} групп ({found_rows} строк)")
    print(f"   total_processed (накопительно): {state['total_processed']}")
    print(f"   notfound cache: {len(notfound)} записей")
    print(f"   Новый cursor: {state['last_id']}")
    if state.get('ban_until'):
        print(f"   ⚠️ ban_until: {state['ban_until']}")


if __name__ == '__main__':
    main()
