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
BATCH_SIZE = int(os.environ.get('SPOTIFY_BATCH_SIZE', '25'))   # групп (artist, track) за прогон
RATE_LIMIT = float(os.environ.get('SPOTIFY_RATE_LIMIT', '10.0'))
MAX_RETRIES = 3
STATE_FILE = "backfill_state.json"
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
    """Один query с retry. Возвращает (meta, error)."""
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
            ra = r.headers.get('Retry-After')
            try: ra = int(ra) if ra else 3600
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

        # 1) Strict match трека
        for item in candidates:
            if _match(track_name, item.get('name', '')):
                elapsed = time.time() - start
                rem = RATE_LIMIT - elapsed
                if rem > 0: time.sleep(rem)
                return _extract_meta(item), None

        # 2) Fallback: ровно один кандидат
        if len(candidates) == 1:
            elapsed = time.time() - start
            rem = RATE_LIMIT - elapsed
            if rem > 0: time.sleep(rem)
            return _extract_meta(candidates[0]), None

        # 3) Ничего не matched
        elapsed = time.time() - start
        rem = RATE_LIMIT - elapsed
        if rem > 0: time.sleep(rem)
        return None, None

    return None, ('network', None)


def search_track(token, artist, track_name):
    """Multi-strategy. Пропускаем A для CJK — экономим запросы."""
    headers = {"Authorization": f"Bearer {token}"}

    queries = []
    # A — только если есть что нормализовать (латиница/кириллица)
    if _norm(track_name) or _norm(artist):
        queries.append(f'artist:"{artist}" track:"{track_name}"')
    # C — bare, всегда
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
    return {'ban_until': None, 'last_id': 0, 'consecutive_429s': 0,
            'total_processed': 0, 'last_run_at': None}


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


def fetch_batch(last_id, limit):
    """
    Возвращает группы (artist, track), где есть строки с track_id IS NULL,
    и MAX(id) группы > last_id (есть необработанные строки после курсора).
    """
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        SELECT MIN(id) AS min_id, MAX(id) AS max_id, artist, track
        FROM public.scrobbles
        WHERE track_id IS NULL
          AND artist IS NOT NULL AND artist <> ''
          AND track IS NOT NULL AND track <> ''
        GROUP BY artist, track
        HAVING MIN(id) > %s
        ORDER BY MIN(id)
        LIMIT %s
    """, (last_id, limit))
    rows = cur.fetchall()
    cur.close(); conn.close()
    return rows


def update_batch(artist, track, meta):
    """
    UPDATE ВСЕХ строк с этим (artist, track).
    COALESCE — не перезаписывает уже найденное (release_year, isrc и т.д.).
    Возвращает количество обновлённых строк.
    """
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


def main():
    print("=" * 60)
    print("BACKFILL SPOTIFY METADATA (группировка по artist+track)")
    print("=" * 60)

    state = load_state()
    now = datetime.now(timezone.utc)

    if state.get('ban_until'):
        bu = datetime.fromisoformat(state['ban_until'].replace('Z', '+00:00'))
        if bu > now:
            rem = bu - now
            print(f"🚫 BAN ACTIVE до {bu.isoformat()} ({rem.total_seconds()/60:.1f} мин)")
            print(f"   Пропускаем. total_processed={state.get('total_processed', 0)}")
            return

    try:
        token = get_token()
    except Exception as e:
        print(f"❌ Ошибка получения токена: {e}"); return

    rows = fetch_batch(state.get('last_id', 0), BATCH_SIZE)
    if not rows:
        print("📭 Больше нет групп с track_id IS NULL — сбрасываю last_id=0")
        state['last_id'] = 0; save_state(state); return

    print(f"🎯 Обрабатываю {len(rows)} групп (last_id={state.get('last_id', 0)})")
    print(f"   Ожидаемое время: ~{len(rows) * RATE_LIMIT * 1.3 / 60:.1f} мин")

    processed_groups = 0
    found_rows = 0
    found_groups = 0
    banned = False

    for min_id, max_id, artist, track in rows:
        status, payload = search_track(token, artist, track)

        if status == 'ban':
            ra = payload
            state['consecutive_429s'] = state.get('consecutive_429s', 0) + 1
            ban_sec = max(ra, 86400) if state['consecutive_429s'] >= 3 else ra
            state['ban_until'] = (now + timedelta(seconds=ban_sec)).isoformat()
            save_state(state)
            print(f"🚫 429. BAN до {state['ban_until']} ({ban_sec/3600:.1f} ч). "
                  f"Групп обработано: {processed_groups}")
            banned = True; break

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

        # Курсор двигаем в любом случае (кроме network error)
        processed_groups += 1
        state['last_id'] = min_id
        state['total_processed'] = state.get('total_processed', 0) + 1

        if processed_groups % 10 == 0:
            save_state(state)
            print(f"   ... {processed_groups} групп, {found_groups} найдено "
                  f"({found_rows} строк)", flush=True)

    if not banned: state['consecutive_429s'] = 0
    state['last_run_at'] = now.isoformat()
    save_state(state)

    print(f"\n📊 Итог: {processed_groups} групп обработано")
    print(f"   Найдено: {found_groups} групп ({found_rows} строк обновлено)")
    print(f"   total_processed (групп за всё время): {state['total_processed']}")


if __name__ == '__main__':
    main()
