import os
import json
import re
import time
import requests
import psycopg2
from datetime import datetime, timezone, timedelta

# ===== НАСТРОЙКИ (щадящий режим — 149 дней) =====
BATCH_SIZE = 170              # пар за один запуск (~5.7 мин при RATE_LIMIT=2.0)
RATE_LIMIT = 2.0              # 1 запрос / 2 сек = 30 req/min (в 6 раз ниже rate limit)
STATE_FILE = "backfill_state.json"
# =================================================

DB_CONFIG = {
    'host': os.environ['SUPABASE_HOST'],
    'port': os.environ['SUPABASE_PORT'],
    'database': os.environ['SUPABASE_DATABASE'],
    'user': os.environ['SUPABASE_USER'],
    'password': os.environ['SUPABASE_PASSWORD'],
    'sslmode': 'require',
    'connect_timeout': 30,
}

def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, encoding='utf-8') as f:
            return json.load(f)
    return {
        'ban_until': None,
        'last_id': 0,
        'consecutive_429s': 0,
        'total_processed': 0,
        'last_run_at': None,
    }

def save_state(state):
    tmp = STATE_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(state, f, indent=2)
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

def _norm(s):
    if not s:
        return ""
    return re.sub(r'[^a-z0-9]', '', str(s).lower())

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

def search_track(token, artist, track_name):
    start = time.time()
    headers = {"Authorization": f"Bearer {token}"}
    q = f'artist:"{artist}" track:"{track_name}"'

    try:
        r = requests.get(
            "https://api.spotify.com/v1/search",
            headers=headers,
            params={"q": q, "type": "track", "limit": 5},
            timeout=20,
        )
    except Exception:
        return ('error', None)

    if r.status_code == 429:
        retry_after = r.headers.get('Retry-After')
        try:
            retry_after = int(retry_after) if retry_after else 3600
        except (ValueError, TypeError):
            retry_after = 3600
        return ('ban', retry_after)

    if r.status_code == 401:
        return ('auth', None)

    if r.status_code != 200:
        return ('error', None)

    data = r.json().get('tracks', {}).get('items', [])

    result = None
    for item in data:
        item_artist = (item.get('artists') or [{}])[0].get('name', '')
        item_track = item.get('name', '')
        if not (_match(artist, item_artist) and _match(track_name, item_track)):
            continue
        album = item.get('album') or {}
        result = {
            'track_id': item.get('id'),
            'album_id': album.get('id'),
            'primary_artist_id': (item.get('artists') or [{}])[0].get('id'),
            'isrc': (item.get('external_ids') or {}).get('isrc'),
            'album_type': album.get('album_type'),
        }
        break

    elapsed = time.time() - start
    remaining = RATE_LIMIT - elapsed
    if remaining > 0:
        time.sleep(remaining)

    return ('ok', result)

def fetch_batch(last_id, limit):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        SELECT id, artist, track
        FROM public.scrobbles
        WHERE track_id IS NULL AND id > %s
        ORDER BY id
        LIMIT %s
    """, (last_id, limit))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows

def update_row(row_id, meta):
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    try:
        cur.execute("""
            UPDATE public.scrobbles
            SET track_id = %s,
                album_id = %s,
                primary_artist_id = %s,
                isrc = %s,
                album_type = %s
            WHERE id = %s
        """, (meta['track_id'], meta['album_id'], meta['primary_artist_id'],
              meta['isrc'], meta['album_type'], row_id))
        conn.commit()
        return cur.rowcount > 0
    finally:
        cur.close()
        conn.close()

def main():
    print("=" * 60)
    print("BACKFILL SPOTIFY METADATA (щадящий режим)")
    print("=" * 60)

    state = load_state()
    now = datetime.now(timezone.utc)

    if state.get('ban_until'):
        ban_until = datetime.fromisoformat(state['ban_until'].replace('Z', '+00:00'))
        if ban_until > now:
            remaining = ban_until - now
            print(f"🚫 BAN ACTIVE до {ban_until.isoformat()} "
                  f"(осталось {remaining.total_seconds()/3600:.1f} ч)")
            print(f"   Пропускаем. total_processed={state.get('total_processed', 0)}")
            return

    try:
        token = get_token()
    except Exception as e:
        print(f"❌ Ошибка получения токена: {e}")
        return

    rows = fetch_batch(state.get('last_id', 0), BATCH_SIZE)
    if not rows:
        print("📭 Больше нет записей с track_id IS NULL — сбрасываю last_id=0")
        state['last_id'] = 0
        save_state(state)
        return

    print(f"🎯 Обрабатываю {len(rows)} пар (last_id={state.get('last_id', 0)})")
    print(f"   Ожидаемое время: ~{len(rows) * RATE_LIMIT / 60:.1f} мин")

    processed = 0
    found = 0
    banned = False

    for row_id, artist, track_name in rows:
        status, payload = search_track(token, artist, track_name)

        if status == 'ban':
            retry_after = payload
            state['consecutive_429s'] = state.get('consecutive_429s', 0) + 1

            if state['consecutive_429s'] >= 3:
                ban_seconds = max(retry_after, 24 * 3600)
                print(f"🚫 3 подряд 429 → BAN на 24 часа")
            else:
                ban_seconds = retry_after

            ban_until = now + timedelta(seconds=ban_seconds)
            state['ban_until'] = ban_until.isoformat()
            save_state(state)
            print(f"🚫 429. BAN до {ban_until.isoformat()} "
                  f"({ban_seconds/3600:.1f} ч). До бана обработано: {processed}")
            banned = True
            break

        if status == 'auth':
            print(f"❌ 401 Unauthorized — refresh_token протух")
            break

        if status == 'error':
            continue

        if payload:
            try:
                if update_row(row_id, payload):
                    found += 1
            except Exception as e:
                print(f"⚠️ Ошибка UPDATE id={row_id}: {e}")
                continue

        processed += 1
        state['last_id'] = row_id
        state['total_processed'] = state.get('total_processed', 0) + 1

        if processed % 50 == 0:
            save_state(state)
            print(f"   ... {processed} обработано, {found} найдено")

    if not banned:
        state['consecutive_429s'] = 0

    state['last_run_at'] = now.isoformat()
    save_state(state)

    print(f"\n📊 Итог: обработано {processed}, найдено {found}")
    print(f"   total_processed за всё время: {state['total_processed']}")

if __name__ == '__main__':
    main()
