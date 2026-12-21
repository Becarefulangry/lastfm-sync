import os
import time
import requests
import psycopg2
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from config import SUPABASE_CONFIG

load_dotenv()

# ===== НАСТРОЙКИ =====
BUFFER_MINUTES = int(os.environ.get('SYNC_BUFFER_MINUTES', '120'))
BUFFER = timedelta(minutes=BUFFER_MINUTES)

MAX_REQUESTS = 10
MAX_RETRIES = 3

PROPAGATE_CHUNK_SIZE = int(os.environ.get('PROPAGATE_CHUNK_SIZE', '25'))
PROPAGATE_PAUSE_SEC = float(os.environ.get('PROPAGATE_PAUSE_SEC', '0.5'))
# =====================

def _format_buffer(td):
    minutes = int(td.total_seconds() // 60)
    h, m = divmod(minutes, 60)
    if h and m:
        return f"{h} ч {m} мин"
    if h:
        return f"{h} ч"
    return f"{m} мин"

def _spotify_request(method, url, max_retries=MAX_RETRIES, **kwargs):
    last_response = None
    for attempt in range(max_retries + 1):
        try:
            last_response = requests.request(method, url, timeout=30, **kwargs)
        except requests.RequestException as e:
            wait = 2 ** attempt
            print(f"⏳ Сетевая ошибка ({e}), retry через {wait}s ({attempt+1}/{max_retries})")
            time.sleep(wait)
            continue

        if last_response.status_code == 429:
            if attempt >= max_retries:
                break
            retry_after = last_response.headers.get('Retry-After')
            try:
                wait = int(retry_after) if retry_after else 2 ** attempt
            except (ValueError, TypeError):
                wait = 2 ** attempt
            wait = max(1, min(wait, 60))
            print(f"⏳ Spotify 429, ждём {wait}s ({attempt+1}/{max_retries}, Retry-After={retry_after})")
            time.sleep(wait)
            continue

        if 500 <= last_response.status_code < 600 and attempt < max_retries:
            wait = 2 ** attempt
            print(f"⏳ Spotify {last_response.status_code}, retry через {wait}s ({attempt+1}/{max_retries})")
            time.sleep(wait)
            continue

        return last_response

    return last_response

def get_last_date_from_db():
    try:
        conn = psycopg2.connect(
            host=SUPABASE_CONFIG['host'],
            port=SUPABASE_CONFIG['port'],
            database=SUPABASE_CONFIG['database'],
            user=SUPABASE_CONFIG['user'],
            password=SUPABASE_CONFIG['password'],
            sslmode='require',
            connect_timeout=10,
        )
        cur = conn.cursor()
        cur.execute("SELECT MAX(play_date) FROM public.scrobbles")
        last_date = cur.fetchone()[0]
        cur.close()
        conn.close()
        if last_date:
            print(f"📅 Последняя запись в БД: {last_date}")
            return last_date
        print("📅 База данных пуста — забираем всё, что доступно в Spotify")
        return None
    except Exception as e:
        print(f"❌ Ошибка получения последней даты: {e}")
        return None

def _get_spotify_access_token():
    r = _spotify_request(
        "POST",
        "https://accounts.spotify.com/api/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": os.environ["SPOTIFY_REFRESH_TOKEN"],
        },
        auth=(
            os.environ["SPOTIFY_CLIENT_ID"],
            os.environ["SPOTIFY_CLIENT_SECRET"],
        ),
    )
    r.raise_for_status()
    return r.json()["access_token"]

def _extract_release_year(album):
    if not album:
        return None
    raw = (album.get("release_date") or "").strip()
    if len(raw) >= 4 and raw[:4].isdigit():
        try:
            return int(raw[:4])
        except ValueError:
            return None
    return None

def _parse_spotify_item(item):
    try:
        played_at = item.get("played_at")
        track = item.get("track")
        if not played_at or not track:
            return None

        play_date = datetime.fromisoformat(
            played_at.replace("Z", "+00:00")
        ).replace(tzinfo=None)

        artists = track.get("artists") or []
        artist = (artists[0].get("name") or "").strip() if artists else ""
        primary_artist_id = (artists[0].get("id") or "").strip() if artists else ""

        album_obj = track.get("album") or {}
        album_name = (album_obj.get("name") or "").strip()
        release_year = _extract_release_year(album_obj)

        name = track.get("name", "")
        if not name:
            return None

        return {
            'artist': {'#text': artist},
            'album': {'#text': album_name},
            'name': name,
            'date': {'#text': play_date.strftime("%d %b %Y, %H:%M")},
            'release_year': release_year,
            'track_id': track.get("id") or None,
            'album_id': album_obj.get("id") or None,
            'primary_artist_id': primary_artist_id or None,
            'isrc': (track.get("external_ids") or {}).get("isrc") or None,
            'album_type': album_obj.get("album_type") or None,
        }
    except Exception as e:
        print(f"⚠️ Ошибка парсинга Spotify-трека: {e}")
        return None

def fetch_from_spotify(from_timestamp=None):
    try:
        access_token = _get_spotify_access_token()
    except Exception as e:
        print(f"❌ Не удалось получить Spotify access_token: {e}")
        return []

    headers = {"Authorization": f"Bearer {access_token}"}

    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    if from_timestamp:
        from_ms = int(from_timestamp.replace(tzinfo=timezone.utc).timestamp() * 1000)
    else:
        from_ms = int((now_utc - timedelta(days=7)).replace(tzinfo=timezone.utc).timestamp() * 1000)

    cursor_ms = int(now_utc.replace(tzinfo=timezone.utc).timestamp() * 1000)
    all_tracks = []
    seen = set()

    for attempt in range(MAX_REQUESTS):
        try:
            r = _spotify_request(
                "GET",
                "https://api.spotify.com/v1/me/player/recently-played",
                headers=headers,
                params={"limit": 50, "before": cursor_ms},
            )
            r.raise_for_status()
            items = r.json().get("items", [])
        except Exception as e:
            print(f"❌ Ошибка запроса к Spotify: {e}")
            break

        if not items:
            break

        reached_old = False
        min_ms = cursor_ms

        for item in items:
            played_at = item.get("played_at")
            if not played_at or played_at in seen:
                continue
            seen.add(played_at)

            item_ms = int(
                datetime.fromisoformat(played_at.replace("Z", "+00:00")).timestamp() * 1000
            )
            min_ms = min(min_ms, item_ms)

            if item_ms < from_ms:
                reached_old = True
                continue

            parsed = _parse_spotify_item(item)
            if parsed:
                all_tracks.append(parsed)

        if reached_old or len(items) < 50:
            break

        if min_ms >= cursor_ms:
            break
        cursor_ms = min_ms - 1
        time.sleep(1)

    print(f"📥 Получено {len(all_tracks)} треков из Spotify")
    return all_tracks

def parse_track(track):
    try:
        date_str = track.get('date', {}).get('#text', '')
        if not date_str:
            return None
        play_date = datetime.strptime(date_str, "%d %b %Y, %H:%M")
        artist = track.get('artist', {}).get('#text', '') or track.get('artist', {}).get('name', '')
        album = track.get('album', {}).get('#text', '')
        track_name = track.get('name', '')
        return {
            'artist': artist,
            'album': album,
            'track': track_name,
            'play_date': play_date,
            'release_year': track.get('release_year'),
            'track_id': track.get('track_id'),
            'album_id': track.get('album_id'),
            'primary_artist_id': track.get('primary_artist_id'),
            'isrc': track.get('isrc'),
            'album_type': track.get('album_type'),
        }
    except Exception as e:
        print(f"⚠️ Ошибка парсинга трека: {e}")
        return None

def insert_into_db(tracks):
    if not tracks:
        return 0
    try:
        conn = psycopg2.connect(
            host=SUPABASE_CONFIG['host'],
            port=SUPABASE_CONFIG['port'],
            database=SUPABASE_CONFIG['database'],
            user=SUPABASE_CONFIG['user'],
            password=SUPABASE_CONFIG['password'],
            sslmode='require',
            connect_timeout=10,
        )
        cur = conn.cursor()
        inserted = 0
        for track in tracks:
            try:
                cur.execute("""
                    INSERT INTO public.scrobbles
                        (artist, album, track, play_date, release_year,
                         track_id, album_id, primary_artist_id, isrc, album_type)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (artist, track, play_date) DO NOTHING
                    RETURNING id;
                """, (
                    track['artist'], track['album'], track['track'],
                    track['play_date'], track.get('release_year'),
                    track.get('track_id'), track.get('album_id'),
                    track.get('primary_artist_id'), track.get('isrc'),
                    track.get('album_type'),
                ))
                if cur.fetchone():
                    inserted += 1
            except Exception as e:
                print(f"⚠️ Ошибка вставки трека {track['artist']} - {track['track']}: {e}")
                conn.rollback()
                continue
        conn.commit()
        cur.close()
        conn.close()
        print(f"✅ Добавлено {inserted} новых записей")
        return inserted
    except Exception as e:
        print(f"❌ Ошибка подключения к БД: {e}")
        return 0

def _iter_chunks(items, size):
    for i in range(0, len(items), size):
        yield items[i:i + size]

def propagate_known_metadata(tracks=None):
    """Копирует известные метаданные чанками по артистам из текущего прогона."""
    artists = sorted({
        (t.get('artist') or '').strip()
        for t in (tracks or [])
        if (t.get('artist') or '').strip()
    })
    if not artists:
        return

    conn = psycopg2.connect(
        host=SUPABASE_CONFIG['host'],
        port=SUPABASE_CONFIG['port'],
        database=SUPABASE_CONFIG['database'],
        user=SUPABASE_CONFIG['user'],
        password=SUPABASE_CONFIG['password'],
        sslmode='require',
        connect_timeout=10,
    )
    cur = conn.cursor()
    n1 = n2 = n3 = n4 = 0
    try:
        for chunk in _iter_chunks(artists, PROPAGATE_CHUNK_SIZE):
            # 1) track_id/isrc/album_type по (artist, track) в рамках чанка артистов
            cur.execute("""
                WITH known AS (
                    SELECT artist, track,
                           MIN(track_id) AS track_id,
                           MIN(album_id) AS album_id,
                           MIN(primary_artist_id) AS primary_artist_id,
                           MIN(isrc) AS isrc,
                           MIN(album_type) AS album_type
                    FROM public.scrobbles
                    WHERE artist = ANY(%s)
                      AND track_id IS NOT NULL
                    GROUP BY artist, track
                )
                UPDATE public.scrobbles AS s
                SET track_id = COALESCE(s.track_id, known.track_id),
                    album_id = COALESCE(s.album_id, known.album_id),
                    primary_artist_id = COALESCE(s.primary_artist_id, known.primary_artist_id),
                    isrc = COALESCE(s.isrc, known.isrc),
                    album_type = COALESCE(s.album_type, known.album_type)
                FROM known
                WHERE s.artist = known.artist
                  AND s.track = known.track
                  AND s.track_id IS NULL;
            """, (chunk,))
            n1 += cur.rowcount

            # 2) release_year по (artist, album) в рамках чанка артистов
            cur.execute("""
                WITH known AS (
                    SELECT artist, album, MIN(release_year) AS release_year
                    FROM public.scrobbles
                    WHERE artist = ANY(%s)
                      AND btrim(album) <> ''
                      AND release_year IS NOT NULL
                    GROUP BY artist, album
                )
                UPDATE public.scrobbles AS s
                SET release_year = known.release_year
                FROM known
                WHERE s.artist = known.artist
                  AND s.album = known.album
                  AND s.release_year IS NULL;
            """, (chunk,))
            n2 += cur.rowcount

            # 3) primary_artist_id по artist (только если однозначный ID у артиста)
            cur.execute("""
                WITH unique_artist AS (
                    SELECT artist, MIN(primary_artist_id) AS primary_artist_id
                    FROM public.scrobbles
                    WHERE artist = ANY(%s)
                      AND primary_artist_id IS NOT NULL
                    GROUP BY artist
                    HAVING COUNT(DISTINCT primary_artist_id) = 1
                )
                UPDATE public.scrobbles AS s
                SET primary_artist_id = u.primary_artist_id
                FROM unique_artist AS u
                WHERE s.artist = u.artist
                  AND s.primary_artist_id IS NULL;
            """, (chunk,))
            n3 += cur.rowcount

            # 4) album_id и album_type по (artist, album)
            cur.execute("""
                WITH known_album AS (
                    SELECT artist, album,
                           MIN(album_id) AS album_id,
                           MIN(album_type) AS album_type
                    FROM public.scrobbles
                    WHERE artist = ANY(%s)
                      AND btrim(album) <> ''
                      AND (album_id IS NOT NULL OR album_type IS NOT NULL)
                    GROUP BY artist, album
                )
                UPDATE public.scrobbles AS s
                SET album_id = COALESCE(s.album_id, k.album_id),
                    album_type = COALESCE(s.album_type, k.album_type)
                FROM known_album AS k
                WHERE s.artist = k.artist
                  AND s.album = k.album
                  AND (s.album_id IS NULL OR s.album_type IS NULL);
            """, (chunk,))
            n4 += cur.rowcount

            conn.commit()
            if PROPAGATE_PAUSE_SEC > 0:
                time.sleep(PROPAGATE_PAUSE_SEC)

        print(
            f"🔗 Propagated ({len(artists)} artists): "
            f"{n1} track_id, {n2} release_year, {n3} primary_artist_id, {n4} album_meta"
        )
    except Exception as e:
        print(f"⚠️ Ошибка propagate: {e}")
        conn.rollback()
    finally:
        cur.close()
        conn.close()

def main():
    print("=" * 60)
    print("СИНХРОНИЗАЦИЯ С SPOTIFY → SUPABASE")
    print("=" * 60)

    if not os.environ.get("SPOTIFY_REFRESH_TOKEN"):
        print("❌ Ошибка: SPOTIFY_REFRESH_TOKEN не задан")
        return

    last_date = get_last_date_from_db()

    if last_date:
        from_timestamp = last_date - BUFFER
        print(f"🔍 Ищем записи с: {from_timestamp}")
        print(f"   (буфер {_format_buffer(BUFFER)} назад — защита от пропусков, "
              f"дубликаты отсеет ON CONFLICT)")
    else:
        from_timestamp = None
        print("🔍 Забираем максимально доступную историю из Spotify (~7 дней)")

    raw_tracks = fetch_from_spotify(from_timestamp)

    new_tracks = []
    for track in raw_tracks:
        parsed = parse_track(track)
        if parsed:
            new_tracks.append(parsed)

    if new_tracks:
        print(f"\n📦 Всего треков к обработке: {len(new_tracks)}")
        new_tracks.sort(key=lambda x: x['play_date'])
        inserted = insert_into_db(new_tracks)
        print(f"\n✅ Синхронизация завершена. Добавлено {inserted} записей.")
        if inserted > 0:
            propagate_known_metadata(new_tracks)
    else:
        print("\n✅ Новых записей не найдено.")

    print("\n" + "=" * 60)

if __name__ == "__main__":
    main()
