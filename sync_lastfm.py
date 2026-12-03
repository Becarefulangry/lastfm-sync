import os
import time
import requests
import psycopg2
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from config import SUPABASE_CONFIG

load_dotenv()

# ===== НАСТРОЙКИ =====
BUFFER = timedelta(hours=2)   # перечитываем «хвост» назад — защита от сдвигов/пропусков
MAX_REQUESTS = 10             # защита от бесконечной пагинации (500 треков максимум)
# =====================

def get_last_date_from_db():
    """Получает самую свежую дату из таблицы scrobbles."""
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
    """Обменивает refresh_token на access_token."""
    r = requests.post(
        "https://accounts.spotify.com/api/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": os.environ["SPOTIFY_REFRESH_TOKEN"],
        },
        auth=(
            os.environ["SPOTIFY_CLIENT_ID"],
            os.environ["SPOTIFY_CLIENT_SECRET"],
        ),
        timeout=30,
    )
    r.raise_for_status()
    return r.json()["access_token"]

def _parse_spotify_item(item):
    """Spotify item → dict в формате API v2 (для совместимости с parse_track)."""
    try:
        played_at = item.get("played_at")
        track = item.get("track")
        if not played_at or not track:
            return None

        play_date = datetime.fromisoformat(
            played_at.replace("Z", "+00:00")
        ).replace(tzinfo=None)

        artist = ", ".join(a["name"] for a in track.get("artists", []))
        album = (track.get("album") or {}).get("name", "")
        name = track.get("name", "")
        if not name:
            return None

        return {
            'artist': {'#text': artist},
            'album': {'#text': album},
            'name': name,
            'date': {'#text': play_date.strftime("%d %b %Y, %H:%M")},
        }
    except Exception as e:
        print(f"⚠️ Ошибка парсинга Spotify-трека: {e}")
        return None

def fetch_from_spotify(from_timestamp=None):
    """
    Забирает recently-played из Spotify.
    Идём НАЗАД от «сейчас» через before — так работает надёжно,
    даже если треков за период больше 50.
    """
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
            r = requests.get(
                "https://api.spotify.com/v1/me/player/recently-played",
                headers=headers,
                params={"limit": 50, "before": cursor_ms},
                timeout=30,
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
    """Парсит dict в формат для БД."""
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
        }
    except Exception as e:
        print(f"⚠️ Ошибка парсинга трека: {e}")
        return None

def insert_into_db(tracks):
    """Вставляет новые треки в базу данных."""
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
                    INSERT INTO public.scrobbles (artist, album, track, play_date)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (artist, track, play_date) DO NOTHING
                    RETURNING id;
                """, (track['artist'], track['album'], track['track'], track['play_date']))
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

def update_scrobbles_unic():
    """Обновляет таблицу уникальных треков."""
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
        cur.execute("""
            INSERT INTO public.scrobbles_unic (artist, track, first_seen, last_seen, play_count)
            SELECT
                artist,
                track,
                MIN(play_date) AS first_seen,
                MAX(play_date) AS last_seen,
                COUNT(*) AS play_count
            FROM public.scrobbles
            WHERE (artist, track) NOT IN (SELECT artist, track FROM public.scrobbles_unic)
            GROUP BY artist, track
            ON CONFLICT (artist, track)
            DO UPDATE SET
                last_seen = EXCLUDED.last_seen,
                play_count = public.scrobbles_unic.play_count + EXCLUDED.play_count;
        """)
        conn.commit()
        print("✅ Таблица уникальных треков обновлена")
        cur.close()
        conn.close()
    except Exception as e:
        print(f"❌ Ошибка обновления уникальных треков: {e}")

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
        print(f"🔍 Ищем записи после: {from_timestamp} (с буфером {BUFFER})")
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
        if inserted > 0:
            update_scrobbles_unic()
        print(f"\n✅ Синхронизация завершена. Добавлено {inserted} записей.")
    else:
        print("\n✅ Новых записей не найдено.")

    print("\n" + "=" * 60)

if __name__ == "__main__":
    main()
