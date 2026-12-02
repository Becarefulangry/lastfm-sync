import os
from dotenv import load_dotenv
load_dotenv()
import re
import time
import requests
import psycopg2
from bs4 import BeautifulSoup
from datetime import datetime, timedelta
from config import SUPABASE_CONFIG, LASTFM_USER

# ===== НАСТРОЙКИ =====
MAX_PAGES = int(os.environ.get('LASTFM_MAX_PAGES', '100'))
# =====================

def _parse_cookies(cookies_str):
    cookies = {}
    if not cookies_str:
        return cookies
    for pair in cookies_str.split(';'):
        pair = pair.strip()
        if '=' in pair:
            k, v = pair.split('=', 1)
            cookies[k.strip()] = v.strip()
    return cookies

def get_last_date_from_db():
    try:
        conn = psycopg2.connect(
            host=SUPABASE_CONFIG['host'],
            port=SUPABASE_CONFIG['port'],
            database=SUPABASE_CONFIG['database'],
            user=SUPABASE_CONFIG['user'],
            password=SUPABASE_CONFIG['password'],
            sslmode='require',
            connect_timeout=10
        )
        cur = conn.cursor()
        cur.execute("SELECT MAX(play_date) FROM public.scrobbles")
        last_date = cur.fetchone()[0]
        cur.close()
        conn.close()
        if last_date:
            print(f"📅 Последняя запись в БД: {last_date}")
            return last_date
        else:
            print("📅 База данных пуста, будем загружать всё")
            return None
    except Exception as e:
        print(f"❌ Ошибка получения последней даты: {e}")
        return None

_DATE_FORMATS = [
    "%A %d %b %Y, %I:%M%p",   # Tuesday 1 Dec 2026, 9:59PM
    "%A %d %B %Y, %I:%M%p",
    "%A %d %b %Y, %H:%M",      # Tuesday 1 Dec 2026, 21:59
    "%A %d %B %Y, %H:%M",
    "%d %b %Y, %I:%M%p",       # 1 Dec 2026, 9:59PM
    "%d %B %Y, %I:%M%p",
    "%d %b %Y, %H:%M",         # 1 Dec 2026, 21:59
    "%d %B %Y, %H:%M",
    "%Y-%m-%dT%H:%M:%S",       # ISO без таймзоны
    "%A %d %b %Y",             # Tuesday 1 Dec 2026
    "%A %d %B %Y",
    "%d %b %Y",                # 1 Dec 2026
    "%d %B %Y",
    "%d %b",                   # 1 Dec (текущий год)
    "%d %B",
]

def _parse_date_str(s):
    """Разбирает строку даты Last.fm в naive datetime (UTC)."""
    if not s:
        return None
    s = s.strip()
    # убираем хвостовую таймзону, если есть: "Z", "+00:00", "+0000"
    s = re.sub(r'(?:Z|[+-]\d{2}:?\d{2})$', '', s).strip()
    for fmt in _DATE_FORMATS:
        try:
            dt = datetime.strptime(s, fmt)
            if '%Y' not in fmt:
                dt = dt.replace(year=datetime.now().year)
            return dt
        except ValueError:
            continue
    return None

def _parse_row(row):
    """Парсит <tr class="chartlist-row"> с HTML-страницы Last.fm library."""

    # --- Название трека ---
    track_name = ''
    track_a = row.select_one('td.chartlist-name a')
    if track_a:
        track_name = (track_a.get('title') or track_a.get_text(strip=True) or '').strip()
    if not track_name:
        play_a = row.select_one('td.chartlist-play a[data-track-name]')
        if play_a:
            track_name = (play_a.get('data-track-name') or '').strip()
    if not track_name:
        return None

    # --- Исполнитель ---
    artist = ''
    artist_a = row.select_one('td.chartlist-artist a')
    if artist_a:
        artist = (artist_a.get('title') or artist_a.get_text(strip=True) or '').strip()
    if not artist:
        play_a = row.select_one('td.chartlist-play a[data-artist-name]')
        if play_a:
            artist = (play_a.get('data-artist-name') or '').strip()

    # --- Альбом ---
    album = ''
    img_el = row.select_one('td.chartlist-image img[alt]')
    if img_el:
        album = (img_el.get('alt') or '').strip()
        if album.startswith('Album cover for '):
            album = album[len('Album cover for '):]

    # --- Дата ---
    play_date = None

    # 1) <time datetime="ISO"> — если когда-нибудь появится, это самый точный источник
    time_el = row.select_one('time[datetime]')
    if time_el:
        dt_attr = (time_el.get('datetime') or '').strip()
        if dt_attr:
            try:
                play_date = datetime.fromisoformat(dt_attr.replace('Z', '+00:00')).replace(tzinfo=None)
            except Exception:
                play_date = None

    # 2) Главный источник: <span title="Tuesday 1 Dec 2026, 9:59pm">
    if not play_date:
        span_title = row.select_one('.chartlist-timestamp span[title]')
        if span_title:
            play_date = _parse_date_str(span_title.get('title'))

    # 3) Фолбэк: title на самом .chartlist-timestamp
    if not play_date:
        ts_el = row.select_one('.chartlist-timestamp[title]')
        if ts_el:
            play_date = _parse_date_str(ts_el.get('title'))

    if not play_date:
        if os.environ.get('LASTFM_DEBUG') == '1':
            print("⚠️ DEBUG: не удалось извлечь дату:")
            print(str(row)[:2000])
        return None

    return {
        'artist': {'#text': artist},
        'name': track_name,
        'album': {'#text': album},
        'date': {'#text': play_date.strftime("%d %b %Y, %H:%M")},
    }

def fetch_from_lastfm(from_timestamp=None, page=1):
    cookies = _parse_cookies(os.environ.get('LASTFM_COOKIES', '').strip())

    url = f"https://www.last.fm/user/{LASTFM_USER}/library"
    params = {'page': page} if page > 1 else {}

    headers = {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                      'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.9',
        'Referer': 'https://www.last.fm/',
    }

    try:
        response = requests.get(url, params=params, cookies=cookies, headers=headers,
                                timeout=30, allow_redirects=True)
    except Exception as e:
        print(f"❌ Ошибка запроса к Last.fm: {e}")
        return [], 0

    if '/login' in response.url:
        print("❌ Last.fm перенаправил на логин — cookies невалидны или истекли")
        return [], 0

    if response.status_code != 200:
        print(f"❌ Ошибка API: HTTP {response.status_code}")
        return [], 0

    soup = BeautifulSoup(response.text, 'html.parser')

    total_pages = 1
    for a in soup.select('.pagination a[href]'):
        m = re.search(r'page=(\d+)', a['href'])
        if m:
            try:
                total_pages = max(total_pages, int(m.group(1)))
            except ValueError:
                pass

    rows = soup.select('tr.chartlist-row')
    if not rows:
        print(f"⚠️ Не найдено строк на странице {page} — возможно, изменилась верстка")
        return [], 0

    tracks = []
    for row in rows:
        parsed = _parse_row(row)
        if not parsed:
            continue
        if from_timestamp:
            try:
                pd = datetime.strptime(parsed['date']['#text'], "%d %b %Y, %H:%M")
                if pd <= from_timestamp:
                    continue
            except Exception:
                continue
        tracks.append(parsed)

    print(f"📥 Получено {len(tracks)} треков со страницы {page}/{total_pages} (HTML)")
    return tracks, total_pages

def parse_track(track):
    if '@attr' in track and track['@attr'].get('nowplaying') == 'true':
        return None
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
            'play_date': play_date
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
            connect_timeout=10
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
    try:
        conn = psycopg2.connect(
            host=SUPABASE_CONFIG['host'],
            port=SUPABASE_CONFIG['port'],
            database=SUPABASE_CONFIG['database'],
            user=SUPABASE_CONFIG['user'],
            password=SUPABASE_CONFIG['password'],
            sslmode='require',
            connect_timeout=10
        )
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO public.scrobbles_unic (artist, track, first_seen, last_seen, play_count)
            SELECT
                artist,
                track,
                MIN(play_date) as first_seen,
                MAX(play_date) as last_seen,
                COUNT(*) as play_count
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
    print("СИНХРОНИЗАЦИЯ С LAST.FM (HTML-скрапинг)")
    print("=" * 60)

    if not LASTFM_USER:
        print("❌ Ошибка: LASTFM_USER не указан в .env")
        return

    cookies = os.environ.get('LASTFM_COOKIES', '').strip()
    if cookies:
        print("🔐 Используем cookies для авторизации")
    else:
        print("⚠️ LASTFM_COOKIES не задана — вероятен редирект на логин")

    last_date = get_last_date_from_db()

    if last_date:
        # Буфер назад: перечитываем «хвост» и полагаемся на ON CONFLICT DO NOTHING.
        # Покрывает таймзонные сдвиги, повторы треков и задержки Last.fm.
        BUFFER = timedelta(hours=2)
        from_timestamp = last_date - BUFFER
        print(f"🔍 Ищем записи после: {from_timestamp} (с буфером {BUFFER})")
    else:
        from_timestamp = None
        print("🔍 База пуста, загружаем все доступные записи")

    page = 1
    total_pages = 1
    all_new_tracks = []

    while page <= total_pages and page <= MAX_PAGES:
        print(f"\n📄 Страница {page}...")
        tracks, total_pages = fetch_from_lastfm(from_timestamp, page)
        new_tracks = []
        for track in tracks:
            parsed = parse_track(track)
            if parsed:
                new_tracks.append(parsed)
        if new_tracks:
            all_new_tracks.extend(new_tracks)
            print(f"   Найдено {len(new_tracks)} новых треков на странице")
        else:
            print("   Новых треков на странице нет")
            break
        page += 1
        time.sleep(1)

    if all_new_tracks:
        print(f"\n📦 Всего найдено новых треков: {len(all_new_tracks)}")
        all_new_tracks.sort(key=lambda x: x['play_date'])
        inserted = insert_into_db(all_new_tracks)
        if inserted > 0:
            update_scrobbles_unic()
        print(f"\n✅ Синхронизация завершена. Добавлено {inserted} записей.")
    else:
        print("\n✅ Новых записей не найдено. База данных актуальна.")

    print("\n" + "=" * 60)

if __name__ == "__main__":
    main()
