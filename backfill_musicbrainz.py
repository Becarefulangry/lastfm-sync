import os
import json
import time
import psycopg2
import requests
from tqdm import tqdm
from dotenv import load_dotenv

load_dotenv(dotenv_path="/Users/artemrostokin/lastfm-sync/.env")

# Определяем, где запущен скрипт: в GitHub Actions или локально
IS_GHA = os.environ.get('GITHUB_ACTIONS') == 'true' or os.environ.get('USE_SUPABASE') == 'true'

if IS_GHA:
    # В GitHub Actions используем Supabase (секреты придут из env workflow)
    DB_CONFIG = {
        'host': os.environ['SUPABASE_HOST'],
        'port': os.environ['SUPABASE_PORT'],
        'database': os.environ['SUPABASE_DATABASE'],
        'user': os.environ['SUPABASE_USER'],
        'password': os.environ['SUPABASE_PASSWORD'],
        'sslmode': 'require',
        'connect_timeout': 30,
    }
    SQL_SCHEMA = "public.scrobbles"
else:
    # Локальный запуск (как раньше)
    DB_CONFIG = {
        'host': 'localhost', 'port': 5432,
        'database': 'lastfm', 'user': 'artemrostokin', 'password': '',
    }
    SQL_SCHEMA = "scrobbles"

# Пути к файлам (в GHA они будут в корне репозитория)
BASE_DIR = os.getcwd() if IS_GHA else '/Users/artemrostokin/lastfm_migration'
CACHE_FILE = os.path.join(BASE_DIR, 'musicbrainz_cache.json')
SQL_PREFIX = os.path.join(BASE_DIR, 'musicbrainz_backfill_part')

USER_AGENT = os.environ.get("MUSICBRAINZ_USER_AGENT", "LastfmYearBackfill/1.0.0 ( anotherchina@gmail.com )")
DELAY = 1.5
CHUNK = 5000
KEY_PREFIX = 'album|'

def search_musicbrainz(artist, album):
    """Ищет год первого релиза через release-group, с запасным вариантом через release."""
    headers = {"User-Agent": USER_AGENT}
    base_url = "https://musicbrainz.org/ws/2/"

    # Попытка 1: release-group (год первого релиза)
    query_rg = f'artist:"{artist}" AND releasegroup:"{album}"'
    try:
        r = requests.get(
            f"{base_url}release-group/",
            headers=headers,
            params={"query": query_rg, "fmt": "json", "limit": 1},
            timeout=30
        )
        if r.status_code == 200:
            items = r.json().get("release-groups", [])
            if items and items[0].get("first-release-date"):
                date_str = items[0]["first-release-date"]
                if len(date_str) >= 4 and date_str[:4].isdigit():
                    return int(date_str[:4])
    except Exception:
        pass

    time.sleep(DELAY)  # Пауза перед вторым запросом

    # Попытка 2: release (год издания)
    query_r = f'artist:"{artist}" AND release:"{album}"'
    try:
        r = requests.get(
            f"{base_url}release/",
            headers=headers,
            params={"query": query_r, "fmt": "json", "limit": 1},
            timeout=30
        )
        if r.status_code == 200:
            items = r.json().get("releases", [])
            if items and items[0].get("date"):
                date_str = items[0]["date"]
                if len(date_str) >= 4 and date_str[:4].isdigit():
                    return int(date_str[:4])
    except Exception:
        pass

    return None

def load_cache():
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE) as f:
            return json.load(f)
    return {}

def save_cache(cache):
    tmp = CACHE_FILE + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(cache, f)
    os.replace(tmp, CACHE_FILE)

def sql_escape(s):
    return (s or '').replace("'", "''")

def write_sql_chunks(cache):
    rows = []
    for key, year in cache.items():
        if year is None or not key.startswith(KEY_PREFIX):
            continue
        parts = key[len(KEY_PREFIX):].split('|', 1)
        if len(parts) == 2:
            rows.append((parts[0], parts[1], year))

    if not rows:
        print("⚠️ Нет данных для SQL")
        return 0

    # Удаляем старые файлы
    for f in os.listdir(BASE_DIR):
        if f.startswith(os.path.basename(SQL_PREFIX)):
            os.remove(os.path.join(BASE_DIR, f))

    n_files = 0
    for i in range(0, len(rows), CHUNK):
        chunk = rows[i:i + CHUNK]
        path = f"{SQL_PREFIX}_{n_files + 1:03d}.sql"
        with open(path, 'w', encoding='utf-8') as f:
            f.write(f"-- Chunk {n_files + 1}, rows: {len(chunk)}\n")
            f.write("BEGIN;\n")
            f.write("CREATE TEMP TABLE IF NOT EXISTS tmp_years (artist TEXT, album TEXT, year INT);\n")
            f.write("TRUNCATE tmp_years;\n")
            values = ",\n".join(
                f"  ('{sql_escape(a)}', '{sql_escape(al)}', {y})"
                for a, al, y in chunk
            )
            f.write("INSERT INTO tmp_years (artist, album, year) VALUES\n")
            f.write(values + ";\n")
            f.write(f"""
UPDATE {SQL_SCHEMA} s SET release_year = t.year
FROM tmp_years t
WHERE s.artist = t.artist AND s.album = t.album AND s.release_year IS NULL;
COMMIT;
""")
        n_files += 1

    print(f"✅ Создано {n_files} SQL-файлов ({len(rows)} пар)")
    return n_files

def main():
    cache = load_cache()
    print(f"📂 Кэш MusicBrainz: {len(cache)} записей (с годом: {sum(1 for v in cache.values() if v is not None)})")

    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute(f"""
        SELECT DISTINCT artist, album FROM {SQL_SCHEMA}
        WHERE release_year IS NULL AND album IS NOT NULL AND album <> ''
    """)
    pairs = cur.fetchall()
    cur.close()
    conn.close()
    print(f"📊 Уникальных (artist, album): {len(pairs)}")

    todo = [(a, al) for a, al in pairs if f"{KEY_PREFIX}{a}|{al}" not in cache]
    print(f"🎯 К обработке: {len(todo)}")

    if not todo:
        print("✅ Нечего делать — всё в кэше")
        write_sql_chunks(cache)
        return

    try:
        for artist, album in tqdm(todo, desc="MusicBrainz search", unit="album"):
            key = f"{KEY_PREFIX}{artist}|{album}"
            cache[key] = search_musicbrainz(artist, album)
            time.sleep(DELAY)

            if len(cache) % 200 == 0:
                save_cache(cache)
    except KeyboardInterrupt:
        print("\n⏸️ Прервано. Сохраняю кэш...")
    finally:
        save_cache(cache)

    write_sql_chunks(cache)
    total_with_year = sum(1 for v in cache.values() if v is not None)
    print(f"\n💾 Кэш MusicBrainz: {len(cache)} всего, {total_with_year} с годом")
    print(f"   Применяйте файлы {SQL_PREFIX}_*.sql в Supabase SQL Editor")

if __name__ == '__main__':
    main()