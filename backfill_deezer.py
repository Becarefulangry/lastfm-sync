import os
import json
import re
import time
import requests
from tqdm import tqdm

IS_GHA = os.environ.get('GITHUB_ACTIONS') == 'true' or os.environ.get('USE_SUPABASE') == 'true'

if IS_GHA:
    import psycopg2
    DB_CONFIG = {
        'host': os.environ['SUPABASE_HOST'],
        'port': os.environ['SUPABASE_PORT'],
        'database': os.environ['SUPABASE_DATABASE'],
        'user': os.environ['SUPABASE_USER'],
        'password': os.environ['SUPABASE_PASSWORD'],
        'sslmode': 'require',
        'connect_timeout': 30,
    }

BASE_DIR = os.getcwd()
MB_CACHE = os.path.join(BASE_DIR, "musicbrainz_cache.json")
DEEZER_CACHE = os.path.join(BASE_DIR, "deezer_cache.json")
SQL_PREFIX = os.path.join(BASE_DIR, "deezer_backfill_part")
SQL_SCHEMA = "public.scrobbles"

CHUNK = 5000
KEY_PREFIX = "album|"
DELAY = 0.3
TEST_LIMIT = None


def norm(s):
    if not s:
        return ""
    return re.sub(r'[^a-z0-9]', '', str(s).lower().strip())


def match(a, b):
    """Строгий match: точное равенство после нормализации ИЛИ substring с ratio >= 0.7."""
    na, nb = norm(a), norm(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    if na in nb or nb in na:
        longer = max(len(na), len(nb))
        shorter = min(len(na), len(nb))
        if longer > 0 and shorter / longer >= 0.7:
            return True
    return False


def deezer_search(artist, album):
    """Два запроса: /search/album (поиск) + /album/{id} (release_date)."""
    result = None
    try:
        q = f'artist:"{artist}" album:"{album}"'
        r = requests.get(
            "https://api.deezer.com/search/album",
            params={"q": q, "limit": 5},
            timeout=15,
        )
        if r.status_code == 429:
            print(f"\n⏳ Deezer 429, пауза 10s")
            time.sleep(10)
            return None
        if r.status_code != 200:
            return None

        data = r.json().get("data", [])
        candidates = []
        for item in data:
            da = (item.get("artist") or {}).get("name") or ""
            dt = item.get("title") or ""
            if match(artist, da) and match(album, dt):
                candidates.append(item)

        if not candidates:
            return None

        album_id = candidates[0].get("id")
        if not album_id:
            return None

        time.sleep(0.15)
        r2 = requests.get(f"https://api.deezer.com/album/{album_id}", timeout=15)
        if r2.status_code == 200:
            rd = r2.json().get("release_date") or ""
            if len(rd) >= 4 and rd[:4].isdigit():
                result = int(rd[:4])
    except Exception:
        pass

    return result


def load_json(path):
    if not os.path.exists(path):
        return {}
    with open(path, encoding='utf-8') as f:
        return json.load(f)


def save_json(data, path):
    tmp = path + ".tmp"
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, path)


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
    if IS_GHA:
        print("🌐 GHA mode — query Supabase (release_year IS NULL)")
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute(f"""
            SELECT DISTINCT artist, album FROM {SQL_SCHEMA}
            WHERE release_year IS NULL AND album IS NOT NULL AND album <> ''
        """)
        pairs = cur.fetchall()
        cur.close()
        conn.close()
        not_found = [f"{KEY_PREFIX}{a}|{b}" for a, b in pairs]
        print(f"🔍 В Supabase без года: {len(not_found)}")
    else:
        print("💻 Local mode — читаем musicbrainz_cache.json")
        if not os.path.exists(MB_CACHE):
            print(f"❌ Не найден {MB_CACHE}")
            return
        mb_cache = load_json(MB_CACHE)
        print(f"📂 MusicBrainz cache: {len(mb_cache)} записей")
        not_found = [k for k, v in mb_cache.items()
                     if v is None and k.startswith(KEY_PREFIX)]
        print(f"🔍 Не найдено в MusicBrainz: {len(not_found)}")

    deezer_cache = load_json(DEEZER_CACHE)
    print(f"📂 Deezer cache: {len(deezer_cache)} записей "
          f"(с годом: {sum(1 for v in deezer_cache.values() if v is not None)})")

    todo = [k for k in not_found if k not in deezer_cache]
    if TEST_LIMIT:
        todo = todo[:TEST_LIMIT]
    print(f"🎯 К обработке: {len(todo)}")

    if not todo:
        print("✅ Нечего делать — всё в кэше")
        write_sql_chunks(deezer_cache)
        return

    try:
        for key in tqdm(todo, desc="Deezer search", unit="album"):
            parts = key[len(KEY_PREFIX):].split('|', 1)
            if len(parts) != 2:
                deezer_cache[key] = None
                continue
            artist, album = parts
            deezer_cache[key] = deezer_search(artist, album)
            if len(deezer_cache) % 200 == 0:
                save_json(deezer_cache, DEEZER_CACHE)
            time.sleep(DELAY)
    except KeyboardInterrupt:
        print("\n⏸️ Прервано. Сохраняю кэш...")
    finally:
        save_json(deezer_cache, DEEZER_CACHE)

    write_sql_chunks(deezer_cache)
    total_with_year = sum(1 for v in deezer_cache.values() if v is not None)
    print(f"\n💾 Deezer cache: {len(deezer_cache)} всего, {total_with_year} с годом")


if __name__ == '__main__':
    main()
