import os
import re
import json
import time
import requests
import psycopg2
from unidecode import unidecode
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

# Загружаем .env до любых os.environ[...]
load_dotenv(dotenv_path="/Users/artemrostokin/lastfm-sync/.env")

# ===== НАСТРОЙКИ =====
BATCH_SIZE = 600          # было 400, 28 прогонов без 429
RATE_LIMIT = 1.8          # ~33 req/min = 55% от лимита Discogs
MAX_RETRIES = 3
CHUNK = 500            # было 5000 — слишком много для Supabase SQL Editor
KEY_PREFIX = "album|"
# =====================

# ===== МЕТРИКИ ЗАПРОСОВ (диагностика rate limit) =====
_REQ_STATS = {
    'count': 0,
    'rate_remaining': None,
    'rate_used': None,
    'start_time': None,
    'last_reset_warning': False,
}

def _req_start():
    if _REQ_STATS['start_time'] is None:
        _REQ_STATS['start_time'] = time.time()
    _REQ_STATS['count'] += 1

def _req_update_rate(r):
    """Обновляет метрики rate limit из заголовков Discogs."""
    rem = r.headers.get('X-Discogs-RateLimit-Remaining')
    used = r.headers.get('X-Discogs-RateLimit-Used')
    if rem is not None:
        try:
            _REQ_STATS['rate_remaining'] = int(rem)
        except (ValueError, TypeError):
            pass
    if used is not None:
        try:
            _REQ_STATS['rate_used'] = int(used)
        except (ValueError, TypeError):
            pass

    # Предупреждение, если близко к 0
    if _REQ_STATS['rate_remaining'] is not None:
        if _REQ_STATS['rate_remaining'] < 5 and not _REQ_STATS['last_reset_warning']:
            print(f"   ⚠️ Discogs rate limit: remaining={_REQ_STATS['rate_remaining']}, "
                  f"used={_REQ_STATS['rate_used']} — близко к лимиту",
                  flush=True)
            _REQ_STATS['last_reset_warning'] = True
        elif _REQ_STATS['rate_remaining'] >= 10:
            _REQ_STATS['last_reset_warning'] = False
# =====================

DISCOGS_TOKEN = os.environ['DISCOGS_TOKEN']
DISCOGS_UA = os.environ.get(
    'DISCOGS_USER_AGENT',
    'LastfmYearBackfill/1.0 +anotherchina@gmail.com',
)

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
CACHE_FILE = os.path.join(BASE_DIR, "discogs_cache.json")
SQL_PREFIX = os.path.join(BASE_DIR, "discogs_backfill_part")
STATE_FILE = os.path.join(BASE_DIR, "discogs_state.json")
SQL_SCHEMA = "public.scrobbles"


# ===== MATCHING =====

def _norm(s):
    if not s:
        return ""
    return re.sub(r'[^a-z0-9]', '', unidecode(str(s)).lower().strip())


def _is_match(combined_title, artist, album):
    """Discogs result title = 'Artist - Album'. Проверяем, что оба в нём."""
    c = _norm(combined_title)
    na = _norm(artist)
    nal = _norm(album)
    if not c or not na or not nal:
        return False
    return na in c and nal in c


def _parse_year(y):
    if y is None:
        return None
    try:
        y_int = int(y)
    except (ValueError, TypeError):
        return None
    now_year = datetime.now().year
    if y_int < 1900 or y_int > now_year + 1:
        return None
    return y_int


# ===== DISCOGS SEARCH (q-based) =====

def _search_q(artist, album, type_param=None):
    """
    Один search-запрос через q (general search).
    type_param: 'master' | 'release' | None
    Возвращает (results, error).
      error = None | ('ban', seconds) | ('auth', None) | ('network', None)
    """
    headers = {
        'Authorization': f'Discogs token={DISCOGS_TOKEN}',
        'User-Agent': DISCOGS_UA,
    }
    params = {'q': f'{artist} {album}', 'per_page': 100}
    if type_param:
        params['type'] = type_param

    for attempt in range(MAX_RETRIES):
        start = time.time()
        _req_start()
        try:
            r = requests.get(
                "https://api.discogs.com/database/search",
                headers=headers,
                params=params,
                timeout=20,
            )
        except Exception:
            time.sleep(2 ** attempt)
            continue

        # Обновляем rate-limit метрики из headers (доступны на любом ответе)
        _req_update_rate(r)

        if r.status_code == 429:
            ra = r.headers.get('Retry-After')
            try:
                ra = int(ra) if ra else 60
            except (ValueError, TypeError):
                ra = 60
            return None, ('ban', ra)

        if r.status_code in (401, 403):
            return None, ('auth', None)

        if r.status_code in (500, 502, 503, 504):
            time.sleep(2 ** attempt)
            continue

        if r.status_code != 200:
            time.sleep(2 ** attempt)
            continue

        # Rate limit: ждём остаток до RATE_LIMIT
        elapsed = time.time() - start
        rem = RATE_LIMIT - elapsed
        if rem > 0:
            time.sleep(rem)

        return r.json().get('results', []) or [], None

    return None, ('network', None)


def _extract_min_year(results, artist, album):
    """Из отфильтрованных по _is_match результатов берёт MIN(year)."""
    years = []
    for item in results:
        if not _is_match(item.get('title', ''), artist, album):
            continue
        y = _parse_year(item.get('year'))
        if y:
            years.append(y)
    return min(years) if years else None


def find_year(artist, album):
    """
    Стратегия q-based:
      1) q="artist album", type=master  — обычно даёт год оригинала
      2) q="artist album", без type     — fallback, включает release
    Возвращает (year_or_None, error).
    """
    # Шаг 1: master
    results, err = _search_q(artist, album, type_param='master')
    if err:
        return None, err
    year = _extract_min_year(results, artist, album)
    if year:
        return year, None

    # Шаг 2: fallback (без type)
    results, err = _search_q(artist, album, type_param=None)
    if err:
        return None, err
    year = _extract_min_year(results, artist, album)
    if year:
        return year, None

    return None, None


# ===== STATE =====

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


def load_cache():
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, encoding='utf-8') as f:
            return json.load(f)
    return {}


def save_cache(cache):
    tmp = CACHE_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(cache, f, ensure_ascii=False)
    os.replace(tmp, CACHE_FILE)


# ===== SQL =====

def sql_escape(s):
    s = (s or '')
    s = s.replace("'", "''")
    s = s.replace('\u2018', "''")
    s = s.replace('\u2019', "''")
    s = s.replace('\u00a0', ' ')
    s = s.replace('\x00', '')
    return s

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


# ===== DB =====

def fetch_batch(last_id, limit):
    """
    Берёт уникальные пары (artist, album) без release_year.
    Курсор — по MIN(id) группы, чтобы не перебирать одно и то же.
    """
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute("""
        SELECT MIN(id) AS min_id, artist, album
        FROM public.scrobbles
        WHERE release_year IS NULL
          AND album IS NOT NULL AND album <> ''
          AND id > %s
        GROUP BY artist, album
        ORDER BY MIN(id)
        LIMIT %s
    """, (last_id, limit))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


# ===== MAIN =====

def main():
    print("=" * 60)
    print("BACKFILL DISCOGS YEARS (q-based, master-first)")
    print("=" * 60)

    # Сброс метрик запросов на каждый прогон
    _REQ_STATS['count'] = 0
    _REQ_STATS['rate_remaining'] = None
    _REQ_STATS['rate_used'] = None
    _REQ_STATS['start_time'] = None
    _REQ_STATS['last_reset_warning'] = False

    state = load_state()
    now = datetime.now(timezone.utc)

    # Защита от бана
    if state.get('ban_until'):
        ban_until = datetime.fromisoformat(state['ban_until'].replace('Z', '+00:00'))
        if ban_until > now:
            remaining = ban_until - now
            print(f"🚫 BAN ACTIVE до {ban_until.isoformat()} "
                  f"({remaining.total_seconds()/60:.1f} мин)")
            print(f"   Пропускаем. total_processed={state.get('total_processed', 0)}")
            return

    rows = fetch_batch(state.get('last_id', 0), BATCH_SIZE)
    if not rows:
        print("📭 Больше нет пар без release_year — сбрасываю last_id=0")
        state['last_id'] = 0
        save_state(state)
        cache = load_cache()
        write_sql_chunks(cache)
        return

    print(f"🎯 Обрабатываю {len(rows)} пар (last_id={state.get('last_id', 0)})")
    print(f"   Ожидаемое время: ~{len(rows) * RATE_LIMIT * 1.4 / 60:.1f} мин "
          f"(1.4 запроса/альбом avg)")

    cache = load_cache()
    print(f"📂 Кэш: {len(cache)} записей, "
          f"с годом: {sum(1 for v in cache.values() if v is not None)}")

    processed = 0
    found = 0
    banned = False
    max_id = state.get('last_id', 0)

    for min_id, artist, album in rows:
        key = f"{KEY_PREFIX}{artist}|{album}"
        if key in cache:
            max_id = max(max_id, min_id)
            continue

        year, err = find_year(artist, album)

        if err:
            code, payload = err
            if code == 'ban':
                retry_after = payload
                state['consecutive_429s'] = state.get('consecutive_429s', 0) + 1
                if state['consecutive_429s'] >= 3:
                    ban_seconds = max(retry_after, 3600)
                    print(f"🚫 3 подряд 429 → бан {ban_seconds/60:.0f} мин", flush=True)
                else:
                    ban_seconds = retry_after
                ban_until = now + timedelta(seconds=ban_seconds)
                state['ban_until'] = ban_until.isoformat()
                save_state(state)
                save_cache(cache)
                print(f"🚫 429. BAN до {ban_until.isoformat()}. "
                      f"Обработано: {processed}", flush=True)
                banned = True
                break
            if code == 'auth':
                print(f"❌ 401/403 — токен неверный или заблокирован", flush=True)
                break
            # network — пропускаем запись, но курсор НЕ двигаем
            # (при следующем запуске попробуем снова)
            continue

        cache[key] = year
        processed += 1
        max_id = max(max_id, min_id)
        state['last_id'] = max_id
        state['total_processed'] = state.get('total_processed', 0) + 1
        if year:
            found += 1

        if processed % 25 == 0:
            save_cache(cache)
            save_state(state)
            rate_info = ""
            if _REQ_STATS['rate_remaining'] is not None:
                rate_info = f" | rate: {_REQ_STATS['rate_remaining']} left"
            print(f"   ... {processed} обработано, {found} найдено{rate_info}",
                  flush=True)

    if not banned:
        state['consecutive_429s'] = 0

    state['last_run_at'] = now.isoformat()
    save_state(state)
    save_cache(cache)

    write_sql_chunks(cache)

    total_with_year = sum(1 for v in cache.values() if v is not None)

    # Итоговая статистика запросов
    elapsed_total = (time.time() - _REQ_STATS['start_time']) if _REQ_STATS['start_time'] else 0
    avg_per_req = (elapsed_total / _REQ_STATS['count']) if _REQ_STATS['count'] else 0
    rpm = (_REQ_STATS['count'] / (elapsed_total / 60)) if elapsed_total > 0 else 0

    print(f"\n📊 Итог: обработано {processed}, найдено {found}")
    print(f"   total_processed за всё время: {state['total_processed']}")
    print(f"   cache: {len(cache)} записей, с годом: {total_with_year}")
    print(f"\n📈 Rate limit stats:")
    print(f"   Запросов за прогон: {_REQ_STATS['count']}")
    print(f"   Среднее время запроса: {avg_per_req:.2f} сек")
    print(f"   Реальный RPM: {rpm:.1f} req/min (лимит Discogs: 60/min)")
    if _REQ_STATS['rate_remaining'] is not None:
        print(f"   Last X-Discogs-RateLimit-Remaining: {_REQ_STATS['rate_remaining']}")
        print(f"   Last X-Discogs-RateLimit-Used: {_REQ_STATS['rate_used']}")


if __name__ == '__main__':
    main()
