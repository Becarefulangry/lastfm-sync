import os
import re
import json
import time
import requests
import psycopg2
from psycopg2.extras import execute_values
from unidecode import unidecode
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

load_dotenv(dotenv_path="/Users/artemrostokin/lastfm-sync/.env")

# ===== НАСТРОЙКИ =====
BATCH_SIZE = 600
RATE_LIMIT = 1.8
MAX_RETRIES = 3
KEY_PREFIX = "album|"
DB_BATCH_SIZE = 500         # размер batch UPDATE в reconcile
DB_BATCH_MAIN = 100         # размер batch UPDATE в main loop
RECONCILE_BUDGET_SEC = 240  # 4 min на reconcile, иначе offset
WRITE_SQL = os.environ.get('WRITE_SQL', '0') == '1'
# =====================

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
    rem = r.headers.get('X-Discogs-RateLimit-Remaining')
    used = r.headers.get('X-Discogs-RateLimit-Used')
    if rem is not None:
        try: _REQ_STATS['rate_remaining'] = int(rem)
        except (ValueError, TypeError): pass
    if used is not None:
        try: _REQ_STATS['rate_used'] = int(used)
        except (ValueError, TypeError): pass
    if _REQ_STATS['rate_remaining'] is not None:
        if _REQ_STATS['rate_remaining'] < 5 and not _REQ_STATS['last_reset_warning']:
            print(f"   ⚠️ Discogs rate limit: remaining={_REQ_STATS['rate_remaining']}, "
                  f"used={_REQ_STATS['rate_used']}", flush=True)
            _REQ_STATS['last_reset_warning'] = True
        elif _REQ_STATS['rate_remaining'] >= 10:
            _REQ_STATS['last_reset_warning'] = False

DISCOGS_TOKEN = os.environ['DISCOGS_TOKEN']
DISCOGS_UA = os.environ.get('DISCOGS_USER_AGENT',
                            'LastfmYearBackfill/1.0 +anotherchina@gmail.com')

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
    if not s: return ""
    return re.sub(r'[^a-z0-9]', '', unidecode(str(s)).lower().strip())

def _is_match(combined_title, artist, album):
    c = _norm(combined_title)
    na = _norm(artist)
    nal = _norm(album)
    if not c or not na or not nal: return False
    return na in c and nal in c

def _parse_year(y):
    if y is None: return None
    try: y_int = int(y)
    except (ValueError, TypeError): return None
    now_year = datetime.now().year
    if y_int < 1900 or y_int > now_year + 1: return None
    return y_int


# ===== DISCOGS SEARCH =====

def _search_q(artist, album, type_param=None):
    headers = {
        'Authorization': f'Discogs token={DISCOGS_TOKEN}',
        'User-Agent': DISCOGS_UA,
    }
    params = {'q': f'{artist} {album}', 'per_page': 100}
    if type_param: params['type'] = type_param

    for attempt in range(MAX_RETRIES):
        start = time.time()
        _req_start()
        try:
            r = requests.get(
                "https://api.discogs.com/database/search",
                headers=headers, params=params, timeout=20,
            )
        except Exception:
            time.sleep(2 ** attempt); continue

        _req_update_rate(r)

        if r.status_code == 429:
            ra = r.headers.get('Retry-After')
            try: ra = int(ra) if ra else 60
            except (ValueError, TypeError): ra = 60
            return None, ('ban', ra)
        if r.status_code in (401, 403): return None, ('auth', None)
        if r.status_code in (500, 502, 503, 504):
            time.sleep(2 ** attempt); continue
        if r.status_code != 200:
            time.sleep(2 ** attempt); continue

        elapsed = time.time() - start
        rem = RATE_LIMIT - elapsed
        if rem > 0: time.sleep(rem)
        return r.json().get('results', []) or [], None

    return None, ('network', None)

def _extract_min_year(results, artist, album):
    years = []
    for item in results:
        if not _is_match(item.get('title', ''), artist, album): continue
        y = _parse_year(item.get('year'))
        if y: years.append(y)
    return min(years) if years else None

def find_year(artist, album):
    results, err = _search_q(artist, album, type_param='master')
    if err: return None, err
    year = _extract_min_year(results, artist, album)
    if year: return year, None

    results, err = _search_q(artist, album, type_param=None)
    if err: return None, err
    year = _extract_min_year(results, artist, album)
    if year: return year, None

    return None, None


# ===== STATE =====

def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, encoding='utf-8') as f:
            return json.load(f)
    return {
        'ban_until': None, 'last_id': 0, 'consecutive_429s': 0,
        'total_processed': 0, 'last_run_at': None,
        'v2_reconciled': False, 'reconcile_offset': 0,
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


# ===== BATCH UPDATE (критично для производительности) =====

def apply_years_batch(conn, pairs_chunk):
    """
    Батч UPDATE — один запрос на 500 пар.
    Postgres делает hash join: tmp_years(500) × scrobbles(168k NULL).
    ~1-2 сек вместо ~10 мин для per-pair UPDATE.
    """
    if not pairs_chunk:
        return 0
    cur = None
    try:
        cur = conn.cursor()
        cur.execute(
            "CREATE TEMP TABLE IF NOT EXISTS tmp_years "
            "(artist TEXT, album TEXT, year INT)"
        )
        cur.execute("TRUNCATE tmp_years")
        execute_values(
            cur,
            "INSERT INTO tmp_years (artist, album, year) VALUES %s",
            pairs_chunk,
            page_size=500,
        )
        cur.execute("""
            UPDATE public.scrobbles s
            SET release_year = t.year
            FROM tmp_years t
            WHERE s.artist = t.artist
              AND s.album = t.album
              AND s.release_year IS NULL
        """)
        n = cur.rowcount
        conn.commit()
        return n
    except Exception as e:
        try: conn.rollback()
        except Exception: pass
        print(f"   ⚠️ Batch UPDATE failed: {e}", flush=True)
        return -1
    finally:
        if cur: cur.close()


# ===== SQL EXPORT (опционально, audit) =====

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
        if year is None or not key.startswith(KEY_PREFIX): continue
        parts = key[len(KEY_PREFIX):].split('|', 1)
        if len(parts) == 2: rows.append((parts[0], parts[1], year))
    if not rows:
        print("⚠️ Нет данных для SQL"); return 0
    for f in os.listdir(BASE_DIR):
        if f.startswith(os.path.basename(SQL_PREFIX)):
            os.remove(os.path.join(BASE_DIR, f))
    n_files = 0
    for i in range(0, len(rows), 500):
        chunk = rows[i:i + 500]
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
    print(f"✅ (WRITE_SQL) Создано {n_files} SQL-файлов ({len(rows)} пар)")
    return n_files


# ===== DB READ =====

def fetch_batch(last_id, limit):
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
    cur.close(); conn.close()
    return rows


# ===== RECONCILE (incremental, с бюджетом) =====

def run_reconcile(conn, cache, state):
    """Применяет накопленный cache в DB. Инкрементально, с бюджетом времени."""
    if state.get('v2_reconciled'):
        return 0

    print("📦 One-time reconcile: applying cached years to DB (batch)...")
    all_pairs = sorted([
        (k, v) for k, v in cache.items()
        if v is not None and k.startswith(KEY_PREFIX)
    ])

    if not all_pairs:
        state['v2_reconciled'] = True
        save_state(state)
        print("   ✅ Reconcile skipped (cache empty)")
        return 0

    offset = state.get('reconcile_offset', 0)
    if offset >= len(all_pairs):
        offset = 0
    print(f"   pairs: {len(all_pairs)}, offset: {offset}")

    started = time.time()
    total_rows = 0
    total_pairs = 0
    failed = 0

    for i in range(offset, len(all_pairs), DB_BATCH_SIZE):
        if time.time() - started > RECONCILE_BUDGET_SEC:
            print(f"   ⏸️ Budget exhausted at offset {i}, "
                  f"saved for next run ({total_rows} rows applied so far)", flush=True)
            state['reconcile_offset'] = i
            save_state(state)
            return total_rows

        chunk = all_pairs[i:i + DB_BATCH_SIZE]
        pairs_to_apply = []
        for key, year in chunk:
            parts = key[len(KEY_PREFIX):].split('|', 1)
            if len(parts) == 2:
                pairs_to_apply.append((parts[0], parts[1], year))

        n = apply_years_batch(conn, pairs_to_apply)
        if n < 0:
            failed += 1
        else:
            total_rows += n
        total_pairs += len(pairs_to_apply)

        if (i // DB_BATCH_SIZE) % 5 == 0:
            print(f"   ... {i + len(chunk)}/{len(all_pairs)} pairs, "
                  f"{total_rows} rows applied (batch {i//DB_BATCH_SIZE + 1})",
                  flush=True)

    # Все пары обработаны
    state['v2_reconciled'] = True
    state['reconcile_offset'] = 0
    save_state(state)
    print(f"   ✅ Reconcile COMPLETE: {total_pairs} pairs, {total_rows} rows "
          f"({failed} batches failed)", flush=True)
    return total_rows


# ===== MAIN =====

def main():
    print("=" * 60)
    print("BACKFILL DISCOGS YEARS (q-based, master-first, batch UPDATE)")
    print("=" * 60)

    _REQ_STATS['count'] = 0
    _REQ_STATS['rate_remaining'] = None
    _REQ_STATS['rate_used'] = None
    _REQ_STATS['start_time'] = None
    _REQ_STATS['last_reset_warning'] = False

    state = load_state()
    now = datetime.now(timezone.utc)

    if state.get('ban_until'):
        ban_until = datetime.fromisoformat(state['ban_until'].replace('Z', '+00:00'))
        if ban_until > now:
            remaining = ban_until - now
            print(f"🚫 BAN ACTIVE до {ban_until.isoformat()} "
                  f"({remaining.total_seconds()/60:.1f} мин)")
            return

    cache = load_cache()
    update_conn = psycopg2.connect(**DB_CONFIG)

    try:
        # === RECONCILE (incremental) ===
        run_reconcile(update_conn, cache, state)

        # === MAIN LOOP ===
        rows = fetch_batch(state.get('last_id', 0), BATCH_SIZE)
        if not rows:
            print("📭 Больше нет пар без release_year — сбрасываю last_id=0")
            state['last_id'] = 0
            save_state(state)
            if WRITE_SQL:
                write_sql_chunks(cache)
            return

        print(f"\n🎯 Обрабатываю {len(rows)} пар (last_id={state.get('last_id', 0)})")
        print(f"   Ожидаемое время: ~{len(rows) * RATE_LIMIT * 1.4 / 60:.1f} мин")
        print(f"📂 Кэш: {len(cache)} записей, "
              f"с годом: {sum(1 for v in cache.values() if v is not None)}")

        processed = 0
        found = 0
        found_rows = 0
        update_fails = 0
        banned = False
        max_id = state.get('last_id', 0)

        found_batch = []  # (artist, album, year) — flush в DB каждые 100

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
                    save_state(state); save_cache(cache)
                    print(f"🚫 429. BAN до {ban_until.isoformat()}. "
                          f"Обработано: {processed}", flush=True)
                    banned = True
                    break
                if code == 'auth':
                    print(f"❌ 401/403 — токен неверный", flush=True)
                    break
                if code == 'network':
                    print(f"⚠️ Network error on {artist} — {album}, stopping", flush=True)
                    break

            if year is not None:
                found += 1
                found_batch.append((artist, album, year))
                if len(found_batch) >= DB_BATCH_MAIN:
                    n = apply_years_batch(update_conn, found_batch)
                    if n > 0: found_rows += n
                    elif n == -1: update_fails += 1
                    found_batch = []

            cache[key] = year
            processed += 1
            max_id = max(max_id, min_id)
            state['last_id'] = max_id
            state['total_processed'] = state.get('total_processed', 0) + 1

            if processed % 25 == 0:
                save_cache(cache); save_state(state)
                rate_info = ""
                if _REQ_STATS['rate_remaining'] is not None:
                    rate_info = f" | rate: {_REQ_STATS['rate_remaining']} left"
                print(f"   ... {processed} обработано, {found} найдено, "
                      f"{found_rows} строк обновлено{rate_info}", flush=True)

        # Финальный flush found_batch
        if found_batch:
            n = apply_years_batch(update_conn, found_batch)
            if n > 0: found_rows += n
            elif n == -1: update_fails += 1

        if not banned:
            state['consecutive_429s'] = 0

        state['last_run_at'] = now.isoformat()
        save_state(state); save_cache(cache)

        if WRITE_SQL:
            write_sql_chunks(cache)

        total_with_year = sum(1 for v in cache.values() if v is not None)
        elapsed_total = (time.time() - _REQ_STATS['start_time']) if _REQ_STATS['start_time'] else 0
        avg_per_req = (elapsed_total / _REQ_STATS['count']) if _REQ_STATS['count'] else 0
        rpm = (_REQ_STATS['count'] / (elapsed_total / 60)) if elapsed_total > 0 else 0

        print(f"\n📊 Итог: обработано {processed}, найдено {found} пар "
              f"({found_rows} строк обновлено)")
        if update_fails > 0:
            print(f"   ⚠️ UPDATE failures: {update_fails}")
        print(f"   total_processed: {state['total_processed']}")
        print(f"   cache: {len(cache)} записей, с годом: {total_with_year}")
        print(f"\n📈 Rate limit stats:")
        print(f"   Запросов за прогон: {_REQ_STATS['count']}")
        print(f"   Среднее время запроса: {avg_per_req:.2f} сек")
        print(f"   Реальный RPM: {rpm:.1f} req/min (лимит 60/min)")
        if _REQ_STATS['rate_remaining'] is not None:
            print(f"   Last Remaining: {_REQ_STATS['rate_remaining']}")
            print(f"   Last Used: {_REQ_STATS['rate_used']}")

    finally:
        try: update_conn.close()
        except Exception: pass


if __name__ == '__main__':
    main()
