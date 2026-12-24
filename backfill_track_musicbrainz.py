import os
import re
import json
import time
import random
import requests
import psycopg2
from psycopg2.extras import execute_values
from unidecode import unidecode
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

load_dotenv(dotenv_path="/Users/artemrostokin/lastfm-sync/.env")

IS_GHA = os.environ.get('GITHUB_ACTIONS') == 'true' or os.environ.get('USE_SUPABASE') == 'true'

# ===== НАСТРОЙКИ =====
BATCH_SIZE = int(os.environ.get('MB_BATCH_SIZE', os.environ.get('TEST_LIMIT', '15000')))
MAX_PAIRS = int(os.environ.get('MB_MAX_PAIRS', '45'))          # макс. новых пар с запросами к API за 1 запуск
RATE_LIMIT = float(os.environ.get('MB_RATE_LIMIT', '3.5'))   # базовый интервал между запросами к MB
BLOCK_SIZE = int(os.environ.get('MB_BLOCK_SIZE', '15'))        # размер блока перед паузой с джиттером
MID_PAUSE_SEC = int(os.environ.get('MB_MID_PAUSE_SEC', '180')) # базовая пауза между блоками (сек)
MAX_RUNTIME_SEC = int(os.environ.get('MB_MAX_RUNTIME_SEC', '2800'))  # 50 мин запас до следующего часового слота
MAX_RETRIES = 3
MAX_CONSECUTIVE_503 = int(os.environ.get('MB_MAX_CONSEC_503', '5'))  # остановка прогона, если MB совсем лежит
CHUNK = 500                 # размер SQL-файла при WRITE_SQL=1 (защита от обрезки в SQL Editor)
KEY_PREFIX = "album|"
DB_BATCH_SIZE = 500         # размер batch UPDATE в reconcile
DB_BATCH_MAIN = 100         # размер batch UPDATE в main loop
RECONCILE_BUDGET_SEC = 180  # бюджет времени на reconcile за один запуск
WRITE_SQL = os.environ.get('WRITE_SQL', '0') == '1'
# =====================

USER_AGENT = os.environ.get(
    'MUSICBRAINZ_USER_AGENT',
    'LastfmYearBackfill/1.0 (anotherchina@gmail.com; https://github.com/Becarefulangry/lastfm-sync)'
)

if IS_GHA:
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
    DB_CONFIG = {
        'host': 'localhost',
        'port': 5432,
        'database': 'lastfm',
        'user': 'artemrostokin',
        'password': '',
    }
    SQL_SCHEMA = "scrobbles"

BASE_DIR = os.getcwd()
CACHE_FILE = os.path.join(BASE_DIR, "phase2_mb_cache.json")
STATE_FILE = os.path.join(BASE_DIR, "phase2_mb_state.json")
SQL_PREFIX = os.path.join(BASE_DIR, "phase2_mb_part")


# ===== MATCHING =====

def _norm(s):
    if not s:
        return ""
    return re.sub(r'[^a-z0-9]', '', unidecode(str(s)).lower().strip())


def _match_artist(item_artists, artist):
    """MusicBrainz отдаёт artist-credit[].name — список."""
    na = _norm(artist)
    if not na:
        return False
    for a in item_artists:
        nb = _norm(a)
        if not nb:
            continue
        if na == nb or na in nb or nb in na:
            return True
    return False


def _match_track(item_title, track):
    """MusicBrainz иногда отдаёт транслитерацию — сравниваем через unidecode."""
    na, nb = _norm(track), _norm(item_title)
    if not na or not nb:
        return False
    if na == nb:
        return True
    if na in nb or nb in na:
        longer, shorter = max(len(na), len(nb)), min(len(na), len(nb))
        if longer and shorter / longer >= 0.75:
            return True
    return False


def _parse_year(date_str):
    """MusicBrainz date = '1983', '1983-05', '1983-05-12'."""
    if not date_str:
        return None
    raw = str(date_str).strip()
    if len(raw) >= 4 and raw[:4].isdigit():
        try:
            y = int(raw[:4])
        except ValueError:
            return None
        if 1900 <= y <= datetime.now().year + 1:
            return y
    return None


# ===== MUSICBRAINZ SEARCH =====

def _http_get(params):
    """GET к MusicBrainz с аккуратным retry, джиттером и разделением 429 vs 503."""
    headers = {'User-Agent': USER_AGENT, 'Accept': 'application/json'}
    url = "https://musicbrainz.org/ws/2/recording/"
    last_ra = 5

    for attempt in range(MAX_RETRIES):
        start = time.time()
        try:
            r = requests.get(url, headers=headers, params=params, timeout=20)
        except Exception:
            time.sleep((2 ** attempt) + random.uniform(0.1, 0.8))
            continue

        if r.status_code == 429:
            ra_raw = r.headers.get('Retry-After', '300')
            try:
                ra = int(ra_raw)
            except (ValueError, TypeError):
                ra = 300
            return None, ('rate_limit', max(ra, 300))

        if r.status_code == 503:
            ra_raw = r.headers.get('Retry-After', '5')
            try:
                ra = int(ra_raw)
            except (ValueError, TypeError):
                ra = 5
            last_ra = ra
            if attempt < MAX_RETRIES - 1:
                sleep_sec = min(max(ra, 5) * (attempt + 1), 30) + random.uniform(0.5, 2.0)
                print(
                    f"   ⏳ 503 (server busy, Retry-After={ra}s), "
                    f"retry {attempt + 1}/{MAX_RETRIES - 1} через {sleep_sec:.1f}s",
                    flush=True,
                )
                time.sleep(sleep_sec)
                continue
            return None, ('busy', last_ra)

        if r.status_code != 200:
            time.sleep((2 ** attempt) + random.uniform(0.1, 0.8))
            continue

        elapsed = time.time() - start
        target_delay = RATE_LIMIT + random.uniform(0.2, 1.1)
        rem = target_delay - elapsed
        if rem > 0:
            time.sleep(rem)

        return r.json(), None

    return None, ('network', None)


def find_year_by_track(artist, track):
    """
    GET /recording/?query=artist:"X" AND recording:"Y"
    Из recordings[].releases[].date берём MIN(year).
    Возвращает (year, error).
    """
    clean_artist = artist.replace('"', ' ').strip()
    clean_track = track.replace('"', ' ').strip()
    query = f'artist:"{clean_artist}" AND recording:"{clean_track}"'
    params = {'query': query, 'fmt': 'json', 'limit': 10}

    data, err = _http_get(params)
    if err:
        return None, err

    if not data:
        return None, None

    recordings = data.get('recordings', [])
    if not recordings:
        return None, None

    years = []
    for rec in recordings:
        artists_credit = [a.get('name', '') for a in (rec.get('artist-credit') or [])]
        if not _match_artist(artists_credit, artist):
            continue
        if not _match_track(rec.get('title', ''), track):
            continue
        for release in (rec.get('releases') or []):
            y = _parse_year(release.get('date'))
            if y:
                years.append(y)

    return (min(years) if years else None), None


# ===== STATE & CACHE =====

def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, encoding='utf-8') as f:
            data = json.load(f)
            data.setdefault('v2_reconciled', False)
            data.setdefault('reconcile_offset', 0)
            return data
    return {
        'ban_until': None,
        'last_id': 0,
        'consecutive_429s': 0,
        'total_processed': 0,
        'last_run_at': None,
        'v2_reconciled': False,
        'reconcile_offset': 0,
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


# ===== BATCH UPDATE =====

def apply_years_batch(conn, pairs_chunk):
    """Батч UPDATE в Supabase — один запрос на пачку (artist, album, year)."""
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
        cur.execute(f"""
            UPDATE {SQL_SCHEMA} s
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
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"   ⚠️ Batch UPDATE failed: {e}", flush=True)
        return -1
    finally:
        if cur:
            cur.close()


# ===== SQL EXPORT (опционально, при WRITE_SQL=1) =====

def sql_escape(s):
    if not s:
        return ''
    return (
        str(s)
        .replace('\x00', '')
        .replace('\u00a0', ' ')
        .replace('\u2018', "''")
        .replace('\u2019', "''")
        .replace("'", "''")
    )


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

    print(f"✅ (WRITE_SQL) Создано {n_files} SQL-файлов ({len(rows)} пар)")
    return n_files


# ===== DB READ & RECONCILE =====

def fetch_batch(last_id, limit):
    """Уникальные (artist, album) без года + первый трек без оконной сортировки по всей таблице."""
    t0 = time.time()
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute(f"""
        WITH target_albums AS (
            SELECT artist, album, MIN(id) AS min_id
            FROM {SQL_SCHEMA}
            WHERE release_year IS NULL
              AND album IS NOT NULL AND album <> ''
              AND id > %s
            GROUP BY artist, album
            ORDER BY MIN(id)
            LIMIT %s
        )
        SELECT ta.min_id,
               ta.artist,
               ta.album,
               COALESCE((
                   SELECT s.track
                   FROM {SQL_SCHEMA} s
                   WHERE s.artist = ta.artist
                     AND s.album = ta.album
                     AND s.track IS NOT NULL AND s.track <> ''
                   ORDER BY s.id
                   LIMIT 1
               ), '') AS track
        FROM target_albums ta
        ORDER BY ta.min_id
    """, (last_id, limit))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    print(f"⏱️ fetch_batch выполнен за {time.time() - t0:.2f}s (строк: {len(rows)})", flush=True)
    return rows


def run_reconcile(conn, cache, state):
    """Доприменяет уже закэшированные пары в БД батчами с бюджетом времени."""
    if state.get('v2_reconciled'):
        return 0

    all_pairs = sorted([
        (k, v) for k, v in cache.items()
        if v is not None and k.startswith(KEY_PREFIX)
    ])
    if not all_pairs:
        state['v2_reconciled'] = True
        state['reconcile_offset'] = 0
        save_state(state)
        return 0

    offset = state.get('reconcile_offset', 0)
    if offset >= len(all_pairs):
        offset = 0

    print(f"📦 Reconcile кэша в БД: всего {len(all_pairs)} пар с годом, offset={offset}")
    started = time.time()
    total_rows = 0
    failed_batches = 0

    for i in range(offset, len(all_pairs), DB_BATCH_SIZE):
        if time.time() - started > RECONCILE_BUDGET_SEC:
            state['reconcile_offset'] = i
            save_state(state)
            print(f"   ⏸️ Бюджет reconcile исчерпан на offset={i} ({total_rows} строк обновлено)")
            return total_rows

        chunk = all_pairs[i:i + DB_BATCH_SIZE]
        pairs_to_apply = []
        for key, year in chunk:
            parts = key[len(KEY_PREFIX):].split('|', 1)
            if len(parts) == 2:
                pairs_to_apply.append((parts[0], parts[1], year))

        n = apply_years_batch(conn, pairs_to_apply)
        if n < 0:
            failed_batches += 1
        else:
            total_rows += n

    if failed_batches > 0:
        state['v2_reconciled'] = False
        save_state(state)
        print(f"   ⚠️ Reconcile завершён с ошибками ({failed_batches} батчей), повторим на следующем запуске")
    else:
        state['v2_reconciled'] = True
        state['reconcile_offset'] = 0
        save_state(state)
        print(f"   ✅ Reconcile завершён: {total_rows} строк обновлено")
    return total_rows


# ===== MAIN =====

def main():
    run_started = time.time()
    print("=" * 60, flush=True)
    print("PHASE 2: MUSICBRAINZ TRACK-BASED SEARCH (DIRECT SUPABASE UPDATE)", flush=True)
    print(
        f"BATCH_SIZE={BATCH_SIZE}, MAX_PAIRS={MAX_PAIRS}, BLOCK_SIZE={BLOCK_SIZE}, "
        f"MID_PAUSE_SEC={MID_PAUSE_SEC}, RATE_LIMIT={RATE_LIMIT}s, WRITE_SQL={int(WRITE_SQL)}",
        flush=True,
    )
    print("=" * 60, flush=True)

    state = load_state()
    now = datetime.now(timezone.utc)

    if state.get('ban_until'):
        bu = datetime.fromisoformat(state['ban_until'].replace('Z', '+00:00'))
        if bu > now:
            print(f"🚫 BAN до {bu.isoformat()}", flush=True)
            return

    cache = load_cache()
    update_conn = psycopg2.connect(**DB_CONFIG)

    try:
        run_reconcile(update_conn, cache, state)

        rows = fetch_batch(state.get('last_id', 0), BATCH_SIZE)
        if not rows:
            print("📭 Больше нет пар — сбрасываю last_id=0", flush=True)
            state['last_id'] = 0
            save_state(state)
            if WRITE_SQL:
                write_sql_chunks(cache)
            return

        target_count = min(len(rows), MAX_PAIRS) if MAX_PAIRS > 0 else len(rows)
        print(
            f"🎯 Кандидатов: {len(rows)}, лимит за запуск: {MAX_PAIRS}, "
            f"обработаю до {target_count} новых пар (last_id={state.get('last_id', 0)})",
            flush=True,
        )
        print(f"📂 Кэш: {len(cache)} записей, с годом: {sum(1 for v in cache.values() if v is not None)}", flush=True)

        processed = found = found_rows = update_fails = api_calls = 0
        busy_skips = 0
        consecutive_503 = 0
        banned = False
        max_id = state.get('last_id', 0)
        found_batch = []

        for min_id, artist, album, track in rows:
            if MAX_PAIRS > 0 and processed >= MAX_PAIRS:
                print(f"🛑 Достигнут лимит MAX_PAIRS={MAX_PAIRS} за запуск — завершаю", flush=True)
                break

            if time.time() - run_started >= MAX_RUNTIME_SEC:
                print(f"⏱️ Достигнут лимит времени {MAX_RUNTIME_SEC}s — сохраняю прогресс", flush=True)
                break

            key = f"{KEY_PREFIX}{artist}|{album}"
            if key in cache:
                max_id = max(max_id, min_id)
                state['last_id'] = max_id
                continue

            year, err = find_year_by_track(artist, track)
            api_calls += 1

            if err:
                code, payload = err
                if code == 'rate_limit':
                    consec = state.get('consecutive_429s', 0) + 1
                    jitter_ban = random.randint(10, 45)
                    wait_sec = max(int(payload or 300), 300 * consec) + jitter_ban
                    ban_until = datetime.now(timezone.utc) + timedelta(seconds=wait_sec)
                    state['consecutive_429s'] = consec
                    state['ban_until'] = ban_until.isoformat()
                    banned = True
                    print(
                        f"🚫 429 Too Many Requests (consecutive={consec}, Retry-After={payload}s). "
                        f"Пауза {wait_sec}s до {ban_until.isoformat()}",
                        flush=True,
                    )
                    break
                if code == 'busy':
                    busy_skips += 1
                    consecutive_503 += 1
                    print(
                        f"   ⚠️ 503 busy skip ({consecutive_503}/{MAX_CONSECUTIVE_503}): "
                        f"{artist} — {track} (Retry-After={payload}s)",
                        flush=True,
                    )
                    if consecutive_503 >= MAX_CONSECUTIVE_503:
                        print(
                            f"🛑 {MAX_CONSECUTIVE_503} подряд 503 от MusicBrainz — "
                            f"завершаю прогон без эскалации бана",
                            flush=True,
                        )
                        break
                    busy_sleep = min(max(int(payload or 5), 5), 30) + random.uniform(1.0, 3.0)
                    time.sleep(busy_sleep)
                    continue
                if code == 'network':
                    continue

            consecutive_503 = 0

            if year is not None:
                found += 1
                found_batch.append((artist, album, year))
                if len(found_batch) >= DB_BATCH_MAIN:
                    n = apply_years_batch(update_conn, found_batch)
                    if n > 0:
                        found_rows += n
                    elif n == -1:
                        update_fails += 1
                    found_batch = []

            cache[key] = year
            processed += 1
            max_id = max(max_id, min_id)
            state['last_id'] = max_id
            state['total_processed'] = state.get('total_processed', 0) + 1

            if BLOCK_SIZE > 0 and processed < target_count and processed % BLOCK_SIZE == 0:
                if found_batch:
                    n = apply_years_batch(update_conn, found_batch)
                    if n > 0:
                        found_rows += n
                    elif n == -1:
                        update_fails += 1
                    found_batch = []
                save_cache(cache)
                save_state(state)

                jitter = random.randint(15, 60)
                pause_for = MID_PAUSE_SEC + jitter
                remaining_time = MAX_RUNTIME_SEC - (time.time() - run_started)
                if remaining_time > pause_for + 30:
                    print(
                        f"   ☕ Блок из {BLOCK_SIZE} запросов завершён ({processed}/{target_count}). "
                        f"Пауза {pause_for}s с джиттером перед следующим блоком...",
                        flush=True,
                    )
                    time.sleep(pause_for)

            if MAX_PAIRS > 0 and processed % MAX_PAIRS == 0:
                if found_batch:
                    n = apply_years_batch(update_conn, found_batch)
                    if n > 0:
                        found_rows += n
                    elif n == -1:
                        update_fails += 1
                    found_batch = []
                save_cache(cache)
                save_state(state)
                elapsed_min = (time.time() - run_started) / 60
                print(
                    f"   ... {processed} обработано ({api_calls} API), {found} найдено, "
                    f"{found_rows} строк обновлено, {elapsed_min:.1f} мин",
                    flush=True,
                )

        if found_batch:
            n = apply_years_batch(update_conn, found_batch)
            if n > 0:
                found_rows += n
            elif n == -1:
                update_fails += 1

        if not banned:
            state['consecutive_429s'] = 0
            state['ban_until'] = None
        if update_fails > 0:
            state['v2_reconciled'] = False

        state['last_run_at'] = datetime.now(timezone.utc).isoformat()
        save_state(state)
        save_cache(cache)

        if WRITE_SQL:
            write_sql_chunks(cache)

        total_with_year = sum(1 for v in cache.values() if v is not None)
        print(
            f"\n📊 Итог: обработано {processed}, API={api_calls}, "
            f"503-skip={busy_skips}, найдено {found} пар ({found_rows} строк обновлено)",
            flush=True,
        )
        if update_fails > 0:
            print(f"   ⚠️ UPDATE failures: {update_fails} (будет доприменено на следующем запуске)", flush=True)
        print(f"   last_id: {state['last_id']}, total_processed: {state['total_processed']}", flush=True)
        print(f"   cache_size: {len(cache)} записей, с годом: {total_with_year}", flush=True)

    finally:
        try:
            update_conn.close()
        except Exception:
            pass


if __name__ == '__main__':
    main()
