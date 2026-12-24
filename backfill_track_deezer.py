import os
import json
import re
import time
import random
import requests
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime, timezone

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ===== ПОДКЛЮЧЕНИЕ К SUPABASE =====
DB_CONFIG = {
    'host': os.environ['SUPABASE_HOST'],
    'port': os.environ['SUPABASE_PORT'],
    'database': os.environ['SUPABASE_DATABASE'],
    'user': os.environ['SUPABASE_USER'],
    'password': os.environ['SUPABASE_PASSWORD'],
    'sslmode': 'require',
    'connect_timeout': 30,
}

# ===== НАСТРОЙКИ =====
TABLE = "public.scrobbles"
BATCH_SIZE = int(os.environ.get('DZ_BATCH_SIZE', '15000'))
MAX_PAIRS = int(os.environ.get('DZ_MAX_PAIRS', '3000'))          # под cron-job.org раз в час (с запасом)
RATE_LIMIT = float(os.environ.get('DZ_RATE_LIMIT', '0.6'))      # базовый интервал между запросами к Deezer (сек)
SAVE_EVERY_PAIRS = int(os.environ.get('DZ_SAVE_EVERY', '50'))   # как часто сохранять локальный кэш/стейт
FLUSH_EVERY_PAIRS = int(os.environ.get('DZ_FLUSH_EVERY', '1000')) # как часто сбрасывать накопленные апдейты в Supabase
MAX_RUNTIME_SEC = int(os.environ.get('DZ_MAX_RUNTIME_SEC', '2400'))
MAX_CONSEC_ERRORS = int(os.environ.get('DZ_MAX_CONSEC_ERRORS', '5'))
COLLECT_ALBUM_TYPE = os.environ.get('DZ_COLLECT_ALBUM_TYPE', '1') == '1'
COLLECT_ISRC = os.environ.get('DZ_COLLECT_ISRC', '0') == '1'    # по умолчанию выкл, чтобы не мешать источникам

BASE_DIR = os.getcwd()
CACHE_FILE = os.path.join(BASE_DIR, "phase2_deezer_cache.json")
STATE_FILE = os.path.join(BASE_DIR, "phase2_deezer_state.json")


def norm(s):
    if not s:
        return ""
    return re.sub(r'[^a-z0-9а-яё]', '', str(s).lower().strip())


def match_str(a, b, min_ratio=0.75):
    na, nb = norm(a), norm(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    if na in nb or nb in na:
        longer = max(len(na), len(nb))
        shorter = min(len(na), len(nb))
        if longer > 0 and shorter / longer >= min_ratio:
            return True
    return False


def load_json(path, default):
    if not os.path.exists(path):
        return default
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return default


def save_json(data, path):
    tmp = path + ".tmp"
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, path)


def connect_db():
    return psycopg2.connect(**DB_CONFIG)


def close_db_quietly(conn):
    if conn is None:
        return
    try:
        if not conn.closed:
            conn.close()
    except Exception:
        pass


def deezer_get(url, params=None):
    start = time.time()
    try:
        r = requests.get(url, params=params, timeout=15)
    except Exception as e:
        return None, f"exc:{e}"

    if r.status_code == 429:
        return None, "429"
    if r.status_code >= 500:
        return None, f"5xx:{r.status_code}"
    if r.status_code != 200:
        return None, f"http:{r.status_code}"

    try:
        data = r.json()
    except Exception as e:
        return None, f"json:{e}"

    if isinstance(data, dict) and data.get("error"):
        err_code = data["error"].get("code")
        if err_code == 4:
            return None, "429"
        return None, f"api_err:{err_code}"

    elapsed = time.time() - start
    target = RATE_LIMIT + random.uniform(0.1, 0.35)
    rem = target - elapsed
    if rem > 0:
        time.sleep(rem)
    return data, None


def deezer_track_search(artist, track):
    """
    Возвращает (meta_dict_or_None, err_or_None).
    meta_dict: {'year': int|None, 'album_type': str|None, 'isrc': str|None}
    """
    clean_artist = artist.replace('"', ' ').strip()
    clean_track = track.replace('"', ' ').strip()
    q = f'artist:"{clean_artist}" track:"{clean_track}"'

    data, err = deezer_get("https://api.deezer.com/search/track", params={"q": q, "limit": 10})
    if err:
        return None, err

    items = (data or {}).get("data") or []
    album_ids = []
    best_isrc = None

    for item in items:
        da = (item.get("artist") or {}).get("name") or ""
        dt = item.get("title") or ""
        if match_str(artist, da, 0.8) and match_str(track, dt, 0.75):
            if COLLECT_ISRC and not best_isrc:
                isrc = item.get("isrc")
                if isinstance(isrc, str) and len(isrc) >= 10:
                    best_isrc = isrc.strip()
            alb = item.get("album") or {}
            aid = alb.get("id")
            if aid and aid not in album_ids:
                album_ids.append(aid)
        if len(album_ids) >= 3:
            break

    if not album_ids:
        return {'year': None, 'album_type': None, 'isrc': best_isrc}, None

    years = []
    album_types = []
    current_year = datetime.now().year + 1

    for aid in album_ids:
        alb_data, err2 = deezer_get(f"https://api.deezer.com/album/{aid}")
        if err2:
            if err2 == "429":
                return None, "429"
            continue
        alb_json = alb_data or {}
        rd = alb_json.get("release_date") or ""
        if len(rd) >= 4 and rd[:4].isdigit():
            y = int(rd[:4])
            if 1900 <= y <= current_year:
                years.append(y)
        rt = alb_json.get("record_type")
        if rt:
            album_types.append(str(rt).lower().strip())

    year = min(years) if years else None
    album_type = album_types[0] if album_types else None
    return {
        'year': year,
        'album_type': album_type if COLLECT_ALBUM_TYPE else None,
        'isrc': best_isrc if COLLECT_ISRC else None,
    }, None


def fetch_batch_desc(cursor_id):
    """Открывает соединение только на время SELECT и сразу закрывает."""
    t0 = time.time()
    conn = connect_db()
    try:
        cur = conn.cursor()
        try:
            if cursor_id is None:
                cur.execute(f"""
                    SELECT artist, album, MAX(id) AS top_id,
                           (ARRAY_AGG(track ORDER BY track))[1] AS sample_track
                    FROM {TABLE}
                    WHERE release_year IS NULL
                      AND artist IS NOT NULL AND artist <> ''
                      AND album IS NOT NULL AND album <> ''
                      AND track IS NOT NULL AND track <> ''
                    GROUP BY artist, album
                    ORDER BY top_id DESC
                    LIMIT %s
                """, (BATCH_SIZE,))
            else:
                cur.execute(f"""
                    SELECT artist, album, MAX(id) AS top_id,
                           (ARRAY_AGG(track ORDER BY track))[1] AS sample_track
                    FROM {TABLE}
                    WHERE release_year IS NULL
                      AND id < %s
                      AND artist IS NOT NULL AND artist <> ''
                      AND album IS NOT NULL AND album <> ''
                      AND track IS NOT NULL AND track <> ''
                    GROUP BY artist, album
                    ORDER BY top_id DESC
                    LIMIT %s
                """, (cursor_id, BATCH_SIZE))
            rows = cur.fetchall()
        finally:
            cur.close()
    finally:
        close_db_quietly(conn)

    print(f"⏱️ fetch_batch_desc выполнен за {time.time() - t0:.2f}s (строк: {len(rows)})", flush=True)
    return rows


def flush_updates_to_db(pending_updates, max_retries=2):
    """
    Открывает свежее соединение только на время батч-UPDATE и закрывает его.
    pending_updates: list of (artist, album, year, album_type, isrc)
    """
    if not pending_updates:
        return 0

    attempt = 0
    while True:
        conn = None
        try:
            conn = connect_db()
            cur = conn.cursor()

            # 1. Годы и album_type по паре (artist, album) через временную таблицу + execute_values
            year_rows = [
                (a, al, y, at)
                for (a, al, y, at, _) in pending_updates
                if y is not None or at is not None
            ]
            updated = 0
            if year_rows:
                cur.execute("""
                    CREATE TEMP TABLE tmp_dz_meta (
                        artist TEXT,
                        album TEXT,
                        year INT,
                        album_type TEXT
                    ) ON COMMIT DROP;
                """)
                execute_values(
                    cur,
                    "INSERT INTO tmp_dz_meta (artist, album, year, album_type) VALUES %s",
                    year_rows,
                    page_size=500,
                )
                cur.execute(f"""
                    UPDATE {TABLE} s
                    SET
                        release_year = COALESCE(s.release_year, t.year),
                        album_type   = COALESCE(s.album_type, t.album_type)
                    FROM tmp_dz_meta t
                    WHERE s.artist = t.artist
                      AND s.album = t.album
                      AND (
                            (t.year IS NOT NULL AND s.release_year IS NULL)
                         OR (t.album_type IS NOT NULL AND s.album_type IS NULL)
                      )
                """)
                updated += cur.rowcount

            # 2. Опционально ISRC (только если включено и isrc ещё пустой)
            if COLLECT_ISRC:
                isrc_rows = [
                    (a, al, isrc)
                    for (a, al, _, _, isrc) in pending_updates
                    if isrc
                ]
                if isrc_rows:
                    cur.execute("""
                        CREATE TEMP TABLE tmp_dz_isrc (
                            artist TEXT,
                            album TEXT,
                            isrc TEXT
                        ) ON COMMIT DROP;
                    """)
                    execute_values(
                        cur,
                        "INSERT INTO tmp_dz_isrc (artist, album, isrc) VALUES %s",
                        isrc_rows,
                        page_size=500,
                    )
                    cur.execute(f"""
                        UPDATE {TABLE} s
                        SET isrc = COALESCE(s.isrc, t.isrc)
                        FROM tmp_dz_isrc t
                        WHERE s.artist = t.artist
                          AND s.album = t.album
                          AND s.isrc IS NULL
                    """)
                    updated += cur.rowcount

            conn.commit()
            cur.close()
            return updated

        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            attempt += 1
            print(f"⚠️ Обрыв соединения при flush (попытка {attempt}/{max_retries + 1}): {e}", flush=True)
            if attempt > max_retries:
                return -1
            time.sleep(min(3 * attempt, 10))
        except Exception as e:
            print(f"⚠️ Ошибка flush_updates_to_db: {e}", flush=True)
            return -1
        finally:
            close_db_quietly(conn)


def main():
    run_started = time.time()
    cache = load_json(CACHE_FILE, {})
    state = load_json(STATE_FILE, {
        'cursor_id': None,
        'total_processed': 0,
        'last_run': None,
    })

    print(
        f"### PHASE 2: DEEZER TRACK-BASED SEARCH (DESC, EPHEMERAL DB FLUSH)\n"
        f"    BATCH_SIZE={BATCH_SIZE}, MAX_PAIRS={MAX_PAIRS}, FLUSH_EVERY={FLUSH_EVERY_PAIRS}, "
        f"RATE_LIMIT={RATE_LIMIT}s, album_type={COLLECT_ALBUM_TYPE}, isrc={COLLECT_ISRC}",
        flush=True,
    )

    rows = fetch_batch_desc(state.get('cursor_id'))
    if not rows:
        print("✅ Новых пар без года не осталось (или курсор дошёл до дна)", flush=True)
        return

    with_year_before = sum(
        1 for v in cache.values()
        if (isinstance(v, dict) and v.get('year') is not None) or (isinstance(v, int))
    )
    print(f"📂 Кэш: {len(cache)} записей, с годом: {with_year_before}, cursor_id={state.get('cursor_id')}", flush=True)

    processed = 0
    api_calls = 0
    found_pairs = 0
    found_rows = 0
    consec_err = 0
    pending_updates = []
    new_cursor = state.get('cursor_id')

    try:
        for artist, album, top_id, track in rows:
            if processed >= MAX_PAIRS:
                print(f"🛑 Достигнут лимит MAX_PAIRS={MAX_PAIRS} — завершаю", flush=True)
                break
            if time.time() - run_started >= MAX_RUNTIME_SEC:
                print(f"⏱️ Достигнут лимит времени MAX_RUNTIME_SEC={MAX_RUNTIME_SEC}s — завершаю", flush=True)
                break

            key = f"track|{artist}|{album}"
            new_cursor = top_id
            if key in cache:
                continue

            api_calls += 1
            meta, err = deezer_track_search(artist, track)

            if err:
                consec_err += 1
                print(f"⚠️ Deezer error ({consec_err}/{MAX_CONSEC_ERRORS}): {artist} — {track} ({err})", flush=True)
                if err == "429":
                    time.sleep(15 + random.uniform(2, 8))
                if consec_err >= MAX_CONSEC_ERRORS:
                    print(f"🛑 {MAX_CONSEC_ERRORS} ошибок подряд от Deezer — завершаю прогон", flush=True)
                    break
                continue

            consec_err = 0
            cache[key] = meta
            processed += 1
            state['total_processed'] = state.get('total_processed', 0) + 1
            state['cursor_id'] = new_cursor

            if meta and (meta.get('year') is not None or meta.get('album_type') or meta.get('isrc')):
                if meta.get('year') is not None:
                    found_pairs += 1
                pending_updates.append((
                    artist,
                    album,
                    meta.get('year'),
                    meta.get('album_type'),
                    meta.get('isrc'),
                ))

            if len(pending_updates) >= FLUSH_EVERY_PAIRS:
                n = flush_updates_to_db(pending_updates)
                if n > 0:
                    found_rows += n
                pending_updates = []

            if SAVE_EVERY_PAIRS > 0 and processed % SAVE_EVERY_PAIRS == 0:
                save_json(cache, CACHE_FILE)
                save_json(state, STATE_FILE)
    finally:
        if pending_updates:
            n = flush_updates_to_db(pending_updates)
            if n > 0:
                found_rows += n
        state['last_run'] = datetime.now(timezone.utc).isoformat()
        save_json(cache, CACHE_FILE)
        save_json(state, STATE_FILE)

    with_year_after = sum(
        1 for v in cache.values()
        if (isinstance(v, dict) and v.get('year') is not None) or (isinstance(v, int))
    )
    print(f"📊 Итог: обработано {processed}, API={api_calls}, найдено {found_pairs} пар ({found_rows} строк обновлено)", flush=True)
    print(f"   cursor_id: {state.get('cursor_id')}, total_processed: {state.get('total_processed')}", flush=True)
    print(f"   cache_size: {len(cache)} записей, с годом: {with_year_after}", flush=True)


if __name__ == '__main__':
    main()
