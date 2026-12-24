import os
import json
import re
import time
import random
import requests
import psycopg2
from datetime import datetime, timezone

# Поддержка локального запуска с .env (если есть python-dotenv)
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
MAX_PAIRS = int(os.environ.get('DZ_MAX_PAIRS', '120'))         # макс. новых пар за 1 запуск
RATE_LIMIT = float(os.environ.get('DZ_RATE_LIMIT', '0.6'))     # базовый интервал между запросами к Deezer (сек)
BLOCK_SIZE = int(os.environ.get('DZ_BLOCK_SIZE', '30'))        # размер блока перед короткой паузой
MID_PAUSE_SEC = int(os.environ.get('DZ_MID_PAUSE_SEC', '30'))  # базовая пауза между блоками (сек)
MAX_RUNTIME_SEC = int(os.environ.get('DZ_MAX_RUNTIME_SEC', '2400'))  # 40 мин запас до следующего часового слота
MAX_CONSEC_ERRORS = int(os.environ.get('DZ_MAX_CONSEC_ERRORS', '5'))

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


def deezer_get(url, params=None):
    """Запрос к Deezer API с джиттером и обработкой 429/ошибок."""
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

    # Deezer иногда возвращает ошибку квоты внутри JSON с HTTP 200
    if isinstance(data, dict) and data.get("error"):
        err_code = data["error"].get("code")
        if err_code == 4:  # Quota limit exceeded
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
    Поиск трека в Deezer: GET /search/track?q=artist:"X" track:"Y"
    Для подходящих кандидатов тянем /album/{id} и берём MIN(release_year).
    """
    clean_artist = artist.replace('"', ' ').strip()
    clean_track = track.replace('"', ' ').strip()
    q = f'artist:"{clean_artist}" track:"{clean_track}"'

    data, err = deezer_get("https://api.deezer.com/search/track", params={"q": q, "limit": 10})
    if err:
        return None, err

    items = (data or {}).get("data") or []
    album_ids = []
    for item in items:
        da = (item.get("artist") or {}).get("name") or ""
        dt = item.get("title") or ""
        if match_str(artist, da, 0.8) and match_str(track, dt, 0.75):
            alb = item.get("album") or {}
            aid = alb.get("id")
            if aid and aid not in album_ids:
                album_ids.append(aid)
        if len(album_ids) >= 3:  # не тратим лишние запросы на десятки переизданий
            break

    if not album_ids:
        return None, None

    years = []
    for aid in album_ids:
        alb_data, err2 = deezer_get(f"https://api.deezer.com/album/{aid}")
        if err2:
            if err2 == "429":
                return None, "429"
            continue
        rd = (alb_data or {}).get("release_date") or ""
        if len(rd) >= 4 and rd[:4].isdigit():
            y = int(rd[:4])
            if 1900 <= y <= datetime.now().year + 1:
                years.append(y)

    if not years:
        return None, None
    return min(years), None


def fetch_batch_desc(conn, cursor_id):
    """
    Берём пары (artist, album) без года СВЕРХУ ВНИЗ (ORDER BY MAX(id) DESC),
    навстречу MusicBrainz Phase 2.
    Для каждой пары берём самый частый трек.
    """
    t0 = time.time()
    cur = conn.cursor()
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
    cur.close()
    print(f"⏱️ fetch_batch_desc выполнен за {time.time() - t0:.2f}s (строк: {len(rows)})", flush=True)
    return rows


def apply_years_batch(conn, batch):
    if not batch:
        return 0
    cur = conn.cursor()
    updated = 0
    try:
        for artist, album, year in batch:
            cur.execute(f"""
                UPDATE {TABLE}
                SET release_year = COALESCE(release_year, %s)
                WHERE artist = %s AND album = %s AND release_year IS NULL
            """, (year, artist, album))
            updated += cur.rowcount
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f"⚠️ Ошибка apply_years_batch: {e}", flush=True)
        return -1
    finally:
        cur.close()
    return updated


def main():
    run_started = time.time()
    cache = load_json(CACHE_FILE, {})
    state = load_json(STATE_FILE, {
        'cursor_id': None,
        'total_processed': 0,
        'last_run': None,
    })

    print(
        f"### PHASE 2: DEEZER TRACK-BASED SEARCH (DESC, DIRECT SUPABASE UPDATE)\n"
        f"    BATCH_SIZE={BATCH_SIZE}, MAX_PAIRS={MAX_PAIRS}, BLOCK_SIZE={BLOCK_SIZE}, "
        f"MID_PAUSE_SEC={MID_PAUSE_SEC}, RATE_LIMIT={RATE_LIMIT}s",
        flush=True,
    )

    conn = psycopg2.connect(**DB_CONFIG)
    rows = fetch_batch_desc(conn, state.get('cursor_id'))

    if not rows:
        print("✅ Новых пар без года не осталось (или курсор дошёл до дна)", flush=True)
        conn.close()
        return

    with_year_before = sum(1 for v in cache.values() if v is not None)
    print(f"📂 Кэш: {len(cache)} записей, с годом: {with_year_before}, cursor_id={state.get('cursor_id')}", flush=True)

    processed = 0
    api_calls = 0
    found_pairs = 0
    found_rows = 0
    consec_err = 0
    found_batch = []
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
            year, err = deezer_track_search(artist, track)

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
            cache[key] = year
            processed += 1
            state['total_processed'] = state.get('total_processed', 0) + 1
            state['cursor_id'] = new_cursor

            if year is not None:
                found_pairs += 1
                found_batch.append((artist, album, year))

            if BLOCK_SIZE > 0 and processed < MAX_PAIRS and processed % BLOCK_SIZE == 0:
                if found_batch:
                    n = apply_years_batch(conn, found_batch)
                    if n > 0:
                        found_rows += n
                    found_batch = []
                save_json(cache, CACHE_FILE)
                save_json(state, STATE_FILE)
                pause_for = MID_PAUSE_SEC + random.randint(5, 20)
                if MAX_RUNTIME_SEC - (time.time() - run_started) > pause_for + 30:
                    print(f"   ☕ Блок {BLOCK_SIZE} завершён ({processed}/{MAX_PAIRS}). Пауза {pause_for}s...", flush=True)
                    time.sleep(pause_for)
    finally:
        if found_batch:
            n = apply_years_batch(conn, found_batch)
            if n > 0:
                found_rows += n
        state['last_run'] = datetime.now(timezone.utc).isoformat()
        save_json(cache, CACHE_FILE)
        save_json(state, STATE_FILE)
        conn.close()

    with_year_after = sum(1 for v in cache.values() if v is not None)
    print(f"📊 Итог: обработано {processed}, API={api_calls}, найдено {found_pairs} пар ({found_rows} строк обновлено)", flush=True)
    print(f"   cursor_id: {state.get('cursor_id')}, total_processed: {state.get('total_processed')}", flush=True)
    print(f"   cache_size: {len(cache)} записей, с годом: {with_year_after}", flush=True)


if __name__ == '__main__':
    main()
