Все значимые изменения проекта. Формат вдохновлён [Keep a Changelog](https://keepachangelog.com/ru/1.1.0/).

---

## [Декабрь 2026]

### 2026-12-12 (сегодня)

**Added:**
- Spotify app #2 (`grab_my_play`, client_id `0368afd6...`) — отдельный от `sync_lastfm.py` app #1
  - Свой rate limit (~500/день), не пересекается с app #1 и `spotify_playlist_reader`
  - Secrets: `SPOTIFY_BACKFILL_CLIENT_ID`, `SPOTIFY_BACKFILL_CLIENT_SECRET`, `SPOTIFY_BACKFILL_REFRESH_TOKEN`
  - `SPOTIFY_REDIRECT_URI=http://127.0.0.1:8080` (совпадает с Dashboard)
- `Spotify Privacy export` — инструкция в SUMMARY (отправка запроса, 30 сек)
- README.md, SUMMARY.md, CHANGELOG.md — документация проекта
- `.gitignore` — `.spotify_cache` и `.spotify_cache.*` (содержат refresh_token)

**Fixed:**
- **Discogs SQL падал с `42P01: relation "The" does not exist`** — Supabase SQL Editor обрезал файлы > 200 KB
  - `CHUNK=500` вместо `5000` (~25 KB на файл)
  - `sql_escape` обрабатывает Unicode-кавычки U+2018/U+2019/U+00A0
- **`spotify_auth.py` падал с `invalid_client`** — старый `.spotify_cache` от app #1
  - `mv .spotify_cache .spotify_cache.old_app1.bak` → OAuth прошёл с app #2
- **`.env:27: unmatched '`** при `source .env` — `'` в `SUPABASE_PASSWORD`
  - `SUPABASE_PASSWORD="..."` (двойные кавычки)
  - **Правило:** `source .env` — плохо для секретов, используйте `python-dotenv`
- **Discogs per-pair UPDATE в reconcile** — 9157 пар × 60 сек = 40 мин, timeout 40
  - `apply_years_batch` (500 пар / 1-2 сек) — `execute_values` + hash join
  - `v2_reconciled` флаг + `reconcile_offset` — incremental
- **Spotify cursor зигзагом 0→500k→0** — `MAX(id)` вместо `MIN(id)`
  - `ORDER BY MAX(id) DESC`, `HAVING MAX(id) < cursor` — от свежих к старым
- **Spotify backoff ставил 24ч по `consecutive>=3`** — `_compute_backoff_seconds` (`max(Retry-After, 30мин/2ч/24ч)` + потолок 24ч)
- **Discogs логирование:** `found_pending` в промежуточных, `cache_size` вместо `total_processed`

**Results:**
- Spotify #13: **50 групп, 235 строк `track_id`/`release_year`, 0× 429** ✅
- Discogs #98: **543 processed, 515 строк `release_year`** ✅
- `rows_with_year`: **378 347 / 501 551 = 75.4%** (было 54% в начале проекта)

---

### 2026-12-11

**Added:**
- `_compute_backoff_seconds` — exponential backoff для Spotify (30 мин / 2ч / 24ч)
- `check_freshness.py` — `MAX(play_date)` > 24ч → Cronitor fail
- Cronitor pings в workflows (3 монитора: sync, spotify-backfill, discogs)

**Fixed:**
- Spotify backfill переписан: группировка по `(artist, track)`, стратегия «свежие → старые», `COALESCE` для `release_year`
- `BATCH_SIZE=50`, `RATE_LIMIT=25` (после двойного бана 9–11 дек)
- `direct UPDATE` для Discogs — `apply_year_direct` (потом заменён на batch)

**Results:**
- После бана (24ч) — Spotify восстановлен gentle-тестами 5 → 10 → 20 → 25 (без 429)

---

### 2026-12-09

**Added:**
- `backfill_spotify_meta.py` — Spotify metadata (track_id, isrc, album_type, release_year)
- Группировка по `(artist, track)` вместо строк — ×8 экономия

**Fixed:**
- `_norm` без `unidecode` — кириллица не матчилась в Spotify (4/25 → 12/25)
- `spotify_cache.json` — отложено

**Results:**
- Spotify #1 (тест): 55/100 групп, 251 строка
- **Spotify бан** после 14× 429 подряд — 24ч recovery

---

### 2026-12-08

**Added:**
- `backfill_discogs.py` — Discogs q-based search
  - `type=master` (год оригинала) → fallback `release` (MIN)
  - `_extract_min_year`, `_norm`, `_is_match` через unidecode
- SQL export: `discogs_backfill_part_*.sql`

**Fixed:**
- `dawidd6/action-download-artifact` не подхватывает `timed_out`/`failure` — явный `run_id`
- `workflow_conclusion: "success,failure"` не работает — `run_id` напрямую

**Results:**
- MusicBrainz **завершён** — 21 376 пар с годом
- Deezer **завершён** — 10 660 пар с годом

---

### 2026-12-07

**Added:**
- `propagate_known_metadata` в `sync_lastfm.py` — копирование `track_id`/`isrc`/`release_year` из известных групп
- `update_scrobbles_unic` **удалена** (таблицы не существует)

**Fixed:**
- `config.py` удалён из git → `ModuleNotFoundError` в Actions → **возвращён**
- `update_scrobbles_unic` — удалена (рудимент)

**Results:**
- Spotify → Supabase работает стабильно
- Cron-job.org настраивается (вместо GitHub `schedule`)

---

### 2026-12-06

**Added:**
- `backfill_musicbrainz.py` — album-search по `/release/`
- `backfill_deezer.py` — `/search/album` + `/album/{id}` (2 запроса)
- `actions/cache` для state между прогонами

**Results:**
- MusicBrainz: 26% hit rate (нишевое) → ~25% финал
- Deezer: 4% hit rate → 10 660 пар за 3 прогона

---

### 2026-12-05

**Added:**
- `sync_lastfm.py` переписан на Spotify recently-played
- `_spotify_request` с retry на 429/5xx
- `BUFFER_MINUTES = 360` (6ч, защита от пропусков)
- `MAX_PAGES` → `MAX_REQUESTS` (10)

**Removed:**
- `fetch_from_lastfm` (API 403)
- `BeautifulSoup`, `fmscrape`, `_parse_row`, `_parse_date_str`
- `LASTFM_COOKIES`, `LASTFM_USER` из логики

**Fixed:**
- `_norm` без unidecode (позже, 9 дек)
- `config.py` — оставлен `SUPABASE_CONFIG` только

**Results:**
- Первый успешный sync Spotify → Supabase
- +50 записей за первый запуск

---

### 2026-12-04

**Added:**
- `sync_to_local_db.py` — Supabase → PostgreSQL, `release_year`
- `backfill_lastfm.py` — одноразовый HTML-скрапер Last.fm (200 строк разрыва Nov 30 – Dec 2)

**Results:**
- Разрыв Nov 30 – Dec 2 **заполнен** (200 строк)

---

### 2026-12-03

**Added:**
- `sync_lastfm.py` — Spotify recently-played (первая версия)
- `spotify_auth.py` — OAuth для app #1
- `cron: 7 */2 * * *` в `sync.yml` (позже убран, дропал 75%)

**Results:**
- Первый Spotify OAuth успешен
- **Первый 403** от Last.fm API — подтверждена проблема

---

### 2026-12-02

**Explored:**
- HTML-скрапинг Last.fm library с cookies — работал, но хрупко
- `fmscrape` — падал на пагинации (cookies не передавались)
- ListenBrainz — 504 ошибки (наплыв мигрантов)

**Fixed:**
- `_parse_row` — дата в `span[title]` (формат `Tuesday 1 Dec 2026, 9:59pm`)
- cookies из Safari (DevTools → Storage)

---

### 2026-12-01

**Problem:**
- Last.fm сделал `user.getRecentTracks` платным (Pro)
- `sync_lastfm.py` → `403 Pro Required`
- Купить Pro из РФ невозможно

**Explored:**
- Last.fm API (403)
- HTML-скрапинг (работал)
- ListenBrainz (504)
- Spotify recently-played (выбран)

---

## Формат

- **Added** — новая функциональность
- **Changed** — изменения в существующей
- **Deprecated** — устаревшее (не удалено)
- **Removed** — удалено
- **Fixed** — баги
- **Security** — безопасность

---

## Связанные документы

- [README.md](README.md) — overview и quick start
- [SUMMARY.md](SUMMARY.md) — банк знаний (сервисы, баги, принципы)