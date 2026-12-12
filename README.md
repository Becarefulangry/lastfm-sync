# lastfm-sync

Персональный инструмент для сбора истории прослушиваний из Spotify → Supabase → локальный PostgreSQL, с обогащением метаданными (`release_year`, `track_id`, `isrc`, `album_type`).

**Фон:** 1 декабря 2026 Last.fm сделал `user.getRecentTracks` платным (Last.fm Pro). Скрипт `sync_lastfm.py`, который раньше забирал скробблы из Last.fm, стал возвращать `403 Pro Required`. Купить Pro из РФ невозможно из-за санкций. Проект — миграция на альтернативные источники.

---

## 🏗️ Архитектура
Spotify (listening)
↓
sync_lastfm.py ← cron-job.org (1 час)
├─ /v1/me/player/recently-played
├─ INSERT в Supabase (ON CONFLICT DO NOTHING)
└─ propagate_known_metadata() — копирует track_id/isrc/release_year из известных групп
↓
Supabase (public.scrobbles, ~500k строк)
├─ backfill_discogs.py — cron 1ч, BATCH=600, RATE=1.8
├─ backfill_spotify_meta.py — cron 1ч, BATCH=50, RATE=25
├─ MusicBrainz (album-search) — ✅ завершён (21 376 пар)
├─ Deezer (album-search) — ✅ завершён (10 660 пар)
└─ Discogs (q-based search) — 🟡 в процессе
↓
sync_to_local_db.py (по требованию)
↓
Локальный PostgreSQL (database: lastfm)

text

**Внешние триггеры:** cron-job.org (workflow_dispatch), не GitHub `schedule` — тот дропает 75% запусков.
**Мониторинг:** Cronitor (3 монитора + freshness check).

---

## 🚀 Быстрый старт (локально)

### 1. Установка

```bash
git clone https://github.com/Becarefulangry/lastfm-sync.git
cd lastfm-sync
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
2. Переменные окружения

Создайте .env в корне:

bash
# Spotify app #1 (sync)
SPOTIFY_CLIENT_ID=...
SPOTIFY_CLIENT_SECRET=...
SPOTIFY_REFRESH_TOKEN=...
SPOTIFY_REDIRECT_URI=http://127.0.0.1:8080

# Spotify app #2 (backfill, отдельный — свой rate limit)
SPOTIFY_BACKFILL_CLIENT_ID=...
SPOTIFY_BACKFILL_CLIENT_SECRET=...
SPOTIFY_BACKFILL_REFRESH_TOKEN=...

# Supabase (Session Pooler)
SUPABASE_HOST=aws-0-<region>.pooler.supabase.com
SUPABASE_PORT=5432
SUPABASE_DATABASE=postgres
SUPABASE_USER=postgres.<project-ref>
SUPABASE_PASSWORD="..."

# Discogs
DISCOGS_TOKEN=...
DISCOGS_USER_AGENT=LastfmYearBackfill/1.0 +your@email.com
source .env — НЕ ИСПОЛЬЗУЙТЕ (bash ломается на ' в паролях). Используйте python-dotenv в скриптах.

3. OAuth (одноразово для каждого app)

bash
# app #1 (sync)
python spotify_auth.py

# app #2 (backfill) — через wrapper
python /tmp/auth_backfill.py
4. Запуск

bash
python sync_lastfm.py               # Spotify → Supabase
python sync_to_local_db.py          # Supabase → local PostgreSQL (из ~/lastfm_migration)
📂 Компоненты

Файл	Назначение	Триггер
sync_lastfm.py	Spotify recently-played → Supabase	cron-job.org, 1 час
backfill_discogs.py	Discogs q-based search → release_year	cron-job.org, 1 час
backfill_spotify_meta.py	Spotify search → track_id/isrc/album_type/release_year	cron-job.org, 1 час
config.py	SUPABASE_CONFIG из env	импортируется
check_freshness.py	MAX(play_date) > 24ч → Cronitor fail	после каждого sync
spotify_auth.py	OAuth для app #1	вручную, одноразово
check_spotify_cooldown.py	1 запрос → жив ли Spotify	вручную, перед backfill
Не коммитить: .env, .spotify_cache*, backfill_state.json, discogs_cache.json, discogs_state.json, *.bak_* — все в .gitignore.

📚 Документация

SUMMARY.md — большой банк знаний: поведение сервисов (rate limits, баны, ошибки), баги и фиксы, принципы, чеклисты
CHANGELOG.md — хронология изменений (декабрь 2026)
.github/workflows/ — workflow-файлы
.github/workflows/archive/ — завершённые workflow (MusicBrainz, Deezer)
🔐 Secrets (GitHub Actions)

App #1 (sync):

SPOTIFY_CLIENT_ID, SPOTIFY_CLIENT_SECRET, SPOTIFY_REFRESH_TOKEN
App #2 (backfill, отдельный):

SPOTIFY_BACKFILL_CLIENT_ID, SPOTIFY_BACKFILL_CLIENT_SECRET, SPOTIFY_BACKFILL_REFRESH_TOKEN
Supabase:

SUPABASE_HOST, SUPABASE_PORT, SUPABASE_DATABASE, SUPABASE_USER, SUPABASE_PASSWORD
Discogs:

DISCOGS_TOKEN
Мониторинг:

CRONITOR_PING_SYNC, CRONITOR_PING_SPOTIFY_BACKFILL, CRONITOR_PING_DISCOGS
📊 Текущий статус (12 декабря 2026)

Метрика	Значение
Total scrobbles	501 551
with_year	378 347 (75.4%)
with_track_id	~2 700
MusicBrainz	✅ 21 376 пар
Deezer	✅ 10 660 пар
Discogs	🟡 ~11 900 пар (14 дней)
Spotify metadata	🟡 ~450 групп (40–60 дней)
Полный статус — в SUMMARY.md.

📄 Лицензия

PolyForm Noncommercial 1.0.0 — использование только в некоммерческих целях.