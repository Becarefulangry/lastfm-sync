# 📚 Большое саммари проекта lastfm-sync

**Период:** 1–10 декабря 2026  
**Контекст:** миграция с Last.fm API (стал платным) на альтернативные источники + обогащение БД метаданными.

---

## 🎯 Исходная ситуация

**1 декабря 2026** Last.fm сделал метод `user.getRecentTracks` платным (Last.fm Pro). Скрипт `sync_lastfm.py` начал возвращать `403 Pro Required`. Купить Pro из РФ невозможно из-за санкций.

**Задача:** найти альтернативный источник, сохранить историю (500k+ скробблов), обогатить `release_year` и Spotify-метаданными.

---

## 🏗️ Итоговая архитектура

```
Spotify (слушаете)
    ↓ cron-job.org каждый час (надёжнее GitHub cron в 4×)
sync_lastfm.py
    ├── fetch recently-played (buffer 6ч)
    ├── вставка с ON CONFLICT DO NOTHING
    └── propagate_known_metadata() — копирует метаданные из известных групп
    ↓
Supabase (public.scrobbles — 501 295 строк)
    ├── backfill_discogs.py — cron 1ч, BATCH=600, RATE=1.8
    ├── backfill_spotify_meta.py — cron 1ч, BATCH=50, RATE=25
    ├── MusicBrainz — ✅ завершён (21 376 пар)
    ├── Deezer — ✅ завершён (10 660 пар)
    └── Spotify metadata — 🚫 бан до 11.12 13:07 МСК
    ↓
sync_to_local_db.py (по требованию)
    ↓
Локальный PostgreSQL (lastfm)
```

---

## 📊 Текущий статус (10 декабря)

| Метрика | Значение |
|---|---|
| `total` scrobbles | **501 295** |
| `with_year` | **332 925 (66.4%)** |
| `with_track_id` | ~2 700 (0.5%) |
| MusicBrainz | ✅ 21 376 пар |
| Deezer | ✅ 10 660 пар |
| Discogs | 🟡 ~11 000 пар накоплено, ~7 дней до конца |
| Spotify backfill | 🚫 бан до 11.12 13:07 МСК (consecutive=3, 24ч) |

---

## 🧠 БАНК ЗНАНИЙ: поведение сервисов

### 🎵 Spotify API

| Параметр | Значение |
|---|---|
| **Rate limit** | 30 req / 30 сек (sliding window) |
| **Recently-played лимит** | **50 треков ≈ 17 часов** — если cron молчит дольше, данные теряются безвозвратно |
| **Стратегия бана** | **Агрессивная**: burst после тишины → 429 → `Retry-After` (часы/дни). Повторные 429 при бане **продлевают** его |
| **Shared IP** | GitHub Actions runner'ы делят egress IP. Даже при 6 req/min можем ловить 429 из-за соседей |
| **Soft vs Hard ban** | Одиночные запросы (`1 req`) могут проходить (`HTTP 200`), но burst (`50 req`) → 429. **`check_cooldown.py` с 1 запросом не доказывает, что можно запускать backfill** |
| **429 recovery** | После 1× 429 — ~1 час. После 2× подряд — часы. После 3× — **24 часа минимум** |
| **`recently-played` endpoint** | Отдаёт `track.external_ids.isrc`, `album.release_date`, `album.album_type` — **бесплатные бонусы** |
| **`/tracks?ids=` batch** | До 50 треков за запрос, но `release_date` там нет (только на album) |
| **Audio Features** | Отключены для новых приложений с ноября 2024 |

**Ключевое правило:** `RATE_LIMIT ≥ 15 сек` (4 req/min) — безопасно на shared IP. `BATCH_SIZE ≤ 50` для старта после бана.

### 💿 Discogs API

| Параметр | Значение |
|---|---|
| **Rate limit** | 60 req / min (sliding window) |
| **`X-Discogs-RateLimit-Remaining`** | В **каждом** ответе — можно мониторить |
| **`track=` поиск** | **НЕ ищет по треклистам** — только по title релиза. Бесполезен для «Кино — Электричка» |
| **`q=` поиск** | General search — работает для кириллицы, но `artist=`+`release_title=` — только для латиницы |
| **`type=master` vs `type=release`** | Master = год **первого** релиза (правильно). Release = переиздания (нужен MIN) |
| **429 поведение** | Мягкое: `Retry-After 60 сек`, без эскалации |
| **Shared IP** | Не так чувствителен, как Spotify — `Remaining=27` стабильно при 33 req/min |
| **User-Agent** | Обязателен, без него — 403 |
| **False positives** | Watchmen 1984 (Billie Holiday) — Discogs нашёл сборник 1984, но трек You're My Thrill — 1944. **MIN(year) из master — лучший фильтр** |

**Оптимум:** `BATCH_SIZE=600`, `RATE_LIMIT=1.8`, `CHUNK=500` (для SQL-файлов). `Remaining ≥ 27` — безопасно.

### 🎼 MusicBrainz API

| Параметр | Значение |
|---|---|
| **Rate limit** | **1 req / сек** — строго (без токена), бан на IP |
| **User-Agent** | Обязателен с реальным email |
| **`/release/`** | Album-search: `query=artist:"X" release:"Y"` → `date` (год издания, не оригинала!) |
| **`/recording/`** | Track-search: `query=artist:"X" recording:"Y"` → `releases[].date` (**все** релизы трека) → **MIN** = год оригинала ✅ |
| **Качество** | Для нишевой/электронной музыки — покрытие ~25%. Для популярного — 60–80% |
| **`first-release-date`** | В `release-group` — год первого релиза. Точнее, чем `release.date` |
| **Транслитерация** | Отдаёт **нативное** название (кириллица, CJK) — `unidecode` нужен для матчинга |

**Урок:** MusicBrainz track-search (MIN releases[].date) — **самый точный** из всех источников для «оригинального года».

### 🎧 Deezer API

| Параметр | Значение |
|---|---|
| **Rate limit** | 10 req / сек (мягче Spotify) |
| **Ключ** | Не требуется для публичного поиска |
| **`/search/album`** | Возвращает **без** `release_date` — нужен 2-й запрос `/album/{id}` |
| **`/search/track`** | Не проверяли, но должен работать для track-search |
| **Покрытие** | ~15% для нишевого, хуже MusicBrainz |

**Урок:** Deezer 2 запроса на альбом, ~1.5 album/sec → ~4.5 часа на 21k пар. Приемлемо.

### 🗄️ Supabase

| Параметр | Значение |
|---|---|
| **IPv6 direct** | `db.<ref>.supabase.co` — рвётся с локального Mac (`connection closed unexpectedly`) |
| **Session Pooler** | `aws-0-<region>.pooler.supabase.com:5432`, user `postgres.<ref>` — работает и с локали, и с GHA |
| **SQL Editor** | **Молча обрезает** файлы > ~200 KB. `ERROR: 42P01: relation "The" does not exist` = признак обрезки |
| **SQL Editor лимит** | ~50 KB безопасно. `CHUNK=500` строк × ~50 байт = ~25 KB ✅ |
| **Free tier** | Пауза после 1 недели неактивности (не наша ситуация) |
| **`ON CONFLICT`** | `(artist, track, play_date)` — уже есть `idx_scrobbles_unique`, обеспечивает идемпотентность |

**Урок:** `CHUNK=500` для SQL-файлов. `sslmode='require'` обязателен.

### ⚙️ GitHub Actions

| Параметр | Значение |
|---|---|
| **Cron `schedule`** | **Дропает ~75%** запусков для частых cron (`*/2`, `0 *`) в «круглые» минуты (`:00`, `:30`). Best-effort, **не гарантирует** |
| **`workflow_dispatch`** | Надёжно — через cron-job.org |
| **Public repo** | **Бесплатные безлимитные** минуты Actions |
| **Private repo** | 2000 мин/мес на free tier — быстро кончается |
| **`timeout-minutes`** | Max 360 для хостед-раннеров. При `timed_out` conclusion = `failure`, но `upload-artifact` с `if: always()` **обычно** срабатывает |
| **`actions/cache`** | `restore-keys: prefix-` — берёт **самый свежий** кэш, **независимо от conclusion** предыдущего run'а. Работает надёжнее `dawidd6/action-download-artifact` |
| **`dawidd6/action-download-artifact`** | **Не подхватывает** артефакты из run'ов с conclusion `timed_out`/`failure` (только `success`). Нужен явный `run_id` |
| **`concurrency`** | `cancel-in-progress: false` — второй run **ждёт** первый (не отменяет) |
| **`permissions`** | `actions: read` нужен для `dawidd6`, `contents: read` для `checkout` |
| **`#` в zsh** | Не комментарий! `pip install tqdm # один раз` → pip получает пакеты `tqdm`, `#`, `один`, `раз` |
| **Brace expansion zsh** | `{a!r}` → пытается выполнить `rm` из history. Используйте `'одинарные кавычки'` для Python-команд с `{}` |

**Урок:** `workflow_dispatch` + cron-job.org = **100% надёжность**. `schedule` — только как fallback (который почти не работает).

### 🌐 cron-job.org

| Параметр | Значение |
|---|---|
| **Лимит** | 1 запрос/мин, 50/день (free) — нам хватает |
| **Формат ping** | `POST https://api.github.com/repos/<owner>/<repo>/actions/workflows/<file>.yml/dispatches` |
| **Headers** | `Authorization: Bearer <PAT>`, `Accept: application/vnd.github+json`, `X-GitHub-Api-Version: 2022-11-28` |
| **Body** | `{"ref":"main"}` + `Content-Type: application/json` |
| **Ответ** | `204 No Content` = успех |
| **PAT** | scope `workflow` (classic token). Работает для всех workflows в репо |

### 🏥 Cronitor (мониторинг)

| Параметр | Значение |
|---|---|
| **Free** | 5 мониторов, email alerts |
| **Ping URL** | `https://cronitor.link/ping/<TELEMETRY_KEY>/<monitor_name>?state=ok` или `state=fail` |
| **Dead man's switch** | Если нет пинга `period + grace` → alert (ловит **пропущенные** cron) |
| **Telemetry key** | Не «API key» для управления — именно **Telemetry** в Settings |
| **Freshness check** | В `sync.yml` — проверка `MAX(play_date)` старше 24ч → `/fail` → email |

**Альтернативы:** healthchecks.io (не пускает из-за украинского флага + VPN?), uptimekuma (self-hosted).

---

## 🐛 БАГИ, найденные по ходу (и как чинили)

| Баг | Симптом | Фикс |
|---|---|---|
| **`_norm` без `unidecode`** | Кириллица не матчится в Spotify → 4/25 hit rate вместо 12/25 | `unidecode()` внутри `_norm` |
| **`MAX(id)` вместо `MIN(id)` для cursor** | Cursor зигзагом 0→500k→0→500k | `HAVING MIN(id) > cursor`, `ORDER BY MIN(id)` (от свежих к старым: `ORDER BY MAX(id) DESC`, `HAVING MAX(id) < cursor`) |
| **`config.py` удалён из git** | `ModuleNotFoundError: No module named 'config'` в Actions | Вернуть в репозиторий (`import` нужен) |
| **`search_artifacts: ""` в `dawidd6`** | YAML error | Убрать параметр |
| **`workflow_conclusion: "success,failure"`** | Не находит артефакты | Явный `run_id` |
| **`#` в zsh** | `pip install tqdm # один раз` → ошибка | Убрать комментарии |
| **Параллельность local + Actions** | 429 за 5 минут | **Один канал на источник** — правило |
| **`overwrite: true` в upload-artifact** | `Artifact already exists` | Добавить параметр |
| **`sql_escape` не обрабатывал Unicode-кавычки** | `ERROR: 42P01: relation "The"` | `'\u2018'` и `'\u2019'` → `''`, `'\u00a0'` → `' '` |
| **Supabase SQL Editor обрезает > 200 KB** | Та же `42P01` | `CHUNK=500` (~25 KB на файл) |
| **`re.subn(pattern, repl, ...)` с `\u` в repl** | `re.error: bad escape \u` | `re.subn(pattern, lambda m: repl, ...)` — lambda обходит парсинг |
| **Spotify backoff ставил 24ч** по `consecutive>=3` даже при `Retry-After=4.5ч` | Чрезмерное ожидание | `_compute_backoff_seconds` → `max(Retry-After, 30мин/2ч/24ч)` с потолком 24ч |

---

## 🏆 Принципы, которые сработали

### 1. Группировка по `(artist, track)` — **×8 экономия**
304k строк = ~70–120k уникальных групп. 1 запрос на группу, `UPDATE WHERE artist=X AND track=Y` бьёт по всем строкам. **Популярный трек: 1 запрос вместо 50.**

### 2. `propagate_known_metadata` — **бесплатная экономия 30–40%**
После каждой вставки — `UPDATE` из известных групп в NULL-строки. Новые скробблы популярных треков **сразу получают** метаданные, не попадая в `fetch_batch` Spotify.

### 3. Стратегия «от свежих к старым» — **hit rate ×3–4**
2026 → 2010: свежие треки (99% в Spotify) сначала → быстрое заполнение → потом нишевое. Для Discogs **наоборот** (винил 60–90-х лучше покрыт).

### 4. Один канал на источник
Параллельные запросы (local + Actions) = двойной rate = 429. **Всегда один**.

### 5. Exponential backoff + `ban_until` в state
При 429: 1× → 30 мин, 2× → 2ч, 3× → 24ч (или `Retry-After` Spotify). **Скрипт сам себя блокирует**, не долбит.

### 6. Кэш not-found (отложено, но критично для второй половины)
40% пар не находятся никогда. Без кэша — повторный запрос каждый час. С кэшем — **×2 быстрее**.

---

## 📋 Чеклисты на будущее

### Перед запуском нового backfill-скрипта
1. Тест на **20–50 записях** с полным логированием
2. Сравнить hit rate и **качество** (false positives хуже NULL!)
3. Проверить rate limit в headers (`X-Discogs-...`, `Retry-After`)
4. **Не запускать параллельно** с другим скриптом того же API
5. Идти **от лёгкого к сложному** (свежие / популярные сначала)

### При 429
1. **Немедленно остановить** (не долбить!)
2. Проверить `Retry-After` в заголовке
3. Установить `ban_until` в state
4. Прозвон через `Retry-After + 30 мин` **1 запросом**
5. Если OK → запуск с **уменьшенным** `BATCH_SIZE` и **увеличенным** `RATE_LIMIT`
6. Не форсировать — повторный 429 = +24ч

### При ошибке Supabase SQL
1. `42P01 relation "X" does not exist` → **обрезка файла** (не синтаксис!)
2. Разбить на файлы ≤ 500 строк
3. Применить по одному

### При `ModuleNotFoundError` в Actions
1. Проверить `git ls-files | grep <модуль>` — есть ли в репо
2. Если нет — вернуть (`git add` + `commit` + `push`)
3. Если есть — проверить `pip install` в workflow

---

## 📁 Структура репозитория

**`~/lastfm-sync/`** (GitHub, public):

```
sync_lastfm.py                    # Spotify → Supabase, propagate_known_metadata
backfill_discogs.py               # Discogs backfill (cron 1ч, BATCH=600)
backfill_spotify_meta.py          # Spotify metadata (cron 1ч, BATCH=50, бане)
config.py                         # только SUPABASE_CONFIG (не удалять!)
check_freshness.py                # Cronitor freshness check
requirements.txt                  # requests, python-dotenv, psycopg2-binary, unidecode
.gitignore                        # .env, *.bak_*, verification-скрипты, check_spotify_cooldown.py
SUMMARY.md                        # этот файл (или его версия)

.github/workflows/
├── sync.yml                      # только workflow_dispatch (через cron-job.org)
├── backfill-discogs.yml          # BATCH=600, timeout=40, Cronitor ping
├── backfill-spotify-meta.yml     # BATCH=50, RATE=25, timeout=50
└── archive/
    ├── backfill-musicbrainz.yml  # завершён
    └── backfill-deezer.yml       # завершён
```

**`~/lastfm_migration/`** (локально):
```
sync_to_local_db.py               # Supabase → PostgreSQL
.venv/                            # psycopg2, dotenv, tqdm, requests
```

---

## 🎯 Что осталось

| Задача | Приоритет | Время |
|---|---|---|
| **11.12 13:30 МСК** — прозвон Spotify + ручной backfill | 🔥 | 5 мин |
| После успеха — cron-job.org Spotify Enable | 🔥 | 1 мин |
| Discogs — ждать ~7 дней до завершения | 🟡 | автоматически |
| `spotify_cache.json` — not-found кэш (×2 скорость) | 🟡 | 2–3 часа |
| `release_year_source` колонка (аудит) | 🟢 | 1 час |
| Spotify Privacy export (страховка) | 🟢 | 30 сек + 5–30 дней ожидания |
| MusicBrainz track-search (после Discogs) | 🟢 | 3–4 часа + 2 прогона |
| `BATCH_SIZE=75` для Spotify (после 2–3 чистых) | 🟢 | 1 мин |
| `BATCH_SIZE=100` (после недели стабильности) | 🟢 | 1 мин |

---

## 💎 Итог

**Из полностью сломанного скрипта** (403 от Last.fm) получилась **экосистема**:
- 4 источника backfill (`release_year`): MusicBrainz, Deezer, Discogs, Spotify
- 1 источник metadata: Spotify (`track_id`, `isrc`, `album_type`)
- 66.4% `with_year` (было 54%)
- 3 активных workflow + 2 архивных
- Внешний cron (cron-job.org) + мониторинг (Cronitor)
- Пропагация метаданных (экономит 30–40% запросов)

**Работает само.** Discogs — ~7 дней. Spotify — после завтрашнего бана, потом ~100 дней (BATCH=50) или ~50 (BATCH=100).

**Главный урок:** скорость **не главное**. «Тихие дыры» в данных (пропущенный cron, не найденный год, false positive) — вот реальный риск. Мониторинг, кэш not-found, `ban_until`, `propagate_known_metadata` — всё это **дешевле**, чем «быстро, но с потерями».

**Ключевая фраза:** «Один канал на источник. Прозвон перед запуском. Тест на 20 перед полным. False positive хуже NULL.»

wc -l ~/lastfm-sync/README.md

text

## 📚 Шаг 2. `SUMMARY.md` — банк знаний

```bash
cat > ~/lastfm-sync/SUMMARY.md <<'MDEOF'
# SUMMARY — lastfm-sync

> Большой банк знаний проекта. О поведении сервисов, багах, принципах.  
> Для быстрого старта — [README.md](README.md).  
> Для хронологии — [CHANGELOG.md](CHANGELOG.md).

**Актуально на:** 12 декабря 2026

---

## 📊 Быстрый статус

| Метрика | Значение |
|---|---|
| `total_rows` scrobbles | 501 551 |
| `rows_with_year` | 378 347 (75.4%) |
| `rows_without_year` | 123 204 |
| `albums_without_year` | 86 750 |
| `with_track_id` | ~2 700 (0.5%) |
| MusicBrainz | ✅ 21 376 пар |
| Deezer | ✅ 10 660 пар |
| Discogs | 🟡 ~11 900 пар, ~14 дней |
| Spotify metadata | 🟡 ~450 групп, ~40–60 дней |

---

## 🎯 Исходная ситуация

**1 декабря 2026** Last.fm сделал метод `user.getRecentTracks` платным (Last.fm Pro). Скрипт `sync_lastfm.py` начал возвращать `403 Pro Required`. Купить Pro из РФ невозможно из-за санкций.

**Задача:** найти альтернативный источник, сохранить историю (500k+ скробблов), обогатить `release_year` и Spotify-метаданными.

---

## 🧠 БАНК ЗНАНИЙ: поведение сервисов

### Spotify API

| Параметр | Значение |
|---|---|
| **Rate limit** | 30 req / 30 сек (sliding window) |
| **Recently-played лимит** | **50 треков ≈ 17 часов** — если cron молчит дольше, данные теряются навсегда |
| **Стратегия бана** | Агрессивная: burst после тишины → 429 → `Retry-After` (часы/дни). Повторные 429 при бане **продлевают** его |
| **Soft vs Hard ban** | Одиночные запросы могут проходить (`HTTP 200`), но burst → 429. **`check_spotify_cooldown.py` с 1 запросом не доказывает, что можно запускать backfill** |
| **429 recovery** | После 1× 429 — ~1 час; после 2× подряд — часы; после 3× — **24 часа минимум** |
| **Shared IP** | GitHub Actions runner'ы делят egress IP. Даже при 6 req/min можем ловить 429 из-за соседей |
| **`recently-played`** | Отдаёт `track.external_ids.isrc`, `album.release_date`, `album.album_type` — бесплатные бонусы |
| **`/search`** | Multi-strategy: `artist:"X" track:"Y"` → `X Y` (bare). Обязательно `unidecode` для кириллицы |
| **Audio Features** | Отключены для новых приложений с ноября 2024 |
| **Personal Tier** | До 5 users, ~500 req/day soft limit. Хватает |

**Правило:** `RATE_LIMIT ≥ 15 сек` (4 req/min) безопасно на shared IP. `BATCH_SIZE ≤ 50` для старта после бана.

### Discogs API

| Параметр | Значение |
|---|---|
| **Rate limit** | 60 req / min |
| **`X-Discogs-RateLimit-Remaining`** | В каждом ответе — можно мониторить |
| **`track=` поиск** | **НЕ ищет по треклистам** — только по title релиза. Бесполезен |
| **`q=` поиск** | General search — работает для кириллицы. `artist=`+`release_title=` — только для латиницы |
| **`type=master`** | Год **первого** релиза (правильно) |
| **`type=release`** | Переиздания (нужен MIN) |
| **429 поведение** | Мягкое: `Retry-After 60 сек`, без эскалации |
| **Shared IP** | Не так чувствителен как Spotify — `Remaining=27` стабильно при 33 req/min |
| **User-Agent** | Обязателен, без него — 403 |
| **False positives** | Watchmen 1984 (Billie Holiday) — Discogs нашёл сборник 1984, но трек You're My Thrill — 1944 |

**Оптимум:** `BATCH_SIZE=600`, `RATE_LIMIT=1.8`, `CHUNK=500` для SQL. `Remaining ≥ 27` — безопасно.

### MusicBrainz API

| Параметр | Значение |
|---|---|
| **Rate limit** | **1 req/сек** — строго, бан на IP |
| **User-Agent** | Обязателен с реальным email |
| **`/release/`** | Album-search: `query=artist:"X" release:"Y"` → `date` (год издания) |
| **`/recording/`** | Track-search: `query=artist:"X" recording:"Y"` → `releases[].date` (**все** релизы) → **MIN = год оригинала** ✅ |
| **Покрытие** | Нишевое ~25%, популярное 60–80% |
| **`first-release-date`** | В `release-group` — год первого релиза. Точнее `release.date` |
| **Транслитерация** | Отдаёт нативное название — `unidecode` для матчинга |

**MusicBrainz track-search (MIN releases[].date) — самый точный** из всех источников для «оригинального года».

### Deezer API

| Параметр | Значение |
|---|---|
| **Rate limit** | 10 req/сек (мягче Spotify) |
| **Ключ** | Не требуется |
| **`/search/album`** | Возвращает **без** `release_date` — нужен 2-й запрос `/album/{id}` |
| **`/search/track`** | Не проверяли, но должен работать |
| **Покрытие** | ~15% для нишевого, хуже MusicBrainz |

### Supabase

| Параметр | Значение |
|---|---|
| **IPv6 direct** | `db.<ref>.supabase.co` — рвётся с локального Mac |
| **Session Pooler** | `aws-0-<region>.pooler.supabase.com:5432`, user `postgres.<ref>` — работает |
| **SQL Editor** | **Молча обрезает** файлы > ~200 KB (`ERROR: 42P01: relation "The" does not exist`) |
| **SQL Editor лимит** | ~50 KB безопасно. `CHUNK=500` строк ≈ 25 KB ✅ |
| **`ON CONFLICT`** | `(artist, track, play_date)` — уже есть `idx_scrobbles_unique` |

### GitHub Actions

| Параметр | Значение |
|---|---|
| **Cron `schedule`** | **Дропает ~75%** для частых cron в `:00`/`:30`. Best-effort |
| **`workflow_dispatch`** | Надёжно — через cron-job.org |
| **Public repo** | Бесплатные безлимитные минуты |
| **`timeout-minutes`** | Max 360. При `timed_out` conclusion = `failure`, но `upload-artifact` с `if: always()` срабатывает |
| **`actions/cache`** | `restore-keys: prefix-` — берёт **самый свежий** кэш, **независимо от conclusion** предыдущего run'а. Надёжнее `dawidd6` |
| **`dawidd6/action-download-artifact`** | **НЕ** подхватывает артефакты из run'ов с `timed_out`/`failure` (только `success`). Нужен явный `run_id` |
| **`concurrency`** | `cancel-in-progress: false` — второй run **ждёт** (не отменяет) |
| **`#` в zsh** | Не комментарий! `pip install tqdm # один раз` → pip получает пакеты `#`, `один`, `раз` |
| **Brace expansion zsh** | `{a!r}` → пытается выполнить `rm` из history. Используйте `'одинарные кавычки'` |

### cron-job.org

| Параметр | Значение |
|---|---|
| **Лимит** | 1 req/мин, 50/день (free) — нам хватает |
| **Формат** | `POST https://api.github.com/repos/<owner>/<repo>/actions/workflows/<file>.yml/dispatches` |
| **Headers** | `Authorization: Bearer <PAT>`, `Accept: application/vnd.github+json`, `X-GitHub-Api-Version: 2022-11-28` |
| **Body** | `{"ref":"main"}` + `Content-Type: application/json` |
| **Ответ** | `204 No Content` = успех |
| **PAT** | Scope `workflow` (classic token) |

### Cronitor (мониторинг)

| Параметр | Значение |
|---|---|
| **Free** | 5 мониторов, email alerts |
| **Ping URL** | `https://cronitor.link/ping/<TELEMETRY_KEY>/<monitor>?state=ok` или `state=fail` |
| **Dead man's switch** | Если нет пинга `period + grace` → alert (ловит **пропущенные** cron) |
| **Telemetry key** | Именно **Telemetry** в Settings, не API key |
| **Freshness check** | В `sync.yml` — `MAX(play_date)` > 24ч → `/fail` → email |

---

## 🐛 БАГИ, найденные по ходу

| Баг | Симптом | Фикс |
|---|---|---|
| `_norm` без `unidecode` | Кириллица не матчится в Spotify → 4/25 hit rate вместо 12/25 | `unidecode()` внутри `_norm` |
| `MAX(id)` вместо `MIN(id)` для cursor | Cursor зигзагом 0→500k→0 | `HAVING MIN(id) > cursor`, `ORDER BY MIN(id)` |
| `config.py` удалён из git | `ModuleNotFoundError` в Actions | Вернуть в репозиторий |
| `search_artifacts: ""` в `dawidd6` | YAML error | Убрать параметр |
| `workflow_conclusion: "success,failure"` | Не находит артефакты | Явный `run_id` |
| `#` в zsh | `pip install tqdm # один раз` → ошибка | Убрать комментарии |
| Параллельность local + Actions | 429 за 5 минут | **Один канал на источник** |
| `overwrite: true` в `upload-artifact` | `Artifact already exists` | Добавить параметр |
| `sql_escape` не обрабатывал Unicode-кавычки | `ERROR: 42P01: relation "The"` | `'\u2018'` и `'\u2019'` → `''`, `'\u00a0'` → `' '` |
| Supabase SQL Editor обрезает > 200 KB | Та же `42P01` | `CHUNK=500` |
| `re.subn(pattern, repl)` с `\u` в repl | `re.error: bad escape \u` | `re.subn(pattern, lambda m: repl, ...)` — lambda обходит парсинг |
| Spotify backoff ставил 24ч по `consecutive>=3` | Чрезмерное ожидание | `_compute_backoff_seconds` → `max(Retry-After, 30мин/2ч/24ч)` с потолком 24ч |
| Discogs `per-pair UPDATE` в reconcile | 9157 пар × 60 сек = 40 мин, timeout | **Batch UPDATE** (`execute_values` + hash join): 500 пар / 1-2 сек |
| Spotify backfill cursor зигзагом | `last_id=481824` после первого run'а | `MAX(id)` логика — `ORDER BY MAX(id) DESC`, `HAVING MAX(id) < cursor` |
| `total_processed` в логах | Сбивает с толку (это `len(cache)`) | Переименовано в `cache_size` |

---

## 🏆 Принципы, которые сработали

1. **Группировка по `(artist, track)` — ×8 экономия.** 304k строк = ~70–120k уникальных групп. 1 запрос на группу, `UPDATE WHERE artist=X AND track=Y` бьёт по всем строкам.

2. **`propagate_known_metadata` — бесплатная экономия 30–40%.** После каждой вставки — `UPDATE` из известных групп в NULL-строки. Новые скробблы популярных треков сразу получают метаданные.

3. **Стратегия «от свежих к старым» — hit rate ×3–4.** 2026 → 2010: свежие треки (99% в Spotify) сначала → быстрое заполнение → потом нишевое. Для Discogs **наоборот** (винил 60–90-х лучше покрыт).

4. **Один канал на источник.** Параллельные запросы = двойной rate = 429. Всегда один.

5. **Exponential backoff + `ban_until` в state.** При 429: 1× → 30 мин, 2× → 2ч, 3× → 24ч. Скрипт сам себя блокирует, не долбит.

6. **Batch UPDATE вместо per-pair.** `execute_values` (500 пар) + hash join. ~1-2 сек вместо 60 сек. Критично для reconcile.

7. **`actions/cache` вместо `dawidd6`.** `restore-keys` работает независимо от conclusion.

8. **Прозвон перед запуском.** `check_spotify_cooldown.py` (1 запрос) — перед полным backfill (50 запросов).

9. **Тест на 20–50 перед полным.** False positives хуже NULL. Watchmen 1984 vs 1944 — заметили сразу.

10. **Не удалять `year=None` из cache.** Потеряем информацию «уже проверено». Лучше оставить.

---

## 📋 Чеклисты

### Перед запуском нового backfill-скрипта
- [ ] Тест на 20–50 записях с полным логированием
- [ ] Сравнить hit rate и **качество** (false positives хуже NULL!)
- [ ] Проверить rate limit в headers (`X-Discogs-...`, `Retry-After`)
- [ ] **Не запускать параллельно** с другим скриптом того же API
- [ ] Идти **от лёгкого к сложному** (свежие / популярные сначала)

### При 429
- [ ] **Немедленно остановить** (не долбить!)
- [ ] Проверить `Retry-After` в заголовке
- [ ] Установить `ban_until` в state
- [ ] Прозвон через `Retry-After + 30 мин` **1 запросом**
- [ ] Если OK → запуск с **уменьшенным** `BATCH_SIZE` и **увеличенным** `RATE_LIMIT`
- [ ] Не форсировать — повторный 429 = +24ч

### При ошибке Supabase SQL
- [ ] `42P01 relation "X" does not exist` → **обрезка файла** (не синтаксис!)
- [ ] Разбить на файлы ≤ 500 строк
- [ ] Применить по одному

### При `ModuleNotFoundError` в Actions
- [ ] Проверить `git ls-files | grep <модуль>` — есть ли в репо
- [ ] Если нет — вернуть (`git add` + `commit` + `push`)
- [ ] Если есть — проверить `pip install` в workflow

---

## 📁 Структура

**`~/lastfm-sync/`** (GitHub, public):
sync_lastfm.py # Spotify → Supabase + propagate_known_metadata
backfill_discogs.py # Discogs q-based search (cron 1ч, BATCH=600)
backfill_spotify_meta.py # Spotify search (cron 1ч, BATCH=50)
config.py # только SUPABASE_CONFIG (не удалять!)
check_freshness.py # Cronitor freshness check
spotify_auth.py # OAuth (одноразово)
check_spotify_cooldown.py # 1 запрос для проверки бана
requirements.txt # requests, python-dotenv, psycopg2-binary, unidecode
README.md # этот overview
SUMMARY.md # этот файл
CHANGELOG.md # хронология
LICENSE # PolyForm Noncommercial 1.0.0
.gitignore # .env, .bak_, .spotify_cache*, state/cache json

.github/workflows/
├── sync.yml # только workflow_dispatch (cron-job.org)
├── backfill-discogs.yml # BATCH=600, timeout=40, Cronitor ping
├── backfill-spotify-meta.yml # BATCH=50, RATE=25, timeout=50 (app #2)
└── archive/
├── backfill-musicbrainz.yml
└── backfill-deezer.yml

text

**`~/lastfm_migration/`** (локально):
sync_to_local_db.py # Supabase → PostgreSQL
.venv/ # psycopg2, dotenv, tqdm, requests

text

---

## 💡 БАНК ИДЕЙ (todo, приоритизировано)

### ✅ Уже сделано

| Идея | Где |
|---|---|
| Мониторинг (Cronitor) | 3 монитора + freshness check |
| Уникальный индекс `(artist, track, play_date)` | `idx_scrobbles_unique` (был изначально) |
| `propagate_known_metadata` | `sync_lastfm.py` |
| Batch UPDATE Discogs | `apply_years_batch` |
| Отдельный app #2 для backfill | `grab_my_play` (свой rate limit) |
| Группировка по `(artist, track)` | Spotify backfill (×8) |
| Стратегия «свежие → старые» | Spotify backfill (hit ×3–4) |
| `sql_escape` Unicode | U+2018/U+2019/U+00A0 |
| Exponential backoff (`_compute_backoff_seconds`) | Spotify |
| `concurrency` в workflows | Sync + backfill |

### 🔴 Активные задачи

| Приоритет | Задача | Время | Что даёт |
|---|---|---|---|
| 🔥 Сейчас | **`spotify_cache.json`** (not-found) | 2–3 часа | ×1.5 скорость Spotify backfill (40% пар не находятся) |
| 🟡 Скоро | **`BATCH_SIZE=75`** для Spotify (после 2–3 чистых) | 1 мин | ~30 дней вместо 40–60 |
| 🟡 Скоро | **`BATCH_SIZE=100`** (после недели стабильности) | 1 мин | ~20 дней |
| 🟡 Скоро | **Spotify Privacy export** | 30 сек + ждать | Страховка: полная история JSON |

### 🔴 Отложенные (не забыть!)

| Приоритет | Задача | Время |
|---|---|---|
| 🟢 Высокий | **2 pass MusicBrainz track-search** — `/recording/` MIN `releases[].date` для пар, где `album` = трек (Loop Junktion, редкие) | 3–4 часа + 2 прогона |
| 🟢 Высокий | **2 pass Deezer track-search** — `/search/track` для тех же пар | 2 часа |
| 🟢 Средний | **`release_year_source`** колонка — аудит (`musicbrainz`/`deezer`/`discogs`/`spotify`) | 1 час |
| 🟢 Средний | **ISRC batch** — `/tracks?ids=` ×50 для 2–5% где `isrc=NULL` | 1 час |
| 🟢 Низкий | **Локальный PostgreSQL как primary** | дни |
| 🟢 Низкий | **Third pass** через все источники (после второго) | по результатам |
| ❌ Отменено | Discogs track-search (`track=` не ищет по треклистам) | — |
| ❌ Отказались | Выравнивание старых `artist` (`"Ganavya, Bill Frisell"` → `"Ganavya"`) | может сломать UNIQUE |
| ❌ Отказались | Удаление `year=None` из cache | потеряем «уже проверено» |

---

## 📅 План на ближайшее время

**Сейчас (12 дек):**
1. ✅ Spotify #13 — успех, app #2 работает
2. ✅ Discogs #98 — batch UPDATE работает
3. ⏳ Включить cron-job.org Spotify (сделано)
4. 📝 README + SUMMARY + CHANGELOG (этот файл)

**На неделе:**
5. 🟡 `spotify_cache.json` — ×1.5 скорость
6. 🟡 `BATCH_SIZE=75` для Spotify (после 2–3 чистых)
7. 🟢 Spotify Privacy export (отправить запрос)

**Через ~14 дней (когда Discogs завершится):**
8. 🟢 **2 pass MusicBrainz track-search** — для пар без года
9. 🟢 **2 pass Deezer track-search** — fallback

**Когда-нибудь:**
10. 🟢 `release_year_source` колонка
11. 🟢 Локальный PostgreSQL как primary