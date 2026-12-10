# 📋 Большое саммари проекта lastfm-sync

## 🎯 Как всё началось

**1 декабря 2026** — скрипт `sync_lastfm.py` перестал работать. Last.fm сделал метод `user.getRecentTracks` платным (только Last.fm Pro). Ваш ключ вернул `403 Pro Required`. Купить Pro из РФ невозможно (санкции на банки).

**Задача:** найти альтернативный источник прослушиваний, сохранить данные, не потерять историю.

---

## 🛤️ Путь миграции источника

| Вариант | Результат | Почему отказались |
|---|---|---|
| Last.fm API | ❌ 403 | Платно |
| `fmscrape` | ❌ Работала только 1-я страница | Не передаёт cookies при пагинации |
| HTML-скрапинг + BeautifulSoup | ✅ Работал, но хрупко | Anti-bot, cookies протухают |
| ListenBrainz | ⚠️ 504 | Наплыв мигрантов с Last.fm |
| **Spotify recently-played** | ✅ **Выбран** | Официальный, стабильный |

**Итоговая архитектура:**
```
Spotify (слушаете)
    ↓ cron-job.org каждый час
sync_lastfm.py → Supabase (public.scrobbles)
    ↓
sync_to_local_db.py → локальный PostgreSQL (lastfm)
```

---

## 🏗️ Что было сделано

### 1. Основной синк: Spotify → Supabase

**`sync_lastfm.py`** (322 строки):
- Источник: Spotify recently-played API
- Буфер `SYNC_BUFFER_MINUTES=360` (6 ч) — защита от пропусков
- Retry на 429/5xx с `Retry-After`
- Пагинация `before` для >50 треков
- **`propagate_known_metadata()`** — после каждой вставки копирует `track_id`/`isrc`/`album_type`/`release_year` из известных групп в NULL-строки (экономия 30-40% запросов Spotify)

**Поля в `scrobbles`:**
- `artist`, `album`, `track`, `play_date` — основные
- `release_year` — год альбома
- `track_id`, `album_id`, `primary_artist_id`, `isrc`, `album_type` — Spotify-метаданные

### 2. Backfill `release_year`

**MusicBrainz** (✅ завершён):
- 21 376 пар с годом
- `backfill_musicbrainz.py` — 1 запрос `/release/` на альбом (~1.05 с/альбом)
- 6 прогонов, заархивирован в `.github/workflows/archive/`

**Deezer** (✅ завершён):
- 10 660 пар с годом
- `backfill_deezer.py` — 2 запроса (`/search/album` + `/album/{id}`)
- 3 прогона, заархивирован

**Discogs** (🟡 в процессе):
- `backfill_discogs.py` — `q=artist album, type=master` с fallback
- `BATCH_SIZE=600`, `RATE_LIMIT=1.8` (33 req/min, 55% лимита)
- ~1 480 пар накоплено, ~7 дней до конца
- `Remaining=27` стабильно, 429 = 0

### 3. Backfill `track_id`/`isrc`/`album_type` (Spotify)

**`backfill_spotify_meta.py`** (финальная версия):
- **Группировка по `(artist, track)`** — 1 запрос на трек вместо N (экономия ×8 на популярных)
- **Стратегия 2026 → 2010** — от свежих к старым (hit rate 95-100% на свежих vs 25% на старых)
- `BATCH_SIZE=100`, `RATE_LIMIT=10` (6 req/min, в 10× ниже лимита)
- Multi-strategy: `artist:"X" track:"Y"` → `X Y` (bare)
- `unidecode` для кириллицы/CJK
- Retry на 429 с `ban_until` в state
- `COALESCE` при UPDATE — не перезаписывает найденное
- **Заполняет `release_year` бесплатно** (из того же ответа)

**Cron:** каждый час через cron-job.org → ~50 дней до конца

---

## 🚨 Ключевые сражения и уроки

### Spotify бан (7 декабря)

После **14 × 429 подряд** Spotify забанил на 24-48 часов. Восстановление:
- `check_cooldown.py` — проверить, снят ли бан
- Постепенное нарастание: `TEST_LIMIT=5 → 10 → 20 → 25`
- `TEST_DELAY=30 → 25` секунд
- **Правило:** при первом 429 — стоп, не долбить

### GitHub Actions cron дропает 75%

Наблюдали 6 из 7 запусков **пропущенными** ночью. Решение:
- **cron-job.org** — внешний планировщик, дёргает `workflow_dispatch` через API
- GitHub `schedule` убран из `sync.yml`
- `push` убран — нет авто-запусков

### IPv6 Supabase free tier

Direct подключение падало с локального Mac (`connection closed unexpectedly`). Решение:
- **Session Pooler** — `*.pooler.supabase.com`
- Пользователь `postgres.<project-ref>` (не `postgres`)

### Баги, которые нашли

| Баг | Симптом | Фикс |
|---|---|---|
| `_norm` без unidecode | Кириллица не матчилась в Spotify (4/25 vs 12/25) | `unidecode()` в `_norm` |
| `MAX(id)` вместо `MIN(id)` | Cursor зигзагом 0→500k→0 | `MIN(id) > cursor`, `ORDER BY MAX(id) DESC` |
| `config.py` удалён | Actions упали с `ModuleNotFoundError` | Вернули в репозиторий |
| `search_artifacts: ""` в dawidd6 | YAML error | Убрали параметр |
| `workflow_conclusion: "success,failure"` | Не находил артефакты | Явный `run_id` для MusicBrainz |
| `#` в zsh | `command not found: #` | Убрать комментарии из команд |
| Параллельность | 429 при одновременном local + Actions | Один канал на источник |
| `overwrite: true` | `Artifact already exists` | Добавили |

---

## 📊 Текущие цифры (9 декабря 2026)

| Метрика | Значение | % |
|---|---|---|
| **Total scrobbles** | 501 226 | 100% |
| **`with_year`** | 295 552 | **59%** |
| **`with_track_id`** | 2 507 | 0.5% |
| MusicBrainz пар | 21 376 | (включено) |
| Deezer пар | 10 660 | (включено) |
| Discogs пар | ~1 480 | (растёт) |
| Spotify групп | ~300 | (растёт) |

---

## 📅 Что в работе сейчас

| Процесс | Cron | BATCH | Скорость | ETA |
|---|---|---|---|---|
| **Discogs** | 1 час | 600 | ~350 пар/прогон | **~7 дней** |
| **Spotify** | 1 час | 100 | ~100 групп/прогон | **~50 дней** |
| **Sync Spotify → Supabase** | 2 часа | — | ~50 треков/прогон | постоянно |
| **Cron-job.org** | ✅ | — | — | работает |

---

## 🎯 Прогноз

### Через 7 дней (16 декабря)
- Discogs **завершён** → **~+20-25k строк** `release_year` → **~65%**
- Spotify ~16 800 групп → `track_id` ~**40 000** строк

### Через 30 дней (8 января)
- Spotify ~72 000 групп → `track_id` ~**180 000** строк
- `with_year` **~72%**

### Через 50 дней (28 января)
- Spotify **завершён** → **~250 000** строк с `track_id`
- `with_year` **~75%**

### Через 3 месяца (март 2027)
- Если ускорим до `BATCH=200` — **~25 дней** на Spotify
- MusicBrainz/Deezer track-search для оставшихся (опционально)

---

## 🔮 Что осталось (отложено)

1. **MusicBrainz track-search** — для пар, где в `album` лежит трек (Loop Junktion, редкие). Протестировать на 100 парах из **середины** очереди (не на нишевых).
2. **Deezer track-search** — аналогично.
3. **`spotify_cache.json`** — для not-found групп (экономия ~40% на второй половине Spotify backfill).
4. **`BATCH_SIZE=200`** для Spotify — после 2 недель стабильности (~25 дней).
5. **`BATCH_SIZE=800`** для Discogs — не надо, выигрыш 0.7 дня не оправдан.
6. **Удалить `scrobbles_unic`** из `sync_lastfm.py` — уже сделано (нет таблицы).
7. **Переход на локальный PostgreSQL как primary** — отложено.

---

## 🔑 Ключевые файлы

**`~/lastfm-sync/`** (git):
- `sync_lastfm.py` — Spotify → Supabase (с propagate)
- `backfill_discogs.py` — Discogs (в процессе)
- `backfill_spotify_meta.py` — Spotify metadata (в процессе)
- `config.py` — только `SUPABASE_CONFIG`
- `requirements.txt` — `requests`, `python-dotenv`, `psycopg2-binary`, `unidecode`
- `.github/workflows/sync.yml` — только `workflow_dispatch` (cron-job.org)
- `.github/workflows/backfill-discogs.yml` — `BATCH=600`, `timeout=40`
- `.github/workflows/backfill-spotify-meta.yml` — `BATCH=100`, `rate=10`
- `.github/workflows/archive/` — MusicBrainz, Deezer

**`~/lastfm_migration/`** (локально):
- `sync_to_local_db.py` — Supabase → локальный PostgreSQL
- `.venv/` — psycopg2, dotenv, tqdm, requests

---

## ⚙️ Команды (шпаргалка)

```bash
# Синк Spotify → Supabase (локально)
cd ~/lastfm-sync && source .venv/bin/activate
python sync_lastfm.py

# Синк Supabase → локальный PostgreSQL
cd ~/lastfm_migration && source .venv/bin/activate
python sync_to_local_db.py

# Проверка состояния
psql -d lastfm -c "SELECT COUNT(*), COUNT(release_year), COUNT(track_id) FROM scrobbles;"

# SQL в Supabase (Dashboard → SQL Editor)
SELECT COUNT(*) FILTER (WHERE release_year IS NOT NULL) AS with_year,
       COUNT(*) FILTER (WHERE track_id IS NOT NULL) AS with_track_id,
       COUNT(*) AS total
FROM public.scrobbles;
```
---

Применить SQL (n-пар)

Actions → последний Backfill Discogs Years → Artifacts → discogs-sql.zip → discogs_backfill_part_001.sql:

bash
cat ~/Downloads/discogs-sql/discogs_backfill_part_001.sql | pbcopy
Supabase → SQL Editor → New query → Run

---

## 💎 Уроки, которые стоит помнить

1. **API-зависимость — риск.** Last.fm закрыл API в один день. Spotify может тоже. ListenBrainz — fallback.
2. **Rate limit ≠ квота.** Spotify 30 req/30сек, но бан на часы. Discogs 60/мин — мягче. MusicBrainz 1/сек — строго.
3. **GitHub cron — best-effort.** 75% дропов. Внешний планировщик (cron-job.org) — единственное надёжное.
4. **Параллельность = 429.** Один канал на источник. Локально + Actions = двойной rate.
5. **`zsh` ≠ `bash`.** `#` не комментарий, `{a!r}` = brace expansion. Не пишите комментарии в командах.
6. **Группировка по `(artist, track)`** — экономия ×8 на популярных треках. Всегда проверяйте, что UPDATE бьёт по всем строкам группы.
7. **От свежих к старым** — hit rate ×3-4 (95% vs 25%). Если данные неоднородны — идите туда, где легче.
8. **`propagate_known_metadata`** — бесплатная экономия 30-40%. Копируйте из известного в NULL.
9. **Тестируйте на 20-25 перед полным прогоном.** Discogs track-search (Watchmen 1984 vs 1944) — false positive, заметили сразу.
10. **False positives хуже NULL.** 1984 вместо 1944 — вводит в заблуждение. NULL = «не знаем». Лучше оставить NULL.

---

## 🎉 Итог

**Из полностью сломанного скрипта** (403 от Last.fm) **получилась экосистема:**
- 4 источника backfill (`release_year`)
- 1 источник metadata (`track_id`/`isrc`/`album_type`)
- 3 workflow в Actions
- cron-job.org для надёжности
- Локальный PostgreSQL как зеркало
- 59% `with_year`, backfill идёт по расписанию

**Работает само.** Discogs ~7 дней, Spotify ~50 дней. Дальше — по желанию: MusicBrainz track-search, `spotify_cache`, ускорение.

Отличная работа! 🚀