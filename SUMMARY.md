# SUMMARY — lastfm-sync

> Банк знаний проекта: статус, архитектура, поведение внешних API, баги, чеклисты и план.
> Быстрый старт: [README.md](README.md). Хронология: [CHANGELOG.md](CHANGELOG.md).

**Актуально на:** 14 декабря 2026
**Репозиторий:** `github.com/Becarefulangry/lastfm-sync` (публичный, лицензия PolyForm Noncommercial 1.0.0)

---

## Оглавление

1. Контекст и цель
2. Статус на 14 декабря
3. Архитектура
4. Структура репозитория и секреты
5. Банк знаний по сервисам
6. Принципы, которые сработали
7. Баги и их исправления
8. Чеклисты
9. Spotify backfill: темп, гипотезы, варианты ускорения
10. Второй проход по годам
11. Банк идей и план
12. Хронология
13. Проверка состояния в новом чате

---

## 1. Контекст и цель

1 декабря 2026 Last.fm сделал метод `user.getRecentTracks` платным (Last.fm Pro). Скрипт `sync_lastfm.py` начал получать ответ `403 Pro Required`. Оформить подписку не удалось, поэтому источник новых прослушиваний заменили на Spotify recently-played.

Задачи проекта:

- сохранять новые прослушивания в Supabase (`public.scrobbles`);
- сохранить и обогатить историю (около 500 тыс. строк);
- заполнить `release_year` (год оригинального релиза);
- заполнить Spotify-метаданные: `track_id`, `isrc`, `album_type`, `album_id`, `primary_artist_id`;
- вести локальную копию в PostgreSQL.

Итоговая цель по `track_id`: максимально близко к 100% строк. Для `release_year` цель та же, но часть редких релизов не найдёт ни один источник.

---

## 2. Статус на 14 декабря

### 2.1 Состояние базы

| Метрика | Значение | Доля |
|---|---|---|
| `total_rows` | 501 835 | 100% |
| `rows_with_year` | 403 371 | 80,4% |
| `rows_without_year` | 98 464 | 19,6% |
| `rows_with_track_id` | 8 074 | 1,6% |
| `rows_with_isrc` | 8 074 | 1,6% |
| `rows_with_album_type` | 8 074 | 1,6% |
| `rows_with_album_id` | 8 074 | 1,6% |
| `rows_with_primary_artist_id` | 8 074 | 1,6% |
| `total_albums` (distinct artist + album) | 86 952 | — |
| `albums_without_year` | 41 281 | 47,5% |

Пять Spotify-полей заполняются всегда вместе. Их источники: `backfill_spotify_meta.py` и (для новых прослушиваний) `sync_lastfm.py` вместе с `propagate_known_metadata`.

### 2.2 Динамика `with_year`

| Дата | `with_year` | Доля | Событие |
|---|---|---|---|
| 10 декабря | 332 925 | 66,4% | Discogs в процессе |
| 12 декабря | 378 347 | 75,4% | Discogs, около 11 900 пар |
| 14 декабря | 403 371 | 80,4% | Discogs завершён |

Прирост от Discogs между 12 и 14 декабря: около 25 тыс. строк.

### 2.3 Источники

| Источник | Статус | Результат |
|---|---|---|
| MusicBrainz, album-search | Завершён, в `archive/` | 21 376 пар с годом (6 прогонов) |
| Deezer, album-search | Завершён, в `archive/` | 10 660 пар с годом |
| Discogs | Завершён, workflow в `archive/`, cron в cron-job.org остановлен | 58 069 пар проверено, 16 912 с годом (29%), около 41 157 без года |
| Spotify metadata | Работает | `BATCH=25`, `RATE=30`, 8 074 строки с `track_id` |
| MusicBrainz, track-search | Запланирован | Скрипт `backfill_track_musicbrainz.py` написан ранее, не доведён |
| Deezer, track-search | Резерв | Не проверялся |

Завершение Discogs:

- Прогон №142 вывел «Больше нет пар без release_year», `last_id=0`.
- Прогоны №143–147 пустые: все 600 пар уже в кэше. Это правильное поведение.
- Токен `DISCOGS_TOKEN` оставлен, он пригодится для второго прохода.
- В среднем на хвосте вышло около 0,43 строки на пару.

### 2.4 Spotify backfill: текущий режим

| Параметр | Значение |
|---|---|
| `SPOTIFY_BATCH_SIZE` | 25 |
| `SPOTIFY_RATE_LIMIT` | 30,0 с |
| `USE_BROWSER_HEADERS` | 0 |
| `timeout-minutes` | 50 |
| Запуск | cron-job.org, раз в час (24 прогона в сутки) |
| Направление курсора | от 999 999 999 вниз, от свежих записей к старым |
| Ошибки 429 | Нет почти сутки, прогоны 24 из 24 чистые |

Примеры прогонов:

| Прогон | Дата | Курсор | Запросы | Найдено | Строк обновлено |
|---|---|---|---|---|---|
| №33 | 13.12 | 499657 → 499625 | 25 | 25 из 25 | 245 (около 10 на группу) |
| №53 | 14.12 | 499118 → 499093 | 25 | 25 из 25 | 25 (около 1 на группу) |

Итог по темпу: за двое суток `track_id` вырос с 0 до 8 074 строк. Дальше темп снижается (см. раздел 9).

### 2.5 Незавершённое

- 41 281 пар без года, нужен второй проход.
- `track_id` у 1,6% строк, главная незакрытая задача.
- Not-found кэш реализован, но пока не проявил эффект (4 записи, `Excluded=0`).
- Колонка `release_year_source` не создана.
- Экспорт Spotify Privacy не запрошен (если ещё не отправлен).

---

## 3. Архитектура

```
Spotify (прослушивание)
    ↓  cron-job.org, раз в час, workflow_dispatch
sync_lastfm.py
    ├── fetch recently-played (буфер 6 ч)
    ├── вставка ON CONFLICT DO NOTHING
    └── propagate_known_metadata(): копирование метаданных из известных групп
    ↓
Supabase: public.scrobbles
    ↑ backfill_spotify_meta.py  (track_id, isrc, album_type, release_year только для NULL)
    ↑ backfill-скрипты года     (Discogs, MusicBrainz, Deezer: завершены)
    ↓
sync_to_local_db.py (по требованию)
    ↓
Локальный PostgreSQL (lastfm)
```

### 3.1 Основные решения

- **Внешний cron.** Встроенный `schedule` в GitHub Actions пропускает около 75% запусков. Запуск идёт через `workflow_dispatch` из cron-job.org, надёжность близка к 100%.
- **Два Spotify-приложения.** Приложение №1 для sync, приложение №2 для backfill. У каждого свой rate limit и свои секреты.
- **Идемпотентность.** Уникальный индекс `idx_scrobbles_unique` по `(artist, track, play_date)` и `ON CONFLICT DO NOTHING`.
- **Группировка.** Backfill работает по парам `(artist, track)`: один запрос и один UPDATE на все строки группы.
- **Состояние между прогонами.** `actions/cache` с `restore-keys`. Кэш хранит курсор, найденные и ненайденные группы, `ban_until`.
- **Мониторинг.** Cronitor (3 монитора) и проверка свежести: если `MAX(play_date)` старше 24 часов, шлётся `/fail` и приходит письмо.

### 3.2 Сводка по рабочим процессам

| Workflow | Триггер | Назначение |
|---|---|---|
| `sync.yml` | `workflow_dispatch`, cron-job.org | Новые прослушивания, propagate, freshness check |
| `backfill-spotify-meta.yml` | `workflow_dispatch`, cron-job.org | Spotify-метаданные для старых строк |
| `archive/backfill-discogs.yml` | отключён | Завершён |
| `archive/backfill-musicbrainz.yml` | отключён | Завершён |
| `archive/backfill-deezer.yml` | отключён | Завершён |

---

## 4. Структура репозитория и секреты

### 4.1 `~/lastfm-sync/` (GitHub, публичный)

| Файл | Назначение |
|---|---|
| `sync_lastfm.py` | Spotify recently-played → Supabase, `propagate_known_metadata` |
| `backfill_spotify_meta.py` | Spotify search → `track_id`, `isrc`, `album_type`, год; режим `USE_BROWSER_HEADERS=0/1`; кэш not-found |
| `backfill_discogs.py` | Discogs backfill (завершён, остался в корне) |
| `config.py` | Только `SUPABASE_CONFIG`. Не удалять: без него `ModuleNotFoundError` в Actions |
| `check_freshness.py` | Проверка свежести данных для Cronitor |
| `check_spotify_cooldown.py` | Одиночный запрос для «прозвона» (в `.gitignore`) |
| `spotify_auth.py` | OAuth, одноразово |
| `requirements.txt` | `requests`, `python-dotenv>=1.0.0`, `psycopg2-binary`, `unidecode` |
| `README.md`, `SUMMARY.md`, `CHANGELOG.md` | Документация |
| `LICENSE` | PolyForm Noncommercial 1.0.0 |
| `.gitignore` | `.env`, `*.bak_*`, кэши и state-файлы, проверочные скрипты |

### 4.2 `~/lastfm_migration/` (локально)

| Файл | Назначение |
|---|---|
| `sync_to_local_db.py` | Supabase → локальный PostgreSQL |
| `.venv/` | `psycopg2`, `dotenv`, `tqdm`, `requests` |

### 4.3 Секреты GitHub Actions (только имена)

| Группа | Имена |
|---|---|
| Spotify, приложение №1 (sync) | `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET`, `SPOTIFY_REFRESH_TOKEN` |
| Spotify, приложение №2 (backfill) | `SPOTIFY_BACKFILL_CLIENT_ID`, `SPOTIFY_BACKFILL_CLIENT_SECRET`, `SPOTIFY_BACKFILL_REFRESH_TOKEN` |
| Supabase | `SUPABASE_HOST`, `SUPABASE_PORT`, `SUPABASE_DATABASE`, `SUPABASE_USER`, `SUPABASE_PASSWORD` |
| Discogs | `DISCOGS_TOKEN` (оставлен для второго прохода) |
| Cronitor | `CRONITOR_PING_SYNC`, `CRONITOR_PING_SPOTIFY_BACKFILL`, `CRONITOR_PING_DISCOGS` (последний можно удалить) |

Значения секретов в репозиторий не попадают.

---

## 5. Банк знаний по сервисам

### 5.1 Spotify API

| Параметр | Значение |
|---|---|
| Rate limit | 30 запросов за 30 секунд (скользящее окно) |
| Recently-played | 50 треков, около 17 часов истории. Если sync молчит дольше, данные теряются безвозвратно |
| Бонусные поля recently-played | `track.external_ids.isrc`, `album.release_date`, `album.album_type` |
| `/tracks?ids=` | До 50 треков за запрос, но `release_date` там нет (только в объекте album) |
| `/search` | Многошаговая стратегия: `artist:"X" track:"Y"`, затем простой `X Y`. Для кириллицы обязателен `unidecode` |
| Audio Features | Отключены для новых приложений с ноября 2024 |
| Дневной объём | Ранее удавалось делать до 700 обращений в сутки, но с несколькими периодами охлаждения |
| Shared IP | Runner'ы GitHub Actions делят egress IP. Даже при 6 запросах в минуту возможны 429 из-за соседей |
| Пауза между запросами | `RATE_LIMIT` не меньше 15 с безопасно на shared IP |
| Размер пачки после бана | `BATCH_SIZE` не больше 50 для старта |

**Стратегия бана.** Агрессивная. Всплеск запросов после тишины приводит к 429 с `Retry-After`, который может составлять часы или дни. Повторные 429 во время бана продлевают его.

| Ситуация | Типичное время восстановления |
|---|---|
| 1-й 429 | около 1 часа |
| 2-й подряд | несколько часов |
| 3-й подряд | не меньше 24 часов |

**Мягкий и жёсткий бан.** Одиночные запросы могут проходить (HTTP 200), а пачка из 50 запросов даёт 429. Поэтому проверка `check_spotify_cooldown.py` одним запросом не доказывает, что backfill можно запускать.

**Лимиты приложения.** Персональный уровень: до 5 пользователей. Для текущей задачи ограничений на число пользователей хватает.

### 5.2 Discogs API

| Параметр | Значение |
|---|---|
| Rate limit | 60 запросов в минуту (скользящее окно) |
| Мониторинг | Заголовок `X-Discogs-RateLimit-Remaining` в каждом ответе. Значение 27 стабильно при 33 запросах в минуту |
| User-Agent | Обязателен, без него 403 |
| `q=artist album` | Работает, в том числе для кириллицы |
| `artist=` + `release_title=` | Только для латиницы |
| `track=` | Не ищет по трек-листам, только по названию релиза. Track-search отменён |
| `type=master` | Год первого релиза (то, что нужно) |
| `type=release` | Переиздания, нужен MIN по годам. Запасной вариант при отсутствии master |
| 429 | Мягкий, `Retry-After` около 60 с, без эскалации |
| Оптимальные параметры | `BATCH_SIZE=600`, `RATE_LIMIT=1.8`, `CHUNK=500` для SQL-файлов |
| Покрытие | 29% (16 912 из 58 069 пар), на хвосте 0,43 строки на пару |
| Качество | Бывают ложные срабатывания. Пример: Watchmen, 1984 (Billie Holiday). Найден сборник 1984, а трек You're My Thrill вышел в 1944. MIN по годам фильтрует неточно |

Reconcile: версия `v2_reconciled` и `reconcile_offset` для инкрементального применения. Batch UPDATE через `execute_values` и hash join: 500 пар за 1–2 секунды вместо 60.

### 5.3 MusicBrainz API

| Параметр | Значение |
|---|---|
| Rate limit | 1 запрос в секунду, строго. Нарушение приводит к бану по IP |
| User-Agent | Обязателен, с реальным email |
| `/release/` | Album-search: `query=artist:"X" release:"Y"`, поле `date` (год издания, а не оригинала). Покрытие около 25% |
| `/recording/` | Track-search: `query=artist:"X" recording:"Y"`, MIN по `releases[].date` даёт год оригинала. Самый точный источник |
| `first-release-date` | Поле release-group, точнее `release.date` |
| Покрытие | Нишевая и электронная музыка около 25%, популярная 60–80% |
| Локализация | Названия приходят в оригинальной письменности (кириллица, CJK). Для сопоставления нужен `unidecode` |
| Результат album-search | 21 376 пар с годом за 6 прогонов |

### 5.4 Deezer API

| Параметр | Значение |
|---|---|
| Rate limit | 10 запросов в секунду |
| Ключ | Не нужен для публичного поиска |
| `/search/album` | Не возвращает `release_date`. Нужен второй запрос `/album/{id}` (два запроса на альбом) |
| `/search/track` | Не проверялся, должен работать. Путь: `/search/track` → `/album/{id}` → `release_date` |
| Скорость | Около 1,5 альбома в секунду, примерно 4,5 часа на 21 тыс. пар |
| Покрытие | Около 15% на нишевых данных |
| Результат album-search | 10 660 пар с годом |

### 5.5 Supabase

| Параметр | Значение |
|---|---|
| Прямой IPv6-хост `db.<ref>.supabase.co` | Рвётся с локального Mac (`connection closed unexpectedly`) |
| Session Pooler `aws-0-<region>.pooler.supabase.com:5432`, пользователь `postgres.<ref>` | Работает локально и в GitHub Actions |
| SSL | `sslmode='require'` обязателен |
| SQL Editor | Молча обрезает файлы больше примерно 200 КБ. Безопасно около 50 КБ |
| Признак обрезки | `ERROR: 42P01: relation "The" does not exist` (это не синтаксическая ошибка) |
| `CHUNK=500` | Около 25 КБ на файл |
| Free tier | Пауза после недели неактивности. На этот проект не влияет |
| `ON CONFLICT` | По `(artist, track, play_date)`, индекс `idx_scrobbles_unique` |

### 5.6 GitHub Actions

| Параметр | Значение |
|---|---|
| Cron `schedule` | Best-effort, теряет около 75% запусков частых расписаний (особенно в минуты `:00` и `:30`) |
| `workflow_dispatch` | Надёжен, запускается из cron-job.org |
| Публичный репозиторий | Бесплатные безлимитные минуты |
| Приватный репозиторий | 2000 минут в месяц на free tier, быстро заканчиваются |
| `timeout-minutes` | Максимум 360. При `timed_out` статус считается `failure`; `upload-artifact` с `if: always()` обычно срабатывает |
| `actions/cache` | `restore-keys: prefix-` берёт самый свежий кэш независимо от статуса прошлого прогона. Надёжнее `dawidd6` |
| `dawidd6/action-download-artifact` | Подхватывает только `success`. Для `timed_out` и `failure` нужен явный `run_id` |
| `concurrency` | `cancel-in-progress: false`: второй прогон ждёт первый |
| `permissions` | `actions: read` для `dawidd6`, `contents: read` для checkout |
| `upload-artifact` | `overwrite: true` против `Artifact already exists`; `if-no-files-found: warn` не роняет шаг без файлов |

### 5.7 cron-job.org

| Параметр | Значение |
|---|---|
| Лимит free | 1 запрос в минуту, 50 заданий в день. Для проекта достаточно |
| Метод и URL | `POST https://api.github.com/repos/<owner>/<repo>/actions/workflows/<file>.yml/dispatches` |
| Заголовки | `Authorization: Bearer <PAT>`, `Accept: application/vnd.github+json`, `X-GitHub-Api-Version: 2022-11-28` |
| Тело | `{"ref":"main"}` с `Content-Type: application/json` |
| Успех | `204 No Content` |
| PAT | Classic token, scope `workflow` |

### 5.8 Cronitor

| Параметр | Значение |
|---|---|
| Free | 5 мониторов, email-оповещения |
| Ping | `https://cronitor.link/ping/<TELEMETRY_KEY>/<monitor>?state=ok` или `state=fail` |
| Ключ | Именно Telemetry key из Settings, а не API key |
| Dead man's switch | Если пинга нет дольше `period + grace`, приходит оповещение (ловит пропущенные запуски) |
| Freshness check | В `sync.yml`: `MAX(play_date)` старше 24 часов приводит к `/fail` |
| Альтернативы | healthchecks.io (доступ был затруднён), Uptime Kuma (self-hosted) |

---

## 6. Принципы, которые сработали

1. **Группировка по (artist, track).** Около 304 тыс. строк дают 70–120 тыс. уникальных групп. Один запрос и один `UPDATE ... WHERE artist=X AND track=Y` покрывают все строки группы. Экономия около 8 раз.
2. **`propagate_known_metadata`.** После каждой вставки метаданные из известных групп копируются в строки с NULL. Новые прослушивания популярных треков не попадают в очередь Spotify. Экономия 30–40% запросов.
3. **Свежие записи первыми (Spotify).** Треки 2026 года почти все есть в Spotify, hit rate выше в 3–4 раза. Для Discogs порядок обратный: винил 60–90-х покрыт лучше.
4. **Один канал на источник.** Параллельные запросы (локально и в Actions) удваивают нагрузку и приводят к 429.
5. **Экспоненциальный backoff и `ban_until` в state.** 1-й 429: 30 минут, 2-й: 2 часа, 3-й: 24 часа или `Retry-After`. Скрипт блокирует себя сам.
6. **Batch UPDATE вместо UPDATE по одной паре.** `execute_values` и hash join: 500 пар за 1–2 секунды.
7. **`actions/cache` вместо artifact-цепочек.** `restore-keys` работает независимо от статуса прошлого прогона.
8. **Прозвон перед запуском** одним запросом, помня, что он не гарантирует отсутствие бана пачки.
9. **Тест на 20–50 записях** перед полным запуском. Ложное значение хуже NULL.
10. **Не удалять `year=None` из кэша.** Иначе пропадает информация «уже проверено».
11. **Кэш not-found.** Около 40% пар в Spotify не находятся никогда. Без кэша они запрашиваются заново каждый час.

Главный вывод проекта: скорость не главное. Опасны «тихие дыры» в данных (пропущенный cron, ненайденный год, ложное совпадение). Мониторинг, кэш not-found, `ban_until` и propagate дешевле, чем быстрая работа с потерями.

---

## 7. Баги и их исправления

| № | Баг | Симптом | Исправление |
|---|---|---|---|
| 1 | `_norm` без `unidecode` | Кириллица не находится в Spotify: hit rate 4 из 25 вместо 12 из 25 | `unidecode()` внутри `_norm` |
| 2 | `MAX(id)` вместо `MIN(id)` для курсора | Курсор идёт зигзагом 0 → 500k → 0 | Для движения от свежих к старым: `ORDER BY MAX(id) DESC`, `HAVING MAX(id) < cursor` |
| 3 | `config.py` удалён из git | `ModuleNotFoundError: No module named 'config'` в Actions | Вернуть файл в репозиторий |
| 4 | `search_artifacts: ""` в `dawidd6` | Ошибка YAML | Удалить параметр |
| 5 | `workflow_conclusion: "success,failure"` | Артефакты не находятся | Явный `run_id` или переход на `actions/cache` |
| 6 | `#` в zsh | `pip install tqdm # комментарий` передаёт `#` и слова как пакеты | Не писать комментарии в командах |
| 7 | Фигурные скобки в zsh | `{a!r}` запускает подстановку из истории | Python-код в одинарных кавычках |
| 8 | Параллельный запуск локально и в Actions | 429 за 5 минут | Правило «один канал на источник» |
| 9 | `overwrite` не задан в `upload-artifact` | `Artifact already exists` | `overwrite: true` |
| 10 | `sql_escape` не обрабатывал Unicode-кавычки | `ERROR: 42P01: relation "The"` | U+2018 и U+2019 заменять на `''`, U+00A0 на пробел |
| 11 | SQL Editor обрезает файл больше 200 КБ | Та же ошибка 42P01 | `CHUNK=500` |
| 12 | `re.subn(pattern, repl, ...)` с `\u` в замене | `re.error: bad escape \u` | Передавать замену через `lambda m: repl` |
| 13 | Backoff ставил 24 часа при `consecutive>=3` даже при `Retry-After` 4,5 часа | Лишнее ожидание | `_compute_backoff_seconds`: `max(Retry-After, 30 мин / 2 ч / 24 ч)` с потолком 24 часа |
| 14 | Discogs reconcile обновлял по одной паре | 9 157 пар по 60 с, таймаут через 40 минут | Batch UPDATE: 500 пар за 1–2 секунды |
| 15 | В логах `total_processed` вводил в заблуждение (это размер кэша) | Неверная интерпретация | Переименовано в `cache_size` |
| 16 | Discogs найдёт сборник вместо оригинала | Watchmen: 1984 вместо 1944 | Предпочитать `type=master`, использовать MIN, проверять выборку вручную |

---

## 8. Чеклисты

### 8.1 Перед запуском нового backfill-скрипта

- [ ] Тест на 20–50 записях с полным логированием
- [ ] Сравнить hit rate и качество (ложное значение хуже NULL)
- [ ] Проверить заголовки лимитов (`X-Discogs-RateLimit-Remaining`, `Retry-After`)
- [ ] Не запускать параллельно с другим скриптом того же API
- [ ] Идти от лёгкого к сложному (популярные и свежие записи первыми)
- [ ] Убедиться, что запись идёт только в строки, где значение NULL

### 8.2 При ошибке 429

- [ ] Немедленно остановить запросы
- [ ] Прочитать `Retry-After` из заголовка
- [ ] Записать `ban_until` в state
- [ ] Прозвонить одним запросом через `Retry-After` плюс 30 минут
- [ ] Если прозвон прошёл, запускать с меньшим `BATCH_SIZE` и большим `RATE_LIMIT`
- [ ] Не форсировать: повторный 429 удлиняет бан (до 24 часов)

### 8.3 При ошибке Supabase SQL

- [ ] `42P01 relation "X" does not exist` означает обрезку файла, а не синтаксис
- [ ] Разбить файл на части не больше 500 строк
- [ ] Применять по одному

### 8.4 При `ModuleNotFoundError` в Actions

- [ ] Проверить `git ls-files | grep <модуль>`
- [ ] Если файла нет в репозитории: `git add`, `commit`, `push`
- [ ] Если файл есть: проверить шаг `pip install` в workflow

### 8.5 Архивирование завершённого workflow

```bash
cd ~/lastfm-sync
mkdir -p .github/workflows/archive
git mv .github/workflows/<имя>.yml .github/workflows/archive/<имя>.yml
git commit -m "chore: архивировать <источник> backfill"
git push origin main
```

Затем удалить или отключить соответствующее задание в cron-job.org. Если секрет больше не нужен, удалить его в настройках репозитория.

### 8.6 Включение нового cron в cron-job.org

- [ ] URL и метод `POST` как в разделе 5.7
- [ ] Заголовки: `Authorization`, `Accept`, `X-GitHub-Api-Version`
- [ ] Тело `{"ref":"main"}`
- [ ] Первый ручной запуск, ожидаемый ответ 204
- [ ] Проверить, что в Actions появился прогон

---

## 9. Spotify backfill: темп, гипотезы, варианты ускорения

### 9.1 Проблема «хвоста»

В начале курсора группы «толстые»: популярные треки играли много раз, одна группа покрывает 10 и более строк. Сейчас курсор в записях 2015–2017 годов, где группы «тонкие» (около 1 строки на группу). Курсор проходит около 500 тыс. строк, а групп примерно 120 тыс.

Расчёт при текущем режиме:

| Показатель | Значение |
|---|---|
| Групп за прогон | 25 |
| Прогонов в сутки | 24 |
| Групп в сутки | около 600 |
| Групп всего (оценка) | около 120 000 |
| Срок прохода всех групп | около 200 дней |
| Оценка по `track_id` | около 4 тыс. строк в сутки, до 493 тыс. около 123 дней |

Оценка «4 тыс. в сутки» основана на двух прогонах и будет снижаться по мере движения к старым записям. Поэтому для цели «track_id близко к 100%» нужно ускорение минимум в 2–4 раза.

Около 40% пар в Spotify не находятся. Not-found кэш позволит не запрашивать их повторно. Эффект появится глубже в данных, когда доля ненайденных станет заметной (сейчас в кэше 4 записи, `Excluded=0`).

### 9.2 Гипотеза о причине 429 (13 декабря)

| Конфигурация | Длительность активности | Результат |
|---|---|---|
| `BATCH=50`, `RATE=25` | около 27 минут непрерывно | 429 на 46-й группе |
| `BATCH=25`, `RATE=30` | около 13 минут | 24 из 24 прогонов без 429 (13 → 14 декабря) |

Вероятный триггер: длительность непрерывной активности, а не размер пачки. Гипотеза не доказана. User-Agent по умолчанию `python-requests` не мешал при 25/30. Гипотеза «UA-pattern» не подтверждена и не проверялась.

### 9.3 Варианты ускорения

| Вариант | Описание | Риск | Статус |
|---|---|---|---|
| A | `BATCH=50` с паузой около 5 минут после 25 групп (два окна по 13 минут) | Низкий или средний | Обсуждался |
| B | `BATCH=75` или `100` с cooldown после 2–3 чистых суток | Средний | После A |
| C | `BATCH=10`, cron каждые 30 минут | Низкий, но не ускоряет общий срок | Не планируется |
| D | `USE_BROWSER_HEADERS=1`: ротация User-Agent и jitter | Не проверен | Запланирован на 15 декабря |
| E | Прокси или VPS | Высокий по сложности | Отложен |
| Кэш not-found | Не запрашивать повторно ненайденные группы | Нет | Реализован, эффект появится позже |

### 9.4 Принятое решение на 14 декабря

- Основной режим остаётся `BATCH=25`, `RATE=30`.
- Завтра планируется комбинированный тест: `BATCH=50` вместе с `USE_BROWSER_HEADERS=1`.
- Тест меняет два параметра сразу, поэтому при 429 причину придётся определять отдельно. Откат: `25/30`.
- Если 24 из 24 прогона пройдут чисто, дальше `BATCH=75`, затем `100`.

---

## 10. Второй проход по годам

Остаётся 41 281 пар без года после Discogs. Альбомный поиск в MusicBrainz, Deezer и Discogs уже исчерпан.

### 10.1 План

1. Для каждой пары `(artist, album)` взять самый частый `track` из `scrobbles` (most_common).
2. MusicBrainz: `/recording/?query=artist:"X" recording:"Y"`, MIN по `releases[].date`.
3. Резерв: Deezer `/search/track`, затем `/album/{id}` и `release_date`.
4. Запись только в строки, где `release_year IS NULL`.
5. Скрипт `backfill_track_musicbrainz.py` был написан ранее и заброшен, его нужно возобновить.

### 10.2 Оценка

| Показатель | Значение |
|---|---|
| Пар | около 41 тыс. |
| Скорость | 1 запрос в секунду, около 1,1 с на пару |
| Время | около 12 часов, 2 прогона |
| Ожидаемое покрытие | Нишевое около 25%, популярное 60–80% |

### 10.3 Отменено

Discogs track-search не работает: `track=` ищет только по названию релиза, а общий `q` даёт ложные совпадения.

---

## 11. Банк идей и план

### 11.1 Уже сделано

| Идея | Где реализовано |
|---|---|
| Мониторинг | Cronitor, 3 монитора и freshness check |
| Уникальный индекс `(artist, track, play_date)` | `idx_scrobbles_unique` |
| `propagate_known_metadata` | `sync_lastfm.py` |
| Batch UPDATE для Discogs | `apply_years_batch` |
| Отдельное приложение Spotify для backfill | Приложение №2 |
| Группировка по `(artist, track)` | Spotify backfill |
| Стратегия «свежие → старые» | Spotify backfill |
| `sql_escape` для Unicode | U+2018, U+2019, U+00A0 |
| Экспоненциальный backoff | `_compute_backoff_seconds` |
| `concurrency` в workflow | sync и backfill |
| Not-found кэш | `spotify_cache.json` (эффект ожидается) |
| Discogs завершён и заархивирован | Раздел 2.3 |

### 11.2 План по срокам

| Срок | Задача | Что даёт |
|---|---|---|
| Сейчас | Наблюдать за режимом 25/30, смотреть число 429 и рост `track_id` | Базовая линия |
| Несколько дней | Оценить эффект not-found кэша | Ускорение за счёт пропуска ненайденных |
| 15 декабря | Тест `BATCH=50` и `USE_BROWSER_HEADERS=1` | Ускорение примерно в 2 раза |
| После 2–3 чистых суток | `BATCH=75`, затем `100`; при необходимости cooldown внутри прогона | Дальнейшее ускорение |
| Параллельно | Второй проход MusicBrainz track-search (раздел 10) | Покрытие года для 41 тыс. пар |
| Резерв | Deezer track-search | Дополнение к MusicBrainz |
| Позже | Колонка `release_year_source` (musicbrainz, deezer, discogs, spotify) | Аудит источников года |
| Позже | Экспорт Spotify Privacy | Страховка: полная история в JSON |
| Позже | Дозаполнение `isrc` через `/tracks?ids=` по 50 | Закрыть 2–5% строк без `isrc` |
| Низкий приоритет | Локальный PostgreSQL как основная база | Независимость от Supabase |
| Низкий приоритет | Третий проход по всем источникам | По результатам второго |

### 11.3 Отменено и отвергнуто

| Идея | Причина |
|---|---|
| Discogs track-search | `track=` не ищет по трек-листам |
| Выравнивание старых значений `artist` (например, «Ganavya, Bill Frisell» → «Ganavya») | Может нарушить `UNIQUE (artist, track, play_date)` |
| Удаление `year=None` из кэша | Потеряется информация «уже проверено» |
| Покупка Last.fm Pro | Недоступна |

---

## 12. Хронология

| Дата | Событие |
|---|---|
| 1 декабря | Last.fm закрывает `user.getRecentTracks` за Pro. `sync_lastfm.py` получает 403 |
| 1–10 декабря | Переход на Spotify recently-played. Запуск backfill годов (MusicBrainz, Deezer, Discogs). Cron-job.org вместо `schedule`. Cronitor. Первые 429 у Spotify |
| 10 декабря | `with_year` 66,4%, `with_track_id` около 0,5%. Spotify в бане до 11 декабря |
| 11 декабря | Прозвон, запуск backfill на приложении №2 |
| 12 декабря | `with_year` 75,4%. Spotify прогон №13 успешен. Batch UPDATE для Discogs. Обновлены README, SUMMARY, CHANGELOG |
| 13 декабря | `BATCH=50`, `RATE=25` даёт 429 на 46-й группе. Возврат к `25/30`. Прогон №33: 245 строк |
| 13–14 декабря | 24 из 24 чистых прогонов. Discogs завершён (прогон №142), workflow заархивирован |
| 14 декабря | `with_year` 80,4%, `with_track_id` 8 074 (1,6%). Прогон №53: 25 строк. Решено завтра тестировать `BATCH=50` с `USE_BROWSER_HEADERS=1` |

---

## 13. Проверка состояния в новом чате

```sql
SELECT
  COUNT(*)                                          AS total_rows,
  COUNT(*) FILTER (WHERE release_year IS NOT NULL)  AS with_year,
  COUNT(*) FILTER (WHERE track_id IS NOT NULL)      AS with_track_id
FROM public.scrobbles;
```

Ожидаемые значения на 14 декабря: `total_rows` не меньше 501 835, `with_year` не меньше 403 371 (80,4%), `with_track_id` не меньше 8 074 и растёт.

Дополнительно:

- В Actions идут прогоны «Backfill Spotify Metadata», нет серии 429.
- В cron-job.org задание Discogs остановлено, задания sync и Spotify включены.
- Cronitor не присылает оповещений.

Порядок действий для нового чата:

1. Прочитать этот файл.
2. Выполнить SQL-проверку и посмотреть Actions.
3. Принять решение по тесту ускорения (`BATCH=50` с `USE_BROWSER_HEADERS=1`).
4. Начать второй проход MusicBrainz track-search.

Ключевые правила: один канал на источник, прозвон перед запуском, тест на 20 записях перед полным, ложное значение хуже NULL.
