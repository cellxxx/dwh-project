# DWH онлайн-кинотеатра

Учебное хранилище данных с Lambda-архитектурой: оперативная аналитика по событиям Kafka и исторические витрины Spark с учётом изменений профилей пользователей. Результаты доступны в ClickHouse.

Контракт данных: [data/README.md](data/README.md). Требования: [REQUIREMENTS.md](REQUIREMENTS.md), [INFRASTRUCTURE.md](INFRASTRUCTURE.md).

## 1. Архитектура и проектные решения

```mermaid
flowchart TD
    P[replay_kafka.py] --> K[Kafka: events / profile_changes]
    K -->|cinema.events| E[ClickHouse Kafka Engine]
    E --> MV[Materialized View]
    MV --> S[events_speed / ReplacingMergeTree]
    S --> SV[views_by_minute_speed / FINAL]
    K --> A[Python archiver]
    A --> R[S3 Raw: events, profiles]
    C[Catalogue JSONL] --> R
    R --> F[Snapshot manifest]
    F --> B[Spark: clean, SCD2, JOIN]
    B --> M[S3 Silver / Gold Parquet]
    M --> Q[Data Quality + RDD / DataFrame]
    Q --> V[ClickHouse: versioned batch marts]
    V --> REG[Publication registry]
    REG --> BV[Active batch marts]
    BV --> U[Serving: batch before T + speed from T]
    SV --> U
    AF[Airflow] -. orchestrates .-> F
    AF -. orchestrates .-> Q
```

- **Speed:** `cinema.kafka_events` читает события в группе `clickhouse-speed`; `mv_events` записывает их в `events_speed`. `ReplacingMergeTree(available_at)` с ключом `(event_time, event_id)` и месячным партиционированием устраняет повторные доставки при чтении с `FINAL`. По контракту повтор события не меняет `event_time` и бизнес-поля. Поминутная витрина агрегирует только просмотры; `content_id = 0` допустим.
- **Raw:** отдельная группа `s3-archiver` читает оба топика. JSONL-файлы сохраняются по топикам и партициям с диапазоном offsets и UUID в имени. Kafka offsets подтверждаются синхронно только после записи пачки в S3. Возможны повторные записи при сбое между записью и commit; они устраняются в Spark. Raw не очищается от бизнес-дублей.
- **Batch:** фиксируется список исходных объектов S3, читаются явные схемы, выполняются проверки и дедупликация по `event_id` / `change_id` с выбором последней доставки. SCD2 строится по полной доступной истории: `lag` определяет смену состояния, `lead` после удаления неизменившихся состояний формирует интервалы `[valid_from, valid_to)`. LEFT JOIN с каталогом и историей проверяются на ровно одно соответствие каждого просмотра.
- **Публикация:** четыре витрины хранятся в MergeTree с месячными партициями и техническими полями `run_id`, `publication_id`, `snapshot_id`, `interval_start`, `interval_end`, `processed_at`. Только после записи всех витрин и сверки количества строк добавляется запись в `batch_publications`. Представление с `argMax(publication_id, publication_seq)` выбирает последнюю успешную версию каждого дня. Физические версии сохраняются, но не суммируются в итоговых отчётах.
- **Serving:** `views_by_minute_serving` объединяет Batch (`minute < T`) и Speed (`minute >= T`) через `UNION ALL`. Начальная T — `2026-01-01 00:00:00 UTC`. Publisher принимает только целые сутки UTC и запрещает новый интервал после T без закрытия предыдущих дней. Поэтому `max(interval_end)` в реестре определяет непрерывную опубликованную границу. Исторический пересчёт не сдвигает её назад.

Все расчётные даты интерпретируются в UTC. Длительность просмотра целиком относится к минуте события.

## 2. Компоненты и файлы

| Компонент | Версия |
|---|---|
| Kafka (KRaft) | 3.9.1 |
| ClickHouse | 25.3.3.42 |
| MinIO | RELEASE.2025-04-22T22-12-26Z |
| PostgreSQL | 16.8 |
| Airflow / LocalExecutor | 2.10.5 |
| Spark / PySpark | 3.5.4, local[2] |
| Python / Java / Hadoop | 3.11 / 17 / 3.3.4 |

Прямые Python-зависимости зафиксированы в `docker/requirements-runtime.txt`. Конфигурации и Dockerfile находятся в `docker/` и `docker-compose.yml`. Именованные volumes сохраняют Kafka, ClickHouse, MinIO, PostgreSQL и логи Airflow при перезапуске. Внешние порты доступны только на localhost.

```text
src/archiver/     consumer.py, storage.py
src/batch/        spark_session.py, snapshot.py, readers.py, preprocessing.py,
                  scd2.py, joins.py, marts.py, rdd_tasks.py, quality.py,
                  publisher.py, pipeline.py
sql/              01–07: Kafka Engine, Speed, Batch, реестр, Serving
scripts/          check_environment.py, upload_catalogue.py, replay_kafka.py,
                  generate_data.py, check_batch.py, check_marts.py
dags/             cinema_dwh_dag.py
data/             fixture/, demo/, README.md
docker/           Dockerfile, конфигурация ClickHouse, зависимости
```

## 3. Запуск с чистого стенда (PowerShell)

Требуются Docker Desktop с Compose v2, свободное место для образов и данных. Команды выполняются в корне проекта. Пример рассчитан на `fixture`; не смешивать с `demo` в одних топиках и Raw-слое.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose config --quiet
docker compose up -d --wait kafka clickhouse minio postgres
docker compose run --rm kafka-init
docker compose build tools
docker compose run --rm --no-deps tools python scripts/check_environment.py
docker compose run --rm airflow-init
```

В итоговом `docker-compose.yml` сервис MinIO использует образ `ghcr.io/coollabsio/minio:RELEASE.2025-04-22T22-12-26Z` и healthcheck `test: [CMD, mc, ready, local]`. Сервис `archiver` наследует `*runtime` и запускает `python -m src.archiver.consumer`.

Создать таблицы и представления в порядке имён файлов (команда использует локальные значения из `.env.example`; при их изменении подставить свои):

```powershell
Get-ChildItem sql/*.sql | Sort-Object Name | ForEach-Object {
    Get-Content -Raw $_.FullName | docker compose exec -T clickhouse clickhouse-client --user cinema --password cinema_local_2026 --multiquery
    if ($LASTEXITCODE -ne 0) { throw "DDL failed: $($_.Name)" }
}
docker compose run --rm --no-deps tools python scripts/upload_catalogue.py
docker compose up -d --wait airflow-webserver airflow-scheduler
docker compose up -d --no-deps archiver
docker compose ps
docker compose exec airflow-scheduler airflow dags list-import-errors
```

DAG при первом создании поставлен на паузу. Не включать его до завершения начальной демонстрации. Бакет `cinema-dwh` создаёт `check_environment.py`.

| Сервис | Адрес |
|---|---|
| Airflow | http://localhost:8085 |
| MinIO Console | http://localhost:9001 |
| ClickHouse SQL UI | http://localhost:8123/play |
| Kafka (с хоста) | localhost:29092 |

Учётные данные находятся в `.env` (создаётся из `.env.example`). Они предназначены только для локального учебного стенда. В репозиторий `.env` не добавлять.

Для открытия ClickHouse CLI:

```powershell
docker compose exec clickhouse clickhouse-client --user cinema --password cinema_local_2026 --database cinema
```

## 4. Контрольный сценарий

### 4.1. Обычная обработка

Отправить первую часть fixture (граница доставки по `available_at`, не граница T):

```powershell
docker compose run --rm --no-deps tools python scripts/replay_kafka.py --dataset data/fixture --bootstrap-servers kafka:9092 --until-arrival 2026-01-04T00:00:00Z
```

Producer подтверждает 34 сообщения: 26 событий и 8 изменений профилей. Проверить, что архиватор дочитал сообщения (LAG = 0 на непустых партициях; прочерк на пустой партиции допустим):

```powershell
docker compose logs --tail=30 archiver
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group s3-archiver
```

В ClickHouse проверить Speed:

```sql
SELECT count(), uniqExact(event_id) FROM cinema.events_speed FINAL;
SELECT sum(views_count) AS views, sum(watch_time_seconds) AS seconds
FROM cinema.views_by_minute_speed;
```

Ожидается 25 уникальных событий, 19 просмотров, 3021 секунда. Для проверки повторной доставки выполнить producer ещё раз с теми же аргументами и дождаться обработки обоих контуров. Метрики не меняются. В Raw теперь 52 записи событий и 16 записей профилей.

Выполнить контрольные Spark-скрипты **до отправки поздних данных**:

```powershell
docker compose run --rm --no-deps tools python scripts/check_batch.py
docker compose run --rm --no-deps tools python scripts/check_marts.py
```

Ожидаются 25 очищенных событий, 7 изменений профилей, 200 записей каталога, 6 SCD2-версий; размеры витрин 19 / 3 / 12 / 11. Две RDD-реализации совпадают с DataFrame. Скрипты содержат контрольные значения начального fixture.

Выполнить пакетный расчёт за 1 января:

```powershell
docker compose run --rm --no-deps tools python -m src.batch.pipeline --date 2026-01-01 --run-id fixture_day1_initial
```

Batch за первый день: 11 просмотров / 1265 секунд. T = `2026-01-02 00:00:00`. Serving за все дни по-прежнему 19 / 3021.

### 4.2. Повторный расчёт

Повторить предыдущую команду с тем же `run_id`. `freeze_run` использует ранее зафиксированный manifest; snapshot_id сохраняется, publication_id меняется. Проверить:

```sql
SELECT publication_seq, run_id, snapshot_id, publication_id
FROM cinema.batch_publications ORDER BY publication_seq;

SELECT 'physical' AS layer, count() AS rows, sum(views_count) AS views
FROM cinema.views_by_minute_batch_versions
UNION ALL
SELECT 'active', count(), sum(views_count)
FROM cinema.views_by_minute_batch;
```

На чистом стенде после двух публикаций ожидаются 22 физических и 11 активных строк. T и бизнес-показатели не меняются.

### 4.3. Поздние сообщения и пересчёт через Airflow

```powershell
docker compose run --rm --no-deps tools python scripts/replay_kafka.py --dataset data/fixture --bootstrap-servers kafka:9092 --from-arrival 2026-01-04T00:00:00Z
```

Ожидаются 3 сообщения: новый просмотр, повтор просмотра и позднее изменение страны. Дождаться LAG = 0 и результата Speed 20 / 3141. До пересчёта Serving остаётся 19 / 3021, поскольку поздний просмотр находится до T.

Включить DAG, который автоматически рассчитает три исторических дня (catchup):

```powershell
docker compose exec airflow-scheduler airflow dags unpause cinema_dwh
docker compose exec airflow-scheduler airflow dags list-runs -d cinema_dwh
```

Дождаться `success` для трёх запусков. В этом сценарии ожидаются пять записей реестра, три активных дня, T = `2026-01-04 00:00:00`, Serving = 20 просмотров / 3141 секунда.

| Состояние | T | Serving views | Serving seconds |
|---|---|---:|---:|
| Speed | 01.01 | 19 | 3021 |
| Batch за 01.01 | 02.01 | 19 | 3021 |
| Повтор расчёта | 02.01 | 19 | 3021 |
| Поздняя доставка до пересчёта | 02.01 | 19 | 3021 |
| Пересчёт 01.01 | 02.01 | 20 | 3141 |
| Закрыты все три дня | 04.01 | 20 | 3141 |

## 5. Запросы к итоговым отчётам

```sql
SELECT t FROM cinema.batch_boundary;

SELECT toDate(minute) AS day, sum(views_count) AS views,
       sum(watch_time_seconds) AS seconds
FROM cinema.views_by_minute_serving GROUP BY day ORDER BY day;

SELECT date, country, subscription_tier, views_count, watch_time_seconds
FROM cinema.views_by_country_tier_batch
ORDER BY date, country, subscription_tier;

SELECT date, content_id, views_count, rank
FROM cinema.daily_top5_batch ORDER BY date, rank;

SELECT date, word, word_count
FROM cinema.search_word_frequency_batch
ORDER BY date, word_count DESC, word;
```

Контрольные значения после пересчёта:

| Дата | Страна | Тариф | Просмотры | Секунды |
|---|---|---|---:|---:|
| 2026-01-01 | KZ | basic | 4 | 597 |
| 2026-01-01 | RU | basic | 8 | 788 |
| 2026-01-02 | RU | premium | 6 | 1251 |
| 2026-01-03 | RU | basic | 2 | 505 |

Топ-5 за 1 января: content_id 0, 1, 2, 3, 4 с количеством просмотров 3, 2, 2, 2, 1 соответственно. Частоты слов: 11 строк. Сортировка топ-5: `views_count DESC, content_id ASC`. Поисковые слова приводятся к нижнему регистру, разделяются по пробелам, учитываются слова длиной более 4 символов и все повторные вхождения.

## 6. Airflow, S3 и качество данных

DAG `cinema_dwh`: `freeze_snapshot → prepare_data → build_scd2 → enrich_views → calculate_marts → validate_results → publish_marts`. Расписание `0 0 * * *` UTC, `catchup=True`, один активный запуск и одна активная задача DAG. Автоматические даты ограничены 1–3 января 2026 года для учебного набора. Ручной пересчёт доступен через Trigger DAG с JSON-конфигурацией, например:

```json
{"interval_start":"2026-01-01T00:00:00Z","interval_end":"2026-01-02T00:00:00Z"}
```

Новый DAG Run фиксирует новый входной срез; retry существующего запуска сохраняет его manifest. Между задачами передаются только метаданные, сами DataFrame сохраняются в Parquet.

| Префикс в S3 | Содержание |
|---|---|
| `raw/events/`, `raw/profile_changes/` | JSONL с Kafka metadata |
| `raw/catalogue/catalogue.jsonl` | Статический каталог |
| `manifests/<run_key>.json` | Список входных путей, интервалы, идентификаторы |
| `silver/<run_key>/` | events, profiles, catalogue, scd2, views |
| `gold/<run_key>/` | minute, country, top5, words, top5_rdd, words_rdd |

`run_key` — SHA-256 от run_id, `snapshot_id` — SHA-256 от канонического JSON списка входных путей. Воспроизводимость предполагает неизменность этих объектов и каталога.

Проверки до публикации: валидность входных записей, уникальность каталога, непересечение и непрерывность интервалов SCD2, ровно одно соответствие каталогу и профилю, уникальность ключей всех витрин и рангов топ-5, сохранение суммарных просмотров и секунд, двустороннее сравнение RDD и DataFrame через `exceptAll`. Исключение останавливает DAG до регистрации публикации.

## 7. Ограничения и эксплуатация

- Учебный однопользовательский стенд; не запускать ручной Publisher параллельно с Airflow. Версионирование через реестр не является распределённой транзакцией; `max(publication_seq)+1` рассчитан на одного пишущего процесса. Не изменять реестр вручную.
- Идемпотентность бизнес-витрин логическая: физические версии в Batch сохраняются. Архиватор использует at-least-once. Очистка старых версий отдельно не автоматизирована.
- Поздние сообщения архивируются автоматически, а затронутые дни пересчитываются явно новым запуском. Автоматического определения всех изменённых исторических интервалов нет.
- `collect()` применяется к агрегированным витринам; RDD top-5 группирует объекты по дням. Реализация ориентирована на учебные объёмы. Контрольные тесты выполнены на fixture, отдельный прогон demo не подтверждён.
- Контракт источника предполагает одинаковые бизнес-поля при повторной доставке одного ID и отсутствие конфликтующих состояний в один момент. Snapshot фиксирует пути, а не версии содержимого объектов. Для другого набора использовать отдельный чистый стенд.

Остановка без удаления данных:

```powershell
docker compose stop
```

Повторное включение ранее инициализированного стенда:

```powershell
docker compose up -d --wait kafka clickhouse minio postgres
docker compose up -d --wait airflow-webserver airflow-scheduler
docker compose up -d --no-deps archiver
```

Для повторения демонстрации с нуля нужен отдельный чистый набор volumes. Команда `docker compose down -v` уничтожает данные всего проекта, включая Kafka, S3, ClickHouse и метаданные Airflow; не использовать на стенде с результатами, которые нужно сохранить.
