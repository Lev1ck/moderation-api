# Модерация объявлений

FastAPI принимает объявление целиком или по ID. Проверенный продавец либо хотя бы одна фотография дают `false`. Если продавец не подтверждён и фотографий нет, ответ `true` означает нарушение. Для длительной обработки API создаёт задачу и возвращает её номер.

**[Скринкаст · 1:21](docs/demo.mp4)** · [Результаты k6](docs/results.csv) · [Grafana](docs/screenshots/dashboard.png) · [Алерт](docs/screenshots/alert.png) · [SLO](SLO.md)

В видео использованы реальные ответы стенда. Команды и вывод записаны в браузерной консоли демонстрации, между этапами добавлены паузы для чтения. Звуковой дорожки нет.

## Запуск

Нужны Python 3.12, Docker Compose v2 и Bash на Linux или macOS. Запускайте команды из корня проекта. Порты 5435, 6379, 9092, 8080, 9090, 3000 и 8000–8002 должны быть свободны. Grafana с анонимным администратором и локальные пароли предназначены для учебного стенда.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install --no-deps yandex-pgmigrate==1.0.13
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
python -m scripts.seed
mkdir -p logs
```

[Compose](docker-compose.yml) запускает PostgreSQL 16, Redis 7.4, Redpanda и Console, Prometheus и Grafana. Топики `moderation.requests` и `moderation.requests.dlq` имеют 3 и 1 партицию соответственно. V5 переименовывает существующую таблицу items в advertisements без удаления данных. Seed добавляет 1000 открытых объявлений и сохраняет ID в `load/items.json`. Повторный запуск создаёт новый набор.

Откройте три терминала. В каждом выполните `source .venv/bin/activate`. Для демонстрации запустите по одной команде в каждом терминале.

```bash
MODEL_DELAY_MIN_S=.05 MODEL_DELAY_MAX_S=.3 python -m uvicorn main:app --host 0.0.0.0 2>&1 | tee logs/api.log
python -m workers.outbox_relay 2>&1 | tee logs/relay.log
MODEL_DELAY_MIN_S=.05 MODEL_DELAY_MAX_S=.3 python -m workers.moderation_worker 2>&1 | tee logs/worker.log
```

Для разработки предусмотрен `fastapi dev --host 0.0.0.0`. Конфигурация читается в [settings.py](settings.py). По умолчанию DATABASE_URL указывает на PostgreSQL localhost:5435/hw, REDIS_URL — localhost:6379/0, KAFKA_BOOTSTRAP — localhost:9092. При смене БД передавайте тот же DSN мигратору через `pgmigrate -d db -c "$DATABASE_URL" -t latest migrate`.

| Настройка модели | Значение | Назначение |
|---|---:|---|
| MODEL_DELAY_MIN_S / MODEL_DELAY_MAX_S | 0.1 / 6 | Границы равномерной задержки в секундах |
| MODEL_TIMEOUT_S | 3 | Дедлайн вызова. При стандартной задержке около 51% вызовов без кэша превысят его |
| MODEL_FAILURE_RATE | 0 | Вероятность исключения ModelError |
| MODEL_MAX_CONCURRENCY | 64 | Максимум параллельных вызовов на процесс API, 0 отключает лимит |
| MODEL_QUEUE_TIMEOUT_S | 0.05 | Ожидание слота в секундах до 503 с Retry-After |

## HTTP API

[Swagger](http://localhost:8000/docs) · [Redpanda Console](http://localhost:8080) · [Prometheus](http://localhost:9090/targets) · [Grafana](http://localhost:3000/d/moderation/moderation)

```bash
API=http://127.0.0.1:8000
id=$(python -c 'import json; print(json.load(open("load/items.json"))[2])')
curl -i "$API/health/ready"
curl -i "$API/predict" -H 'Content-Type: application/json' \
  -d '{"seller_id":10,"is_verified_seller":false,"item_id":42,"name":"Bike","description":"Used","category":3,"images_qty":0}'
curl -i -X POST "$API/simple_predict?item_id=$id"
task=$(curl -fsS "$API/async_predict" -H 'Content-Type: application/json' \
  -H 'X-Request-ID: my-demo-01' -d "{\"item_id\":$id}" | python -c 'import json,sys; print(json.load(sys.stdin)["task_id"])')
curl -i "$API/moderation_result/$task"
```

Повторите GET через несколько секунд. Ответ 202 на создание означает pending, завершённая задача содержит completed и is_violation, ошибка — failed и error_message. Повторный GET читает Redis. Неверный формат полей даёт 400, неизвестный ID — 404. При превышении времени модели синхронный API возвращает 503 с подсказкой про асинхронный путь.

Для проверки закрытия после нагрузочных тестов выполните `curl -i -X POST "$API/close?item_id=$id"`. Закрытие удаляет результаты и запрещает новые задачи. Повторный GET удалённой задачи вернёт 404. Перед новым тестом нагрузки создайте свежий набор ID.

## Архитектура и гарантии

```mermaid
flowchart TD
  A[FastAPI] --> B[Сервис модерации]
  B --> C[Redis]
  B --> D[Модель]
  B --> E[PostgreSQL]
  A --> F[Задача и outbox]
  F --> E
  E --> G[Relay]
  G --> H[Kafka]
  H --> I[Воркер]
  I --> D
  I --> E
  I --> C
  I --> J[DLQ]
```

- `main.py` управляет жизненным циклом. В `routers/` находятся HTTP-контракты и зависимости, в `schemas/` — валидируемые модели. `services/` отвечает за предсказание, ограничение параллелизма и аудит через BackgroundTasks в `logs/predictions.jsonl`.
- `clients/` содержит клиенты PostgreSQL, Redis и Kafka. `repositories/` содержит SQL и операции с данными. `/simple_predict` сначала читает Redis. При промахе один JOIN загружает объявление и продавца. Пул на 10 соединений ограничивает ожидание выдачи до 200 мс. По закону Литтла при 100 RPS удержание соединения на 175 мс потребовало бы 17,5 соединения. Поэтому и API, и воркер освобождают БД до вызова модели.
- Кэш живёт 300 с, чтобы покрыть частый опрос после создания задачи и ограничить время устаревания. Воркер удаляет кэш задачи при изменении статуса. Закрытие инвалидирует результаты и ставит метку closed. Запись через SET NX не позволяет позднему предсказанию перезаписать эту метку. При ошибке Redis чтение идёт в БД, ошибки логируются и учитываются в метриках. При потере инвалидации старый результат может оставаться в восстановленном Redis до TTL. Внешние изменения данных напрямую в SQL также требуют инвалидации.
- Вставки в moderation_results и outbox атомарны. Relay выбирает строки через FOR UPDATE SKIP LOCKED и отмечает их после подтверждения Kafka. Сбой до commit допускает повторную отправку. Воркер проверяет статус и фиксирует event_id в processed_events в транзакции с результатом. Offset подтверждается после обработки. Временные сбои повторяются до трёх попыток с экспоненциальной задержкой и jitter. При постоянной ошибке или исчерпании попыток событие уходит в DLQ. Если DLQ недоступна, offset не подтверждается.
- Для масштабирования запустите ещё два воркера с тем же профилем модели и разными портами метрик. При SIGINT или SIGTERM воркер завершает текущее сообщение до выхода. Для постоянного мониторинга реплик добавьте их адреса в targets job worker.

```bash
WORKER_METRICS_PORT=8011 MODEL_DELAY_MIN_S=.05 MODEL_DELAY_MAX_S=.3 python -m workers.moderation_worker
WORKER_METRICS_PORT=8012 MODEL_DELAY_MIN_S=.05 MODEL_DELAY_MAX_S=.3 python -m workers.moderation_worker
```

В проверке на Kafka три воркера одной группы получили партиции 0, 1 и 2. Задачи 3, 4 и 5 завершились, смещения подтверждены. Проверка распределения и скриншот Consumer Groups для Redpanda Console предусмотрены в [CI](.github/workflows/ci.yml).

## Cron и тесты

```bash
python -m jobs.moderation_monitor
python -m jobs.outbox_cleanup
tail -1 logs/moderation_monitor.log
pytest -q -m "not integration"
pytest -q -m integration
```

В [jobs/crontab.example](jobs/crontab.example) замените `/ABSOLUTE/PATH/TO/moderation-api` на абсолютный путь и добавьте обе строки через `crontab -e`. Если используете нестандартный DATABASE_URL, задайте его и для cron. Каждые 5 минут монитор записывает число и возраст pending и outbox, ошибки за час и признак зависания старше 10 минут. Локальный flock не допускает наложения запусков. Ежечасная очистка под PostgreSQL advisory lock удаляет опубликованные события старше суток и processed_events старше недели.

Unit-тестам не нужны запущенные сервисы. Интеграционные тесты используют PostgreSQL с миграциями и Redis. Для них выделите отдельную БД и Redis DB, особенно при параллельной работе воркеров. Тестовые транзакции откатываются, ключи получают уникальные префиксы. Kafka producer и consumer в pytest заменены моками.

## Мониторинг и отказоустойчивость

Prometheus опрашивает `/metrics` API, воркера и relay на портах 8000, 8001 и 8002 каждые 5 с. На [Targets](http://localhost:9090/targets) проверьте три UP. [Дашборд](observability/grafana/provisioning/dashboards/json/moderation.json) и источник данных подключаются автоматически. Запросы для проверки — `up`, `sum by (path) (rate(http_requests_total[1m]))`, `model_in_flight`, `model_rejected_total`, `outbox_unpublished`. Вне нагрузки некоторые панели остаются пустыми до появления соответствующих событий.

```bash
docker compose exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
docker compose stop redis
curl -i "$API/health/live"
curl -i "$API/health/ready"
curl -i -X POST "$API/simple_predict?item_id=$id"
docker compose start redis
curl -s "$API/metrics" | grep '^cache_requests_total'
```

Liveness не обращается к зависимостям. При отказе Redis readiness возвращает 200 и degraded, при недоступности PostgreSQL — 503. Восстановление кэша не требует перезапуска API. Технические запросы исключены из HTTP-метрик.

## Нагрузочное тестирование

На работающем API с задержкой модели 0,05–0,3 с запустите [k6](load/k6.js). Сценарий constant-arrival-rate берёт случайные ID из seed. Для холодного старта используйте только выделенную тестовую базу Redis. Команда FLUSHDB ниже очищает базу 0 в локальном контейнере. Если указали другой REDIS_URL, выберите соответствующую изолированную базу.

```bash
docker compose exec -T redis redis-cli -n 0 FLUSHDB
for rate in 100 100 650 1000 1400 500 600; do
  docker compose run --rm k6 run -e RATE=$rate -e DURATION=25s /scripts/k6.js
  sleep 6
done
```

[Цели и бюджет ошибок](SLO.md) — не менее 99,5% ответов без 5xx и не менее 99% ответов за 350 мс. При нарушении порогов k6 завершает прогон с ненулевым кодом. В таблице приведены клиентские замеры за 25 секунд на ступень. Последние два прогона уточняют границу после перегрузки. Кэш между ступенями не очищался.

| RATE | RPS факт | p50, мс | p95, мс | p99, мс | Ошибки, % | Hit, % | Пропуски k6 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100, холодный | 99,72 | 1,40 | 268,82 | 295,35 | 0 | 62,22 | 0 |
| 100, тёплый | 100,03 | 1,16 | 8,25 | 233,78 | 0 | 97,20 | 0 |
| 650 | 645,26 | 108,09 | 550,68 | 564,10 | 0 | 99,99 | 118 |
| 1000 | 625,35 | 1577,13 | 1901,50 | 1977,10 | 0 | 100 | 8856 |
| 1400 | 586,80 | 2294,32 | 3402,82 | 4999,99 | 1,35 | 100 | 19762 |
| 500 | 499,99 | 1,09 | 7,64 | 33,01 | 0 | 100 | 0 |
| 600 | 600,00 | 1,20 | 17,12 | 60,95 | 0 | 100 | 0 |

**Последняя успешная ступень — 600 RPS.** При 650 RPS только 63,54% ответов уложились в 350 мс. Процесс API израсходовал 24,85 CPU-с за примерно 25 с. Из 16 133 обращений 16 132 обслужены из кэша, ожиданий пула дольше 200 мс не было. Это указывает на насыщение процесса API при нагрузке около одного ядра. Разделить вклад журналирования, обработки HTTP и переключения задач без профилирования нельзя. При 1400 RPS k6 исчерпал виртуальных пользователей, а 205 запросов завершились клиентским таймаутом. Поэтому на графике сервера может быть 0% ответов 5xx при ненулевой доле ошибок k6.

На холодном старте было 945 промахов, на следующем прогоне — 70. Случайная выборка за первый интервал не охватывает все объявления. В [CSV](docs/results.csv) hit ratio рассчитан по разностям счётчиков hit / (hit + miss) на границах прогона. Панель Grafana показывает тот же показатель за скользящие 30 с. Пропущенные итерации не входят в долю ошибок.

![Grafana при RATE=1400](docs/screenshots/dashboard.png)

### Ограничение числа вызовов модели

[Второй сценарий](load/bulkhead.js) вызывает /predict без кэша. Он задаёт 1000 RPS на 20 с и сразу снижает нагрузку до 100 RPS на 10 с. Дважды перезапустите API с MODEL_MAX_CONCURRENCY=0 и 64 при той же задержке и MODEL_QUEUE_TIMEOUT_S=0.05. Для каждого варианта выполните команду ниже.

```bash
docker compose run --rm k6 run -e RATE=1000 /scripts/bulkhead.js
```

| Слоты | Ответы 200 на пике | p99 успешных | Ошибки на пике | Пропуски k6 за тест | Восстановление |
|---|---:|---:|---:|---:|---|
| Без лимита | 16 913 | 3033,25 мс | 0% | 3092 | через 3 с |
| 64 | 7018 | 413,79 мс | 64,91% | 0 | в первую секунду |

Восстановление — начало первого [секундного интервала](docs/bulkhead.csv), с которого p99 успешных запросов ≤350 мс и ошибки ≤0,5% до конца проверки. Без ограничения p99 в первые три секунды составил 1693, 1194 и 485 мс. С лимитом в первом интервале p99 составил 294 мс без ошибок. На пике все 12 983 отказа имели статус 503 и Retry-After. Счётчик model_rejected_total совпал с этим числом. Лимит сократил хвост задержки, но обе цели на пике нарушены. При средней длительности 175 мс 64 слота дают теоретически около 366 вызовов/с.

### Проверка burn rate

На отдельной истории Prometheus вызовите сбои модели. Чтобы попадания в кэш не скрыли ошибки, для API укажите неиспользуемый порт Redis. Запустите команды в отдельных терминалах после остановки предыдущего API.

```bash
MODEL_FAILURE_RATE=.2 MODEL_DELAY_MIN_S=.05 MODEL_DELAY_MAX_S=.3 REDIS_URL=redis://127.0.0.1:6399 python -m uvicorn main:app --host 0.0.0.0
docker compose run --rm k6 run -e RATE=15 -e DURATION=105s /scripts/k6.js
```

[SimplePredictErrorBudgetBurn](observability/prometheus/alerts.yml) переходит в firing после минуты непрерывного превышения 7,2% ошибок на обоих окнах 1 ч и 5 мин. На свежей истории Prometheus использует имеющиеся точки. При большом предшествующем трафике прогон может потребоваться продлить. В эксперименте получили 317 ошибок на 1576 запросов. После проверки верните обычные настройки API.

![Сработавший алерт Prometheus](docs/screenshots/alert.png)

## Сквозная трассировка

API берёт X-Request-ID или генерирует UUID, возвращает его клиенту и записывает в outbox.trace_id. Relay переносит его в заголовок Kafka trace_id. Воркер устанавливает ContextVar на время обработки и подтверждения сообщения, затем сбрасывает контекст. В JSON-логах служебные строки имеют trace_id=null. В лейблы метрик идентификаторы не попадают.

В [скринкасте](docs/demo.mp4) объявлению 3 соответствовала задача 2. Для повторной проверки используйте открытое объявление из своего seed и новый идентификатор.

```bash
curl -i http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' \
  -H 'X-Request-ID: final-demo-24' -d '{"item_id":3}'
grep -H 'final-demo-24' logs/{api,relay,worker}.log
```

API вернул HTTP 202 и `{"task_id":2,"status":"pending"}`. В Kafka сообщение было прочитано из moderation.requests, partition 2, offset 1. По одной строке для каждого процесса из этого прогона приведено ниже.

```text
logs/api.log:{"time": "2026-12-19T20:03:50.618278+00:00", "level": "INFO", "logger": "routers.tasks", "trace_id": "final-demo-24", "message": "Queued task_id=2"}
logs/relay.log:{"time": "2026-12-19T20:03:51.610082+00:00", "level": "INFO", "logger": "__main__", "trace_id": "final-demo-24", "message": "Published task_id=2"}
logs/worker.log:{"time": "2026-12-19T20:03:51.913721+00:00", "level": "INFO", "logger": "__main__", "trace_id": "final-demo-24", "message": "Moderation completed task_id=2"}
```

GET /moderation_result/2 вернул `{"task_id":2,"status":"completed","is_violation":true,"error_message":null}`. Повторный GET увеличил счётчик hit с 3 до 4, miss остался равен 2.

## Среда проверки

На стенде без Docker процессы запускались напрямую. Использованы Python 3.12, один процесс API Uvicorn, PostgreSQL 17.12, Redis 7.4.2, Apache Kafka 3.9.1, Prometheus 2.54.1, Grafana 11.1.4 и k6 0.54.0. Генератор и API делили ресурсы одного хоста. Адреса сбора и datasource для локального запуска заменены на loopback. Нагрузочный тест с ошибками запускался в отдельном экземпляре Prometheus. В репозитории настроены PostgreSQL 16 и Redpanda. Конфигурация Compose проверена через `docker compose --profile load config -q`. Результаты замеров относятся к локальному стенду.

Остановка стенда — Ctrl+C в терминалах, затем `docker compose down`. Данные PostgreSQL, Redpanda и Prometheus остаются в именованных томах.
