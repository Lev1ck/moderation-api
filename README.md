# Ad Moderation API

## ДЗ 6. Наблюдаемость и устойчивость

Продолжение ДЗ5. Код API находится в `hw3/app.py`, модель в `services/moderation.py`, фоновые процессы в `jobs/`. [SLO и бюджеты](SLO.md) · [Дашборд](observability/grafana/provisioning/dashboards/json/moderation.json) · [Алерт](observability/prometheus/alerts.yml) · [Сценарий k6](load/k6.js).

### Запуск

Python 3.12 и Docker Compose ≥ 2.20 с поддержкой `include`. Команды выполняются из корня проекта в Bash. Если стенд ДЗ5 ещё запущен, сначала остановите его командой `docker compose -f hw3/docker-compose.yml down`, чтобы освободить порты. Для ДЗ6 Compose создаёт отдельные тома. Анонимный администратор Grafana доступен только на localhost. Стенд предназначен для локальной разработки.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r hw3/requirements.txt
pip install --no-deps yandex-pgmigrate==1.0.13
docker compose up -d --wait
docker compose exec -T redpanda rpk topic create moderation.requests -p 3
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1
(cd hw3 && pgmigrate -d db -t latest migrate)
python -m scripts.seed
```

Создание топиков требуется один раз. Seed добавляет 1000 открытых объявлений и сохраняет их реальные ID в локальный `load/items.json`. Каждый повтор создаёт новый набор. В трёх терминалах активируйте окружение и запустите по одному процессу.

```bash
fastapi dev --host 0.0.0.0
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Точка входа FastAPI задана в `pyproject.toml`. [Swagger](http://localhost:8000/docs), [цели Prometheus](http://localhost:9090/targets), [Grafana → Moderation](http://localhost:3000/d/moderation/moderation). Все три процесса отдают `/metrics` на портах 8000, 8002 и 8001 соответственно. Prometheus опрашивает их каждые 5 секунд. Для дополнительных воркеров задайте разные `WORKER_METRICS_PORT` и добавьте порты в targets.

```bash
python -m pytest -q -m "not integration"
python -m pytest -q -m integration
docker compose exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
```

Для интеграционных тестов нужны миграции, PostgreSQL и Redis. Переменные подключения — `DATABASE_URL`, `REDIS_URL`, `KAFKA_BOOTSTRAP`. Настройки модели читаются при запуске каждого процесса.

| Переменная | По умолчанию | Назначение |
|---|---:|---|
| MODEL_DELAY_MIN_S | 0.1 | Нижняя граница равномерной задержки, с |
| MODEL_DELAY_MAX_S | 6 | Верхняя граница, с |
| MODEL_FAILURE_RATE | 0 | Вероятность ModelError при вызове модели |
| MODEL_TIMEOUT_S | 3 | Дедлайн модели, с |

### Отказы и проверка готовности

Сохранены диапазон задержки ДЗ5 и отсутствие искусственных ошибок по умолчанию. Дедлайн 3 с меняет поведение медленных вызовов. Обе синхронные ручки возвращают 503 с подсказкой про `/async_predict`. Для воспроизведения старого ожидания задайте `MODEL_TIMEOUT_S=7`. Воркер повторяет таймауты и ModelError до трёх попыток, после чего отправляет событие в DLQ.

Пул ограничен 10 соединениями, ожидание выдачи — 200 мс, при исчерпании возвращается 503. По закону Литтла при 100 RPS и среднем удержании соединения 175 мс только на модели понадобилось бы 17,5 соединения. Поэтому API возвращает соединение после чтения объявления, а воркер отдельно читает вход и сохраняет результат с повторной проверкой статуса в транзакции.

`/simple_predict` сначала читает открытое объявление в PostgreSQL. В ключ Redis входят ID и оба признака правила, поэтому закрытое объявление не обслуживается из старого кэша. Попадание экономит вызов модели. Для `/moderation_result` попадание экономит чтение БД. TTL равен 300 с. В отличие от ДЗ5, сбой Redis при инвалидации не откатывает транзакцию. Если Redis восстановит старые данные после пропущенного удаления, сохранённый статус задачи может оставаться устаревшим до истечения TTL.

`/health/live` всегда отдаёт 200. Для `/health/ready` недоступность PostgreSQL означает 503, недоступность только Redis — 200 и `{"status":"degraded","dependency":"redis"}`. Для проверки запустите API с короткими задержками из следующего раздела.

```bash
id=$(python -c 'import json; print(json.load(open("load/items.json"))[0])')
docker compose stop redis
curl -i localhost:8000/health/live
curl -i localhost:8000/health/ready
curl -i -X POST "localhost:8000/simple_predict?item_id=$id"
docker compose start redis
curl -i localhost:8000/health/ready
curl -i -X POST "localhost:8000/simple_predict?item_id=$id"
curl -i -X POST "localhost:8000/simple_predict?item_id=$id"
curl -s localhost:8000/metrics | grep '^cache_requests_total'
```

На локальном стенде при остановке Redis получены 200 и degraded, после восстановления — ok, затем miss и hit без перезапуска API.

### Нагрузочное тестирование

Перезапустите API с указанным профилем. Сценарий использует открытую модель `constant-arrival-rate`, случайный ID из seed и отдельные пороги для обоих SLO. Базовый запуск — `docker compose run --rm k6 run /scripts/k6.js`. Для повторения серии используйте только выделенный тестовый Redis. FLUSHALL удаляет данные всех его баз.

```bash
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 fastapi dev --host 0.0.0.0
```

В другом терминале выполните команды ниже. Первый прогон холодный, второй — по тем же ID без очистки. При превышении порогов k6 завершится с ненулевым кодом.

```bash
docker compose exec -T redis redis-cli FLUSHALL
for rate in 100 100 500 650 800 1600; do
  docker compose run --rm k6 run -e RATE=$rate -e DURATION=30s /scripts/k6.js
  sleep 6
done
```

**На этом стенде 650 RPS — последняя проверенная ступень, прошедшая оба SLO.** При 800 заданных RPS нарушены обе цели. Точная граница между ступенями зависит от среды. Серия по 30 секунд показывает поведение при перегрузке и не доказывает месячную надёжность.

Замеры сделаны на одном хосте без Docker. Использованы один процесс Uvicorn, PostgreSQL 17.12, Redis 7.4.2, Kafka 3.9.1, k6 0.54.0, Prometheus 2.54.1 и Grafana 11.1.4. Для нативного запуска адреса сбора и datasource заменены на loopback. В Compose используются PostgreSQL 16 и Redpanda. Генератор и сервер делили ресурсы хоста.

| RATE | RPS факт | p50, мс | p95, мс | p99, мс | Ошибки, % | Hit за прогон, % | Hit Grafana, % | Пропуски k6 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 (холодный) | 99.61 | 1.78 | 267.61 | 293.39 | 0.00 | 67.81 | 72.99 | 0 |
| 100 (тёплый) | 100.02 | 1.56 | 7.48 | 155.19 | 0.00 | 98.37 | 99.02 | 0 |
| 500 | 499.99 | 1.66 | 38.40 | 132.79 | 0.00 | 99.99 | 100.00 | 0 |
| 650 | 649.40 | 12.44 | 71.56 | 251.74 | 0.41 | 100.00 | 100.00 | 0 |
| 800 | 791.69 | 163.85 | 509.49 | 641.63 | 16.74 | 100.00 | 100.00 | 196 |
| 1600 | 695.19 | 2246.75 | 2844.91 | 4999.94 | 29.47 | 100.00 | 100.00 | 26173 |

[Число запросов, ошибки и данные пула по прогонам](hw6/results.csv). RPS, перцентили и долю ошибок взяли из k6. Cache hit рассчитан по формуле панели Grafana — hit / (hit + miss). Для границ конкретного прогона использованы разности значений счётчиков API до и после нагрузки. Hit Grafana — результат запроса панели на момент окончания каждой ступени. Панель показывает скользящие 30 секунд с шагом сбора 5 секунд, поэтому часть первых промахов холодного старта выпала из окна. Запросы, получившие 503 до обращения к Redis, не входят в знаменатель. Пропуски k6 учитываются отдельно от HTTP-ошибок.

После FLUSHALL было 966 промахов, во втором прогоне — 49. При тех же 100 RPS p95 снизился с 267,61 до 7,48 мс. Первый прогон не запрашивает все 1000 ID, поэтому во втором часть обращений всё ещё запускает модель.

При RATE=650 API потратил 29,09 CPU-с за примерно 30 с нагрузки, 80 запросов получили 503. При RATE=800 пул достиг лимита 10 из 10, было 3 994 ожидания пула дольше 200 мс и 3 985 ответов 503. Все состоявшиеся чтения кэша дали hit. Процесс API использовал примерно одно ядро, очередь за соединениями выросла. Непосредственная причина 503 — дедлайн выдачи соединения. По этим данным нельзя утверждать, что увеличение пула устранит ограничение CPU. При RATE=1600 генератор исчерпал доступные VU, поэтому заданная частота не равна фактической пропускной способности.

![Grafana во время прогона RATE=1600, включая CPU, пул и время ожидания](hw6/screenshots/dashboard.png)

### Проверка burn rate

Запустите эксперимент на чистой истории Prometheus или учитывайте предыдущий час трафика. При большом числе успешных запросов окно 1 ч может оставаться ниже порога. Чтобы не скрывать ошибки модели за попаданиями в кэш, для этого эксперимента укажите API неиспользуемый локальный порт Redis. Запустите две команды в отдельных терминалах.

```bash
MODEL_FAILURE_RATE=0.2 MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 REDIS_URL=redis://127.0.0.1:6399 fastapi dev --host 0.0.0.0
docker compose run --rm k6 run -e RATE=15 -e DURATION=130s /scripts/k6.js
```

В эксперименте 411 из 1951 запросов завершились с ошибкой (21,07%). [Prometheus Alerts](http://localhost:9090/alerts) показал firing после минуты непрерывного превышения на обоих окнах. Prometheus использует уже доступные точки нового ряда, поэтому ждать полный час на новом стенде не пришлось. После эксперимента перезапустите API без переменных fault injection.

![SimplePredictErrorBudgetBurn в состоянии firing](hw6/screenshots/alert.png)

## Контракт /predict

FastAPI-сервис, определяющий наличие нарушения в объявлении.

`POST /predict` принимает JSON с полями `seller_id: int`, `is_verified_seller: bool`, `item_id: int`, `name: str`, `description: str`, `category: int`, `images_qty: int`.
Все поля обязательны. Типы проверяются строго, `images_qty >= 0`, дополнительные поля запрещены.

Результат — **одно JSON-значение boolean**:

- `true` — нарушение есть (продавец не подтверждён и нет изображений);
- `false` — нарушения нет (продавец подтверждён либо есть хотя бы одно изображение).

Поля `seller_id`, `item_id`, `name`, `description`, `category` пока не влияют на результат, но обязательны по контракту API.

## Пример

```bash
curl -X POST http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"seller_id":10,"is_verified_seller":false,"item_id":42,"name":"Bicycle","description":"Used bicycle","category":3,"images_qty":0}'
```

Ответ: `true` (HTTP 200).

Некорректные поля/отсутствующие поля: HTTP 400 с описанием ошибок. Ошибка сервиса: HTTP 500 с безопасным сообщением.

## Предыдущие задания

- [ДЗ 2](hw2/README.md)
- [ДЗ 3](hw3/README.md)
- [ДЗ 4](hw4/README.md)
- [ДЗ 5](hw5/README.md)
