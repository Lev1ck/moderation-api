# ДЗ 4. Асинхронная модерация

Реализация продолжает ДЗ3 в `hw3/`, без копирования сервиса и модели. Команды ниже выполняются из корня репозитория, если не указано иное.

## Подготовка

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r hw3/requirements.txt
pip install --no-deps yandex-pgmigrate==1.0.13
cd hw3
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
cd ..
```

В трёх отдельных терминалах с активированным виртуальным окружением:

```bash
uvicorn hw3.app:app
```

```bash
python -m jobs.outbox_relay
```

```bash
python -m jobs.moderation_worker
```

Swagger: http://localhost:8000/docs. Redpanda Console: http://localhost:8080.
Настройки: `DATABASE_URL` (по умолчанию PostgreSQL на localhost:5435), `KAFKA_BOOTSTRAP` (localhost:9092). При изменении DSN настройте также `hw3/db/migrations.yml`.

## API

Для существующего объявления:

```bash
curl -X POST http://localhost:8000/async_predict -H 'Content-Type: application/json' -d '{"item_id":1}'
curl http://localhost:8000/moderation_result/1
```

Подставьте фактические item_id и полученный task_id. Первый запрос возвращает HTTP 202 и {"task_id":1,"status":"pending"}. Второй возвращает task_id, status, is_violation, error_message. Статусы: pending, completed, failed. Некорректный ID — 400, отсутствующая запись — 404. Старые /predict и /simple_predict сохраняют контракт.

## Надёжность

Создание задачи и события выполняется в одной транзакции PostgreSQL. Relay блокирует неопубликованные строки через FOR UPDATE SKIP LOCKED и отмечает их после подтверждения Kafka. Повторная доставка возможна при сбое между подтверждением и фиксацией транзакции; worker дедуплицирует события через processed_events в транзакции с результатом. Offset коммитится после фиксации результата или успешной отправки в DLQ и записи failed. При недоступной БД или DLQ offset остаётся незафиксированным. DLQ тоже допускает повторную доставку при сбое между Kafka и PostgreSQL. ID объявления сохраняется без FK, чтобы удаление объявления не уничтожало историю и worker мог выставить failed.

Аудит /predict и /simple_predict выполняется через BackgroundTasks после отправки ответа; при немедленном перезапуске процесса запись может потеряться. Задачи модерации нельзя терять, поэтому для них используются транзакционный outbox и Kafka.

## Мониторинг

```bash
python -m jobs.moderation_monitor
```

Для запуска каждые пять минут добавьте строку из jobs/crontab.example через crontab -e, заменив абсолютный путь и при необходимости задав DATABASE_URL в crontab. Метрики пишутся в logs/moderation_monitor.log, аудит — logs/predictions.jsonl.

## Проверка

```bash
python -m pytest -q tests hw3/tests
python -m pytest -q tests hw3/tests
```

Нужен мигрированный PostgreSQL; Kafka для тестов не требуется. Тесты используют транзакционные фикстуры, мокают producer, consumer и sleep. В CI запускаются старые и новые тесты дважды на PostgreSQL 16.

Для ручной проверки остановите брокер (`cd hw3 && docker compose stop redpanda`), создайте задачу и убедитесь, что она pending. После `docker compose start redpanda` relay должен доставить событие и worker завершить задачу.

## Бонус 1. Чистка outbox

```bash
python -m jobs.outbox_cleanup
```

Скрипт удаляет только записи с `published_at` старше суток и записи `processed_events` старше семи дней; неопубликованные события остаются в БД. Обе операции выполняются в одной транзакции под session-level advisory lock: если другой экземпляр удерживает замок, скрипт сразу выходит с кодом 0. Замок освобождается в finally на том же соединении. В `jobs/crontab.example` добавлен ежечасный запуск. Семидневный срок ограничивает хранение идентификаторов событий; уже финализированные задачи дополнительно защищены проверкой статуса.

## Бонус 2. Graceful shutdown и масштабирование

Worker устанавливает обработчики SIGINT и SIGTERM. При сигнале он перестаёт брать новые сообщения, завершает текущее (включая retry/DLQ), коммитит его offset и закрывает consumer и producer через контекстные менеджеры. При штатном завершении код выхода — 0. Если обработка или commit не удались из-за инфраструктурного сбоя, неподтверждённое сообщение остаётся доступным для повторной доставки. Опрос Kafka с timeout_ms=500 позволяет завершиться и при пустом топике.

Из корня репозитория запустите три процесса:

```bash
mkdir -p logs
python -m jobs.moderation_worker > logs/worker-1.log 2>&1 & W1=$!
python -m jobs.moderation_worker > logs/worker-2.log 2>&1 & W2=$!
python -m jobs.moderation_worker > logs/worker-3.log 2>&1 & W3=$!
docker compose -f hw3/docker-compose.yml exec -T redpanda rpk group describe moderation-worker
```

Откройте http://localhost:8080, Consumer Groups → moderation-worker. После стабилизации группы ожидается по одной партиции moderation.requests у каждого из трёх участников. Конкретное соответствие member ID и номера партиции определяется координатором Kafka.

Скриншот фактического распределения можно получить из артефакта `consumer-groups` workflow [HW4 tests](../../actions/workflows/hw4.yml) (в интерфейсе GitHub: Actions → HW4 tests → последний запуск → Artifacts). CI поднимает Redpanda и Console, запускает три worker, проверяет назначения партиций по ответу Kafka, создаёт и публикует по одной задаче на каждую партицию и проверяет результаты в PostgreSQL и committed offsets. Скриншот делается только после отображения трёх назначенных партиций.

Порядок задач одного объявления в Kafka сохраняется при трёх worker: одинаковый ключ item_id направляет события в одну партицию; внутри одной consumer group партиция назначается одному участнику, который обрабатывает сообщения последовательно, включая ретраи. Это порядок публикации в Kafka, а не строгая гарантия порядка создания записей в PostgreSQL: несколько relay с SKIP LOCKED могут опубликовать события в иной очередности. При ребалансировке и повторной доставке возможна повторная обработка, но запись результата идемпотентна.

Для проверки штатного завершения:

```bash
kill -TERM "$W1"
wait "$W1"
echo $?
kill -INT "$W2"
wait "$W2"
echo $?
kill -TERM "$W3"
wait "$W3"
```
