# ДЗ 5. Redis и кэширование предсказаний

Продолжение ДЗ 4 без копирования API, worker или модели. Новые тесты лежат в `hw5/tests`, код сервиса — в существующих модулях `hw3`, `jobs`, `services`.

## Запуск

Из корня репозитория:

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

В трёх терминалах с активированным окружением:

```bash
uvicorn hw3.app:app
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Запускайте каждую команду в отдельном терминале. Swagger: http://localhost:8000/docs. Redis: `REDIS_URL` (по умолчанию redis://localhost:6379/0).

## Кэш

`GET /moderation_result/{task_id}` — единственный путь чтения сохранённого результата для пользователя. Репозиторий сначала обращается в Redis; при попадании не запрашивает даже соединение из PostgreSQL pool. При промахе читает БД и сохраняет JSON в Redis, включая pending, completed и failed. Отсутствующие записи не кэшируются. Ключ — `moderation:result:{task_id}`. TTL 300 секунд ограничивает память и покрывает период частого polling после создания задачи.

При завершении, ошибке и закрытии объявления ключи удаляются внутри PostgreSQL-транзакции до commit. Redis lock по task_id удерживается до commit и используется на cache miss: конкурентный читатель не сможет записать устаревшие данные после удаления ключа. Обработка модели не держит Redis lock; блокировка берётся только на этапе инвалидации. При ошибке Redis транзакция откатывается, API возвращает 503, worker не подтверждает Kafka offset. Redis и PostgreSQL не образуют распределённую транзакцию; lock имеет защитный timeout 60 секунд, поэтому для production нужны дополнительные гарантии при очень долгих транзакциях, потере Redis или сетевых разделениях.

`POST /predict` и `POST /simple_predict` вычисляют результат без сохранения в БД, поэтому кэш сохранённых задач к ним не применяется. Для всех путей вычисления добавлен неблокирующий sleep от 100 мс до 6 секунд; тесты мокают его. Кэшированный GET не запускает модель и не выполняет запрос в PostgreSQL.

## Закрытие

```bash
curl -X POST 'http://localhost:8000/close?item_id=1'
```

Ответ true (200), неизвестный ID — 404, некорректный ID — 400. Повторное закрытие существующего объявления идемпотентно. В одной транзакции выставляется is_closed и удаляются все moderation_results объявления; Redis очищается до commit. Новые /simple_predict и /async_predict для закрытого объявления отклоняются (404). Уже опубликованное событие Kafka безопасно пропускается, если задача удалена при закрытии. Outbox и история обработанных событий остаются до обычной чистки. /predict — прежний stateless endpoint, не проверяет наличие объявления в БД.

## Проверка

```bash
pytest -m "not integration"
pytest -m integration
pytest hw5/tests -m "not integration"
pytest hw5/tests -m integration
```

Для интеграционных тестов нужны мигрированный PostgreSQL и Redis. Kafka мокается, как в ДЗ 4. Unit-тесты проверяют cache hit/miss, аргументы вызовов, отсутствие запроса к БД при попадании, инвалидацию, rollback, закрытие и задержку. Integration-тесты используют настоящий Redis, проверяют TTL, сериализацию, удаление, конкурентные промахи, worker, закрытие и ошибки Redis. Тестовые ключи изолированы по уникальному префиксу, база использует транзакционные фикстуры. CI запускает unit и integration отдельно и сохраняет проверку масштабирования worker из ДЗ 4.

Для ручной демонстрации создайте объявление и задачу по инструкции ДЗ 4. Подставьте task_id из ответа:

```bash
curl -w '\n%{time_total}s\n' http://localhost:8000/moderation_result/1
curl -w '\n%{time_total}s\n' http://localhost:8000/moderation_result/1
docker compose -f hw3/docker-compose.yml exec redis redis-cli GET moderation:result:1
docker compose -f hw3/docker-compose.yml exec redis redis-cli TTL moderation:result:1
```

После закрытия объявления GET возвращает 404 и ключ отсутствует. Для сравнения latency кэшированного и некэшированного GET учтите, что задержка относится к фактическому вычислению модели, а не к чтению готового результата из PostgreSQL.
