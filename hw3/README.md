# ДЗ 3. Модерация по идентификатору объявления

Из корня репозитория с активированным виртуальным окружением:

```bash
pip install -r hw3/requirements.txt
pip install --no-deps yandex-pgmigrate==1.0.13
cd hw3
docker compose up -d --wait
pgmigrate -d db -t latest migrate
cd ..
uvicorn hw3.app:app --reload
```

`POST /simple_predict?item_id=42` принимает целый идентификатор от 1 до 2147483647. Для существующего объявления ответ совпадает с `/predict`: JSON `true`, если продавец не подтверждён и у объявления нет фотографий, иначе `false`. Для отсутствующего объявления сервис возвращает 404, для некорректного идентификатора — 400.

Миграция создаёт таблицы `users` и `items`. Поле `items.seller_id` ссылается на `users.id`. Метод `ItemRepository.for_prediction` загружает данные одним JOIN. Для создания записей используются `UserRepository.create` и `ItemRepository.create`.

После миграции запустите тесты из корня:

```bash
python -m pytest -q tests hw3/tests
```

Тесты используют PostgreSQL и откатывают транзакцию после каждого сценария. Адрес подключения приложения и тестов можно задать через `DATABASE_URL`.
