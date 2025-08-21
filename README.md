WB Orders Demo (Go + Kafka + Postgres + Cache + Web UI)
Демонстрационный сервис: читает заказы из Kafka, сохраняет в PostgreSQL, кэширует в памяти и отдаёт через HTTP API и простую веб‑страницу.

Стек: Go (net/http), Apache Kafka (Confluent), PostgreSQL, HTML/JS.

Возможности
Онлайн обработка сообщений из Kafka (consumer в отдельной горутине)

Сохранение заказа в PostgreSQL (JSONB-колонки)

In‑memory кэш для быстрых повторных запросов

Восстановление кэша при старте из БД (опционально, если добавишь)

HTTP API: GET /order/{order_uid}

Веб‑интерфейс: статическая страница web/index.html

Структура проекта
cmd/app — HTTP‑сервер + consumer

cmd/producer — простой продюсер для отправки model.json в Kafka

internal/cache — кэш заказов

internal/kafka — consumer Kafka

internal/repository — доступ к PostgreSQL

pkg/models — модель данных заказа

web/ — статическая страница интерфейса

docker-compose.yml — ZooKeeper + Kafka

migrations/ — SQL‑миграции (если применяешь отдельно)

model.json — пример заказа для отправки через продюсер

Требования
Go 1.21+

Docker, Docker Compose

Локальный PostgreSQL в контейнере pg14 (или свой DSN)

Быстрый старт
Поднять инфраструктуру

В каталоге с docker-compose.yml:

docker compose up -d

Если PostgreSQL у тебя в отдельном контейнере:

docker start pg14

Проверить порты:

nc -zv localhost 2181

nc -zv localhost 29092

nc -zv localhost 5432

Настроить окружение

Создай файл configs/dev.env (в репо он игнорируется) со значениями:

POSTGRES_DSN=host=localhost port=5432 dbname=orders_db user=postgres password=postgres sslmode=disable
KAFKA_BROKERS=localhost:29092
KAFKA_TOPIC=orders
KAFKA_GROUP_ID=orders-consumer
HTTP_PORT=8081

Примечание: В docker-compose Kafka настроена с двумя listener-ами: для хоста используем localhost:29092. Если изменишь advertised listeners на 9092, то укажи KAFKA_BROKERS=localhost:9092.

Запустить сервер

go run ./cmd/app

Ожидаемые логи:

DB connected

Kafka consumer started: topic=orders group=...

Starting server on: 8081

Отправить заказ в Kafka

Подготовь model.json (валидный заказ с order_uid).

Запусти продюсер:

KAFKA_BROKERS=localhost:29092 KAFKA_TOPIC=orders go run ./cmd/producer -file model.json

Ожидается “message sent” в продюсере и в сервере: “Kafka: order saved and cached uid=...”.

Проверить API и веб‑страницу

API:

curl http://localhost:8081/order/<order_uid>

Первый раз: cache miss в логах, второй: cache hit

Веб‑UI:

Открой http://localhost:8081/

Введи order_uid и нажми “Показать” (или “Demo UID” → “Показать”)

Полезные команды
Инфраструктура:

Запуск: docker compose up -d

Остановка: docker compose down

Логи Kafka: docker compose logs -f kafka

Список контейнеров: docker ps

Порты:

Kafka (host listener): nc -zv localhost 29092

ZooKeeper: nc -zv localhost 2181

Postgres: nc -zv localhost 5432

БД:

Таблицы: docker exec -it pg14 psql -U postgres -d orders_db -c "\dt"

Схема: docker exec -it pg14 psql -U postgres -d orders_db -c "\d+ orders"

Кол-во записей: docker exec -it pg14 psql -U postgres -d orders_db -c "SELECT count(*) FROM orders;"

Сервер:

Запуск: go run ./cmd/app

Если порт 8081 занят: lsof -i :8081 → kill <PID>

Продюсер:

Отправка: KAFKA_BROKERS=localhost:29092 KAFKA_TOPIC=orders go run ./cmd/producer -file model.json

Частые проблемы
address already in use :8081 — сервер уже запущен, освободи порт: lsof -i :8081 → kill <PID>.

lookup kafka: no such host — клиент пытается подключиться к имени kafka:9092 с хоста; для хоста используй localhost:29092.

Unknown Topic Or Partition — создай топик внутри контейнера или включи автосоздание:

docker exec -it kafka bash

kafka-topics --bootstrap-server localhost:9092 --create --topic orders --partitions 1 --replication-factor 1

или в docker-compose добавить KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

context deadline exceeded — чаще всего из‑за неправильных advertised listeners/портов (используй 29092 как в compose).

Как остановить проект
Остановить сервер: Ctrl+C (в окне, где он запущен)

Остановить инфраструктуру: docker compose down

Остановить PostgreSQL (опционально): docker stop pg14

Примечания по реализации
Кэш хранится в памяти (map + mutex), ускоряет повторные запросы.

Consumer запускается в отдельной горутине; рекомендуется коммитить offset только после успешной записи в БД (at‑least‑once).

Обработка невалидных сообщений: логирование и пропуск.

Восстановление кэша при старте можно реализовать загрузкой последних N заказов из БД.
