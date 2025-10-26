# otus-kafka-2025-05-shintar

## Домашнее задание 6

Kafka Connect
Цель:

Научиться разворачивать Kafka Connect и настраивать интеграцию с postgresSQL.

Описание/Пошаговая инструкция выполнения домашнего задания:

Развернуть Kafka Connect, настроить интеграцию с PostgreSQL используя Debezium PostgreSQL CDC Source Connector:

    Запустить Kafka
    Запустить PostgreSQL
    Создать в PostgreSQL тестовую таблицу
    Настроить Debezium PostgreSQL CDC Source Connector
    Запустить Kafka Connect
    Добавить записи в таблицу
    Проверить, что записи появились в Kafka.

---

## Состав решения

- `docker-compose.yml` — PostgreSQL, ZooKeeper, Kafka, Kafka Connect (Debezium), Kafka UI.
- `sql/init.sql` — таблица `public.customers`, пользователь и публикация для CDC.
- `connector-postgres.json` — конфигурация Debezium Postgres Source.

Имена контейнеров/порты (хост):
- Postgres: `postgres-hw6` → `5436`
- ZooKeeper: `zookeeper-hw6` → `2186`
- Kafka: `kafka-hw6` → `9096` (host), `29096` (internal)
- Kafka Connect: `kafka-connect-hw6` REST → `8086`
- Kafka UI: `kafka-ui-hw6` → `8006`

## Быстрый старт

1) Поднять стек
```bash
docker compose up -d
```

2) Проверить готовность (должен ответить Connect)
```bash
curl -fsS http://localhost:8086/ | cat
```

3) Зарегистрировать коннектор
```bash
curl -s -X POST http://localhost:8086/connectors \
  -H 'Content-Type: application/json' \
  -d @connector-postgres.json | jq
```

4) Статус коннектора
```bash
curl -s http://localhost:8086/connectors/pg-customers-connector-hw6/status | jq
```

5) Вставить тестовые данные в Postgres
```bash
# через exec
docker exec -it postgres-hw6 psql -U postgres -d testdb -c \
"INSERT INTO public.customers(full_name,email) VALUES
 ('Alex Shintar','alex@shintar.ru'),
 ('Ash Shin','ash@shintar.ru');"

# или с хоста по порту 5436
psql -h localhost -p 5436 -U postgres -d testdb -c \
"INSERT INTO public.customers(full_name,email) VALUES
 ('Test User','test@example.com');"
```

6) Прочитать события из Kafka
```bash
docker exec -it kafka-hw6 kafka-console-consumer \
  --bootstrap-server kafka-hw6:29092 \
  --topic pg.public.customers \
  --from-beginning \
  --timeout-ms 10000
```

![hw6_1.png](hw6_1.png)
## Что должно получиться

- В топике `pg.public.customers` появятся JSON-события (snapshot и последующие CDC `c/u/d`).  
- В `Kafka UI` (http://localhost:8006) видны кластеры, топики и коннектор.
  ![hw6_2.png](hw6_2.png)
##  Команды

Список топиков:
```bash
docker exec -it kafka-hw6 kafka-topics --bootstrap-server kafka-hw6:29092 --list
```

Обновление/удаление строк (для проверки CDC):
```bash
docker exec -it postgres-hw6 psql -U postgres -d testdb -c \
"UPDATE public.customers SET full_name='Alex S.' WHERE email='alex@shintar.ru';"

docker exec -it postgres-hw6 psql -U postgres -d testdb -c \
"DELETE FROM public.customers WHERE email='ash@shintar.ru';"
```

Удалить коннектор:
```bash
curl -s -X DELETE http://localhost:8086/connectors/pg-customers-connector-hw6 | jq
```

Остановить/удалить стек:
```bash
docker compose down -v
```

## Краткий разбор

- Debezium читает WAL из Postgres (`wal_level=logical`) по публикации `dbz_publication` и пишет в Kafka с префиксом `pg.*`.
- Kafka Connect использует внутренние топики `connect-configs`, `connect-offsets`, `connect-status`.
- Внутренний listener Kafka — `kafka-hw6:29092`, внешний для хоста — `localhost:9096`.
