# otus-kafka-2025-05-shintar

## Домашнее задание 4

## Условие задачи
Запустить Kafka и создать топик: `events`.

Разработать приложение Kafka Streams, которое подсчитывает количество событий с одинаковыми ключами (**key**) в рамках **сессии 5 минут**.

Для проверки использовать **console producer** и наблюдать результат в логах приложения (stdout).

---

### 1) Поднять брокер и создать топик
```bash
docker compose up -d
```

### 2) Сборка и тесты
```bash
mvn -q test
mvn -q -DskipTests package
```

### 3) Запуск приложения
```bash
java -cp target/hw3-0.0.1-SNAPSHOT.jar ru.otus.hw.EventCountStreamsApp)
```

### 4) Отправка тестовых сообщений (console-producer)
```bash
docker exec -it kafka bash -lc 'kafka-console-producer   --bootstrap-server kafka:29092   --topic events   --property parse.key=true   --property key.separator=:'
# Примеры ввода в консоль продюсера:
# user1:login
# user1:click
# user1:re-login
# user2:view
# user2:add-to-cart
```

> Сессия закрывается, если между событиями с одним и тем же key прошло **более 5 минут** (по timestamp сообщений).
> В консоли приложения будут строки вида:  
> `✓ Сессия key='user1': 2 событий.`

---

![hw4.png](hw4.png)