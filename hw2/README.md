# otus-kafka-2025-05-shintar

## Домашнее задание 2

---

## Условия 

**kraft и kafka. Настройка безопасности**  

**Цель:**  
Научиться разворачивать kafka с помощью kraft и самостоятельно настраивать безопасность.

**Описание/Пошаговая инструкция выполнения домашнего задания:**  
Развернуть Kafka с Kraft и настроить безопасность:

- Запустить Kafka с Kraft:
  - Сгенерировать UUID кластера
  - Отформатировать папки для журналов
  - Запустить брокер
- Настроить аутентификацию SASL/PLAIN. Создать трёх пользователей с произвольными именами.
- Настроить авторизацию. Создать топик. Первому пользователю выдать права на запись в этот топик. Второму пользователю выдать права на чтение этого топика. Третьему пользователю не выдавать никаких прав на этот топик.
- От имени каждого пользователя выполнить команды:
  - Получить список топиков
  - Записать сообщения в топик
  - Прочитать сообщения из топика

---

## 1. Подготовка

```bash
docker compose up -d
docker ps | grep kafka-hw2
```

---

## 2. Запуск Kafka

**Сгенерировать UUID кластера**
```bash
docker exec -ti kafka-hw2 bash -lc 'kafka-storage random-uuid'
```

**Отформатировать хранилище (подставить свой UUID)**
```bash
docker exec -ti kafka-hw2 bash -lc 'kafka-storage format -t <CLUSTER_ID> -c /etc/kafka/server.properties'
```
---

**Запустить брокер**
```bash
docker exec -d kafka-hw2 kafka-server-start /etc/kafka/server.properties
```

---

## 3. Аутентификация SASL/PLAIN
- Пользователи заданы **на стороне брокера** в `config/server-sasl.properties` (монтируется в контейнер как `/etc/kafka/server.properties`):
  - `admin` — суперпользователь
  - `userWrite` — запись
  - `userRead` — чтение
  - `userNoAccess` — без прав
- Клиентские профили: `config/clients/*.properties` (монтируются как `/configs/*.properties`).

---

## 4. Авторизация (ACL) и топик

**Создать топик `events`**
```bash
docker exec -ti kafka-hw2 bash -lc   'kafka-topics --bootstrap-server localhost:9092    --command-config /configs/admin.properties    --create --topic events --partitions 1 --replication-factor 1'
```

**Назначить ACL для пользователей**
```bash
# userWrite → права записи
docker exec -ti kafka-hw2 bash -lc   'kafka-acls --bootstrap-server localhost:9092    --command-config /configs/admin.properties    --add --allow-principal User:userWrite --producer --topic events'

# userRead → права чтения
docker exec -ti kafka-hw2 bash -lc   'kafka-acls --bootstrap-server localhost:9092    --command-config /configs/admin.properties    --add --allow-principal User:userRead --consumer --topic events --group readers'
```

**Проверка ACL**
```bash
docker exec -ti kafka-hw2 bash -lc   'kafka-acls --bootstrap-server localhost:9092    --command-config /configs/admin.properties --list --topic events'

docker exec -ti kafka-hw2 bash -lc   'kafka-acls --bootstrap-server localhost:9092    --command-config /configs/admin.properties --list --cluster'
```
Скриншот: ![hw2_1.png](hw2_1.png)

---

## 5. Проверки от имени каждого пользователя

### Список топиков
```bash
docker exec -ti kafka-hw2 bash -lc 'kafka-topics --bootstrap-server localhost:9092 --command-config /configs/userWrite.properties --list'
docker exec -ti kafka-hw2 bash -lc 'kafka-topics --bootstrap-server localhost:9092 --command-config /configs/userRead.properties  --list'
docker exec -ti kafka-hw2 bash -lc 'kafka-topics --bootstrap-server localhost:9092 --command-config /configs/userNoAccess.properties --list'
```

### Запись сообщений в `events`
```bash
# userWrite — OK
docker exec -ti kafka-hw2 bash -lc   'echo "msg-from-userWrite" | kafka-console-producer --bootstrap-server localhost:9092    --producer.config /configs/userWrite.properties --topic events'

# userRead — отказ
docker exec -ti kafka-hw2 bash -lc   'echo "test" | kafka-console-producer --bootstrap-server localhost:9092    --producer.config /configs/userRead.properties --topic events'

# userNoAccess — отказ
docker exec -ti kafka-hw2 bash -lc   'echo "test" | kafka-console-producer --bootstrap-server localhost:9092    --producer.config /configs/userNoAccess.properties --topic events'
```
Скриншот: ![hw2_2.png](hw2_2.png)

### Чтение сообщений из `events`
```bash
# userRead — OK
docker exec -ti kafka-hw2 bash -lc   'kafka-console-consumer --bootstrap-server localhost:9092    --consumer.config /configs/userRead.properties    --topic events --group readers --from-beginning --timeout-ms 3000'

# userWrite — отказ
docker exec -ti kafka-hw2 bash -lc   'kafka-console-consumer --bootstrap-server localhost:9092    --consumer.config /configs/userWrite.properties    --topic events --group readers --from-beginning --timeout-ms 3000'

# userNoAccess — отказ
docker exec -ti kafka-hw2 bash -lc   'kafka-console-consumer --bootstrap-server localhost:9092    --consumer.config /configs/userNoAccess.properties    --topic events --group readers --from-beginning --timeout-ms 3000'
```
Скриншот: ![hw2_3.png](hw2_3.png)

---