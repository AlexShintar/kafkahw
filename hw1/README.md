# otus-kafka-2025-05-shintar

## Домашнее задание 1

**Тема:** Запуск Kafka

**Цель:** Научиться самостоятельно запускать Kafka (быстрый старт).

### Описание задания

Самостоятельно запустить Kafka по предложенному алгоритму:

1. Установить Java JDK
2. Скачать Kafka с сайта kafka.apache.org и развернуть на локальном диске
3. Запустить Zookeeper
4. Запустить Kafka Broker
5. Создать топик test
6. Записать несколько сообщений в топик
7. Прочитать сообщения из топика

## Решение

### Запуск контейнеров
```shell
cd kafka
docker compose up -d
```
Проверить статус контейнеров:
```shell
docker compose ps
```
### Создать топик
```shell
docker exec -ti hw1-kafka kafka-topics --create --topic test --partitions 1 --replication-factor 1 --bootstrap-server kafka:9092
```

### Получить список топиков
```shell
docker exec -ti hw1-kafka kafka-topics --list --bootstrap-server kafka:9092
```

### Получить описание топика
```shell
docker exec -ti hw1-kafka kafka-topics --describe --topic test --bootstrap-server kafka:9092
```

### Отправить сообщения
```shell
docker exec -ti hw1-kafka kafka-console-producer --topic test --bootstrap-server kafka:9092
```

### Прочитать сообщения
```shell
docker exec -ti hw1-kafka kafka-console-consumer --from-beginning --topic test --bootstrap-server kafka:9092
```
![hw1.png](hw1.png)

### Веб-интерфейс Kafdrop

Для визуального просмотра топиков и сообщений:

http://localhost:9000

![hw1_1.png](hw1_1.png)

### Остановка контейнеров
```shell
docker compose down
```
Для удаления данных вместе с контейнерами:
```shell
docker compose down -v
```