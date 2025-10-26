package ru.otus.hw;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

public class TransactionalConsumerApp {

    private static final Logger log = LoggerFactory.getLogger(TransactionalConsumerApp.class);

    private static final Properties CONSUMER_CONFIG = new Properties() {{
        put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"); // ← Верный порт
        put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        put(ConsumerConfig.GROUP_ID_CONFIG, "transactional-consumer-group");
        put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    }};

    public static void main(String[] args) {
        consume();
    }

    public static void consume() {
        log.info("Запуск Consumer (isolation.level=read_committed)...\n");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(CONSUMER_CONFIG)) {
            consumer.subscribe(Arrays.asList("topic1", "topic2"));
            int totalMessages = 0;
            int emptyPollCount = 0;
            while (emptyPollCount < 5) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    emptyPollCount++;
                } else {
                    emptyPollCount = 0;
                    for (ConsumerRecord<String, String> record : records) {
                        totalMessages++;
                        log.info("[{}] {}: {}", totalMessages, record.topic(), record.value());
                    }
                }
            }
            log.info("\nИтого получено сообщений: {}", totalMessages);
            log.info("Ожидалось: 10 (отмененные сообщения не получены)");
            log.info("Consumer завершил работу.");
        } catch (Exception e) {
            log.error("Ошибка Consumer: {}", e.getMessage());
        }
    }
}
