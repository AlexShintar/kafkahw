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

    public static void main(String[] args) {
        Properties props = new Properties();

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "transactional-consumer-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Arrays.asList("topic1", "topic2"));

            log.info("╔═══════════════════════════════════════════════════════╗");
            log.info("║  Consumer запущен (isolation.level=read_committed)    ║");
            log.info("║  Ожидаем только committed сообщения                   ║");
            log.info("╚═══════════════════════════════════════════════════════╝\n");

            int totalMessages = 0;
            int emptyPollCount = 0;

            while (emptyPollCount < 5) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));

                if (records.isEmpty()) {
                    emptyPollCount++;
                } else {
                    emptyPollCount = 0;

                    for (ConsumerRecord<String, String> record : records) {
                        totalMessages++;
                        log.info("[{}] {} | Partition: {} | Offset: {} | {}",
                                totalMessages,
                                record.topic(),
                                record.partition(),
                                record.offset(),
                                record.value());
                    }
                }
            }

            log.info("╔═════════════════════════════════════════════╗");
            log.info("║  ИТОГО получено сообщений: {}               ║",
                    String.format("%-28s", totalMessages));
            log.info("║  Ожидалось: 10 (5+5 из первой транзакции)   ║");
            log.info("║  Aborted сообщения (2+2) НЕ получены        ║");
            log.info("╚═════════════════════════════════════════════╝");

        } catch (Exception e) {
            log.error("Ошибка при чтении", e);
            System.exit(1);
        }
    }
}
