package ru.otus.hw;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class TransactionalProducerApp {

    private static final Logger log = LoggerFactory.getLogger(TransactionalProducerApp.class);

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "my-transactional-id");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.initTransactions();

            try {
                log.info("\n╔═════════════════════════════════════╗");
                log.info(  "║  ТРАНЗАКЦИЯ #1 (будет ПОДТВЕРЖДЕНА) ║");
                log.info(  "╚═════════════════════════════════════╝");

                producer.beginTransaction();
                int count = 0;

                for (int i = 0; i < 5; i++) {
                    ProducerRecord<String, String> record =
                            new ProducerRecord<>("topic1", "key-" + i, "message-" + i + " (transaction 1)");
                    producer.send(record);
                    count++;
                    log.info("  [{}] → topic1: {}", count, record.value());
                }

                for (int i = 0; i < 5; i++) {
                    ProducerRecord<String, String> record =
                            new ProducerRecord<>("topic2", "key-" + i, "message-" + i + " (transaction 1)");
                    producer.send(record);
                    count++;
                    log.info("  [{}] → topic2: {}", count, record.value());
                }

                producer.commitTransaction();
                log.info("✓ Транзакция #1 подтверждена ({} сообщений)\n", count);

            } catch (Exception e) {
                log.error("✗ Ошибка в транзакции #1", e);
                producer.abortTransaction();
                throw e;
            }

            try {
                log.info("╔═══════════════════════════════════╗");
                log.info("║  ТРАНЗАКЦИЯ #2 (будет ОТМЕНЕНА)   ║");
                log.info("╚═══════════════════════════════════╝");

                producer.beginTransaction();
                int count = 0;

                for (int i = 0; i < 2; i++) {
                    ProducerRecord<String, String> record =
                            new ProducerRecord<>("topic1", "key-" + i, "message-" + i + " (transaction 2 - ABORTED)");
                    producer.send(record);
                    count++;
                    log.info("  [{}] → topic1: {}", count, record.value());
                }

                for (int i = 0; i < 2; i++) {
                    ProducerRecord<String, String> record =
                            new ProducerRecord<>("topic2", "key-" + i, "message-" + i + " (transaction 2 - ABORTED)");
                    producer.send(record);
                    count++;
                    log.info("  [{}] → topic2: {}", count, record.value());
                }

                producer.abortTransaction();
                log.info("✗ Транзакция #2 отменена ({} сообщений)\n", count);

            } catch (Exception e) {
                log.error("✗ Ошибка в транзакции #2", e);
                producer.abortTransaction();
                throw e;
            }

            log.info("╔════════════════════════════════════════╗");
            log.info("║  Producer завершил работу              ║");
            log.info("║  Отправлено: 10 committed + 4 aborted  ║");
            log.info("╚════════════════════════════════════════╝");

        } catch (Exception e) {
            log.error("Критическая ошибка", e);
            System.exit(1);
        }
    }
}
