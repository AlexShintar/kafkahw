package ru.otus.hw;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.function.Consumer;

public class TransactionalProducerApp {

    private static final Logger log = LoggerFactory.getLogger(TransactionalProducerApp.class);

    private static final Properties BASE_PRODUCER_CONFIG = new Properties() {{
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"); // ← Верный порт
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        put(ProducerConfig.ACKS_CONFIG, "all");
    }};

    public static void main(String[] args) {
        produce();
    }

    public static void produce() {
        log.info("Запуск Producer...\n");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                configure(BASE_PRODUCER_CONFIG,
                        p -> p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "my-transactional-id")))) {
            producer.initTransactions();

            log.info("--- Транзакция #1 (commit) ---");
            producer.beginTransaction();
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>("topic1", "committed-" + i));
                producer.send(new ProducerRecord<>("topic2", "committed-" + i));
            }
            producer.commitTransaction();
            log.info("✓ 10 сообщений подтверждены\n");

            log.info("--- Транзакция #2 (abort) ---");
            producer.beginTransaction();
            for (int i = 0; i < 2; i++) {
                producer.send(new ProducerRecord<>("topic1", "aborted-" + i));
                producer.send(new ProducerRecord<>("topic2", "aborted-" + i));
            }
            producer.abortTransaction();
            log.info("✓ 4 сообщения отменены\n");

            log.info("Producer завершил работу.");
        } catch (Exception e) {
            log.error("Критическая ошибка Producer: {}", e.getMessage());
        }
    }

    public static Properties configure(Properties base, Consumer<Properties> appender) {
        Properties props = (Properties) base.clone();
        if (appender != null) appender.accept(props);
        return props;
    }
}
