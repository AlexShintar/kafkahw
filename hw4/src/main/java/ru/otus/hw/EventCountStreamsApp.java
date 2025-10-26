package ru.otus.hw;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class EventCountStreamsApp {

    static final String INPUT_TOPIC = "events";
    static final String OUTPUT_TOPIC = "events-session-counts";

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        KTable<Windowed<String>, Long> counts = builder
                .stream(INPUT_TOPIC, Consumed.with(Serdes.String(), Serdes.String()))
                .peek((key, value) -> System.out.println("-> получено: key=" + key + ", value=" + value))
                .groupByKey()
                .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(5)))
                .count()
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()));

        counts.toStream()
                .peek((wk, c) -> System.out.println("✓ Сессия key='" + wk.key() + "': " + c + " событий."))
                .to(OUTPUT_TOPIC,
                        Produced.with(WindowedSerdes.sessionWindowedSerdeFrom(String.class), Serdes.Long()));

        return builder.build();
    }

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "event-count-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);

        Topology topology = buildTopology();
        final CountDownLatch latch = new CountDownLatch(1);

        try (KafkaStreams streams = new KafkaStreams(topology, props)) {
            Runtime.getRuntime().addShutdownHook(new Thread(streams::close, "streams-shutdown-hook"));
            System.out.println("Приложение Kafka Streams запущено. Нажмите Ctrl+C для остановки.");
            streams.start();
            latch.await();
        } catch (Exception e) {
            System.out.println("Ошибка Kafka Streams: " + e.getMessage());
            System.exit(1);
        }
    }
}
