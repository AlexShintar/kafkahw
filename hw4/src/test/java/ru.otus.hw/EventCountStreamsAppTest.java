package ru.otus.hw;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.WindowedSerdes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static ru.otus.hw.EventCountStreamsApp.INPUT_TOPIC;
import static ru.otus.hw.EventCountStreamsApp.OUTPUT_TOPIC;

class EventCountStreamsAppTest {

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, String> inputTopic;
    private TestOutputTopic<Windowed<String>, Long> outputTopic;

    @BeforeEach
    void setUp() {
        Topology topology = EventCountStreamsApp.buildTopology();

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        testDriver = new TopologyTestDriver(topology, props);

        inputTopic = testDriver.createInputTopic(
                INPUT_TOPIC,
                Serdes.String().serializer(),
                Serdes.String().serializer()
        );

        outputTopic = testDriver.createOutputTopic(
                OUTPUT_TOPIC,
                WindowedSerdes.sessionWindowedSerdeFrom(String.class).deserializer(),
                Serdes.Long().deserializer()
        );
    }

    @AfterEach
    void tearDown() {
        if (testDriver != null) testDriver.close();
    }

    @Test
    void shouldProduceFinalCountsWithoutNulls() {
        // первая сессия: 2 события
        inputTopic.pipeInput("user1", "login", Instant.parse("2025-10-26T10:00:00Z"));
        inputTopic.pipeInput("user1", "click", Instant.parse("2025-10-26T10:01:00Z"));

        // разрыв 6 минут -> закрывает первую, начинает вторую (1 событие)
        inputTopic.pipeInput("user1", "re-login", Instant.parse("2025-10-26T10:07:00Z"));

        // продвигаем stream-time за предел 5 минут после 10:07
        inputTopic.pipeInput("watermark", "tick", Instant.parse("2025-10-26T10:13:00Z"));

        var results = outputTopic.readKeyValuesToList();

        // теперь есть финальные значения обеих сессий
        assertThat(results.stream().anyMatch(kv -> kv.key.key().equals("user1") && kv.value == 2L)).isTrue();
        assertThat(results.stream().anyMatch(kv -> kv.key.key().equals("user1") && kv.value == 1L)).isTrue();
    }
}
