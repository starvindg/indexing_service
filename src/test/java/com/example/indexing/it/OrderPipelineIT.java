package com.example.indexing.it;

import com.example.indexing.config.KafkaErrorHandlingConfig;
import com.example.indexing.dlq.DlqReplayService;
import com.example.indexing.dlq.ReplayResult;
import com.example.indexing.order.Order;
import com.example.indexing.order.OrderRepository;
import com.example.indexing.testdata.MockData;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * End to end against an in-memory Kafka broker, using the mock JSON and Avro data.
 * Aurora is replaced by a mock repository (no Docker here); OrderRepositoryIT-style tests against
 * real Postgres can be added with Testcontainers.
 */
@SpringBootTest
@ActiveProfiles("test")
@DirtiesContext
@EmbeddedKafka(partitions = 1, topics = {"it.orders.json", "it.orders.avro", "it.orders.indexed", "it.orders.dlq"})
class OrderPipelineIT {

    @Autowired
    KafkaTemplate<String, byte[]> template;
    @Autowired
    EmbeddedKafkaBroker broker;
    @Autowired
    DlqReplayService replay;
    @Autowired
    JsonMapper json;
    @MockitoBean
    OrderRepository repository;

    private Consumer<String, byte[]> output;
    private Consumer<String, byte[]> dlq;

    @BeforeEach
    void setUp() {
        when(repository.upsert(any())).thenReturn(true);
        output = consumer("it.orders.indexed");
        dlq = consumer("it.orders.dlq");
    }

    @AfterEach
    void tearDown() {
        output.close();
        dlq.close();
    }

    private Consumer<String, byte[]> consumer(String topic) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "it-" + UUID.randomUUID(), false);
        props.put("auto.offset.reset", "latest");
        Consumer<String, byte[]> c = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new ByteArrayDeserializer()).createConsumer();
        broker.consumeFromAnEmbeddedTopic(c, topic);
        return c;
    }

    /** Reads until it has {@code expected} records with one of the given keys (other tests share the topics). */
    private static List<ConsumerRecord<String, byte[]>> drain(Consumer<String, byte[]> c, int expected, String... keys) {
        var wanted = java.util.Set.of(keys);
        List<ConsumerRecord<String, byte[]>> got = new ArrayList<>();
        long deadline = System.currentTimeMillis() + 30_000;
        while (got.size() < expected && System.currentTimeMillis() < deadline) {
            c.poll(Duration.ofMillis(200)).forEach(r -> {
                if (wanted.contains(r.key())) {
                    got.add(r);
                }
            });
        }
        return got;
    }

    private static String header(ConsumerRecord<?, ?> r, String name) {
        var h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Test
    void validJsonAndAvroOrdersAreStoredAndPublishedAndBadOnesAreDeadLettered() throws Exception {
        template.send("it.orders.json", "ORD-1001", MockData.json("order-valid-full.json"));
        template.send("it.orders.avro", "ORD-1002", MockData.avro("order-valid-minimal.bin"));
        template.send("it.orders.json", "bad-1", MockData.json("order-malformed.json"));
        template.send("it.orders.avro", "bad-2", MockData.avro("order-malformed.bin"));
        template.send("it.orders.json", "ORD-1003", MockData.json("order-missing-fields.json"));

        var published = drain(output, 2, "ORD-1001", "ORD-1002");
        assertThat(published).extracting(ConsumerRecord::key).containsExactlyInAnyOrder("ORD-1001", "ORD-1002");
        JsonNode avroOrder = json.readTree(published.stream().filter(r -> r.key().equals("ORD-1002")).findFirst().orElseThrow().value());
        assertThat(avroOrder.path("amount").decimalValue()).isEqualByComparingTo("37.50");
        assertThat(avroOrder.path("source").path("topic").asString()).isEqualTo("it.orders.avro");

        verify(repository, timeout(5000)).upsert(argThat(o -> o.orderId().equals("ORD-1001")));
        verify(repository, timeout(5000)).upsert(argThat(o -> o.orderId().equals("ORD-1002")));

        var dead = drain(dlq, 3, "bad-1", "bad-2", "ORD-1003");
        assertThat(dead).hasSize(3);
        for (var r : dead) {
            assertThat(header(r, KafkaErrorHandlingConfig.HEADER_REASON)).isEqualTo("POISON");
            assertThat(header(r, KafkaHeaders.DLT_ORIGINAL_TOPIC)).startsWith("it.orders.");
            assertThat(header(r, KafkaHeaders.DLT_EXCEPTION_FQCN)).isNotBlank();
        }
        // Original bytes are kept unchanged, Avro included.
        assertThat(dead.stream().filter(r -> r.key().equals("bad-2")).findFirst().orElseThrow().value())
                .isEqualTo(MockData.avro("order-malformed.bin"));
    }

    @Test
    void anOrderThatKeepsFailingIsRetriedThenDeadLetteredAndCanBeReplayedManually() throws Exception {
        doThrow(new TransientDataAccessResourceException("Aurora unavailable"))
                .when(repository).upsert(argThat(o -> o != null && o.orderId().equals("ORD-2001")));

        byte[] event = new String(MockData.json("order-status-update.json"), StandardCharsets.UTF_8)
                .replace("ORD-1001", "ORD-2001").getBytes(StandardCharsets.UTF_8);
        template.send("it.orders.json", "ORD-2001", event);

        var dead = drain(dlq, 1, "ORD-2001");
        assertThat(dead).hasSize(1);
        assertThat(header(dead.getFirst(), KafkaErrorHandlingConfig.HEADER_REASON)).isEqualTo("RETRIES_EXHAUSTED");
        verify(repository, atLeastOnce()).upsert(any(Order.class));

        // Aurora is back: reprocess the DLQ by hand.
        reset(repository);
        when(repository.upsert(any())).thenReturn(true);

        ReplayResult result = replay.replay(100);

        assertThat(result.reprocessed()).isGreaterThanOrEqualTo(1);
        verify(repository).upsert(argThat(o -> o.orderId().equals("ORD-2001") && o.status().equals("SHIPPED")
                && o.source().topic().equals("it.orders.json")));
        assertThat(drain(output, 1, "ORD-2001")).hasSize(1);
    }
}
