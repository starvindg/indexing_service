package com.example.indexing.decode;

import com.example.indexing.config.AppKafkaProperties;
import com.example.indexing.consumer.InvalidPayloadException;
import com.example.indexing.order.Order;
import com.example.indexing.order.OrderEventParser;
import com.example.indexing.testdata.MockData;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.core.io.DefaultResourceLoader;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class PayloadDecodersTest {

    private static final String JSON_TOPIC = "orders.json";
    private static final String AVRO_TOPIC = "orders.avro";

    private final JsonMapper json = JsonMapper.builder().build();
    private final OrderEventParser parser = new OrderEventParser();
    private final PayloadDecoders decoders = new PayloadDecoders(props(), json, new DefaultResourceLoader());

    public static AppKafkaProperties props() {
        return new AppKafkaProperties(
                List.of(new AppKafkaProperties.InputTopic(JSON_TOPIC, PayloadFormat.JSON, AvroSchemaSource.GLUE_SCHEMA_REGISTRY),
                        new AppKafkaProperties.InputTopic(AVRO_TOPIC, PayloadFormat.AVRO, AvroSchemaSource.SCHEMA_FILE)),
                "out", new AppKafkaProperties.DeadLetter("dlq", 1000), 1000,
                new AppKafkaProperties.Avro(null, null, "classpath:avro/order-event.avsc"));
    }

    private Order order(String topic, byte[] value) {
        Order o = parser.parse(decoders.decode(topic, value), new Order.Source(topic, 0, 0));
        // Source differs by topic; compare everything else.
        return new Order(o.orderId(), o.status(), o.productId(), o.productName(), o.productCategory(), o.quantity(),
                o.unitPrice(), o.amount(), o.currency(), o.purchaseDate(), o.eventTime(), o.customerId(),
                o.customerName(), o.customerEmail(), o.customerPhone(), o.shippingAddress(), o.paymentMethod(),
                o.salesChannel(), null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"order-valid-full", "order-valid-minimal", "order-status-update"})
    void avroAndJsonVersionsOfAnOrderParseToTheSameOrder(String name) {
        Order fromJson = order(JSON_TOPIC, MockData.json(name + ".json"));
        Order fromAvro = order(AVRO_TOPIC, MockData.avro(name + ".bin"));
        assertThat(fromAvro).isEqualTo(fromJson);
    }

    @Test
    void avroContainerFileHoldsTheThreeValidOrders() throws IOException {
        try (var reader = new DataFileReader<GenericRecord>(
                new SeekableByteArrayInput(MockData.avro("orders.avro")), new GenericDatumReader<>())) {
            List<String> ids = new java.util.ArrayList<>();
            reader.forEach(r -> ids.add(r.get("orderId").toString()));
            assertThat(ids).containsExactly("ORD-1001", "ORD-1002", "ORD-1001");
        }
    }

    @Test
    void malformedJsonIsAPoisonMessage() {
        assertThatThrownBy(() -> decoders.decode(JSON_TOPIC, MockData.json("order-malformed.json")))
                .isInstanceOf(InvalidPayloadException.class);
    }

    @Test
    void malformedAvroIsAPoisonMessage() {
        assertThatThrownBy(() -> decoders.decode(AVRO_TOPIC, MockData.avro("order-malformed.bin")))
                .isInstanceOf(InvalidPayloadException.class);
    }

    @Test
    void unknownTopicIsRejected() {
        assertThatThrownBy(() -> decoders.decode("not-configured", new byte[0]))
                .isInstanceOf(IllegalStateException.class);
    }
}
