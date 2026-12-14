package com.example.indexing.publish;

import com.example.indexing.config.AppKafkaProperties;
import com.example.indexing.order.Order;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.CompletableFuture;

/** GUESS: publishes the stored order as JSON to the output topic, keyed by order id. */
@Component
public class OrderPublisher {

    private final KafkaTemplate<String, byte[]> template;
    private final JsonMapper jsonMapper;
    private final String outputTopic;

    public OrderPublisher(KafkaTemplate<String, byte[]> template, JsonMapper jsonMapper, AppKafkaProperties props) {
        this.template = template;
        this.jsonMapper = jsonMapper;
        this.outputTopic = props.outputTopic();
    }

    public CompletableFuture<SendResult<String, byte[]>> publish(Order order) {
        return template.send(outputTopic, order.orderId(), jsonMapper.writeValueAsBytes(order));
    }
}
