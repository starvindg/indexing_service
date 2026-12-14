package com.example.indexing.order;

import com.example.indexing.config.AppKafkaProperties;
import com.example.indexing.decode.PayloadDecoders;
import com.example.indexing.publish.OrderPublisher;
import com.example.indexing.retry.RetryPolicies;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The processing pipeline for one order event, used by the live listener and by DLQ replay:
 * decode (JSON or Avro, per topic) -> parse and validate -> upsert into Aurora -> publish.
 * The Aurora write and the publish each run under their own retry policy.
 */
@Component
public class OrderProcessor {

    private final PayloadDecoders decoders;
    private final OrderEventParser parser;
    private final OrderRepository repository;
    private final OrderPublisher publisher;
    private final RetryPolicies retries;
    private final long publishTimeoutMs;

    public OrderProcessor(PayloadDecoders decoders, OrderEventParser parser, OrderRepository repository,
                          OrderPublisher publisher, RetryPolicies retries, AppKafkaProperties props) {
        this.decoders = decoders;
        this.parser = parser;
        this.repository = repository;
        this.publisher = publisher;
        this.retries = retries;
        this.publishTimeoutMs = props.publishTimeoutMs();
    }

    /**
     * @param formatTopic the topic whose configured format decodes {@code value}
     *                    (for a replayed DLQ record: the topic it originally came from)
     * @param source      where the record was read from, stored on the row
     */
    public Order process(String formatTopic, byte[] value, Order.Source source) {
        Order order = parser.parse(decoders.decode(formatTopic, value), source);
        retries.database("upsert order " + order.orderId(), () -> repository.upsert(order));
        retries.publisher("publish order " + order.orderId(), () -> {
            try {
                return publisher.publish(order).get(publishTimeoutMs, TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
                throw e.getCause();
            } catch (TimeoutException e) {
                throw new IllegalStateException("Publish of order " + order.orderId() + " timed out", e);
            }
        });
        return order;
    }
}
