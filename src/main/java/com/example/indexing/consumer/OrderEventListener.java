package com.example.indexing.consumer;

import com.example.indexing.config.AppKafkaProperties;
import com.example.indexing.order.Order;
import com.example.indexing.order.OrderProcessor;
import com.example.indexing.throttle.Throttle;
import com.example.indexing.throttle.Throttles;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Reads batches from every input topic. For each record: take a permit from each throttle
 * (consumer, database, publisher), then run it through {@link OrderProcessor}. Offsets are
 * committed only for records that were fully processed (or dead-lettered).
 *
 * <p>Backpressure: if any throttle has no permit within its max-block-ms, the records already done
 * are committed and the rest of the batch is handed back to Kafka with {@code nack}. The container
 * pauses for the estimated wait and redelivers them, so nothing is dropped and the consumer keeps
 * polling (it stays in the group) while it waits. During a spike the backlog stays in Kafka instead
 * of piling onto the database.
 *
 * <p>Failures: the processor has already retried; a record that still fails is reported to the
 * error handler, which publishes it to the dead-letter topic and moves on.
 */
@Component
public class OrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

    private final Throttles throttles;
    private final OrderProcessor processor;
    private final AppKafkaProperties props;

    public OrderEventListener(Throttles throttles, OrderProcessor processor, AppKafkaProperties props) {
        this.throttles = throttles;
        this.processor = processor;
        this.props = props;
    }

    /** Referenced from the annotation below as {@code __listener.topics}. */
    public String[] getTopics() {
        return props.topicNames();
    }

    @KafkaListener(id = "order-event-listener", topics = "#{__listener.topics}")
    public void onBatch(List<ConsumerRecord<String, byte[]>> records, Acknowledgment ack) throws InterruptedException {
        for (int i = 0; i < records.size(); i++) {
            Optional<Throttle> limited = throttles.acquireAll();
            if (limited.isPresent()) {
                Duration wait = limited.get().estimatedWait();
                log.debug("{} throttle reached; pausing {} and redelivering {} records",
                        limited.get().name(), wait, records.size() - i);
                ack.nack(i, wait);
                return;
            }
            ConsumerRecord<String, byte[]> r = records.get(i);
            try {
                processor.process(r.topic(), r.value(), new Order.Source(r.topic(), r.partition(), r.offset()));
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException(
                        "Failed to process " + r.topic() + "-" + r.partition() + "@" + r.offset(), e, i);
            }
        }
        ack.acknowledge();
    }
}
