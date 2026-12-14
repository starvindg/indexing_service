package com.example.indexing.dlq;

import com.example.indexing.config.AppKafkaProperties;
import com.example.indexing.config.KafkaErrorHandlingConfig;
import com.example.indexing.order.Order;
import com.example.indexing.order.OrderProcessor;
import com.example.indexing.throttle.Throttles;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Reprocesses dead-lettered records on demand (never automatically). Each record is decoded using
 * the format of the topic it originally came from, then goes through the same {@link OrderProcessor}
 * and throttles as live traffic. A record that fails again is appended to the DLQ with
 * dlq-replay-count incremented, so nothing is lost and the run always moves forward.
 * Offsets are committed one record at a time, so a crash mid-run never replays or skips more than one.
 */
@Service
public class DlqReplayService {

    private static final Logger log = LoggerFactory.getLogger(DlqReplayService.class);
    private static final int MAX_REPORTED_FAILURES = 20;

    private final ConsumerFactory<String, byte[]> consumerFactory;
    private final KafkaTemplate<String, byte[]> template;
    private final OrderProcessor processor;
    private final Throttles throttles;
    private final AppKafkaProperties kafkaProps;
    private final DlqReplayProperties props;
    private final AtomicBoolean running = new AtomicBoolean();

    public DlqReplayService(ConsumerFactory<String, byte[]> consumerFactory, KafkaTemplate<String, byte[]> template,
                            OrderProcessor processor, Throttles throttles,
                            AppKafkaProperties kafkaProps, DlqReplayProperties props) {
        this.consumerFactory = consumerFactory;
        this.template = template;
        this.processor = processor;
        this.throttles = throttles;
        this.kafkaProps = kafkaProps;
        this.props = props;
    }

    /** Throws {@link ReplayAlreadyRunningException} if a replay is already in progress in this instance. */
    public ReplayResult replay(int maxRecords) throws InterruptedException {
        if (!running.compareAndSet(false, true)) {
            throw new ReplayAlreadyRunningException();
        }
        try {
            return doReplay(maxRecords);
        } finally {
            running.set(false);
        }
    }

    private ReplayResult doReplay(int maxRecords) throws InterruptedException {
        String dlqTopic = kafkaProps.deadLetter().topic();
        Properties overrides = new Properties();
        overrides.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(Math.min(maxRecords, 100)));
        overrides.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        overrides.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        int read = 0;
        int ok = 0;
        int failed = 0;
        List<ReplayResult.Failure> failures = new ArrayList<>();

        try (Consumer<String, byte[]> consumer =
                     consumerFactory.createConsumer(props.groupId(), null, "-dlq-replay", overrides)) {
            consumer.subscribe(List.of(dlqTopic));
            long idleDeadline = System.currentTimeMillis() + props.idleTimeoutMs();

            outer:
            while (read < maxRecords && System.currentTimeMillis() < idleDeadline) {
                var records = consumer.poll(Duration.ofMillis(500));
                if (!records.isEmpty()) {
                    idleDeadline = System.currentTimeMillis() + props.idleTimeoutMs();
                }
                for (ConsumerRecord<String, byte[]> r : records) {
                    if (read >= maxRecords) {
                        // Not processed: rewind so the next run starts here.
                        consumer.seek(new TopicPartition(r.topic(), r.partition()), r.offset());
                        break outer;
                    }
                    read++;
                    while (throttles.acquireAll().isPresent()) {
                        consumer.pause(consumer.assignment());
                        consumer.poll(Duration.ZERO);   // keep group membership while waiting
                    }
                    consumer.resume(consumer.paused());

                    String originalTopic = headerString(r, KafkaHeaders.DLT_ORIGINAL_TOPIC);
                    Integer originalPartition = headerInt(r, KafkaHeaders.DLT_ORIGINAL_PARTITION);
                    Long originalOffset = headerLong(r, KafkaHeaders.DLT_ORIGINAL_OFFSET);
                    try {
                        if (originalTopic == null) {
                            throw new IllegalStateException("DLQ record has no original-topic header");
                        }
                        processor.process(originalTopic, r.value(), new Order.Source(originalTopic,
                                originalPartition == null ? -1 : originalPartition,
                                originalOffset == null ? -1 : originalOffset));
                        ok++;
                    } catch (RuntimeException e) {
                        failed++;
                        requeue(r, e);
                        if (failures.size() < MAX_REPORTED_FAILURES) {
                            failures.add(new ReplayResult.Failure(originalTopic, originalPartition, originalOffset,
                                    r.topic() + "-" + r.partition() + "@" + r.offset(), e.toString()));
                        }
                    }
                    consumer.commitSync(Map.of(new TopicPartition(r.topic(), r.partition()),
                            new OffsetAndMetadata(r.offset() + 1)));
                }
            }
        }
        log.info("DLQ replay finished: read={} reprocessed={} failedAgain={}", read, ok, failed);
        return new ReplayResult(read, ok, failed, failures);
    }

    /** Puts a record that failed again back on the DLQ, keeping its bytes and original headers. */
    private void requeue(ConsumerRecord<String, byte[]> r, Exception e) {
        var headers = new RecordHeaders();
        int replayCount = 0;
        for (Header h : r.headers()) {
            switch (h.key()) {
                case KafkaErrorHandlingConfig.HEADER_REPLAY_COUNT ->
                        replayCount = Integer.parseInt(new String(h.value(), StandardCharsets.UTF_8));
                case KafkaHeaders.DLT_EXCEPTION_MESSAGE, KafkaHeaders.DLT_EXCEPTION_FQCN,
                     KafkaHeaders.DLT_EXCEPTION_STACKTRACE, KafkaErrorHandlingConfig.HEADER_FAILED_AT -> { }
                default -> headers.add(h);
            }
        }
        headers.add(utf8(KafkaErrorHandlingConfig.HEADER_REPLAY_COUNT, String.valueOf(replayCount + 1)));
        headers.add(utf8(KafkaHeaders.DLT_EXCEPTION_FQCN, e.getClass().getName()));
        headers.add(utf8(KafkaHeaders.DLT_EXCEPTION_MESSAGE, String.valueOf(e.getMessage())));
        headers.add(utf8(KafkaErrorHandlingConfig.HEADER_FAILED_AT, Instant.now().toString()));
        try {
            template.send(new ProducerRecord<>(r.topic(), null, r.key(), r.value(), headers))
                    .get(kafkaProps.deadLetter().publishTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (Exception sendError) {
            // Don't commit past a record we could not put back: stop the run instead.
            throw new IllegalStateException("Could not put " + r.topic() + "-" + r.partition() + "@" + r.offset()
                    + " back on the DLQ; replay stopped before it", sendError);
        }
    }

    private static RecordHeader utf8(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }

    private static String headerString(ConsumerRecord<?, ?> r, String key) {
        Header h = r.headers().lastHeader(key);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static Integer headerInt(ConsumerRecord<?, ?> r, String key) {
        Header h = r.headers().lastHeader(key);
        return h == null || h.value().length != 4 ? null : ByteBuffer.wrap(h.value()).getInt();
    }

    private static Long headerLong(ConsumerRecord<?, ?> r, String key) {
        Header h = r.headers().lastHeader(key);
        return h == null || h.value().length != 8 ? null : ByteBuffer.wrap(h.value()).getLong();
    }

    public static class ReplayAlreadyRunningException extends RuntimeException {
        ReplayAlreadyRunningException() {
            super("A DLQ replay is already running in this instance");
        }
    }
}
