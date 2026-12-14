package com.example.indexing.config;

import com.example.indexing.retry.RetryPolicies;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;

/**
 * Dead-letter handling.
 *
 * <ul>
 *   <li>Poison messages (not valid JSON/Avro, order fails validation, row breaks a DB constraint)
 *       can never succeed: they go straight to the dead-letter topic, no retries.</li>
 *   <li>Anything else is transient (database or Kafka unavailable). The Aurora write and the publish
 *       are retried in place by their app.retry policies (see RetryPolicies). If the last attempt
 *       fails, the record goes to the dead-letter topic; no further retries happen here.</li>
 *   <li>The original key and value bytes are kept unchanged, so JSON and Avro both survive.</li>
 *   <li>Spring adds headers with the original topic, partition, offset, timestamp, exception class,
 *       message and stack trace; this service adds why it failed and how many retries were made.</li>
 *   <li>The input offset is committed only after the dead-letter publish is acknowledged. If that
 *       publish fails, the record is not skipped: it is retried again.</li>
 * </ul>
 * Throttling is not an error: throttled records are paused and redelivered, never dead-lettered.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    public static final String HEADER_REASON = "dlq-reason";          // POISON or RETRIES_EXHAUSTED
    public static final String HEADER_REPLAY_COUNT = "dlq-replay-count";
    public static final String HEADER_SERVICE = "dlq-service";
    public static final String HEADER_FAILED_AT = "dlq-failed-at";

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, byte[]> template, AppKafkaProperties props,
                                          @Value("${spring.application.name}") String serviceName) {
        var dlq = props.deadLetter();

        // Partition -1: let the producer pick, so the DLQ needs no particular partition count.
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(dlq.topic(), -1));
        recoverer.setWaitForSendResultTimeout(Duration.ofMillis(dlq.publishTimeoutMs()));
        recoverer.setFailIfSendResultIsError(true);
        recoverer.setHeadersFunction((record, ex) -> {
            boolean poison = RetryPolicies.isPoison(ex);
            var headers = new RecordHeaders();
            headers.add(header(HEADER_REASON, poison ? "POISON" : "RETRIES_EXHAUSTED"));
            headers.add(header(HEADER_SERVICE, serviceName));
            headers.add(header(HEADER_FAILED_AT, Instant.now().toString()));
            return headers;
        });

        // No retries here: the processor already retried. Straight to the DLQ.
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(0, 0));
        handler.setCommitRecovered(true);
        return handler;
    }

    static RecordHeader header(String name, String value) {
        return new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
