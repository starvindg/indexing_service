package com.example.indexing.config;

import com.example.indexing.retry.RetryProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.stream.Stream;

/**
 * Warns at startup if a full poll (at the throttled rate) or a record's retries could take longer
 * than max.poll.interval.ms, which would make Kafka think the consumer is stuck and rebalance the group.
 */
@Component
public class ThrottleSanityCheck {

    private static final Logger log = LoggerFactory.getLogger(ThrottleSanityCheck.class);

    private final ThrottleProperties throttle;
    private final RetryProperties retry;
    private final int maxPollRecords;
    private final long maxPollIntervalMs;
    private final int concurrency;

    public ThrottleSanityCheck(ThrottleProperties throttle, RetryProperties retry,
                               @Value("${spring.kafka.consumer.max-poll-records:500}") int maxPollRecords,
                               @Value("${spring.kafka.consumer.properties.max.poll.interval.ms:300000}") long maxPollIntervalMs,
                               @Value("${spring.kafka.listener.concurrency:1}") int concurrency) {
        this.throttle = throttle;
        this.retry = retry;
        this.maxPollRecords = maxPollRecords;
        this.maxPollIntervalMs = maxPollIntervalMs;
        this.concurrency = concurrency;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void check() {
        long slowest = Stream.of(throttle.consumer(), throttle.database(), throttle.publisher())
                .filter(ThrottleProperties.Limit::enabled)
                .mapToLong(ThrottleProperties.Limit::permitsPerSecond)
                .min().orElse(Long.MAX_VALUE);
        double perThreadRate = (double) slowest / concurrency;   // worst case: all threads share one bucket
        long worstBatchMs = (long) (maxPollRecords / perThreadRate * 1000);
        if (worstBatchMs > maxPollIntervalMs / 2) {
            log.warn("At {} records/s across {} threads a batch of {} records can take ~{} ms, close to "
                            + "max.poll.interval.ms={}. Lower KAFKA_MAX_POLL_RECORDS or raise the throttle.",
                    slowest, concurrency, maxPollRecords, worstBatchMs, maxPollIntervalMs);
        }
        long worstRetryMs = retry.database().worstCaseWaitMs() + retry.publisher().worstCaseWaitMs();
        if (worstRetryMs > maxPollIntervalMs / 2) {
            log.warn("Retries for one record can wait up to ~{} ms, close to max.poll.interval.ms={}. "
                    + "Shorten the app.retry policies or raise max.poll.interval.ms.", worstRetryMs, maxPollIntervalMs);
        }
    }
}
