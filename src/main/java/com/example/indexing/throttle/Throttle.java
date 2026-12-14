package com.example.indexing.throttle;

import com.example.indexing.config.ThrottleProperties;
import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;

import java.time.Duration;

/** A token bucket shared by all consumer threads in this instance. One permit per record. */
public class Throttle {

    private static final Duration MIN_PAUSE = Duration.ofMillis(50);

    private final String name;
    private final Bucket bucket;      // null when disabled
    private final Duration maxBlock;

    public Throttle(String name, ThrottleProperties.Limit limit) {
        this.name = name;
        this.maxBlock = Duration.ofMillis(limit.maxBlockMs());
        this.bucket = !limit.enabled() ? null : Bucket.builder()
                .addLimit(Bandwidth.builder()
                        .capacity(limit.burstCapacity())
                        .refillGreedy(limit.permitsPerSecond(), Duration.ofSeconds(1))
                        .build())
                .build();
    }

    public String name() {
        return name;
    }

    /** Waits up to max-block-ms for a permit. Returns false if none became available. */
    public boolean acquire() throws InterruptedException {
        if (bucket == null) {
            return true;
        }
        return maxBlock.isZero() ? bucket.tryConsume(1) : bucket.asBlocking().tryConsume(1, maxBlock);
    }

    /** Roughly how long until a permit is free: the pause before Kafka redelivers. */
    public Duration estimatedWait() {
        if (bucket == null) {
            return MIN_PAUSE;
        }
        Duration wait = Duration.ofNanos(bucket.estimateAbilityToConsume(1).getNanosToWaitForRefill());
        return wait.compareTo(MIN_PAUSE) < 0 ? MIN_PAUSE : wait;
    }
}
