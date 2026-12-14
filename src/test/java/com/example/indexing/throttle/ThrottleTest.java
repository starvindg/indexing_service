package com.example.indexing.throttle;

import com.example.indexing.config.ThrottleProperties;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class ThrottleTest {

    @Test
    void allowsTheBurstThenRefusesUntilRefilled() throws InterruptedException {
        var t = new Throttle("database", new ThrottleProperties.Limit(true, 1, 2, 0));
        assertThat(t.acquire()).isTrue();
        assertThat(t.acquire()).isTrue();
        assertThat(t.acquire()).isFalse();
        assertThat(t.estimatedWait()).isBetween(Duration.ofMillis(500), Duration.ofSeconds(1));
    }

    @Test
    void waitsUpToMaxBlockForAPermit() throws InterruptedException {
        var t = new Throttle("database", new ThrottleProperties.Limit(true, 20, 1, 200));
        assertThat(t.acquire()).isTrue();
        long start = System.nanoTime();
        assertThat(t.acquire()).isTrue();    // refills in ~50 ms, inside the 200 ms limit
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(200));
    }

    @Test
    void disabledThrottleAlwaysAllows() throws InterruptedException {
        var t = new Throttle("publisher", new ThrottleProperties.Limit(false, 1, 1, 0));
        for (int i = 0; i < 100; i++) {
            assertThat(t.acquire()).isTrue();
        }
    }

    @Test
    void reportsWhichThrottleSaidNo() throws InterruptedException {
        var open = new ThrottleProperties.Limit(false, 1, 1, 0);
        var tight = new ThrottleProperties.Limit(true, 1, 1, 0);
        var throttles = new Throttles(new ThrottleProperties(open, tight, open));
        assertThat(throttles.acquireAll()).isEmpty();
        assertThat(throttles.acquireAll()).get().extracting(Throttle::name).isEqualTo("database");
    }
}
