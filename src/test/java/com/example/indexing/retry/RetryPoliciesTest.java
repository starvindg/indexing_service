package com.example.indexing.retry;

import com.example.indexing.consumer.InvalidPayloadException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.util.backoff.BackOffExecution;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetryPoliciesTest {

    private static RetryProperties.Policy policy(RetryStrategy s, int attempts, long initial, long increment) {
        return new RetryProperties.Policy(s, attempts, initial, increment, 2.0, 30_000, 500);
    }

    private static List<Long> waits(RetryProperties.Policy p) {
        List<Long> waits = new ArrayList<>();
        BackOffExecution ex = RetryPolicies.backOff(p).start();
        for (long w = ex.nextBackOff(); w != BackOffExecution.STOP; w = ex.nextBackOff()) {
            waits.add(w);
        }
        return waits;
    }

    @Test
    void defaultFixedStrategyMakesThreeAttemptsWithWaitsGrowingByTwoSeconds() {
        assertThat(waits(policy(RetryStrategy.FIXED, 3, 2000, 2000))).containsExactly(2000L, 4000L);
        assertThat(waits(policy(RetryStrategy.FIXED, 4, 2000, 2000))).containsExactly(2000L, 4000L, 6000L);
    }

    @Test
    void fixedWithNoIncrementWaitsTheSameEachTime() {
        assertThat(waits(policy(RetryStrategy.FIXED, 4, 1000, 0))).containsExactly(1000L, 1000L, 1000L);
    }

    @Test
    void exponentialDoublesUpToTheCap() {
        var p = new RetryProperties.Policy(RetryStrategy.EXPONENTIAL, 6, 1000, 0, 2.0, 5000, 0);
        assertThat(waits(p)).containsExactly(1000L, 2000L, 4000L, 5000L, 5000L);
    }

    @Test
    void jitterStaysWithinItsRange() {
        var p = new RetryProperties.Policy(RetryStrategy.EXPONENTIAL_JITTER, 4, 1000, 0, 2.0, 30_000, 200);
        List<Long> w = waits(p);
        assertThat(w).hasSize(3);
        assertThat(w.get(0)).isBetween(800L, 1200L);
        assertThat(w.get(1)).isBetween(1600L, 2400L);   // Spring scales the jitter by the multiplier too
    }

    @Test
    void transientFailuresAreRetriedUntilTheyWork() {
        var retries = new RetryPolicies(new RetryProperties(policy(RetryStrategy.FIXED, 3, 1, 1), policy(RetryStrategy.FIXED, 3, 1, 1)));
        var calls = new AtomicInteger();
        String result = retries.database("test", () -> {
            if (calls.incrementAndGet() < 3) {
                throw new TransientDataAccessResourceException("db down");
            }
            return "ok";
        });
        assertThat(result).isEqualTo("ok");
        assertThat(calls).hasValue(3);
    }

    @Test
    void givesUpAfterMaxAttemptsAndRethrowsTheOriginalError() {
        var retries = new RetryPolicies(new RetryProperties(policy(RetryStrategy.FIXED, 3, 1, 1), policy(RetryStrategy.FIXED, 3, 1, 1)));
        var calls = new AtomicInteger();
        assertThatThrownBy(() -> retries.database("test", () -> {
            calls.incrementAndGet();
            throw new TransientDataAccessResourceException("db down");
        })).isInstanceOf(TransientDataAccessResourceException.class);
        assertThat(calls).hasValue(3);
    }

    @Test
    void poisonMessagesAreNotRetried() {
        var retries = new RetryPolicies(new RetryProperties(policy(RetryStrategy.FIXED, 3, 1, 1), policy(RetryStrategy.FIXED, 3, 1, 1)));
        var calls = new AtomicInteger();
        assertThatThrownBy(() -> retries.publisher("test", () -> {
            calls.incrementAndGet();
            throw new InvalidPayloadException("bad", null);
        })).isInstanceOf(InvalidPayloadException.class);
        assertThat(calls).hasValue(1);
    }
}
