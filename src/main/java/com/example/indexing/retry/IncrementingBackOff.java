package com.example.indexing.retry;

import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

/** initial, initial + step, initial + 2 x step, ... for at most maxRetries waits. */
public class IncrementingBackOff implements BackOff {

    private final long initialMs;
    private final long stepMs;
    private final int maxRetries;

    public IncrementingBackOff(long initialMs, long stepMs, int maxRetries) {
        this.initialMs = initialMs;
        this.stepMs = stepMs;
        this.maxRetries = maxRetries;
    }

    @Override
    public BackOffExecution start() {
        return new BackOffExecution() {
            private int retries;

            @Override
            public long nextBackOff() {
                if (retries >= maxRetries) {
                    return STOP;
                }
                return initialMs + stepMs * retries++;
            }
        };
    }
}
