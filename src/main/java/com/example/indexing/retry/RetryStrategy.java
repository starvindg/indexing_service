package com.example.indexing.retry;

/** How long to wait between attempts. */
public enum RetryStrategy {
    /**
     * Wait initial-interval-ms, then add increment-ms after each further failure
     * (2s, 4s, 6s... with the defaults). Set increment-ms to 0 for a constant wait.
     */
    FIXED,
    /** Wait initial-interval-ms, multiplied by multiplier after each failure, capped at max-interval-ms. */
    EXPONENTIAL,
    /** As EXPONENTIAL, plus or minus a random jitter-ms, so many instances don't retry in lock-step. */
    EXPONENTIAL_JITTER
}
