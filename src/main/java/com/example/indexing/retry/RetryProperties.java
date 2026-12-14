package com.example.indexing.retry;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Settings under {@code app.retry}: one policy for Aurora writes, one for publishing to the output topic.
 * When the last attempt fails, the record goes to the dead-letter topic.
 */
@Validated
@ConfigurationProperties(prefix = "app.retry")
public record RetryProperties(@NotNull @Valid Policy database, @NotNull @Valid Policy publisher) {

    /**
     * @param maxAttempts       total attempts including the first one (3 = first try + 2 retries)
     * @param initialIntervalMs wait after the first failure
     * @param incrementMs       FIXED only: added to the wait after each further failure
     * @param multiplier        EXPONENTIAL*: wait multiplier per failure
     * @param maxIntervalMs     EXPONENTIAL*: longest single wait
     * @param jitterMs          EXPONENTIAL_JITTER only: random +/- added to each wait
     */
    public record Policy(
            @DefaultValue("FIXED") RetryStrategy strategy,
            @DefaultValue("3") @Min(1) int maxAttempts,
            @DefaultValue("2000") @Min(0) long initialIntervalMs,
            @DefaultValue("2000") @Min(0) long incrementMs,
            @DefaultValue("2.0") @DecimalMin("1.0") double multiplier,
            @DefaultValue("30000") @Min(0) long maxIntervalMs,
            @DefaultValue("500") @Min(0) long jitterMs) {

        /** Worst-case total time spent waiting between attempts. */
        public long worstCaseWaitMs() {
            long total = 0;
            var execution = RetryPolicies.backOff(this).start();
            for (long next = execution.nextBackOff(); next >= 0; next = execution.nextBackOff()) {
                total += next + (strategy == RetryStrategy.EXPONENTIAL_JITTER ? jitterMs : 0);
            }
            return total;
        }
    }
}
