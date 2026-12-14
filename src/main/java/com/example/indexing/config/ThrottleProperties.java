package com.example.indexing.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Settings under {@code app.throttle}. Three independent limits, each per running instance:
 * consumer (records taken off Kafka), database (writes to Aurora) and publisher (sends to the output topic).
 */
@Validated
@ConfigurationProperties(prefix = "app.throttle")
public record ThrottleProperties(
        @NotNull @Valid Limit consumer,
        @NotNull @Valid Limit database,
        @NotNull @Valid Limit publisher) {

    /**
     * @param enabled          false turns this limit off
     * @param permitsPerSecond steady rate
     * @param burstCapacity    how many can be used at once after a quiet period
     * @param maxBlockMs       how long a consumer thread waits for a permit before handing the
     *                         rest of its batch back to Kafka (which pauses and redelivers it)
     */
    public record Limit(
            @DefaultValue("true") boolean enabled,
            @Min(1) long permitsPerSecond,
            @Min(1) long burstCapacity,
            @DefaultValue("1000") @Min(0) long maxBlockMs) {
    }
}
