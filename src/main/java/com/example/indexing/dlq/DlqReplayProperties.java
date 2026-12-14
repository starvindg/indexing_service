package com.example.indexing.dlq;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/** Settings under {@code app.dlq-replay}: the manual reprocessing endpoint. */
@Validated
@ConfigurationProperties(prefix = "app.dlq-replay")
public record DlqReplayProperties(
        @DefaultValue("true") boolean enabled,
        /* Consumer group for replays; separate from the live group so the two never share offsets. */
        @NotBlank String groupId,
        @DefaultValue("500") @Min(1) int defaultMaxRecords,
        @DefaultValue("5000") @Min(1) int maxRecordsLimit,
        /* Stop when the DLQ has been empty for this long. */
        @DefaultValue("5000") @Min(100) long idleTimeoutMs) {
}
