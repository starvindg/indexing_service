package com.example.indexing.dlq;

import java.util.List;

/**
 * @param read          DLQ records read in this run
 * @param reprocessed   records that went through the normal pipeline successfully
 * @param failedAgain   records that failed again; each was put back on the DLQ (with dlq-replay-count + 1)
 * @param failures      details of up to 20 failures
 */
public record ReplayResult(int read, int reprocessed, int failedAgain, List<Failure> failures) {

    public record Failure(String originalTopic, Integer originalPartition, Long originalOffset,
                          String dlqPosition, String error) {
    }
}
