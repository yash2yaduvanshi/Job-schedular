package io.github.yash2yaduvanshi.scheduler.job;

import java.time.Instant;
import tools.jackson.databind.JsonNode;

/** One row of the jobs table. */
public record Job(
        long id,
        String type,
        JsonNode payload,
        int priority,
        JobStatus status,
        Instant runAt,
        int attempts,
        int maxAttempts,
        String claimedBy,
        Instant leaseUntil,
        String lastError,
        Instant createdAt,
        Instant finishedAt) {
}
