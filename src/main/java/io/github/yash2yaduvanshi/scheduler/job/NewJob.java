package io.github.yash2yaduvanshi.scheduler.job;

import java.time.Instant;
import tools.jackson.databind.JsonNode;

/** A job to be created. A null runAt means now, and a null idempotencyKey means none. */
public record NewJob(
        String type, JsonNode payload, int priority, Instant runAt, int maxAttempts, String idempotencyKey) {
}
