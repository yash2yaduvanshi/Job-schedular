package io.github.yash2yaduvanshi.scheduler.job;

import java.time.Instant;

/**
 * One try at running a job. The outcome is null while it is running, then SUCCEEDED, FAILED,
 * LOST (its copy of the app stopped responding) or RELEASED (its copy was shut down).
 */
public record Attempt(
        int attempt, String worker, Instant startedAt, Instant finishedAt, String outcome, String error) {
}
