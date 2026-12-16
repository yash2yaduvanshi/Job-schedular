package io.github.yash2yaduvanshi.scheduler.worker;

import java.time.Duration;
import java.util.random.RandomGenerator;

/**
 * How long to wait before trying a failed job again.
 *
 * <p>The wait doubles after each failure, to give a struggling service room to recover. Half of it
 * is random, so that jobs which failed together do not all come back at the same moment.
 */
public record Backoff(Duration base, Duration cap) {

    public Duration delayAfter(int failedAttempts, RandomGenerator random) {
        int doublings = Math.min(failedAttempts - 1, 30); // more would overflow, and the cap applies long before
        long full = Math.min(cap.toMillis(), base.toMillis() << doublings);
        return Duration.ofMillis(full / 2 + random.nextLong(full / 2 + 1));
    }
}
