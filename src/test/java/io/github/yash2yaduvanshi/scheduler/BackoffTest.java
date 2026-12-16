package io.github.yash2yaduvanshi.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.yash2yaduvanshi.scheduler.worker.Backoff;
import java.time.Duration;
import java.util.Random;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;

class BackoffTest {

    private final Backoff backoff = new Backoff(Duration.ofSeconds(2), Duration.ofMinutes(5));

    @Test
    void doublesAfterEachFailure() {
        assertThat(longest(1)).isEqualTo(Duration.ofSeconds(2));
        assertThat(longest(2)).isEqualTo(Duration.ofSeconds(4));
        assertThat(longest(3)).isEqualTo(Duration.ofSeconds(8));
    }

    @Test
    void stopsGrowingAtTheCap() {
        assertThat(longest(20)).isEqualTo(Duration.ofMinutes(5));
        assertThat(longest(1000)).isEqualTo(Duration.ofMinutes(5));
    }

    @Test
    void spreadsJobsThatFailedTogether() {
        Random random = new Random(1);
        var delays = random.ints(100).mapToObj(i -> backoff.delayAfter(3, random)).toList();
        assertThat(delays).allMatch(d -> d.toMillis() >= 4000 && d.toMillis() <= 8000);
        assertThat(delays.stream().distinct().count()).isGreaterThan(90);
    }

    /** The delay when the random part is as large as it can be. */
    private Duration longest(int failures) {
        RandomGenerator highest = new Random() {
            @Override
            public long nextLong(long bound) {
                return bound - 1;
            }
        };
        return backoff.delayAfter(failures, highest);
    }
}
