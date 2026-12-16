package io.github.yash2yaduvanshi.scheduler;

import jakarta.validation.constraints.Min;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/** Settings under "scheduler" in application.yml, where each one is explained. */
@Validated
@ConfigurationProperties("scheduler")
public record SchedulerProperties(
        @Min(1) int threads,
        Duration pollInterval,
        Duration lease,
        Duration retryBase,
        Duration retryCap,
        Duration shutdownGrace) {
}
