package io.github.yash2yaduvanshi.scheduler.worker;

import io.github.yash2yaduvanshi.scheduler.SchedulerProperties;
import org.springframework.stereotype.Component;

/** How often the background tasks run, worked out from the lease. In milliseconds. */
@Component
class SchedulerTimes {

    private final long lease;

    SchedulerTimes(SchedulerProperties settings) {
        this.lease = settings.lease().toMillis();
    }

    public long heartbeat() {
        return Math.max(1, lease / 3);
    }

    public long recovery() {
        return Math.max(1, lease / 5);
    }
}
