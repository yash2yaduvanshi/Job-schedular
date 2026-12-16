package io.github.yash2yaduvanshi.scheduler.api;

import io.github.yash2yaduvanshi.scheduler.SchedulerProperties;
import io.github.yash2yaduvanshi.scheduler.job.Job;
import io.github.yash2yaduvanshi.scheduler.job.JobStatus;
import io.github.yash2yaduvanshi.scheduler.job.JobStore;
import io.github.yash2yaduvanshi.scheduler.worker.WorkerPool;
import io.github.yash2yaduvanshi.scheduler.worker.WorkerRegistry;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** What the dashboard shows at the top: totals, and what each copy of the app is doing. */
@RestController
class OverviewController {

    private static final int MAX_RUNNING_SHOWN = 200;

    private final JobStore store;
    private final WorkerRegistry workers;
    private final WorkerPool pool;
    private final SchedulerProperties settings;

    OverviewController(JobStore store, WorkerRegistry workers, WorkerPool pool, SchedulerProperties settings) {
        this.store = store;
        this.workers = workers;
        this.pool = pool;
        this.settings = settings;
    }

    /** `answeredBy` is the id of the copy that handled this request. */
    record Overview(Map<JobStatus, Long> counts, List<WorkerRegistry.Worker> workers, List<Job> running,
            double leaseSeconds, String answeredBy) {
    }

    @GetMapping("/api/overview")
    Overview overview() {
        return new Overview(store.countByStatus(), workers.all(),
                store.list(JobStatus.RUNNING, null, MAX_RUNNING_SHOWN), settings.lease().toMillis() / 1000.0,
                pool.id());
    }
}
