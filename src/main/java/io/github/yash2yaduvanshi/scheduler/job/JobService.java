package io.github.yash2yaduvanshi.scheduler.job;

import io.github.yash2yaduvanshi.scheduler.worker.JobHandlers;
import io.github.yash2yaduvanshi.scheduler.worker.WorkerPool;
import org.springframework.stereotype.Service;

/** The rules for creating, cancelling and retrying jobs. */
@Service
public class JobService {

    private static final int EXTRA_ATTEMPTS = 3;

    private final JobStore store;
    private final JobHandlers handlers;
    private final WorkerPool workers;

    public JobService(JobStore store, JobHandlers handlers, WorkerPool workers) {
        this.store = store;
        this.handlers = handlers;
        this.workers = workers;
    }

    public record Created(Job job, boolean isNew) {
    }

    /**
     * Creates a job. If a client times out and sends the same request again with the same
     * idempotency key, it gets the first job back instead of a second one.
     */
    public Created create(NewJob request) {
        if (!handlers.knows(request.type())) {
            throw new InvalidJobException("Unknown job type '%s'. Known types: %s"
                    .formatted(request.type(), String.join(", ", handlers.types())));
        }
        var inserted = store.insert(request);
        if (inserted.isPresent()) {
            workers.wake();
            return new Created(inserted.get(), true);
        }
        Job existing = store.findByIdempotencyKey(request.idempotencyKey()).orElseThrow();
        if (!existing.type().equals(request.type()) || !existing.payload().equals(request.payload())) {
            throw new JobConflictException("This idempotency key was already used for a different job");
        }
        return new Created(existing, false);
    }

    public Job get(long id) {
        return store.find(id).orElseThrow(() -> new JobNotFoundException(id));
    }

    public Job cancel(long id) {
        if (!store.cancel(id)) {
            throw new JobConflictException("Only a queued job can be cancelled. This one is " + get(id).status());
        }
        return get(id);
    }

    public Job retry(long id) {
        if (!store.retryFailed(id, EXTRA_ATTEMPTS)) {
            throw new JobConflictException("Only a failed job can be retried. This one is " + get(id).status());
        }
        workers.wake();
        return get(id);
    }

    public static class InvalidJobException extends RuntimeException {
        InvalidJobException(String message) {
            super(message);
        }
    }

    public static class JobConflictException extends RuntimeException {
        JobConflictException(String message) {
            super(message);
        }
    }

    public static class JobNotFoundException extends RuntimeException {
        JobNotFoundException(long id) {
            super("There is no job " + id);
        }
    }
}
