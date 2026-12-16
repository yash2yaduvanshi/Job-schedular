package io.github.yash2yaduvanshi.scheduler.worker;

import io.github.yash2yaduvanshi.scheduler.SchedulerProperties;
import io.github.yash2yaduvanshi.scheduler.job.Job;
import io.github.yash2yaduvanshi.scheduler.job.JobStore;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Takes jobs from the database and runs them.
 *
 * <p>One dispatcher thread claims jobs and hands them to a fixed pool of threads. It never claims
 * more jobs than there are free threads, so no job sits claimed but idle in one copy of the app
 * while another copy has nothing to do.
 */
@Component
public class WorkerPool implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);

    /** A job being run here, and the thread running it. */
    private record Running(Job job, Thread thread) {
    }

    private final String id = hostName() + "-" + UUID.randomUUID().toString().substring(0, 6);
    private final JobStore store;
    private final JobHandlers handlers;
    private final WorkerRegistry registry;
    private final SchedulerProperties settings;
    private final Backoff backoff;

    private final Map<Long, Running> running = new ConcurrentHashMap<>();
    private final Semaphore freeThreads;
    private final Semaphore wakeUp = new Semaphore(0);
    private volatile boolean accepting;
    private Thread dispatcher;
    private ExecutorService threads;

    public WorkerPool(JobStore store, JobHandlers handlers, WorkerRegistry registry, SchedulerProperties settings) {
        this.store = store;
        this.handlers = handlers;
        this.registry = registry;
        this.settings = settings;
        this.backoff = new Backoff(settings.retryBase(), settings.retryCap());
        this.freeThreads = new Semaphore(settings.threads());
    }

    public String id() {
        return id;
    }

    /** Looks for work right away instead of at the next poll. Called when a job is added here. */
    public void wake() {
        wakeUp.release();
    }

    // ---------- Claiming ----------

    private void dispatch() {
        while (accepting) {
            try {
                freeThreads.acquire();
                int free = 1 + freeThreads.drainPermits();
                List<Job> jobs = claim(free);
                freeThreads.release(free - jobs.size());
                jobs.forEach(job -> threads.execute(() -> run(job)));
                if (jobs.size() < free) {
                    // The queue is empty for now. Wait for the next poll or a wake-up call.
                    wakeUp.tryAcquire(settings.pollInterval().toMillis(), TimeUnit.MILLISECONDS);
                    wakeUp.drainPermits();
                }
            } catch (InterruptedException stopping) {
                return;
            }
        }
    }

    private List<Job> claim(int limit) {
        try {
            return store.claim(id, limit, settings.lease());
        } catch (RuntimeException e) {
            log.warn("Could not claim jobs, will try again: {}", e.getMessage());
            return List.of();
        }
    }

    // ---------- Running ----------

    private void run(Job job) {
        running.put(job.id(), new Running(job, Thread.currentThread()));
        try {
            boolean stillOurs = attempt(job);
            if (!stillOurs) {
                log.warn("Job {} attempt {} finished after losing its lease, result ignored", job.id(), job.attempts());
            }
        } catch (RuntimeException e) {
            // The result could not be saved. The lease will run out and the job will run again.
            log.error("Could not save the result of job {}: {}", job.id(), e.getMessage());
        } finally {
            running.remove(job.id());
            Thread.interrupted(); // clear an interrupt that was meant for this job
            freeThreads.release();
        }
    }

    /** Runs the job once and saves what happened. Returns false if the job was no longer ours. */
    private boolean attempt(Job job) {
        try {
            handlers.get(job.type()).run(job);
        } catch (InterruptedException e) {
            // Either this copy is shutting down or the lease was lost. In the second case the
            // attempt number no longer matches and release() changes nothing.
            return store.release(job);
        } catch (PermanentFailureException e) {
            return store.fail(job, e.getMessage());
        } catch (Throwable e) { // including errors such as StackOverflowError: one job must not stop the rest
            String error = e.getClass().getSimpleName() + ": " + e.getMessage();
            if (job.attempts() >= job.maxAttempts()) {
                log.warn("Job {} failed for good after {} attempts: {}", job.id(), job.attempts(), error);
                return store.fail(job, error);
            }
            Duration delay = backoff.delayAfter(job.attempts(), ThreadLocalRandom.current());
            return store.retryLater(job, delay, error);
        }
        return store.succeed(job);
    }

    // ---------- Staying alive ----------

    /**
     * Tells the database this copy is alive, three times per lease so that one missed beat does no
     * harm. If a job turns out not to be ours any more, its thread is interrupted.
     */
    @Scheduled(fixedDelayString = "#{@schedulerTimes.heartbeat()}")
    void heartbeat() {
        if (!isRunning()) {
            return;
        }
        registry.seen(id, settings.threads());
        List<Running> before = List.copyOf(running.values());
        Set<Long> ours = store.renew(before.stream().map(Running::job).toList(), settings.lease());
        for (Running lost : before) {
            if (ours.contains(lost.job().id())) {
                continue;
            }
            // The job may also have ended normally a moment ago. ConcurrentHashMap does not let
            // run() remove the entry while this block is busy with it, so the interrupt can never
            // hit a thread that has already moved on to another job.
            running.computeIfPresent(lost.job().id(), (jobId, current) -> {
                if (current == lost) {
                    log.warn("Lost the lease on job {}, stopping it", jobId);
                    current.thread().interrupt();
                }
                return current;
            });
        }
    }

    /** Every copy does this for all copies, so a crashed one is always noticed by the others. */
    @Scheduled(fixedDelayString = "#{@schedulerTimes.recovery()}")
    void recoverExpired() {
        for (Job job : store.recoverExpired()) {
            log.warn("Job {} was left behind by a silent worker, now {}", job.id(), job.status());
        }
        registry.removeLongGone();
    }

    // ---------- Starting and stopping ----------

    @Override
    public void start() {
        registry.seen(id, settings.threads());
        threads = Executors.newFixedThreadPool(settings.threads(), Thread.ofPlatform().name("job-", 1).factory());
        accepting = true;
        dispatcher = Thread.ofPlatform().name("dispatcher").start(this::dispatch);
        log.info("Worker {} started with {} threads", id, settings.threads());
    }

    /** Stops claiming, lets running jobs finish, then hands back any that take too long. */
    @Override
    public void stop() {
        accepting = false;
        dispatcher.interrupt();
        try {
            dispatcher.join();
            threads.shutdown();
            long grace = settings.shutdownGrace().toMillis();
            long renewEvery = Math.max(1, settings.lease().toMillis() / 3);
            for (long waited = 0; waited < grace; waited += renewEvery) {
                if (threads.awaitTermination(Math.min(renewEvery, grace - waited), TimeUnit.MILLISECONDS)) {
                    break;
                }
                store.renew(running.values().stream().map(Running::job).toList(), settings.lease());
            }
            if (!threads.isTerminated()) {
                threads.shutdownNow();
                threads.awaitTermination(5, TimeUnit.SECONDS);
            }
            registry.remove(id);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Worker {} stopped", id);
    }

    @Override
    public boolean isRunning() {
        return accepting;
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "worker";
        }
    }
}
