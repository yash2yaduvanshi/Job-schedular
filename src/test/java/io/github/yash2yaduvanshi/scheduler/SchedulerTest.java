package io.github.yash2yaduvanshi.scheduler;

import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.yash2yaduvanshi.scheduler.job.Attempt;
import io.github.yash2yaduvanshi.scheduler.job.Job;
import io.github.yash2yaduvanshi.scheduler.job.JobService;
import io.github.yash2yaduvanshi.scheduler.job.JobStatus;
import io.github.yash2yaduvanshi.scheduler.job.JobStore;
import io.github.yash2yaduvanshi.scheduler.job.NewJob;
import io.github.yash2yaduvanshi.scheduler.worker.JobHandler;
import io.github.yash2yaduvanshi.scheduler.worker.WorkerPool;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.json.JsonMapper;

/** The whole application running real jobs, with short times so that the tests are quick. */
@SpringBootTest
class SchedulerTest {

    private static final Map<String, String> FAST = Map.of(
            "scheduler.threads", "4", "scheduler.poll-interval", "50ms", "scheduler.lease", "1s",
            "scheduler.retry-base", "50ms", "scheduler.shutdown-grace", "300ms");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", TestDatabase::url);
        registry.add("spring.datasource.username", () -> "postgres");
        FAST.forEach((name, value) -> registry.add(name, () -> value));
    }

    /** Waits until the test lets it go. Counts how many are running at once. */
    static class GateHandler implements JobHandler {
        final Map<Long, CountDownLatch> gates = new ConcurrentHashMap<>();
        final AtomicInteger running = new AtomicInteger();

        @Override
        public String type() {
            return "test.gate";
        }

        @Override
        public void run(Job job) throws Exception {
            running.incrementAndGet();
            try {
                gates.computeIfAbsent(job.id(), id -> new CountDownLatch(1)).await();
            } finally {
                running.decrementAndGet();
            }
        }

        void open(long jobId) {
            gates.computeIfAbsent(jobId, id -> new CountDownLatch(1)).countDown();
        }
    }

    @TestConfiguration
    static class TestHandlers {
        @Bean
        GateHandler gateHandler() {
            return new GateHandler();
        }

        @Bean
        JobHandler crashingHandler() {
            return new JobHandler() {
                @Override
                public String type() {
                    return "test.error";
                }

                @Override
                public void run(Job job) {
                    throw new StackOverflowError("too deep");
                }
            };
        }
    }

    @Autowired
    JobService jobs;
    @Autowired
    JobStore store;
    @Autowired
    JdbcClient db;
    @Autowired
    JsonMapper json;
    @Autowired
    GateHandler gate;
    @Autowired
    WorkerPool workers;

    @Test
    void runsAJob() {
        Job job = create("demo.payment", "{\"amount\": 70}", 5);
        waitFor(job, JobStatus.SUCCEEDED);
        assertThat(payments(job)).isEqualTo(1);
    }

    @Test
    void retriesUntilItWorks() {
        Job job = create("demo.email", "{\"failTimes\": 2}", 5);
        waitFor(job, JobStatus.SUCCEEDED);
        assertThat(outcomes(job)).containsExactly("FAILED", "FAILED", "SUCCEEDED");
    }

    @Test
    void givesUpWhenOutOfTries() {
        Job job = create("demo.email", "{\"failTimes\": 99}", 2);
        waitFor(job, JobStatus.FAILED);
        assertThat(reload(job).lastError()).contains("mail server did not answer");
        assertThat(outcomes(job)).containsExactly("FAILED", "FAILED");
    }

    @Test
    void doesNotRetryWhatCannotWork() {
        Job job = create("demo.payment", "{\"amount\": -1}", 5);
        waitFor(job, JobStatus.FAILED);
        assertThat(outcomes(job)).hasSize(1);
    }

    @Test
    void survivesAHandlerThatThrowsAnError() {
        for (int i = 0; i < 10; i++) { // more than there are threads, so none may be lost
            waitFor(create("test.error", "{}", 1), JobStatus.FAILED);
        }
        waitFor(create("demo.payment", "{\"amount\": 1}", 1), JobStatus.SUCCEEDED);
    }

    @Test
    void neverRunsMoreJobsThanThreadsAndLeavesTheRestQueued() {
        var created = IntStream.range(0, 7).mapToObj(i -> create("test.gate", "{}", 1)).toList();
        await().atMost(ofSeconds(10)).until(() -> gate.running.get() == 4);
        await().during(ofSeconds(1)).atMost(ofSeconds(3)).until(() -> gate.running.get() == 4);
        assertThat(created.stream().filter(j -> reload(j).status() == JobStatus.QUEUED)).hasSize(3);
        created.forEach(job -> gate.open(job.id()));
        created.forEach(job -> waitFor(job, JobStatus.SUCCEEDED));
    }

    @Test
    void aJobLongerThanItsLeaseKeepsRunning() {
        Job job = create("demo.payment", "{\"amount\": 1, \"workMillis\": 2500}", 5); // the lease is 1 second
        waitFor(job, JobStatus.SUCCEEDED);
        assertThat(outcomes(job)).containsExactly("SUCCEEDED");
    }

    @Test
    void stopsWorkingOnAJobItNoLongerOwns() {
        Job job = create("test.gate", "{}", 5);
        waitFor(job, JobStatus.RUNNING);
        await().until(() -> gate.running.get() == 1);
        // Pretend this copy froze and another one took the job over and finished it.
        db.sql("UPDATE jobs SET attempts = attempts + 1, status = 'SUCCEEDED', claimed_by = NULL, lease_until = NULL"
                + " WHERE id = :id").param("id", job.id()).update();
        await().atMost(ofSeconds(5)).until(() -> gate.running.get() == 0);
        assertThat(reload(job).status()).isEqualTo(JobStatus.SUCCEEDED);
    }

    @Test
    void aJobThatCrashedAfterPayingDoesNotPayTwice() {
        Job job = store.insert(new NewJob("demo.payment", json.readTree("{\"amount\": 40}"), 5,
                Instant.now().plusSeconds(3600), 5, null)).orElseThrow();
        // The payment was made, but the app died before saving that the job was done.
        db.sql("INSERT INTO demo_payments (job_id, amount) VALUES (:id, 40)").param("id", job.id()).update();
        db.sql("""
                UPDATE jobs SET status = 'RUNNING', attempts = 1, claimed_by = 'dead', lease_until = now()
                WHERE id = :id
                """).param("id", job.id()).update();
        waitFor(job, JobStatus.SUCCEEDED);
        assertThat(reload(job).attempts()).isEqualTo(2);
        assertThat(payments(job)).isEqualTo(1);
    }

    @Test
    void stoppingACopyHandsItsJobsToTheOthers() {
        List<String> args = new ArrayList<>(List.of(
                "--spring.datasource.url=" + TestDatabase.url(), "--spring.datasource.username=postgres"));
        FAST.forEach((name, value) -> args.add("--" + name + "=" + value));
        var other = new SpringApplicationBuilder(SchedulerApplication.class).web(WebApplicationType.NONE)
                .run(args.toArray(String[]::new));
        String otherId = other.getBean(WorkerPool.class).id();
        // Enough long jobs to keep both copies busy.
        var created = IntStream.range(0, 8)
                .mapToObj(i -> create("demo.payment", "{\"amount\": 1, \"workMillis\": 1500}", 1)).toList();
        await().atMost(ofSeconds(10)).until(() -> created.stream()
                .anyMatch(job -> otherId.equals(reload(job).claimedBy())));
        other.close();
        created.forEach(job -> waitFor(job, JobStatus.SUCCEEDED));
        assertThat(created.stream().flatMap(job -> outcomes(job).stream())).contains("RELEASED");
        assertThat(created).allMatch(job -> payments(job) == 1);
    }

    // ---------- Helpers ----------

    private Job create(String type, String payload, int maxAttempts) {
        return jobs.create(new NewJob(type, json.readTree(payload), 5, null, maxAttempts, null)).job();
    }

    private Job reload(Job job) {
        return store.find(job.id()).orElseThrow();
    }

    private void waitFor(Job job, JobStatus status) {
        await().atMost(ofSeconds(20)).until(() -> reload(job).status() == status);
    }

    private List<String> outcomes(Job job) {
        return store.attempts(job.id()).stream().map(Attempt::outcome).toList();
    }

    private long payments(Job job) {
        return db.sql("SELECT count(*) FROM demo_payments WHERE job_id = :id")
                .param("id", job.id()).query(Long.class).single();
    }
}
