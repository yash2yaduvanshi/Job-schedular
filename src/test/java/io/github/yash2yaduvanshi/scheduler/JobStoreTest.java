package io.github.yash2yaduvanshi.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.github.yash2yaduvanshi.scheduler.job.Attempt;
import io.github.yash2yaduvanshi.scheduler.job.Job;
import io.github.yash2yaduvanshi.scheduler.job.JobStatus;
import io.github.yash2yaduvanshi.scheduler.job.JobStore;
import io.github.yash2yaduvanshi.scheduler.job.NewJob;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

/** The queue's rules, tested directly on the database with no workers running. */
class JobStoreTest {

    private static final Duration LEASE = Duration.ofMinutes(1);
    private static final Duration EXPIRED = Duration.ofSeconds(-1);
    private static final JsonMapper JSON = new JsonMapper();

    private static HikariDataSource dataSource;
    private static JdbcClient db;
    private static JobStore store;

    @BeforeAll
    static void connect() {
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(TestDatabase.url() + "&currentSchema=store_test");
        dataSource.setMaximumPoolSize(20);
        Flyway.configure().dataSource(dataSource).schemas("store_test").load().migrate();
        db = JdbcClient.create(dataSource);
        store = new JobStore(db, JSON);
    }

    @AfterAll
    static void disconnect() {
        dataSource.close();
    }

    @BeforeEach
    void empty() {
        db.sql("TRUNCATE jobs CASCADE").update();
    }

    @Test
    void claimsByPriorityThenByTime() {
        Instant now = Instant.now();
        Job late = add(5, now.minusSeconds(10), 5);
        Job early = add(5, now.minusSeconds(20), 5);
        Job urgent = add(9, now.minusSeconds(1), 5);
        assertThat(store.claim("w", 10, LEASE)).extracting(Job::id)
                .containsExactly(urgent.id(), early.id(), late.id());
    }

    @Test
    void leavesFutureJobsAlone() {
        add(9, Instant.now().plusSeconds(60), 5);
        assertThat(store.claim("w", 10, LEASE)).isEmpty();
    }

    @Test
    void manyWorkersNeverClaimTheSameJob() throws Exception {
        db.sql("""
                INSERT INTO jobs (type, payload, priority, run_at, max_attempts)
                SELECT 't', '{}', n % 10, now(), 5 FROM generate_series(1, 3000) n
                """).update();
        List<Long> claimed = inParallel(16, () -> {
            List<Long> mine = new ArrayList<>();
            for (List<Job> batch = store.claim("w", 7, LEASE); !batch.isEmpty(); batch = store.claim("w", 7, LEASE)) {
                batch.forEach(job -> mine.add(job.id()));
            }
            return mine;
        }).stream().flatMap(List::stream).toList();
        assertThat(claimed).hasSize(3000).doesNotHaveDuplicates();
    }

    @Test
    void aResultThatComesTooLateIsIgnored() {
        add(5, null, 5);
        Job frozen = claimOne(EXPIRED);
        store.recoverExpired();
        Job current = claimOne(LEASE);

        assertThat(store.succeed(frozen)).isFalse();
        assertThat(store.fail(frozen, "late")).isFalse();
        assertThat(store.release(frozen)).isFalse();
        assertThat(reload(current).status()).isEqualTo(JobStatus.RUNNING);

        assertThat(store.succeed(current)).isTrue();
        assertThat(outcomes(current)).containsExactly("LOST", "SUCCEEDED");
    }

    @Test
    void recoversOnlyJobsWhoseLeaseRanOut() {
        add(5, null, 5);
        add(5, null, 5);
        Job dead = claimOne(EXPIRED);
        Job healthy = claimOne(LEASE);
        assertThat(store.recoverExpired()).extracting(Job::id).containsExactly(dead.id());
        assertThat(reload(dead).status()).isEqualTo(JobStatus.QUEUED);
        assertThat(reload(healthy).status()).isEqualTo(JobStatus.RUNNING);
    }

    @Test
    void aJobThatKeepsKillingItsWorkerFailsInTheEnd() {
        Job job = add(5, null, 2);
        for (int i = 0; i < 2; i++) {
            claimOne(EXPIRED);
            store.recoverExpired();
        }
        assertThat(reload(job).status()).isEqualTo(JobStatus.FAILED);
        assertThat(outcomes(job)).containsExactly("LOST", "LOST");
    }

    @Test
    void renewsOnlyJobsThatAreStillOurs() {
        add(5, null, 5);
        add(5, null, 5);
        Job lost = claimOne(EXPIRED);
        Job ours = claimOne(LEASE);
        store.recoverExpired();
        Job takenOver = claimOne(LEASE);
        assertThat(takenOver.id()).isEqualTo(lost.id());
        assertThat(store.renew(List.of(lost, ours), LEASE)).containsExactly(ours.id());
    }

    @Test
    void retryWaitsBeforeTheJobIsDueAgain() {
        add(5, null, 5);
        Job job = claimOne(LEASE);
        assertThat(store.retryLater(job, Duration.ofMinutes(1), "no answer")).isTrue();
        assertThat(store.claim("w", 1, LEASE)).isEmpty();
        assertThat(reload(job).lastError()).isEqualTo("no answer");
    }

    @Test
    void shutdownDoesNotUseUpATry() {
        add(5, null, 1);
        Job job = claimOne(LEASE);
        assertThat(store.release(job)).isTrue();
        Job again = claimOne(LEASE);
        assertThat(again.maxAttempts() - again.attempts()).isEqualTo(job.maxAttempts() - job.attempts());
    }

    @Test
    void onlyQueuedJobsCanBeCancelled() {
        Job queued = add(5, null, 5);
        assertThat(store.cancel(queued.id())).isTrue();
        add(5, null, 5);
        assertThat(store.cancel(claimOne(LEASE).id())).isFalse();
    }

    @Test
    void retryingAFailedJobContinuesTheAttemptNumbers() {
        add(5, null, 1);
        Job first = claimOne(LEASE);
        store.fail(first, "broken");
        assertThat(store.retryFailed(first.id(), 3)).isTrue();
        Job second = claimOne(LEASE);
        assertThat(second.attempts()).isEqualTo(2);
        assertThat(second.maxAttempts()).isEqualTo(4);
        assertThat(store.succeed(first)).isFalse();
    }

    @Test
    void sameIdempotencyKeyAtTheSameMomentMakesOneJob() throws Exception {
        NewJob job = new NewJob("t", JSON.createObjectNode(), 5, null, 5, "order-1");
        List<Optional<Job>> results = inParallel(16, () -> store.insert(job));
        assertThat(results.stream().filter(Optional::isPresent)).hasSize(1);
        assertThat(store.countByStatus().get(JobStatus.QUEUED)).isEqualTo(1);
    }

    // ---------- Helpers ----------

    private static Job add(int priority, Instant runAt, int maxAttempts) {
        return store.insert(new NewJob("t", JSON.createObjectNode(), priority, runAt, maxAttempts, null)).orElseThrow();
    }

    private static Job claimOne(Duration lease) {
        List<Job> jobs = store.claim("w", 1, lease);
        assertThat(jobs).hasSize(1);
        return jobs.getFirst();
    }

    private static Job reload(Job job) {
        return store.find(job.id()).orElseThrow();
    }

    private static List<String> outcomes(Job job) {
        return store.attempts(job.id()).stream().map(Attempt::outcome).toList();
    }

    private static <T> List<T> inParallel(int threads, Callable<T> task) throws Exception {
        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<T> results = new ArrayList<>();
            for (Future<T> future : pool.invokeAll(Collections.nCopies(threads, task))) {
                results.add(future.get());
            }
            return results;
        }
    }
}
