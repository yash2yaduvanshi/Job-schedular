package io.github.yash2yaduvanshi.scheduler.job;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import tools.jackson.databind.json.JsonMapper;

/**
 * All SQL for jobs. Two rules hold everywhere:
 *
 * <ul>
 *   <li>Time always comes from the database (now()), because the clocks of two servers differ.
 *   <li>Every change of status is a single statement that also checks the current status, so two
 *       copies of the app can never both make it.
 * </ul>
 */
@Repository
public class JobStore {

    private static final int MAX_ERROR_LENGTH = 1000;

    private final JdbcClient db;
    private final JsonMapper json;

    public JobStore(JdbcClient db, JsonMapper json) {
        this.db = db;
        this.json = json;
    }

    // ---------- Creating and reading ----------

    /** Adds a job, or returns empty if the idempotency key was used before. */
    public Optional<Job> insert(NewJob job) {
        return db.sql("""
                INSERT INTO jobs (type, payload, priority, run_at, max_attempts, idempotency_key)
                VALUES (:type, CAST(:payload AS jsonb), :priority,
                        COALESCE(CAST(:runAt AS timestamptz), now()), :maxAttempts, :key)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING *
                """)
                .param("type", job.type())
                .param("payload", json.writeValueAsString(job.payload()))
                .param("priority", job.priority())
                .param("runAt", job.runAt() == null ? null : job.runAt().atOffset(ZoneOffset.UTC))
                .param("maxAttempts", job.maxAttempts())
                .param("key", job.idempotencyKey())
                .query(this::toJob).optional();
    }

    public Optional<Job> find(long id) {
        return db.sql("SELECT * FROM jobs WHERE id = :id").param("id", id).query(this::toJob).optional();
    }

    public Optional<Job> findByIdempotencyKey(String key) {
        return db.sql("SELECT * FROM jobs WHERE idempotency_key = :key")
                .param("key", key).query(this::toJob).optional();
    }

    public List<Attempt> attempts(long jobId) {
        return db.sql("SELECT * FROM job_attempts WHERE job_id = :id ORDER BY attempt")
                .param("id", jobId)
                .query((rs, n) -> new Attempt(rs.getInt("attempt"), rs.getString("worker"),
                        instant(rs, "started_at"), instant(rs, "finished_at"),
                        rs.getString("outcome"), rs.getString("error")))
                .list();
    }

    /** Newest first. Pass the last id of one page as `before` to get the next page. */
    public List<Job> list(JobStatus status, Long before, int limit) {
        return db.sql("""
                SELECT * FROM jobs
                WHERE (CAST(:status AS text) IS NULL OR status = :status)
                  AND (CAST(:before AS bigint) IS NULL OR id < :before)
                ORDER BY id DESC LIMIT :limit
                """)
                .param("status", status == null ? null : status.name())
                .param("before", before)
                .param("limit", limit)
                .query(this::toJob).list();
    }

    public Map<JobStatus, Long> countByStatus() {
        Map<JobStatus, Long> counts = new EnumMap<>(JobStatus.class);
        for (JobStatus status : JobStatus.values()) {
            counts.put(status, 0L);
        }
        db.sql("SELECT status, count(*) AS n FROM jobs GROUP BY status")
                .query(rs -> {
                    counts.put(JobStatus.valueOf(rs.getString("status")), rs.getLong("n"));
                });
        return counts;
    }

    // ---------- Running ----------

    /**
     * Takes up to `limit` due jobs for this worker, most important first.
     *
     * <p>FOR UPDATE locks the chosen rows, and SKIP LOCKED makes other workers pass over them
     * instead of waiting. That is how many workers share one queue without taking the same job.
     */
    public List<Job> claim(String worker, int limit, Duration lease) {
        return db.sql("""
                WITH next AS (
                    SELECT id FROM jobs
                    WHERE status = 'QUEUED' AND run_at <= now()
                    ORDER BY priority DESC, run_at, id
                    LIMIT :limit
                    FOR UPDATE SKIP LOCKED
                ), claimed AS (
                    UPDATE jobs j
                    SET status = 'RUNNING', attempts = attempts + 1, claimed_by = :worker,
                        lease_until = now() + CAST(:lease AS interval)
                    FROM next WHERE j.id = next.id
                    RETURNING j.*
                ), logged AS (
                    INSERT INTO job_attempts (job_id, attempt, worker)
                    SELECT id, attempts, claimed_by FROM claimed
                )
                SELECT * FROM claimed ORDER BY priority DESC, run_at, id
                """)
                .param("limit", limit)
                .param("worker", worker)
                .param("lease", lease.toString())
                .query(this::toJob).list();
    }

    /** Extends the leases of these jobs and returns the ids of those that are still ours. */
    public Set<Long> renew(Collection<Job> jobs, Duration lease) {
        if (jobs.isEmpty()) {
            return Set.of();
        }
        return db.sql("""
                UPDATE jobs j SET lease_until = now() + CAST(:lease AS interval)
                FROM unnest(CAST(:ids AS bigint[]), CAST(:attempts AS int[])) AS mine (id, attempt)
                WHERE j.id = mine.id AND j.attempts = mine.attempt AND j.status = 'RUNNING'
                RETURNING j.id
                """)
                .param("lease", lease.toString())
                .param("ids", arrayOf(jobs.stream().map(Job::id)))
                .param("attempts", arrayOf(jobs.stream().map(Job::attempts)))
                .query(Long.class).set();
    }

    public boolean succeed(Job job) {
        return endAttempt(job, "SUCCEEDED", null, "status = 'SUCCEEDED', finished_at = now(), last_error = NULL",
                Duration.ZERO);
    }

    public boolean fail(Job job, String error) {
        return endAttempt(job, "FAILED", error, "status = 'FAILED', finished_at = now(), last_error = :error",
                Duration.ZERO);
    }

    public boolean retryLater(Job job, Duration delay, String error) {
        return endAttempt(job, "FAILED", error,
                "status = 'QUEUED', run_at = now() + CAST(:delay AS interval), last_error = :error", delay);
    }

    /**
     * Gives a job back because this copy is shutting down. That is not the job's fault, so it gets
     * one more try to make up for this one.
     */
    public boolean release(Job job) {
        return endAttempt(job, "RELEASED", null,
                "status = 'QUEUED', run_at = now(), max_attempts = max_attempts + 1", Duration.ZERO);
    }

    /**
     * Ends the current attempt, but only if this worker still owns the job.
     *
     * <p>The attempt number is the proof of ownership. If this worker froze, lost its lease and
     * another worker started the job again, the number in the table has gone up, nothing matches
     * and the late result is ignored. This is known as a fencing token.
     */
    private boolean endAttempt(Job job, String outcome, String error, String changes, Duration delay) {
        return db.sql("""
                WITH ended AS (
                    UPDATE jobs SET claimed_by = NULL, lease_until = NULL, %s
                    WHERE id = :id AND attempts = :attempt AND status = 'RUNNING'
                    RETURNING id, attempts
                )
                UPDATE job_attempts a SET outcome = :outcome, error = :error, finished_at = now()
                FROM ended WHERE a.job_id = ended.id AND a.attempt = ended.attempts
                """.formatted(changes))
                .param("id", job.id())
                .param("attempt", job.attempts())
                .param("outcome", outcome)
                .param("error", shorten(error))
                .param("delay", delay.toString())
                .update() == 1;
    }

    /** Puts jobs whose worker went silent back in the queue, or fails them if they have no tries left. */
    public List<Job> recoverExpired() {
        return db.sql("""
                WITH expired AS (
                    SELECT id FROM jobs
                    WHERE status = 'RUNNING' AND lease_until < now()
                    ORDER BY lease_until LIMIT 100
                    FOR UPDATE SKIP LOCKED
                ), recovered AS (
                    UPDATE jobs j
                    SET status = CASE WHEN attempts < max_attempts THEN 'QUEUED' ELSE 'FAILED' END,
                        finished_at = CASE WHEN attempts < max_attempts THEN NULL ELSE now() END,
                        run_at = now(), claimed_by = NULL, lease_until = NULL,
                        last_error = 'The worker stopped responding'
                    FROM expired WHERE j.id = expired.id
                    RETURNING j.*
                ), logged AS (
                    UPDATE job_attempts a
                    SET outcome = 'LOST', finished_at = now(), error = r.last_error
                    FROM recovered r WHERE a.job_id = r.id AND a.attempt = r.attempts
                )
                SELECT * FROM recovered
                """)
                .query(this::toJob).list();
    }

    // ---------- Changes made by people ----------

    /** Cancels a waiting job. Returns false if it has already started or ended. */
    public boolean cancel(long id) {
        return db.sql("UPDATE jobs SET status = 'CANCELLED', finished_at = now() WHERE id = :id AND status = 'QUEUED'")
                .param("id", id).update() == 1;
    }

    /**
     * Gives a failed job more tries. Attempts are never reset to zero, because an attempt number
     * must not be used twice (see endAttempt).
     */
    public boolean retryFailed(long id, int extraAttempts) {
        return db.sql("""
                UPDATE jobs SET status = 'QUEUED', run_at = now(), finished_at = NULL,
                                max_attempts = attempts + :extra
                WHERE id = :id AND status = 'FAILED'
                """)
                .param("id", id).param("extra", extraAttempts).update() == 1;
    }

    // ---------- Helpers ----------

    private Job toJob(ResultSet rs, int rowNumber) throws SQLException {
        return new Job(rs.getLong("id"), rs.getString("type"), json.readTree(rs.getString("payload")),
                rs.getInt("priority"), JobStatus.valueOf(rs.getString("status")), instant(rs, "run_at"),
                rs.getInt("attempts"), rs.getInt("max_attempts"), rs.getString("claimed_by"),
                instant(rs, "lease_until"), rs.getString("last_error"), instant(rs, "created_at"),
                instant(rs, "finished_at"));
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp value = rs.getTimestamp(column);
        return value == null ? null : value.toInstant();
    }

    /** PostgreSQL's way of writing an array: {1,2,3}. */
    private static String arrayOf(Stream<? extends Number> numbers) {
        return numbers.map(String::valueOf).collect(Collectors.joining(",", "{", "}"));
    }

    private static String shorten(String text) {
        return text == null || text.length() <= MAX_ERROR_LENGTH ? text : text.substring(0, MAX_ERROR_LENGTH);
    }
}
