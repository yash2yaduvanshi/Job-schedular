package io.github.yash2yaduvanshi.scheduler.worker;

import java.time.Instant;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Which copies of the app exist, and when each was last heard from. */
@Repository
public class WorkerRegistry {

    public record Worker(String id, int slots, Instant startedAt, Instant lastSeen, double silentSeconds) {
    }

    private final JdbcClient db;

    public WorkerRegistry(JdbcClient db) {
        this.db = db;
    }

    void seen(String id, int slots) {
        db.sql("""
                INSERT INTO workers (id, slots) VALUES (:id, :slots)
                ON CONFLICT (id) DO UPDATE SET last_seen = now()
                """).param("id", id).param("slots", slots).update();
    }

    void remove(String id) {
        db.sql("DELETE FROM workers WHERE id = :id").param("id", id).update();
    }

    void removeLongGone() {
        db.sql("DELETE FROM workers WHERE last_seen < now() - INTERVAL '10 minutes'").update();
    }

    public List<Worker> all() {
        return db.sql("SELECT *, extract(epoch FROM now() - last_seen) AS silent FROM workers ORDER BY started_at, id")
                .query((rs, n) -> new Worker(rs.getString("id"), rs.getInt("slots"),
                        rs.getTimestamp("started_at").toInstant(), rs.getTimestamp("last_seen").toInstant(),
                        rs.getDouble("silent")))
                .list();
    }
}
