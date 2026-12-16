package io.github.yash2yaduvanshi.scheduler.demo;

import io.github.yash2yaduvanshi.scheduler.job.Job;
import io.github.yash2yaduvanshi.scheduler.worker.JobHandler;
import io.github.yash2yaduvanshi.scheduler.worker.PermanentFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * A pretend payment, which must never happen twice. No money moves: it waits for `workMillis`, as
 * if talking to a bank, and then writes a row.
 *
 * <p>Payload: {"amount": 500, "workMillis": 100}
 */
@Component
class PaymentHandler implements JobHandler {

    private final JdbcClient db;

    PaymentHandler(JdbcClient db) {
        this.db = db;
    }

    @Override
    public String type() {
        return "demo.payment";
    }

    @Override
    public void run(Job job) throws Exception {
        long amount = job.payload().path("amount").asLong(0);
        if (amount <= 0) {
            throw new PermanentFailureException("The amount must be more than zero");
        }
        Thread.sleep(Math.clamp(job.payload().path("workMillis").asLong(0), 0, 60_000));
        // If an earlier attempt got this far and then crashed, the row exists and nothing happens.
        db.sql("INSERT INTO demo_payments (job_id, amount) VALUES (:id, :amount) ON CONFLICT (job_id) DO NOTHING")
                .param("id", job.id()).param("amount", amount).update();
    }
}
