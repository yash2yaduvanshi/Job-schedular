package io.github.yash2yaduvanshi.scheduler.demo;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Lets the crash test compare the payments made with the jobs sent. */
@RestController
class DemoController {

    private final JdbcClient db;

    DemoController(JdbcClient db) {
        this.db = db;
    }

    record Payments(long count, long total) {
    }

    @GetMapping("/api/demo/payments")
    Payments payments() {
        return db.sql("SELECT count(*) AS count, COALESCE(sum(amount), 0) AS total FROM demo_payments")
                .query(Payments.class).single();
    }
}
