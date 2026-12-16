package io.github.yash2yaduvanshi.scheduler.demo;

import io.github.yash2yaduvanshi.scheduler.job.Job;
import io.github.yash2yaduvanshi.scheduler.worker.JobHandler;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * A pretend email, to show retries. It only writes a log line, and fails the first `failTimes` tries
 * as if the mail server were down.
 *
 * <p>Payload: {"to": "someone@example.com", "failTimes": 2}
 */
@Component
class EmailHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(EmailHandler.class);

    @Override
    public String type() {
        return "demo.email";
    }

    @Override
    public void run(Job job) throws Exception {
        Thread.sleep(300);
        if (job.attempts() <= job.payload().path("failTimes").asInt(0)) {
            throw new IOException("The mail server did not answer");
        }
        log.info("Pretending to send job {}'s email", job.id());
    }
}
