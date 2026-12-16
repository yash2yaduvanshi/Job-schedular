package io.github.yash2yaduvanshi.scheduler.worker;

import io.github.yash2yaduvanshi.scheduler.job.Job;

/**
 * The code that does one type of job. Add a Spring bean that implements this to support a new type.
 *
 * <p>A job can run more than once: the app may crash after the work is done but before that is
 * saved. Handlers must therefore be safe to repeat, usually by using the job's id to check whether
 * the work has already been done.
 */
public interface JobHandler {

    String type();

    /**
     * Does the work. Returning means success. Throwing means failure, and the job is tried again
     * later, unless it is a {@link PermanentFailureException}.
     */
    void run(Job job) throws Exception;
}
