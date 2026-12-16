package io.github.yash2yaduvanshi.scheduler.job;

/**
 * <pre>
 * QUEUED --claim--> RUNNING --> SUCCEEDED
 *   ^  |               |------> FAILED      (out of tries, or retrying cannot help)
 *   |  '-> CANCELLED   |
 *   '------------------'        (failed but has tries left, or its copy crashed)
 * </pre>
 */
public enum JobStatus {
    QUEUED, RUNNING, SUCCEEDED, FAILED, CANCELLED
}
