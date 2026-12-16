package io.github.yash2yaduvanshi.scheduler.api;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import io.github.yash2yaduvanshi.scheduler.job.Attempt;
import io.github.yash2yaduvanshi.scheduler.job.Job;
import io.github.yash2yaduvanshi.scheduler.job.JobService;
import io.github.yash2yaduvanshi.scheduler.job.JobStatus;
import io.github.yash2yaduvanshi.scheduler.job.JobStore;
import io.github.yash2yaduvanshi.scheduler.job.NewJob;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;

@RestController
@RequestMapping("/api/jobs")
class JobController {

    private final JobService jobs;
    private final JobStore store;

    JobController(JobService jobs, JobStore store) {
        this.jobs = jobs;
        this.store = store;
    }

    /** Everything except the type is optional. */
    record CreateJob(
            @NotBlank @Size(max = 100) String type,
            JsonNode payload,
            @Min(0) @Max(9) Integer priority,
            Instant runAt,
            @Min(1) @Max(20) Integer maxAttempts) {

        NewJob toNewJob(String idempotencyKey) {
            return new NewJob(type, payload == null ? JsonNodeFactory.instance.objectNode() : payload,
                    priority == null ? 5 : priority, runAt, maxAttempts == null ? 5 : maxAttempts, idempotencyKey);
        }
    }

    record JobDetails(@JsonUnwrapped Job job, List<Attempt> history) {
    }

    @PostMapping
    ResponseEntity<Job> create(
            @Valid @RequestBody CreateJob request,
            @RequestHeader(name = "Idempotency-Key", required = false) @Size(min = 1, max = 200) String key) {
        JobService.Created result = jobs.create(request.toNewJob(key));
        URI location = URI.create("/api/jobs/" + result.job().id());
        return result.isNew()
                ? ResponseEntity.created(location).body(result.job())
                : ResponseEntity.ok().location(location).body(result.job());
    }

    @GetMapping
    List<Job> list(
            @RequestParam(required = false) JobStatus status,
            @RequestParam(required = false) Long before,
            @RequestParam(defaultValue = "50") @Min(1) @Max(200) int limit) {
        return store.list(status, before, limit);
    }

    @GetMapping("/{id}")
    JobDetails get(@PathVariable long id) {
        return new JobDetails(jobs.get(id), store.attempts(id));
    }

    @PostMapping("/{id}/cancel")
    Job cancel(@PathVariable long id) {
        return jobs.cancel(id);
    }

    @PostMapping("/{id}/retry")
    Job retry(@PathVariable long id) {
        return jobs.retry(id);
    }
}
