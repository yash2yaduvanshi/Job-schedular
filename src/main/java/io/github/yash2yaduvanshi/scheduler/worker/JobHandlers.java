package io.github.yash2yaduvanshi.scheduler.worker;

import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import org.springframework.stereotype.Component;

/** Finds the handler for a job type. */
@Component
public class JobHandlers {

    private final TreeMap<String, JobHandler> byType = new TreeMap<>();

    public JobHandlers(List<JobHandler> handlers) {
        for (JobHandler handler : handlers) {
            if (byType.put(handler.type(), handler) != null) {
                throw new IllegalStateException("Two handlers for job type " + handler.type());
            }
        }
    }

    public boolean knows(String type) {
        return byType.containsKey(type);
    }

    public Set<String> types() {
        return byType.keySet();
    }

    JobHandler get(String type) throws PermanentFailureException {
        JobHandler handler = byType.get(type);
        if (handler == null) {
            throw new PermanentFailureException("No handler for job type " + type);
        }
        return handler;
    }
}
