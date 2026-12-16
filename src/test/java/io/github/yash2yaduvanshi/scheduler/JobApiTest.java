package io.github.yash2yaduvanshi.scheduler;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
@AutoConfigureMockMvc
class JobApiTest {

    /** Due in the far future, so no worker touches it during the test. */
    private static final String LATER = """
            {"type": "demo.payment", "payload": {"amount": 5}, "runAt": "2999-01-01T00:00:00Z"}""";

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", TestDatabase::url);
        registry.add("spring.datasource.username", () -> "postgres");
    }

    @Autowired
    MockMvc http;
    @Autowired
    JsonMapper json;

    @Test
    void createsAndReadsAJob() throws Exception {
        long id = create(LATER);
        http.perform(get("/api/jobs/" + id)).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("QUEUED"))
                .andExpect(jsonPath("$.priority").value(5))
                .andExpect(jsonPath("$.payload.amount").value(5))
                .andExpect(jsonPath("$.history", hasSize(0)));
    }

    @Test
    void sameIdempotencyKeyReturnsTheSameJob() throws Exception {
        http.perform(send(LATER).header("Idempotency-Key", "a")).andExpect(status().isCreated());
        http.perform(send(LATER).header("Idempotency-Key", "a")).andExpect(status().isOk())
                .andExpect(header().exists("Location"));
        http.perform(send(LATER.replace("5}", "6}")).header("Idempotency-Key", "a")).andExpect(status().isConflict());
    }

    @Test
    void cancelsAQueuedJobOnce() throws Exception {
        long id = create(LATER);
        http.perform(post("/api/jobs/" + id + "/cancel")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));
        http.perform(post("/api/jobs/" + id + "/cancel")).andExpect(status().isConflict());
        http.perform(post("/api/jobs/" + id + "/retry")).andExpect(status().isConflict());
    }

    @Test
    void pagesThroughJobs() throws Exception {
        long first = create(LATER);
        long second = create(LATER);
        http.perform(get("/api/jobs?limit=1&before=" + (second + 1))).andExpect(jsonPath("$[0].id").value(second));
        http.perform(get("/api/jobs?limit=1&before=" + second)).andExpect(jsonPath("$[0].id").value(first));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{}", "{\"type\": \"unknown\"}", "{\"type\": \"demo.email\", \"priority\": 10}",
        "{\"type\": \"demo.email\", \"maxAttempts\": 0}", "{\"type\": \"demo.email\", \"runAt\": \"soon\"}", "not json"})
    void rejectsBadJobs(String body) throws Exception {
        http.perform(send(body)).andExpect(status().isBadRequest());
    }

    @Test
    void saysWhatIsWrong() throws Exception {
        http.perform(send("{\"type\": \"demo.email\", \"priority\": 10}"))
                .andExpect(jsonPath("$.detail", containsString("priority must be less than or equal to 9")));
    }

    @Test
    void unknownJob() throws Exception {
        http.perform(get("/api/jobs/999999999")).andExpect(status().isNotFound());
        http.perform(post("/api/jobs/999999999/cancel")).andExpect(status().isNotFound());
        http.perform(get("/api/jobs?limit=5000")).andExpect(status().isBadRequest());
    }

    @Test
    void servesTheDashboardAndItsData() throws Exception {
        http.perform(get("/index.html")).andExpect(status().isOk())
                .andExpect(content().string(containsString("Job scheduler")));
        http.perform(get("/api/overview")).andExpect(status().isOk())
                .andExpect(jsonPath("$.counts.QUEUED").isNumber())
                .andExpect(jsonPath("$.workers[0].slots").isNumber());
        http.perform(get("/actuator/health")).andExpect(status().isOk());
    }

    private long create(String body) throws Exception {
        String answer = http.perform(send(body)).andExpect(status().isCreated()).andReturn().getResponse()
                .getContentAsString();
        return json.readTree(answer).path("id").asLong();
    }

    private static MockHttpServletRequestBuilder send(String body) {
        return post("/api/jobs").contentType(MediaType.APPLICATION_JSON).content(body);
    }
}
