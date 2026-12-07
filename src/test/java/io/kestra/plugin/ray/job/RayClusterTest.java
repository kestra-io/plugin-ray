package io.kestra.plugin.ray.job;

import java.net.URI;
import java.time.Duration;
import java.util.Map;

import jakarta.inject.Inject;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import io.kestra.plugin.ray.JobStatus;

import static org.awaitility.Awaitility.await;

@KestraTest
@Execution(ExecutionMode.SAME_THREAD)
abstract class RayClusterTest {
    static final String ADDRESS = System.getenv().getOrDefault("RAY_ADDRESS", "http://localhost:8265");

    @Inject
    protected RunContextFactory runContextFactory;

    protected Submit.SubmitBuilder<?, ?> submit(String entrypoint) {
        return Submit.builder()
            .id(IdUtils.create())
            .type(Submit.class.getName())
            .address(Property.ofValue(ADDRESS))
            .entrypoint(Property.ofValue(entrypoint))
            .pollFrequency(Property.ofValue(Duration.ofSeconds(1)));
    }

    protected RunContext runContext(Submit task) {
        return TestsUtils.mockRunContext(runContextFactory, task, Map.of());
    }

    protected Get.Output get(RunContext runContext, String submissionId) throws Exception {
        return Get.builder()
            .id(IdUtils.create())
            .type(Get.class.getName())
            .address(Property.ofValue(ADDRESS))
            .submissionId(Property.ofValue(submissionId))
            .build()
            .run(runContext);
    }

    protected void awaitStatus(RunContext runContext, String submissionId, JobStatus status) {
        await().atMost(Duration.ofSeconds(60)).until(() -> get(runContext, submissionId).getStatus() == status);
    }

    protected void submitRaw(RunContext runContext, String submissionId, String entrypoint) throws Exception {
        var request = HttpRequest.builder()
            .uri(URI.create("%s/api/jobs/".formatted(ADDRESS)))
            .method("POST")
            .body(HttpRequest.JsonRequestBody.of(Map.of("entrypoint", entrypoint, "submission_id", submissionId, "metadata", Map.of("kestra_task_run_id", runContext.render("{{ taskrun.id }}")))))
            .build();
        try (var client = new HttpClient(runContext, null)) {
            client.request(request, String.class);
        }
    }
}
