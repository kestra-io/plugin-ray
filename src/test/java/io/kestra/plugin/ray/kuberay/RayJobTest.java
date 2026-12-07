package io.kestra.plugin.ray.kuberay;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import io.kestra.plugin.kubernetes.shared.models.Connection;
import io.kestra.plugin.ray.JobStatus;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.matchesPattern;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
@EnableKubernetesMockClient(crud = true)
@Execution(ExecutionMode.SAME_THREAD)
class RayJobTest {
    private static final ResourceDefinitionContext RAY_JOB = new ResourceDefinitionContext.Builder()
        .withGroup("ray.io")
        .withVersion("v1")
        .withKind("RayJob")
        .withPlural("rayjobs")
        .withNamespaced(true)
        .build();

    // injected by the fabric8 mock server extension
    KubernetesClient client;

    @Inject
    RunContextFactory runContextFactory;

    private RayJob.RayJobBuilder<?, ?> task() {
        return RayJob.builder()
            .id(IdUtils.create())
            .type(RayJob.class.getName())
            .connection(Connection.builder().masterUrl(Property.ofValue(client.getConfiguration().getMasterUrl())).trustCerts(Property.ofValue(true)).build())
            .namespace(Property.ofValue("ray"))
            .entrypoint(Property.ofValue("python train.py"))
            .rayClusterSpec(Property.ofValue(Map.of("headGroupSpec", Map.of("rayStartParams", Map.of()))))
            .runtimeEnv(Property.ofValue(Map.of("pip", List.of("numpy"))))
            .ttlSecondsAfterFinished(Property.ofValue(60))
            .pollFrequency(Property.ofValue(Duration.ofMillis(200)));
    }

    private RunContext runContext(RayJob task) {
        return TestsUtils.mockRunContext(runContextFactory, task, Map.of());
    }

    private GenericKubernetesResource get(String name) {
        return client.genericKubernetesResources(RAY_JOB).inNamespace("ray").withName(name).get();
    }

    private void setStatus(String name, Map<String, Object> status) {
        var current = get(name);
        current.setAdditionalProperty("status", status);
        client.genericKubernetesResources(RAY_JOB).inNamespace("ray").resource(current).update();
    }

    private Thread finishWhenCreated(String name, Map<String, Object> status) {
        var thread = new Thread(() ->
        {
            await().atMost(Duration.ofSeconds(30)).until(() -> get(name) != null);
            setStatus(name, status);
        });
        thread.start();
        return thread;
    }

    @Test
    void shouldCreateTheRayJobAndWaitForItToSucceed() throws Exception {
        var task = task().build();
        var runContext = runContext(task);
        var name = "kestra-%s".formatted(runContext.render("{{ taskrun.id }}").toLowerCase());
        var thread = finishWhenCreated(name, Map.of(
            "jobStatus", "SUCCEEDED",
            "jobDeploymentStatus", "Complete",
            "dashboardURL", "ray-head-svc:8265",
            "startTime", "2026-01-01T10:00:00Z",
            "endTime", "2026-01-01T10:05:00Z"
        ));

        var output = task.run(runContext);
        thread.join();

        assertThat(output.getName(), is(name));
        assertThat(output.getName(), matchesPattern("[a-z0-9-]{1,63}"));
        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(output.getDashboardUrl(), is("ray-head-svc:8265"));
        assertThat(output.getEndTime().toString(), is("2026-01-01T10:05:00Z"));

        var created = get(name);
        assertThat(created.<String> get("spec", "entrypoint"), is("python train.py"));
        assertThat(created.<String> get("spec", "runtimeEnvYAML"), containsString("numpy"));
        assertThat(created.<Integer> get("spec", "ttlSecondsAfterFinished"), is(60));
        assertThat(created.<Boolean> get("spec", "shutdownAfterJobFinishes"), is(true));
        assertThat(created.getMetadata().getLabels().get("kestra.io/taskrun-id"), is(runContext.render("{{ taskrun.id }}")));
        assertThat(created.getMetadata().getLabels().get("kestra.io/execution-id"), is(runContext.render("{{ execution.id }}")));
    }

    @Test
    void shouldReattachToAnExistingRayJobInsteadOfCreatingAnother() throws Exception {
        var task = task().build();
        var runContext = runContext(task);
        var name = "kestra-%s".formatted(runContext.render("{{ taskrun.id }}").toLowerCase());
        client.genericKubernetesResources(RAY_JOB).inNamespace("ray").resource(
            new GenericKubernetesResourceBuilder()
                .withApiVersion("ray.io/v1")
                .withKind("RayJob")
                .withNewMetadata().withName(name).withNamespace("ray").withLabels(Map.of("kestra.io/taskrun-id", runContext.render("{{ taskrun.id }}"))).endMetadata()
                .addToAdditionalProperties("spec", Map.of("entrypoint", "python existing.py"))
                .addToAdditionalProperties("status", Map.of("jobStatus", "RUNNING", "jobDeploymentStatus", "Running"))
                .build()
        ).create();
        var thread = new Thread(() ->
        {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            setStatus(name, Map.of("jobStatus", "SUCCEEDED", "jobDeploymentStatus", "Complete"));
        });
        thread.start();

        var output = task.run(runContext);
        thread.join();

        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(get(name).<String> get("spec", "entrypoint"), is("python existing.py"));
        assertThat(client.genericKubernetesResources(RAY_JOB).inNamespace("ray").list().getItems().size(), is(1));
    }

    @Test
    void shouldFailWhenTheRayJobFailsAndCreateANewOneOnRetry() throws Exception {
        var task = task().build();
        var runContext = runContext(task);
        var name = "kestra-%s".formatted(runContext.render("{{ taskrun.id }}").toLowerCase());
        var thread = finishWhenCreated(name, Map.of("jobStatus", "FAILED", "jobDeploymentStatus", "Complete", "message", "driver crashed"));

        var exception = assertThrows(RunnableTaskException.class, () -> task.run(runContext));
        thread.join();
        assertThat(exception.getMessage(), containsString("ended FAILED"));
        assertThat(exception.getMessage(), containsString("driver crashed"));

        var retryThread = finishWhenCreated("%s-1".formatted(name), Map.of("jobStatus", "SUCCEEDED", "jobDeploymentStatus", "Complete"));
        var output = task.run(runContext);
        retryThread.join();

        assertThat(output.getName(), endsWith("-1"));
        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
    }

    @Test
    void shouldDeleteTheRayJobWhenKilled() throws Exception {
        var task = task().build();
        var runContext = runContext(task);
        var name = "kestra-%s".formatted(runContext.render("{{ taskrun.id }}").toLowerCase());

        var thread = new Thread(() ->
        {
            try {
                task.run(runContext);
            } catch (Exception ignored) {
                // the wait fails once the RayJob is deleted
            }
        });
        thread.start();
        await().atMost(Duration.ofSeconds(30)).until(() -> get(name) != null);

        task.kill();

        await().atMost(Duration.ofSeconds(30)).until(() -> get(name) == null);
        thread.join(30_000);
    }

    @Test
    void shouldReattachToTheRetryEvenWhenTheFirstRayJobWasDeleted() throws Exception {
        var task = task().build();
        var runContext = runContext(task);
        var rTaskRunId = runContext.render("{{ taskrun.id }}");
        var name = "kestra-%s".formatted(rTaskRunId.toLowerCase());
        var thread = finishWhenCreated(name, Map.of("jobStatus", "FAILED", "jobDeploymentStatus", "Complete"));
        assertThrows(RunnableTaskException.class, () -> task.run(runContext));
        thread.join();

        var retryThread = new Thread(() ->
        {
            await().atMost(Duration.ofSeconds(30)).until(() -> get("%s-1".formatted(name)) != null);
            client.genericKubernetesResources(RAY_JOB).inNamespace("ray").withName(name).delete();
            await().atMost(Duration.ofSeconds(30)).until(() -> get(name) == null);
            setStatus("%s-1".formatted(name), Map.of("jobStatus", "RUNNING", "jobDeploymentStatus", "Running"));
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            setStatus("%s-1".formatted(name), Map.of("jobStatus", "SUCCEEDED", "jobDeploymentStatus", "Complete"));
        });
        retryThread.start();
        var firstRetry = task.run(runContext);
        retryThread.join();
        assertThat(firstRetry.getName(), endsWith("-1"));

        var restarted = task.run(runContext);

        assertThat(restarted.getName(), is("%s-1".formatted(name)));
        assertThat(restarted.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(client.genericKubernetesResources(RAY_JOB).inNamespace("ray").list().getItems().size(), is(1));
    }
}
