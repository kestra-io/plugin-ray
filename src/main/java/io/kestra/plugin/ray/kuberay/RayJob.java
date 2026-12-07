package io.kestra.plugin.ray.kuberay;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.Await;
import io.kestra.plugin.kubernetes.shared.models.Connection;
import io.kestra.plugin.kubernetes.shared.services.PodService;

import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import static io.kestra.core.utils.Rethrow.throwSupplier;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Run a Ray job with a KubeRay RayJob",
    description = """
        Creates a KubeRay `RayJob` custom resource, which starts an ephemeral Ray cluster for the job, and waits until the job ends. The task fails when the job ends `FAILED` or `STOPPED`. The KubeRay operator must be installed in the cluster.

        The resource name is derived from the task run (`kestra-<taskRunId>`) and labeled with the Kestra flow, namespace, execution and task run, so when a Kestra Worker restarts the task reattaches to the existing `RayJob` instead of creating a second one.
        When the previous `RayJob` of this task run ended `FAILED` or `STOPPED` (for example a Kestra `retry`), a new one is created under a numbered name (`kestra-<taskRunId>-1`, `-2`, ...).
        If a `RayJob` fails while the Worker is down, the restarted task creates a new one instead of reporting the failure.

        Killing the execution or hitting the task `timeout` deletes the `RayJob`, which also removes its Ray cluster. A graceful Worker shutdown leaves it running so the resubmitted task can reattach.
        With a `ttlSecondsAfterFinished`, the operator deletes the `RayJob` after it ends, so a task that restarts later creates a new one.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Run a job on an ephemeral Ray cluster and delete the cluster when it ends",
            full = true,
            code = """
                id: kuberay_job
                namespace: company.team

                tasks:
                  - id: ray_job
                    type: io.kestra.plugin.ray.kuberay.RayJob
                    connection:
                      masterUrl: "{{ secret('K8S_MASTER_URL') }}"
                      oauthToken: "{{ secret('K8S_TOKEN') }}"
                    namespace: ray
                    entrypoint: python -c "import ray; ray.init(); print(ray.cluster_resources())"
                    runtimeEnv:
                      pip:
                        - numpy
                    shutdownAfterJobFinishes: true
                    ttlSecondsAfterFinished: 300
                    rayClusterSpec:
                      rayVersion: "2.55.1"
                      headGroupSpec:
                        rayStartParams:
                          dashboard-host: "0.0.0.0"
                        template:
                          spec:
                            containers:
                              - name: ray-head
                                image: rayproject/ray:2.55.1
                      workerGroupSpecs:
                        - groupName: workers
                          replicas: 1
                          minReplicas: 1
                          maxReplicas: 1
                          rayStartParams: {}
                          template:
                            spec:
                              containers:
                                - name: ray-worker
                                  image: rayproject/ray:2.55.1
                """
        )
    }
)
public class RayJob extends Task implements RunnableTask<RayJob.Output> {
    private static final ResourceDefinitionContext RAY_JOB = new ResourceDefinitionContext.Builder()
        .withGroup("ray.io")
        .withVersion("v1")
        .withKind("RayJob")
        .withPlural("rayjobs")
        .withNamespaced(true)
        .build();

    private static final Set<String> TERMINAL_JOB_STATUSES = Set.of("SUCCEEDED", "FAILED", "STOPPED");
    private static final Set<String> TERMINAL_DEPLOYMENT_STATUSES = Set.of("Complete", "Failed", "ValidationFailed");
    private static final int MAX_NAME_LENGTH = 40;
    private static final int MAX_LABEL_LENGTH = 63;

    @Schema(
        title = "Kubernetes connection",
        description = "Connection settings for the cluster. If omitted, the client resolves credentials in order: system properties, environment variables, kubeconfig, then in-cluster service account."
    )
    @PluginProperty(group = "connection")
    private Connection connection;

    @Schema(
        title = "Namespace",
        description = "Kubernetes namespace where the `RayJob` is created."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> namespace;

    @Schema(
        title = "Entrypoint",
        description = "Shell command that Ray runs as the job driver, for example `python train.py`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> entrypoint;

    @Schema(
        title = "Ray cluster spec",
        description = "The `rayClusterSpec` of the `RayJob`, as defined by the [KubeRay API](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/rayjob-quick-start.html), with `headGroupSpec` and `workerGroupSpecs`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<Map<String, Object>> rayClusterSpec;

    @Schema(
        title = "Runtime environment",
        description = "Ray [runtime environment](https://docs.ray.io/en/latest/ray-core/handling-dependencies.html#runtime-environments), for example `pip`, `uv`, `conda` or `env_vars`. Sent to KubeRay as `runtimeEnvYAML`."
    )
    @PluginProperty(group = "execution")
    private Property<Map<String, Object>> runtimeEnv;

    @Schema(
        title = "Shutdown the cluster after the job",
        description = "Whether KubeRay deletes the Ray cluster once the job ends. Default `true`."
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> shutdownAfterJobFinishes = Property.ofValue(true);

    @Schema(
        title = "Time to live after the job ends",
        description = "Seconds KubeRay waits after the job ends before deleting the `RayJob` and its cluster. Only used when `shutdownAfterJobFinishes` is `true`. By default the `RayJob` is kept."
    )
    @PluginProperty(group = "execution")
    private Property<Integer> ttlSecondsAfterFinished;

    @Schema(
        title = "Poll frequency",
        description = "Interval between status checks while waiting. Default 5s."
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Duration> pollFrequency = Property.ofValue(Duration.ofSeconds(5));

    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    private final transient AtomicReference<Runnable> killable = new AtomicReference<>();

    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    private final transient AtomicBoolean isKilled = new AtomicBoolean(false);

    @Override
    public Output run(RunContext runContext) throws Exception {
        var logger = runContext.logger();
        var rNamespace = runContext.render(namespace).as(String.class).orElseThrow();
        var rPollFrequency = runContext.render(pollFrequency).as(Duration.class).orElse(Duration.ofSeconds(5));
        var baseName = resourceName(runContext.render("{{ taskrun.id }}"));

        try (var client = PodService.client(runContext, connection)) {
            var rayJobs = client.genericKubernetesResources(RAY_JOB).inNamespace(rNamespace);

            var name = baseName;
            var existing = rayJobs.withName(name).get();
            for (var attempt = 1; existing != null && isDone(existing) && !isSucceeded(existing); attempt++) {
                logger.info("RayJob '{}' ended {}, creating a new one", name, jobStatus(existing));
                name = baseName + "-" + attempt;
                existing = rayJobs.withName(name).get();
            }

            var rName = name;
            killable.set(() -> delete(runContext, rNamespace, rName));

            if (existing == null) {
                rayJobs.resource(rayJob(runContext, rNamespace, name)).create();
                logger.info("Created RayJob '{}' in namespace '{}'", name, rNamespace);
            } else {
                logger.info("Reattaching to RayJob '{}' in namespace '{}' ({})", name, rNamespace, jobStatus(existing));
            }

            var rayJob = Await.until(
                throwSupplier(() ->
                {
                    var current = rayJobs.withName(rName).get();
                    if (current == null) {
                        throw new IllegalStateException("RayJob '" + rName + "' no longer exists in namespace '" + rNamespace + "', it may have been deleted or reached its `ttlSecondsAfterFinished`.");
                    }
                    return isDone(current) ? current : null;
                }),
                rPollFrequency
            );

            var output = Output.builder()
                .name(name)
                .namespace(rNamespace)
                .jobStatus(jobStatus(rayJob))
                .startTime(instant(rayJob, "startTime"))
                .endTime(instant(rayJob, "endTime"))
                .dashboardUrl(rayJob.<String> get("status", "dashboardURL"))
                .build();

            if (!isSucceeded(rayJob)) {
                var message = rayJob.<String> get("status", "message");
                throw new RunnableTaskException(
                    "RayJob '" + name + "' ended " + jobStatus(rayJob) + " (deployment status " + rayJob.<String> get("status", "jobDeploymentStatus") + ")" + (message == null ? "" : ": " + message),
                    output
                );
            }

            return output;
        }
    }

    @Override
    public void kill() {
        if (isKilled.compareAndSet(false, true)) {
            var delete = killable.get();
            if (delete != null) {
                delete.run();
            }
        }
    }

    private void delete(RunContext runContext, String rNamespace, String name) {
        try (KubernetesClient client = PodService.client(runContext, connection)) {
            runContext.logger().info("Deleting RayJob '{}' in namespace '{}'", name, rNamespace);
            client.genericKubernetesResources(RAY_JOB).inNamespace(rNamespace).withName(name).delete();
        } catch (Exception e) {
            runContext.logger().warn("Unable to delete RayJob '{}' in namespace '{}'", name, rNamespace, e);
        }
    }

    private GenericKubernetesResource rayJob(RunContext runContext, String rNamespace, String name) throws Exception {
        var spec = new LinkedHashMap<String, Object>();
        spec.put("entrypoint", runContext.render(entrypoint).as(String.class).orElseThrow());
        spec.put("rayClusterSpec", runContext.render(rayClusterSpec).asMap(String.class, Object.class));
        spec.put("shutdownAfterJobFinishes", runContext.render(shutdownAfterJobFinishes).as(Boolean.class).orElse(true));

        var rRuntimeEnv = runContext.render(runtimeEnv).asMap(String.class, Object.class);
        if (!rRuntimeEnv.isEmpty()) {
            spec.put("runtimeEnvYAML", JacksonMapper.ofYaml().writeValueAsString(rRuntimeEnv));
        }
        runContext.render(ttlSecondsAfterFinished).as(Integer.class).ifPresent(ttl -> spec.put("ttlSecondsAfterFinished", ttl));

        var labels = new HashMap<String, String>();
        labels.put("kestra.io/flow-id", labelValue(runContext.render("{{ flow.id }}")));
        labels.put("kestra.io/namespace", labelValue(runContext.render("{{ flow.namespace }}")));
        labels.put("kestra.io/execution-id", labelValue(runContext.render("{{ execution.id }}")));
        labels.put("kestra.io/task-run-id", labelValue(runContext.render("{{ taskrun.id }}")));

        return new GenericKubernetesResourceBuilder()
            .withApiVersion("ray.io/v1")
            .withKind("RayJob")
            .withNewMetadata()
            .withName(name)
            .withNamespace(rNamespace)
            .withLabels(labels)
            .endMetadata()
            .addToAdditionalProperties("spec", spec)
            .build();
    }

    private static String resourceName(String taskRunId) {
        var name = ("kestra-" + taskRunId).toLowerCase().replaceAll("[^a-z0-9-]", "-");
        return name.length() > MAX_NAME_LENGTH ? name.substring(0, MAX_NAME_LENGTH).replaceAll("-+$", "") : name;
    }

    private static String labelValue(String value) {
        var label = value.replaceAll("[^A-Za-z0-9_.-]", "-");
        label = label.length() > MAX_LABEL_LENGTH ? label.substring(0, MAX_LABEL_LENGTH) : label;
        return label.replaceAll("^[^A-Za-z0-9]+|[^A-Za-z0-9]+$", "");
    }

    private static String jobStatus(GenericKubernetesResource rayJob) {
        return rayJob.<String> get("status", "jobStatus");
    }

    private static boolean isSucceeded(GenericKubernetesResource rayJob) {
        return "SUCCEEDED".equals(jobStatus(rayJob));
    }

    private static boolean isDone(GenericKubernetesResource rayJob) {
        var deploymentStatus = rayJob.<String> get("status", "jobDeploymentStatus");
        return (jobStatus(rayJob) != null && TERMINAL_JOB_STATUSES.contains(jobStatus(rayJob)))
            || (deploymentStatus != null && TERMINAL_DEPLOYMENT_STATUSES.contains(deploymentStatus));
    }

    private static Instant instant(GenericKubernetesResource rayJob, String field) {
        var value = rayJob.<String> get("status", field);
        return value == null ? null : Instant.parse(value);
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "RayJob name", description = "Name of the `RayJob` resource, derived from the task run.")
        private final String name;

        @Schema(title = "Namespace", description = "Kubernetes namespace of the `RayJob`.")
        private final String namespace;

        @Schema(title = "Job status", description = "Ray job status reported by KubeRay: `SUCCEEDED`, `FAILED` or `STOPPED`.")
        private final String jobStatus;

        @Schema(title = "Start time", description = "When KubeRay started the `RayJob`.")
        private final Instant startTime;

        @Schema(title = "End time", description = "When the `RayJob` ended.")
        private final Instant endTime;

        @Schema(title = "Dashboard URL", description = "In-cluster URL of the Ray dashboard, set by KubeRay when available.")
        private final String dashboardUrl;
    }
}
