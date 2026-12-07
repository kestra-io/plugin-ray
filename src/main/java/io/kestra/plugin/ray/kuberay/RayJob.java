package io.kestra.plugin.ray.kuberay;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.GenericKubernetesResourceBuilder;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.models.tasks.runners.ScriptService;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.Await;

import io.kestra.plugin.kubernetes.shared.models.Connection;
import io.kestra.plugin.kubernetes.shared.services.PodService;
import io.kestra.plugin.ray.JobStatus;
import io.kestra.plugin.ray.RayTasks;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Run a Ray job with a KubeRay RayJob",
    description = """
        Creates a KubeRay `RayJob` custom resource, which starts an ephemeral Ray cluster for the job, and waits until the job ends. The task fails when the job ends `FAILED` or `STOPPED`. The KubeRay operator must be installed in the cluster.

        The resource name is derived from the task run (`kestra-<taskRunId>`) and labeled with `kestra.io/taskrun-id` and the Kestra flow, namespace, execution and task. When a Kestra Worker restarts, the task lists the `RayJob` resources labeled with its task run: it reattaches to one that is still running, else collects the result of one that succeeded, else creates a new one.
        A `RayJob` that ended `FAILED` or `STOPPED` is never reused, so a Kestra `retry` creates a new one under a numbered name (`kestra-<taskRunId>-1`, `-2`, ...). If a `RayJob` fails while the Worker is down, the restarted task creates a new one instead of reporting the failure.

        Killing the execution or hitting the task `timeout` deletes the `RayJob`, which also removes its Ray cluster. A graceful Worker shutdown leaves it running so the resubmitted task can reattach.
        With `shutdownAfterJobFinishes`, the operator deletes the Ray cluster after the job ends (after `ttlSecondsAfterFinished` when set) and keeps the `RayJob` resource. KubeRay does not expose the job logs, so none are streamed.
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

    private static final Set<String> TERMINAL_DEPLOYMENT_STATUSES = Set.of("Complete", "Failed", "ValidationFailed");
    private static final String LABEL_PREFIX = "kestra.io/";
    private static final String TASK_RUN_LABEL = "kestra.io/taskrun-id";

    @Schema(
        title = "Kubernetes connection",
        description = """
            Connection settings for the cluster. If omitted, the client resolves credentials in order: system properties, environment variables, kubeconfig, then in-cluster service account.
            """
    )
    @PluginProperty(group = "connection")
    private Connection connection;

    @Schema(
        title = "Namespace",
        description = """
            Kubernetes namespace where the `RayJob` is created.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> namespace;

    @Schema(
        title = "Entrypoint",
        description = """
            Shell command that Ray runs as the job driver, for example `python train.py`.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> entrypoint;

    @Schema(
        title = "Ray cluster spec",
        description = """
            The `rayClusterSpec` of the `RayJob`, as defined by the [KubeRay API](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/rayjob-quick-start.html), with `headGroupSpec` and `workerGroupSpecs`.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<Map<String, Object>> rayClusterSpec;

    @Schema(
        title = "Runtime environment",
        description = """
            Ray [runtime environment](https://docs.ray.io/en/latest/ray-core/handling-dependencies.html#runtime-environments), for example `pip`, `uv`, `conda` or `env_vars`. Sent to KubeRay as `runtimeEnvYAML`.
            """
    )
    @PluginProperty(group = "execution")
    private Property<Map<String, Object>> runtimeEnv;

    @Schema(
        title = "Shutdown the cluster after the job",
        description = """
            Whether KubeRay deletes the Ray cluster once the job ends. Default `true`.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> shutdownAfterJobFinishes = Property.ofValue(true);

    @Schema(
        title = "Time to live after the job ends",
        description = """
            Seconds KubeRay waits after the job ends before deleting its Ray cluster. Must be 0 or more. Default 0, the cluster is deleted as soon as the job ends. Only used when `shutdownAfterJobFinishes` is `true`. The `RayJob` resource itself is kept.
            """
    )
    @PluginProperty(group = "execution")
    private Property<@Min(0) Integer> ttlSecondsAfterFinished;

    @Schema(
        title = "Poll frequency",
        description = """
            Interval between status checks while waiting, it must be positive. Default 5s. Failed requests to the Kubernetes API are retried by the client.
            """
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
        var rNamespace = runContext.render(namespace).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`namespace` must be set to the Kubernetes namespace of the RayJob, for example `ray`."));
        var rPollFrequency = RayTasks.pollFrequency(runContext, pollFrequency);
        var labels = ScriptService.labels(runContext, LABEL_PREFIX);
        var rTaskRunId = runContext.render("{{ taskrun.id }}");
        var baseName = "kestra-%s".formatted(rTaskRunId).toLowerCase();

        try (var client = PodService.client(runContext, connection)) {
            var rayJobs = client.genericKubernetesResources(RAY_JOB).inNamespace(rNamespace);

            var taskRunJobs = rayJobs.withLabel(TASK_RUN_LABEL, labels.get(TASK_RUN_LABEL)).list().getItems();
            var existing = taskRunJobs.stream().filter(rayJob -> !isDone(rayJob)).findFirst()
                .or(() -> taskRunJobs.stream().filter(RayJob::isSucceeded).findFirst());
            var name = existing.map(rayJob -> rayJob.getMetadata().getName())
                .orElseGet(() -> RayTasks.nextName(baseName, taskRunJobs.stream().map(rayJob -> rayJob.getMetadata().getName()).toList()));

            killable.set(() -> delete(runContext, rNamespace, name));

            if (existing.isEmpty()) {
                logger.info("Creating RayJob '{}' in namespace '{}'", name, rNamespace);
                rayJobs.resource(rayJob(runContext, rNamespace, name, labels)).create();
            } else {
                logger.info("Reattaching to RayJob '{}' in namespace '{}' ({})", name, rNamespace, status(existing.get()));
            }

            if (isKilled.get()) {
                delete(runContext, rNamespace, name);
                throw new IllegalStateException("The execution was killed before RayJob '%s' could be followed, the RayJob was deleted.".formatted(name));
            }

            var rayJob = Await.until(
                () ->
                {
                    var current = rayJobs.withName(name).get();
                    if (current == null) {
                        throw new IllegalStateException("RayJob '%s' no longer exists in namespace '%s', it may have been deleted.".formatted(name, rNamespace));
                    }
                    return isDone(current) ? current : null;
                },
                rPollFrequency
            );

            var output = Output.builder()
                .name(name)
                .status(status(rayJob))
                .startTime(instant(rayJob, "startTime"))
                .endTime(instant(rayJob, "endTime"))
                .dashboardUrl(rayJob.<String> get("status", "dashboardURL"))
                .build();

            if (!isSucceeded(rayJob)) {
                var message = rayJob.<String> get("status", "message");
                throw new RunnableTaskException(
                    "RayJob '%s' ended %s%s".formatted(
                        name,
                        Optional.ofNullable(status(rayJob)).map(Enum::name).orElse(rayJob.<String> get("status", "jobDeploymentStatus")),
                        message == null ? "" : ": %s".formatted(message)
                    ),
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
        try (var client = PodService.client(runContext, connection)) {
            runContext.logger().info("Deleting RayJob '{}' in namespace '{}'", name, rNamespace);
            client.genericKubernetesResources(RAY_JOB).inNamespace(rNamespace).withName(name).delete();
        } catch (Exception e) {
            runContext.logger().warn("Unable to delete RayJob '{}' in namespace '{}'", name, rNamespace, e);
        }
    }

    private GenericKubernetesResource rayJob(RunContext runContext, String rNamespace, String name, Map<String, String> labels) throws Exception {
        var spec = new LinkedHashMap<String, Object>();
        spec.put("entrypoint", runContext.render(entrypoint).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`entrypoint` must be set to the command Ray runs, for example `python train.py`.")));
        spec.put("rayClusterSpec", runContext.render(rayClusterSpec).asMap(String.class, Object.class));
        spec.put("shutdownAfterJobFinishes", runContext.render(shutdownAfterJobFinishes).as(Boolean.class).orElse(true));

        var rRuntimeEnv = runContext.render(runtimeEnv).asMap(String.class, Object.class);
        if (!rRuntimeEnv.isEmpty()) {
            spec.put("runtimeEnvYAML", JacksonMapper.ofYaml().writeValueAsString(rRuntimeEnv));
        }
        runContext.render(ttlSecondsAfterFinished).as(Integer.class).ifPresent(ttl -> spec.put("ttlSecondsAfterFinished", ttl));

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

    private static JobStatus status(GenericKubernetesResource rayJob) {
        return JobStatus.of(rayJob.<String> get("status", "jobStatus"));
    }

    private static boolean isSucceeded(GenericKubernetesResource rayJob) {
        return status(rayJob) == JobStatus.SUCCEEDED;
    }

    private static boolean isDone(GenericKubernetesResource rayJob) {
        var status = status(rayJob);
        var deploymentStatus = rayJob.<String> get("status", "jobDeploymentStatus");
        return (status != null && status.isTerminal())
            || (deploymentStatus != null && TERMINAL_DEPLOYMENT_STATUSES.contains(deploymentStatus));
    }

    private static Instant instant(GenericKubernetesResource rayJob, String field) {
        var value = rayJob.<String> get("status", field);
        return value == null ? null : Instant.parse(value);
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "RayJob name",
            description = """
                Name of the `RayJob` resource, derived from the task run.
                """
        )
        private final String name;

        @Schema(
            title = "Job status",
            description = """
                Ray job status reported by KubeRay: `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED` or `STOPPED`.
                """
        )
        private final JobStatus status;

        @Schema(
            title = "Start time",
            description = """
                When KubeRay started the `RayJob`.
                """
        )
        private final Instant startTime;

        @Schema(
            title = "End time",
            description = """
                When the `RayJob` ended.
                """
        )
        private final Instant endTime;

        @Schema(
            title = "Dashboard URL",
            description = """
                In-cluster URL of the Ray dashboard, set by KubeRay when available.
                """
        )
        private final String dashboardUrl;
    }
}
