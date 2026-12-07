package io.kestra.plugin.ray.job;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.exception.ExceptionUtils;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.InputFilesInterface;
import io.kestra.core.models.tasks.NamespaceFiles;
import io.kestra.core.models.tasks.NamespaceFilesInterface;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.runners.PluginUtilsService;
import io.kestra.core.runners.FilesService;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.Await;
import io.kestra.core.utils.NamespaceFilesUtils;

import io.kestra.plugin.ray.JobStatus;
import io.kestra.plugin.ray.RayTasks;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Submit a job to a Ray cluster",
    description = """
        Submits an entrypoint to the Ray Jobs API, streams its logs into the task logs and fails the task when the Ray job ends `FAILED` or `STOPPED`.

        The `submissionId` is derived from the task run (`kestra-<taskRunId>`), and the Ray job is tagged with the task run ID in its metadata. When a Kestra Worker restarts, the task looks up the Ray jobs of its task run: it reattaches to one that is still running, else collects the result of one that succeeded, else submits a new job.
        A job that ended `FAILED` or `STOPPED` is never reused, so a Kestra `retry` submits a new job under a numbered `submissionId` (`kestra-<taskRunId>-1`, `-2`, ...). If a Ray job fails while the Worker is down, the restarted task submits a new one instead of reporting the failure.

        Killing the execution or hitting the task `timeout` stops the Ray job. A graceful Worker shutdown leaves it running so the resubmitted task can reattach.

        Logs are read when the job's logs endpoint is polled, so lines appear with a delay of up to `pollFrequency`, and a task that reattaches re-emits the job logs from the start. Reading logs is best effort: a failed log fetch is logged as a warning and never fails the task, and a log larger than Jackson's 20M-character string limit stops being streamed while the job is still followed to completion. Ray returns the whole log on every poll, so a long and verbose job makes each poll heavier, raise `pollFrequency` for such jobs. Print `::{"outputs": {"key": "value"}}::` on its own line from the job to expose values as task outputs.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Submit a Python script stored in the namespace files and wait for it",
            full = true,
            code = """
                id: ray_submit
                namespace: company.team

                tasks:
                  - id: train
                    type: io.kestra.plugin.ray.job.Submit
                    address: http://ray-head:8265
                    entrypoint: python train.py
                    namespaceFiles:
                      enabled: true
                    runtimeEnv:
                      pip:
                        - scikit-learn
                      env_vars:
                        EPOCHS: "10"
                    entrypointNumCpus: 2
                """
        ),
        @Example(
            title = "Submit a job without waiting and check it later",
            full = true,
            code = """
                id: ray_submit_async
                namespace: company.team

                tasks:
                  - id: submit
                    type: io.kestra.plugin.ray.job.Submit
                    address: http://ray-head:8265
                    token: "{{ secret('RAY_TOKEN') }}"
                    entrypoint: python train.py
                    wait: false

                  - id: get
                    type: io.kestra.plugin.ray.job.Get
                    address: http://ray-head:8265
                    token: "{{ secret('RAY_TOKEN') }}"
                    submissionId: "{{ outputs.submit.submissionId }}"
                """
        )
    }
)
public class Submit extends AbstractRayJob implements RunnableTask<Submit.Output>, NamespaceFilesInterface, InputFilesInterface {
    private static final String SUBMISSION_ID_PREFIX = "kestra-";
    private static final String TASK_RUN_METADATA_KEY = "kestra_task_run_id";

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
        title = "Runtime environment",
        description = """
            Ray [runtime environment](https://docs.ray.io/en/latest/ray-core/handling-dependencies.html#runtime-environments) passed through as is, for example `pip`, `uv`, `conda` or `env_vars`.
            When `namespaceFiles` or `inputFiles` are set, `working_dir` is overridden with the uploaded files.
            """
    )
    @PluginProperty(group = "execution")
    private Property<Map<String, Object>> runtimeEnv;

    @Schema(
        title = "Entrypoint CPUs",
        description = """
            CPU cores reserved for the entrypoint process, separately from the Ray tasks and actors it creates. Must be 0 or more.
            """
    )
    @PluginProperty(group = "execution")
    private Property<@DecimalMin("0") Double> entrypointNumCpus;

    @Schema(
        title = "Entrypoint GPUs",
        description = """
            GPUs reserved for the entrypoint process, separately from the Ray tasks and actors it creates. Must be 0 or more.
            """
    )
    @PluginProperty(group = "execution")
    private Property<@DecimalMin("0") Double> entrypointNumGpus;

    @Schema(
        title = "Entrypoint custom resources",
        description = """
            Custom resources reserved for the entrypoint process, as a map of resource name to quantity.
            """
    )
    @PluginProperty(group = "execution")
    private Property<Map<String, Double>> entrypointResources;

    @Schema(
        title = "Job metadata",
        description = """
            Key/value strings stored on the Ray job. The Kestra `kestra_flow_id`, `kestra_namespace`, `kestra_execution_id` and `kestra_task_run_id` keys are always added and take precedence.
            """
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, String>> metadata;

    @Schema(
        title = "Wait for the job",
        description = """
            When `true` (default), waits for the Ray job to end and fails the task if it did not succeed. When `false`, returns right after the job is submitted, use `io.kestra.plugin.ray.job.Get` to check it later.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> wait = Property.ofValue(true);

    @Schema(
        title = "Poll frequency",
        description = """
            Interval between status checks and log fetches while waiting, it must be positive. Default 5s. A status check that fails is retried, the task fails after 5 consecutive errors.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Duration> pollFrequency = Property.ofValue(Duration.ofSeconds(5));

    @PluginProperty(group = "source")
    private NamespaceFiles namespaceFiles;

    @PluginProperty(group = "source")
    private Object inputFiles;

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
        var rWait = runContext.render(wait).as(Boolean.class).orElse(true);
        var rPollFrequency = RayTasks.pollFrequency(runContext, pollFrequency);
        var rTaskRunId = runContext.render("{{ taskrun.id }}");

        try (var client = client(runContext)) {
            var target = resolve(runContext, client, SUBMISSION_ID_PREFIX + rTaskRunId, rTaskRunId);
            var submissionId = target.submissionId();

            killable.set(() -> stopRayJob(runContext, submissionId));

            if (target.existing() == null) {
                logger.info("Submitting Ray job '{}'", submissionId);
                submit(runContext, client, submissionId, rTaskRunId);
            } else {
                logger.info("Reattaching to Ray job '{}' ({}), its logs are emitted again from the start", submissionId, target.existing().status());
            }

            if (isKilled.get()) {
                stopRayJob(runContext, submissionId);
                throw new IllegalStateException("The execution was killed before Ray job '%s' could be followed, the job was stopped.".formatted(submissionId));
            }

            if (!rWait) {
                return output(runContext, findRequired(runContext, client, submissionId), Map.of());
            }

            return waitForJob(runContext, client, submissionId, rPollFrequency);
        }
    }

    @Override
    public void kill() {
        if (isKilled.compareAndSet(false, true)) {
            var stop = killable.get();
            if (stop != null) {
                stop.run();
            }
        }
    }

    private record Target(String submissionId, JobDetails existing) {
    }

    private Target resolve(RunContext runContext, HttpClient client, String baseSubmissionId, String rTaskRunId) throws Exception {
        var baseJob = findJob(runContext, client, baseSubmissionId);
        if (baseJob.isEmpty()) {
            return new Target(baseSubmissionId, null);
        }
        if (!baseJob.get().isTerminal() || baseJob.get().isSucceeded()) {
            return new Target(baseSubmissionId, baseJob.get());
        }

        var taskRunJobs = new ArrayList<>(findTaskRunJobs(runContext, client, rTaskRunId));
        if (taskRunJobs.stream().noneMatch(job -> baseSubmissionId.equals(job.submissionId()))) {
            taskRunJobs.add(baseJob.get());
        }
        var existing = taskRunJobs.stream().filter(job -> !job.isTerminal()).findFirst()
            .or(() -> taskRunJobs.stream().filter(JobDetails::isSucceeded).findFirst());
        return existing
            .map(job -> new Target(job.submissionId(), job))
            .orElseGet(() -> new Target(RayTasks.nextName(baseSubmissionId, taskRunJobs.stream().map(JobDetails::submissionId).toList()), null));
    }

    private void stopRayJob(RunContext runContext, String submissionId) {
        try (var client = client(runContext)) {
            runContext.logger().info("Stopping Ray job '{}'", submissionId);
            stopJob(runContext, client, submissionId);
        } catch (Exception e) {
            runContext.logger().warn("Unable to stop Ray job '{}'", submissionId, e);
        }
    }

    private List<JobDetails> findTaskRunJobs(RunContext runContext, HttpClient client, String rTaskRunId) throws Exception {
        var response = call(runContext, client, "GET", "/api/jobs/", null, JobDetails[].class);
        if (response.getBody() == null) {
            return List.of();
        }

        return Arrays.stream(response.getBody())
            .filter(job -> job.submissionId() != null && job.metadata() != null && rTaskRunId.equals(job.metadata().get(TASK_RUN_METADATA_KEY)))
            .toList();
    }

    private JobDetails findRequired(RunContext runContext, HttpClient client, String submissionId) throws Exception {
        return findJob(runContext, client, submissionId)
            .orElseThrow(() -> new IllegalStateException("Ray job '%s' no longer exists, it may have been deleted from the Ray cluster.".formatted(submissionId)));
    }

    private void submit(RunContext runContext, HttpClient client, String submissionId, String rTaskRunId) throws Exception {
        var body = new HashMap<String, Object>();
        body.put("entrypoint", runContext.render(entrypoint).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`entrypoint` must be set to the command Ray runs, for example `python train.py`.")));
        body.put("submission_id", submissionId);

        var rRuntimeEnv = new HashMap<>(runContext.render(runtimeEnv).asMap(String.class, Object.class));
        var workingDirUri = uploadWorkingDir(runContext, client);
        if (workingDirUri != null) {
            rRuntimeEnv.put("working_dir", workingDirUri);
        }
        if (!rRuntimeEnv.isEmpty()) {
            body.put("runtime_env", rRuntimeEnv);
        }

        var rMetadata = new LinkedHashMap<>(runContext.render(metadata).asMap(String.class, String.class));
        rMetadata.put("kestra_flow_id", runContext.render("{{ flow.id }}"));
        rMetadata.put("kestra_namespace", runContext.render("{{ flow.namespace }}"));
        rMetadata.put("kestra_execution_id", runContext.render("{{ execution.id }}"));
        rMetadata.put(TASK_RUN_METADATA_KEY, rTaskRunId);
        body.put("metadata", rMetadata);

        runContext.render(entrypointNumCpus).as(Double.class).ifPresent(value -> body.put("entrypoint_num_cpus", value));
        runContext.render(entrypointNumGpus).as(Double.class).ifPresent(value -> body.put("entrypoint_num_gpus", value));
        var rResources = runContext.render(entrypointResources).asMap(String.class, Double.class);
        if (!rResources.isEmpty()) {
            body.put("entrypoint_resources", rResources);
        }

        call(runContext, client, "POST", "/api/jobs/", body, Map.class);
    }

    private Output waitForJob(RunContext runContext, HttpClient client, String submissionId, Duration pollFrequency) throws Exception {
        var logger = runContext.logger();
        var outputs = new HashMap<String, Object>();
        var emitted = new int[] { 0 };
        var hasWarnedLogFailure = new boolean[] { false };
        var isLogReadingStopped = new boolean[] { false };
        var isLogIncomplete = new boolean[] { false };
        var hasWarnedUnknownStatus = new boolean[] { false };

        var job = Await.until(
            RayTasks.tolerantPoll(logger, RayTasks::isTransientHttpError, () ->
            {
                var current = findRequired(runContext, client, submissionId);
                if (current.status() == null && !hasWarnedUnknownStatus[0]) {
                    hasWarnedUnknownStatus[0] = true;
                    logger.warn("Ray job '{}' has a status this plugin does not recognise, polling continues until it ends", submissionId);
                }

                isLogIncomplete[0] = isLogReadingStopped[0];
                if (!isLogReadingStopped[0]) {
                    try {
                        emitted[0] = emitNewLogs(runContext, client, submissionId, emitted[0], current.isTerminal(), outputs);
                    } catch (Exception e) {
                        isLogIncomplete[0] = true;
                        if (ExceptionUtils.indexOfType(e, StreamConstraintsException.class) >= 0) {
                            isLogReadingStopped[0] = true;
                            logger.warn("The logs of Ray job '{}' are too large to be read, they are no longer streamed and the job is still followed to completion", submissionId);
                        } else if (!hasWarnedLogFailure[0]) {
                            hasWarnedLogFailure[0] = true;
                            logger.warn("Unable to read logs of Ray job '{}', status polling continues: {}", submissionId, e.getMessage());
                        }
                    }
                }
                if (current.isTerminal() && isLogIncomplete[0]) {
                    logger.warn("The logs of Ray job '{}' were not fully read, its `outputs` may be incomplete", submissionId);
                }
                return current.isTerminal() ? current : null;
            }),
            pollFrequency
        );

        var output = output(runContext, job, outputs);
        if (!job.isSucceeded()) {
            throw new RunnableTaskException(
                "Ray job '%s' ended %s%s. See %s".formatted(submissionId, job.status(), job.message() == null ? "" : ": %s".formatted(failureReason(job.message())), output.getDashboardUrl()),
                output
            );
        }
        return output;
    }

    // Ray appends the job logs to its failure message, they were already streamed
    private static String failureReason(String message) {
        return message.lines().findFirst().orElse("").replaceFirst(",? ?last available logs.*$", "");
    }

    // Ray returns the whole log on every call: only complete lines after `from` are emitted until the job ends
    private int emitNewLogs(RunContext runContext, HttpClient client, String submissionId, int from, boolean isFinal, Map<String, Object> outputs) throws Exception {
        var response = call(runContext, client, "GET", "/api/jobs/%s/logs".formatted(submissionId), null, Map.class);
        var logs = response.getBody() == null ? null : (String) response.getBody().get("logs");
        if (logs == null) {
            return from;
        }

        var end = isFinal ? logs.length() : logs.lastIndexOf('\n') + 1;
        if (end <= from) {
            return from;
        }

        logs.substring(from, end).lines()
            .forEach(line -> outputs.putAll(PluginUtilsService.parseOut(line, runContext.logger(), runContext, false, Instant.now())));
        return end;
    }

    private Output output(RunContext runContext, JobDetails job, Map<String, Object> outputs) throws IllegalVariableEvaluationException {
        return Output.builder()
            .submissionId(job.submissionId())
            .status(job.status())
            .startTime(job.startInstant())
            .endTime(job.endInstant())
            .dashboardUrl(dashboardUrl(runContext, job.submissionId()))
            .outputs(outputs)
            .build();
    }

    private String uploadWorkingDir(RunContext runContext, HttpClient client) throws Exception {
        if (namespaceFiles == null && inputFiles == null) {
            return null;
        }

        if (namespaceFiles != null && runContext.render(namespaceFiles.getEnabled()).as(Boolean.class).orElse(true)) {
            NamespaceFilesUtils.loadNamespaceFiles(runContext, namespaceFiles);
        }
        if (inputFiles != null) {
            FilesService.inputFiles(runContext, inputFiles);
        }

        var workingDir = runContext.workingDir().path();
        List<Path> files;
        try (var walk = Files.walk(workingDir)) {
            files = walk
                .filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                .sorted()
                .toList();
        }
        if (files.isEmpty()) {
            return null;
        }

        var packageName = "_ray_pkg_%s.zip".formatted(hash(workingDir, files));
        var path = "/api/packages/gcs/%s".formatted(packageName);
        if (callIfFound(runContext, client, "GET", path, String.class).isPresent()) {
            runContext.logger().info("Working directory package '{}' already exists on the Ray cluster", packageName);
        } else {
            var zip = zip(runContext, workingDir, files);
            runContext.logger().info("Uploading working directory package '{}' ({} files)", packageName, files.size());
            try (var content = Files.newInputStream(zip)) {
                call(runContext, client, "PUT", path, HttpRequest.InputStreamRequestBody.of(content), String.class);
            }
            Files.delete(zip);
        }

        return "gcs://%s".formatted(packageName);
    }

    private static String hash(Path root, List<Path> files) throws IOException, NoSuchAlgorithmException {
        var digest = MessageDigest.getInstance("SHA-256");
        for (var file : files) {
            digest.update(entryName(root, file).getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            try (var content = new DigestInputStream(Files.newInputStream(file), digest)) {
                content.transferTo(OutputStream.nullOutputStream());
            }
        }
        return Hex.encodeHexString(digest.digest()).substring(0, 32);
    }

    private static Path zip(RunContext runContext, Path root, List<Path> files) throws IOException {
        var zip = runContext.workingDir().createTempFile(".zip");
        try (var out = Files.newOutputStream(zip); var zipOut = new ZipOutputStream(out, StandardCharsets.UTF_8)) {
            for (var file : files) {
                zipOut.putNextEntry(new ZipEntry(entryName(root, file)));
                Files.copy(file, zipOut);
                zipOut.closeEntry();
            }
        }
        return zip;
    }

    private static String entryName(Path root, Path file) {
        return root.relativize(file).toString().replace('\\', '/');
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Submission ID",
            description = """
                Ray submission ID of the job, use it with `Get` and `Stop`.
                """
        )
        private final String submissionId;

        @Schema(
            title = "Job status",
            description = """
                Ray job status: `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED` or `STOPPED`.
                """
        )
        private final JobStatus status;

        @Schema(
            title = "Start time",
            description = """
                When the Ray job started.
                """
        )
        private final Instant startTime;

        @Schema(
            title = "End time",
            description = """
                When the Ray job ended, empty while it is running.
                """
        )
        private final Instant endTime;

        @Schema(
            title = "Dashboard URL",
            description = """
                Link to the job in the Ray dashboard.
                """
        )
        private final String dashboardUrl;

        @Schema(
            title = "Job outputs",
            description = """
                Values printed by the job as `::{\"outputs\": {...}}::` log lines.
                """
        )
        private final Map<String, Object> outputs;
    }
}
