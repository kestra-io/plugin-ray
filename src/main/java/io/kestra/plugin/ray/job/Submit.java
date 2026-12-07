package io.kestra.plugin.ray.job;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Writer;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import org.apache.commons.codec.binary.Hex;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.HttpResponse;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.HttpClientException;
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
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.Await;
import io.kestra.core.utils.NamespaceFilesUtils;

import io.kestra.plugin.ray.JobStatus;
import io.kestra.plugin.ray.RayTasks;

import com.fasterxml.jackson.core.JsonToken;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;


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

        Logs are read when the job's logs endpoint is polled, so lines appear with a delay of up to `pollFrequency`, and a task that reattaches re-emits the job logs from the start. Print `::{"outputs": {"key": "value"}}::` on its own line from the job to expose values as task outputs.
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
        description = "Shell command that Ray runs as the job driver, for example `python train.py`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> entrypoint;

    @Schema(
        title = "Runtime environment",
        description = """
            Ray [runtime environment](https://docs.ray.io/en/latest/ray-core/handling-dependencies.html#runtime-environments) passed through as is, for example `pip`, `uv`, `conda` or `env_vars`.
            When `namespaceFiles` or `inputFiles` are set, `working_dir` is overridden with the uploaded files."""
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
        description = "Custom resources reserved for the entrypoint process, as a map of resource name to quantity."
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

    private NamespaceFiles namespaceFiles;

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
        var taskRunId = runContext.render("{{ taskrun.id }}");
        var baseSubmissionId = SUBMISSION_ID_PREFIX + taskRunId;

        try (var client = client(runContext)) {
            var taskRunJobs = findTaskRunJobs(runContext, client, taskRunId);
            var existing = taskRunJobs.stream().filter(job -> !job.isTerminal()).findFirst()
                .or(() -> taskRunJobs.stream().filter(JobDetails::isSucceeded).findFirst());
            var submissionId = existing.map(JobDetails::submissionId)
                .orElseGet(() -> RayTasks.nextName(baseSubmissionId, taskRunJobs.stream().map(JobDetails::submissionId).toList()));

            killable.set(() -> stop(runContext, submissionId));

            if (existing.isEmpty()) {
                logger.info("Submitting Ray job '{}'", submissionId);
                submit(runContext, client, submissionId);
                if (isKilled.get()) {
                    stop(runContext, submissionId);
                    throw new IllegalStateException("The execution was killed while Ray job '" + submissionId + "' was being submitted, the job was stopped.");
                }
            } else {
                logger.info("Reattaching to Ray job '{}' ({}), its logs are emitted again from the start", submissionId, existing.get().status());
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

    private void stop(RunContext runContext, String submissionId) {
        try (var client = client(runContext)) {
            runContext.logger().info("Stopping Ray job '{}'", submissionId);
            stopJob(runContext, client, submissionId);
        } catch (Exception e) {
            runContext.logger().warn("Unable to stop Ray job '{}'", submissionId, e);
        }
    }

    private List<JobDetails> findTaskRunJobs(RunContext runContext, HttpClient client, String taskRunId) throws Exception {
        var response = call(runContext, client, "GET", "/api/jobs/", null, JobDetails[].class);
        if (response.getBody() == null) {
            return List.of();
        }

        return Arrays.stream(response.getBody())
            .filter(job -> job.submissionId() != null && job.metadata() != null && taskRunId.equals(job.metadata().get(TASK_RUN_METADATA_KEY)))
            .toList();
    }

    private JobDetails findRequired(RunContext runContext, HttpClient client, String submissionId) throws Exception {
        return findJob(runContext, client, submissionId)
            .orElseThrow(() -> new IllegalStateException("Ray job '" + submissionId + "' no longer exists, it may have been deleted from the Ray cluster."));
    }

    private void submit(RunContext runContext, HttpClient client, String submissionId) throws Exception {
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
        rMetadata.put(TASK_RUN_METADATA_KEY, runContext.render("{{ taskrun.id }}"));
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
        var outputs = new HashMap<String, Object>();
        var emitted = new long[] { 0 };

        var job = Await.until(
            RayTasks.tolerantPoll(runContext.logger(), HttpClientException.class, () ->
            {
                var current = findRequired(runContext, client, submissionId);
                emitted[0] = emitNewLogs(runContext, client, submissionId, emitted[0], current.isTerminal(), outputs);
                return current.isTerminal() ? current : null;
            }),
            pollFrequency
        );

        var output = output(runContext, job, outputs);
        if (!job.isSucceeded()) {
            throw new RunnableTaskException(
                "Ray job '" + submissionId + "' ended " + job.status() + (job.message() == null ? "" : ": " + job.message()) + ". See " + output.getDashboardUrl(),
                output
            );
        }
        return output;
    }

    // Ray returns the whole log on every call: the log is streamed, the first `from` chars are skipped and only complete lines are emitted until the job ends
    private long emitNewLogs(RunContext runContext, HttpClient client, String submissionId, long from, boolean isFinal, Map<String, Object> outputs) throws Exception {
        var request = HttpRequest.builder()
            .uri(URI.create(baseUrl(runContext) + "/api/jobs/" + submissionId + "/logs"))
            .method("GET");
        var rToken = runContext.render(getToken()).as(String.class);
        if (rToken.isPresent()) {
            request.addHeader("Authorization", "Bearer " + rToken.get());
        }

        var writer = new NewLinesWriter(from, line -> outputs.putAll(PluginUtilsService.parseOut(line, runContext.logger(), runContext, false, Instant.now())));
        var failure = new AtomicReference<Exception>();
        client.request(request.build(), (Consumer<HttpResponse<InputStream>>) response ->
        {
            try (var parser = JacksonMapper.ofJson().getFactory().createParser(response.getBody())) {
                while (parser.nextToken() != null) {
                    if (parser.currentToken() == JsonToken.FIELD_NAME && "logs".equals(parser.currentName()) && parser.nextToken() == JsonToken.VALUE_STRING) {
                        parser.getText(writer);
                        break;
                    }
                }
            } catch (IOException e) {
                failure.set(e);
            }
        });
        if (failure.get() != null) {
            throw failure.get();
        }

        return writer.finish(isFinal);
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

        var packageName = "_ray_pkg_" + hash(workingDir, files) + ".zip";
        var path = "/api/packages/gcs/" + packageName;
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

        return "gcs://" + packageName;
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

    /**
     * Receives the characters of the {@code logs} JSON string, skips those already emitted and hands complete lines to {@code onLine}.
     */
    private static final class NewLinesWriter extends Writer {
        private final Consumer<String> onLine;
        private final StringBuilder line = new StringBuilder();
        private long toSkip;
        private long position;
        private long emittedUpTo;

        private NewLinesWriter(long alreadyEmitted, Consumer<String> onLine) {
            this.toSkip = alreadyEmitted;
            this.position = alreadyEmitted;
            this.emittedUpTo = alreadyEmitted;
            this.onLine = onLine;
        }

        @Override
        public void write(char[] buffer, int offset, int length) {
            for (var i = offset; i < offset + length; i++) {
                if (toSkip > 0) {
                    toSkip--;
                    continue;
                }
                position++;
                if (buffer[i] == '\n') {
                    emit();
                    emittedUpTo = position;
                } else {
                    line.append(buffer[i]);
                }
            }
        }

        // `position` of a skipped char was already counted by the previous call through `alreadyEmitted`
        private long finish(boolean isFinal) {
            if (isFinal && !line.isEmpty()) {
                emit();
                emittedUpTo = position;
            }
            return emittedUpTo;
        }

        private void emit() {
            var text = line.toString();
            line.setLength(0);
            onLine.accept(text.endsWith("\r") ? text.substring(0, text.length() - 1) : text);
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Submission ID", description = "Ray submission ID of the job, use it with `Get` and `Stop`.")
        private final String submissionId;

        @Schema(title = "Job status", description = "Ray job status: `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED` or `STOPPED`.")
        private final JobStatus status;

        @Schema(title = "Start time", description = "When the Ray job started.")
        private final Instant startTime;

        @Schema(title = "End time", description = "When the Ray job ended, empty while it is running.")
        private final Instant endTime;

        @Schema(title = "Dashboard URL", description = "Link to the job in the Ray dashboard.")
        private final String dashboardUrl;

        @Schema(title = "Job outputs", description = "Values printed by the job as `::{\"outputs\": {...}}::` log lines.")
        private final Map<String, Object> outputs;
    }
}
