package io.kestra.plugin.ray.job;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.inject.Inject;
import jakarta.inject.Named;
import org.junit.jupiter.api.Test;

import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.NamespaceFiles;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.queues.QueueFactoryInterface;
import io.kestra.core.queues.QueueInterface;
import io.kestra.core.utils.TestsUtils;

import io.kestra.plugin.ray.JobStatus;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SubmitTest extends RayClusterTest {
    @Inject
    @Named(QueueFactoryInterface.WORKERTASKLOG_NAMED)
    private QueueInterface<LogEntry> logQueue;

    @Test
    void shouldSubmitStreamLogsAndParseOutputs() throws Exception {
        var logs = new CopyOnWriteArrayList<LogEntry>();
        var receive = TestsUtils.receive(logQueue, log -> logs.add(log.getLeft()));

        var task = submit("python -u -c \"import time; print('first-line'); time.sleep(4); print('last-line'); print('::{\\\"outputs\\\": {\\\"rows\\\": 42}}::')\"")
            .metadata(Property.ofValue(Map.of("team", "data")))
            .build();
        var runContext = runContext(task);

        var output = task.run(runContext);

        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(output.getOutputs().get("rows"), is(42));
        assertThat(output.getSubmissionId(), startsWith("kestra-"));
        assertThat(output.getDashboardUrl(), endsWith("/#/jobs/%s".formatted(output.getSubmissionId())));
        assertThat(output.getStartTime() != null && output.getEndTime() != null, is(true));

        var job = get(runContext, output.getSubmissionId());
        assertThat(job.getMetadata().get("team"), is("data"));
        assertThat(job.getMetadata().get("kestra_task_run_id"), is(runContext.render("{{ taskrun.id }}")));
        assertThat(job.getMetadata().get("kestra_execution_id"), is(runContext.render("{{ execution.id }}")));

        TestsUtils.awaitLog(logs, log -> log.getMessage() != null && log.getMessage().contains("last-line"));
        receive.blockLast(Duration.ofMillis(500));
        assertThat(logs.stream().filter(log -> "first-line".equals(log.getMessage())).count(), is(1L));
        assertThat(logs.stream().filter(log -> "last-line".equals(log.getMessage())).count(), is(1L));
        assertThat(logs.stream().anyMatch(log -> log.getMessage() != null && log.getMessage().startsWith("::{")), is(false));
    }

    @Test
    void shouldApplyEnvVarsNumCpusAndNamespaceFiles() throws Exception {
        var task = submit("python -c \"import os; print('::{\\\"outputs\\\": {\\\"env\\\": \\\"' + os.environ['GREETING'] + '\\\", \\\"file\\\": \\\"' + open('greeting.txt').read().strip() + '\\\"}}::')\"")
            .runtimeEnv(Property.ofValue(Map.of("env_vars", Map.of("GREETING", "hi"))))
            .entrypointNumCpus(Property.ofValue(1.0))
            .namespaceFiles(NamespaceFiles.builder().enabled(Property.ofValue(true)).build())
            .build();
        var runContext = runContext(task);
        runContext.storage().namespace().putFile(Path.of("greeting.txt"), new ByteArrayInputStream("from-namespace".getBytes(StandardCharsets.UTF_8)));

        var output = task.run(runContext);

        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(output.getOutputs().get("env"), is("hi"));
        assertThat(output.getOutputs().get("file"), is("from-namespace"));
    }

    @Test
    void shouldUploadInputFilesAsWorkingDirectory() throws Exception {
        var task = submit("python hello.py")
            .inputFiles(Map.of("hello.py", "print('::{\"outputs\": {\"source\": \"working-dir\"}}::')"))
            .build();

        var output = task.run(runContext(task));

        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(output.getOutputs().get("source"), is("working-dir"));
    }

    @Test
    void shouldFailWhenTheRayJobFails() throws Exception {
        var task = submit("python -c \"import sys; print('::{\\\"outputs\\\": {\\\"before\\\": 1}}::'); sys.exit(3)\"").build();

        var exception = assertThrows(RunnableTaskException.class, () -> task.run(runContext(task)));

        assertThat(exception.getMessage(), containsString("ended FAILED: Job entrypoint command failed with exit code 3. See "));
        assertThat(exception.getMessage(), not(containsString("last available logs")));
        var output = (Submit.Output) exception.getOutput();
        assertThat(output.getStatus(), is(JobStatus.FAILED));
        assertThat(output.getOutputs().get("before"), is(1));
    }

    @Test
    void shouldReattachToARunningJobWithTheSameTaskRun() throws Exception {
        var task = submit("python -c \"print('::{\\\"outputs\\\": {\\\"source\\\": \\\"second-submission\\\"}}::')\"").build();
        var runContext = runContext(task);
        var submissionId = "kestra-%s".formatted(runContext.render("{{ taskrun.id }}"));
        submitRaw(runContext, submissionId, "python -u -c \"import time; time.sleep(5); print('::{\\\"outputs\\\": {\\\"source\\\": \\\"first-submission\\\"}}::')\"");

        var output = task.run(runContext);

        assertThat(output.getSubmissionId(), is(submissionId));
        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(output.getOutputs().get("source"), is("first-submission"));
    }

    @Test
    void shouldCollectTheResultOfAJobThatAlreadySucceeded() throws Exception {
        var task = submit("python -c \"print('::{\\\"outputs\\\": {\\\"source\\\": \\\"second-submission\\\"}}::')\"").build();
        var runContext = runContext(task);
        var submissionId = "kestra-%s".formatted(runContext.render("{{ taskrun.id }}"));
        submitRaw(runContext, submissionId, "python -c \"print('::{\\\"outputs\\\": {\\\"source\\\": \\\"first-submission\\\"}}::')\"");
        awaitStatus(runContext, submissionId, JobStatus.SUCCEEDED);

        var output = task.run(runContext);

        assertThat(output.getSubmissionId(), is(submissionId));
        assertThat(output.getOutputs().get("source"), is("first-submission"));
    }

    @Test
    void shouldSubmitANewJobWhenTheRetriedTaskRunFailedBefore() throws Exception {
        var failing = submit("python -c \"import sys; sys.exit(1)\"").build();
        var runContext = runContext(failing);
        assertThrows(RunnableTaskException.class, () -> failing.run(runContext));

        var retried = submit("python -c \"print('::{\\\"outputs\\\": {\\\"attempt\\\": 2}}::')\"").build();
        var output = retried.run(runContext);

        assertThat(output.getSubmissionId(), endsWith("-1"));
        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(output.getOutputs().get("attempt"), is(2));
    }

    @Test
    void shouldReturnRightAfterSubmitWhenNotWaiting() throws Exception {
        var task = submit("python -c \"import time; time.sleep(30)\"").wait(Property.ofValue(false)).build();
        var runContext = runContext(task);

        var output = task.run(runContext);

        assertThat(output.getStatus(), not(JobStatus.SUCCEEDED));
        assertThat(get(runContext, output.getSubmissionId()).getStatus(), not(JobStatus.SUCCEEDED));

        task.kill();
    }

    @Test
    void shouldStopTheRayJobWhenKilled() throws Exception {
        var task = submit("python -c \"import time; time.sleep(120)\"").build();
        var runContext = runContext(task);
        var submissionId = "kestra-%s".formatted(runContext.render("{{ taskrun.id }}"));

        var thread = new Thread(() ->
        {
            try {
                task.run(runContext);
            } catch (Exception ignored) {
                // the wait is interrupted or fails once the job is stopped
            }
        });
        thread.start();
        awaitStatus(runContext, submissionId, JobStatus.RUNNING);

        task.kill();

        awaitStatus(runContext, submissionId, JobStatus.STOPPED);
        thread.join(30_000);
    }
}
