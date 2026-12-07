package io.kestra.plugin.ray.job;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.queues.QueueFactoryInterface;
import io.kestra.core.queues.QueueInterface;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;
import jakarta.inject.Named;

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
        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        var receive = TestsUtils.receive(logQueue, log -> logs.add(log.getLeft()));

        var task = submit("python -u -c \"import time; print('first-line'); time.sleep(4); print('last-line'); print('::{\\\"outputs\\\": {\\\"rows\\\": 42}}::')\"")
            .metadata(Property.ofValue(Map.of("team", "data")))
            .build();
        var runContext = runContext(task);

        var output = task.run(runContext);

        assertThat(output.getStatus(), is("SUCCEEDED"));
        assertThat(output.getOutputs().get("rows"), is(42));
        assertThat(output.getSubmissionId(), startsWith("kestra-"));
        assertThat(output.getDashboardUrl(), endsWith("/#/jobs/" + output.getSubmissionId()));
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
    void shouldUploadInputFilesAsWorkingDirectory() throws Exception {
        var task = submit("python hello.py")
            .inputFiles(Map.of("hello.py", "print('::{\"outputs\": {\"source\": \"working-dir\"}}::')"))
            .build();

        var output = task.run(runContext(task));

        assertThat(output.getStatus(), is("SUCCEEDED"));
        assertThat(output.getOutputs().get("source"), is("working-dir"));
    }

    @Test
    void shouldFailWhenTheRayJobFails() throws Exception {
        var task = submit("python -c \"import sys; print('::{\\\"outputs\\\": {\\\"before\\\": 1}}::'); sys.exit(3)\"").build();

        var exception = assertThrows(RunnableTaskException.class, () -> task.run(runContext(task)));

        assertThat(exception.getMessage(), containsString("ended FAILED"));
        var output = (Submit.Output) exception.getOutput();
        assertThat(output.getStatus(), is("FAILED"));
        assertThat(output.getOutputs().get("before"), is(1));
    }

    @Test
    void shouldReattachToARunningJobWithTheSameTaskRun() throws Exception {
        var task = submit("python -c \"print('::{\\\"outputs\\\": {\\\"source\\\": \\\"second-submission\\\"}}::')\"").build();
        var runContext = runContext(task);
        var submissionId = "kestra-" + runContext.render("{{ taskrun.id }}");
        submitRaw(runContext, submissionId, "python -u -c \"import time; time.sleep(5); print('::{\\\"outputs\\\": {\\\"source\\\": \\\"first-submission\\\"}}::')\"");

        var output = task.run(runContext);

        assertThat(output.getSubmissionId(), is(submissionId));
        assertThat(output.getStatus(), is("SUCCEEDED"));
        assertThat(output.getOutputs().get("source"), is("first-submission"));
    }

    @Test
    void shouldCollectTheResultOfAJobThatAlreadySucceeded() throws Exception {
        var task = submit("python -c \"print('::{\\\"outputs\\\": {\\\"source\\\": \\\"second-submission\\\"}}::')\"").build();
        var runContext = runContext(task);
        var submissionId = "kestra-" + runContext.render("{{ taskrun.id }}");
        submitRaw(runContext, submissionId, "python -c \"print('::{\\\"outputs\\\": {\\\"source\\\": \\\"first-submission\\\"}}::')\"");
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60))
            .until(() -> "SUCCEEDED".equals(get(runContext, submissionId).getStatus()));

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
        assertThat(output.getStatus(), is("SUCCEEDED"));
        assertThat(output.getOutputs().get("attempt"), is(2));
    }

    @Test
    void shouldReturnRightAfterSubmitWhenNotWaiting() throws Exception {
        var task = submit("python -c \"import time; time.sleep(30)\"").wait(Property.ofValue(false)).build();
        var runContext = runContext(task);

        var output = task.run(runContext);

        assertThat(output.getStatus(), not(is("SUCCEEDED")));
        assertThat(get(runContext, output.getSubmissionId()).getSubmissionId(), is(output.getSubmissionId()));

        task.kill();
    }

    @Test
    void shouldStopTheRayJobWhenKilled() throws Exception {
        var task = submit("python -c \"import time; time.sleep(120)\"").build();
        var runContext = runContext(task);
        var submissionId = "kestra-" + runContext.render("{{ taskrun.id }}");

        var thread = new Thread(() ->
        {
            try {
                task.run(runContext);
            } catch (Exception ignored) {
                // the wait is interrupted or fails once the job is stopped
            }
        });
        thread.start();
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60))
            .until(() -> "RUNNING".equals(get(runContext, submissionId).getStatus()));

        task.kill();

        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60))
            .until(() -> "STOPPED".equals(get(runContext, submissionId).getStatus()));
        thread.join(30_000);
    }
}
