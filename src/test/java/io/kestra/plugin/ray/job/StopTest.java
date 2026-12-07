package io.kestra.plugin.ray.job;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;

import io.kestra.plugin.ray.JobStatus;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class StopTest extends RayClusterTest {
    private Stop stop(String submissionId) {
        return Stop.builder()
            .id(IdUtils.create())
            .type(Stop.class.getName())
            .address(Property.ofValue(ADDRESS))
            .submissionId(Property.ofValue(submissionId))
            .build();
    }

    @Test
    void shouldStopARunningJob() throws Exception {
        var submit = submit("python -c \"import time; time.sleep(120)\"").wait(Property.ofValue(false)).build();
        var runContext = runContext(submit);
        var submissionId = submit.run(runContext).getSubmissionId();
        awaitStatus(runContext, submissionId, JobStatus.RUNNING);

        var output = stop(submissionId).run(runContext);

        assertThat(output.isStopped(), is(true));
        awaitStatus(runContext, submissionId, JobStatus.STOPPED);
    }

    @Test
    void shouldReportNotStoppedForAFinishedJob() throws Exception {
        var submit = submit("python -c \"print('done')\"").build();
        var runContext = runContext(submit);
        var submissionId = submit.run(runContext).getSubmissionId();

        assertThat(stop(submissionId).run(runContext).isStopped(), is(false));
    }

    @Test
    void shouldRejectAnInvalidSubmissionId() {
        var task = stop("../jobs");

        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext(submit("true").build())));

        assertThat(exception.getMessage(), containsString("can only contain letters, digits"));
    }

    @Test
    void shouldFailForAnUnknownSubmissionId() {
        var task = stop("kestra-unknown");

        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext(submit("true").build())));

        assertThat(exception.getMessage(), containsString("does not exist"));
    }
}
