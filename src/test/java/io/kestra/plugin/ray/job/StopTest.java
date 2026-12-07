package io.kestra.plugin.ray.job;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class StopTest extends RayClusterTest {
    @Test
    void shouldStopARunningJob() throws Exception {
        var submit = submit("python -c \"import time; time.sleep(120)\"").wait(Property.ofValue(false)).build();
        var runContext = runContext(submit);
        var submissionId = submit.run(runContext).getSubmissionId();
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60))
            .until(() -> "RUNNING".equals(get(runContext, submissionId).getStatus()));

        var output = Stop.builder()
            .id(IdUtils.create())
            .type(Stop.class.getName())
            .address(Property.ofValue(ADDRESS))
            .submissionId(Property.ofValue(submissionId))
            .build()
            .run(runContext);

        assertThat(output.isStopped(), is(true));
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60))
            .until(() -> "STOPPED".equals(get(runContext, submissionId).getStatus()));
    }
}
