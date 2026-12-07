package io.kestra.plugin.ray.job;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import io.kestra.plugin.ray.JobStatus;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class GetTest extends RayClusterTest {
    @Test
    void shouldFailForAnUnknownSubmissionId() {
        var exception = assertThrows(IllegalArgumentException.class, () -> get(runContext(submit("true").build()), "kestra-unknown"));

        assertThat(exception.getMessage(), containsString("does not exist"));
    }

    @Test
    void shouldRenderTheAddressAndSubmissionIdExpressions() throws Exception {
        var submit = submit("python -c \"print('hello')\"").build();
        var submissionId = submit.run(runContext(submit)).getSubmissionId();
        var get = Get.builder()
            .id(IdUtils.create())
            .type(Get.class.getName())
            .address(Property.ofExpression("{{ inputs.address }}"))
            .submissionId(Property.ofExpression("{{ inputs.job }}"))
            .build();

        var output = get.run(TestsUtils.mockRunContext(runContextFactory, get, Map.of("address", ADDRESS, "job", submissionId)));

        assertThat(output.getStatus(), is(JobStatus.SUCCEEDED));
        assertThat(output.getSubmissionId(), is(submissionId));
    }
}
