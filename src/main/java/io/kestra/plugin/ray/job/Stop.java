package io.kestra.plugin.ray.job;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Stop a Ray job",
    description = """
        Asks Ray to stop a job by `submissionId`. The `stopped` output is `false` when the job had already ended.
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: ray_stop
                namespace: company.team

                tasks:
                  - id: stop
                    type: io.kestra.plugin.ray.job.Stop
                    address: http://ray-head:8265
                    token: "{{ secret('RAY_TOKEN') }}"
                    submissionId: raysubmit_1234567890
                """
        )
    }
)
public class Stop extends AbstractRayJob implements RunnableTask<Stop.Output> {
    @Schema(
        title = "Submission ID",
        description = """
            Ray submission ID of the job to stop, as returned by the `Submit` task.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> submissionId;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rSubmissionId = renderSubmissionId(runContext, submissionId);

        try (var client = client(runContext)) {
            return Output.builder()
                .stopped(stopJob(runContext, client, rSubmissionId)
                    .orElseThrow(() -> new IllegalArgumentException("Ray job '%s' does not exist, check the `submissionId`.".formatted(rSubmissionId))))
                .build();
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Stopped",
            description = """
                Whether Ray stopped the job, `false` when it had already ended.
                """
        )
        private final boolean stopped;
    }
}
