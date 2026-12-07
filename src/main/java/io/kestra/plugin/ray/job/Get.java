package io.kestra.plugin.ray.job;

import java.time.Instant;
import java.util.Map;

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

import io.kestra.plugin.ray.JobStatus;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Get the status of a Ray job",
    description = """
        Returns the status and metadata of a Ray job by `submissionId`. Use it after a `Submit` task with `wait: false`. The task succeeds whatever the job status is.
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: ray_get
                namespace: company.team

                tasks:
                  - id: get
                    type: io.kestra.plugin.ray.job.Get
                    address: http://ray-head:8265
                    token: "{{ secret('RAY_TOKEN') }}"
                    submissionId: raysubmit_1234567890
                """
        )
    }
)
public class Get extends AbstractRayJob implements RunnableTask<Get.Output> {
    @Schema(
        title = "Submission ID",
        description = """
            Ray submission ID of the job, as returned by the `Submit` task.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> submissionId;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rSubmissionId = renderSubmissionId(runContext, submissionId);

        try (var client = client(runContext)) {
            var job = findJob(runContext, client, rSubmissionId)
                .orElseThrow(() -> new IllegalArgumentException("Ray job '%s' does not exist, check the `submissionId`.".formatted(rSubmissionId)));

            return Output.builder()
                .submissionId(job.submissionId())
                .status(job.status())
                .message(job.message())
                .startTime(job.startInstant())
                .endTime(job.endInstant())
                .metadata(job.metadata())
                .dashboardUrl(dashboardUrl(runContext, rSubmissionId))
                .build();
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Submission ID",
            description = """
                Ray submission ID of the job.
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
            title = "Status message",
            description = """
                Details Ray reports about the status, for example the failure reason.
                """
        )
        private final String message;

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
            title = "Job metadata",
            description = """
                Metadata stored on the Ray job, including the Kestra flow, execution and task run IDs.
                """
        )
        private final Map<String, String> metadata;

        @Schema(
            title = "Dashboard URL",
            description = """
                Link to the job in the Ray dashboard.
                """
        )
        private final String dashboardUrl;
    }
}
