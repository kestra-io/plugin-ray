package io.kestra.plugin.ray.job;

import java.time.Instant;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import io.kestra.plugin.ray.JobStatus;

@JsonIgnoreProperties(ignoreUnknown = true)
public record JobDetails(
    @JsonProperty("submission_id") String submissionId,
    JobStatus status,
    String message,
    String entrypoint,
    @JsonProperty("start_time") Long startTime,
    @JsonProperty("end_time") Long endTime,
    Map<String, String> metadata
) {
    public boolean isTerminal() {
        return status != null && status.isTerminal();
    }

    public boolean isSucceeded() {
        return status == JobStatus.SUCCEEDED;
    }

    public Instant startInstant() {
        return toInstant(startTime);
    }

    public Instant endInstant() {
        return toInstant(endTime);
    }

    private static Instant toInstant(Long epochMillis) {
        return epochMillis == null ? null : Instant.ofEpochMilli(epochMillis);
    }
}
