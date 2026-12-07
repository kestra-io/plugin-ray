package io.kestra.plugin.ray.job;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record JobDetails(
    @JsonProperty("submission_id") String submissionId,
    String status,
    String message,
    String entrypoint,
    @JsonProperty("start_time") Long startTime,
    @JsonProperty("end_time") Long endTime,
    Map<String, String> metadata
) {
    private static final Set<String> TERMINAL = Set.of("SUCCEEDED", "FAILED", "STOPPED");

    public boolean isTerminal() {
        return TERMINAL.contains(status);
    }

    public boolean isSucceeded() {
        return "SUCCEEDED".equals(status);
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
