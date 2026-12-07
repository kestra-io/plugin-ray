package io.kestra.plugin.ray;

import java.util.Arrays;

public enum JobStatus {
    PENDING,
    RUNNING,
    STOPPED,
    SUCCEEDED,
    FAILED;

    public boolean isTerminal() {
        return this == STOPPED || this == SUCCEEDED || this == FAILED;
    }

    public static JobStatus of(String value) {
        return Arrays.stream(values()).filter(status -> status.name().equals(value)).findFirst().orElse(null);
    }
}
