package io.kestra.plugin.ray;

import java.time.Duration;
import java.util.Collection;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;


public final class RayTasks {
    private RayTasks() {
    }

    // `base` when no job exists yet, else `base-<highest suffix + 1>`
    public static String nextName(String base, Collection<String> existingNames) {
        if (existingNames.isEmpty()) {
            return base;
        }

        var highest = existingNames.stream()
            .map(name -> name.startsWith("%s-".formatted(base)) ? parseSuffix(name.substring(base.length() + 1)) : 0)
            .max(Integer::compare)
            .orElse(0);
        return "%s-%d".formatted(base, highest + 1);
    }

    private static int parseSuffix(String suffix) {
        try {
            return Integer.parseInt(suffix);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    public static Duration pollFrequency(RunContext runContext, Property<Duration> property) throws IllegalVariableEvaluationException {
        var rFrequency = runContext.render(property).as(Duration.class).orElse(Duration.ofSeconds(5));
        if (rFrequency.isZero() || rFrequency.isNegative()) {
            throw new IllegalArgumentException("`pollFrequency` must be a positive duration, for example `PT5S`, but was '%s'.".formatted(rFrequency));
        }
        return rFrequency;
    }
}
