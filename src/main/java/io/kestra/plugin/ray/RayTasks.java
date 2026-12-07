package io.kestra.plugin.ray;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.Supplier;

import org.slf4j.Logger;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.HttpClientRequestException;
import io.kestra.core.http.client.HttpClientResponseException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.fabric8.kubernetes.client.KubernetesClientException;

public final class RayTasks {
    private static final int MAX_CONSECUTIVE_POLL_ERRORS = 5;

    private RayTasks() {
    }

    /**
     * Name of the next job to create for a task run: {@code base} when none exists, else {@code base-<highest suffix + 1>}.
     */
    public static String nextName(String base, Collection<String> existingNames) {
        if (existingNames.isEmpty()) {
            return base;
        }

        var highest = existingNames.stream()
            .map(name -> name.startsWith(base + "-") ? parseSuffix(name.substring(base.length() + 1)) : 0)
            .max(Integer::compare)
            .orElse(0);
        return base + "-" + (highest + 1);
    }

    private static int parseSuffix(String suffix) {
        try {
            return Integer.parseInt(suffix);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    public static Duration pollFrequency(RunContext runContext, Property<Duration> property) throws IllegalVariableEvaluationException {
        var frequency = runContext.render(property).as(Duration.class).orElse(Duration.ofSeconds(5));
        if (frequency.isZero() || frequency.isNegative()) {
            throw new IllegalArgumentException("`pollFrequency` must be a positive duration, for example `PT5S`, but was '" + frequency + "'.");
        }
        return frequency;
    }

    /**
     * Wraps a poll so an error accepted by {@code isTransient} is logged and retried, and only the fifth consecutive one is thrown.
     * The poll returns {@code null} to keep waiting.
     */
    public static <T> Supplier<T> tolerantPoll(Logger logger, Predicate<Exception> isTransient, Callable<T> poll) {
        var errors = new AtomicInteger();
        return () ->
        {
            try {
                var result = poll.call();
                errors.set(0);
                return result;
            } catch (Exception e) {
                if (!isTransient.test(e) || errors.incrementAndGet() >= MAX_CONSECUTIVE_POLL_ERRORS) {
                    return sneakyThrow(e);
                }
                logger.warn("Status check failed ({}/{} consecutive errors), retrying: {}", errors.get(), MAX_CONSECUTIVE_POLL_ERRORS, e.getMessage());
                return null;
            }
        };
    }

    /**
     * Network errors, 5xx and 429 answers of the Ray dashboard. The core HTTP client wraps timeouts in a {@link RuntimeException} caused by an {@link IOException}.
     */
    public static boolean isTransientHttpError(Exception e) {
        if (e instanceof HttpClientRequestException) {
            return true;
        }
        if (e instanceof HttpClientResponseException responseException) {
            return responseException.getResponse() != null && isRetryableStatus(responseException.getResponse().getStatus().getCode());
        }
        return e instanceof RuntimeException && e.getCause() instanceof IOException;
    }

    /**
     * Connection errors (code 0), 5xx and 429 answers of the Kubernetes API server.
     */
    public static boolean isTransientKubernetesError(Exception e) {
        return e instanceof KubernetesClientException kubernetesException
            && (kubernetesException.getCode() == 0 || isRetryableStatus(kubernetesException.getCode()));
    }

    private static boolean isRetryableStatus(int status) {
        return status >= 500 || status == 429;
    }

    @SuppressWarnings("unchecked")
    private static <T, E extends Throwable> T sneakyThrow(Throwable throwable) throws E {
        throw (E) throwable;
    }
}
