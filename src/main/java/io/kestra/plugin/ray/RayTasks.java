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

import static io.kestra.core.utils.Rethrow.throwSupplier;


public final class RayTasks {
    private static final int MAX_CONSECUTIVE_POLL_ERRORS = 5;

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

    // An error accepted by `isTransient` is logged and retried, only the fifth consecutive one is thrown, a null result keeps waiting
    public static <T> Supplier<T> tolerantPoll(Logger logger, Predicate<Exception> isTransient, Callable<T> poll) throws Exception {
        var errors = new AtomicInteger();
        return throwSupplier(() ->
        {
            try {
                var result = poll.call();
                errors.set(0);
                return result;
            } catch (Exception e) {
                if (!isTransient.test(e) || errors.incrementAndGet() >= MAX_CONSECUTIVE_POLL_ERRORS) {
                    throw e;
                }
                logger.warn("Status check failed ({}/{} consecutive errors), retrying: {}", errors.get(), MAX_CONSECUTIVE_POLL_ERRORS, e.getMessage());
                return null;
            }
        });
    }

    // The core HTTP client wraps timeouts in a RuntimeException caused by an IOException
    public static boolean isTransientHttpError(Exception e) {
        if (e instanceof HttpClientRequestException) {
            return true;
        }
        if (e instanceof HttpClientResponseException responseException) {
            return responseException.getResponse() != null && isRetryableStatus(responseException.getResponse().getStatus().getCode());
        }
        return e instanceof RuntimeException && e.getCause() instanceof IOException;
    }

    private static boolean isRetryableStatus(int status) {
        return status >= 500 || status == 429;
    }
}
