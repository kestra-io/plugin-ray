package io.kestra.plugin.ray.job;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import org.slf4j.Logger;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import static io.kestra.core.utils.Rethrow.throwSupplier;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.HttpResponse;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.HttpClientException;
import io.kestra.core.http.client.HttpClientRequestException;
import io.kestra.core.http.client.HttpClientResponseException;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractRayJob extends Task {
    private static final int MAX_CONSECUTIVE_POLL_ERRORS = 5;
    private static final Pattern SUBMISSION_ID = Pattern.compile("[A-Za-z0-9_-]+");

    @Schema(
        title = "Ray dashboard address",
        description = """
            Base URL of the Ray dashboard that serves the Jobs API, for example `http://ray-head:8265`.
            """
    )
    @NotNull
    @PluginProperty(group = "connection")
    private Property<String> address;

    @Schema(
        title = "Authentication token",
        description = """
            Token sent as a `Bearer` authorization header. Leave empty when the Ray dashboard has no authentication.
            """
    )
    @PluginProperty(secret = true, group = "connection")
    @ToString.Exclude
    private Property<String> token;

    @Schema(
        title = "HTTP client options",
        description = """
            Timeouts, proxy and SSL settings applied to the Ray dashboard requests.
            """
    )
    @PluginProperty(group = "advanced")
    protected HttpConfiguration options;

    protected HttpClient client(RunContext runContext) throws IllegalVariableEvaluationException {
        return new HttpClient(runContext, options);
    }

    protected String baseUrl(RunContext runContext) throws IllegalVariableEvaluationException {
        var rAddress = runContext.render(address).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`address` must be set to the Ray dashboard URL, for example `http://ray-head:8265`."));
        return rAddress.endsWith("/") ? rAddress.substring(0, rAddress.length() - 1) : rAddress;
    }

    protected <T> HttpResponse<T> call(RunContext runContext, HttpClient client, String method, String path, Object body, Class<T> responseType)
        throws IllegalVariableEvaluationException, HttpClientException {
        var request = HttpRequest.builder()
            .uri(URI.create(baseUrl(runContext) + path))
            .method(method);

        var rToken = runContext.render(token).as(String.class);
        if (rToken.isPresent()) {
            request.addHeader("Authorization", "Bearer %s".formatted(rToken.get()));
        }
        if (body instanceof HttpRequest.RequestBody requestBody) {
            request.body(requestBody);
        } else if (body != null) {
            request.body(HttpRequest.JsonRequestBody.of(body));
        }

        return client.request(request.build(), responseType);
    }

    protected <T> Optional<HttpResponse<T>> callIfFound(RunContext runContext, HttpClient client, String method, String path, Class<T> responseType)
        throws IllegalVariableEvaluationException, HttpClientException {
        try {
            return Optional.of(call(runContext, client, method, path, null, responseType));
        } catch (HttpClientResponseException e) {
            if (e.getResponse() != null && e.getResponse().getStatus().getCode() == 404) {
                return Optional.empty();
            }
            throw e;
        }
    }

    protected Optional<JobDetails> findJob(RunContext runContext, HttpClient client, String submissionId)
        throws IllegalVariableEvaluationException, HttpClientException {
        return callIfFound(runContext, client, "GET", "/api/jobs/%s".formatted(submissionId), JobDetails.class)
            .map(response -> Optional.ofNullable(response.getBody())
                .orElseThrow(() -> new IllegalStateException("Ray returned an empty response for job '%s', check that `address` points to the Ray dashboard.".formatted(submissionId))));
    }

    protected Optional<Boolean> stopJob(RunContext runContext, HttpClient client, String submissionId)
        throws IllegalVariableEvaluationException, HttpClientException {
        return callIfFound(runContext, client, "POST", "/api/jobs/%s/stop".formatted(submissionId), Map.class)
            .map(response -> response.getBody() != null && Boolean.TRUE.equals(response.getBody().get("stopped")));
    }

    // An error that is transient is logged and retried, only the fifth consecutive one is thrown, a null result keeps waiting
    protected static <T> Supplier<T> tolerantPoll(Logger logger, Callable<T> poll) throws Exception {
        var errors = new AtomicInteger();
        return throwSupplier(() ->
        {
            try {
                var result = poll.call();
                errors.set(0);
                return result;
            } catch (Exception e) {
                if (!isTransientHttpError(e) || errors.incrementAndGet() >= MAX_CONSECUTIVE_POLL_ERRORS) {
                    throw e;
                }
                logger.warn("Status check failed ({}/{} consecutive errors), retrying: {}", errors.get(), MAX_CONSECUTIVE_POLL_ERRORS, e.getMessage());
                return null;
            }
        });
    }

    // The core HTTP client wraps timeouts in a RuntimeException caused by an IOException
    private static boolean isTransientHttpError(Exception e) {
        if (e instanceof HttpClientRequestException) {
            return true;
        }
        if (e instanceof HttpClientResponseException responseException) {
            var status = responseException.getResponse() == null ? 0 : responseException.getResponse().getStatus().getCode();
            return status >= 500 || status == 429;
        }
        return e instanceof RuntimeException && e.getCause() instanceof IOException;
    }

    protected String renderSubmissionId(RunContext runContext, Property<String> submissionId) throws IllegalVariableEvaluationException {
        var rSubmissionId = runContext.render(submissionId).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`submissionId` must be set to the Ray submission ID of the job, for example the `submissionId` output of a `Submit` task."));
        if (!SUBMISSION_ID.matcher(rSubmissionId).matches()) {
            throw new IllegalArgumentException("`submissionId` '%s' is invalid, it can only contain letters, digits, `_` and `-`. Use the `submissionId` output of a `Submit` task.".formatted(rSubmissionId));
        }
        return rSubmissionId;
    }

    protected String dashboardUrl(RunContext runContext, String submissionId) throws IllegalVariableEvaluationException {
        return "%s/#/jobs/%s".formatted(baseUrl(runContext), submissionId);
    }
}
