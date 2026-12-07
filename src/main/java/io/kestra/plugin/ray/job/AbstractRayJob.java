package io.kestra.plugin.ray.job;

import java.net.URI;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.HttpResponse;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.HttpClientException;
import io.kestra.core.http.client.HttpClientResponseException;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractRayJob extends Task {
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

    protected HttpRequest.HttpRequestBuilder request(RunContext runContext, String method, String path) throws IllegalVariableEvaluationException {
        var request = HttpRequest.builder()
            .uri(URI.create(baseUrl(runContext) + path))
            .method(method);

        var rToken = runContext.render(token).as(String.class);
        if (rToken.isPresent()) {
            request.addHeader("Authorization", "Bearer " + rToken.get());
        }
        return request;
    }

    protected <T> HttpResponse<T> call(RunContext runContext, HttpClient client, String method, String path, Object body, Class<T> responseType)
        throws IllegalVariableEvaluationException, HttpClientException {
        var request = request(runContext, method, path);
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
        return callIfFound(runContext, client, "GET", "/api/jobs/" + submissionId, JobDetails.class)
            .map(response -> Optional.ofNullable(response.getBody())
                .orElseThrow(() -> new IllegalStateException("Ray returned an empty response for job '" + submissionId + "', check that `address` points to the Ray dashboard.")));
    }

    protected boolean stopJob(RunContext runContext, HttpClient client, String submissionId)
        throws IllegalVariableEvaluationException, HttpClientException {
        var response = call(runContext, client, "POST", "/api/jobs/" + submissionId + "/stop", null, Map.class);
        return response.getBody() != null && Boolean.TRUE.equals(response.getBody().get("stopped"));
    }

    protected String renderSubmissionId(RunContext runContext, Property<String> submissionId) throws IllegalVariableEvaluationException {
        var rSubmissionId = runContext.render(submissionId).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`submissionId` must be set to the Ray submission ID of the job, for example the `submissionId` output of a `Submit` task."));
        if (!SUBMISSION_ID.matcher(rSubmissionId).matches()) {
            throw new IllegalArgumentException("`submissionId` '" + rSubmissionId + "' is invalid, it can only contain letters, digits, `_` and `-`. Use the `submissionId` output of a `Submit` task.");
        }
        return rSubmissionId;
    }

    protected String dashboardUrl(RunContext runContext, String submissionId) throws IllegalVariableEvaluationException {
        return baseUrl(runContext) + "/#/jobs/" + submissionId;
    }
}
