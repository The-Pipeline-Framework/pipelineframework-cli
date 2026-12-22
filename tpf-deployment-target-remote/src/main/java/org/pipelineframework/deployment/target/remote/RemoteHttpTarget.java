package org.pipelineframework.deployment.target.remote;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import org.pipelineframework.deployment.api.DeploymentException;
import org.pipelineframework.deployment.api.DeploymentPlan;
import org.pipelineframework.deployment.api.DeploymentRequest;
import org.pipelineframework.deployment.api.DeploymentResult;
import org.pipelineframework.deployment.api.DeploymentServices;
import org.pipelineframework.deployment.api.DeploymentStatus;
import org.pipelineframework.deployment.api.DeploymentTarget;
import org.pipelineframework.deployment.api.PhysicalDeployment;
import org.pipelineframework.deployment.api.ReleaseRegistration;
import org.pipelineframework.deployment.api.RuntimeVerification;
import org.pipelineframework.deployment.api.StageState;
import org.pipelineframework.deployment.release.Credential;
import org.pipelineframework.deployment.release.CredentialReference;
import org.pipelineframework.deployment.release.VerifiedRelease;

final class RemoteHttpTarget implements DeploymentTarget {
    private static final ObjectMapper JSON = tools.jackson.databind.json.JsonMapper.builder().build();
    private static final Duration MAX_REQUEST_TIMEOUT = Duration.ofSeconds(60);
    private static final int MAX_ERROR_BODY_BYTES = 4096;
    private static final int MAX_ERROR_DETAIL_CHARS = 240;
    private static final Pattern BEARER_REDACTION = Pattern.compile("(?i)\\bBearer\\s+[^\\s,;\"']+");
    private static final Pattern QUERY_SECRET_REDACTION = Pattern.compile(
        "(?i)((?:[?&]|&amp;)(?:X-Amz-Signature|X-Amz-Security-Token|X-Amz-Credential|access_token|refresh_token|client_secret|token)=)[^&\\s\"']+");
    static final String RELEASE_MEDIA_TYPE = "application/vnd.tpf.pipeline-release+json";
    static final String DEPLOYMENT_PATH = "/api/v1/organizations/%s/applications/%s/environments/%s/deployments";
    static final String RESUME_PATH = DEPLOYMENT_PATH + "/%s/resume";
    static final String EXECUTION_API_PATH =
        "/api/v1/organizations/%s/applications/%s/environments/%s/executions?deploymentId=%s";
    static final String CONSOLE_EXECUTION_PATH = "/applications/%s/deployments/%s/executions";
    static final String STATUS_REGISTERED = "REGISTERED";
    static final String STATUS_ACTIVATED = "ACTIVATED";
    static final String STATUS_WAITING_FOR_WORKER = "WAITING_FOR_WORKER";
    static final String STATUS_WAITING_FOR_ROUTING = "WAITING_FOR_ROUTING";
    static final String STATUS_PENDING_ATTACHMENT = "PENDING_ATTACHMENT";
    private static final Set<String> MANAGED_POLLING_STATUSES = Set.of(
        STATUS_REGISTERED, STATUS_WAITING_FOR_WORKER, STATUS_WAITING_FOR_ROUTING, STATUS_PENDING_ATTACHMENT);
    private static final Set<String> MANAGED_INITIAL_STATUSES = Set.of(
        STATUS_ACTIVATED, STATUS_WAITING_FOR_WORKER, STATUS_WAITING_FOR_ROUTING,
        STATUS_PENDING_ATTACHMENT, STATUS_REGISTERED);

    @FunctionalInterface
    interface Sleeper {
        void sleep(Duration delay) throws InterruptedException;
    }

    private record JsonResponse(int statusCode, JsonNode body) {}

    private final RemoteHttpTargetConfiguration configuration;
    private final DeploymentServices services;
    private final HttpClient httpClient;
    private final Clock clock;
    private final Sleeper sleeper;
    private String deploymentId = "";
    private String remoteStatus = "";
    private String activationId = "";
    private String applicationId = "";
    private String executionApiPath = "";
    private String consoleExecutionPath = "";
    private boolean awaitingManagedActivation;

    RemoteHttpTarget(RemoteHttpTargetConfiguration configuration, DeploymentServices services) {
        this(
            configuration,
            services,
            HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build(),
            Clock.systemUTC(),
            delay -> Thread.sleep(Math.max(1L, delay.toMillis())));
    }

    RemoteHttpTarget(
        RemoteHttpTargetConfiguration configuration,
        DeploymentServices services,
        HttpClient httpClient,
        Clock clock,
        Sleeper sleeper
    ) {
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.services = Objects.requireNonNull(services, "services");
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
    }

    @Override
    public DeploymentPlan plan(VerifiedRelease release, DeploymentRequest request) {
        return new DeploymentPlan(release, request, RemoteHttpTargetProvider.TARGET_TYPE);
    }

    @Override
    public ReleaseRegistration register(DeploymentPlan plan) throws DeploymentException {
        Credential.Bearer bearer = resolveBearer(services.credentials(), configuration.credential());
        String path = DEPLOYMENT_PATH.formatted(
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.organization()),
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.application()),
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.environment()));
        HttpRequest request = HttpRequest.newBuilder(configuration.endpointUri(path))
            .timeout(MAX_REQUEST_TIMEOUT)
            .header("Authorization", "Bearer " + bearer.token())
            .header("Content-Type", RELEASE_MEDIA_TYPE)
            .header("Idempotency-Key", plan.request().idempotencyKey())
            .header("X-TPF-Deployment-Mode", configuration.mode())
            .POST(HttpRequest.BodyPublishers.ofByteArray(plan.release().loaded().originalBytes()))
            .build();
        JsonResponse response = sendJsonRequest(request, "deployment registration", bearer.token());
        JsonNode body = response.body();
        String receivedDeploymentId = requiredText(body, "deploymentId");
        String status = requiredText(body, "status");
        boolean needsManagedPolling = false;
        if (configuration.isManaged()) {
            rejectWorkerFailureIfPresent(body, receivedDeploymentId, status);
            if (!MANAGED_INITIAL_STATUSES.contains(status)) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET, "Unexpected remote deployment status " + status);
            }
            if (!STATUS_ACTIVATED.equals(status)) {
                // Distinguish managed 202 acceptance (even with REGISTERED) from synchronous 201 REGISTERED.
                needsManagedPolling = response.statusCode() == 202 || !STATUS_REGISTERED.equals(status);
            }
        } else if (!STATUS_REGISTERED.equals(status)) {
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET, "Unexpected remote deployment status " + status);
        }
        this.deploymentId = receivedDeploymentId;
        this.remoteStatus = status;
        this.activationId = optionalText(body, "activationId");
        this.applicationId = "";
        this.executionApiPath = "";
        this.consoleExecutionPath = "";
        captureExecutionMetadata(body);
        this.awaitingManagedActivation = needsManagedPolling;
        return new ReleaseRegistration(receivedDeploymentId, StageState.COMPLETED);
    }

    @Override
    public PhysicalDeployment materialize(DeploymentPlan plan, ReleaseRegistration registration) throws DeploymentException {
        if (!configuration.isManaged() || (!awaitingManagedActivation && STATUS_REGISTERED.equals(remoteStatus))) {
            return new PhysicalDeployment(registration.identifier(), StageState.NOT_REQUESTED);
        }
        if (STATUS_ACTIVATED.equals(remoteStatus)) {
            return new PhysicalDeployment(registration.identifier(), StageState.COMPLETED);
        }
        Instant deadline = clock.instant().plusSeconds(configuration.timeoutSeconds());
        Duration pollInterval = Duration.ofSeconds(configuration.pollIntervalSeconds());
        while (!STATUS_ACTIVATED.equals(remoteStatus)) {
            Instant now = clock.instant();
            if (!now.isBefore(deadline)) {
                throw timeoutException();
            }
            Duration remainingBeforeSleep = Duration.between(now, deadline);
            Duration wait = remainingBeforeSleep.compareTo(pollInterval) < 0 ? remainingBeforeSleep : pollInterval;
            try {
                sleeper.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    "Remote deployment polling interrupted for " + deploymentId, e);
            }
            Duration remainingAfterSleep = Duration.between(clock.instant(), deadline);
            if (!remainingAfterSleep.isPositive()) {
                throw timeoutException();
            }
            Duration requestTimeout = remainingAfterSleep.compareTo(MAX_REQUEST_TIMEOUT) < 0
                ? remainingAfterSleep
                : MAX_REQUEST_TIMEOUT;
            resumeDeployment(requestTimeout);
        }
        return new PhysicalDeployment(registration.identifier(), StageState.COMPLETED);
    }

    @Override
    public RuntimeVerification verifyRuntime(DeploymentPlan plan, PhysicalDeployment deployment) {
        if (!configuration.isManaged()) {
            return new RuntimeVerification(StageState.NOT_REQUESTED, "Self-managed physical deployment");
        }
        if (STATUS_ACTIVATED.equals(remoteStatus)) {
            return new RuntimeVerification(StageState.COMPLETED, "Managed remote deployment verified and routed");
        }
        return new RuntimeVerification(StageState.NOT_REQUESTED, "Managed release registered with remote target");
    }

    @Override
    public DeploymentResult activate(DeploymentPlan plan, RuntimeVerification verification) {
        String resolvedExecutionApiUrl = resolveExecutionApiUrl();
        String resolvedConsoleExecutionUrl = resolveConsoleExecutionUrl();
        if (configuration.isManaged() && STATUS_ACTIVATED.equals(remoteStatus)) {
            String message = activationId.isBlank()
                ? "Release deployed and activated on remote target"
                : "Release deployed and activated on remote target (activation " + activationId + ")";
            return new DeploymentResult(
                deploymentId, DeploymentStatus.ACTIVATED,
                StageState.COMPLETED, StageState.COMPLETED, StageState.COMPLETED, StageState.COMPLETED,
                message, applicationId, resolvedExecutionApiUrl, resolvedConsoleExecutionUrl);
        }
        if (configuration.isManaged()) {
            return new DeploymentResult(
                deploymentId, DeploymentStatus.REGISTERED,
                StageState.COMPLETED, StageState.NOT_REQUESTED, StageState.NOT_REQUESTED, StageState.NOT_REQUESTED,
                "Release and managed Deployment registered with remote target",
                applicationId, resolvedExecutionApiUrl, resolvedConsoleExecutionUrl);
        }
        return new DeploymentResult(
            deploymentId, DeploymentStatus.REGISTERED,
            StageState.COMPLETED, StageState.NOT_REQUESTED, StageState.NOT_REQUESTED, StageState.NOT_REQUESTED,
            "Release and self-managed Deployment registered with remote target",
            applicationId, resolvedExecutionApiUrl, resolvedConsoleExecutionUrl);
    }

    private void resumeDeployment(Duration requestTimeout) throws DeploymentException {
        Credential.Bearer bearer = resolveBearer(services.credentials(), configuration.credential());
        String path = RESUME_PATH.formatted(
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.organization()),
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.application()),
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.environment()),
            RemoteHttpTargetConfiguration.encodePathSegment(deploymentId));
        HttpRequest request = HttpRequest.newBuilder(configuration.endpointUri(path))
            .timeout(requestTimeout)
            .header("Authorization", "Bearer " + bearer.token())
            .header("Accept", "application/json")
            .POST(HttpRequest.BodyPublishers.noBody())
            .build();
        JsonNode body = sendJsonRequest(request, "deployment resume", bearer.token()).body();
        String returnedId = optionalText(body, "deploymentId");
        if (!returnedId.isBlank() && !returnedId.equals(deploymentId)) {
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET,
                "Remote deployment resume response returned mismatched deploymentId " + returnedId);
        }
        String status = requiredText(body, "status");
        rejectWorkerFailureIfPresent(body, deploymentId, status);
        if (!STATUS_ACTIVATED.equals(status) && !MANAGED_POLLING_STATUSES.contains(status)) {
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET, "Unexpected remote deployment status " + status);
        }
        this.remoteStatus = status;
        if (STATUS_ACTIVATED.equals(status)) {
            this.awaitingManagedActivation = false;
        }
        String returnedActivation = optionalText(body, "activationId");
        if (!returnedActivation.isBlank()) {
            this.activationId = returnedActivation;
        }
        captureExecutionMetadata(body);
    }

    private void captureExecutionMetadata(JsonNode body) {
        String returnedApplicationId = optionalText(body, "applicationId");
        if (!returnedApplicationId.isBlank()) {
            this.applicationId = returnedApplicationId;
        }
        String returnedExecutionApiPath = optionalText(body, "executionApiPath");
        if (!returnedExecutionApiPath.isBlank()) {
            this.executionApiPath = returnedExecutionApiPath;
        }
        String returnedConsoleExecutionPath = optionalText(body, "consoleExecutionPath");
        if (!returnedConsoleExecutionPath.isBlank()) {
            this.consoleExecutionPath = returnedConsoleExecutionPath;
        }
    }

    private String resolveExecutionApiUrl() {
        if (!executionApiPath.isBlank()) {
            String resolved = resolveLiveUrl(executionApiPath);
            if (!resolved.isBlank()) {
                return resolved;
            }
        }
        if (configuration.isManaged() && !deploymentId.isBlank()) {
            String fallbackPath = EXECUTION_API_PATH.formatted(
                RemoteHttpTargetConfiguration.encodePathSegment(configuration.organization()),
                RemoteHttpTargetConfiguration.encodePathSegment(configuration.application()),
                RemoteHttpTargetConfiguration.encodePathSegment(configuration.environment()),
                RemoteHttpTargetConfiguration.encodePathSegment(deploymentId));
            return configuration.endpointUri(fallbackPath).toASCIIString();
        }
        return "";
    }

    private String resolveConsoleExecutionUrl() {
        if (!consoleExecutionPath.isBlank()) {
            String resolved = resolveLiveUrl(consoleExecutionPath);
            if (!resolved.isBlank()) {
                return resolved;
            }
        }
        if (configuration.isManaged() && !applicationId.isBlank() && !deploymentId.isBlank()) {
            String fallbackPath = CONSOLE_EXECUTION_PATH.formatted(
                RemoteHttpTargetConfiguration.encodePathSegment(applicationId),
                RemoteHttpTargetConfiguration.encodePathSegment(deploymentId));
            return configuration.endpointUri(fallbackPath).toASCIIString();
        }
        return "";
    }

    private String resolveLiveUrl(String pathOrUrl) {
        String trimmed = pathOrUrl == null ? "" : pathOrUrl.trim();
        if (trimmed.isEmpty()) {
            return "";
        }
        try {
            if (trimmed.startsWith("//")) {
                URI authorityUri = URI.create(configuration.endpoint().getScheme() + ":" + trimmed);
                if (authorityUri.getRawAuthority() == null || authorityUri.getRawAuthority().isBlank()) {
                    return "";
                }
                RemoteHttpTargetConfiguration.validateEndpointUri(authorityUri, "Remote deployment live URL");
                return authorityUri.toASCIIString();
            }
            URI parsed = URI.create(trimmed);
            String scheme = parsed.getScheme();
            if (scheme != null) {
                if (!"https".equalsIgnoreCase(scheme) && !"http".equalsIgnoreCase(scheme)) {
                    return "";
                }
                RemoteHttpTargetConfiguration.validateEndpointUri(parsed, "Remote deployment live URL");
                return parsed.toASCIIString();
            }
            return configuration.endpointUri(trimmed).toASCIIString();
        } catch (IllegalArgumentException ignored) {
            // Optional Live URL metadata must never fail an already-activated remote deployment.
            return "";
        }
    }

    private DeploymentException timeoutException() {
        return new DeploymentException(
            DeploymentException.FailureClass.TARGET,
            "Timed out after " + configuration.timeoutSeconds()
                + "s waiting for managed remote deployment " + deploymentId
                + " to reach ACTIVATED (last status: " + remoteStatus + ")");
    }

    private JsonResponse sendJsonRequest(HttpRequest request, String operation, String... redactSecrets)
        throws DeploymentException {
        try {
            HttpResponse<byte[]> response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
            String detail = formatErrorDetail(response, redactSecrets);
            if (response.statusCode() == 401 || response.statusCode() == 403) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.AUTHENTICATION,
                    withDetail(
                        "Remote target rejected deployment access; run tpf auth login or check the CI credential, organisation and deploy permission",
                        detail));
            }
            if (response.statusCode() == 409) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    withDetail(
                        "Remote target rejected " + operation + " with HTTP 409 (immutable Release or deployment conflict)",
                        detail));
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    withDetail("Remote target returned HTTP " + response.statusCode(), detail));
            }
            return new JsonResponse(response.statusCode(), JSON.readTree(response.body()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DeploymentException(DeploymentException.FailureClass.TARGET, "Remote request interrupted", e);
        } catch (IOException e) {
            throw new DeploymentException(DeploymentException.FailureClass.TARGET, "Remote request failed", e);
        }
    }

    static String withDetail(String baseMessage, String detail) {
        return detail == null || detail.isBlank() ? baseMessage : baseMessage + " (" + detail + ")";
    }

    static String formatErrorDetail(HttpResponse<byte[]> response, String... redactSecrets) {
        if (response == null) {
            return "";
        }
        byte[] body = response.body();
        if (body == null || body.length == 0) {
            return "";
        }
        String contentType = response.headers().firstValue("Content-Type")
            .map(value -> value.toLowerCase(Locale.ROOT))
            .orElse("");
        if (contentType.contains("text/html") || contentType.contains("xml")
            || contentType.contains("application/octet-stream")) {
            return "";
        }
        int len = Math.min(body.length, MAX_ERROR_BODY_BYTES);
        String raw = new String(body, 0, len, StandardCharsets.UTF_8).trim();
        if (raw.isEmpty()) {
            return "";
        }
        String lower = raw.toLowerCase(Locale.ROOT);
        if (lower.startsWith("<!doctype") || lower.startsWith("<html") || lower.startsWith("<?xml")
            || (raw.startsWith("<") && raw.endsWith(">"))) {
            return "";
        }
        String extracted = raw;
        if (contentType.contains("json") || raw.startsWith("{")) {
            try {
                JsonNode node = JSON.readTree(raw);
                if (node != null && node.isObject()) {
                    String error = optionalText(node, "error");
                    String code = optionalText(node, "errorCode");
                    String message = firstNonBlank(
                        optionalText(node, "message"),
                        optionalText(node, "reason"),
                        optionalText(node, "detail"),
                        optionalText(node, "error_description"),
                        optionalText(node, "title"));
                    if (!message.isBlank() && !code.isBlank() && !message.contains(code)) {
                        extracted = code + ": " + message;
                    } else if (!message.isBlank() && !error.isBlank() && !message.equalsIgnoreCase(error)) {
                        extracted = error + ": " + message;
                    } else if (!message.isBlank()) {
                        extracted = message;
                    } else if (!code.isBlank()) {
                        extracted = code;
                    } else if (!error.isBlank()) {
                        extracted = error;
                    } else {
                        return "";
                    }
                }
            } catch (RuntimeException ignored) {
                // Fall back to sanitized plain text below if body is not valid JSON.
            }
        }
        return sanitizeErrorText(extracted, redactSecrets);
    }

    private static String firstNonBlank(String... candidates) {
        for (String candidate : candidates) {
            if (candidate != null && !candidate.isBlank()) {
                return candidate;
            }
        }
        return "";
    }

    static String sanitizeErrorText(String text, String... redactSecrets) {
        if (text == null || text.isBlank()) {
            return "";
        }
        String cleaned = BEARER_REDACTION.matcher(text).replaceAll("Bearer [redacted]");
        cleaned = QUERY_SECRET_REDACTION.matcher(cleaned).replaceAll("$1[redacted]");
        if (redactSecrets != null) {
            for (String secret : redactSecrets) {
                if (secret != null && !secret.isBlank()) {
                    cleaned = cleaned.replace(secret, "[redacted]");
                }
            }
        }
        StringBuilder normalized = new StringBuilder(Math.min(cleaned.length(), MAX_ERROR_DETAIL_CHARS + 1));
        boolean lastSpace = false;
        boolean truncated = false;
        for (int i = 0; i < cleaned.length(); i++) {
            char ch = cleaned.charAt(i);
            if (Character.isISOControl(ch) || Character.isWhitespace(ch)) {
                if (!lastSpace && !normalized.isEmpty()) {
                    if (normalized.length() >= MAX_ERROR_DETAIL_CHARS) {
                        truncated = true;
                        break;
                    }
                    normalized.append(' ');
                    lastSpace = true;
                }
            } else {
                if (normalized.length() >= MAX_ERROR_DETAIL_CHARS) {
                    truncated = true;
                    break;
                }
                normalized.append(ch);
                lastSpace = false;
            }
        }
        String result = normalized.toString().trim();
        if (truncated) {
            int maxPrefix = Math.max(0, MAX_ERROR_DETAIL_CHARS - 3);
            result = (result.length() > maxPrefix ? result.substring(0, maxPrefix).trim() : result) + "...";
        }
        return result;
    }

    static Credential.Bearer resolveBearer(
        org.pipelineframework.deployment.release.CredentialResolver resolver,
        String credentialName
    ) throws DeploymentException {
        Credential credential;
        try {
            credential = resolver.resolve(new CredentialReference(credentialName))
                .orElseThrow(() -> new DeploymentException(
                    DeploymentException.FailureClass.AUTHENTICATION,
                    "Remote credentials are unavailable; run tpf auth login for a human session or configure the CI OAuth or env: credential source"));
        } catch (DeploymentException e) {
            throw e;
        } catch (RuntimeException failure) {
            throw new DeploymentException(
                DeploymentException.FailureClass.AUTHENTICATION,
                "Remote credential acquisition failed; retry, run tpf auth login, or check the injected CI credential source");
        }
        if (!(credential instanceof Credential.Bearer bearer)) {
            throw new DeploymentException(
                DeploymentException.FailureClass.AUTHENTICATION, "Remote HTTP target requires a bearer credential");
        }
        return bearer;
    }

    private static void rejectWorkerFailureIfPresent(JsonNode body, String deploymentId, String status)
        throws DeploymentException {
        JsonNode failure = failureNode(body);
        if (failure == null) {
            return;
        }
        String errorCode = optionalText(failure, "errorCode");
        String stackStatus = optionalText(failure, "stackStatus");
        String reason = optionalText(failure, "reason");
        String code = !errorCode.isBlank() ? errorCode : stackStatus;
        StringBuilder message = new StringBuilder("Managed remote deployment ")
            .append(deploymentId)
            .append(" failed during ")
            .append(status);
        if (!code.isBlank()) {
            message.append(" [").append(code).append("]");
        }
        if (!reason.isBlank()) {
            message.append(": ").append(reason);
        } else {
            message.append(": worker provisioning failed");
        }
        throw new DeploymentException(DeploymentException.FailureClass.TARGET, message.toString());
    }

    private static JsonNode failureNode(JsonNode body) {
        JsonNode failure = body.get("failure");
        if (failure != null && failure.isObject()) {
            return failure;
        }
        JsonNode workerFailure = body.get("workerFailure");
        if (workerFailure != null && workerFailure.isObject()) {
            return workerFailure;
        }
        return null;
    }

    static String requiredText(JsonNode node, String field) throws DeploymentException {
        JsonNode child = node.path(field);
        String value = child.isString() ? child.asString("") : "";
        if (value.isBlank()) {
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET, "Remote response is missing " + field);
        }
        return value;
    }

    static String optionalText(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull() || !child.isString()) {
            return "";
        }
        return child.asString().trim();
    }
}
