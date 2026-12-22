package org.pipelineframework.deployment.target.remote;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.pipelineframework.deployment.api.DeploymentException;
import org.pipelineframework.deployment.release.Credential;
import org.pipelineframework.deployment.release.CredentialResolver;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Client for remote TPF execution submission, polling, and canonical payload wrapping/decoding. */
public final class RemoteExecutionClient {
    private static final ObjectMapper JSON = tools.jackson.databind.json.JsonMapper.builder()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .build();
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(60);

    public static final String CANONICAL_PAYLOAD_TYPE = "org.pipelineframework.orchestrator.TypedDurablePayload";
    public static final String TYPED_JSON_ENCODING = "application/tpf-transition+json";
    public static final String CANONICAL_JSON_ENCODING = "application/tpf-canonical+json";

    static final String EXECUTIONS_BASE_PATH =
        "/api/v1/organizations/%s/applications/%s/environments/%s/executions";
    private static final Set<String> TERMINAL_STATUSES = Set.of(
        "COMPLETED", "FAILED", "CANCELLED", "CANCELED", "TIMED_OUT", "REJECTED", "DEAD_LETTERED");

    @FunctionalInterface
    interface Sleeper {
        void sleep(Duration delay) throws InterruptedException;
    }

    public record SubmissionResult(
        String status,
        String clientKey,
        String executionId,
        Long generation,
        JsonNode rawResponse
    ) {}

    public record ExecutionOutcome(
        String deploymentId,
        String clientKey,
        String executionId,
        String status,
        JsonNode decodedResult,
        JsonNode rawResult
    ) {}

    private final RemoteHttpTargetConfiguration configuration;
    private final CredentialResolver credentials;
    private final HttpClient httpClient;
    private final Clock clock;
    private final Sleeper sleeper;

    public RemoteExecutionClient(RemoteHttpTargetConfiguration configuration, CredentialResolver credentials) {
        this(
            configuration,
            credentials,
            HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build(),
            Clock.systemUTC(),
            delay -> Thread.sleep(Math.max(1L, delay.toMillis())));
    }

    RemoteExecutionClient(
        RemoteHttpTargetConfiguration configuration,
        CredentialResolver credentials,
        HttpClient httpClient,
        Clock clock,
        Sleeper sleeper
    ) {
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.credentials = Objects.requireNonNull(credentials, "credentials");
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
    }

    /**
     * Wraps a plain JSON input document into a contract-checked {@code SerializedTransitionPayload}
     * carrying a canonical {@code TypedDurablePayload} matching {@code pipeline-contract.json}.
     */
    public static byte[] encodeCanonicalInput(PipelineContractDescriptor contract, byte[] rawJsonInput) {
        Objects.requireNonNull(contract, "contract");
        if (rawJsonInput == null || rawJsonInput.length == 0) {
            throw new IllegalArgumentException("Execution input JSON is empty");
        }
        String canonicalType = canonicalEntryType(contract);
        if (canonicalType == null || canonicalType.isBlank()) {
            throw new IllegalArgumentException(
                "Pipeline contract does not declare a canonical entry type; pass --raw with a SerializedTransitionPayload");
        }
        Map<String, Object> binding = contract.canonicalTypes() == null ? null : contract.canonicalTypes().get(canonicalType);
        String definitionFingerprint = binding != null && binding.get("definitionFingerprint") instanceof String fp
            ? fp.trim() : "";
        String catalogFingerprint = contract.canonicalCatalogFingerprint() == null
            ? "" : contract.canonicalCatalogFingerprint().trim();
        if (definitionFingerprint.isBlank() || catalogFingerprint.isBlank()) {
            throw new IllegalArgumentException(
                "Pipeline contract is missing canonical fingerprints for entry type " + canonicalType);
        }
        try {
            // Validate JSON syntax and normalize bytes cleanly.
            JsonNode parsed = JSON.readTree(rawJsonInput);
            if (parsed == null || parsed.isMissingNode()) {
                throw new IllegalArgumentException("Execution input is not valid JSON");
            }
            byte[] normalizedInput = JSON.writeValueAsBytes(parsed);
            Map<String, Object> typed = new LinkedHashMap<>();
            typed.put("canonicalTypeId", canonicalType);
            typed.put("typeExpressionFingerprint", definitionFingerprint);
            typed.put("catalogFingerprint", catalogFingerprint);
            typed.put("encoding", CANONICAL_JSON_ENCODING);
            typed.put("encodingVersion", 1);
            typed.put("payload", Base64.getEncoder().encodeToString(normalizedInput));

            Map<String, Object> envelope = new LinkedHashMap<>();
            envelope.put("payloadTypeId", CANONICAL_PAYLOAD_TYPE);
            envelope.put("payloadEncoding", TYPED_JSON_ENCODING);
            envelope.put("payload", JSON.writeValueAsString(typed));
            return JSON.writeValueAsBytes(envelope);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("Execution input is not valid JSON", e);
        }
    }

    /**
     * Decodes a {@code SerializedTransitionPayload} wrapping a canonical {@code TypedDurablePayload}
     * back into plain JSON, or returns the original JSON node if it is not wrapped.
     */
    public static JsonNode decodeCanonicalResult(JsonNode resultEnvelope) {
        if (resultEnvelope == null || !resultEnvelope.isObject()) {
            return resultEnvelope;
        }
        String payloadTypeId = RemoteHttpTarget.optionalText(resultEnvelope, "payloadTypeId");
        String payloadText = RemoteHttpTarget.optionalText(resultEnvelope, "payload");
        if (!CANONICAL_PAYLOAD_TYPE.equals(payloadTypeId) || payloadText.isBlank()) {
            return resultEnvelope;
        }
        try {
            JsonNode typed = JSON.readTree(payloadText);
            if (typed != null && typed.isObject()) {
                String encoded = RemoteHttpTarget.optionalText(typed, "payload");
                if (!encoded.isBlank()) {
                    byte[] decoded = Base64.getDecoder().decode(encoded);
                    return JSON.readTree(decoded);
                }
            }
        } catch (RuntimeException ignored) {
            // Preserve the raw envelope if inner payload is non-JSON or malformed.
        }
        return resultEnvelope;
    }

    public SubmissionResult submit(String deploymentId, String idempotencyKey, byte[] envelopeJson)
        throws DeploymentException {
        return submit(deploymentId, idempotencyKey, envelopeJson, REQUEST_TIMEOUT);
    }

    private SubmissionResult submit(
        String deploymentId,
        String idempotencyKey,
        byte[] envelopeJson,
        Duration requestTimeout
    ) throws DeploymentException {
        String safeDeploymentId = requireDeploymentId(deploymentId);
        String key = idempotencyKey == null || idempotencyKey.isBlank()
            ? "tpf-cli-" + UUID.randomUUID()
            : idempotencyKey.trim();
        Credential.Bearer bearer = RemoteHttpTarget.resolveBearer(credentials, configuration.credential());
        String path = baseExecutionsPath() + "?deploymentId="
            + RemoteHttpTargetConfiguration.encodePathSegment(safeDeploymentId);
        HttpRequest request = HttpRequest.newBuilder(configuration.endpointUri(path))
            .timeout(requestTimeout)
            .header("Authorization", "Bearer " + bearer.token())
            .header("Idempotency-Key", key)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .POST(HttpRequest.BodyPublishers.ofByteArray(envelopeJson))
            .build();
        JsonNode body = sendJson(request, "execution submission", bearer.token());
        String status = RemoteHttpTarget.optionalText(body, "status");
        String executionId = RemoteHttpTarget.optionalText(body, "executionId");
        String returnedKey = RemoteHttpTarget.optionalText(body, "clientKey");
        Long generation = body.hasNonNull("generation") && body.get("generation").isNumber()
            ? body.get("generation").asLong() : null;
        return new SubmissionResult(
            status,
            returnedKey.isBlank() ? key : returnedKey,
            executionId,
            generation,
            body);
    }

    public JsonNode status(String deploymentId, String executionId) throws DeploymentException {
        return status(deploymentId, executionId, REQUEST_TIMEOUT);
    }

    private JsonNode status(String deploymentId, String executionId, Duration requestTimeout)
        throws DeploymentException {
        String safeDeploymentId = requireDeploymentId(deploymentId);
        String safeExecutionId = requireExecutionId(executionId);
        Credential.Bearer bearer = RemoteHttpTarget.resolveBearer(credentials, configuration.credential());
        String path = baseExecutionsPath() + "/"
            + RemoteHttpTargetConfiguration.encodePathSegment(safeExecutionId)
            + "/status?deploymentId=" + RemoteHttpTargetConfiguration.encodePathSegment(safeDeploymentId);
        HttpRequest request = HttpRequest.newBuilder(configuration.endpointUri(path))
            .timeout(requestTimeout)
            .header("Authorization", "Bearer " + bearer.token())
            .header("Accept", "application/json")
            .GET()
            .build();
        return sendJson(request, "execution status", bearer.token());
    }

    public JsonNode result(String deploymentId, String executionId) throws DeploymentException {
        return result(deploymentId, executionId, REQUEST_TIMEOUT);
    }

    private JsonNode result(String deploymentId, String executionId, Duration requestTimeout)
        throws DeploymentException {
        String safeDeploymentId = requireDeploymentId(deploymentId);
        String safeExecutionId = requireExecutionId(executionId);
        Credential.Bearer bearer = RemoteHttpTarget.resolveBearer(credentials, configuration.credential());
        String path = baseExecutionsPath() + "/"
            + RemoteHttpTargetConfiguration.encodePathSegment(safeExecutionId)
            + "/result?deploymentId=" + RemoteHttpTargetConfiguration.encodePathSegment(safeDeploymentId);
        HttpRequest request = HttpRequest.newBuilder(configuration.endpointUri(path))
            .timeout(requestTimeout)
            .header("Authorization", "Bearer " + bearer.token())
            .header("Accept", "application/json")
            .GET()
            .build();
        return sendJson(request, "execution result", bearer.token());
    }

    public ExecutionOutcome execute(
        String deploymentId,
        String idempotencyKey,
        byte[] envelopeJson,
        boolean wait,
        Duration pollInterval,
        Duration timeout
    ) throws DeploymentException {
        String safeDeploymentId = requireDeploymentId(deploymentId);
        Duration effectivePoll = pollInterval == null || pollInterval.isNegative() || pollInterval.isZero()
            ? Duration.ofSeconds(2) : pollInterval;
        Duration effectiveTimeout = timeout == null || timeout.isNegative() || timeout.isZero()
            ? Duration.ofSeconds(120) : timeout;

        Instant deadline = wait ? clock.instant().plus(effectiveTimeout) : null;
        Duration initialTimeout = wait ? remainingRequestTimeout(deadline, safeDeploymentId, "SUBMITTING") : REQUEST_TIMEOUT;
        SubmissionResult submitted = submit(safeDeploymentId, idempotencyKey, envelopeJson, initialTimeout);
        String executionId = submitted.executionId();
        String currentStatus = submitted.status();
        if (!wait) {
            return new ExecutionOutcome(safeDeploymentId, submitted.clientKey(), executionId, currentStatus, null, null);
        }

        while (executionId.isBlank()) {
            sleepUntilOrTimeout(effectivePoll, deadline, safeDeploymentId, currentStatus);
            Duration reqTimeout = remainingRequestTimeout(deadline, safeDeploymentId, currentStatus);
            SubmissionResult rechecked = submit(safeDeploymentId, submitted.clientKey(), envelopeJson, reqTimeout);
            executionId = rechecked.executionId();
            if (!rechecked.status().isBlank()) {
                currentStatus = rechecked.status();
            }
        }

        while (true) {
            Duration reqTimeout = remainingRequestTimeout(deadline, executionId, currentStatus);
            JsonNode statusBody = status(safeDeploymentId, executionId, reqTimeout);
            String observedStatus = extractStatus(statusBody);
            if (!observedStatus.isBlank()) {
                currentStatus = observedStatus;
            }
            if (TERMINAL_STATUSES.contains(currentStatus)) {
                break;
            }
            sleepUntilOrTimeout(effectivePoll, deadline, executionId, currentStatus);
        }

        if (!"COMPLETED".equals(currentStatus)) {
            return new ExecutionOutcome(safeDeploymentId, submitted.clientKey(), executionId, currentStatus, null, null);
        }
        Duration resultTimeout = remainingRequestTimeout(deadline, executionId, currentStatus);
        JsonNode rawResult = result(safeDeploymentId, executionId, resultTimeout);
        JsonNode decoded = decodeCanonicalResult(rawResult);
        return new ExecutionOutcome(safeDeploymentId, submitted.clientKey(), executionId, currentStatus, decoded, rawResult);
    }

    private Duration remainingRequestTimeout(Instant deadline, String id, String lastStatus)
        throws DeploymentException {
        Duration remaining = Duration.between(clock.instant(), deadline);
        if (remaining.isZero() || remaining.isNegative()) {
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET,
                "Timed out waiting for remote execution " + id + " (last status: " + lastStatus + ")");
        }
        return remaining.compareTo(REQUEST_TIMEOUT) < 0 ? remaining : REQUEST_TIMEOUT;
    }

    private void sleepUntilOrTimeout(Duration pollInterval, Instant deadline, String id, String lastStatus)
        throws DeploymentException {
        Instant now = clock.instant();
        if (!now.isBefore(deadline)) {
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET,
                "Timed out waiting for remote execution " + id + " (last status: " + lastStatus + ")");
        }
        Duration remaining = Duration.between(now, deadline);
        Duration wait = remaining.compareTo(pollInterval) < 0 ? remaining : pollInterval;
        try {
            sleeper.sleep(wait);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET, "Remote execution polling interrupted for " + id, e);
        }
    }

    private static String extractStatus(JsonNode statusBody) {
        if (statusBody == null || !statusBody.isObject()) {
            return "";
        }
        String direct = RemoteHttpTarget.optionalText(statusBody, "status");
        if (!direct.isBlank()) {
            return direct;
        }
        JsonNode nested = statusBody.get("execution");
        if (nested != null && nested.isObject()) {
            return RemoteHttpTarget.optionalText(nested, "status");
        }
        return "";
    }

    private JsonNode sendJson(HttpRequest request, String operation, String bearerToken) throws DeploymentException {
        try {
            HttpResponse<byte[]> response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
            String detail = RemoteHttpTarget.formatErrorDetail(response, bearerToken);
            if (response.statusCode() == 401 || response.statusCode() == 403) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.AUTHENTICATION,
                    RemoteHttpTarget.withDetail(
                        "Remote target rejected execution access; check the execute credential, organisation and tpf:execute permission",
                        detail));
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    RemoteHttpTarget.withDetail(
                        "Remote target returned HTTP " + response.statusCode() + " during " + operation, detail));
            }
            return JSON.readTree(response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DeploymentException(DeploymentException.FailureClass.TARGET, "Remote request interrupted", e);
        } catch (IOException | JacksonException e) {
            throw new DeploymentException(DeploymentException.FailureClass.TARGET, "Remote " + operation + " failed", e);
        }
    }

    private String baseExecutionsPath() {
        return EXECUTIONS_BASE_PATH.formatted(
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.organization()),
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.application()),
            RemoteHttpTargetConfiguration.encodePathSegment(configuration.environment()));
    }

    private static String requireDeploymentId(String deploymentId) {
        if (deploymentId == null || deploymentId.isBlank()) {
            throw new IllegalArgumentException("deploymentId is required");
        }
        return deploymentId.trim();
    }

    private static String requireExecutionId(String executionId) {
        if (executionId == null || executionId.isBlank()) {
            throw new IllegalArgumentException("executionId is required");
        }
        return executionId.trim();
    }

    static String canonicalEntryType(PipelineContractDescriptor contract) {
        if (contract.composition() != null && contract.composition().present()) {
            return contract.composition().definition(contract.composition().rootDefinitionId()).inputContractId();
        }
        if (contract.rootBoundary() != null
            && contract.rootBoundary().get("inputCanonicalTypeId") instanceof String rootInput
            && !rootInput.isBlank()) {
            return rootInput.trim();
        }
        if (contract.steps() == null || contract.steps().isEmpty()
            || contract.canonicalTypes() == null || contract.canonicalTypes().isEmpty()) {
            return null;
        }
        String inputType = contract.steps().getFirst().inputTypeId();
        if (contract.canonicalTypes().containsKey(inputType)) {
            return inputType;
        }
        List<String> matches = contract.canonicalTypes().entrySet().stream()
            .filter(entry -> entry.getValue() != null && inputType.equals(entry.getValue().get("runtimeClass")))
            .map(Map.Entry::getKey)
            .toList();
        return matches.size() == 1 ? matches.getFirst() : null;
    }
}
