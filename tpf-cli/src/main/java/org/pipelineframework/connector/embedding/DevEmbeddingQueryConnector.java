package org.pipelineframework.connector.embedding;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectionResolutionException;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorConfigSchema;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorOperation;
import org.pipelineframework.connector.ConnectorProvider;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.DevConnectorHttp;
import org.pipelineframework.connector.QueryCapabilities;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;
import org.pipelineframework.connector.ResolvedConnection;
import org.pipelineframework.type.CanonicalTypeCatalogue;

/**
 * Tier-1 portable Embedding Query Connector ({@code embedding.query} v1) bundled directly into the
 * native {@code tpf} CLI over class-free {@link JsonNode} boundaries.
 *
 * <p>Supports OpenAI-compatible ({@code /v1/embeddings}) and native Ollama ({@code /api/embed})
 * JSON-over-HTTP protocols with cacheable Query semantics, host-owned {@link ConnectionResolver}
 * credentials, bounded HTTP response reception, and strict {@link CanonicalTypeCatalogue}
 * validation (zero LangChain4j / zero reflection / GraalVM Native Image compatible).</p>
 */
public final class DevEmbeddingQueryConnector implements ConnectorProvider<DevEmbeddingQueryConnector.Config> {

    public static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("embedding.query");
    private static final ObjectMapper JSON = CanonicalTypeCatalogue.exactJsonMapper();

    /** Wire protocol spoken to the configured embedding endpoint. */
    public enum Protocol {
        OPENAI,
        OLLAMA;

        public static Protocol parse(String raw) {
            if (raw == null || raw.isBlank()) {
                return OPENAI;
            }
            return switch (raw.trim().toLowerCase(Locale.ROOT)) {
                case "openai", "openai-compatible", "openai_compatible" -> OPENAI;
                case "ollama" -> OLLAMA;
                default -> throw new IllegalArgumentException("Unsupported embedding.query protocol: " + raw);
            };
        }
    }

    /** Deployment configuration referencing a host-resolved embedding HTTP connection. */
    public record Config(ConnectionRef connection) {
        public Config {
            Objects.requireNonNull(connection, "connection must not be null");
        }
    }

    /** Host-owned embedding HTTP connection with optional bearer credential. */
    public record Connection(
        HttpClient httpClient,
        URI baseUri,
        Protocol protocol,
        Optional<String> apiKey,
        String defaultModel,
        Duration requestTimeout,
        int maxResponseBytes
    ) implements ResolvedConnection {
        public Connection {
            Objects.requireNonNull(httpClient, "httpClient must not be null");
            Objects.requireNonNull(baseUri, "baseUri must not be null");
            Objects.requireNonNull(protocol, "protocol must not be null");
            apiKey = Objects.requireNonNull(apiKey, "apiKey must not be null").filter(v -> !v.isBlank());
            defaultModel = defaultModel == null ? "" : defaultModel.trim();
            Objects.requireNonNull(requestTimeout, "requestTimeout must not be null");
            if (requestTimeout.isNegative() || requestTimeout.isZero()) {
                throw new IllegalArgumentException("requestTimeout must be positive");
            }
            if (maxResponseBytes <= 0) {
                throw new IllegalArgumentException("maxResponseBytes must be positive");
            }
        }
    }

    /** Pinned embedding Query operation specification derived from {@code pipeline.yaml}. */
    public record OperationSpec(
        String stepId,
        String operationId,
        int majorVersion,
        String inputType,
        String outputType,
        Optional<String> model,
        Optional<String> textField,
        Optional<Integer> dimensions
    ) {
        public OperationSpec {
            if (stepId == null || stepId.isBlank()) {
                throw new IllegalArgumentException("stepId must not be blank");
            }
            if (operationId == null || operationId.isBlank()) {
                throw new IllegalArgumentException("operationId must not be blank");
            }
            if (inputType == null || inputType.isBlank()) {
                throw new IllegalArgumentException("inputType must not be blank");
            }
            if (outputType == null || outputType.isBlank()) {
                throw new IllegalArgumentException("outputType must not be blank");
            }
            model = Objects.requireNonNull(model, "model must not be null").filter(v -> !v.isBlank());
            textField = Objects.requireNonNull(textField, "textField must not be null").filter(v -> !v.isBlank());
            dimensions = Objects.requireNonNull(dimensions, "dimensions must not be null");
        }
    }

    private static final ConnectorConfigSchema<Config> CONFIG_SCHEMA =
        ConnectorConfigSchema.record(Config.class, "embedding.query.provider", 1);

    private final CanonicalTypeCatalogue catalogue;
    private final List<OperationSpec> specs;
    private final List<ConnectorOperation> operations;
    private final AtomicReference<Optional<ActiveBinding>> activeBinding = new AtomicReference<>(Optional.empty());

    public DevEmbeddingQueryConnector(CanonicalTypeCatalogue catalogue, List<OperationSpec> specs) {
        this.catalogue = Objects.requireNonNull(catalogue, "catalogue must not be null");
        this.specs = List.copyOf(Objects.requireNonNull(specs, "specs must not be null"));
        Map<String, List<OperationSpec>> grouped = new LinkedHashMap<>();
        for (OperationSpec spec : this.specs) {
            grouped.computeIfAbsent(spec.operationId() + "#" + spec.majorVersion(), k -> new ArrayList<>()).add(spec);
        }
        List<ConnectorOperation> ops = new ArrayList<>(grouped.size());
        for (List<OperationSpec> group : grouped.values()) {
            ops.add(new EmbeddingOperation(group));
        }
        this.operations = List.copyOf(ops);
    }

    /** Creates an isolated provider instance sharing the compiled specs for a separate binding. */
    public DevEmbeddingQueryConnector copy() {
        return new DevEmbeddingQueryConnector(catalogue, specs);
    }

    @Override public ConnectorProviderId id() { return PROVIDER_ID; }
    @Override public ConnectorProviderVersion version() { return new ConnectorProviderVersion(1, 0); }
    @Override public Collection<? extends ConnectorOperation> operations() { return operations; }
    @Override public Optional<ConnectorConfigSchema<Config>> configurationSchema() { return Optional.of(CONFIG_SCHEMA); }

    @Override
    public CompletionStage<Void> start(ConnectorRuntimeContext context, Config configuration) {
        activeBinding.set(Optional.of(new ActiveBinding(context, configuration)));
        return CompletableFuture.completedStage(null);
    }

    @Override
    public CompletionStage<Void> stop(ConnectorRuntimeContext context) {
        activeBinding.set(Optional.empty());
        return CompletableFuture.completedStage(null);
    }

    private CompletionStage<Connection> resolveConnection(
        ActiveBinding binding,
        ConnectorExecutionContext execCtx
    ) {
        ConnectionResolver resolver = binding.context().connectionResolver().orElseThrow(() ->
            new ConnectionResolutionException("No host ConnectionResolver configured for embedding.query"));
        return resolver.resolve(new ConnectionResolutionRequest<>(
            binding.config().connection(), Connection.class, execCtx));
    }

    private QueryOutcome<JsonNode> invoke(
        Connection conn,
        OperationSpec spec,
        Set<String> outputFields,
        JsonNode rawInput
    ) {
        final JsonNode input;
        try {
            input = DevConnectorHttp.validateCanonical(catalogue, spec.inputType(), rawInput);
        } catch (RuntimeException invalid) {
            return new QueryOutcome.TerminalFailure<>("embedding-invalid-input: " + invalid.getMessage());
        }

        String text = resolveText(spec, input).orElse("");
        if (text.isBlank()) {
            return new QueryOutcome.TerminalFailure<>("embedding-missing-text");
        }
        String model = spec.model()
            .or(() -> optionalInputText(input, "model"))
            .orElse(conn.defaultModel());
        if (model.isBlank()) {
            return new QueryOutcome.TerminalFailure<>("embedding-missing-model: configure config.model");
        }

        URI endpoint;
        try {
            endpoint = resolveEndpoint(conn.baseUri(), conn.protocol());
        } catch (IllegalArgumentException invalidUri) {
            return new QueryOutcome.TerminalFailure<>("embedding-invalid-endpoint: " + invalidUri.getMessage());
        }
        boolean legacyOllamaEmbeddings = conn.protocol() == Protocol.OLLAMA
            && Optional.ofNullable(endpoint.getPath()).orElse("").endsWith("/api/embeddings");

        ObjectNode requestJson = JSON.createObjectNode();
        requestJson.put("model", model);
        if (legacyOllamaEmbeddings) {
            if (spec.dimensions().isPresent()) {
                return new QueryOutcome.TerminalFailure<>(
                    "embedding-dimensions-unsupported: Ollama /api/embeddings does not support dimensions");
            }
            requestJson.put("prompt", text);
        } else {
            requestJson.put("input", text);
            spec.dimensions().ifPresent(d -> requestJson.put("dimensions", d));
        }

        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(endpoint)
            .timeout(conn.requestTimeout())
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(requestJson), StandardCharsets.UTF_8));
        conn.apiKey().ifPresent(key -> reqBuilder.header("Authorization", "Bearer " + key));

        HttpResponse<byte[]> response;
        try {
            response = DevConnectorHttp.sendBounded(conn.httpClient(), reqBuilder.build(), conn.maxResponseBytes());
        } catch (HttpTimeoutException timeout) {
            return new QueryOutcome.TemporarilyUnavailable<>("embedding-timeout");
        } catch (IOException io) {
            if (DevConnectorHttp.findCause(io, DevConnectorHttp.ResponseTooLargeException.class).isPresent()) {
                return new QueryOutcome.TerminalFailure<>("embedding-response-too-large");
            }
            return new QueryOutcome.TemporarilyUnavailable<>("embedding-io-error");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new QueryOutcome.TemporarilyUnavailable<>("embedding-interrupted");
        }

        int status = response.statusCode();
        if (status == 401 || status == 403) {
            return new QueryOutcome.AuthenticationRequired<>("embedding-http-" + status);
        }
        if (status == 408 || status == 429 || status >= 500) {
            return new QueryOutcome.TemporarilyUnavailable<>("embedding-http-" + status);
        }
        if (status < 200 || status >= 300) {
            return new QueryOutcome.TerminalFailure<>("embedding-http-" + status);
        }

        JsonNode body;
        try {
            body = JSON.readTree(response.body());
        } catch (RuntimeException malformed) {
            return new QueryOutcome.TerminalFailure<>("embedding-malformed-response");
        }

        Optional<ArrayNode> vector = extractVector(conn.protocol(), body);
        if (vector.isEmpty() || vector.orElseThrow().isEmpty()) {
            return new QueryOutcome.TerminalFailure<>("embedding-empty-vector");
        }
        ArrayNode values = vector.orElseThrow();
        for (JsonNode element : values) {
            if (!element.isNumber()) {
                return new QueryOutcome.TerminalFailure<>("embedding-non-numeric-vector");
            }
        }

        ObjectNode output = JSON.createObjectNode();
        String itemId = optionalInputText(input, "itemId").orElse("");
        if (outputFields.isEmpty() || outputFields.contains("itemId")) {
            if (!itemId.isEmpty()) {
                output.put("itemId", itemId);
            }
        }
        if (outputFields.isEmpty() || outputFields.contains("text")) {
            output.put("text", text);
        }
        if (outputFields.isEmpty() || outputFields.contains("values")) {
            output.set("values", values);
        } else if (outputFields.contains("vector")) {
            output.set("vector", values);
        } else if (outputFields.contains("embedding")) {
            output.set("embedding", values);
        }
        if (outputFields.contains("model")) {
            output.put("model", body.path("model").asString(model));
        }
        if (outputFields.contains("dimensions")) {
            output.put("dimensions", values.size());
        }

        JsonNode canonicalOut;
        try {
            canonicalOut = DevConnectorHttp.validateCanonical(catalogue, spec.outputType(), output);
        } catch (RuntimeException violation) {
            return new QueryOutcome.TerminalFailure<>("embedding-canonical-validation-failed: " + violation.getMessage());
        }
        return new QueryOutcome.Found<>(canonicalOut);
    }

    static URI resolveEndpoint(URI baseUri, Protocol protocol) {
        String path = Optional.ofNullable(baseUri.getPath()).orElse("");
        return switch (protocol) {
            case OPENAI -> {
                if (path.endsWith("/embeddings")) {
                    yield baseUri;
                }
                if (path.endsWith("/v1") || path.endsWith("/v1/")) {
                    yield DevConnectorHttp.resolvePath(baseUri, "embeddings");
                }
                yield DevConnectorHttp.resolvePath(baseUri, "v1/embeddings");
            }
            case OLLAMA -> (path.endsWith("/api/embed") || path.endsWith("/api/embeddings"))
                ? baseUri
                : DevConnectorHttp.resolvePath(baseUri, "api/embed");
        };
    }

    private static Optional<String> resolveText(OperationSpec spec, JsonNode input) {
        if (spec.textField().isPresent()) {
            return optionalInputText(input, spec.textField().orElseThrow());
        }
        return optionalInputText(input, "text")
            .or(() -> optionalInputText(input, "input"))
            .or(() -> optionalInputText(input, "content"));
    }

    private static Optional<String> optionalInputText(JsonNode input, String field) {
        JsonNode node = input.path(field);
        if (node.isString()) {
            String value = node.asString().trim();
            return value.isEmpty() ? Optional.empty() : Optional.of(value);
        }
        return Optional.empty();
    }

    private static Optional<ArrayNode> extractVector(Protocol protocol, JsonNode body) {
        JsonNode candidate = switch (protocol) {
            case OPENAI -> body.path("data").path(0).path("embedding");
            case OLLAMA -> body.has("embeddings")
                ? body.path("embeddings").path(0)
                : body.path("embedding");
        };
        return candidate instanceof ArrayNode array ? Optional.of(array) : Optional.empty();
    }

    private record ActiveBinding(ConnectorRuntimeContext context, Config config) {
    }

    private record CompiledEmbeddingSpec(OperationSpec spec, Set<String> outputFields) {
    }

    private final class EmbeddingOperation implements QueryOperation<JsonNode, ConnectorConfigurationDocument, JsonNode> {
        private final String operationId;
        private final int majorVersion;
        private final Map<String, CompiledEmbeddingSpec> byStepId;
        private final CompiledEmbeddingSpec fallback;

        private EmbeddingOperation(List<OperationSpec> group) {
            OperationSpec first = group.getFirst();
            this.operationId = first.operationId();
            this.majorVersion = first.majorVersion();
            Map<String, CompiledEmbeddingSpec> map = new LinkedHashMap<>();
            for (OperationSpec spec : group) {
                map.put(spec.stepId(), new CompiledEmbeddingSpec(
                    spec, DevConnectorHttp.schemaProperties(catalogue, spec.outputType())));
            }
            this.byStepId = Map.copyOf(map);
            this.fallback = map.values().iterator().next();
        }

        @Override public String id() { return operationId; }
        @Override public int majorVersion() { return majorVersion; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.conservative(); }

        @Override
        public CompletionStage<QueryOutcome<JsonNode>> query(
            QueryInvocation<JsonNode, ConnectorConfigurationDocument, JsonNode> invocation
        ) {
            ActiveBinding binding = activeBinding.get().orElseThrow(() ->
                new IllegalStateException("embedding.query connector binding is not active"));
            CompiledEmbeddingSpec compiled = invocation.executionContext().stepId()
                .map(byStepId::get)
                .orElse(fallback);
            return resolveConnection(binding, invocation.executionContext()).thenApplyAsync(
                conn -> invoke(conn, compiled.spec(), compiled.outputFields(), invocation.input()),
                binding.context().executor());
        }
    }
}
