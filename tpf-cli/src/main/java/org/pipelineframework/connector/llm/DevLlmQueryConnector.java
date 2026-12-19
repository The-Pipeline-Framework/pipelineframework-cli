package org.pipelineframework.connector.llm;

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
 * Tier-1 portable LLM Query Connector ({@code llm.query} v1) bundled directly into the native
 * {@code tpf} CLI over class-free {@link JsonNode} boundaries.
 *
 * <p>Supports OpenAI-compatible ({@code /v1/chat/completions}), native Ollama ({@code /api/chat}),
 * and Anthropic ({@code /v1/messages}) JSON-over-HTTP protocols with canonical JSON Schema
 * structured outputs, strict {@link CanonicalTypeCatalogue} output validation, bounded HTTP
 * response reception, and host-owned {@link ConnectionResolver} credentials (zero LangChain4j /
 * zero reflection / GraalVM Native Image compatible).</p>
 */
public final class DevLlmQueryConnector implements ConnectorProvider<DevLlmQueryConnector.Config> {

    public static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("llm.query");
    public static final String DEFAULT_ANTHROPIC_VERSION = "2023-06-01";
    private static final ObjectMapper JSON = CanonicalTypeCatalogue.exactJsonMapper();

    /** Wire protocol spoken to the configured LLM endpoint. */
    public enum Protocol {
        OPENAI,
        OLLAMA,
        ANTHROPIC;

        public static Protocol parse(String raw) {
            if (raw == null || raw.isBlank()) {
                return OPENAI;
            }
            return switch (raw.trim().toLowerCase(Locale.ROOT)) {
                case "openai", "openai-compatible", "openai_compatible" -> OPENAI;
                case "ollama" -> OLLAMA;
                case "anthropic", "claude" -> ANTHROPIC;
                default -> throw new IllegalArgumentException("Unsupported llm.query protocol: " + raw);
            };
        }
    }

    /** Deployment configuration referencing a host-resolved LLM HTTP connection. */
    public record Config(ConnectionRef connection) {
        public Config {
            Objects.requireNonNull(connection, "connection must not be null");
        }
    }

    /** Host-owned LLM HTTP connection with optional credential (never exposed to foreign functions). */
    public record Connection(
        HttpClient httpClient,
        URI baseUri,
        Protocol protocol,
        Optional<String> apiKey,
        String defaultModel,
        Duration requestTimeout,
        int maxResponseBytes,
        String anthropicVersion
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
            anthropicVersion = (anthropicVersion == null || anthropicVersion.isBlank())
                ? DEFAULT_ANTHROPIC_VERSION : anthropicVersion.trim();
        }
    }

    /** Pinned LLM Query operation specification derived from {@code pipeline.yaml}. */
    public record OperationSpec(
        String stepId,
        String operationId,
        int majorVersion,
        String inputType,
        String outputType,
        Optional<String> model,
        Optional<String> systemPrompt,
        Optional<String> promptField,
        Optional<String> promptPath,
        Map<String, String> carryFields,
        Optional<Double> temperature,
        Optional<Integer> maxTokens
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
            systemPrompt = Objects.requireNonNull(systemPrompt, "systemPrompt must not be null").filter(v -> !v.isBlank());
            promptField = Objects.requireNonNull(promptField, "promptField must not be null").filter(v -> !v.isBlank());
            promptPath = Objects.requireNonNull(promptPath, "promptPath must not be null").filter(v -> !v.isBlank());
            Objects.requireNonNull(carryFields, "carryFields must not be null");
            Map<String, String> normalizedCarry = new LinkedHashMap<>();
            for (Map.Entry<String, String> entry : carryFields.entrySet()) {
                String outField = Objects.requireNonNull(entry.getKey(), "carryFields key must not be null").trim();
                String inPath = Objects.requireNonNull(entry.getValue(), "carryFields value must not be null").trim();
                if (outField.isEmpty() || inPath.isEmpty()) {
                    throw new IllegalArgumentException("carryFields entries must have non-blank keys and source paths");
                }
                normalizedCarry.put(outField, inPath);
            }
            carryFields = Map.copyOf(normalizedCarry);
            temperature = Objects.requireNonNull(temperature, "temperature must not be null");
            maxTokens = Objects.requireNonNull(maxTokens, "maxTokens must not be null");
        }
    }

    private static final ConnectorConfigSchema<Config> CONFIG_SCHEMA =
        ConnectorConfigSchema.record(Config.class, "llm.query.provider", 1);

    private final CanonicalTypeCatalogue catalogue;
    private final List<OperationSpec> specs;
    private final List<ConnectorOperation> operations;
    private final AtomicReference<Optional<ActiveBinding>> activeBinding = new AtomicReference<>(Optional.empty());

    public DevLlmQueryConnector(CanonicalTypeCatalogue catalogue, List<OperationSpec> specs) {
        this.catalogue = Objects.requireNonNull(catalogue, "catalogue must not be null");
        this.specs = List.copyOf(Objects.requireNonNull(specs, "specs must not be null"));
        Map<String, List<OperationSpec>> grouped = new LinkedHashMap<>();
        for (OperationSpec spec : this.specs) {
            grouped.computeIfAbsent(spec.operationId() + "#" + spec.majorVersion(), k -> new ArrayList<>()).add(spec);
        }
        List<ConnectorOperation> ops = new ArrayList<>(grouped.size());
        for (List<OperationSpec> group : grouped.values()) {
            ops.add(new LlmDirectQueryOperation(group));
        }
        this.operations = List.copyOf(ops);
    }

    /** Creates an isolated provider instance sharing the compiled specs for a separate binding. */
    public DevLlmQueryConnector copy() {
        return new DevLlmQueryConnector(catalogue, specs);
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
            new ConnectionResolutionException("No host ConnectionResolver configured for llm.query"));
        return resolver.resolve(new ConnectionResolutionRequest<>(
            binding.config().connection(), Connection.class, execCtx));
    }

    private QueryOutcome<JsonNode> invoke(Connection conn, OperationSpec spec, JsonNode rawInput) {
        final JsonNode input;
        try {
            input = DevConnectorHttp.validateCanonical(catalogue, spec.inputType(), rawInput);
        } catch (RuntimeException invalid) {
            return new QueryOutcome.TerminalFailure<>("llm-invalid-input: " + invalid.getMessage());
        }

        String model = spec.model()
            .or(() -> optionalInputText(input, "model"))
            .orElse(conn.defaultModel());
        if (model.isBlank()) {
            return new QueryOutcome.TerminalFailure<>("llm-missing-model: configure config.model");
        }

        JsonNode outputSchema;
        try {
            outputSchema = JSON.readTree(catalogue.schema(spec.outputType(), spec.carryFields().keySet()));
        } catch (RuntimeException e) {
            return new QueryOutcome.TerminalFailure<>("llm-schema-error: " + e.getMessage());
        }

        String systemPrompt = spec.systemPrompt()
            .or(() -> optionalInputText(input, "systemPrompt"))
            .orElse("");
        String userPrompt;
        try {
            userPrompt = buildUserPrompt(spec, input);
        } catch (IllegalArgumentException missingPrompt) {
            return new QueryOutcome.TerminalFailure<>("llm-prompt-path-missing: " + missingPrompt.getMessage());
        }

        URI endpoint;
        try {
            endpoint = resolveEndpoint(conn.baseUri(), conn.protocol());
        } catch (IllegalArgumentException invalidUri) {
            return new QueryOutcome.TerminalFailure<>("llm-invalid-endpoint: " + invalidUri.getMessage());
        }
        String requestBody;
        try {
            requestBody = buildRequestBody(conn, spec, model, systemPrompt, userPrompt, outputSchema);
        } catch (RuntimeException e) {
            return new QueryOutcome.TerminalFailure<>("llm-request-encode-failed: " + e.getMessage());
        }

        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(endpoint)
            .timeout(conn.requestTimeout())
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(requestBody, StandardCharsets.UTF_8));
        applyAuthHeaders(reqBuilder, conn);

        HttpResponse<byte[]> response;
        try {
            response = DevConnectorHttp.sendBounded(conn.httpClient(), reqBuilder.build(), conn.maxResponseBytes());
        } catch (HttpTimeoutException timeout) {
            return new QueryOutcome.TemporarilyUnavailable<>("llm-timeout");
        } catch (IOException io) {
            if (DevConnectorHttp.findCause(io, DevConnectorHttp.ResponseTooLargeException.class).isPresent()) {
                return new QueryOutcome.TerminalFailure<>("llm-response-too-large");
            }
            return new QueryOutcome.TemporarilyUnavailable<>("llm-io-error");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new QueryOutcome.TemporarilyUnavailable<>("llm-interrupted");
        }

        int status = response.statusCode();
        if (status == 401 || status == 403) {
            return new QueryOutcome.AuthenticationRequired<>("llm-http-" + status);
        }
        if (status == 408 || status == 429 || status >= 500) {
            return new QueryOutcome.TemporarilyUnavailable<>("llm-http-" + status);
        }
        if (status < 200 || status >= 300) {
            return new QueryOutcome.TerminalFailure<>("llm-http-" + status);
        }

        JsonNode responseJson;
        try {
            responseJson = JSON.readTree(response.body());
        } catch (RuntimeException malformed) {
            return new QueryOutcome.TerminalFailure<>("llm-malformed-response");
        }

        Optional<JsonNode> extracted = extractOutput(conn.protocol(), responseJson);
        if (extracted.isEmpty()) {
            return new QueryOutcome.TerminalFailure<>("llm-empty-or-unparseable-output");
        }
        JsonNode candidate = extracted.orElseThrow();
        if (!spec.carryFields().isEmpty()) {
            if (!(candidate instanceof ObjectNode candidateObj)) {
                return new QueryOutcome.TerminalFailure<>("llm-non-object-output-for-carry-fields");
            }
            ObjectNode merged = candidateObj.deepCopy();
            for (Map.Entry<String, String> entry : spec.carryFields().entrySet()) {
                Optional<JsonNode> trusted = resolvePath(input, entry.getValue());
                if (trusted.isEmpty()) {
                    return new QueryOutcome.TerminalFailure<>(
                        "llm-carry-field-missing: input path '" + entry.getValue() + "' not found");
                }
                merged.set(entry.getKey(), trusted.orElseThrow().deepCopy());
            }
            candidate = merged;
        }
        try {
            candidate = DevConnectorHttp.validateCanonical(catalogue, spec.outputType(), candidate);
        } catch (RuntimeException violation) {
            return new QueryOutcome.TerminalFailure<>("llm-canonical-validation-failed: " + violation.getMessage());
        }
        return new QueryOutcome.Found<>(candidate);
    }

    private static void applyAuthHeaders(HttpRequest.Builder reqBuilder, Connection conn) {
        if (conn.protocol() == Protocol.ANTHROPIC) {
            reqBuilder.header("anthropic-version", conn.anthropicVersion());
            conn.apiKey().ifPresent(key -> reqBuilder.header("x-api-key", key));
        } else {
            conn.apiKey().ifPresent(key -> reqBuilder.header("Authorization", "Bearer " + key));
        }
    }

    static URI resolveEndpoint(URI baseUri, Protocol protocol) {
        String path = Optional.ofNullable(baseUri.getPath()).orElse("");
        return switch (protocol) {
            case OPENAI -> {
                if (path.endsWith("/chat/completions")) {
                    yield baseUri;
                }
                if (path.endsWith("/v1") || path.endsWith("/v1/")) {
                    yield DevConnectorHttp.resolvePath(baseUri, "chat/completions");
                }
                yield DevConnectorHttp.resolvePath(baseUri, "v1/chat/completions");
            }
            case OLLAMA -> path.endsWith("/api/chat")
                ? baseUri
                : DevConnectorHttp.resolvePath(baseUri, "api/chat");
            case ANTHROPIC -> {
                if (path.endsWith("/messages")) {
                    yield baseUri;
                }
                if (path.endsWith("/v1") || path.endsWith("/v1/")) {
                    yield DevConnectorHttp.resolvePath(baseUri, "messages");
                }
                yield DevConnectorHttp.resolvePath(baseUri, "v1/messages");
            }
        };
    }

    private static String buildUserPrompt(OperationSpec spec, JsonNode input) {
        if (spec.promptPath().isPresent()) {
            String path = spec.promptPath().orElseThrow();
            JsonNode selected = resolvePath(input, path)
                .orElseThrow(() -> new IllegalArgumentException("Input path '" + path + "' not found"));
            return selected.isString() ? selected.asString() : JSON.writeValueAsString(selected);
        }
        if (spec.promptField().isPresent()) {
            Optional<String> explicit = optionalInputText(input, spec.promptField().orElseThrow());
            if (explicit.isPresent()) {
                return explicit.orElseThrow();
            }
        }
        if (input.isObject() && input.size() == 1) {
            Optional<String> direct = optionalInputText(input, "prompt")
                .or(() -> optionalInputText(input, "userPrompt"));
            if (direct.isPresent()) {
                return direct.orElseThrow();
            }
        }
        return JSON.writeValueAsString(input);
    }

    private static Optional<JsonNode> resolvePath(JsonNode root, String dotPath) {
        if (".".equals(dotPath)) {
            return Optional.of(root);
        }
        JsonNode current = root;
        for (String segment : dotPath.split("\\.", -1)) {
            if (segment.isBlank()) {
                return Optional.empty();
            }
            if (!current.isObject() || !current.has(segment)) {
                return Optional.empty();
            }
            current = current.path(segment);
        }
        return Optional.of(current);
    }

    private static Optional<String> optionalInputText(JsonNode input, String field) {
        JsonNode node = input.path(field);
        if (node.isString()) {
            String value = node.asString().trim();
            return value.isEmpty() ? Optional.empty() : Optional.of(value);
        }
        return Optional.empty();
    }

    private static String buildRequestBody(
        Connection conn,
        OperationSpec spec,
        String model,
        String systemPrompt,
        String userPrompt,
        JsonNode outputSchema
    ) {
        ObjectNode root = JSON.createObjectNode();
        root.put("model", model);
        return switch (conn.protocol()) {
            case OPENAI -> {
                ArrayNode messages = root.putArray("messages");
                if (!systemPrompt.isBlank()) {
                    messages.addObject().put("role", "system").put("content", systemPrompt);
                }
                messages.addObject().put("role", "user").put("content", userPrompt);
                ObjectNode responseFormat = root.putObject("response_format");
                responseFormat.put("type", "json_schema");
                ObjectNode jsonSchema = responseFormat.putObject("json_schema");
                jsonSchema.put("name", sanitizeSchemaName(spec.outputType()));
                jsonSchema.put("strict", true);
                jsonSchema.set("schema", outputSchema);
                spec.temperature().ifPresent(t -> root.put("temperature", t));
                spec.maxTokens().ifPresent(m -> root.put("max_tokens", m));
                yield JSON.writeValueAsString(root);
            }
            case OLLAMA -> {
                ArrayNode messages = root.putArray("messages");
                if (!systemPrompt.isBlank()) {
                    messages.addObject().put("role", "system").put("content", systemPrompt);
                }
                messages.addObject().put("role", "user").put("content", userPrompt);
                root.put("stream", false);
                root.set("format", outputSchema);
                if (spec.temperature().isPresent() || spec.maxTokens().isPresent()) {
                    ObjectNode options = root.putObject("options");
                    spec.temperature().ifPresent(t -> options.put("temperature", t));
                    spec.maxTokens().ifPresent(m -> options.put("num_predict", m));
                }
                yield JSON.writeValueAsString(root);
            }
            case ANTHROPIC -> {
                root.put("max_tokens", spec.maxTokens().orElse(1024));
                if (!systemPrompt.isBlank()) {
                    root.put("system", systemPrompt);
                }
                ArrayNode messages = root.putArray("messages");
                messages.addObject().put("role", "user").put("content", userPrompt);
                ArrayNode tools = root.putArray("tools");
                ObjectNode completeTool = tools.addObject();
                completeTool.put("name", "complete");
                completeTool.put("description", "Return the structured canonical " + spec.outputType() + " output.");
                completeTool.set("input_schema", outputSchema);
                ObjectNode toolChoice = root.putObject("tool_choice");
                toolChoice.put("type", "tool");
                toolChoice.put("name", "complete");
                spec.temperature().ifPresent(t -> root.put("temperature", t));
                yield JSON.writeValueAsString(root);
            }
        };
    }

    private static Optional<JsonNode> extractOutput(Protocol protocol, JsonNode response) {
        return switch (protocol) {
            case OPENAI -> {
                JsonNode message = response.path("choices").path(0).path("message");
                JsonNode toolArgs = message.path("tool_calls").path(0).path("function").path("arguments");
                if (toolArgs.isString() && !toolArgs.asString().isBlank()) {
                    yield parseModelJson(toolArgs.asString());
                }
                JsonNode content = message.path("content");
                if (content.isObject() || content.isArray()) {
                    yield Optional.of(content);
                }
                if (content.isString()) {
                    yield parseModelJson(content.asString());
                }
                yield Optional.empty();
            }
            case OLLAMA -> {
                JsonNode content = response.path("message").path("content");
                if (content.isObject() || content.isArray()) {
                    yield Optional.of(content);
                }
                if (content.isString()) {
                    yield parseModelJson(content.asString());
                }
                yield Optional.empty();
            }
            case ANTHROPIC -> {
                JsonNode blocks = response.path("content");
                if (blocks.isArray()) {
                    for (JsonNode block : blocks) {
                        if ("tool_use".equals(block.path("type").asString(""))
                            && "complete".equals(block.path("name").asString(""))
                            && block.has("input")) {
                            yield Optional.of(block.path("input"));
                        }
                    }
                    for (JsonNode block : blocks) {
                        if ("text".equals(block.path("type").asString("")) && block.path("text").isString()) {
                            Optional<JsonNode> parsed = parseModelJson(block.path("text").asString());
                            if (parsed.isPresent()) {
                                yield parsed;
                            }
                        }
                    }
                }
                yield Optional.empty();
            }
        };
    }

    private static Optional<JsonNode> parseModelJson(String raw) {
        String trimmed = raw.trim();
        if (trimmed.startsWith("```")) {
            int firstNewline = trimmed.indexOf('\n');
            if (firstNewline > 0) {
                trimmed = trimmed.substring(firstNewline + 1);
            }
            if (trimmed.endsWith("```")) {
                trimmed = trimmed.substring(0, trimmed.length() - 3);
            }
            trimmed = trimmed.trim();
        }
        if (trimmed.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(JSON.readTree(trimmed));
        } catch (RuntimeException malformed) {
            return Optional.empty();
        }
    }

    private static String sanitizeSchemaName(String name) {
        String cleaned = name.replaceAll("[^A-Za-z0-9_-]", "_");
        return cleaned.isEmpty() ? "Output" : cleaned;
    }

    private record ActiveBinding(ConnectorRuntimeContext context, Config config) {
    }

    private final class LlmDirectQueryOperation implements QueryOperation<JsonNode, ConnectorConfigurationDocument, JsonNode> {
        private final String operationId;
        private final int majorVersion;
        private final Map<String, OperationSpec> byStepId;
        private final OperationSpec fallbackSpec;

        private LlmDirectQueryOperation(List<OperationSpec> group) {
            OperationSpec first = group.getFirst();
            this.operationId = first.operationId();
            this.majorVersion = first.majorVersion();
            this.fallbackSpec = first;
            Map<String, OperationSpec> map = new LinkedHashMap<>();
            for (OperationSpec spec : group) {
                map.put(spec.stepId(), spec);
            }
            this.byStepId = Map.copyOf(map);
        }

        @Override public String id() { return operationId; }
        @Override public int majorVersion() { return majorVersion; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.conservative(); }

        @Override
        public CompletionStage<QueryOutcome<JsonNode>> query(
            QueryInvocation<JsonNode, ConnectorConfigurationDocument, JsonNode> invocation
        ) {
            ActiveBinding binding = activeBinding.get().orElseThrow(() ->
                new IllegalStateException("llm.query connector binding is not active"));
            OperationSpec spec = invocation.executionContext().stepId()
                .map(byStepId::get)
                .orElse(fallbackSpec);
            return resolveConnection(binding, invocation.executionContext()).thenApplyAsync(
                conn -> invoke(conn, spec, invocation.input()),
                binding.context().executor());
        }
    }
}
