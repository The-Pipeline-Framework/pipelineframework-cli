package org.pipelineframework.connector.graphql;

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
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;
import org.pipelineframework.connector.CommandCapabilities;
import org.pipelineframework.connector.CommandConfirmation;
import org.pipelineframework.connector.CommandDispatchIdentity;
import org.pipelineframework.connector.CommandExecutionPosture;
import org.pipelineframework.connector.CommandInvocation;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandOperation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectionResolutionException;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorConfigSchema;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorOperation;
import org.pipelineframework.connector.ConnectorOperationKind;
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
 * Tier-1 portable GraphQL Connector ({@code graphql} v1) bundled directly into the native
 * {@code tpf} CLI over class-free {@link JsonNode} boundaries.
 *
 * <p>Supports both GraphQL Queries ({@code kind: query}) and Mutations ({@code kind: command}) over
 * standard GraphQL-over-HTTP JSON ({@code {query, operationName, variables}}) with pinned or
 * dynamic documents, host-owned {@link ConnectionResolver} credentials, Command
 * {@code Idempotency-Key} forwarding, bounded response reception, and strict
 * {@link CanonicalTypeCatalogue} validation (zero SmallRye / zero reflection / GraalVM Native Image
 * compatible).</p>
 */
public final class DevGraphQlConnector implements ConnectorProvider<DevGraphQlConnector.Config> {

    public static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("graphql");
    private static final ObjectMapper JSON = CanonicalTypeCatalogue.exactJsonMapper();

    /** Deployment configuration referencing a host-resolved GraphQL HTTP connection. */
    public record Config(ConnectionRef connection) {
        public Config {
            Objects.requireNonNull(connection, "connection must not be null");
        }
    }

    /** Host-owned GraphQL HTTP connection with optional bearer or header-based credential. */
    public record Connection(
        HttpClient httpClient,
        URI endpointUri,
        Optional<String> bearerToken,
        Optional<String> apiKeyHeader,
        Optional<String> apiKey,
        Duration requestTimeout,
        int maxResponseBytes
    ) implements ResolvedConnection {
        public Connection {
            Objects.requireNonNull(httpClient, "httpClient must not be null");
            Objects.requireNonNull(endpointUri, "endpointUri must not be null");
            bearerToken = Objects.requireNonNull(bearerToken, "bearerToken must not be null").filter(v -> !v.isBlank());
            apiKeyHeader = Objects.requireNonNull(apiKeyHeader, "apiKeyHeader must not be null").filter(v -> !v.isBlank());
            apiKey = Objects.requireNonNull(apiKey, "apiKey must not be null").filter(v -> !v.isBlank());
            Objects.requireNonNull(requestTimeout, "requestTimeout must not be null");
            if (requestTimeout.isNegative() || requestTimeout.isZero()) {
                throw new IllegalArgumentException("requestTimeout must be positive");
            }
            if (maxResponseBytes <= 0) {
                throw new IllegalArgumentException("maxResponseBytes must be positive");
            }
        }
    }

    /** Pinned GraphQL Query or Mutation operation specification derived from {@code pipeline.yaml}. */
    public record OperationSpec(
        String stepId,
        String operationId,
        ConnectorOperationKind kind,
        int majorVersion,
        String inputType,
        String outputType,
        Optional<String> document,
        Optional<String> operationName,
        Optional<String> dataPath,
        Optional<String> idempotencyHeader
    ) {
        public OperationSpec {
            if (stepId == null || stepId.isBlank()) {
                throw new IllegalArgumentException("stepId must not be blank");
            }
            if (operationId == null || operationId.isBlank()) {
                throw new IllegalArgumentException("operationId must not be blank");
            }
            Objects.requireNonNull(kind, "kind must not be null");
            if (inputType == null || inputType.isBlank()) {
                throw new IllegalArgumentException("inputType must not be blank");
            }
            if (outputType == null || outputType.isBlank()) {
                throw new IllegalArgumentException("outputType must not be blank");
            }
            document = Objects.requireNonNull(document, "document must not be null").filter(v -> !v.isBlank());
            operationName = Objects.requireNonNull(operationName, "operationName must not be null").filter(v -> !v.isBlank());
            dataPath = Objects.requireNonNull(dataPath, "dataPath must not be null").filter(v -> !v.isBlank());
            idempotencyHeader = Objects.requireNonNull(idempotencyHeader, "idempotencyHeader must not be null")
                .filter(v -> !v.isBlank());
        }
    }

    /** Empty per-operation configuration record required by TPF's native command contract. */
    public record OperationConfig() {
    }

    private static final ConnectorConfigSchema<Config> CONFIG_SCHEMA =
        ConnectorConfigSchema.record(Config.class, "graphql.provider", 1);
    private static final ConnectorConfigSchema<OperationConfig> OPERATION_CONFIG_SCHEMA =
        ConnectorConfigSchema.record(OperationConfig.class, "graphql.operation", 1);

    private final CanonicalTypeCatalogue catalogue;
    private final List<OperationSpec> specs;
    private final List<ConnectorOperation> operations;
    private final AtomicReference<Optional<ActiveBinding>> activeBinding = new AtomicReference<>(Optional.empty());

    public DevGraphQlConnector(CanonicalTypeCatalogue catalogue, List<OperationSpec> specs) {
        this.catalogue = Objects.requireNonNull(catalogue, "catalogue must not be null");
        this.specs = List.copyOf(Objects.requireNonNull(specs, "specs must not be null"));
        Map<String, List<OperationSpec>> grouped = new LinkedHashMap<>();
        for (OperationSpec spec : this.specs) {
            String key = spec.operationId() + "#" + spec.kind().value() + "#" + spec.majorVersion();
            grouped.computeIfAbsent(key, k -> new ArrayList<>()).add(spec);
        }
        List<ConnectorOperation> ops = new ArrayList<>(grouped.size());
        for (List<OperationSpec> group : grouped.values()) {
            ops.add(group.getFirst().kind() == ConnectorOperationKind.QUERY
                ? new GraphQlQueryOp(group)
                : new GraphQlMutationOp(group));
        }
        this.operations = List.copyOf(ops);
    }

    /** Creates an isolated provider instance sharing the compiled specs for a separate binding. */
    public DevGraphQlConnector copy() {
        return new DevGraphQlConnector(catalogue, specs);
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

    private CompletionStage<Connection> resolveConnection(ConnectorExecutionContext execCtx) {
        ActiveBinding binding = activeBinding.get().orElseThrow(() ->
            new IllegalStateException("graphql connector binding is not active"));
        ConnectionResolver resolver = binding.context().connectionResolver().orElseThrow(() ->
            new ConnectionResolutionException("No host ConnectionResolver configured for graphql"));
        return resolver.resolve(new ConnectionResolutionRequest<>(
            binding.config().connection(), Connection.class, execCtx));
    }

    private CallResult execute(
        Connection conn,
        OperationSpec spec,
        Set<String> outputFields,
        Optional<String> dataFieldType,
        JsonNode rawInput,
        Optional<String> dispatchIdentity
    ) {
        final JsonNode input;
        try {
            input = DevConnectorHttp.validateCanonical(catalogue, spec.inputType(), rawInput);
        } catch (RuntimeException invalid) {
            return CallResult.terminal("graphql-invalid-input: " + invalid.getMessage());
        }

        Optional<String> document = spec.document()
            .or(() -> optionalText(input, "query"))
            .or(() -> optionalText(input, "document"));
        if (document.isEmpty()) {
            return CallResult.terminal("graphql-missing-document");
        }

        ObjectNode requestJson = JSON.createObjectNode();
        requestJson.put("query", document.orElseThrow());
        spec.operationName()
            .or(() -> optionalText(input, "operationName"))
            .ifPresent(name -> requestJson.put("operationName", name));
        Optional<JsonNode> variables = resolveVariables(spec, input);
        variables.ifPresent(vars -> requestJson.set("variables", vars));

        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(conn.endpointUri())
            .timeout(conn.requestTimeout())
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(requestJson), StandardCharsets.UTF_8));
        conn.bearerToken().ifPresent(token -> reqBuilder.header("Authorization", "Bearer " + token));
        if (conn.apiKeyHeader().isPresent() && conn.apiKey().isPresent()) {
            reqBuilder.header(conn.apiKeyHeader().orElseThrow(), conn.apiKey().orElseThrow());
        }
        if (dispatchIdentity.isPresent() && spec.idempotencyHeader().isPresent()) {
            reqBuilder.header(
                spec.idempotencyHeader().orElseThrow(),
                dispatchIdentity.orElseThrow());
        }

        HttpResponse<byte[]> response;
        try {
            response = DevConnectorHttp.sendBounded(conn.httpClient(), reqBuilder.build(), conn.maxResponseBytes());
        } catch (HttpTimeoutException timeout) {
            return CallResult.ambiguous("graphql-timeout");
        } catch (IOException io) {
            if (DevConnectorHttp.findCause(io, DevConnectorHttp.ResponseTooLargeException.class).isPresent()) {
                return CallResult.terminal("graphql-response-too-large");
            }
            return CallResult.retryable("graphql-io-error");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return CallResult.retryable("graphql-interrupted");
        }

        int status = response.statusCode();
        if (status == 401 || status == 403) {
            return CallResult.authRequired("graphql-http-" + status);
        }
        if (status == 408 || status == 429 || status >= 500) {
            return CallResult.retryable("graphql-http-" + status);
        }
        if (status < 200 || status >= 300) {
            return CallResult.terminal("graphql-http-" + status);
        }

        JsonNode body;
        try {
            body = JSON.readTree(response.body());
        } catch (RuntimeException malformed) {
            return CallResult.terminal("graphql-malformed-response");
        }

        JsonNode errors = body.path("errors");
        if (errors.isArray() && !errors.isEmpty()) {
            String firstMessage = errors.path(0).path("message").asString("GraphQL execution error");
            return CallResult.terminal("graphql-error: " + firstMessage);
        }

        JsonNode data = body.path("data");
        if (data.isMissingNode() || data.isNull()) {
            return CallResult.terminal("graphql-missing-data");
        }

        JsonNode output = shapeOutput(spec, outputFields, dataFieldType, data, body);
        try {
            output = DevConnectorHttp.validateCanonical(catalogue, spec.outputType(), output);
        } catch (RuntimeException violation) {
            return CallResult.terminal("graphql-canonical-validation-failed: " + violation.getMessage());
        }
        return CallResult.ok(output);
    }

    private static Optional<JsonNode> resolveVariables(OperationSpec spec, JsonNode input) {
        if (!input.isObject()) {
            return Optional.empty();
        }
        if (input.has("variables") && !input.path("variables").isNull()) {
            JsonNode rawVars = input.path("variables");
            if (rawVars.isString()) {
                String text = rawVars.asString().trim();
                if (text.isEmpty()) {
                    return Optional.empty();
                }
                return Optional.of(JSON.readTree(text));
            }
            return Optional.of(rawVars);
        }
        // When a document is pinned in pipeline.yaml, treat the canonical input object as variables.
        if (spec.document().isPresent()) {
            return Optional.of(input);
        }
        return Optional.empty();
    }

    private static JsonNode shapeOutput(
        OperationSpec spec,
        Set<String> outputFields,
        Optional<String> dataFieldType,
        JsonNode data,
        JsonNode fullBody
    ) {
        if (spec.dataPath().isPresent()) {
            JsonNode current = data;
            for (String segment : spec.dataPath().orElseThrow().split("\\.")) {
                if (!segment.isBlank()) {
                    current = current.path(segment);
                }
            }
            return current;
        }
        if (outputFields.contains("data")) {
            ObjectNode envelope = JSON.createObjectNode();
            if ("string".equals(dataFieldType.orElse(""))) {
                envelope.put("data", JSON.writeValueAsString(data));
            } else {
                envelope.set("data", data);
            }
            if (outputFields.contains("errors")) {
                envelope.set("errors", fullBody.has("errors") ? fullBody.path("errors") : JSON.createArrayNode());
            }
            return envelope;
        }
        return data;
    }

    private static Optional<String> optionalText(JsonNode input, String field) {
        JsonNode node = input.path(field);
        if (node.isString()) {
            String value = node.asString().trim();
            return value.isEmpty() ? Optional.empty() : Optional.of(value);
        }
        return Optional.empty();
    }

    private enum Status {
        OK, AUTH_REQUIRED, RETRYABLE, AMBIGUOUS, TERMINAL
    }

    private record CallResult(Status status, Optional<JsonNode> payload, String code) {
        private static CallResult ok(JsonNode payload) {
            return new CallResult(Status.OK, Optional.of(payload), "");
        }
        private static CallResult authRequired(String code) {
            return new CallResult(Status.AUTH_REQUIRED, Optional.empty(), code);
        }
        private static CallResult retryable(String code) {
            return new CallResult(Status.RETRYABLE, Optional.empty(), code);
        }
        private static CallResult ambiguous(String code) {
            return new CallResult(Status.AMBIGUOUS, Optional.empty(), code);
        }
        private static CallResult terminal(String code) {
            return new CallResult(Status.TERMINAL, Optional.empty(), code);
        }
    }

    private record ActiveBinding(ConnectorRuntimeContext context, Config config) {
    }

    private record CompiledGraphQlSpec(
        OperationSpec spec,
        Set<String> outputFields,
        Optional<String> dataFieldType
    ) {
    }

    private Map<String, CompiledGraphQlSpec> compileGroup(List<OperationSpec> group) {
        Map<String, CompiledGraphQlSpec> map = new LinkedHashMap<>();
        for (OperationSpec spec : group) {
            map.put(spec.stepId(), new CompiledGraphQlSpec(
                spec,
                DevConnectorHttp.schemaProperties(catalogue, spec.outputType()),
                DevConnectorHttp.schemaPropertyType(catalogue, spec.outputType(), "data")));
        }
        return Map.copyOf(map);
    }

    private final class GraphQlQueryOp implements QueryOperation<JsonNode, ConnectorConfigurationDocument, JsonNode> {
        private final String operationId;
        private final int majorVersion;
        private final Map<String, CompiledGraphQlSpec> byStepId;
        private final CompiledGraphQlSpec fallback;

        private GraphQlQueryOp(List<OperationSpec> group) {
            OperationSpec first = group.getFirst();
            this.operationId = first.operationId();
            this.majorVersion = first.majorVersion();
            this.byStepId = compileGroup(group);
            this.fallback = byStepId.values().iterator().next();
        }

        @Override public String id() { return operationId; }
        @Override public int majorVersion() { return majorVersion; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.conservative(); }

        @Override
        public CompletionStage<QueryOutcome<JsonNode>> query(
            QueryInvocation<JsonNode, ConnectorConfigurationDocument, JsonNode> invocation
        ) {
            ActiveBinding binding = activeBinding.get().orElseThrow(() ->
                new IllegalStateException("graphql connector binding is not active"));
            CompiledGraphQlSpec compiled = invocation.executionContext().stepId()
                .map(byStepId::get)
                .orElse(fallback);
            return resolveConnection(invocation.executionContext()).thenApplyAsync(conn -> {
                CallResult result = execute(
                    conn, compiled.spec(), compiled.outputFields(), compiled.dataFieldType(),
                    invocation.input(), Optional.empty());
                return switch (result.status()) {
                    case OK -> new QueryOutcome.Found<>(result.payload().orElseThrow());
                    case AUTH_REQUIRED -> new QueryOutcome.AuthenticationRequired<>(result.code());
                    case RETRYABLE, AMBIGUOUS -> new QueryOutcome.TemporarilyUnavailable<>(result.code());
                    case TERMINAL -> new QueryOutcome.TerminalFailure<>(result.code());
                };
            }, binding.context().executor());
        }
    }

    private final class GraphQlMutationOp implements CommandOperation<JsonNode, OperationConfig, JsonNode> {
        private final String operationId;
        private final int majorVersion;
        private final Map<String, CompiledGraphQlSpec> byStepId;
        private final CompiledGraphQlSpec fallback;
        private final boolean hasIdempotency;

        private GraphQlMutationOp(List<OperationSpec> group) {
            OperationSpec first = group.getFirst();
            this.operationId = first.operationId();
            this.majorVersion = first.majorVersion();
            this.byStepId = compileGroup(group);
            this.fallback = byStepId.values().iterator().next();
            this.hasIdempotency = group.stream().allMatch(s -> s.idempotencyHeader().isPresent());
        }

        @Override public String id() { return operationId; }
        @Override public int majorVersion() { return majorVersion; }
        @Override public Optional<ConnectorConfigSchema<OperationConfig>> configurationSchema() {
            return Optional.of(OPERATION_CONFIG_SCHEMA);
        }

        @Override
        public CommandCapabilities capabilities() {
            return new CommandCapabilities(
                hasIdempotency,
                hasIdempotency,
                false,
                CommandExecutionPosture.UNSPECIFIED,
                CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED,
                false,
                Set.of());
        }

        @Override
        public CompletionStage<CommandOutcome<JsonNode>> dispatch(
            CommandInvocation<JsonNode, OperationConfig> invocation
        ) {
            ActiveBinding binding = activeBinding.get().orElseThrow(() ->
                new IllegalStateException("graphql connector binding is not active"));
            CompiledGraphQlSpec compiled = invocation.executionContext().stepId()
                .map(byStepId::get)
                .orElse(fallback);
            Optional<String> idemKey = invocation.dispatchIdentity()
                .map(CommandDispatchIdentity::providerIdempotencyKey);
            return resolveConnection(invocation.executionContext()).thenApplyAsync(conn -> {
                CallResult result = execute(
                    conn, compiled.spec(), compiled.outputFields(), compiled.dataFieldType(),
                    invocation.input(), idemKey);
                return switch (result.status()) {
                    case OK -> new CommandOutcome.Succeeded<>(
                        result.payload().orElseThrow(),
                        new CommandConfirmation(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, false),
                        List.of());
                    case AUTH_REQUIRED -> new CommandOutcome.UserActionRequired<>(
                        result.code(), "GraphQL authentication required", List.of());
                    case RETRYABLE -> new CommandOutcome.RetryableFailure<>(result.code(), List.of());
                    case AMBIGUOUS -> new CommandOutcome.Ambiguous<>(result.code(), List.of());
                    case TERMINAL -> new CommandOutcome.TerminalFailure<>(result.code(), List.of());
                };
            }, binding.context().executor());
        }
    }
}
