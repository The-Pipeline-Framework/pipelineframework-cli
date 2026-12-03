package org.pipelineframework.connector.gmail;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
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
 * Tier-1 portable read-only Gmail Query Connector ({@code google.gmail} v1) bundled directly into
 * the native {@code tpf} CLI over class-free {@link JsonNode} boundaries.
 *
 * <p>Implements {@code list.messages}, {@code search.messages}, and {@code get.message} directly
 * over the Gmail REST API v1 using JDK {@link HttpClient} and host-owned OAuth2 bearer tokens from
 * {@link ConnectionResolver} (zero Google API client SDK / zero reflection / GraalVM Native Image
 * compatible).</p>
 */
public final class DevGmailQueryConnector implements ConnectorProvider<DevGmailQueryConnector.Config> {

    public static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("google.gmail");
    public static final URI DEFAULT_BASE_URI = URI.create("https://gmail.googleapis.com/gmail/v1");
    public static final String DEFAULT_USER_ID = "me";
    private static final ObjectMapper JSON = CanonicalTypeCatalogue.exactJsonMapper();

    /** Deployment configuration referencing a host-resolved Gmail OAuth2 connection. */
    public record Config(ConnectionRef connection) {
        public Config {
            Objects.requireNonNull(connection, "connection must not be null");
        }
    }

    /** Host-owned Gmail REST connection with OAuth2 bearer token (never exposed to foreign functions). */
    public record Connection(
        HttpClient httpClient,
        URI baseUri,
        String userId,
        Optional<String> bearerToken,
        Duration requestTimeout,
        int maxResponseBytes
    ) implements ResolvedConnection {
        public Connection {
            Objects.requireNonNull(httpClient, "httpClient must not be null");
            Objects.requireNonNull(baseUri, "baseUri must not be null");
            userId = (userId == null || userId.isBlank()) ? DEFAULT_USER_ID : userId.trim();
            bearerToken = Objects.requireNonNull(bearerToken, "bearerToken must not be null").filter(v -> !v.isBlank());
            Objects.requireNonNull(requestTimeout, "requestTimeout must not be null");
            if (requestTimeout.isNegative() || requestTimeout.isZero()) {
                throw new IllegalArgumentException("requestTimeout must be positive");
            }
            if (maxResponseBytes <= 0) {
                throw new IllegalArgumentException("maxResponseBytes must be positive");
            }
        }
    }

    /** Pinned Gmail Query operation specification derived from {@code pipeline.yaml}. */
    public record OperationSpec(
        String stepId,
        String operationId,
        int majorVersion,
        String inputType,
        String outputType,
        Optional<Integer> defaultMaxResults,
        Optional<String> defaultFormat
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
            defaultMaxResults = Objects.requireNonNull(defaultMaxResults, "defaultMaxResults must not be null");
            defaultFormat = Objects.requireNonNull(defaultFormat, "defaultFormat must not be null")
                .filter(v -> !v.isBlank());
        }
    }

    private static final ConnectorConfigSchema<Config> CONFIG_SCHEMA =
        ConnectorConfigSchema.record(Config.class, "google.gmail.provider", 1);

    private final CanonicalTypeCatalogue catalogue;
    private final List<OperationSpec> specs;
    private final List<ConnectorOperation> operations;
    private final AtomicReference<Optional<ActiveBinding>> activeBinding = new AtomicReference<>(Optional.empty());

    public DevGmailQueryConnector(CanonicalTypeCatalogue catalogue, List<OperationSpec> specs) {
        this.catalogue = Objects.requireNonNull(catalogue, "catalogue must not be null");
        this.specs = List.copyOf(Objects.requireNonNull(specs, "specs must not be null"));
        Map<String, List<OperationSpec>> grouped = new LinkedHashMap<>();
        for (OperationSpec spec : this.specs) {
            grouped.computeIfAbsent(spec.operationId() + "#" + spec.majorVersion(), k -> new ArrayList<>()).add(spec);
        }
        List<ConnectorOperation> ops = new ArrayList<>(grouped.size());
        for (List<OperationSpec> group : grouped.values()) {
            ops.add(new GmailOperation(group));
        }
        this.operations = List.copyOf(ops);
    }

    /** Creates an isolated provider instance sharing the compiled specs for a separate binding. */
    public DevGmailQueryConnector copy() {
        return new DevGmailQueryConnector(catalogue, specs);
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
            new ConnectionResolutionException("No host ConnectionResolver configured for google.gmail"));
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
            return new QueryOutcome.TerminalFailure<>("gmail-invalid-input: " + invalid.getMessage());
        }
        if (conn.bearerToken().isEmpty()) {
            return new QueryOutcome.AuthenticationRequired<>("gmail-missing-oauth-token");
        }

        String op = spec.operationId().trim().toLowerCase(Locale.ROOT);
        URI requestUri;
        boolean isGetMessage;
        try {
            switch (op) {
                case "list.messages" -> {
                    requestUri = buildListUri(conn, spec, input, false);
                    isGetMessage = false;
                }
                case "search.messages" -> {
                    requestUri = buildListUri(conn, spec, input, true);
                    isGetMessage = false;
                }
                case "get.message" -> {
                    requestUri = buildGetUri(conn, spec, input);
                    isGetMessage = true;
                }
                default -> {
                    return new QueryOutcome.TerminalFailure<>("gmail-unsupported-operation: " + spec.operationId());
                }
            }
        } catch (IllegalArgumentException badArg) {
            return new QueryOutcome.TerminalFailure<>("gmail-invalid-request: " + badArg.getMessage());
        }

        HttpRequest request = HttpRequest.newBuilder(requestUri)
            .timeout(conn.requestTimeout())
            .header("Accept", "application/json")
            .header("Authorization", "Bearer " + conn.bearerToken().orElseThrow())
            .GET()
            .build();

        HttpResponse<byte[]> response;
        try {
            response = DevConnectorHttp.sendBounded(conn.httpClient(), request, conn.maxResponseBytes());
        } catch (HttpTimeoutException timeout) {
            return new QueryOutcome.TemporarilyUnavailable<>("gmail-timeout");
        } catch (IOException io) {
            if (DevConnectorHttp.findCause(io, DevConnectorHttp.ResponseTooLargeException.class).isPresent()) {
                return new QueryOutcome.TerminalFailure<>("gmail-response-too-large");
            }
            return new QueryOutcome.TemporarilyUnavailable<>("gmail-io-error");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return new QueryOutcome.TemporarilyUnavailable<>("gmail-interrupted");
        }

        int status = response.statusCode();
        if (status == 401 || status == 403) {
            return new QueryOutcome.AuthenticationRequired<>("gmail-http-" + status);
        }
        if (status == 404 && isGetMessage) {
            return new QueryOutcome.NotFound<>("gmail-message-not-found");
        }
        if (status == 408 || status == 429 || status >= 500) {
            return new QueryOutcome.TemporarilyUnavailable<>("gmail-http-" + status);
        }
        if (status < 200 || status >= 300) {
            return new QueryOutcome.TerminalFailure<>("gmail-http-" + status);
        }

        JsonNode body;
        try {
            body = JSON.readTree(response.body());
        } catch (RuntimeException malformed) {
            return new QueryOutcome.TerminalFailure<>("gmail-malformed-response");
        }

        JsonNode output = isGetMessage
            ? projectMessage(body, outputFields)
            : projectMessagePage(body, outputFields);

        try {
            output = DevConnectorHttp.validateCanonical(catalogue, spec.outputType(), output);
        } catch (RuntimeException violation) {
            return new QueryOutcome.TerminalFailure<>("gmail-canonical-validation-failed: " + violation.getMessage());
        }
        return new QueryOutcome.Found<>(output);
    }

    private static URI buildListUri(Connection conn, OperationSpec spec, JsonNode input, boolean requireQuery) {
        String basePath = "users/" + DevConnectorHttp.urlEncode(conn.userId()) + "/messages";
        URI base = DevConnectorHttp.resolvePath(conn.baseUri(), basePath);
        List<String> params = new ArrayList<>();

        Optional<String> query = optionalText(input, "query").or(() -> optionalText(input, "q"));
        if (requireQuery && query.isEmpty()) {
            throw new IllegalArgumentException("search.messages requires a non-blank query");
        }
        query.ifPresent(q -> params.add("q=" + DevConnectorHttp.urlEncode(q)));

        Optional<Integer> maxResults = optionalPositiveInt(input, "maxResults").or(spec::defaultMaxResults);
        maxResults.ifPresent(max -> params.add("maxResults=" + max));

        optionalText(input, "pageToken").ifPresent(t -> params.add("pageToken=" + DevConnectorHttp.urlEncode(t)));
        JsonNode labelIds = input.path("labelIds");
        if (labelIds.isArray()) {
            for (JsonNode label : labelIds) {
                if (label.isString() && !label.asString().isBlank()) {
                    params.add("labelIds=" + DevConnectorHttp.urlEncode(label.asString().trim()));
                }
            }
        }
        if (input.path("includeSpamTrash").isBoolean() && input.path("includeSpamTrash").asBoolean()) {
            params.add("includeSpamTrash=true");
        }
        if (params.isEmpty()) {
            return base;
        }
        return URI.create(base + "?" + String.join("&", params));
    }

    private static URI buildGetUri(Connection conn, OperationSpec spec, JsonNode input) {
        String messageId = optionalText(input, "messageId")
            .or(() -> optionalText(input, "id"))
            .orElseThrow(() -> new IllegalArgumentException("get.message requires messageId"));
        if (messageId.contains("/") || messageId.contains("\\") || messageId.contains("..")
            || messageId.chars().anyMatch(Character::isWhitespace)) {
            throw new IllegalArgumentException("Invalid Gmail messageId");
        }
        String path = "users/" + DevConnectorHttp.urlEncode(conn.userId()) + "/messages/"
            + DevConnectorHttp.urlEncode(messageId);
        URI base = DevConnectorHttp.resolvePath(conn.baseUri(), path);
        String format = optionalText(input, "format")
            .or(spec::defaultFormat)
            .orElse("full");
        return URI.create(base + "?format=" + DevConnectorHttp.urlEncode(format));
    }

    private static ObjectNode projectMessagePage(JsonNode body, Set<String> outputFields) {
        ObjectNode page = JSON.createObjectNode();
        if (outputFields.isEmpty() || outputFields.contains("messages")) {
            ArrayNode messages = page.putArray("messages");
            JsonNode rawMessages = body.path("messages");
            if (rawMessages.isArray()) {
                for (JsonNode entry : rawMessages) {
                    ObjectNode ref = messages.addObject();
                    ref.put("id", entry.path("id").asString(""));
                    ref.put("threadId", entry.path("threadId").asString(""));
                }
            }
        }
        if (outputFields.isEmpty() || outputFields.contains("nextPageToken")) {
            page.put("nextPageToken", body.path("nextPageToken").asString(""));
        }
        if (outputFields.isEmpty() || outputFields.contains("resultSizeEstimate")) {
            page.put("resultSizeEstimate", body.path("resultSizeEstimate").asLong(0L));
        }
        return page;
    }

    private static ObjectNode projectMessage(JsonNode body, Set<String> outputFields) {
        ObjectNode msg = JSON.createObjectNode();
        if (outputFields.isEmpty() || outputFields.contains("id")) {
            msg.put("id", body.path("id").asString(""));
        }
        if (outputFields.isEmpty() || outputFields.contains("threadId")) {
            msg.put("threadId", body.path("threadId").asString(""));
        }
        if (outputFields.isEmpty() || outputFields.contains("snippet")) {
            msg.put("snippet", body.path("snippet").asString(""));
        }
        if (outputFields.isEmpty() || outputFields.contains("internalDate")) {
            msg.put("internalDate", body.path("internalDate").asString(""));
        }
        if (outputFields.isEmpty() || outputFields.contains("labelIds")) {
            ArrayNode labels = msg.putArray("labelIds");
            JsonNode rawLabels = body.path("labelIds");
            if (rawLabels.isArray()) {
                for (JsonNode label : rawLabels) {
                    if (label.isString()) {
                        labels.add(label.asString());
                    }
                }
            }
        }

        JsonNode rawHeaders = body.path("payload").path("headers");
        String subject = "";
        String from = "";
        String to = "";
        String date = "";
        ArrayNode headers = JSON.createArrayNode();
        if (rawHeaders.isArray()) {
            for (JsonNode header : rawHeaders) {
                String name = header.path("name").asString("");
                String value = header.path("value").asString("");
                if (!name.isEmpty()) {
                    ObjectNode h = headers.addObject();
                    h.put("name", name);
                    h.put("value", value);
                    switch (name.toLowerCase(Locale.ROOT)) {
                        case "subject" -> subject = value;
                        case "from" -> from = value;
                        case "to" -> to = value;
                        case "date" -> date = value;
                        default -> { }
                    }
                }
            }
        }
        if (outputFields.isEmpty() || outputFields.contains("headers")) {
            msg.set("headers", headers);
        }
        if (outputFields.contains("subject")) {
            msg.put("subject", subject);
        }
        if (outputFields.contains("from")) {
            msg.put("from", from);
        }
        if (outputFields.contains("to")) {
            msg.put("to", to);
        }
        if (outputFields.contains("date")) {
            msg.put("date", date);
        }
        if (outputFields.contains("bodyText")) {
            msg.put("bodyText", extractPlainTextBody(body.path("payload")));
        }
        return msg;
    }

    private static String extractPlainTextBody(JsonNode payload) {
        return findPlainTextBody(payload)
            .or(() -> findAnyBodyFallback(payload))
            .orElse("");
    }

    private static Optional<String> findPlainTextBody(JsonNode payload) {
        if (!payload.isObject()) {
            return Optional.empty();
        }
        String mimeType = payload.path("mimeType").asString("").toLowerCase(Locale.ROOT);
        String directData = payload.path("body").path("data").asString("");
        if (!directData.isBlank() && (mimeType.isEmpty() || mimeType.startsWith("text/plain"))) {
            String decoded = decodeBase64Url(directData);
            if (!decoded.isEmpty()) {
                return Optional.of(decoded);
            }
        }
        JsonNode parts = payload.path("parts");
        if (parts.isArray()) {
            for (JsonNode part : parts) {
                Optional<String> found = findPlainTextBody(part);
                if (found.isPresent()) {
                    return found;
                }
            }
        }
        return Optional.empty();
    }

    private static Optional<String> findAnyBodyFallback(JsonNode payload) {
        if (!payload.isObject()) {
            return Optional.empty();
        }
        String directData = payload.path("body").path("data").asString("");
        if (!directData.isBlank()) {
            String decoded = decodeBase64Url(directData);
            if (!decoded.isEmpty()) {
                return Optional.of(decoded);
            }
        }
        JsonNode parts = payload.path("parts");
        if (parts.isArray()) {
            for (JsonNode part : parts) {
                Optional<String> found = findAnyBodyFallback(part);
                if (found.isPresent()) {
                    return found;
                }
            }
        }
        return Optional.empty();
    }

    private static String decodeBase64Url(String encoded) {
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(encoded);
            return new String(decoded, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ignored) {
            return "";
        }
    }

    private static Optional<String> optionalText(JsonNode input, String field) {
        JsonNode node = input.path(field);
        if (node.isString()) {
            String value = node.asString().trim();
            return value.isEmpty() ? Optional.empty() : Optional.of(value);
        }
        return Optional.empty();
    }

    private static Optional<Integer> optionalPositiveInt(JsonNode input, String field) {
        JsonNode node = input.path(field);
        if (node.isNumber()) {
            int value = node.asInt();
            return value > 0 ? Optional.of(value) : Optional.empty();
        }
        return Optional.empty();
    }

    private record ActiveBinding(ConnectorRuntimeContext context, Config config) {
    }

    private record CompiledGmailSpec(OperationSpec spec, Set<String> outputFields) {
    }

    private final class GmailOperation implements QueryOperation<JsonNode, ConnectorConfigurationDocument, JsonNode> {
        private final String operationId;
        private final int majorVersion;
        private final Map<String, CompiledGmailSpec> byStepId;
        private final CompiledGmailSpec fallback;

        private GmailOperation(List<OperationSpec> group) {
            OperationSpec first = group.getFirst();
            this.operationId = first.operationId();
            this.majorVersion = first.majorVersion();
            Map<String, CompiledGmailSpec> map = new LinkedHashMap<>();
            for (OperationSpec spec : group) {
                map.put(spec.stepId(), new CompiledGmailSpec(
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
                new IllegalStateException("google.gmail connector binding is not active"));
            CompiledGmailSpec compiled = invocation.executionContext().stepId()
                .map(byStepId::get)
                .orElse(fallback);
            return resolveConnection(binding, invocation.executionContext()).thenApplyAsync(
                conn -> invoke(conn, compiled.spec(), compiled.outputFields(), invocation.input()),
                binding.context().executor());
        }
    }
}
