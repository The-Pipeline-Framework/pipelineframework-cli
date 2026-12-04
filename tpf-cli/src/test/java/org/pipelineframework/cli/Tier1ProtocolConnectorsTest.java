package org.pipelineframework.cli;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.TpfLocalDevRuntime;
import org.pipelineframework.config.pipeline.PipelineJson;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end verification of Tier-1 bundled protocol connectors in {@code tpf dev}:
 * {@code llm.query} (OpenAI, Ollama, and Anthropic structured-output protocols),
 * {@code embedding.query} (OpenAI and Ollama), {@code graphql} (Query and idempotent Mutation
 * Command with restart replay, operation-kind validation, invalid variables, and ambiguous 502
 * handling), and {@code google.gmail} ({@code search.messages}, {@code get.message} multipart
 * plain-text preference, 404 {@code NotFound}, and OAuth2 bearer isolation).
 */
class Tier1ProtocolConnectorsTest {

    private static final ObjectMapper JSON = PipelineJson.rebuild()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .enable(tools.jackson.core.StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
        .build();
    private static final String SHARED_SECRET = "tpf-tier1-protocol-secret";

    @Test
    void llmQuerySupportsOpenAiOllamaAndAnthropicWithSchemaAndCredentialIsolation(@TempDir Path temp) throws Exception {
        String openAiSecret = "sk-host-only-openai-999";
        String anthropicSecret = "sk-ant-host-only-888";

        AtomicReference<String> fnRequestBody = new AtomicReference<>("");
        AtomicReference<String> openAiAuth = new AtomicReference<>("");
        AtomicReference<JsonNode> openAiRequest = new AtomicReference<>();
        AtomicReference<JsonNode> ollamaRequest = new AtomicReference<>();
        AtomicReference<String> anthropicKey = new AtomicReference<>("");
        AtomicReference<String> anthropicVersion = new AtomicReference<>("");
        AtomicReference<JsonNode> anthropicRequest = new AtomicReference<>();

        try (TestHttpServer fnHost = TestHttpServer.start(Map.of(
                "/tpf/functions/prepare-prompt", ex -> {
                    String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    fnRequestBody.set(raw);
                    JsonNode envelope = JSON.readTree(raw);
                    String topic = envelope.path("payload").path("topic").asString();
                    sendJson(ex, 200, Map.of(
                        "status", "OK",
                        "outputTypeId", "PromptInput",
                        "payload", Map.of("prompt", "Summarize: " + topic)));
                }));
            TestHttpServer llmServer = TestHttpServer.start(Map.of(
                "/openai/v1/chat/completions", ex -> {
                    openAiAuth.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("Authorization")).orElse(""));
                    openAiRequest.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    sendJson(ex, 200, Map.of(
                        "choices", List.of(Map.of(
                            "message", Map.of(
                                "role", "assistant",
                                "content", "{\"headline\":\"OpenAI headline\",\"score\":9}")))));
                },
                "/ollama/api/chat", ex -> {
                    ollamaRequest.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    sendJson(ex, 200, Map.of(
                        "message", Map.of(
                            "role", "assistant",
                            "content", "{\"summary\":\"Ollama summary\",\"approved\":true}")));
                },
                "/anthropic/v1/messages", ex -> {
                    anthropicKey.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("x-api-key")).orElse(""));
                    anthropicVersion.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("anthropic-version")).orElse(""));
                    anthropicRequest.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    sendJson(ex, 200, Map.of(
                        "content", List.of(Map.of(
                            "type", "tool_use",
                            "id", "toolu_1",
                            "name", "complete",
                            "input", Map.of("verdict", "SHIP_IT", "confidence", 95)))));
                }))) {

            int llmPort = llmServer.port();
            Path yaml = temp.resolve("pipeline.yaml");
            Files.writeString(yaml, """
                version: 3
                appName: Tier1LlmSuite
                basePackage: org.example.llm
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  openai-llm:
                    provider: llm.query
                    version: 1
                    config:
                      protocol: openai
                      baseUri: http://127.0.0.1:%d/openai/v1
                      model: gpt-4.1-mini
                      apiKeySecret: openai-api-key
                      systemPrompt: Return concise JSON.
                  ollama-llm:
                    provider: llm.query
                    version: 1
                    config:
                      protocol: ollama
                      baseUri: http://127.0.0.1:%d/ollama
                      model: gemma4:12b
                  anthropic-llm:
                    provider: llm.query
                    version: 1
                    config:
                      protocol: anthropic
                      baseUri: http://127.0.0.1:%d/anthropic/v1
                      model: claude-sonnet-4-5
                      apiKeySecret: anthropic-api-key
                      maxTokens: 512
                types:
                  TopicRequest:
                    fields:
                      - {name: topic, type: string}
                  PromptInput:
                    fields:
                      - {name: prompt, type: string}
                  DraftHeadline:
                    fields:
                      - {name: headline, type: string}
                      - {name: score, type: int32}
                  ReviewedSummary:
                    fields:
                      - {name: summary, type: string}
                      - {name: approved, type: bool}
                  FinalDecision:
                    fields:
                      - {name: verdict, type: string}
                      - {name: confidence, type: int32}
                steps:
                  - name: Prepare Prompt
                    cardinality: ONE_TO_ONE
                    input: TopicRequest
                    output: PromptInput
                  - name: Draft With OpenAI
                    kind: query
                    using: openai-llm
                    operation: decide
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: PromptInput
                    output: DraftHeadline
                  - name: Review With Ollama
                    kind: query
                    using: ollama-llm
                    operation: decide
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: DraftHeadline
                    output: ReviewedSummary
                  - name: Judge With Anthropic
                    kind: query
                    using: anthropic-llm
                    operation: decide
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: ReviewedSummary
                    output: FinalDecision
                """.formatted(llmPort, llmPort, llmPort), StandardCharsets.UTF_8);

            try (RunningDev runtime = startRuntime(
                yaml, fnHost.server(), temp.resolve("dev-state"), 0,
                Map.of("openai-api-key", openAiSecret, "anthropic-api-key", anthropicSecret))) {

                JsonNode run = submitRun(runtime.baseUri(), "llm-key-1", Map.of("topic", "Coffee Grinder"));
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals("SHIP_IT", run.path("result").path("verdict").asString());
                assertEquals(95, run.path("result").path("confidence").asInt());

                // Verify credential isolation: foreign function never saw either API key
                assertFalse(fnRequestBody.get().contains(openAiSecret), "OpenAI key must never reach function host");
                assertFalse(fnRequestBody.get().contains(anthropicSecret), "Anthropic key must never reach function host");

                // Verify OpenAI wire format + JSON schema structured output
                assertEquals("Bearer " + openAiSecret, openAiAuth.get());
                assertEquals("gpt-4.1-mini", openAiRequest.get().path("model").asString());
                assertEquals("json_schema", openAiRequest.get().path("response_format").path("type").asString());
                assertEquals("DraftHeadline", openAiRequest.get().path("response_format").path("json_schema").path("name").asString());
                assertTrue(openAiRequest.get().path("response_format").path("json_schema").path("schema").path("properties").has("headline"));

                // Verify Ollama wire format + schema format field
                assertEquals("gemma4:12b", ollamaRequest.get().path("model").asString());
                assertFalse(ollamaRequest.get().path("stream").asBoolean());
                assertTrue(ollamaRequest.get().path("format").path("properties").has("approved"));

                // Verify Anthropic wire format + direct-completion complete tool
                assertEquals(anthropicSecret, anthropicKey.get());
                assertEquals("2023-06-01", anthropicVersion.get());
                assertEquals("complete", anthropicRequest.get().path("tool_choice").path("name").asString());
                assertTrue(anthropicRequest.get().path("tools").path(0).path("input_schema").path("properties").has("verdict"));
            }
        }
    }

    @Test
    void embeddingQuerySupportsOpenAiOllamaDimensionsAndLegacyPromptEndpoint(@TempDir Path temp) throws Exception {
        String apiKey = "sk-embed-secret-777";
        AtomicReference<String> openAiAuth = new AtomicReference<>("");
        AtomicReference<JsonNode> openAiReq = new AtomicReference<>();
        AtomicReference<JsonNode> ollamaReq = new AtomicReference<>();
        AtomicReference<JsonNode> legacyOllamaReq = new AtomicReference<>();

        try (TestHttpServer unusedFnHost = TestHttpServer.start(Map.of());
            TestHttpServer embedServer = TestHttpServer.start(Map.of(
                "/openai/v1/embeddings", ex -> {
                    openAiAuth.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("Authorization")).orElse(""));
                    openAiReq.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    sendJson(ex, 200, Map.of(
                        "model", "text-embedding-3-small",
                        "data", List.of(Map.of("embedding", List.of(0.125, -0.5, 0.75)))));
                },
                "/ollama/api/embed", ex -> {
                    ollamaReq.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    sendJson(ex, 200, Map.of(
                        "model", "nomic-embed-text",
                        "embeddings", List.of(List.of(0.25, 0.5))));
                },
                "/legacy/api/embeddings", ex -> {
                    legacyOllamaReq.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    sendJson(ex, 200, Map.of(
                        "embedding", List.of(0.5, 0.75)));
                }))) {

            int port = embedServer.port();
            Path yaml = temp.resolve("pipeline.yaml");
            Files.writeString(yaml, """
                version: 3
                appName: Tier1EmbeddingSuite
                basePackage: org.example.embed
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  openai-embed:
                    provider: embedding.query
                    version: 1
                    config:
                      protocol: openai
                      baseUri: http://127.0.0.1:%d/openai/v1
                      model: text-embedding-3-small
                      dimensions: 3
                      apiKeySecret: embed-key
                  ollama-embed:
                    provider: embedding.query.ollama
                    version: 1
                    config:
                      baseUri: http://127.0.0.1:%d/ollama
                      model: nomic-embed-text
                      dimensions: 2
                  legacy-ollama-embed:
                    provider: embedding.query.ollama
                    version: 1
                    config:
                      baseUri: http://127.0.0.1:%d/legacy/api/embeddings
                      model: nomic-embed-text
                types:
                  EmbeddingInput:
                    fields:
                      - {name: itemId, type: string}
                      - {name: text, type: string}
                  EmbeddingOut:
                    fields:
                      - {name: itemId, type: string}
                      - {name: text, type: string}
                      - {name: values, repeated: float64}
                      - {name: dimensions, type: int32}
                  SecondEmbeddingOut:
                    fields:
                      - {name: itemId, type: string}
                      - {name: text, type: string}
                      - {name: values, repeated: float64}
                steps:
                  - name: Embed OpenAI
                    kind: query
                    using: openai-embed
                    operation: embed
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: EmbeddingInput
                    output: EmbeddingOut
                  - name: Embed Ollama
                    kind: query
                    using: ollama-embed
                    operation: embed
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: EmbeddingOut
                    output: SecondEmbeddingOut
                  - name: Embed Legacy Ollama
                    kind: query
                    using: legacy-ollama-embed
                    operation: embed
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: SecondEmbeddingOut
                    output: SecondEmbeddingOut
                """.formatted(port, port, port), StandardCharsets.UTF_8);

            try (RunningDev runtime = startRuntime(
                yaml, unusedFnHost.server(), temp.resolve("dev-state"), 0, Map.of("embed-key", apiKey))) {

                JsonNode run = submitRun(runtime.baseUri(), "embed-key-1",
                    Map.of("itemId", "doc-42", "text", "Durable pipeline flows"));
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals("doc-42", run.path("result").path("itemId").asString());
                assertEquals(2, run.path("result").path("values").size());
                assertEquals("Bearer " + apiKey, openAiAuth.get());
                assertEquals(3, openAiReq.get().path("dimensions").asInt());
                assertEquals("Durable pipeline flows", openAiReq.get().path("input").asString());
                assertEquals("nomic-embed-text", ollamaReq.get().path("model").asString());
                assertEquals(2, ollamaReq.get().path("dimensions").asInt());
                assertEquals("Durable pipeline flows", legacyOllamaReq.get().path("prompt").asString());
                assertTrue(legacyOllamaReq.get().path("input").isMissingNode());
            }
        }
    }

    @Test
    void graphQlSupportsQueryMutationReplayValidationAndAmbiguous502(@TempDir Path temp) throws Exception {
        String token = "gql-bearer-555";
        AtomicInteger queryCalls = new AtomicInteger();
        AtomicInteger mutationCalls = new AtomicInteger();
        AtomicInteger unsafeMutationCalls = new AtomicInteger();
        AtomicReference<String> mutationIdempotencyKey = new AtomicReference<>("");
        AtomicReference<String> seenAuth = new AtomicReference<>("");

        try (TestHttpServer unusedFnHost = TestHttpServer.start(Map.of());
            TestHttpServer gqlServer = TestHttpServer.start(Map.of(
                "/graphql", ex -> {
                    seenAuth.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("Authorization")).orElse(""));
                    JsonNode body = JSON.readTree(ex.getRequestBody().readAllBytes());
                    String opName = body.path("operationName").asString("");
                    if ("GetCustomer".equals(opName)) {
                        queryCalls.incrementAndGet();
                        String id = body.path("variables").path("id").asString();
                        if ("err".equals(id)) {
                            sendJson(ex, 200, Map.of("errors", List.of(Map.of("message", "Customer locked"))));
                            return;
                        }
                        sendJson(ex, 200, Map.of(
                            "data", Map.of("customer", Map.of("id", id, "tier", "GOLD"))));
                    } else if ("UnsafeMutation".equals(opName)) {
                        unsafeMutationCalls.incrementAndGet();
                        sendJson(ex, 502, Map.of("error", "bad gateway"));
                    } else {
                        mutationCalls.incrementAndGet();
                        mutationIdempotencyKey.set(
                            Optional.ofNullable(ex.getRequestHeaders().getFirst("Idempotency-Key")).orElse(""));
                        String id = body.path("variables").path("id").asString();
                        String tier = body.path("variables").path("tier").asString();
                        sendJson(ex, 200, Map.of(
                            "data", Map.of("promoteCustomer", Map.of("customerId", id, "status", "PROMOTED_" + tier))));
                    }
                }))) {

            int port = gqlServer.port();
            Path dataDir = temp.resolve("dev-state");
            Path yaml = temp.resolve("pipeline.yaml");
            Files.writeString(yaml, """
                version: 3
                appName: Tier1GraphQlSuite
                basePackage: org.example.gql
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  crm-gql:
                    provider: graphql
                    version: 1
                    config:
                      endpointUri: http://127.0.0.1:%d/graphql
                      bearerTokenSecret: gql-token
                      operations:
                        execute.query:
                          operationName: GetCustomer
                          document: "query GetCustomer($id: ID!) { customer(id: $id) { id tier } }"
                          dataPath: customer
                        execute.mutation:
                          operationName: PromoteCustomer
                          document: "mutation PromoteCustomer($id: ID!, $tier: String!) { promoteCustomer(id: $id, tier: $tier) { customerId status } }"
                          dataPath: promoteCustomer
                          idempotencyHeader: Idempotency-Key
                types:
                  CustomerLookup:
                    fields:
                      - {name: id, type: string}
                  CustomerProfile:
                    fields:
                      - {name: id, type: string}
                      - {name: tier, type: string}
                  PromotionReceipt:
                    fields:
                      - {name: customerId, type: string}
                      - {name: status, type: string}
                steps:
                  - name: Load Customer
                    kind: query
                    using: crm-gql
                    operation: execute.query
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: CustomerLookup
                    output: CustomerProfile
                  - name: Promote Customer
                    kind: command
                    using: crm-gql
                    operation: execute.mutation
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: CustomerProfile
                    output: PromotionReceipt
                """.formatted(port), StandardCharsets.UTF_8);

            try (RunningDev runtime = startRuntime(
                yaml, unusedFnHost.server(), dataDir, 0, Map.of("gql-token", token))) {

                JsonNode run = submitRun(runtime.baseUri(), "gql-key-1", Map.of("id", "cust-7"));
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals("cust-7", run.path("result").path("customerId").asString());
                assertEquals("PROMOTED_GOLD", run.path("result").path("status").asString());
                assertEquals("Bearer " + token, seenAuth.get());
                assertFalse(mutationIdempotencyKey.get().isBlank(), "Idempotency-Key must be forwarded on mutation");
                assertEquals(1, queryCalls.get());
                assertEquals(1, mutationCalls.get());

                // GraphQL errors[] must fail the execution cleanly
                JsonNode failed = submitRun(runtime.baseUri(), "gql-key-err", Map.of("id", "err"));
                assertEquals("FAILED", failed.path("status").asString());
            }

            // Restart runtime against the same dev-state dir and replay duplicate execution key
            try (RunningDev restarted = startRuntime(
                yaml, unusedFnHost.server(), dataDir, 0, Map.of("gql-token", token))) {

                JsonNode replayed = submitRun(restarted.baseUri(), "gql-key-1", Map.of("id", "cust-7"));
                assertEquals("SUCCEEDED", replayed.path("status").asString(), replayed.toString());
                assertEquals("PROMOTED_GOLD", replayed.path("result").path("status").asString());
                assertEquals(1, mutationCalls.get(), "Mutation must not re-dispatch across restart for same executionKey");
            }

            // Verify mutation rejected on query step & invalid variables fail cleanly as terminal
            Path dynamicYaml = temp.resolve("dynamic-gql.yaml");
            Files.writeString(dynamicYaml, """
                version: 3
                appName: Tier1GraphQlGuardSuite
                basePackage: org.example.gqlguard
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  dyn-gql:
                    provider: graphql
                    version: 1
                    config:
                      endpointUri: http://127.0.0.1:%d/graphql
                types:
                  DynamicQuery:
                    fields:
                      - {name: query, type: string}
                      - {name: variables, type: string}
                  DynamicResult:
                    fields:
                      - {name: data, type: string}
                steps:
                  - name: Run Dynamic Query
                    kind: query
                    using: dyn-gql
                    operation: execute.query
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: DynamicQuery
                    output: DynamicResult
                """.formatted(port), StandardCharsets.UTF_8);

            try (RunningDev guardRuntime = startRuntime(
                dynamicYaml, unusedFnHost.server(), temp.resolve("dev-state-guard"), 0, Map.of())) {

                int callsBefore = queryCalls.get() + mutationCalls.get();
                JsonNode mismatch = submitRun(guardRuntime.baseUri(), "gql-mismatch-1",
                    Map.of("query", "mutation Hack { promoteCustomer { status } }", "variables", "{}"));
                assertEquals("FAILED", mismatch.path("status").asString(), mismatch.toString());
                assertEquals(callsBefore, queryCalls.get() + mutationCalls.get(),
                    "Mutation on a query step must be rejected before sending HTTP");

                JsonNode badVars = submitRun(guardRuntime.baseUri(), "gql-badvars-1",
                    Map.of("query", "query Ok { customer { id } }", "variables", "{not-json"));
                assertEquals("FAILED", badVars.path("status").asString(), badVars.toString());
                assertTrue(badVars.path("errorMessage").asString("").contains("graphql-invalid-variables"),
                    badVars.toString());
            }

            // Verify 502 on a mutation WITHOUT idempotency header is NOT retried even with maxRetries=2
            Path unsafeYaml = temp.resolve("unsafe-gql.yaml");
            Files.writeString(unsafeYaml, """
                version: 3
                appName: Tier1GraphQlUnsafeSuite
                basePackage: org.example.gqlunsafe
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  unsafe-gql:
                    provider: graphql
                    version: 1
                    config:
                      endpointUri: http://127.0.0.1:%d/graphql
                      operations:
                        execute.mutation:
                          operationName: UnsafeMutation
                          document: "mutation UnsafeMutation($id: ID!) { doWrite(id: $id) { ok } }"
                          dataPath: doWrite
                types:
                  WriteReq:
                    fields:
                      - {name: id, type: string}
                  WriteResp:
                    fields:
                      - {name: ok, type: bool}
                steps:
                  - name: Unsafe Write
                    kind: command
                    using: unsafe-gql
                    operation: execute.mutation
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: WriteReq
                    output: WriteResp
                """.formatted(port), StandardCharsets.UTF_8);

            try (RunningDev unsafeRuntime = startRuntime(
                unsafeYaml, unusedFnHost.server(), temp.resolve("dev-state-unsafe"), 2, Map.of())) {

                JsonNode failed502 = submitRun(unsafeRuntime.baseUri(), "gql-502-1", Map.of("id", "w-1"));
                assertEquals("FAILED", failed502.path("status").asString(), failed502.toString());
                assertEquals(1, unsafeMutationCalls.get(),
                    "502 without idempotency header must be treated as ambiguous, not retried");
            }
        }
    }

    @Test
    void gmailQuerySupportsSearchMultipartPlainTextGetOAuthIsolationAnd404(@TempDir Path temp) throws Exception {
        String oauthToken = "ya29.host-only-gmail-token";
        AtomicReference<String> seenAuth = new AtomicReference<>("");
        AtomicReference<String> seenSearchQuery = new AtomicReference<>("");
        String htmlBodyB64 = Base64.getUrlEncoder().withoutPadding()
            .encodeToString("<p>HTML version</p>".getBytes(StandardCharsets.UTF_8));
        String plainBodyB64 = Base64.getUrlEncoder().withoutPadding()
            .encodeToString("Invoice #42 is ready.".getBytes(StandardCharsets.UTF_8));

        try (TestHttpServer gmailServer = TestHttpServer.start(Map.of(
                "/gmail/v1/users/me/messages", ex -> {
                    seenAuth.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("Authorization")).orElse(""));
                    String path = ex.getRequestURI().getPath();
                    String query = Optional.ofNullable(ex.getRequestURI().getRawQuery()).orElse("");
                    if (path.endsWith("/messages")) {
                        seenSearchQuery.set(query);
                        String id = query.contains("missing") ? "msg-missing" : "msg-101";
                        sendJson(ex, 200, Map.of(
                            "messages", List.of(Map.of("id", id, "threadId", "thr-1")),
                            "nextPageToken", "",
                            "resultSizeEstimate", 1));
                    } else if (path.endsWith("/messages/msg-101")) {
                        // Put text/html BEFORE text/plain to prove plain text is preferred across siblings
                        sendJson(ex, 200, Map.of(
                            "id", "msg-101",
                            "threadId", "thr-1",
                            "snippet", "Invoice #42",
                            "internalDate", "1733160000000",
                            "labelIds", List.of("INBOX", "UNREAD"),
                            "payload", Map.of(
                                "mimeType", "multipart/alternative",
                                "headers", List.of(
                                    Map.of("name", "Subject", "value", "Your Invoice"),
                                    Map.of("name", "From", "value", "billing@freshstore.example")),
                                "parts", List.of(
                                    Map.of("mimeType", "text/html", "body", Map.of("data", htmlBodyB64)),
                                    Map.of("mimeType", "text/plain", "body", Map.of("data", plainBodyB64))))));
                    } else {
                        sendJson(ex, 404, Map.of("error", Map.of("code", 404, "message", "Not Found")));
                    }
                }));
            TestHttpServer fnHost = TestHttpServer.start(Map.of(
                "/tpf/functions/pick-first-message", ex -> {
                    String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    JsonNode envelope = JSON.readTree(raw);
                    assertFalse(raw.contains(oauthToken), "Gmail OAuth token must never reach function host");
                    String firstId = envelope.path("payload").path("messages").path(0).path("id").asString();
                    sendJson(ex, 200, Map.of(
                        "status", "OK",
                        "outputTypeId", "MessageLookup",
                        "payload", Map.of("messageId", firstId)));
                }))) {

            int port = gmailServer.port();
            Path yaml = temp.resolve("pipeline.yaml");
            Files.writeString(yaml, """
                version: 3
                appName: Tier1GmailSuite
                basePackage: org.example.gmail
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  inbox:
                    provider: google.gmail
                    version: 1
                    config:
                      baseUri: http://127.0.0.1:%d/gmail/v1
                      bearerTokenSecret: gmail-oauth-token
                types:
                  SearchRequest:
                    fields:
                      - {name: query, type: string}
                      - {name: maxResults, type: int32}
                  MessageRef:
                    fields:
                      - {name: id, type: string}
                      - {name: threadId, type: string}
                  MessagePage:
                    fields:
                      - {name: messages, repeated: MessageRef}
                      - {name: nextPageToken, type: string}
                      - {name: resultSizeEstimate, type: int64}
                  MessageLookup:
                    fields:
                      - {name: messageId, type: string}
                  MessageSummary:
                    fields:
                      - {name: id, type: string}
                      - {name: subject, type: string}
                      - {name: from, type: string}
                      - {name: bodyText, type: string}
                steps:
                  - name: Search Inbox
                    kind: query
                    using: inbox
                    operation: search.messages
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: SearchRequest
                    output: MessagePage
                  - name: Pick First Message
                    cardinality: ONE_TO_ONE
                    input: MessagePage
                    output: MessageLookup
                  - name: Load Message
                    kind: query
                    using: inbox
                    operation: get.message
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: MessageLookup
                    output: MessageSummary
                """.formatted(port), StandardCharsets.UTF_8);

            try (RunningDev runtime = startRuntime(
                yaml, fnHost.server(), temp.resolve("dev-state"), 0, Map.of("gmail-oauth-token", oauthToken))) {

                JsonNode run = submitRun(runtime.baseUri(), "gmail-key-1",
                    Map.of("query", "has:attachment label:inbox", "maxResults", 5));
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals("msg-101", run.path("result").path("id").asString());
                assertEquals("Your Invoice", run.path("result").path("subject").asString());
                assertEquals("billing@freshstore.example", run.path("result").path("from").asString());
                assertEquals("Invoice #42 is ready.", run.path("result").path("bodyText").asString());
                assertEquals("Bearer " + oauthToken, seenAuth.get());
                assertTrue(seenSearchQuery.get().contains("q=has%3Aattachment%20label%3Ainbox"), seenSearchQuery.get());
                assertTrue(seenSearchQuery.get().contains("maxResults=5"), seenSearchQuery.get());

                // Separate case: absent message ID returns HTTP 404 -> caller-visible NotFound outcome
                JsonNode notFound = submitRun(runtime.baseUri(), "gmail-key-404",
                    Map.of("query", "missing", "maxResults", 1));
                assertEquals("FAILED", notFound.path("status").asString(), notFound.toString());
                assertTrue(notFound.path("errorMessage").asString("").contains("gmail-message-not-found"),
                    "Expected caller-visible NotFound error code, got: " + notFound);
            }
        }
    }

    @Test
    void llmQueryCarryFieldsExcludesTrustedFieldsFromSchemaAndOverwritesForgery(@TempDir Path temp) throws Exception {
        AtomicReference<JsonNode> llmReq = new AtomicReference<>();
        try (TestHttpServer unusedFnHost = TestHttpServer.start(Map.of());
            TestHttpServer llmServer = TestHttpServer.start(Map.of(
                "/v1/chat/completions", ex -> {
                    llmReq.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    // Model attempts to forge the trusted 'prepared' field; engine must overwrite it.
                    sendJson(ex, 200, Map.of(
                        "choices", List.of(Map.of(
                            "message", Map.of(
                                "role", "assistant",
                                "content", "{\"prepared\":{\"jobId\":\"FORGED\"},\"tagline\":\"Crisp grind\"}")))));
                }))) {

            Path yaml = temp.resolve("carry.yaml");
            Files.writeString(yaml, """
                version: 3
                appName: CarryFieldSuite
                basePackage: org.example.carry
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  script-llm:
                    provider: llm.query
                    version: 1
                    config:
                      protocol: openai
                      baseUri: http://127.0.0.1:%d/v1
                      model: gpt-4.1-mini
                      promptPath: product
                      carryFields:
                        prepared: "."
                types:
                  Product:
                    fields:
                      - {name: title, type: string}
                  Prepared:
                    fields:
                      - {name: jobId, type: string}
                      - {name: product, type: Product}
                  Scripted:
                    fields:
                      - {name: prepared, type: Prepared}
                      - {name: tagline, type: string}
                steps:
                  - name: Write Tagline
                    kind: query
                    using: script-llm
                    operation: decide
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: Prepared
                    output: Scripted
                """.formatted(llmServer.port()), StandardCharsets.UTF_8);

            try (RunningDev runtime = startRuntime(
                yaml, unusedFnHost.server(), temp.resolve("dev-state"), 0, Map.of())) {

                JsonNode run = submitRun(runtime.baseUri(), "carry-key-1",
                    Map.of("jobId", "trusted-job-42", "product", Map.of("title", "Burr Grinder")));
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals("Crisp grind", run.path("result").path("tagline").asString());
                assertEquals("trusted-job-42", run.path("result").path("prepared").path("jobId").asString());
                assertEquals("Burr Grinder", run.path("result").path("prepared").path("product").path("title").asString());

                // Schema sent to LLM must exclude 'prepared' and include only 'tagline'
                JsonNode schemaProps = llmReq.get().path("response_format").path("json_schema").path("schema").path("properties");
                assertFalse(schemaProps.has("prepared"), "Trusted carryField must be excluded from model schema");
                assertTrue(schemaProps.has("tagline"));
                // User prompt must contain only the projected promptPath ('product'), not 'jobId'
                String userMsg = llmReq.get().path("messages").path(0).path("content").asString();
                assertTrue(userMsg.contains("Burr Grinder"), userMsg);
                assertFalse(userMsg.contains("trusted-job-42"), userMsg);
            }
        }
    }

    @Test
    void llmQueryRejectsTrailingEmptyPromptPathSegmentsAndHonorsEmptyOperationCarryFieldsOverride(@TempDir Path temp) throws Exception {
        AtomicReference<JsonNode> llmReq = new AtomicReference<>();
        try (TestHttpServer unusedFnHost = TestHttpServer.start(Map.of());
            TestHttpServer llmServer = TestHttpServer.start(Map.of(
                "/v1/chat/completions", ex -> {
                    llmReq.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
                    sendJson(ex, 200, Map.of(
                        "choices", List.of(Map.of(
                            "message", Map.of(
                                "role", "assistant",
                                "content", "{\"tagline\":\"Fresh roast\"}")))));
                }))) {

            // 1) Operation-level empty carryFields ({}) must override a non-empty binding carryFields.
            Path optOutYaml = temp.resolve("carry-opt-out.yaml");
            Files.writeString(optOutYaml, """
                version: 3
                appName: CarryOptOutSuite
                basePackage: org.example.carryoptout
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  script-llm:
                    provider: llm.query
                    version: 1
                    config:
                      protocol: openai
                      baseUri: http://127.0.0.1:%d/v1
                      model: gpt-4.1-mini
                      carryFields:
                        requestId: requestId
                      operations:
                        decide:
                          carryFields: {}
                types:
                  SimpleIn:
                    fields:
                      - {name: prompt, type: string}
                  SimpleOut:
                    fields:
                      - {name: tagline, type: string}
                steps:
                  - name: Write Tagline
                    kind: query
                    using: script-llm
                    operation: decide
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: SimpleIn
                    output: SimpleOut
                """.formatted(llmServer.port()), StandardCharsets.UTF_8);

            try (RunningDev runtime = startRuntime(
                optOutYaml, unusedFnHost.server(), temp.resolve("opt-out-state"), 0, Map.of())) {
                JsonNode run = submitRun(runtime.baseUri(), "carry-opt-out-1",
                    Map.of("prompt", "Write a coffee tagline"));
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals("Fresh roast", run.path("result").path("tagline").asString());
                JsonNode schemaProps = llmReq.get().path("response_format").path("json_schema").path("schema").path("properties");
                assertTrue(schemaProps.has("tagline"));
            }

            // 2) Trailing empty path segments (".." and "product.") must fail with llm-prompt-path-missing.
            for (String invalidPath : List.of("..", "product.")) {
                Path badPathYaml = temp.resolve("bad-path-" + invalidPath.replace('.', '_') + ".yaml");
                Files.writeString(badPathYaml, """
                    version: 3
                    appName: BadPromptPathSuite
                    basePackage: org.example.badpath
                    transport: LOCAL
                    platform: COMPUTE
                    connectors:
                      script-llm:
                        provider: llm.query
                        version: 1
                        config:
                          protocol: openai
                          baseUri: http://127.0.0.1:%d/v1
                          model: gpt-4.1-mini
                          promptPath: "%s"
                    types:
                      Product:
                        fields:
                          - {name: title, type: string}
                      Prepared:
                        fields:
                          - {name: jobId, type: string}
                          - {name: product, type: Product}
                      SimpleOut:
                        fields:
                          - {name: tagline, type: string}
                    steps:
                      - name: Write Tagline
                        kind: query
                        using: script-llm
                        operation: decide
                        operationVersion: 1
                        cardinality: ONE_TO_ONE
                        input: Prepared
                        output: SimpleOut
                    """.formatted(llmServer.port(), invalidPath), StandardCharsets.UTF_8);

                try (RunningDev runtime = startRuntime(
                    badPathYaml, unusedFnHost.server(), temp.resolve("bad-path-state-" + invalidPath.hashCode()), 0, Map.of())) {
                    JsonNode run = submitRun(runtime.baseUri(), "bad-path-key",
                        Map.of("jobId", "j1", "product", Map.of("title", "Burr Grinder")));
                    assertEquals("FAILED", run.path("status").asString(), "Expected failure for promptPath=" + invalidPath + ": " + run);
                    assertTrue(run.path("errorMessage").asString("").contains("llm-prompt-path-missing"),
                        "Expected llm-prompt-path-missing for promptPath=" + invalidPath + ", got: " + run);
                }
            }
        }
    }

    @Test
    void rejectsConflictingSharedConnectionSettingsAcrossBindings(@TempDir Path temp) throws Exception {
        Path yaml = temp.resolve("conflict.yaml");
        Files.writeString(yaml, """
            version: 3
            appName: ConflictCheck
            basePackage: org.example.conflict
            transport: LOCAL
            platform: COMPUTE
            connectors:
              llm-a:
                provider: llm.query
                version: 1
                config:
                  connection: shared-llm
                  protocol: anthropic
                  baseUri: http://127.0.0.1:9999/v1
                  model: claude-sonnet-4-5
                  timeoutMs: 10000
                  anthropicVersion: "2023-06-01"
              llm-b:
                provider: llm.query
                version: 1
                config:
                  connection: shared-llm
                  protocol: anthropic
                  baseUri: http://127.0.0.1:9999/v1
                  model: claude-sonnet-4-5
                  timeoutMs: 25000
                  anthropicVersion: "2023-06-01"
            types:
              In:
                fields:
                  - {name: prompt, type: string}
              Out:
                fields:
                  - {name: reply, type: string}
            steps:
              - name: First
                kind: query
                using: llm-a
                operation: decide
                operationVersion: 1
                cardinality: ONE_TO_ONE
                input: In
                output: Out
              - name: Second
                kind: query
                using: llm-b
                operation: decide
                operationVersion: 1
                cardinality: ONE_TO_ONE
                input: Out
                output: Out
            """, StandardCharsets.UTF_8);

        URI dummy = URI.create("http://127.0.0.1:1");
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () ->
            new TpfLocalDevRuntime(
                yaml, dummy, Optional.of(dummy), SHARED_SECRET, temp.resolve("state"), 0, Map.of(), true));
        assertTrue(err.getMessage().contains("Conflicting llm.query configuration"), err.getMessage());
    }

    private record TestHttpServer(HttpServer server) implements AutoCloseable {
        static TestHttpServer start(Map<String, HttpHandler> routes) throws IOException {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            try {
                for (Map.Entry<String, HttpHandler> entry : routes.entrySet()) {
                    server.createContext(entry.getKey(), entry.getValue());
                }
                server.start();
                return new TestHttpServer(server);
            } catch (Throwable failure) {
                server.stop(0);
                throw failure;
            }
        }

        int port() {
            return server.getAddress().getPort();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    private record RunningDev(TpfLocalDevRuntime runtime, HttpServer server, URI baseUri) implements AutoCloseable {
        @Override
        public void close() {
            try {
                server.stop(0);
            } finally {
                runtime.close();
            }
        }
    }

    private static RunningDev startRuntime(
        Path yaml,
        HttpServer fnHost,
        Path dataDir,
        int maxRetries,
        Map<String, String> connectorSecrets
    ) throws Exception {
        URI fnUri = URI.create("http://127.0.0.1:" + fnHost.getAddress().getPort());
        TpfLocalDevRuntime runtime = new TpfLocalDevRuntime(
            yaml, fnUri, Optional.of(fnUri), SHARED_SECRET, dataDir, maxRetries, connectorSecrets, true);
        try {
            HttpServer server = runtime.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
            return new RunningDev(runtime, server, URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
        } catch (Throwable failure) {
            runtime.close();
            throw failure;
        }
    }

    private static JsonNode submitRun(URI baseUri, String executionKey, Map<String, Object> payload) throws Exception {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        String body = JSON.writeValueAsString(Map.of(
            "tenantId", "default",
            "executionKey", executionKey,
            "payload", payload));
        HttpRequest req = HttpRequest.newBuilder(baseUri.resolve("/runs"))
            .timeout(Duration.ofSeconds(15))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
            .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertTrue(resp.statusCode() == 200 || resp.statusCode() == 500,
            "Unexpected HTTP status " + resp.statusCode() + ": " + resp.body());
        return JSON.readTree(resp.body());
    }

    private static void sendJson(com.sun.net.httpserver.HttpExchange ex, int status, Object payload) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(payload);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}
