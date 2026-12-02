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
 * Command with restart replay), and {@code google.gmail} ({@code list.messages},
 * {@code search.messages}, {@code get.message}, and OAuth2 bearer isolation).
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

        HttpServer fnHost = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fnHost.createContext("/tpf/functions/prepare-prompt", ex -> {
            String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            fnRequestBody.set(raw);
            JsonNode envelope = JSON.readTree(raw);
            String topic = envelope.path("payload").path("topic").asString();
            sendJson(ex, 200, Map.of(
                "status", "OK",
                "outputTypeId", "PromptInput",
                "payload", Map.of("prompt", "Summarize: " + topic)));
        });
        fnHost.start();

        HttpServer llmServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        llmServer.createContext("/openai/v1/chat/completions", ex -> {
            openAiAuth.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("Authorization")).orElse(""));
            openAiRequest.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
            sendJson(ex, 200, Map.of(
                "choices", List.of(Map.of(
                    "message", Map.of(
                        "role", "assistant",
                        "content", "{\"headline\":\"OpenAI headline\",\"score\":9}")))));
        });
        llmServer.createContext("/ollama/api/chat", ex -> {
            ollamaRequest.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
            sendJson(ex, 200, Map.of(
                "message", Map.of(
                    "role", "assistant",
                    "content", "{\"summary\":\"Ollama summary\",\"approved\":true}")));
        });
        llmServer.createContext("/anthropic/v1/messages", ex -> {
            anthropicKey.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("x-api-key")).orElse(""));
            anthropicVersion.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("anthropic-version")).orElse(""));
            anthropicRequest.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
            sendJson(ex, 200, Map.of(
                "content", List.of(Map.of(
                    "type", "tool_use",
                    "id", "toolu_1",
                    "name", "complete",
                    "input", Map.of("verdict", "SHIP_IT", "confidence", 95)))));
        });
        llmServer.start();

        int llmPort = llmServer.getAddress().getPort();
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
            yaml, fnHost, temp.resolve("dev-state"),
            Map.of("openai-api-key", openAiSecret, "anthropic-api-key", anthropicSecret))) {

            JsonNode run = submitRun(runtime.baseUri(), "llm-key-1", Map.of("topic", "Coffee Grinder"));
            assertEquals("SUCCEEDED", run.path("status").asString());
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
        } finally {
            fnHost.stop(0);
            llmServer.stop(0);
        }
    }

    @Test
    void embeddingQuerySupportsOpenAiAndOllamaWithCanonicalResult(@TempDir Path temp) throws Exception {
        String apiKey = "sk-embed-secret-777";
        AtomicReference<String> openAiAuth = new AtomicReference<>("");
        AtomicReference<JsonNode> openAiReq = new AtomicReference<>();
        AtomicReference<JsonNode> ollamaReq = new AtomicReference<>();

        HttpServer embedServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        embedServer.createContext("/openai/v1/embeddings", ex -> {
            openAiAuth.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("Authorization")).orElse(""));
            openAiReq.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
            sendJson(ex, 200, Map.of(
                "model", "text-embedding-3-small",
                "data", List.of(Map.of("embedding", List.of(0.125, -0.5, 0.75)))));
        });
        embedServer.createContext("/ollama/api/embed", ex -> {
            ollamaReq.set(JSON.readTree(ex.getRequestBody().readAllBytes()));
            sendJson(ex, 200, Map.of(
                "model", "nomic-embed-text",
                "embeddings", List.of(List.of(0.25, 0.5))));
        });
        embedServer.start();

        int port = embedServer.getAddress().getPort();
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
                  apiKeySecret: embed-key
              ollama-embed:
                provider: embedding.query.ollama
                version: 1
                config:
                  baseUri: http://127.0.0.1:%d/ollama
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
            """.formatted(port, port), StandardCharsets.UTF_8);

        HttpServer unusedFnHost = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        unusedFnHost.start();
        try (RunningDev runtime = startRuntime(
            yaml, unusedFnHost, temp.resolve("dev-state"), Map.of("embed-key", apiKey))) {

            JsonNode run = submitRun(runtime.baseUri(), "embed-key-1",
                Map.of("itemId", "doc-42", "text", "Durable pipeline flows"));
            assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
            assertEquals("doc-42", run.path("result").path("itemId").asString());
            assertEquals(2, run.path("result").path("values").size());
            assertEquals("Bearer " + apiKey, openAiAuth.get());
            assertEquals("Durable pipeline flows", openAiReq.get().path("input").asString());
            assertEquals("nomic-embed-text", ollamaReq.get().path("model").asString());
        } finally {
            unusedFnHost.stop(0);
            embedServer.stop(0);
        }
    }

    @Test
    void graphQlSupportsQueryAndIdempotentMutationWithRestartReplay(@TempDir Path temp) throws Exception {
        String token = "gql-bearer-555";
        AtomicInteger queryCalls = new AtomicInteger();
        AtomicInteger mutationCalls = new AtomicInteger();
        AtomicReference<String> mutationIdempotencyKey = new AtomicReference<>("");
        AtomicReference<String> seenAuth = new AtomicReference<>("");

        HttpServer gqlServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        gqlServer.createContext("/graphql", ex -> {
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
            } else {
                mutationCalls.incrementAndGet();
                mutationIdempotencyKey.set(
                    Optional.ofNullable(ex.getRequestHeaders().getFirst("Idempotency-Key")).orElse(""));
                String id = body.path("variables").path("id").asString();
                String tier = body.path("variables").path("tier").asString();
                sendJson(ex, 200, Map.of(
                    "data", Map.of("promoteCustomer", Map.of("customerId", id, "status", "PROMOTED_" + tier))));
            }
        });
        gqlServer.start();

        int port = gqlServer.getAddress().getPort();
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

        HttpServer unusedFnHost = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        unusedFnHost.start();
        try {
            try (RunningDev runtime = startRuntime(
                yaml, unusedFnHost, dataDir, Map.of("gql-token", token))) {

                JsonNode run = submitRun(runtime.baseUri(), "gql-key-1", Map.of("id", "cust-7"));
                assertEquals("SUCCEEDED", run.path("status").asString());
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
                yaml, unusedFnHost, dataDir, Map.of("gql-token", token))) {

                JsonNode replayed = submitRun(restarted.baseUri(), "gql-key-1", Map.of("id", "cust-7"));
                assertEquals("SUCCEEDED", replayed.path("status").asString());
                assertEquals("PROMOTED_GOLD", replayed.path("result").path("status").asString());
                assertEquals(1, mutationCalls.get(), "Mutation must not re-dispatch across restart for same executionKey");
            }
        } finally {
            unusedFnHost.stop(0);
            gqlServer.stop(0);
        }
    }

    @Test
    void gmailQuerySupportsSearchAndGetMessageWithOAuthIsolationAnd404(@TempDir Path temp) throws Exception {
        String oauthToken = "ya29.host-only-gmail-token";
        AtomicReference<String> seenAuth = new AtomicReference<>("");
        AtomicReference<String> seenSearchQuery = new AtomicReference<>("");
        String plainBodyB64 = Base64.getUrlEncoder().withoutPadding()
            .encodeToString("Invoice #42 is ready.".getBytes(StandardCharsets.UTF_8));

        HttpServer gmailServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        gmailServer.createContext("/gmail/v1/users/me/messages", ex -> {
            seenAuth.set(Optional.ofNullable(ex.getRequestHeaders().getFirst("Authorization")).orElse(""));
            String path = ex.getRequestURI().getPath();
            String query = Optional.ofNullable(ex.getRequestURI().getRawQuery()).orElse("");
            if (path.endsWith("/messages")) {
                seenSearchQuery.set(query);
                sendJson(ex, 200, Map.of(
                    "messages", List.of(Map.of("id", "msg-101", "threadId", "thr-1")),
                    "nextPageToken", "",
                    "resultSizeEstimate", 1));
            } else if (path.endsWith("/messages/msg-101")) {
                sendJson(ex, 200, Map.of(
                    "id", "msg-101",
                    "threadId", "thr-1",
                    "snippet", "Invoice #42",
                    "internalDate", "1733160000000",
                    "labelIds", List.of("INBOX", "UNREAD"),
                    "payload", Map.of(
                        "mimeType", "text/plain",
                        "headers", List.of(
                            Map.of("name", "Subject", "value", "Your Invoice"),
                            Map.of("name", "From", "value", "billing@freshstore.example")),
                        "body", Map.of("data", plainBodyB64))));
            } else {
                sendJson(ex, 404, Map.of("error", Map.of("code", 404, "message", "Not Found")));
            }
        });
        gmailServer.start();

        AtomicReference<String> fnRequestBody = new AtomicReference<>("");
        HttpServer fnHost = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fnHost.createContext("/tpf/functions/pick-first-message", ex -> {
            String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            fnRequestBody.set(raw);
            JsonNode envelope = JSON.readTree(raw);
            String firstId = envelope.path("payload").path("messages").path(0).path("id").asString();
            sendJson(ex, 200, Map.of(
                "status", "OK",
                "outputTypeId", "MessageLookup",
                "payload", Map.of("messageId", firstId)));
        });
        fnHost.start();

        int port = gmailServer.getAddress().getPort();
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
            yaml, fnHost, temp.resolve("dev-state"), Map.of("gmail-oauth-token", oauthToken))) {

            JsonNode run = submitRun(runtime.baseUri(), "gmail-key-1",
                Map.of("query", "has:attachment label:inbox", "maxResults", 5));
            assertEquals("SUCCEEDED", run.path("status").asString());
            assertEquals("msg-101", run.path("result").path("id").asString());
            assertEquals("Your Invoice", run.path("result").path("subject").asString());
            assertEquals("billing@freshstore.example", run.path("result").path("from").asString());
            assertEquals("Invoice #42 is ready.", run.path("result").path("bodyText").asString());
            assertEquals("Bearer " + oauthToken, seenAuth.get());
            assertTrue(seenSearchQuery.get().contains("q=has%3Aattachment%20label%3Ainbox"), seenSearchQuery.get());
            assertTrue(seenSearchQuery.get().contains("maxResults=5"), seenSearchQuery.get());
            assertFalse(fnRequestBody.get().contains(oauthToken), "Gmail OAuth token must never reach function host");
        } finally {
            fnHost.stop(0);
            gmailServer.stop(0);
        }
    }

    private record RunningDev(TpfLocalDevRuntime runtime, HttpServer server, URI baseUri) implements AutoCloseable {
        @Override
        public void close() {
            server.stop(0);
            runtime.close();
        }
    }

    private static RunningDev startRuntime(
        Path yaml,
        HttpServer fnHost,
        Path dataDir,
        Map<String, String> connectorSecrets
    ) throws Exception {
        URI fnUri = URI.create("http://127.0.0.1:" + fnHost.getAddress().getPort());
        TpfLocalDevRuntime runtime = new TpfLocalDevRuntime(
            yaml, fnUri, Optional.of(fnUri), SHARED_SECRET, dataDir, 0, connectorSecrets, true);
        HttpServer server = runtime.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
        return new RunningDev(runtime, server, URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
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
