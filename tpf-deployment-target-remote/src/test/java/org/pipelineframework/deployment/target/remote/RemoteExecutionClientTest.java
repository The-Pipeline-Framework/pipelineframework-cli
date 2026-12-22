package org.pipelineframework.deployment.target.remote;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.pipelineframework.deployment.api.DeploymentException;
import org.pipelineframework.deployment.release.Credential;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

class RemoteExecutionClientTest {
    private static final ObjectMapper JSON = tools.jackson.databind.json.JsonMapper.builder().build();

    @Test
    void encodesCanonicalInputPollsPendingAdmissionAndDecodesResult() throws Exception {
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            3,
            "org.productset.app",
            "sha256:abc",
            "sha256:def",
            "FUNCTION",
            "REST",
            "app",
            false,
            "PIPELINE_RUNTIME",
            List.of(),
            new PipelineBundleCapabilities(false, List.of()),
            Map.of("ApplicationInput", Map.of("definitionFingerprint", "def-fp-123", "runtimeClass", "org.productset.app.ApplicationInput")),
            "cat-fp-456",
            null,
            List.of(),
            List.of(),
            List.of(),
            Map.of("inputCanonicalTypeId", "ApplicationInput", "outputCanonicalTypeId", "ApplicationResult", "schemaVersion", 1));

        byte[] envelope = RemoteExecutionClient.encodeCanonicalInput(
            contract, "{\"kind\":\"publication\",\"rawLines\":\"runtime\"}".getBytes(StandardCharsets.UTF_8));
        JsonNode envelopeNode = JSON.readTree(envelope);
        assertEquals(RemoteExecutionClient.CANONICAL_PAYLOAD_TYPE, envelopeNode.path("payloadTypeId").asString());
        assertEquals(RemoteExecutionClient.TYPED_JSON_ENCODING, envelopeNode.path("payloadEncoding").asString());
        JsonNode innerTyped = JSON.readTree(envelopeNode.path("payload").asString());
        assertEquals("ApplicationInput", innerTyped.path("canonicalTypeId").asString());
        assertEquals("def-fp-123", innerTyped.path("typeExpressionFingerprint").asString());
        assertEquals("cat-fp-456", innerTyped.path("catalogFingerprint").asString());
        assertEquals(RemoteExecutionClient.CANONICAL_JSON_ENCODING, innerTyped.path("encoding").asString());
        assertEquals(1, innerTyped.path("encodingVersion").asInt());

        AtomicInteger submitCalls = new AtomicInteger();
        AtomicInteger statusCalls = new AtomicInteger();
        AtomicReference<String> receivedKey = new AtomicReference<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        String base = "/api/v1/organizations/org_1/applications/allset/environments/staging/executions";
        server.createContext(base, exchange -> {
            String path = exchange.getRequestURI().getPath();
            assertEquals("Bearer exec-secret-token", exchange.getRequestHeaders().getFirst("Authorization"));
            assertEquals("deploymentId=dep_123", exchange.getRequestURI().getRawQuery());
            if ("POST".equals(exchange.getRequestMethod()) && path.equals(base)) {
                exchange.getRequestBody().readAllBytes();
                receivedKey.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
                int n = submitCalls.incrementAndGet();
                String resp = n == 1
                    ? "{\"status\":\"PENDING_ADMISSION\",\"clientKey\":\"smoke-key-1\",\"executionId\":null}"
                    : "{\"status\":\"ADMITTED\",\"clientKey\":\"smoke-key-1\",\"executionId\":\"exec-99\"}";
                byte[] bytes = resp.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(n == 1 ? 202 : 200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
                return;
            }
            if ("GET".equals(exchange.getRequestMethod()) && path.equals(base + "/exec-99/status")) {
                int n = statusCalls.incrementAndGet();
                String resp = n == 1 ? "{\"status\":\"RUNNING\"}" : "{\"status\":\"COMPLETED\"}";
                byte[] bytes = resp.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
                return;
            }
            if ("GET".equals(exchange.getRequestMethod()) && path.equals(base + "/exec-99/result")) {
                String decodedJson = "{\"signal\":\"green\",\"status\":\"OK\"}";
                String inner = JSON.writeValueAsString(Map.of(
                    "canonicalTypeId", "ApplicationResult",
                    "typeExpressionFingerprint", "out-fp",
                    "catalogFingerprint", "cat-fp-456",
                    "encoding", RemoteExecutionClient.CANONICAL_JSON_ENCODING,
                    "encodingVersion", 1,
                    "payload", Base64.getEncoder().encodeToString(decodedJson.getBytes(StandardCharsets.UTF_8))));
                String resp = JSON.writeValueAsString(Map.of(
                    "payloadTypeId", RemoteExecutionClient.CANONICAL_PAYLOAD_TYPE,
                    "payloadEncoding", RemoteExecutionClient.TYPED_JSON_ENCODING,
                    "payload", inner));
                byte[] bytes = resp.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();
        try {
            var config = new RemoteHttpTargetConfiguration(
                URI.create("http://127.0.0.1:" + port), "org_1", "allset", "staging", "MANAGED", "env:TPF_EXECUTE_TOKEN");
            var clock = Clock.fixed(Instant.parse("2026-12-22T12:00:00Z"), ZoneOffset.UTC);
            var client = new RemoteExecutionClient(
                config,
                ref -> Optional.of(new Credential.Bearer("exec-secret-token")),
                HttpClient.newHttpClient(),
                clock,
                delay -> {});

            var outcome = client.execute("dep_123", "smoke-key-1", envelope, true, Duration.ofSeconds(1), Duration.ofSeconds(30));

            assertEquals("dep_123", outcome.deploymentId());
            assertEquals("smoke-key-1", outcome.clientKey());
            assertEquals("smoke-key-1", receivedKey.get());
            assertEquals("exec-99", outcome.executionId());
            assertEquals("COMPLETED", outcome.status());
            assertEquals("green", outcome.decodedResult().path("signal").asString());
            assertEquals("OK", outcome.decodedResult().path("status").asString());
            assertEquals(2, submitCalls.get());
            assertEquals(2, statusCalls.get());

            // --no-wait returns immediately without polling status/result
            submitCalls.set(0);
            var noWait = client.execute("dep_123", "smoke-key-2", envelope, false, Duration.ofSeconds(1), Duration.ofSeconds(30));
            assertEquals("PENDING_ADMISSION", noWait.status());
            assertNull(noWait.decodedResult());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void surfacesSanitizedErrorDetailAndRedactsToken() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        String secret = "tpf_tok_super_secret_exec";
        server.createContext("/api/v1/organizations/org_1/applications/allset/environments/staging/executions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] body = ("Cloud permission is required for Bearer " + secret).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/plain");
            exchange.sendResponseHeaders(403, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        try {
            var config = new RemoteHttpTargetConfiguration(
                URI.create("http://127.0.0.1:" + port), "org_1", "allset", "staging", "MANAGED", "env:TPF_EXECUTE_TOKEN");
            var client = new RemoteExecutionClient(config, ref -> Optional.of(new Credential.Bearer(secret)));
            DeploymentException err = assertThrows(
                DeploymentException.class,
                () -> client.submit("dep_123", "k1", "{}".getBytes(StandardCharsets.UTF_8)));
            assertEquals(DeploymentException.FailureClass.AUTHENTICATION, err.failureClass());
            assertTrue(err.getMessage().contains("Cloud permission is required"), err.getMessage());
            assertFalse(err.getMessage().contains(secret), err.getMessage());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void preservesHighPrecisionDecimalsAndEnforcesPollingDeadlineStrictly() throws Exception {
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            3, "org.example.ledger", "sha256:abc", "sha256:def", "FUNCTION", "REST", "app", false, "PIPELINE_RUNTIME",
            List.of(), new PipelineBundleCapabilities(false, List.of()),
            Map.of("LedgerInput", Map.of("definitionFingerprint", "def-fp-1", "runtimeClass", "org.example.LedgerInput")),
            "cat-fp-1", null, List.of(), List.of(), List.of(),
            Map.of("inputCanonicalTypeId", "LedgerInput", "outputCanonicalTypeId", "LedgerResult", "schemaVersion", 1));

        String exactDecimal = "100.500000000000000001";
        byte[] envelope = RemoteExecutionClient.encodeCanonicalInput(
            contract, ("{\"amount\":" + exactDecimal + "}").getBytes(StandardCharsets.UTF_8));
        JsonNode envelopeNode = JSON.readTree(envelope);
        JsonNode inner = JSON.readTree(envelopeNode.path("payload").asString());
        String encodedInner = new String(Base64.getDecoder().decode(inner.path("payload").asString()), StandardCharsets.UTF_8);
        assertTrue(encodedInner.contains(exactDecimal), "High-precision decimal must not be rounded: " + encodedInner);

        JsonNode decoded = RemoteExecutionClient.decodeCanonicalResult(envelopeNode);
        assertEquals(new java.math.BigDecimal(exactDecimal), decoded.path("amount").decimalValue());

        // Strict deadline check: after sleep advances clock to deadline, no second request is dispatched.
        AtomicInteger calls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/v1/organizations/org_1/applications/allset/environments/staging/executions", exchange -> {
            calls.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            byte[] resp = "{\"status\":\"PENDING_ADMISSION\",\"clientKey\":\"k-deadline\",\"executionId\":null}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, resp.length);
            exchange.getResponseBody().write(resp);
            exchange.close();
        });
        server.start();
        try {
            var now = new AtomicReference<>(Instant.parse("2026-12-22T12:00:00Z"));
            Clock advancingClock = new Clock() {
                @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
                @Override public Clock withZone(java.time.ZoneId zone) { return this; }
                @Override public Instant instant() { return now.get(); }
            };
            var config = new RemoteHttpTargetConfiguration(
                URI.create("http://127.0.0.1:" + port), "org_1", "allset", "staging", "MANAGED", "env:TPF_EXECUTE_TOKEN");
            var client = new RemoteExecutionClient(
                config,
                ref -> Optional.of(new Credential.Bearer("exec-tok")),
                HttpClient.newHttpClient(),
                advancingClock,
                delay -> now.set(now.get().plus(delay)));

            DeploymentException timeout = assertThrows(
                DeploymentException.class,
                () -> client.execute("dep_123", "k-deadline", envelope, true, Duration.ofSeconds(1), Duration.ofSeconds(1)));
            assertTrue(timeout.getMessage().contains("Timed out"), timeout.getMessage());
            assertEquals(1, calls.get(), "Must not dispatch another request after deadline elapses");
        } finally {
            server.stop(0);
        }
    }
}
