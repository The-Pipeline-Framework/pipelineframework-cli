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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.TpfLocalDevRuntime;
import org.pipelineframework.config.pipeline.PipelineJson;
import picocli.CommandLine;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end verification of {@code tpf generate} (TS &amp; Python) and crash-safe {@code tpf dev}
 * wired against a live generated Node TypeScript Foreign Function host and bundled {@code http.client}
 * Connector with persisted command effects and query captures across restarts.
 */
class PolyglotCliEndToEndTest {

    private static final ObjectMapper JSON = PipelineJson.rebuild()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .enable(tools.jackson.core.StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
        .build();
    private static final String SHARED_SECRET = "tpf-cli-e2e-shared-secret";

    private static final String AWAIT_PIPELINE_YAML = """
        version: 3
        appName: OrderApprovalFlow
        basePackage: com.example.orders
        transport: LOCAL
        platform: COMPUTE
        types:
          OrderRequest:
            fields:
              - name: orderSeq
                type: int64
              - name: amount
                type: decimal
              - name: mode
                type: string
          ValidatedOrder:
            fields:
              - name: orderSeq
                type: int64
              - name: amount
                type: decimal
          ApprovalDecision:
            fields:
              - name: orderSeq
                type: int64
              - name: amount
                type: decimal
              - name: approver
                type: string
          OrderReceipt:
            fields:
              - name: orderSeq
                type: int64
              - name: settledAmount
                type: decimal
              - name: approver
                type: string
        steps:
          - name: Validate Order
            cardinality: ONE_TO_ONE
            input: OrderRequest
            output: ValidatedOrder
          - name: Await Approval
            cardinality: ONE_TO_ONE
            input: ValidatedOrder
            output: ApprovalDecision
          - name: Finalize Order
            cardinality: ONE_TO_ONE
            input: ApprovalDecision
            output: OrderReceipt
        """;

    @Test
    void generateCommandEmitsClassFreeContractsAndStubsForTypeScriptAndPython(@TempDir Path temp) throws Exception {
        Path yaml = temp.resolve("pipeline.yaml");
        Files.writeString(yaml, AWAIT_PIPELINE_YAML);
        Path tsOut = temp.resolve("out-ts");
        Path pyOut = temp.resolve("out-py");
        Path phpOut = temp.resolve("out-php");

        StringWriter tsStdout = new StringWriter();
        StringWriter tsStderr = new StringWriter();
        int tsCode = new CommandLine(new TpfCli())
            .setOut(new PrintWriter(tsStdout, true))
            .setErr(new PrintWriter(tsStderr, true))
            .execute("generate", "--pipeline", yaml.toString(), "--lang", "ts", "--out", tsOut.toString(), "--output", "json");
        assertEquals(0, tsCode, tsStderr.toString());
        JsonNode tsJson = JSON.readTree(tsStdout.toString());
        assertEquals("GENERATED", tsJson.path("status").asString());
        assertEquals("OrderApprovalFlow", tsJson.path("pipelineId").asString());
        assertEquals("typescript", tsJson.path("target").asString());
        assertTrue(Files.isRegularFile(tsOut.resolve("types.ts")));
        assertTrue(Files.isRegularFile(tsOut.resolve("host.ts")));
        assertTrue(Files.isRegularFile(tsOut.resolve("META-INF/pipeline/pipeline-contract.json")));

        StringWriter pyStdout = new StringWriter();
        StringWriter pyStderr = new StringWriter();
        int pyCode = new CommandLine(new TpfCli())
            .setOut(new PrintWriter(pyStdout, true))
            .setErr(new PrintWriter(pyStderr, true))
            .execute("generate", "--pipeline", yaml.toString(), "--lang", "py", "--out", pyOut.toString(), "--output", "json");
        assertEquals(0, pyCode, pyStderr.toString());
        JsonNode pyJson = JSON.readTree(pyStdout.toString());
        assertEquals("python", pyJson.path("target").asString());
        assertEquals(tsJson.path("contractVersion").asString(), pyJson.path("contractVersion").asString());
        assertTrue(Files.isRegularFile(pyOut.resolve("types.py")));
        assertTrue(Files.isRegularFile(pyOut.resolve("host.py")));
        assertTrue(Files.isRegularFile(pyOut.resolve("lambda_runtime.py")));
        assertTrue(Files.isRegularFile(pyOut.resolve("lambda_fn.py")));

        StringWriter phpStdout = new StringWriter();
        StringWriter phpStderr = new StringWriter();
        int phpCode = new CommandLine(new TpfCli())
            .setOut(new PrintWriter(phpStdout, true))
            .setErr(new PrintWriter(phpStderr, true))
            .execute("generate", "--pipeline", yaml.toString(), "--lang", "php", "--out", phpOut.toString(), "--output", "json");
        assertEquals(0, phpCode, phpStderr.toString());
        JsonNode phpJson = JSON.readTree(phpStdout.toString());
        assertEquals("php", phpJson.path("target").asText());
        assertEquals(tsJson.path("contractVersion").asText(), phpJson.path("contractVersion").asText());
        assertEquals(tsJson.path("catalogFingerprint").asText(), phpJson.path("catalogFingerprint").asText());
        assertTrue(Files.isRegularFile(phpOut.resolve("types.php")));
        assertTrue(Files.isRegularFile(phpOut.resolve("host.php")));
    }

    @Test
    void localDevEngineSurvivesRestartAcrossDurableAwaitAndClassifiesFailures(@TempDir Path temp) throws Exception {
        requireNodeWithTypeStripping();

        Path yaml = temp.resolve("pipeline.yaml");
        Files.writeString(yaml, AWAIT_PIPELINE_YAML);
        Path tsOut = temp.resolve("gen-ts");
        Path dataDir = temp.resolve("dev-state");

        int genCode = new CommandLine(new TpfCli())
            .execute("generate", "--pipeline", yaml.toString(), "--lang", "ts", "--out", tsOut.toString());
        assertEquals(0, genCode);

        Path runner = tsOut.resolve("app.ts");
        Path countsFile = temp.resolve("counts.json");
        Files.writeString(runner, """
            import fs from 'node:fs';
            import { startAppHost } from './host.ts';
            import { TpfBusinessRejectionError, TpfTransientError } from './types.ts';
            import type { FunctionHandlers } from './types.ts';

            const countsPath = process.env.COUNTS_FILE!;
            const counts = { validate: 0, finalize: 0, transientOnce: 0 };
            const save = () => fs.writeFileSync(countsPath, JSON.stringify(counts));
            save();

            const handlers: FunctionHandlers = {
              async validateOrder(input) {
                counts.validate += 1;
                save();
                if (input.mode === 'REJECT') {
                  throw new TpfBusinessRejectionError('INVALID_ORDER', 'rejected by rule');
                }
                if (input.mode === 'TRANSIENT_ONCE' && counts.transientOnce === 0) {
                  counts.transientOnce += 1;
                  save();
                  throw new TpfTransientError('BUSY', 'try again');
                }
                return { orderSeq: input.orderSeq + 1n, amount: input.amount };
              },
              async awaitApproval() {
                throw new Error('Await is owned by TPF engine');
              },
              async finalizeOrder(input) {
                counts.finalize += 1;
                save();
                return { orderSeq: input.orderSeq, settledAmount: input.amount, approver: input.approver };
              },
            };

            const running = await startAppHost(handlers, { sharedSecret: process.env.TPF_SECRET! });
            console.log('READY ' + running.baseUrl);
            process.on('SIGTERM', async () => { await running.close(); process.exit(0); });
            """);

        ProcessBuilder pb = new ProcessBuilder(List.of("node", runner.toString()))
            .directory(tsOut.toFile())
            .redirectErrorStream(true);
        pb.environment().put("TPF_SECRET", SHARED_SECRET);
        pb.environment().put("COUNTS_FILE", countsFile.toString());
        Process nodeProc = pb.start();
        try {
            String hostUrl = awaitReadyLine(nodeProc, Duration.ofSeconds(10));
            URI functionHostUri = URI.create(hostUrl);
            HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();

            String executionId;
            String interactionId;
            String correlationId;
            try (TpfLocalDevRuntime dev1 = new TpfLocalDevRuntime(
                yaml, functionHostUri, Optional.of(functionHostUri),
                SHARED_SECRET, dataDir, 2, Map.of(), true)) {
                HttpServer devServer1 = dev1.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                URI devUri1 = URI.create("http://127.0.0.1:" + devServer1.getAddress().getPort());

                // 1. Submit run -> Step 0 runs in Node, Step 1 suspends in durable Await on disk
                JsonNode run1 = postJson(client, devUri1.resolve("/runs"), """
                    {"tenantId":"t1","executionKey":"exec-await-1","payload":{"orderSeq":9007199254740993,"amount":12345.6789,"mode":"OK"}}""");
                assertEquals("WAITING_EXTERNAL", run1.path("status").asString(), run1.toString());
                executionId = run1.path("executionId").asString();
                interactionId = run1.path("interactionId").asString();
                correlationId = run1.path("correlationId").asString();
                assertFalse(interactionId.isBlank());
                // Verify Step 0's high-precision int64 (> Number.MAX_SAFE_INTEGER) & decimal output persisted in Await request payload.
                assertEquals("9007199254740994", run1.path("awaitRequestPayload").path("orderSeq").asString());
                assertEquals("12345.6789", run1.path("awaitRequestPayload").path("amount").asString());
            }

            // 2. Hard restart: brand-new TpfLocalDevRuntime #2 on the same dataDir
            try (TpfLocalDevRuntime dev2 = new TpfLocalDevRuntime(
                yaml, functionHostUri, Optional.of(functionHostUri),
                SHARED_SECRET, dataDir, 2, Map.of(), true)) {
                HttpServer devServer2 = dev2.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                URI devUri2 = URI.create("http://127.0.0.1:" + devServer2.getAddress().getPort());

                // Reloaded state from disk preserves high-precision Step 0 output across restart
                JsonNode reloaded = getJson(client, devUri2.resolve("/runs/t1/" + executionId));
                assertEquals("WAITING_EXTERNAL", reloaded.path("status").asString());
                assertEquals(interactionId, reloaded.path("interactionId").asString());
                assertEquals("9007199254740994", reloaded.path("awaitRequestPayload").path("orderSeq").asString());
                assertEquals("12345.6789", reloaded.path("awaitRequestPayload").path("amount").asString());

                // GET /sweep must be rejected with HTTP 405
                HttpResponse<String> getSweep = client.send(
                    HttpRequest.newBuilder(devUri2.resolve("/sweep")).GET().build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                assertEquals(405, getSweep.statusCode());

                // Complete Await using correlationId ONLY (no interactionId) -> resumes ONLY Step 2!
                JsonNode completed = postJson(client, devUri2.resolve("/awaits/complete"),
                    "{\"tenantId\":\"t1\",\"correlationId\":\"" + correlationId
                        + "\",\"payload\":{\"orderSeq\":" + reloaded.path("awaitRequestPayload").path("orderSeq").asString()
                        + ",\"amount\":" + reloaded.path("awaitRequestPayload").path("amount").asString()
                        + ",\"approver\":\"alice\"}}");
                assertEquals("SUCCEEDED", completed.path("status").asString(), completed.toString());
                assertEquals("9007199254740994", completed.path("result").path("orderSeq").asString());
                assertEquals("12345.6789", completed.path("result").path("settledAmount").asString());
                assertEquals("alice", completed.path("result").path("approver").asString());

                JsonNode countsAfterAwait = JSON.readTree(Files.readString(countsFile));
                assertEquals(1, countsAfterAwait.path("validate").asInt(), "Step 0 must not re-run after restart");
                assertEquals(1, countsAfterAwait.path("finalize").asInt(), "Step 2 must run once");

                // 3. BUSINESS_REJECTION -> immediate terminal FAILED with step index & commandId, 0 retries
                JsonNode rejected = postJson(client, devUri2.resolve("/runs"), """
                    {"tenantId":"t1","executionKey":"exec-reject-1","payload":{"orderSeq":10,"amount":1.00,"mode":"REJECT"}}""");
                assertEquals("FAILED", rejected.path("status").asString(), rejected.toString());
                assertEquals(0, rejected.path("failedStepIndex").asInt());
                assertEquals("cmd-validate-order", rejected.path("failedCommandId").asString());

                // 4. TRANSIENT -> WAIT_RETRY -> automatically retried by background timer without client /sweep!
                JsonNode retryRun = postJson(client, devUri2.resolve("/runs"), """
                    {"tenantId":"t1","executionKey":"exec-retry-1","payload":{"orderSeq":20,"amount":2.50,"mode":"TRANSIENT_ONCE"}}""");
                assertEquals("WAIT_RETRY", retryRun.path("status").asString(), retryRun.toString());
                String retryExecId = retryRun.path("executionId").asString();
                JsonNode afterAutoRetry = null;
                long deadline = System.currentTimeMillis() + 5_000L;
                while (System.currentTimeMillis() < deadline) {
                    afterAutoRetry = getJson(client, devUri2.resolve("/runs/t1/" + retryExecId));
                    if ("WAITING_EXTERNAL".equals(afterAutoRetry.path("status").asString())) {
                        break;
                    }
                    Thread.sleep(50);
                }
                assertNotNull(afterAutoRetry);
                assertEquals("WAITING_EXTERNAL", afterAutoRetry.path("status").asString(), afterAutoRetry.toString());
            }
        } finally {
            nodeProc.destroy();
            if (!nodeProc.waitFor(5, TimeUnit.SECONDS)) {
                nodeProc.destroyForcibly();
            }
        }
    }

    @Test
    void localDevWiresBundledHttpClientConnectorAndPersistsCommandEffectsAndQueryCapturesAcrossRestart(
        @TempDir Path temp
    ) throws Exception {
        AtomicInteger lookupCalls = new AtomicInteger();
        AtomicInteger chargeCalls = new AtomicInteger();
        AtomicReference<String> seenAuth = new AtomicReference<>("");
        AtomicReference<String> seenIdemKey = new AtomicReference<>("");

        HttpServer upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        upstream.createContext("/api/customers/", ex -> {
            lookupCalls.incrementAndGet();
            seenAuth.set(ex.getRequestHeaders().getFirst("Authorization"));
            String path = ex.getRequestURI().getPath();
            String customerId = path.substring("/api/customers/".length());
            byte[] resp = ("{\"customerId\":\"" + customerId + "\",\"segment\":\"gold\"}")
                .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, resp.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(resp);
            }
        });
        upstream.createContext("/api/charges", ex -> {
            chargeCalls.incrementAndGet();
            seenIdemKey.set(ex.getRequestHeaders().getFirst("Idempotency-Key"));
            byte[] resp = "{\"chargeId\":\"ch-9001\",\"status\":\"CAPTURED\"}"
                .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(201, resp.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(resp);
            }
        });
        upstream.start();
        try {
            String upstreamBase = "http://127.0.0.1:" + upstream.getAddress().getPort() + "/api";
            Path yaml = temp.resolve("http-pipeline.yaml");
            Files.writeString(yaml, """
                version: 3
                appName: BillingHttpFlow
                basePackage: com.example.billing
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  billing-http:
                    provider: http.client
                    version: 1
                    config:
                      baseUri: %s
                      connection: billing-api
                      operations:
                        customer.lookup:
                          method: GET
                          path: /customers/{customerId}
                          queryParams:
                            - tier
                          successStatus: "200"
                        payment.charge:
                          method: POST
                          path: /charges
                          idempotencyHeader: Idempotency-Key
                          successStatus: "201"
                types:
                  CustomerLookup:
                    fields:
                      - name: customerId
                        type: string
                      - name: tier
                        type: string
                  CustomerProfile:
                    fields:
                      - name: customerId
                        type: string
                      - name: segment
                        type: string
                  ChargeReceipt:
                    fields:
                      - name: chargeId
                        type: string
                      - name: status
                        type: string
                steps:
                  - name: Lookup Customer
                    kind: query
                    using: billing-http
                    operation: customer.lookup
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: CustomerLookup
                    output: CustomerProfile
                  - name: Charge Customer
                    kind: command
                    using: billing-http
                    operation: payment.charge
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: CustomerProfile
                    output: ChargeReceipt
                """.formatted(upstreamBase));

            Path dataDir = temp.resolve("http-dev-state");
            URI unusedFunctionHost = URI.create("http://127.0.0.1:1");
            HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();

            try (TpfLocalDevRuntime dev1 = new TpfLocalDevRuntime(
                yaml, unusedFunctionHost, Optional.of(unusedFunctionHost),
                SHARED_SECRET, dataDir, 1, Map.of("billing-token", "secret-host-bearer"), true)) {
                HttpServer server1 = dev1.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                URI devUri1 = URI.create("http://127.0.0.1:" + server1.getAddress().getPort());

                JsonNode firstRun = postJson(client, devUri1.resolve("/runs"), """
                    {"tenantId":"t1","executionKey":"bill-1","payload":{"customerId":"cust-42","tier":"vip"}}""");
                assertEquals("SUCCEEDED", firstRun.path("status").asString(), firstRun.toString());
                assertEquals("ch-9001", firstRun.path("result").path("chargeId").asString());
                assertEquals("CAPTURED", firstRun.path("result").path("status").asString());
                assertFalse(seenIdemKey.get().isBlank());
                assertEquals(1, lookupCalls.get());
                assertEquals(1, chargeCalls.get());
            }

            assertTrue(Files.isRegularFile(dataDir.resolve("command-effects.json")));
            assertTrue(Files.isRegularFile(dataDir.resolve("query-captures.json")));

            // Restart tpf dev on the same dataDir and submit a NEW execution with the same deterministic
            // command payload -> FileCommandEffectStore returns RETURN_RECORDED with 0 duplicate POST /api/charges!
            try (TpfLocalDevRuntime dev2 = new TpfLocalDevRuntime(
                yaml, unusedFunctionHost, Optional.of(unusedFunctionHost),
                SHARED_SECRET, dataDir, 1, Map.of("billing-token", "secret-host-bearer"), true)) {
                HttpServer server2 = dev2.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                URI devUri2 = URI.create("http://127.0.0.1:" + server2.getAddress().getPort());

                JsonNode secondRun = postJson(client, devUri2.resolve("/runs"), """
                    {"tenantId":"t1","executionKey":"bill-2","payload":{"customerId":"cust-42","tier":"vip"}}""");
                assertEquals("SUCCEEDED", secondRun.path("status").asString(), secondRun.toString());
                assertEquals("ch-9001", secondRun.path("result").path("chargeId").asString());
                assertEquals(1, chargeCalls.get(),
                    "Persisted CommandEffectStore must return recorded outcome across restarts without re-dispatching");
            }
        } finally {
            upstream.stop(0);
        }
    }

    @Test
    void devRuntimeHonorsConnectorTimeoutMsAndCliTimeoutParsing(@TempDir Path temp) throws Exception {
        assertEquals(Optional.empty(), DevCommand.parseTimeout(null));
        assertEquals(Optional.of(Duration.ofSeconds(120)), DevCommand.parseTimeout("120s"));
        assertEquals(Optional.of(Duration.ofMinutes(2)), DevCommand.parseTimeout("2m"));
        assertEquals(Optional.of(Duration.ofSeconds(90)), DevCommand.parseTimeout("PT90S"));
        assertEquals(Optional.of(Duration.ofMillis(45_000)), DevCommand.parseTimeout("45000ms"));
        assertEquals(Optional.of(Duration.ofSeconds(60)), DevCommand.parseTimeout("60"));

        Path yaml = temp.resolve("slow-connector.yaml");
        Files.writeString(yaml, """
            version: 3
            appName: SlowVideoFlow
            basePackage: com.example.video
            transport: LOCAL
            platform: COMPUTE
            connectors:
              script-io:
                provider: polyglot.connector
                version: 1
                config:
                  connection: script-host
                  timeoutMs: 45000
              video-io:
                provider: polyglot.connector
                version: 1
                config:
                  connection: media-host
                  timeoutMs: 110000
            types:
              Req:
                fields:
                  - {name: id, type: string}
              Mid:
                fields:
                  - {name: id, type: string}
              Res:
                fields:
                  - {name: id, type: string}
            steps:
              - name: Generate Script
                kind: query
                using: script-io
                operation: script.generate
                operationVersion: 1
                cardinality: ONE_TO_ONE
                input: Req
                output: Mid
              - name: Compose Video
                kind: command
                using: video-io
                operation: video.compose
                operationVersion: 1
                cardinality: ONE_TO_ONE
                input: Mid
                output: Res
            """);

        URI unusedHost = URI.create("http://127.0.0.1:1");
        HttpClient client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();
        try (TpfLocalDevRuntime dev = new TpfLocalDevRuntime(
            yaml, unusedHost, Optional.of(unusedHost), SHARED_SECRET, temp.resolve("state"), 0,
            Map.of(), true, Optional.empty(), Optional.of(Duration.ofSeconds(30)))) {
            HttpServer server = dev.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
            URI healthUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/health");
            HttpResponse<String> resp = client.send(
                HttpRequest.newBuilder(healthUri).GET().build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, resp.statusCode());
            JsonNode health = JSON.readTree(resp.body());
            assertEquals(30_000L, health.path("stepTimeoutMs").asLong());
            assertEquals(45_000L + 110_000L + 15_000L, health.path("runTimeoutMs").asLong());
        }
    }

    @Test
    void devRuntimeEmitsNativeReplayDatasetWhenReplayDirConfigured(@TempDir Path temp) throws Exception {
        HttpServer upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        upstream.createContext("/api/customers/", ex -> {
            byte[] resp = "{\"customerId\":\"cust-7\",\"segment\":\"gold\"}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, resp.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(resp);
            }
        });
        upstream.createContext("/api/charges", ex -> {
            byte[] resp = "{\"chargeId\":\"ch-77\",\"status\":\"CAPTURED\"}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(201, resp.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(resp);
            }
        });
        upstream.start();
        try {
            String upstreamBase = "http://127.0.0.1:" + upstream.getAddress().getPort() + "/api";
            Path yaml = temp.resolve("replay-pipeline.yaml");
            Files.writeString(yaml, """
                version: 3
                appName: ReplayProofFlow
                basePackage: com.example.replay
                transport: LOCAL
                platform: COMPUTE
                connectors:
                  billing-http:
                    provider: http.client
                    version: 1
                    config:
                      baseUri: %s
                      connection: billing-api
                      operations:
                        customer.lookup:
                          method: GET
                          path: /customers/{customerId}
                          successStatus: "200"
                        payment.charge:
                          method: POST
                          path: /charges
                          idempotencyHeader: Idempotency-Key
                          successStatus: "201"
                types:
                  CustomerLookup:
                    fields:
                      - name: customerId
                        type: string
                  CustomerProfile:
                    fields:
                      - name: customerId
                        type: string
                      - name: segment
                        type: string
                  ChargeReceipt:
                    fields:
                      - name: chargeId
                        type: string
                      - name: status
                        type: string
                steps:
                  - name: Lookup Customer
                    kind: query
                    using: billing-http
                    operation: customer.lookup
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: CustomerLookup
                    output: CustomerProfile
                  - name: Charge Customer
                    kind: command
                    using: billing-http
                    operation: payment.charge
                    operationVersion: 1
                    cardinality: ONE_TO_ONE
                    input: CustomerProfile
                    output: ChargeReceipt
                """.formatted(upstreamBase));

            Path dataDir = temp.resolve("replay-dev-state");
            Path replayDir = temp.resolve("replay-out");
            URI unusedFunctionHost = URI.create("http://127.0.0.1:1");
            HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();

            try (TpfLocalDevRuntime dev = new TpfLocalDevRuntime(
                yaml, unusedFunctionHost, Optional.of(unusedFunctionHost),
                SHARED_SECRET, dataDir, 1, Map.of(), true, Optional.of(replayDir))) {
                HttpServer server = dev.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                URI devUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());

                JsonNode run = postJson(client, devUri.resolve("/runs"), """
                    {"tenantId":"t1","executionKey":"replay-1","payload":{"customerId":"cust-7"}}""");
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
            }

            List<Path> replayFiles;
            try (var stream = Files.list(replayDir)) {
                replayFiles = stream.filter(p -> p.getFileName().toString().endsWith(".json")).toList();
            }
            assertEquals(1, replayFiles.size(), "Expected exactly one native replay dataset for one root execution");

            JsonNode doc = JSON.readTree(Files.readString(replayFiles.getFirst()));
            assertEquals("ReplayProofFlow", doc.path("pipeline").asString());
            assertEquals("completed", doc.path("status").asString());
            assertEquals(2, doc.path("topology").path("steps").size());
            assertEquals(1, doc.path("topology").path("transitions").size());

            List<String> startedSteps = new java.util.ArrayList<>();
            List<String> emittedTransitions = new java.util.ArrayList<>();
            for (JsonNode event : doc.path("events")) {
                if ("start".equals(event.path("event").asString())) {
                    startedSteps.add(event.path("step").asString());
                } else if ("emit".equals(event.path("event").asString())) {
                    emittedTransitions.add(event.path("from").asString() + "->" + event.path("to").asString("null"));
                }
            }
            assertEquals(List.of("Lookup Customer", "Charge Customer"), startedSteps);
            assertEquals(List.of("Lookup Customer->Charge Customer", "Charge Customer->null"), emittedTransitions);
        } finally {
            upstream.stop(0);
        }
    }

    @Test
    void tier2LoopbackConnectorRejectsUnauthenticatedListenerWithoutTransmittingSecrets(@TempDir Path temp) throws Exception {
        String scopedSecret = "sk_live_top_secret_999";
        Path yaml = temp.resolve("tier2-polyglot.yaml");
        Files.writeString(yaml, """
            version: 3
            appName: Tier2AuthFlow
            basePackage: com.example.tier2
            transport: LOCAL
            platform: COMPUTE
            connectors:
              vault-host:
                provider: polyglot.connector
                version: 1
                config:
                  connection: local-polyglot-host
            types:
              QuoteReq:
                fields:
                  - name: symbol
                    type: string
              QuoteResp:
                fields:
                  - name: symbol
                    type: string
                  - name: seenSecret
                    type: string
              OrderReceipt:
                fields:
                  - name: symbol
                    type: string
                  - name: receiptId
                    type: string
            steps:
              - name: Fetch Quote
                kind: query
                using: vault-host
                operation: fx.quote
                operationVersion: 1
                cardinality: ONE_TO_ONE
                input: QuoteReq
                output: QuoteResp
              - name: Commit Trade
                kind: command
                using: vault-host
                operation: trade.commit
                operationVersion: 1
                cardinality: ONE_TO_ONE
                input: QuoteResp
                output: OrderReceipt
            """);

        HttpClient client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();

        // 1. Rogue unauthenticated listener (no challenge endpoint) AND 2. Wrong-secret listener:
        // Neither may ever receive scoped secrets or any connector dispatch call!
        for (String mode : List.of("missing-challenge", "wrong-secret")) {
            AtomicInteger connectorCalls = new AtomicInteger();
            java.util.concurrent.atomic.AtomicBoolean secretLeaked = new java.util.concurrent.atomic.AtomicBoolean(false);
            HttpServer rogue = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            rogue.createContext("/", ex -> {
                byte[] body = ex.getRequestBody().readAllBytes();
                String text = new String(body, StandardCharsets.UTF_8);
                if (text.contains(scopedSecret)) {
                    secretLeaked.set(true);
                }
                String path = ex.getRequestURI().getPath();
                if (org.pipelineframework.LoopbackConnectorAuthenticator.CHALLENGE_PATH.equals(path)) {
                    if ("missing-challenge".equals(mode)) {
                        byte[] resp = "{\"error\":\"not found\"}".getBytes(StandardCharsets.UTF_8);
                        ex.sendResponseHeaders(404, resp.length);
                        try (OutputStream os = ex.getResponseBody()) { os.write(resp); }
                    } else {
                        String ch = JSON.readTree(body).path("challenge").asString();
                        String wrong = org.pipelineframework.LoopbackConnectorAuthenticator.computeExpectedProof("attacker-secret", ch);
                        byte[] resp = ("{\"status\":\"OK\",\"challenge\":\"" + ch + "\",\"proof\":\"" + wrong + "\"}")
                            .getBytes(StandardCharsets.UTF_8);
                        ex.getResponseHeaders().set("Content-Type", "application/json");
                        ex.sendResponseHeaders(200, resp.length);
                        try (OutputStream os = ex.getResponseBody()) { os.write(resp); }
                    }
                    return;
                }
                connectorCalls.incrementAndGet();
                byte[] resp = "{\"outcome\":\"FOUND\"}".getBytes(StandardCharsets.UTF_8);
                ex.sendResponseHeaders(200, resp.length);
                try (OutputStream os = ex.getResponseBody()) { os.write(resp); }
            });
            rogue.start();
            try {
                URI rogueUri = URI.create("http://127.0.0.1:" + rogue.getAddress().getPort());
                Path stateDir = temp.resolve("state-" + mode);
                try (TpfLocalDevRuntime dev = new TpfLocalDevRuntime(
                    yaml, rogueUri, Optional.of(rogueUri), SHARED_SECRET, stateDir, 0,
                    Map.of("stripe-key", scopedSecret), true)) {
                    HttpServer server = dev.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                    URI devUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
                    JsonNode run = postJson(client, devUri.resolve("/runs"),
                        "{\"tenantId\":\"t1\",\"executionKey\":\"rogue-" + mode + "\",\"payload\":{\"symbol\":\"EURUSD\"}}");
                    assertEquals("FAILED", run.path("status").asString(), "Mode " + mode + " must fail closed: " + run);
                }
                assertEquals(0, connectorCalls.get(),
                    "Connector endpoints must never be called when listener auth fails (" + mode + ")");
                assertFalse(secretLeaked.get(),
                    "Scoped connector secrets must never be transmitted to an unauthenticated loopback listener (" + mode + ")");
            } finally {
                rogue.stop(0);
            }
        }

        // 3. Legitimate loopback listener answering the mutual HMAC challenge -> succeeds & receives scoped secrets!
        AtomicInteger challengeCalls = new AtomicInteger();
        AtomicReference<String> commandSeenSecret = new AtomicReference<>("");
        HttpServer legitimate = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        legitimate.createContext(org.pipelineframework.LoopbackConnectorAuthenticator.CHALLENGE_PATH, ex -> {
            challengeCalls.incrementAndGet();
            byte[] body = ex.getRequestBody().readAllBytes();
            String ch = JSON.readTree(body).path("challenge").asString();
            String proof = org.pipelineframework.LoopbackConnectorAuthenticator.computeExpectedProof(SHARED_SECRET, ch);
            byte[] resp = ("{\"status\":\"OK\",\"challenge\":\"" + ch + "\",\"proof\":\"" + proof + "\"}")
                .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, resp.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(resp); }
        });
        legitimate.createContext("/tpf/connector/query/fx.quote", ex -> {
            JsonNode root = JSON.readTree(ex.getRequestBody().readAllBytes());
            String sym = root.path("input").path("symbol").asString();
            String sec = root.path("secrets").path("stripe-key").asString();
            byte[] resp = ("{\"outcome\":\"FOUND\",\"payload\":{\"symbol\":\"" + sym + "\",\"seenSecret\":\"" + sec + "\"}}")
                .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, resp.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(resp); }
        });
        legitimate.createContext("/tpf/connector/command/trade.commit/dispatch", ex -> {
            JsonNode root = JSON.readTree(ex.getRequestBody().readAllBytes());
            commandSeenSecret.set(root.path("secrets").path("stripe-key").asString());
            String sym = root.path("input").path("symbol").asString();
            byte[] resp = ("{\"outcome\":\"SUCCEEDED\",\"payload\":{\"symbol\":\"" + sym + "\",\"receiptId\":\"rcpt-ok-1\"}}")
                .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, resp.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(resp); }
        });
        legitimate.start();
        try {
            URI legitUri = URI.create("http://127.0.0.1:" + legitimate.getAddress().getPort());
            Path stateDir = temp.resolve("state-legit");
            try (TpfLocalDevRuntime dev = new TpfLocalDevRuntime(
                yaml, legitUri, Optional.of(legitUri), SHARED_SECRET, stateDir, 0,
                Map.of("stripe-key", scopedSecret), true)) {
                HttpServer server = dev.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                URI devUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
                JsonNode run = postJson(client, devUri.resolve("/runs"),
                    "{\"tenantId\":\"t1\",\"executionKey\":\"legit-1\",\"payload\":{\"symbol\":\"EURUSD\"}}");
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals("rcpt-ok-1", run.path("result").path("receiptId").asString());
                assertTrue(challengeCalls.get() >= 2, "Must authenticate listener before Query and Command");
                assertEquals(scopedSecret, commandSeenSecret.get());
            }
        } finally {
            legitimate.stop(0);
        }
    }

    @Test
    void localDevExecutesFullDuplexManyToManyStreamingPipelineAgainstGeneratedTsHost(@TempDir Path temp) throws Exception {
        requireNodeWithTypeStripping();

        Path yaml = temp.resolve("many-to-many-pipeline.yaml");
        Files.writeString(yaml, """
            version: 3
            appName: DuplexLedgerFlow
            basePackage: com.example.duplex
            transport: LOCAL
            platform: COMPUTE
            types:
              LedgerEntry:
                fields:
                  - name: entrySeq
                    type: int64
                  - name: amount
                    type: decimal
              LedgerBatch:
                fields:
                  - name: batchSeq
                    type: int64
                  - name: entries
                    repeated: LedgerEntry
              EnrichedEntry:
                fields:
                  - name: entrySeq
                    type: int64
                  - name: adjustedAmount
                    type: decimal
              DuplexSummary:
                fields:
                  - name: count
                    type: int32
                  - name: maxSeq
                    type: int64
                  - name: totalAmount
                    type: decimal
            steps:
              - name: Split Batch
                cardinality: ONE_TO_MANY
                input: LedgerBatch
                output: LedgerEntry
              - name: Enrich Stream
                cardinality: MANY_TO_MANY
                input: LedgerEntry
                output: EnrichedEntry
              - name: Summarize Stream
                cardinality: MANY_TO_ONE
                input: EnrichedEntry
                output: DuplexSummary
            """);

        Path tsOut = temp.resolve("gen-ts-duplex");
        Path pyOut = temp.resolve("gen-py-duplex");
        Path phpOut = temp.resolve("gen-php-duplex");
        Path dataDir = temp.resolve("dev-duplex-state");

        assertEquals(0, new CommandLine(new TpfCli())
            .execute("generate", "--pipeline", yaml.toString(), "--lang", "ts", "--out", tsOut.toString()));
        assertEquals(0, new CommandLine(new TpfCli())
            .execute("generate", "--pipeline", yaml.toString(), "--lang", "py", "--out", pyOut.toString()));
        assertEquals(0, new CommandLine(new TpfCli())
            .execute("generate", "--pipeline", yaml.toString(), "--lang", "php", "--out", phpOut.toString()));
        assertTrue(Files.readString(tsOut.resolve("host.ts")).contains("/duplex"));
        assertTrue(Files.readString(pyOut.resolve("host.py")).contains("/duplex"));
        assertTrue(Files.readString(phpOut.resolve("host.php")).contains("/duplex"));

        Path runner = tsOut.resolve("app.ts");
        Files.writeString(runner, """
            import { startAppHost } from './host.ts';
            import type { FunctionHandlers, EnrichedEntry, LedgerEntry } from './types.ts';

            function addDecimals(a: string, b: string): string {
              const parse = (s: string) => {
                const neg = s.startsWith('-');
                const body = neg ? s.slice(1) : s;
                const [intPart, fracPart = ''] = body.split('.');
                return { neg, intPart, fracPart };
              };
              const pa = parse(a);
              const pb = parse(b);
              const scale = Math.max(pa.fracPart.length, pb.fracPart.length);
              const toScaled = (p: ReturnType<typeof parse>) => {
                const v = BigInt(p.intPart + p.fracPart.padEnd(scale, '0'));
                return p.neg ? -v : v;
              };
              const sum = toScaled(pa) + toScaled(pb);
              const neg = sum < 0n;
              const digits = (neg ? -sum : sum).toString().padStart(scale + 1, '0');
              if (scale === 0) return (neg ? '-' : '') + digits;
              const intPart = digits.slice(0, digits.length - scale);
              const fracPart = digits.slice(digits.length - scale).replace(/0+$/, '');
              return (neg ? '-' : '') + (fracPart.length > 0 ? `${intPart}.${fracPart}` : intPart);
            }

            const handlers: FunctionHandlers = {
              async *splitBatch(input) {
                for (const entry of input.entries) {
                  yield { entrySeq: entry.entrySeq, amount: entry.amount };
                }
              },
              async *enrichStream(items: AsyncIterable<LedgerEntry>) {
                for await (const item of items) {
                  yield {
                    entrySeq: item.entrySeq + 1n,
                    adjustedAmount: addDecimals(item.amount, '1.25'),
                  };
                }
              },
              async summarizeStream(items: AsyncIterable<EnrichedEntry>) {
                let count = 0;
                let maxSeq = 0n;
                let total = '0';
                for await (const item of items) {
                  count += 1;
                  if (item.entrySeq > maxSeq) maxSeq = item.entrySeq;
                  total = addDecimals(total, item.adjustedAmount);
                }
                return { count, maxSeq, totalAmount: total };
              },
            };

            const running = await startAppHost(handlers, { sharedSecret: process.env.TPF_SECRET! });
            console.log('READY ' + running.baseUrl);
            process.on('SIGTERM', async () => { await running.close(); process.exit(0); });
            """);

        ProcessBuilder pb = new ProcessBuilder(List.of("node", runner.toString()))
            .directory(tsOut.toFile())
            .redirectErrorStream(true);
        pb.environment().put("TPF_SECRET", SHARED_SECRET);
        Process nodeProc = pb.start();
        try {
            URI hostUri = URI.create(awaitReadyLine(nodeProc, Duration.ofSeconds(10)));
            HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();
            try (TpfLocalDevRuntime dev = new TpfLocalDevRuntime(
                yaml, hostUri, Optional.of(hostUri), SHARED_SECRET, dataDir, 1, Map.of(), true)) {
                HttpServer server = dev.startHttp(0, System.nanoTime(), new PrintWriter(new StringWriter(), true));
                URI devUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());

                JsonNode run = postJson(client, devUri.resolve("/runs"), """
                    {
                      "tenantId": "t1",
                      "executionKey": "duplex-1",
                      "payload": {
                        "batchSeq": 9007199254740993,
                        "entries": [
                          {"entrySeq": 9007199254740993, "amount": 100.500000000000000001},
                          {"entrySeq": 9007199254740994, "amount": 200.750000000000000002}
                        ]
                      }
                    }""");
                assertEquals("SUCCEEDED", run.path("status").asString(), run.toString());
                assertEquals(2, run.path("result").path("count").asInt());
                assertEquals("9007199254740995", run.path("result").path("maxSeq").asString());
                assertEquals("303.750000000000000003", run.path("result").path("totalAmount").asString());
            }

            // Focused full-duplex transport proof against the same live generated TS host:
            // withhold entry #2 and request completion until output #1 arrives from /duplex.
            String contractJson = Files.readString(tsOut.resolve("META-INF/pipeline/pipeline-contract.json"));
            JsonNode contractTree = JSON.readTree(contractJson);
            String catalogFp = contractTree.path("canonicalCatalogFingerprint").asString();
            Map<String, Map<String, Object>> typesMap = JSON.convertValue(
                contractTree.path("canonicalTypes"),
                new tools.jackson.core.type.TypeReference<>() { });
            org.pipelineframework.type.CanonicalTypeCatalogue catalogue =
                org.pipelineframework.type.CanonicalTypeCatalogue.fromCanonicalTypes(typesMap);
            String inFp = contractTree.path("canonicalTypes").path("LedgerEntry").path("definitionFingerprint").asString();
            String outFp = contractTree.path("canonicalTypes").path("EnrichedEntry").path("definitionFingerprint").asString();
            org.pipelineframework.orchestrator.CanonicalFunctionHostManyToManyStep duplexStep =
                new org.pipelineframework.orchestrator.CanonicalFunctionHostManyToManyStep(
                    new org.pipelineframework.orchestrator.CanonicalFunctionHostManyToManyStep.Spec(
                        "enrich-stream", 1, "LedgerEntry", inFp, "EnrichedEntry", outFp,
                        catalogFp, catalogue, hostUri, SHARED_SECRET,
                        Duration.ofSeconds(10), Duration.ofSeconds(10), Optional.of("cmd-enrich-stream"),
                        org.pipelineframework.orchestrator.ForeignDispatchIntentStore.noop(), 4 * 1024 * 1024),
                    true);

            org.pipelineframework.orchestrator.TypedDurablePayload entry1 =
                new org.pipelineframework.orchestrator.TypedDurablePayload(
                    "LedgerEntry", inFp, catalogFp,
                    org.pipelineframework.orchestrator.JsonDurablePayloadCodec.ENCODING,
                    org.pipelineframework.orchestrator.JsonDurablePayloadCodec.ENCODING_VERSION,
                    "{\"entrySeq\":9007199254740993,\"amount\":100.500000000000000001}".getBytes(StandardCharsets.UTF_8));
            org.pipelineframework.orchestrator.TypedDurablePayload entry2 =
                new org.pipelineframework.orchestrator.TypedDurablePayload(
                    "LedgerEntry", inFp, catalogFp,
                    org.pipelineframework.orchestrator.JsonDurablePayloadCodec.ENCODING,
                    org.pipelineframework.orchestrator.JsonDurablePayloadCodec.ENCODING_VERSION,
                    "{\"entrySeq\":9007199254740994,\"amount\":200.750000000000000002}".getBytes(StandardCharsets.UTF_8));

            java.util.concurrent.CountDownLatch output1Arrived = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.atomic.AtomicBoolean output1BeforeInput2 = new java.util.concurrent.atomic.AtomicBoolean(false);
            io.smallrye.mutiny.Multi<org.pipelineframework.orchestrator.TypedDurablePayload> gatedUpstream =
                io.smallrye.mutiny.Multi.createFrom().emitter(emitter -> {
                    emitter.emit(entry1);
                    Thread.ofVirtual().start(() -> {
                        try {
                            boolean sawFirst = output1Arrived.await(5, TimeUnit.SECONDS);
                            output1BeforeInput2.set(sawFirst);
                            emitter.emit(entry2);
                            emitter.complete();
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            emitter.fail(ie);
                        }
                    });
                });

            List<org.pipelineframework.orchestrator.TypedDurablePayload> streamedOut = duplexStep
                .applyTransform(gatedUpstream)
                .onItem().invoke(item -> output1Arrived.countDown())
                .collect().asList()
                .await().atMost(Duration.ofSeconds(10));
            assertTrue(output1BeforeInput2.get(),
                "Full-duplex MANY_TO_MANY must deliver output #1 before input #2 and request completion are sent");
            assertEquals(2, streamedOut.size());
            JsonNode out1 = JSON.readTree(streamedOut.get(0).payload());
            JsonNode out2 = JSON.readTree(streamedOut.get(1).payload());
            assertEquals("101.750000000000000001", out1.path("adjustedAmount").asString());
            assertEquals("202.000000000000000002", out2.path("adjustedAmount").asString());
        } finally {
            nodeProc.destroy();
            if (!nodeProc.waitFor(5, TimeUnit.SECONDS)) {
                nodeProc.destroyForcibly();
            }
        }
    }

    @Test
    void polyglotPyBuildsDeterministicVerifiedReleaseZipEndToEnd(@TempDir Path temp) throws Exception {
        Path project = temp.resolve("py-e2e");
        Files.createDirectories(project);
        Files.writeString(project.resolve("pipeline.yaml"), """
            version: 3
            appName: PyOrderFlow
            basePackage: com.example.pyorder
            transport: LOCAL
            platform: COMPUTE
            types:
              OrderReq:
                fields:
                  - name: orderSeq
                    type: int64
                  - name: total
                    type: decimal
              OrderResp:
                fields:
                  - name: orderSeq
                    type: int64
                  - name: settled
                    type: decimal
            steps:
              - name: Process Order
                cardinality: ONE_TO_ONE
                input: OrderReq
                output: OrderResp
            """);
        Files.writeString(project.resolve("index.py"), """
            from tpf_generated.lambda_fn import create_function_lambda_handler
            from tpf_generated import types as t

            class Handlers:
                def process_order(self, inp, ctx):
                    return t.OrderResp(orderSeq=inp.orderSeq + 1, settled=inp.total)

            handler = create_function_lambda_handler(Handlers())
            """);

        PolyglotPython313ReleaseBuilder builder = new PolyglotPython313ReleaseBuilder();
        Path zipA = temp.resolve("a/worker.zip");
        Path zipB = temp.resolve("b/worker.zip");
        var builtA = builder.build(new PolyglotPython313ReleaseBuilder.BuildOptions(
            project, null, null, null, null, null, null, "1.0.0", "py-order", "py-order", zipA));
        var builtB = builder.build(new PolyglotPython313ReleaseBuilder.BuildOptions(
            project, null, null, null, null, null, null, "1.0.0", "py-order", "py-order", zipB));

        assertEquals(builtA.fileDigest().artifactDigest(), builtB.fileDigest().artifactDigest());
        assertArrayEquals(Files.readAllBytes(zipA), Files.readAllBytes(zipB));

        // Verify packaged archive passes independent PipelineReleasePackageVerifier.
        Path extractedTruth = temp.resolve("truth");
        Files.createDirectories(extractedTruth);
        try (var zf = new java.util.zip.ZipFile(zipA.toFile())) {
            var entries = zf.entries();
            while (entries.hasMoreElements()) {
                var e = entries.nextElement();
                if (!e.isDirectory() && e.getName().startsWith("META-INF/pipeline/")) {
                    String rel = e.getName().substring("META-INF/pipeline/".length());
                    Path dst = extractedTruth.resolve(rel);
                    Files.createDirectories(dst.getParent());
                    try (var in = zf.getInputStream(e)) {
                        Files.write(dst, in.readAllBytes());
                    }
                }
            }
        }
        assertDoesNotThrow(() -> new org.pipelineframework.orchestrator.release.PipelineReleasePackageVerifier()
            .verify(builtA.validationDescriptor(), Map.of("py-order", zipA), extractedTruth));
    }

    private static void requireNodeWithTypeStripping() {
        boolean isCi = "true".equalsIgnoreCase(System.getenv("CI"));
        Path probeDir = null;
        Process proc = null;
        try {
            probeDir = Files.createTempDirectory("tpf-node-probe");
            Path probeScript = probeDir.resolve("probe.ts");
            Path probeOut = probeDir.resolve("probe.out");
            Files.writeString(probeScript, "const value: number = 42; console.log(value);\n");
            proc = new ProcessBuilder("node", probeScript.toString())
                .redirectErrorStream(true)
                .redirectOutput(probeOut.toFile())
                .start();
            boolean finished = proc.waitFor(5, TimeUnit.SECONDS);
            if (!finished) {
                proc.destroyForcibly();
                proc.waitFor(2, TimeUnit.SECONDS);
            }
            String output = Files.exists(probeOut)
                ? Files.readString(probeOut, StandardCharsets.UTF_8).trim()
                : "";
            boolean ok = finished && proc.exitValue() == 0 && "42".equals(output);
            String message = "Node.js with default TypeScript type stripping (>= 22.18 / 23.6+) is required to run "
                + "TypeScript host end-to-end tests (finished=" + finished + ", output=" + output + ")";
            if (isCi) {
                assertTrue(ok, message);
            } else {
                Assumptions.assumeTrue(ok, message);
            }
        } catch (IOException | InterruptedException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String message = "Node.js with default TypeScript type stripping is required on PATH to run "
                + "TypeScript host end-to-end tests: " + e.getMessage();
            if (isCi) {
                fail(message);
            } else {
                Assumptions.assumeTrue(false, message);
            }
        } finally {
            if (proc != null && proc.isAlive()) {
                proc.destroyForcibly();
            }
            if (probeDir != null) {
                try (var stream = Files.walk(probeDir)) {
                    stream.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException ignored) {
                        }
                    });
                } catch (IOException ignored) {
                }
            }
        }
    }

    private static String awaitReadyLine(Process proc, Duration timeout) throws Exception {
        ExecutorService readerExec = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "node-ready-reader");
            t.setDaemon(true);
            return t;
        });
        try {
            Future<String> future = readerExec.submit(() -> {
                StringBuilder seen = new StringBuilder();
                try (var reader = proc.inputReader(StandardCharsets.UTF_8)) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        seen.append(line).append('\n');
                        if (line.startsWith("READY ")) {
                            return line.substring("READY ".length()).trim();
                        }
                    }
                }
                throw new IllegalStateException("Generated TS host exited before READY. Output:\n" + seen);
            });
            try {
                return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                future.cancel(true);
                proc.destroyForcibly();
                fail("Timed out waiting for generated TS host READY line after " + timeout);
                return "";
            } catch (ExecutionException e) {
                throw new AssertionError("Generated TS host failed to start", e.getCause());
            }
        } finally {
            readerExec.shutdownNow();
        }
    }

    private static JsonNode postJson(HttpClient client, URI uri, String body) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(15))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, resp.statusCode(), resp.body());
        return JSON.readTree(resp.body());
    }

    private static JsonNode getJson(HttpClient client, URI uri) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(15))
            .GET()
            .build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, resp.statusCode(), resp.body());
        return JSON.readTree(resp.body());
    }
}
