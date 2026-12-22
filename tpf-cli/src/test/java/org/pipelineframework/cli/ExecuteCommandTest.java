package org.pipelineframework.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.deployment.release.Credential;
import org.pipelineframework.deployment.target.remote.RemoteExecutionClient;
import picocli.CommandLine;
import tools.jackson.databind.JsonNode;

class ExecuteCommandTest {
    @TempDir Path temporary;

    @Test
    void submitsCanonicalInputAndPrintsDecodedJsonResult() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        String base = "/api/v1/organizations/org_1/applications/allset/environments/staging/executions";
        server.createContext(base, exchange -> {
            String path = exchange.getRequestURI().getPath();
            if ("POST".equals(exchange.getRequestMethod()) && path.equals(base)) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                JsonNode sent = CliSupport.JSON.readTree(body);
                assertEquals(RemoteExecutionClient.CANONICAL_PAYLOAD_TYPE, sent.path("payloadTypeId").asString());
                assertEquals(RemoteExecutionClient.TYPED_JSON_ENCODING, sent.path("payloadEncoding").asString());
                byte[] resp = "{\"status\":\"ADMITTED\",\"clientKey\":\"cli-key-1\",\"executionId\":\"exec-42\"}"
                    .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                exchange.getResponseBody().write(resp);
                exchange.close();
                return;
            }
            if ("GET".equals(exchange.getRequestMethod()) && path.equals(base + "/exec-42/status")) {
                byte[] resp = "{\"status\":\"COMPLETED\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, resp.length);
                exchange.getResponseBody().write(resp);
                exchange.close();
                return;
            }
            if ("GET".equals(exchange.getRequestMethod()) && path.equals(base + "/exec-42/result")) {
                String decodedJson = "{\"signal\":\"yellow\",\"status\":\"Publication behind main\"}";
                String inner = CliSupport.JSON.writeValueAsString(Map.of(
                    "canonicalTypeId", "ApplicationResult",
                    "typeExpressionFingerprint", "out-fp",
                    "catalogFingerprint", "cat-fp-9",
                    "encoding", RemoteExecutionClient.CANONICAL_JSON_ENCODING,
                    "encodingVersion", 1,
                    "payload", Base64.getEncoder().encodeToString(decodedJson.getBytes(StandardCharsets.UTF_8))));
                byte[] resp = CliSupport.JSON.writeValueAsBytes(Map.of(
                    "payloadTypeId", RemoteExecutionClient.CANONICAL_PAYLOAD_TYPE,
                    "payloadEncoding", RemoteExecutionClient.TYPED_JSON_ENCODING,
                    "payload", inner));
                exchange.sendResponseHeaders(200, resp.length);
                exchange.getResponseBody().write(resp);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();
        try {
            Path config = temporary.resolve("tpf-deploy.yaml");
            Files.writeString(config, """
                resolverProfiles:
                  default:
                    file: true
                environments:
                  staging:
                    resolverProfile: default
                    target:
                      type: remote-http
                      endpoint: http://127.0.0.1:%d
                      organization: org_1
                      application: allset
                      environment: staging
                      mode: MANAGED
                      credential: env:TPF_DEPLOY_TOKEN
                """.formatted(port));
            Path contract = temporary.resolve("pipeline-contract.json");
            Files.writeString(contract, """
                {
                  "schemaVersion": 3,
                  "pipelineId": "org.productset.app",
                  "contractVersion": "sha256:abc",
                  "contractHash": "sha256:def",
                  "platform": "FUNCTION",
                  "transport": "REST",
                  "module": "app",
                  "pluginHost": false,
                  "runtimeLayout": "PIPELINE_RUNTIME",
                  "steps": [],
                  "canonicalTypes": {
                    "ApplicationInput": {
                      "definitionFingerprint": "def-fp-9",
                      "runtimeClass": "org.productset.app.ApplicationInput"
                    }
                  },
                  "canonicalCatalogFingerprint": "cat-fp-9",
                  "rootBoundary": {
                    "inputCanonicalTypeId": "ApplicationInput",
                    "outputCanonicalTypeId": "ApplicationResult",
                    "schemaVersion": 1
                  }
                }
                """);
            Path inputFile = temporary.resolve("input.json");
            Files.writeString(inputFile, "{\"kind\":\"publication\",\"rawLines\":\"runtime\"}");

            StringWriter out = new StringWriter();
            StringWriter err = new StringWriter();
            var cmd = new CommandLine(new ExecuteCommand(ref -> Optional.of(new Credential.Bearer("exec-tok"))))
                .setOut(new PrintWriter(out))
                .setErr(new PrintWriter(err));
            int exit = cmd.execute(
                "staging",
                "--config", config.toString(),
                "--deployment-id", "dep_123",
                "--contract", contract.toString(),
                "--input-file", inputFile.toString(),
                "--idempotency-key", "cli-key-1",
                "--credential", "env:TPF_EXECUTE_TOKEN",
                "--output", "json");

            assertEquals(0, exit, err.toString());
            JsonNode json = CliSupport.JSON.readTree(out.toString());
            assertEquals("execute", json.path("operation").asString());
            assertEquals("exec-42", json.path("executionId").asString());
            assertEquals("COMPLETED", json.path("status").asString());
            assertEquals("yellow", json.path("result").path("signal").asString());
            assertTrue(json.path("result").path("status").asString().contains("Publication behind main"));
        } finally {
            server.stop(0);
        }
    }
}
