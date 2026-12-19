package org.pipelineframework.cli;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.deployment.core.DeploymentEngine;
import org.pipelineframework.deployment.core.EnvironmentCredentialResolver;
import org.pipelineframework.deployment.target.remote.RemoteArtifactUploader;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import picocli.CommandLine;

class RemoteWorkerDeployCommandTest {
    private static final ObjectMapper JSON = tools.jackson.databind.json.JsonMapper.builder().build();
    private static final String LAMBDA_HANDLER_JAR = "lib/io.quarkus.quarkus-amazon-lambda-http-3.39.2.jar";
    private static final String LAMBDA_HANDLER_CLASS_ENTRY =
        "io/quarkus/amazon/lambda/http/LambdaHttpHandler.class";
    @TempDir Path temporaryDirectory;

    @Test
    void endToEndWorkerBuildToDeployUploadsSynthesizesS3ReleasePollsAndEmitsLiveUrls() throws Exception {
        PipelineContractDescriptor contract = sampleContract("orders", "sha256:" + "a".repeat(64), "orders-worker");
        Path projectDir = temporaryDirectory.resolve("orders-service");
        Path targetDir = projectDir.resolve("target");
        Files.createDirectories(targetDir);
        Files.writeString(projectDir.resolve("pom.xml"), """
            <project>
              <modelVersion>4.0.0</modelVersion>
              <groupId>com.example</groupId>
              <artifactId>orders-worker-app</artifactId>
              <version>1.2.3</version>
            </project>
            """);
        Path workerZip = createQuarkusWorkerZip(targetDir.resolve("function.zip"), contract, LAMBDA_HANDLER_JAR);
        byte[] zipBytes = Files.readAllBytes(workerZip);
        byte[] sha256 = MessageDigest.getInstance("SHA-256").digest(zipBytes);
        String expectedDigest = "sha256:" + HexFormat.of().formatHex(sha256);
        String expectedChecksum = Base64.getEncoder().encodeToString(sha256);
        String secretToken = "tpf_tok_worker_e2e_secret";

        List<String> callOrder = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<String> putAuthHeader = new AtomicReference<>("UNSET");
        AtomicReference<byte[]> postedDescriptorBytes = new AtomicReference<>();
        AtomicInteger resumeCalls = new AtomicInteger();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/artifacts/presign", exchange -> {
            callOrder.add("presign");
            assertEquals("Bearer " + secretToken, exchange.getRequestHeaders().getFirst("Authorization"));
            JsonNode req = JSON.readTree(exchange.getRequestBody().readAllBytes());
            String reqArtifactId = req.path("artifactId").asString();
            String body = JSON.writeValueAsString(Map.of(
                "status", "UPLOAD_REQUIRED",
                "uploadUrl", "http://127.0.0.1:" + port + "/s3/put/" + reqArtifactId,
                "method", "PUT",
                "headers", Map.of(
                    "Content-Type", "application/zip",
                    "If-None-Match", "*",
                    "x-amz-checksum-sha256", expectedChecksum),
                "expiresAt", "2026-12-02T03:00:00Z",
                "artifactUri", "s3://tpf-bucket/tpf/releases/orders/hash/workers/" + reqArtifactId + "/function.zip",
                "bucket", "tpf-bucket",
                "key", "tpf/releases/orders/hash/workers/" + reqArtifactId + "/function.zip",
                "artifactDigest", expectedDigest,
                "contentLength", zipBytes.length));
            byte[] response = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/s3/put/", exchange -> {
            callOrder.add("s3-put");
            putAuthHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
            assertArrayEquals(zipBytes, exchange.getRequestBody().readAllBytes());
            exchange.getResponseHeaders().add("x-amz-version-id", "ver/99+a");
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments/dep-worker-1/resume", exchange -> {
            callOrder.add("resume");
            resumeCalls.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            byte[] response = ("{\"deploymentId\":\"dep-worker-1\",\"status\":\"ACTIVATED\",\"activationId\":\"act-99\","
                + "\"applicationId\":\"app-123\","
                + "\"executionApiPath\":\"/api/v1/organizations/acme/applications/orders/environments/staging/executions?deploymentId=dep-worker-1\","
                + "\"consoleExecutionPath\":\"/applications/app-123/deployments/dep-worker-1/executions\"}")
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            callOrder.add("deploy");
            assertEquals("MANAGED", exchange.getRequestHeaders().getFirst("X-TPF-Deployment-Mode"));
            postedDescriptorBytes.set(exchange.getRequestBody().readAllBytes());
            byte[] response = "{\"deploymentId\":\"dep-worker-1\",\"status\":\"WAITING_FOR_WORKER\",\"applicationId\":\"app-123\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            Path config = writeDeployConfig(port, "MANAGED");
            Path writtenRelease = temporaryDirectory.resolve("out/synthesized-release.json");
            var resolver = new EnvironmentCredentialResolver(Map.of("TPF_REMOTE_TOKEN", secretToken));

            StringWriter jsonOut = new StringWriter();
            StringWriter jsonErr = new StringWriter();
            int exitJson = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(jsonOut, true))
                .setErr(new PrintWriter(jsonErr, true))
                .execute("staging",
                    "--worker", workerZip.toString(),
                    "--release-version", "1.2.3-rc1",
                    "--write-release", writtenRelease.toString(),
                    "--config", config.toString(),
                    "--output", "json");

            assertEquals(0, exitJson, jsonErr.toString());
            assertEquals("", jsonErr.toString());
            assertEquals(List.of("presign", "s3-put", "deploy", "resume"), callOrder);
            assertEquals(null, putAuthHeader.get(), "S3 presigned PUT must never include Authorization header");

            String postedJson = new String(postedDescriptorBytes.get(), StandardCharsets.UTF_8);
            assertFalse(postedJson.contains("file://"), "Synthesized remote release must contain zero file:// URIs");
            assertArrayEquals(postedDescriptorBytes.get(), Files.readAllBytes(writtenRelease));

            PipelineReleaseDescriptor posted = PipelineJson.mapper().readValue(postedDescriptorBytes.get(), PipelineReleaseDescriptor.class);
            assertEquals(2, posted.schemaVersion());
            assertEquals("orders", posted.pipelineId());
            assertEquals("1.2.3-rc1", posted.releaseVersion());
            assertEquals("orders-worker-app", posted.compiledTruthArtifactId());
            assertEquals(1, posted.artifacts().size());
            assertEquals(
                "s3://tpf-bucket/tpf/releases/orders/hash/workers/orders-worker-app/function.zip?versionId=ver%2F99%2Ba",
                posted.artifacts().getFirst().uri());
            assertEquals(RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_PROFILE, posted.deployment().profile());
            assertEquals(1, posted.deployment().entries().size());
            assertEquals("orders-worker-app", posted.deployment().entries().getFirst().entryId());
            assertEquals("orders-worker", posted.deployment().entries().getFirst().runtimeId());
            assertEquals(".", posted.deployment().entries().getFirst().packagePath());
            assertEquals(LAMBDA_HANDLER_JAR, posted.deployment().entries().getFirst().entryPackagePath());
            assertEquals(RemoteWorkerReleaseBuilder.DEFAULT_ENTRY_CLASS, posted.deployment().entries().getFirst().entryClass());
            assertEquals(RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_TRIGGER, posted.deployment().entries().getFirst().trigger());

            JsonNode result = JSON.readTree(jsonOut.toString());
            assertEquals("ACTIVATED", result.path("status").asString());
            assertEquals("dep-worker-1", result.path("deploymentId").asString());
            assertEquals("app-123", result.path("applicationId").asString());
            assertEquals("1.2.3-rc1", result.path("releaseVersion").asString());
            assertEquals(
                "s3://tpf-bucket/tpf/releases/orders/hash/workers/orders-worker-app/function.zip?versionId=ver%2F99%2Ba",
                result.path("artifactUri").asString());
            assertEquals(
                "http://127.0.0.1:" + port
                    + "/api/v1/organizations/acme/applications/orders/environments/staging/executions?deploymentId=dep-worker-1",
                result.path("executionApiUrl").asString());
            assertEquals(
                "http://127.0.0.1:" + port + "/applications/app-123/deployments/dep-worker-1/executions",
                result.path("consoleExecutionUrl").asString());
            assertFalse(jsonOut.toString().contains(secretToken));

            callOrder.clear();
            StringWriter humanOut = new StringWriter();
            StringWriter humanErr = new StringWriter();
            int exitHuman = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(humanOut, true))
                .setErr(new PrintWriter(humanErr, true))
                .execute("staging",
                    "--worker", workerZip.toString(),
                    "--config", config.toString(),
                    "--output", "human");

            assertEquals(0, exitHuman, humanErr.toString());
            String expectedAutoVersion = "1.2.3-" + expectedDigest.substring("sha256:".length(), "sha256:".length() + 12);
            String[] lines = humanOut.toString().trim().split("\\R");
            assertEquals(3, lines.length, humanOut.toString());
            assertTrue(lines[0].startsWith("ACTIVATED deployment dep-worker-1 for orders/"), lines[0]);
            assertTrue(lines[0].contains("/" + expectedAutoVersion + " ("), lines[0]);
            assertEquals(
                "Execution API URL: http://127.0.0.1:" + port
                    + "/api/v1/organizations/acme/applications/orders/environments/staging/executions?deploymentId=dep-worker-1",
                lines[1]);
            assertEquals(
                "Console Execution URL: http://127.0.0.1:" + port
                    + "/applications/app-123/deployments/dep-worker-1/executions",
                lines[2]);
            assertFalse(humanOut.toString().contains(secretToken));

            callOrder.clear();
            StringWriter s3Out = new StringWriter();
            StringWriter s3Err = new StringWriter();
            int exitS3 = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(s3Out, true))
                .setErr(new PrintWriter(s3Err, true))
                .execute("staging",
                    "--release", writtenRelease.toString(),
                    "--config", config.toString(),
                    "--output", "json");
            assertEquals(0, exitS3, s3Err.toString());
            assertEquals(List.of("deploy", "resume"), callOrder);
            JsonNode s3Result = JSON.readTree(s3Out.toString());
            assertEquals("ACTIVATED", s3Result.path("status").asString());
            assertEquals("dep-worker-1", s3Result.path("deploymentId").asString());
            assertEquals(
                "http://127.0.0.1:" + port + "/applications/app-123/deployments/dep-worker-1/executions",
                s3Result.path("consoleExecutionUrl").asString());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void workerWithReleaseTemplateRewritesWithoutMutatingDiskPreservesCheckAndRejectsDrift() throws Exception {
        PipelineContractDescriptor contract = sampleContract("orders", "sha256:" + "c".repeat(64), "orders-worker");
        Path workerZip = createQuarkusWorkerZip(
            temporaryDirectory.resolve("function.zip"), contract, LAMBDA_HANDLER_JAR);
        String workerDigest = RemoteArtifactUploader.digestFile(workerZip).artifactDigest();

        PipelineReleaseDeployment.Check check = new PipelineReleaseDeployment.Check(
            "orders-entry",
            Map.of("payloadTypeId", "OrderInput", "payloadEncoding", "application/json", "payload", "{}"),
            Map.of("payloadTypeId", "OrderOutput", "payloadEncoding", "application/json", "payload", "{}"),
            30_000L);
        PipelineReleaseDescriptor template = new PipelineReleaseDescriptor(
            2,
            contract.pipelineId(),
            contract.contractVersion(),
            "2.0.0-template",
            "orders-artifact",
            List.of(new PipelineReleaseArtifactDescriptor(
                "orders-artifact",
                "lambda-zip",
                workerZip.toAbsolutePath().normalize().toUri().toASCIIString(),
                workerDigest,
                List.of("ProcessOrder"),
                List.of("local"))),
            new PipelineReleaseDeployment(
                RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_PROFILE,
                List.of(new PipelineReleaseDeployment.Entry(
                    "orders-entry",
                    "orders-artifact",
                    "orders-worker",
                    ".",
                    RemoteWorkerReleaseBuilder.DEFAULT_ENTRY_CLASS,
                    RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_TRIGGER,
                    List.of(),
                    LAMBDA_HANDLER_JAR)),
                List.of(),
                check));
        Path templatePath = temporaryDirectory.resolve("template-release.json");
        byte[] originalTemplateBytes = PipelineJson.mapper().writerWithDefaultPrettyPrinter().writeValueAsBytes(template);
        Files.write(templatePath, originalTemplateBytes);

        AtomicInteger httpCalls = new AtomicInteger();
        AtomicReference<String> uploadVersionId = new AtomicReference<>("v77");
        AtomicReference<Path> delayedOutputLink = new AtomicReference<>();
        AtomicReference<byte[]> postedBytes = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/artifacts/presign", exchange -> {
            httpCalls.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            if (delayedOutputLink.get() != null) {
                Files.createSymbolicLink(delayedOutputLink.get(), templatePath);
            }
            String body = JSON.writeValueAsString(Map.of(
                "status", "ALREADY_UPLOADED",
                "artifactUri", "s3://tpf-bucket/tpf/releases/orders/hash/orders-artifact/function.zip?versionId=v77",
                "versionId", uploadVersionId.get(),
                "artifactDigest", workerDigest,
                "contentLength", Files.size(workerZip)));
            byte[] response = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            httpCalls.incrementAndGet();
            postedBytes.set(exchange.getRequestBody().readAllBytes());
            byte[] response = "{\"deploymentId\":\"dep-tpl-1\",\"status\":\"ACTIVATED\",\"applicationId\":\"app-tpl\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            Path config = writeDeployConfig(port, "MANAGED");
            var resolver = new EnvironmentCredentialResolver(Map.of("TPF_REMOTE_TOKEN", "tpf_tok_tpl"));

            StringWriter out = new StringWriter();
            StringWriter err = new StringWriter();
            int exit = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(out, true))
                .setErr(new PrintWriter(err, true))
                .execute("staging",
                    "--worker", workerZip.toString(),
                    "--release", templatePath.toString(),
                    "--config", config.toString(),
                    "--output", "json");
            assertEquals(0, exit, err.toString());
            assertArrayEquals(originalTemplateBytes, Files.readAllBytes(templatePath), "Template file must NEVER be mutated");

            String postedJson = new String(postedBytes.get(), StandardCharsets.UTF_8);
            assertFalse(postedJson.contains("file://"));
            PipelineReleaseDescriptor posted = PipelineJson.mapper().readValue(postedBytes.get(), PipelineReleaseDescriptor.class);
            assertEquals("2.0.0-template", posted.releaseVersion());
            assertEquals("orders-artifact", posted.artifacts().getFirst().artifactId());
            assertEquals(
                "s3://tpf-bucket/tpf/releases/orders/hash/orders-artifact/function.zip?versionId=v77",
                posted.artifacts().getFirst().uri());
            assertEquals("orders-entry", posted.deployment().entries().getFirst().entryId());
            assertEquals(".", posted.deployment().entries().getFirst().packagePath());
            assertEquals(check, posted.deployment().check());

            httpCalls.set(0);
            StringWriter overwriteErr = new StringWriter();
            int overwriteExit = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(new StringWriter(), true))
                .setErr(new PrintWriter(overwriteErr, true))
                .execute("staging",
                    "--worker", workerZip.toString(),
                    "--release", templatePath.toString(),
                    "--write-release", templatePath.toString(),
                    "--config", config.toString());
            assertEquals(CliSupport.INVALID_INPUT, overwriteExit);
            assertEquals(0, httpCalls.get());
            assertTrue(overwriteErr.toString().contains("must not overwrite --release template in place"));
            assertArrayEquals(originalTemplateBytes, Files.readAllBytes(templatePath));

            Path lateOutput = temporaryDirectory.resolve("late-output.json");
            delayedOutputLink.set(lateOutput);
            String lateAliasError = executeExpectingFailure(resolver, "staging",
                "--worker", workerZip.toString(), "--release", templatePath.toString(),
                "--write-release", lateOutput.toString(), "--config", config.toString());
            assertTrue(lateAliasError.contains("must not overwrite --release"), lateAliasError);
            assertEquals(1, httpCalls.get(), "Must stop after upload without registering a release");
            assertArrayEquals(originalTemplateBytes, Files.readAllBytes(templatePath));
            delayedOutputLink.set(null);

            httpCalls.set(0);
            uploadVersionId.set(" ");
            Path unpinnedOutput = temporaryDirectory.resolve("unpinned-output.json");
            String versionError = executeExpectingFailure(resolver, "staging",
                "--worker", workerZip.toString(), "--release", templatePath.toString(),
                "--write-release", unpinnedOutput.toString(), "--config", config.toString());
            assertTrue(versionError.contains("no version ID"), versionError);
            assertEquals(1, httpCalls.get(), "Must stop after upload without registering a release");
            assertFalse(Files.exists(unpinnedOutput));
            uploadVersionId.set("v77");

            PipelineReleaseDescriptor driftedDigest = new PipelineReleaseDescriptor(
                2, contract.pipelineId(), contract.contractVersion(), "2.0.0-drift", "orders-artifact",
                List.of(new PipelineReleaseArtifactDescriptor(
                    "orders-artifact", "lambda-zip", workerZip.toUri().toASCIIString(),
                    "sha256:" + "f".repeat(64), List.of("ProcessOrder"), List.of("local"))),
                template.deployment());
            Path driftedDigestPath = temporaryDirectory.resolve("drifted-digest.json");
            Files.write(driftedDigestPath, PipelineJson.mapper().writeValueAsBytes(driftedDigest));

            httpCalls.set(0);
            StringWriter digestErr = new StringWriter();
            int digestExit = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(new StringWriter(), true))
                .setErr(new PrintWriter(digestErr, true))
                .execute("staging",
                    "--worker", workerZip.toString(),
                    "--release", driftedDigestPath.toString(),
                    "--config", config.toString());
            assertEquals(CliSupport.INVALID_INPUT, digestExit);
            assertEquals(0, httpCalls.get(), "Must fail locally before any HTTP call");
            assertTrue(digestErr.toString().contains("does not match release template digest"));

            PipelineReleaseDescriptor driftedContract = new PipelineReleaseDescriptor(
                2, contract.pipelineId(), "sha256:" + "e".repeat(64), "2.0.0-drift", "orders-artifact",
                template.artifacts(), template.deployment());
            Path driftedContractPath = temporaryDirectory.resolve("drifted-contract.json");
            Files.write(driftedContractPath, PipelineJson.mapper().writeValueAsBytes(driftedContract));

            httpCalls.set(0);
            StringWriter contractErr = new StringWriter();
            int contractExit = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(new StringWriter(), true))
                .setErr(new PrintWriter(contractErr, true))
                .execute("staging",
                    "--worker", workerZip.toString(),
                    "--release", driftedContractPath.toString(),
                    "--config", config.toString());
            assertEquals(CliSupport.INVALID_INPUT, contractExit);
            assertEquals(0, httpCalls.get(), "Must fail locally before any HTTP call");
            assertTrue(contractErr.toString().contains("does not match worker archive contractVersion"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void preFlightFailuresRejectUnsafeOrInvalidWorkersBeforeAnyHttpCall() throws Exception {
        PipelineContractDescriptor contract = sampleContract("orders", "sha256:" + "d".repeat(64), "orders-worker");
        AtomicInteger httpCalls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/", exchange -> {
            httpCalls.incrementAndGet();
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });
        server.start();
        try {
            Path managedConfig = writeDeployConfig(port, "MANAGED");
            Path selfManagedConfig = writeDeployConfig(port, "SELF_MANAGED");
            var resolver = new EnvironmentCredentialResolver(Map.of("TPF_REMOTE_TOKEN", "tpf_tok_preflight"));

            Path zipSlip = temporaryDirectory.resolve("zip-slip.zip");
            try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(zipSlip))) {
                out.putNextEntry(new ZipEntry("../evil.txt"));
                out.write("boom".getBytes(StandardCharsets.UTF_8));
                out.closeEntry();
            }
            String errZipSlip = executeExpectingFailure(resolver, "staging", "--worker", zipSlip.toString(), "--config", managedConfig.toString());
            assertTrue(errZipSlip.contains("zip-slip"), errZipSlip);
            assertEquals(0, httpCalls.get());

            Path missingContract = temporaryDirectory.resolve("missing-contract.zip");
            try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(missingContract))) {
                out.putNextEntry(new ZipEntry(LAMBDA_HANDLER_JAR));
                out.write(jarWithClass(LAMBDA_HANDLER_CLASS_ENTRY));
                out.closeEntry();
            }
            String errMissing = executeExpectingFailure(resolver, "staging", "--worker", missingContract.toString(), "--config", managedConfig.toString());
            assertTrue(errMissing.contains("META-INF/pipeline/pipeline-contract.json"), errMissing);
            assertEquals(0, httpCalls.get());

            Path shadowed = temporaryDirectory.resolve("shadowed.zip");
            try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(shadowed))) {
                out.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
                out.write(PipelineJson.mapper().writeValueAsBytes(contract));
                out.closeEntry();
                out.putNextEntry(new ZipEntry(LAMBDA_HANDLER_CLASS_ENTRY));
                out.write(new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE});
                out.closeEntry();
                out.putNextEntry(new ZipEntry(LAMBDA_HANDLER_JAR));
                out.write(jarWithClass(LAMBDA_HANDLER_CLASS_ENTRY));
                out.closeEntry();
            }
            String errShadow = executeExpectingFailure(resolver, "staging", "--worker", shadowed.toString(), "--config", managedConfig.toString());
            assertTrue(errShadow.contains("shadowed"), errShadow);
            assertEquals(0, httpCalls.get());

            for (boolean nested : List.of(false, true)) {
                Path malformed = temporaryDirectory.resolve("malformed-handler-" + nested + ".zip");
                try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(malformed))) {
                    out.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
                    out.write(PipelineJson.mapper().writeValueAsBytes(contract));
                    out.closeEntry();
                    out.putNextEntry(new ZipEntry(nested ? LAMBDA_HANDLER_JAR : LAMBDA_HANDLER_CLASS_ENTRY));
                    out.write(nested ? jarWithClass(LAMBDA_HANDLER_CLASS_ENTRY, new byte[] {0, 1, 2, 3})
                        : new byte[] {(byte) 0xCA, (byte) 0xFE});
                    out.closeEntry();
                }
                String error = executeExpectingFailure(resolver, "staging", "--worker", malformed.toString(),
                    "--config", managedConfig.toString());
                assertTrue(error.contains("Invalid handler class file signature"), error);
                assertEquals(0, httpCalls.get());
            }

            Path validWorker = createQuarkusWorkerZip(temporaryDirectory.resolve("valid.zip"), contract, LAMBDA_HANDLER_JAR);
            PipelineContractDescriptor otherContract = sampleContract("other-pipeline", "sha256:" + "9".repeat(64), "orders-worker");
            Path otherContractFile = temporaryDirectory.resolve("other-contract.json");
            Files.write(otherContractFile, PipelineJson.mapper().writeValueAsBytes(otherContract));
            String errContract = executeExpectingFailure(resolver, "staging",
                "--worker", validWorker.toString(),
                "--contract", otherContractFile.toString(),
                "--config", managedConfig.toString());
            assertTrue(errContract.contains("--contract does not match"), errContract);
            assertEquals(0, httpCalls.get());

            String errCombined = executeExpectingFailure(resolver, "staging",
                "--worker", validWorker.toString(),
                "--artifact", "worker=" + validWorker,
                "--config", managedConfig.toString());
            assertTrue(errCombined.contains("--worker cannot be combined with --artifact"), errCombined);
            assertEquals(0, httpCalls.get());

            String errMode = executeExpectingFailure(resolver, "staging",
                "--worker", validWorker.toString(),
                "--config", selfManagedConfig.toString());
            assertTrue(errMode.contains("MANAGED"), errMode);
            assertEquals(0, httpCalls.get());

            PipelineReleaseDescriptor mixed = new PipelineReleaseDescriptor(
                2, contract.pipelineId(), contract.contractVersion(), "1.0.0", "compiled-truth",
                List.of(
                    new PipelineReleaseArtifactDescriptor("compiled-truth", "compiled-truth",
                        "file:///tmp/truth.jar", "sha256:" + "1".repeat(64), List.of(), List.of()),
                    new PipelineReleaseArtifactDescriptor("worker", "lambda-zip",
                        "s3://tpf-bucket/key/function.zip", "sha256:" + "2".repeat(64), List.of("ProcessOrder"), List.of("local"))),
                new PipelineReleaseDeployment(
                    RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_PROFILE,
                    List.of(new PipelineReleaseDeployment.Entry(
                        "worker", "worker", "orders-worker", ".", RemoteWorkerReleaseBuilder.DEFAULT_ENTRY_CLASS,
                        RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_TRIGGER, List.of(), LAMBDA_HANDLER_JAR)),
                    List.of(), null));
            Path mixedRelease = temporaryDirectory.resolve("mixed-release.json");
            Files.write(mixedRelease, PipelineJson.mapper().writeValueAsBytes(mixed));
            String errMixed = executeExpectingFailure(resolver, "staging",
                "--release", mixedRelease.toString(),
                "--config", managedConfig.toString());
            assertTrue(errMixed.contains("all artifacts to use s3:// URIs"), errMixed);
            assertEquals(0, httpCalls.get());

            Path localConfig = temporaryDirectory.resolve("tpf-deploy-local.yaml");
            Files.writeString(localConfig, """
                resolverProfiles:
                  default:
                    file: true
                environments:
                  local:
                    resolverProfile: default
                    target:
                      type: local-process
                      command: ["echo", "unused"]
                """);
            PipelineReleaseDescriptor pureS3 = new PipelineReleaseDescriptor(
                2, contract.pipelineId(), contract.contractVersion(), "1.0.0", "worker",
                List.of(new PipelineReleaseArtifactDescriptor("worker", "lambda-zip",
                    "s3://tpf-bucket/key/function.zip?versionId=v1", "sha256:" + "2".repeat(64),
                    List.of("ProcessOrder"), List.of("local"))),
                new PipelineReleaseDeployment(
                    RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_PROFILE,
                    List.of(new PipelineReleaseDeployment.Entry(
                        "worker", "worker", "orders-worker", ".", RemoteWorkerReleaseBuilder.DEFAULT_ENTRY_CLASS,
                        RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_TRIGGER, List.of(), LAMBDA_HANDLER_JAR)),
                    List.of(), null));
            Path pureS3Release = temporaryDirectory.resolve("pure-s3-release.json");
            Files.write(pureS3Release, PipelineJson.mapper().writeValueAsBytes(pureS3));
            String errLocalS3 = executeExpectingFailure(resolver, "local",
                "--release", pureS3Release.toString(),
                "--config", localConfig.toString());
            assertTrue(errLocalS3.contains("supported only for remote-http"), errLocalS3);
            assertEquals(0, httpCalls.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void nestedPackagePathTemplateAndCanonicalContractOverrideMatchSucceed() throws Exception {
        PipelineContractDescriptor contract = sampleContract("orders", "sha256:" + "7".repeat(64), "orders-worker");
        String nestedPackageJar = "lib/orders-app-1.0.0.jar";
        Path workerZip = temporaryDirectory.resolve("nested-package-function.zip");
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(workerZip))) {
            out.putNextEntry(new ZipEntry(nestedPackageJar));
            ByteArrayOutputStream appJar = new ByteArrayOutputStream();
            try (ZipOutputStream jar = new ZipOutputStream(appJar)) {
                jar.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
                jar.write(PipelineJson.mapper().writeValueAsBytes(contract));
                jar.closeEntry();
            }
            out.write(appJar.toByteArray());
            out.closeEntry();

            out.putNextEntry(new ZipEntry(LAMBDA_HANDLER_JAR));
            out.write(jarWithClass(LAMBDA_HANDLER_CLASS_ENTRY));
            out.closeEntry();
        }
        String workerDigest = RemoteArtifactUploader.digestFile(workerZip).artifactDigest();

        @SuppressWarnings("unchecked")
        Map<String, Object> contractMap = PipelineJson.mapper().convertValue(contract, Map.class);
        List<String> reversedKeys = new ArrayList<>(contractMap.keySet());
        Collections.reverse(reversedKeys);
        Map<String, Object> reorderedContract = new LinkedHashMap<>();
        for (String key : reversedKeys) {
            reorderedContract.put(key, contractMap.get(key));
        }
        Path reorderedContractFile = temporaryDirectory.resolve("reordered-contract.json");
        Files.writeString(reorderedContractFile,
            PipelineJson.mapper().writerWithDefaultPrettyPrinter().writeValueAsString(reorderedContract));

        PipelineReleaseDescriptor template = new PipelineReleaseDescriptor(
            2, contract.pipelineId(), contract.contractVersion(), "3.0.0-nested", "nested-worker",
            List.of(new PipelineReleaseArtifactDescriptor(
                "nested-worker", "lambda-zip", workerZip.toUri().toASCIIString(),
                workerDigest, List.of("ProcessOrder"), List.of("local"))),
            new PipelineReleaseDeployment(
                RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_PROFILE,
                List.of(new PipelineReleaseDeployment.Entry(
                    "nested-entry", "nested-worker", "orders-worker", nestedPackageJar,
                    RemoteWorkerReleaseBuilder.DEFAULT_ENTRY_CLASS,
                    RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_TRIGGER, List.of(), LAMBDA_HANDLER_JAR)),
                List.of(), null));
        Path templatePath = temporaryDirectory.resolve("nested-template.json");
        Files.write(templatePath, PipelineJson.mapper().writeValueAsBytes(template));

        RemoteWorkerReleaseBuilder.PreparedRemoteWorker prepared = new RemoteWorkerReleaseBuilder().prepare(
            new RemoteWorkerReleaseBuilder.BuildOptions(
                workerZip, templatePath, reorderedContractFile, null, null, null, null));

        assertEquals("nested-worker", prepared.artifactId());
        assertEquals("nested-entry", prepared.entryId());
        assertEquals("3.0.0-nested", prepared.releaseVersion());
        PipelineReleaseDescriptor remote = prepared.buildRemoteDescriptor("s3://tpf-bucket/nested/function.zip?versionId=v3");
        assertEquals(nestedPackageJar, remote.deployment().entries().getFirst().packagePath());
        assertEquals(LAMBDA_HANDLER_JAR, remote.deployment().entries().getFirst().entryPackagePath());
        assertEquals("s3://tpf-bucket/nested/function.zip?versionId=v3", remote.artifacts().getFirst().uri());

        RemoteWorkerReleaseBuilder.PreparedRemoteWorker discovered = new RemoteWorkerReleaseBuilder().prepare(
            new RemoteWorkerReleaseBuilder.BuildOptions(
                workerZip, null, reorderedContractFile, "3.0.1-auto", "nested-auto", null, null));
        PipelineReleaseDescriptor discoveredRemote =
            discovered.buildRemoteDescriptor("s3://worker-builds.123/tpf/releases/nested/function.zip?versionId=v4");
        assertEquals(nestedPackageJar, discoveredRemote.deployment().entries().getFirst().packagePath());
        var loadedNumericBucket = DeploymentEngine.loadRemoteS3Release(
            discovered.buildRemoteReleaseBytes("s3://worker-builds.123/tpf/releases/nested/function.zip?versionId=v4"),
            discovered.contract());
        assertEquals("s3://worker-builds.123/tpf/releases/nested/function.zip?versionId=v4",
            loadedNumericBucket.descriptor().artifacts().getFirst().uri());

        Path ambiguousZip = temporaryDirectory.resolve("ambiguous-truth.zip");
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(ambiguousZip))) {
            out.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
            out.write(PipelineJson.mapper().writeValueAsBytes(contract));
            out.closeEntry();
            out.putNextEntry(new ZipEntry(nestedPackageJar));
            ByteArrayOutputStream appJar = new ByteArrayOutputStream();
            try (ZipOutputStream jar = new ZipOutputStream(appJar)) {
                jar.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
                jar.write(PipelineJson.mapper().writeValueAsBytes(contract));
                jar.closeEntry();
            }
            out.write(appJar.toByteArray());
            out.closeEntry();
            out.putNextEntry(new ZipEntry(LAMBDA_HANDLER_JAR));
            out.write(jarWithClass(LAMBDA_HANDLER_CLASS_ENTRY));
            out.closeEntry();
        }
        IllegalArgumentException ambiguous = org.junit.jupiter.api.Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> new RemoteWorkerReleaseBuilder().prepare(
                new RemoteWorkerReleaseBuilder.BuildOptions(ambiguousZip, null, null, "1.0.0", "w", null, null)));
        assertTrue(ambiguous.getMessage().contains("Ambiguous compiled truth"), ambiguous.getMessage());
    }

    @Test
    void writeReleaseRejectsSameFileAsWorkerOrSymlinkToTemplateBeforeNetwork() throws Exception {
        PipelineContractDescriptor contract = sampleContract("orders", "sha256:" + "8".repeat(64), "orders-worker");
        Path workerZip = createQuarkusWorkerZip(temporaryDirectory.resolve("samefile-function.zip"), contract, LAMBDA_HANDLER_JAR);
        Path templatePath = temporaryDirectory.resolve("samefile-template.json");
        Files.writeString(templatePath, "{}");
        Path templateSymlink = Files.createSymbolicLink(temporaryDirectory.resolve("template-link.json"), templatePath);

        AtomicInteger httpCalls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            httpCalls.incrementAndGet();
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });
        server.start();
        try {
            Path config = writeDeployConfig(server.getAddress().getPort(), "MANAGED");
            var resolver = new EnvironmentCredentialResolver(Map.of("TPF_REMOTE_TOKEN", "tok"));

            String errWorker = executeExpectingFailure(resolver, "staging",
                "--worker", workerZip.toString(),
                "--write-release", workerZip.toString(),
                "--config", config.toString());
            assertTrue(errWorker.contains("must not overwrite --worker"), errWorker);

            String errSymlink = executeExpectingFailure(resolver, "staging",
                "--worker", workerZip.toString(),
                "--release", templatePath.toString(),
                "--write-release", templateSymlink.toString(),
                "--config", config.toString());
            assertTrue(errSymlink.contains("must not overwrite --release"), errSymlink);

            String errConfig = executeExpectingFailure(resolver, "staging",
                "--worker", workerZip.toString(),
                "--write-release", config.toString(),
                "--config", config.toString());
            assertTrue(errConfig.contains("must not overwrite --config"), errConfig);

            Path contractFile = temporaryDirectory.resolve("samefile-contract.json");
            Files.write(contractFile, PipelineJson.mapper().writeValueAsBytes(contract));
            String errContract = executeExpectingFailure(resolver, "staging",
                "--worker", workerZip.toString(),
                "--contract", contractFile.toString(),
                "--write-release", contractFile.toString(),
                "--config", config.toString());
            assertTrue(errContract.contains("must not overwrite --contract"), errContract);

            String workerDigest = RemoteArtifactUploader.digestFile(workerZip).artifactDigest();
            PipelineReleaseDescriptor badRetainedS3 = new PipelineReleaseDescriptor(
                2, contract.pipelineId(), contract.contractVersion(), "1.0.0", "orders-worker",
                List.of(
                    new PipelineReleaseArtifactDescriptor("orders-worker", "lambda-zip",
                        workerZip.toUri().toASCIIString(), workerDigest, List.of("ProcessOrder"), List.of("local")),
                    new PipelineReleaseArtifactDescriptor("helper-s3", "jar",
                        "s3://tpf-bucket/tpf/releases/p1/helper.jar?foo=bar", "sha256:" + "3".repeat(64),
                        List.of(), List.of())),
                new PipelineReleaseDeployment(
                    RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_PROFILE,
                    List.of(new PipelineReleaseDeployment.Entry(
                        "orders-worker", "orders-worker", "orders-worker", ".",
                        RemoteWorkerReleaseBuilder.DEFAULT_ENTRY_CLASS,
                        RemoteWorkerReleaseBuilder.MANAGED_REST_WORKER_TRIGGER, List.of(), LAMBDA_HANDLER_JAR)),
                    List.of(), null));
            Path badRetainedTemplate = temporaryDirectory.resolve("bad-retained-s3.json");
            Files.write(badRetainedTemplate, PipelineJson.mapper().writeValueAsBytes(badRetainedS3));
            String errRetainedS3 = executeExpectingFailure(resolver, "staging",
                "--worker", workerZip.toString(),
                "--release", badRetainedTemplate.toString(),
                "--config", config.toString());
            assertTrue(errRetainedS3.contains("Unsupported query string in s3:// URI"), errRetainedS3);
            assertEquals(0, httpCalls.get());
        } finally {
            server.stop(0);
        }
    }

    private String executeExpectingFailure(EnvironmentCredentialResolver resolver, String... args) {
        StringWriter out = new StringWriter();
        StringWriter err = new StringWriter();
        int exit = new CommandLine(new DeployCommand(resolver))
            .setOut(new PrintWriter(out, true))
            .setErr(new PrintWriter(err, true))
            .execute(args);
        assertTrue(exit != 0, "Expected non-zero exit code, stdout=" + out + ", stderr=" + err);
        return err.toString();
    }

    private Path writeDeployConfig(int port, String mode) throws IOException {
        Path config = temporaryDirectory.resolve("tpf-deploy-" + mode + ".yaml");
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
                  organization: acme
                  application: orders
                  environment: staging
                  mode: %s
                  credential: env:TPF_REMOTE_TOKEN
                  pollIntervalSeconds: 1
                  timeoutSeconds: 30
            """.formatted(port, mode));
        return config;
    }

    private static PipelineContractDescriptor sampleContract(String pipelineId, String contractVersion, String module) {
        PipelineBundleStepDescriptor step = new PipelineBundleStepDescriptor(
            0, "ProcessOrder", "SERVICE", "ONE_TO_ONE", "OrderInput", "OrderOutput",
            "com.example.ProcessOrderService", "com.example.ProcessOrderClient", Map.of(), Map.of());
        Map<String, Map<String, Object>> canonicalTypes = new LinkedHashMap<>();
        canonicalTypes.put("OrderInput", Map.of("type", "object"));
        canonicalTypes.put("OrderOutput", Map.of("type", "object"));
        return new PipelineContractDescriptor(
            PipelineContractDescriptor.CURRENT_SCHEMA_VERSION,
            pipelineId,
            contractVersion,
            contractVersion.substring("sha256:".length()),
            "FUNCTION",
            "REST",
            module,
            false,
            "monolith",
            List.of(step),
            new PipelineBundleCapabilities(true, List.of()),
            canonicalTypes,
            "sha256:" + "b".repeat(64));
    }

    private static Path createQuarkusWorkerZip(Path target, PipelineContractDescriptor contract, String handlerJarPath)
        throws IOException {
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(target))) {
            out.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
            out.write(PipelineJson.mapper().writeValueAsBytes(contract));
            out.closeEntry();

            out.putNextEntry(new ZipEntry(handlerJarPath));
            out.write(jarWithClass(LAMBDA_HANDLER_CLASS_ENTRY));
            out.closeEntry();
        }
        return target;
    }

    private static byte[] jarWithClass(String classEntryName) throws IOException {
        return jarWithClass(classEntryName, new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE});
    }

    private static byte[] jarWithClass(String classEntryName, byte[] classBytes) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (ZipOutputStream jar = new ZipOutputStream(buffer)) {
            jar.putNextEntry(new ZipEntry(classEntryName));
            jar.write(classBytes);
            jar.closeEntry();
        }
        return buffer.toByteArray();
    }
}
