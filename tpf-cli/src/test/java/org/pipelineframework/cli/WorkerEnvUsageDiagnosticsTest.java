package org.pipelineframework.cli;

import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.deployment.core.EnvironmentCredentialResolver;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import picocli.CommandLine;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerEnvUsageDiagnosticsTest {
    private static final ObjectMapper JSON = tools.jackson.databind.json.JsonMapper.builder().build();

    @Test
    void detectsSystemGetenvInCodeWhileIgnoringCommentsAndStringLiterals() {
        String source = """
            package com.example.worker;

            class ExampleStep {
                // Do not call System.getenv("COMMENTED_OUT")
                /* Multi-line comment:
                   System.getenv("BLOCK_COMMENTED")
                 */
                String doc = "Use @ConfigProperty instead of System.getenv(\\"LITERAL\\")";
                String block = \"\"\"
                    System.getenv("TEXT_BLOCK")
                    \"\"\";

                String readSecret() {
                    String a = System.getenv("OPENAI_API_KEY");
                    return System . getenv ( );
                }
            }
            """;

        List<Integer> lines = WorkerEnvUsageDiagnostics.findSystemGetenvLines(source);
        assertEquals(List.of(14, 15), lines);
    }

    @Test
    void handlesEscapedTripleQuotesInJavaTextBlocksAndDetectsFollowingGetenv() {
        String source = """
            class TextBlockEscapeStep {
                String doc = \"\"\"
                    escaped delimiter \\\"\"\"
                    still inside text block: System.getenv("INSIDE_TEXT_BLOCK")
                    escaped backslash before real close \\\\\"\"\";

                String readSecret() {
                    return System.getenv("REAL_SECRET_AFTER_TEXT_BLOCK");
                }
            }
            """;
        assertTrue(source.contains("\\\"\"\""));

        List<Integer> lines = WorkerEnvUsageDiagnostics.findSystemGetenvLines(source);
        assertEquals(List.of(8), lines);
    }

    @Test
    void detectsMultiLineSystemGetenvCallsWithAccurateStartLine() {
        String source = """
            class MultiLineStep {
                String a() {
                    return System
                        .getenv("MULTI_LINE_1");
                }

                String b() {
                    return System
                        /* comment between receiver and method */
                        .
                        getenv
                        ("MULTI_LINE_2");
                }
            }
            """;

        List<Integer> lines = WorkerEnvUsageDiagnostics.findSystemGetenvLines(source);
        assertEquals(List.of(3, 8), lines);
    }

    @Test
    void ignoresUnreadableSubdirectoriesWithoutThrowingAndStillScansReadableSiblings(@TempDir Path tempDir)
        throws Exception {
        Files.writeString(tempDir.resolve("pom.xml"), "<project><artifactId>unreadable-test</artifactId></project>");
        Path readableDir = tempDir.resolve(Path.of("src", "main", "java", "com", "example", "readable"));
        Path unreadableDir = tempDir.resolve(Path.of("src", "main", "java", "com", "example", "unreadable"));
        Files.createDirectories(readableDir);
        Files.createDirectories(unreadableDir);
        Files.writeString(readableDir.resolve("ReadableStep.java"), """
            package com.example.readable;
            class ReadableStep {
                String key() { return System.getenv("READABLE_KEY"); }
            }
            """);
        Files.writeString(unreadableDir.resolve("HiddenStep.java"), """
            package com.example.unreadable;
            class HiddenStep {
                String key() { return System.getenv("HIDDEN_KEY"); }
            }
            """);

        Set<PosixFilePermission> originalPermissions;
        try {
            originalPermissions = Files.getPosixFilePermissions(unreadableDir);
            Files.setPosixFilePermissions(unreadableDir, PosixFilePermissions.fromString("---------"));
        } catch (UnsupportedOperationException e) {
            Assumptions.abort("POSIX file permissions are not supported on this filesystem");
            return;
        }
        try {
            // Skip when running as a privileged user (e.g. root) that bypasses chmod 000.
            Assumptions.assumeFalse(Files.isReadable(unreadableDir),
                "Current user can still read chmod 000 directory");

            List<WorkerEnvUsageDiagnostics.Finding> findings = WorkerEnvUsageDiagnostics.scanProjectRoot(tempDir);
            assertEquals(1, findings.size());
            assertEquals(Path.of("src", "main", "java", "com", "example", "readable", "ReadableStep.java"),
                findings.getFirst().relativePath());
            assertEquals(3, findings.getFirst().lineNumber());
        } finally {
            Files.setPosixFilePermissions(unreadableDir, originalPermissions);
        }
    }

    @Test
    void skipsSymbolicLinksPointingOutsideProjectRoot(@TempDir Path workspace) throws Exception {
        Path projectDir = workspace.resolve("worker-project");
        Path outsideDir = workspace.resolve("outside");
        Path srcDir = projectDir.resolve(Path.of("src", "main", "java", "com", "example"));
        Files.createDirectories(srcDir);
        Files.createDirectories(outsideDir);
        Files.writeString(projectDir.resolve("pom.xml"), "<project><artifactId>symlink-test</artifactId></project>");
        Files.writeString(srcDir.resolve("CleanStep.java"), """
            package com.example;
            class CleanStep {
                String ok() { return "clean"; }
            }
            """);
        Path outsideFile = outsideDir.resolve("ExternalSecret.java");
        Files.writeString(outsideFile, """
            class ExternalSecret {
                String key() { return System.getenv("OUTSIDE_SECRET"); }
            }
            """);
        try {
            Files.createSymbolicLink(srcDir.resolve("LinkedExternal.java"), outsideFile);
            Files.createSymbolicLink(srcDir.resolve("linked-outside-dir"), outsideDir);
        } catch (UnsupportedOperationException | IOException e) {
            Assumptions.abort("Symbolic links are not supported in this environment: " + e.getMessage());
            return;
        }

        List<WorkerEnvUsageDiagnostics.Finding> findings = WorkerEnvUsageDiagnostics.scanProjectRoot(projectDir);
        assertTrue(findings.isEmpty(), "Expected external symlinks to be skipped, found: " + findings);
    }

    @Test
    void deployCommandWithWorkerAndJsonOutputEmitsWarningToStderrWhileKeepingStdoutCleanJson(@TempDir Path tempDir)
        throws Exception {
        Path projectDir = tempDir.resolve("orders-service");
        Path srcDir = projectDir.resolve(Path.of("src", "main", "java", "com", "example"));
        Path targetDir = projectDir.resolve("target");
        Files.createDirectories(srcDir);
        Files.createDirectories(targetDir);
        Files.writeString(projectDir.resolve("pom.xml"), """
            <project>
              <modelVersion>4.0.0</modelVersion>
              <groupId>com.example</groupId>
              <artifactId>orders-worker-app</artifactId>
              <version>1.0.0</version>
            </project>
            """);
        Files.writeString(srcDir.resolve("ProcessOrderService.java"), """
            package com.example;

            class ProcessOrderService {
                String apiKey() {
                    return System
                        .getenv("ORDERS_API_KEY");
                }
            }
            """);

        PipelineBundleStepDescriptor step = new PipelineBundleStepDescriptor(
            0, "ProcessOrder", "SERVICE", "ONE_TO_ONE", "OrderInput", "OrderOutput",
            "com.example.ProcessOrderService", "com.example.ProcessOrderClient", Map.of(), Map.of());
        Map<String, Map<String, Object>> canonicalTypes = new LinkedHashMap<>();
        canonicalTypes.put("OrderInput", Map.of("type", "object"));
        canonicalTypes.put("OrderOutput", Map.of("type", "object"));
        String contractVersion = "sha256:" + "a".repeat(64);
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            PipelineContractDescriptor.CURRENT_SCHEMA_VERSION,
            "orders",
            contractVersion,
            contractVersion.substring("sha256:".length()),
            "FUNCTION",
            "REST",
            "orders-worker",
            false,
            "monolith",
            List.of(step),
            new PipelineBundleCapabilities(true, List.of()),
            canonicalTypes,
            "sha256:" + "b".repeat(64));

        Path workerZip = targetDir.resolve("function.zip");
        ByteArrayOutputStream handlerJar = new ByteArrayOutputStream();
        try (ZipOutputStream jar = new ZipOutputStream(handlerJar)) {
            jar.putNextEntry(new ZipEntry("io/quarkus/amazon/lambda/http/LambdaHttpHandler.class"));
            jar.write(new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE});
            jar.closeEntry();
        }
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(workerZip))) {
            out.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
            out.write(PipelineJson.mapper().writeValueAsBytes(contract));
            out.closeEntry();
            out.putNextEntry(new ZipEntry("lib/io.quarkus.quarkus-amazon-lambda-http-3.39.2.jar"));
            out.write(handlerJar.toByteArray());
            out.closeEntry();
        }

        byte[] zipBytes = Files.readAllBytes(workerZip);
        byte[] sha256 = MessageDigest.getInstance("SHA-256").digest(zipBytes);
        String expectedDigest = "sha256:" + HexFormat.of().formatHex(sha256);
        String expectedChecksum = Base64.getEncoder().encodeToString(sha256);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/artifacts/presign", exchange -> {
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
                "expiresAt", "2026-12-25T23:59:59Z",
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
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().add("x-amz-version-id", "ver-1");
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments/dep-1/resume", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] response = "{\"deploymentId\":\"dep-1\",\"status\":\"ACTIVATED\",\"activationId\":\"act-1\",\"applicationId\":\"app-1\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] response = "{\"deploymentId\":\"dep-1\",\"status\":\"WAITING_FOR_WORKER\",\"applicationId\":\"app-1\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            Path config = tempDir.resolve("tpf-deploy.yaml");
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
                      mode: MANAGED
                      credential: env:TPF_REMOTE_TOKEN
                      pollIntervalSeconds: 1
                      timeoutSeconds: 30
                """.formatted(port));

            var resolver = new EnvironmentCredentialResolver(Map.of("TPF_REMOTE_TOKEN", "tpf_tok_test"));
            StringWriter stdout = new StringWriter();
            StringWriter stderr = new StringWriter();
            int exit = new CommandLine(new DeployCommand(resolver))
                .setOut(new PrintWriter(stdout, true))
                .setErr(new PrintWriter(stderr, true))
                .execute("staging",
                    "--worker", workerZip.toString(),
                    "--release-version", "1.0.0",
                    "--config", config.toString(),
                    "--output", "json");

            assertEquals(0, exit, stderr.toString());

            String stdoutText = stdout.toString();
            assertFalse(stdoutText.contains("Warning:"), "stdout must not contain warnings: " + stdoutText);
            assertFalse(stdoutText.contains("System.getenv"), "stdout must not contain getenv warning: " + stdoutText);
            JsonNode payload = JSON.readTree(stdoutText);
            assertEquals("deploy", payload.path("operation").asString());
            assertEquals("ACTIVATED", payload.path("status").asString());

            String stderrText = stderr.toString();
            assertTrue(stderrText.contains("Warning: Found System.getenv(...) in worker Java source:"), stderrText);
            assertTrue(stderrText.contains("src/main/java/com/example/ProcessOrderService.java:5"), stderrText);
            assertTrue(stderrText.contains("MicroProfile Config"), stderrText);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void emitsNonBlockingMicroProfileConfigWarningFromAdjacentWorkerProject(@TempDir Path tempDir) throws Exception {
        Files.writeString(tempDir.resolve("pom.xml"), "<project><artifactId>demo-worker</artifactId></project>");
        Path srcDir = tempDir.resolve(Path.of("src", "main", "java", "com", "example"));
        Files.createDirectories(srcDir);
        Files.writeString(srcDir.resolve("ProcessFetchService.java"), """
            package com.example;

            class ProcessFetchService {
                String apiKey() {
                    return System.getenv("OPENAI_API_KEY");
                }
            }
            """);
        Path workerZip = tempDir.resolve(Path.of("target", "function.zip"));
        Files.createDirectories(workerZip.getParent());
        Files.write(workerZip, new byte[] {0x50, 0x4b});

        StringWriter stderr = new StringWriter();
        WorkerEnvUsageDiagnostics.warnIfSystemGetenvUsed(workerZip, new PrintWriter(stderr, true));

        String output = stderr.toString();
        assertTrue(output.contains("Warning: Found System.getenv(...) in worker Java source:"));
        assertTrue(output.contains("src/main/java/com/example/ProcessFetchService.java:5"));
        assertTrue(output.contains("@ConfigProperty"));
        assertTrue(output.contains("ConfigProvider.getConfig()"));
        assertTrue(output.contains("MicroProfile Config"));
    }

    @Test
    void emitsNothingWhenProjectUsesMicroProfileConfigOrHasNoAdjacentSources(@TempDir Path tempDir) throws Exception {
        Files.writeString(tempDir.resolve("pom.xml"), "<project><artifactId>clean-worker</artifactId></project>");
        Path srcDir = tempDir.resolve(Path.of("src", "main", "java", "com", "example"));
        Files.createDirectories(srcDir);
        Files.writeString(srcDir.resolve("CleanStep.java"), """
            package com.example;
            import org.eclipse.microprofile.config.inject.ConfigProperty;

            class CleanStep {
                @ConfigProperty(name = "OPENAI_API_KEY")
                String apiKey;
            }
            """);
        Path workerZip = tempDir.resolve(Path.of("target", "function.zip"));
        Files.createDirectories(workerZip.getParent());
        Files.write(workerZip, new byte[] {0x50, 0x4b});

        StringWriter stderr = new StringWriter();
        WorkerEnvUsageDiagnostics.warnIfSystemGetenvUsed(workerZip, new PrintWriter(stderr, true));
        assertEquals("", stderr.toString());

        Path standaloneZip = tempDir.resolve("standalone.zip");
        Files.write(standaloneZip, new byte[] {0x50, 0x4b});
        WorkerEnvUsageDiagnostics.warnIfSystemGetenvUsed(standaloneZip, new PrintWriter(stderr, true));
        assertEquals("", stderr.toString());
    }

    @Test
    void remoteWorkerReleaseBuilderAcceptsStandardWorkerZipWithRuntimeAwsConfigFactoryAndStreamHandler(
        @TempDir Path tempDir
    ) throws Exception {
        Path workerZip = tempDir.resolve(Path.of("target", "function.zip"));
        Files.createDirectories(workerZip.getParent());
        byte[] classMagic = new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE, 0, 0, 0, 65};
        String contractJson = """
            {
              "schemaVersion": 1,
              "pipelineId": "orders",
              "contractVersion": "1.0.0",
              "contractHash": "sha256:0000000000000000000000000000000000000000000000000000000000000000",
              "platform": "FUNCTION",
              "transport": "REST",
              "module": "orders-worker",
              "pluginHost": false,
              "runtimeLayout": "monolith",
              "steps": [
                {
                  "index": 0,
                  "authoredName": "Score",
                  "kind": "service",
                  "cardinality": "ONE_TO_ONE",
                  "inputTypeId": "com.example.OrderIn",
                  "outputTypeId": "com.example.OrderOut",
                  "runtimeClass": "com.example.ScoreRuntime",
                  "clientClass": "com.example.ScoreClient"
                }
              ],
              "capabilities": {
                "localTransitionExecution": true,
                "transitionWorkerProtocols": ["rest"]
              },
              "canonicalTypes": {
                "com.example.OrderIn": {"kind": "record"},
                "com.example.OrderOut": {"kind": "record"}
              }
            }
            """;
        try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(workerZip))) {
            zip.putNextEntry(new ZipEntry("META-INF/pipeline/pipeline-contract.json"));
            zip.write(contractJson.getBytes(StandardCharsets.UTF_8));
            zip.closeEntry();

            zip.putNextEntry(new ZipEntry("META-INF/services/io.smallrye.config.ConfigSourceFactory"));
            zip.write("org.pipelineframework.aws.durable.AwsDurablePinnedWorkerConfigSourceFactory\n"
                .getBytes(StandardCharsets.UTF_8));
            zip.closeEntry();

            zip.putNextEntry(new ZipEntry("io/quarkus/amazon/lambda/http/LambdaHttpHandler.class"));
            zip.write(classMagic);
            zip.closeEntry();

            zip.putNextEntry(new ZipEntry("org/pipelineframework/aws/durable/AwsDurableBoundedWorkerStreamHandler.class"));
            zip.write(classMagic);
            zip.closeEntry();

            zip.putNextEntry(new ZipEntry("org/pipelineframework/aws/durable/AwsDurablePinnedWorkerConfigSourceFactory.class"));
            zip.write(classMagic);
            zip.closeEntry();
        }

        RemoteWorkerReleaseBuilder.PreparedRemoteWorker prepared = new RemoteWorkerReleaseBuilder().prepare(
            new RemoteWorkerReleaseBuilder.BuildOptions(workerZip, null, null, "1.0.0", null, null, null, workerZip));
        assertEquals("orders", prepared.contract().pipelineId());
        assertEquals(RemoteWorkerReleaseBuilder.DEFAULT_ENTRY_CLASS,
            prepared.validationDescriptor().deployment().entries().getFirst().entryClass());
        assertFalse(prepared.fileDigest().artifactDigest().isBlank());
    }
}
