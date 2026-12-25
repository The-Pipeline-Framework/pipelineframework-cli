package org.pipelineframework.cli;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerEnvUsageDiagnosticsTest {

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
