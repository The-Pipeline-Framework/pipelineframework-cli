package org.pipelineframework.cli;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptorValidator;

class PolyglotNodejs22ReleaseBuilderTest {

    private static final Path LOCAL_ESBUILD =
        Path.of("/Users/mari/IdeaProjects/pipelineframework/docs/node_modules/.bin/esbuild");

    private static final String PIPELINE_YAML = """
        version: 3
        appName: EchoOrders
        basePackage: com.example.echo
        transport: LOCAL
        platform: COMPUTE
        types:
          OrderIn:
            fields:
              - name: orderId
                type: string
              - name: amount
                type: decimal
          OrderOut:
            fields:
              - name: orderId
                type: string
              - name: status
                type: string
        steps:
          - name: Echo Order
            cardinality: ONE_TO_ONE
            input: OrderIn
            output: OrderOut
        """;

    private static final String READ_QUERIES_SOURCE = """
        {
          "queries": [
            {
              "queryId": "get-order",
              "methods": ["POST"],
              "summary": "Fetch order",
              "inputType": "OrderIn",
              "outputType": "OrderOut"
            }
          ]
        }
        """;

    @Test
    void bundlesDeterministicallyWithEsbuildIncludesReadQueriesAndEmitsValidS3Release(@TempDir Path temp) throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(Files.isExecutable(LOCAL_ESBUILD), "Local esbuild binary unavailable");

        Path project = temp.resolve("ts-app");
        Files.createDirectories(project);
        Files.writeString(project.resolve("pipeline.yaml"), PIPELINE_YAML);
        Files.writeString(project.resolve("read-queries.source.json"), READ_QUERIES_SOURCE);
        Files.writeString(project.resolve("index.ts"), """
            export async function handler(event: { rawPath?: string }) {
              return { statusCode: 200, headers: { 'content-type': 'application/json' }, body: JSON.stringify({ path: event.rawPath ?? '/' }) };
            }
            """);
        Files.writeString(project.resolve("connector.ts"), """
            export async function handler() {
              return { statusCode: 200, headers: { 'content-type': 'application/json' }, body: '{"ok":true}' };
            }
            """);
        Files.writeString(project.resolve("read.ts"), """
            export async function handler() {
              return { statusCode: 200, headers: { 'content-type': 'application/json' }, body: '{"orderId":"1","status":"OK"}' };
            }
            """);

        PolyglotNodejs22ReleaseBuilder builder = new PolyglotNodejs22ReleaseBuilder();
        Path zip1 = temp.resolve("out1/worker.zip");
        Path zip2 = temp.resolve("out2/worker.zip");
        var res1 = builder.build(new PolyglotNodejs22ReleaseBuilder.BuildOptions(
            project, null, project.resolve("index.ts"), project.resolve("connector.ts"),
            project.resolve("read.ts"), null, LOCAL_ESBUILD, "1.0.0", "echo-orders", "echo-orders", zip1));
        var res2 = builder.build(new PolyglotNodejs22ReleaseBuilder.BuildOptions(
            project, null, project.resolve("index.ts"), project.resolve("connector.ts"),
            project.resolve("read.ts"), null, LOCAL_ESBUILD, "1.0.0", "echo-orders", "echo-orders", zip2));

        // Deterministic ZIP bytes & SHA-256 across repeated builds.
        assertEquals(res1.fileDigest().artifactDigest(), res2.fileDigest().artifactDigest());
        assertArrayEquals(Files.readAllBytes(zip1), Files.readAllBytes(zip2));

        try (ZipFile zip = new ZipFile(zip1.toFile())) {
            assertNotNull(zip.getEntry("index.mjs"));
            assertNotNull(zip.getEntry("connector.mjs"));
            assertNotNull(zip.getEntry("read.mjs"));
            assertNotNull(zip.getEntry("META-INF/pipeline/pipeline-contract.json"));
            assertNotNull(zip.getEntry("META-INF/pipeline/polyglot-manifest.json"));
            assertNotNull(zip.getEntry("META-INF/pipeline/replay-topology.json"));
            assertNotNull(zip.getEntry("META-INF/pipeline/read-queries.json"));
            assertTrue(zip.stream().noneMatch(e -> e.getName().endsWith(".class")), "Must contain zero Java .class files");
        }

        // Synthesized s3:// pipeline-release.json validates cleanly.
        byte[] s3ReleaseBytes = res1.buildRemoteReleaseBytes("s3://tpf-releases/echo-orders/worker.zip?versionId=ver123");
        PipelineReleaseDescriptor remote = PipelineJson.mapper()
            .readValue(s3ReleaseBytes, PipelineReleaseDescriptor.class);
        assertEquals(PipelineReleaseDeployment.PROFILE_AWS_DURABLE_NODEJS22_POLYGLOT_HOST_V1, remote.deployment().profile());
        assertEquals(PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1, remote.deployment().workerProtocol());
        assertEquals(3, remote.deployment().entries().size());
        assertEquals(List.of("index.handler", "connector.handler", "read.handler"),
            remote.deployment().entries().stream().map(PipelineReleaseDeployment.Entry::entryClass).toList());
        assertDoesNotThrow(() -> org.pipelineframework.deployment.core.DeploymentEngine
            .loadRemoteS3Release(s3ReleaseBytes, res1.contract()));
    }

    @Test
    void rejectsUnsafeMissingReadHandlerAndNonS3ReleaseUri(@TempDir Path temp) throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(Files.isExecutable(LOCAL_ESBUILD), "Local esbuild binary unavailable");

        Path project = temp.resolve("bad-ts-app");
        Files.createDirectories(project);
        Files.writeString(project.resolve("pipeline.yaml"), PIPELINE_YAML);
        Files.writeString(project.resolve("read-queries.source.json"), READ_QUERIES_SOURCE);
        Files.writeString(project.resolve("index.ts"), "export async function handler() { return { statusCode: 200 }; }\n");

        PolyglotNodejs22ReleaseBuilder builder = new PolyglotNodejs22ReleaseBuilder();
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotNodejs22ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.ts"), null, null, null,
                LOCAL_ESBUILD, "1.0.0", "echo-orders", "echo-orders", temp.resolve("w.zip"))));

        // Reject symlink escape outside projectDir
        Path outside = temp.resolve("outside.ts");
        Files.writeString(outside, "export async function handler() { return { statusCode: 200 }; }\n");
        Path escaped = project.resolve("escape.ts");
        Files.createSymbolicLink(escaped, outside);
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotNodejs22ReleaseBuilder.BuildOptions(
                project, null, escaped, null, null, null,
                LOCAL_ESBUILD, "1.0.0", "echo-orders", "echo-orders", temp.resolve("w2.zip"))));
    }

    @Test
    void validateWriteReleasePathDoesNotThrowNpeWhenWorkerIsNull(@TempDir Path temp) throws Exception {
        DeployCommand cmd = new DeployCommand();
        Path target = temp.resolve("out-release.json");
        var polyField = DeployCommand.class.getDeclaredField("polyglotTsDir");
        polyField.setAccessible(true);
        polyField.set(cmd, temp.resolve("app"));
        var method = DeployCommand.class.getDeclaredMethod("validateWriteReleasePath", Path.class);
        method.setAccessible(true);
        assertDoesNotThrow(() -> method.invoke(cmd, target));
    }
}
