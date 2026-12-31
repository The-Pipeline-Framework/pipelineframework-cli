package org.pipelineframework.cli;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;

class PolyglotPython313ReleaseBuilderTest {

    private static final String PIPELINE_YAML = """
        version: 3
        appName: EchoOrdersPy
        basePackage: com.example.echopy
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
    void packagesDeterministicallyWithVendorAndReadQueriesAndEmitsValidS3Release(@TempDir Path temp) throws Exception {
        Path project = temp.resolve("py-app");
        Files.createDirectories(project.resolve("app_helpers"));
        Files.createDirectories(project.resolve("vendor/mini_pkg"));
        Files.writeString(project.resolve("pipeline.yaml"), PIPELINE_YAML);
        Files.writeString(project.resolve("read-queries.source.json"), READ_QUERIES_SOURCE);
        Files.writeString(project.resolve("app_helpers/__init__.py"), "");
        Files.writeString(project.resolve("app_helpers/formatters.py"), "def fmt(x): return str(x)\n");
        Files.writeString(project.resolve("vendor/mini_pkg/__init__.py"), "VERSION = '1.0'\n");
        Files.writeString(project.resolve("index.py"), """
            from tpf_generated.lambda_fn import create_function_lambda_handler
            from tpf_generated import types as t

            class Handlers:
                def echo_order(self, inp, ctx):
                    return t.OrderOut(orderId=inp.orderId, status='OK')

            handler = create_function_lambda_handler(Handlers())
            """);
        Files.writeString(project.resolve("connector.py"), """
            def handler(event, context):
                return {'statusCode': 200, 'headers': {'content-type': 'application/json'}, 'body': '{"ok":true}'}
            """);
        Files.writeString(project.resolve("read.py"), """
            from tpf_generated.lambda_read import create_read_query_lambda_handler
            handler = create_read_query_lambda_handler({'get-order': lambda inp, ctx: {'orderId': inp.orderId, 'status': 'OK'}})
            """);

        PolyglotPython313ReleaseBuilder builder = new PolyglotPython313ReleaseBuilder();
        Path zip1 = temp.resolve("out1/worker.zip");
        Path zip2 = temp.resolve("out2/worker.zip");
        var res1 = builder.build(new PolyglotPython313ReleaseBuilder.BuildOptions(
            project, null, project.resolve("index.py"), project.resolve("connector.py"),
            project.resolve("read.py"), null, project.resolve("vendor"),
            "1.0.0", "echo-orders-py", "echo-orders-py", zip1));
        var res2 = builder.build(new PolyglotPython313ReleaseBuilder.BuildOptions(
            project, null, project.resolve("index.py"), project.resolve("connector.py"),
            project.resolve("read.py"), null, project.resolve("vendor"),
            "1.0.0", "echo-orders-py", "echo-orders-py", zip2));

        // Deterministic ZIP bytes & SHA-256 across repeated builds.
        assertEquals(res1.fileDigest().artifactDigest(), res2.fileDigest().artifactDigest());
        assertArrayEquals(Files.readAllBytes(zip1), Files.readAllBytes(zip2));

        try (ZipFile zip = new ZipFile(zip1.toFile())) {
            assertNotNull(zip.getEntry("index.py"));
            assertNotNull(zip.getEntry("connector.py"));
            assertNotNull(zip.getEntry("read.py"));
            assertNotNull(zip.getEntry("app_helpers/formatters.py"));
            assertNotNull(zip.getEntry("mini_pkg/__init__.py"));
            assertNotNull(zip.getEntry("tpf_generated/__init__.py"));
            assertNotNull(zip.getEntry("tpf_generated/types.py"));
            assertNotNull(zip.getEntry("tpf_generated/lambda_runtime.py"));
            assertNotNull(zip.getEntry("tpf_generated/lambda_fn.py"));
            assertNotNull(zip.getEntry("tpf_generated/lambda_read.py"));
            assertNotNull(zip.getEntry("META-INF/pipeline/pipeline-contract.json"));
            assertNotNull(zip.getEntry("META-INF/pipeline/polyglot-manifest.json"));
            assertNotNull(zip.getEntry("META-INF/pipeline/replay-topology.json"));
            assertNotNull(zip.getEntry("META-INF/pipeline/read-queries.json"));
            assertTrue(zip.stream().noneMatch(e -> e.getName().endsWith(".class")), "Must contain zero Java .class files");
        }

        // Synthesized s3:// pipeline-release.json validates cleanly.
        byte[] s3ReleaseBytes = res1.buildRemoteReleaseBytes("s3://tpf-releases/echo-orders-py/worker.zip?versionId=ver123");
        PipelineReleaseDescriptor remote = PipelineJson.mapper()
            .readValue(s3ReleaseBytes, PipelineReleaseDescriptor.class);
        assertEquals(PipelineReleaseDeployment.PROFILE_AWS_DURABLE_PYTHON313_POLYGLOT_HOST_V1, remote.deployment().profile());
        assertEquals(PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1, remote.deployment().workerProtocol());
        assertEquals(3, remote.deployment().entries().size());
        assertEquals(List.of("python3.13", "python3.13", "python3.13"),
            remote.deployment().entries().stream().map(PipelineReleaseDeployment.Entry::runtimeId).toList());
        assertEquals(List.of("index.handler", "connector.handler", "read.handler"),
            remote.deployment().entries().stream().map(PipelineReleaseDeployment.Entry::entryClass).toList());
        assertDoesNotThrow(() -> org.pipelineframework.deployment.core.DeploymentEngine
            .loadRemoteS3Release(s3ReleaseBytes, res1.contract()));
    }

    @Test
    void rejectsMissingReadHandlerSymlinkEscapesVendorCollisionsAndZeroByteEntry(@TempDir Path temp) throws Exception {
        Path project = temp.resolve("bad-py-app");
        Files.createDirectories(project);
        Files.writeString(project.resolve("pipeline.yaml"), PIPELINE_YAML);
        Files.writeString(project.resolve("read-queries.source.json"), READ_QUERIES_SOURCE);
        Files.writeString(project.resolve("index.py"), "def handler(event, context): return {'statusCode': 200}\n");

        PolyglotPython313ReleaseBuilder builder = new PolyglotPython313ReleaseBuilder();

        // Missing --py-read-entry when read-queries.source.json is present fails closed.
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.py"), null, null, null, null,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w.zip"))));

        // Remove read-queries.source.json for remaining tests.
        Files.delete(project.resolve("read-queries.source.json"));

        // Reject symlink escape outside projectDir.
        Path outside = temp.resolve("outside.py");
        Files.writeString(outside, "def handler(event, context): return {'statusCode': 200}\n");
        Path escaped = project.resolve("escape.py");
        Files.createSymbolicLink(escaped, outside);
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, escaped, null, null, null, null,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w2.zip"))));
        Files.delete(escaped);

        // Reject symlink inside vendorDir.
        Path vendorDir = project.resolve("vendor");
        Files.createDirectories(vendorDir);
        Files.createSymbolicLink(vendorDir.resolve("bad_link.py"), outside);
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.py"), null, null, null, vendorDir,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w3.zip"))));
        Files.delete(vendorDir.resolve("bad_link.py"));

        // Reject vendorDir collision with reserved index.py.
        Files.writeString(vendorDir.resolve("index.py"), "def handler(e, c): return {}\n");
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.py"), null, null, null, vendorDir,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w4.zip"))));
        Files.delete(vendorDir.resolve("index.py"));

        // Reject 0-byte index.py.
        Files.write(project.resolve("empty.py"), new byte[0]);
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("empty.py"), null, null, null, null,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w5.zip"))));
        Files.delete(project.resolve("empty.py"));

        // Reject symlinked package directory inside projectDir (must not silently skip!).
        Path outsidePkg = temp.resolve("outside_pkg");
        Files.createDirectories(outsidePkg);
        Files.writeString(outsidePkg.resolve("util.py"), "X = 1\n");
        Path symlinkPkg = project.resolve("shared");
        Files.createSymbolicLink(symlinkPkg, outsidePkg);
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.py"), null, null, null, null,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w6.zip"))));
        Files.delete(symlinkPkg);

        // Reject --py-vendor-dir pointing to project root (prevents leaking .git/.env).
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.py"), null, null, null, project,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w7.zip"))));

        // Reject vendor directory colliding with project module (no silent shadowing).
        Files.createDirectories(project.resolve("app_mod"));
        Files.writeString(project.resolve("app_mod/util.py"), "SRC = 'project'\n");
        Files.createDirectories(vendorDir.resolve("app_mod"));
        Files.writeString(vendorDir.resolve("app_mod/util.py"), "SRC = 'vendor'\n");
        assertThrows(IllegalArgumentException.class, () -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.py"), null, null, null, vendorDir,
                "1.0.0", "echo-py", "echo-py", temp.resolve("w8.zip"))));
        Files.delete(vendorDir.resolve("app_mod/util.py"));
        Files.delete(vendorDir.resolve("app_mod"));

        // Vendor dotfiles (.env, .git/*) must be excluded from packaged ZIP.
        Files.createDirectories(vendorDir.resolve(".git"));
        Files.writeString(vendorDir.resolve(".git/config"), "[core]\n");
        Files.writeString(vendorDir.resolve(".env"), "SECRET=leaked\n");
        Files.writeString(vendorDir.resolve("safe_dep.py"), "OK = True\n");
        Path cleanVendorZip = temp.resolve("w9.zip");
        assertDoesNotThrow(() -> builder.build(
            new PolyglotPython313ReleaseBuilder.BuildOptions(
                project, null, project.resolve("index.py"), null, null, null, vendorDir,
                "1.0.0", "echo-py", "echo-py", cleanVendorZip)));
        try (ZipFile zip = new ZipFile(cleanVendorZip.toFile())) {
            assertNotNull(zip.getEntry("safe_dep.py"));
            assertNull(zip.getEntry(".env"), ".env must never be packaged from vendorDir");
            assertNull(zip.getEntry(".git/config"), ".git must never be packaged from vendorDir");
        }
    }

    @Test
    void preservesNestedSrcEntryAndSiblingImportsAndHelperModulesNamedReadOrConnector(@TempDir Path temp) throws Exception {
        Path project = temp.resolve("nested-py-app");
        Files.createDirectories(project.resolve("src"));
        Files.writeString(project.resolve("pipeline.yaml"), PIPELINE_YAML);
        Files.writeString(project.resolve("src/helpers.py"), "def status_label(): return 'FROM_SIBLING'\n");
        // Helper modules named read.py and connector.py at root MUST be preserved when not used as handler roles.
        Files.writeString(project.resolve("read.py"), "def read_helper(): return 'READ_HELPER'\n");
        Files.writeString(project.resolve("connector.py"), "def conn_helper(): return 'CONN_HELPER'\n");
        Files.writeString(project.resolve("src/index.py"), """
            import helpers
            import read
            import connector
            from tpf_generated.lambda_fn import create_function_lambda_handler
            from tpf_generated import types as t

            class Handlers:
                def echo_order(self, inp, ctx):
                    return t.OrderOut(
                        orderId=inp.orderId,
                        status=f"{helpers.status_label()}:{read.read_helper()}:{connector.conn_helper()}",
                    )

            handler = create_function_lambda_handler(Handlers())
            """);

        PolyglotPython313ReleaseBuilder builder = new PolyglotPython313ReleaseBuilder();
        Path zipPath = temp.resolve("nested.zip");
        var res = builder.build(new PolyglotPython313ReleaseBuilder.BuildOptions(
            project, null, null, null, null, null, null,
            "1.0.0", "nested-py", "nested-py", zipPath));

        assertEquals(1, res.validationDescriptor().deployment().entries().size());
        assertEquals("src/index.handler", res.validationDescriptor().deployment().entries().getFirst().entryClass());
        try (ZipFile zip = new ZipFile(zipPath.toFile())) {
            assertNotNull(zip.getEntry("src/index.py"));
            assertNotNull(zip.getEntry("src/helpers.py"));
            assertNull(zip.getEntry("index.py"), "Nested src/index.py must not be relocated away from src/helpers.py");
            assertNotNull(zip.getEntry("read.py"), "Helper read.py must be preserved when no read queries are declared");
            assertNotNull(zip.getEntry("connector.py"), "Helper connector.py must be preserved when no connector entry is declared");
        }
    }

    @Test
    void validateWriteReleasePathAndOptionCombinationsForPolyglotPy(@TempDir Path temp) throws Exception {
        Path appDir = temp.resolve("app");
        Files.createDirectories(appDir);
        Path discoveredIndex = appDir.resolve("index.py");
        Files.writeString(discoveredIndex, "def handler(e, c): return {}\n");

        DeployCommand cmd = new DeployCommand();
        Path target = temp.resolve("out-release.json");
        var polyField = DeployCommand.class.getDeclaredField("polyglotPyDir");
        polyField.setAccessible(true);
        polyField.set(cmd, appDir);
        var validateWrite = DeployCommand.class.getDeclaredMethod("validateWriteReleasePath", Path.class);
        validateWrite.setAccessible(true);
        assertDoesNotThrow(() -> validateWrite.invoke(cmd, target));

        // --write-release targeting discovered index.py inside --polyglot-py MUST fail closed!
        var overwriteDiscovered = assertThrows(java.lang.reflect.InvocationTargetException.class,
            () -> validateWrite.invoke(cmd, discoveredIndex));
        assertInstanceOf(IllegalArgumentException.class, overwriteDiscovered.getCause());

        // Combining --polyglot-py and --polyglot-ts must fail closed.
        var tsField = DeployCommand.class.getDeclaredField("polyglotTsDir");
        tsField.setAccessible(true);
        tsField.set(cmd, temp.resolve("ts-app"));
        var validateCombo = DeployCommand.class.getDeclaredMethod("validateWorkerOptionCombinations");
        validateCombo.setAccessible(true);
        var ex = assertThrows(java.lang.reflect.InvocationTargetException.class, () -> validateCombo.invoke(cmd));
        assertInstanceOf(IllegalArgumentException.class, ex.getCause());
    }
}
