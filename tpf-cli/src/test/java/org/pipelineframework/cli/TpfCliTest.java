package org.pipelineframework.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

class TpfCliTest {
    @Test
    void helpWorksAtEveryCommandLevelWithoutInputs() {
        for (String path : java.util.List.of("", "release", "release verify", "artifact", "artifact upload", "deploy", "auth", "auth login", "auth status", "auth logout", "generate", "dev")) {
            for (String help : java.util.List.of("--help", "-h")) {
                var output = new StringWriter();
                var errors = new StringWriter();
                var command = new CommandLine(new TpfCli()).setOut(new PrintWriter(output, true)).setErr(new PrintWriter(errors, true));
                var arguments = new java.util.ArrayList<String>();
                if (!path.isEmpty()) arguments.addAll(java.util.List.of(path.split(" ")));
                arguments.add(help);
                assertEquals(0, command.execute(arguments.toArray(String[]::new)), path);
                assertTrue(output.toString().contains("Usage: tpf" + (path.isEmpty() ? "" : " " + path)), output.toString());
                assertEquals("", errors.toString());
            }
        }
    }

    @Test
    void reportsAStableVersionString() {
        StringWriter output = new StringWriter();
        CommandLine command = new CommandLine(new TpfCli()).setOut(new PrintWriter(output, true));

        assertEquals(0, command.execute("--version"));
        assertTrue(output.toString().startsWith("tpf "));
    }

    @Test
    void invalidOutputFailsBeforeReleaseResolutionOrDeployment() {
        StringWriter errors = new StringWriter();
        CommandLine command = new CommandLine(new TpfCli()).setErr(new PrintWriter(errors, true));

        assertEquals(2, command.execute("release", "verify", "--output", "xml"));
        assertTrue(errors.toString().contains("--output must be human or json"));

        errors.getBuffer().setLength(0);
        assertEquals(2, command.execute("deploy", "production", "--output", "xml"));
        assertTrue(errors.toString().contains("--output must be human or json"));

        errors.getBuffer().setLength(0);
        assertEquals(2, command.execute("artifact", "upload", "production", "--file", "worker.zip", "--artifact-id", "work", "--output", "xml"));
        assertTrue(errors.toString().contains("--output must be human or json"));
    }

    @Test
    void configureLogManagerDefaultsWhenUnsetAndRespectsExplicitValue() {
        String previous = System.getProperty("java.util.logging.manager");
        try {
            System.clearProperty("java.util.logging.manager");
            TpfCli.configureLogManager();
            assertEquals(TpfCli.JBOSS_LOG_MANAGER, System.getProperty("java.util.logging.manager"));

            System.setProperty("java.util.logging.manager", "com.example.CustomLogManager");
            TpfCli.configureLogManager();
            assertEquals("com.example.CustomLogManager", System.getProperty("java.util.logging.manager"));
        } finally {
            if (previous == null) {
                System.clearProperty("java.util.logging.manager");
            } else {
                System.setProperty("java.util.logging.manager", previous);
            }
        }
    }

    @Test
    void jvmInvocationProducesNoJBossLogManagerErrorOnStderr(@TempDir Path tempDir) throws Exception {
        Path pipeline = tempDir.resolve("pipeline.yaml");
        Files.writeString(pipeline, """
            version: 3
            appName: LogManagerCheck
            basePackage: check.logmanager
            transport: LOCAL
            platform: COMPUTE
            types:
              In:
                fields:
                  - {name: x, type: string}
              Out:
                fields:
                  - {name: y, type: string}
            steps:
              - {name: Echo, cardinality: ONE_TO_ONE, input: In, output: Out}
            """, StandardCharsets.UTF_8);
        Path outputDir = tempDir.resolve("generated");

        Path stdoutFile = tempDir.resolve("stdout.log");
        Path stderrFile = tempDir.resolve("stderr.log");
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Process process = new ProcessBuilder(
            javaBin,
            "-cp", System.getProperty("java.class.path"),
            TpfCli.class.getName(),
            "generate", "--lang", "py", "-p", pipeline.toString(), "-o", outputDir.toString()
        )
            .redirectOutput(stdoutFile.toFile())
            .redirectError(stderrFile.toFile())
            .start();

        assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Subprocess timed out");
        String stdout = Files.readString(stdoutFile, StandardCharsets.UTF_8);
        String stderr = Files.readString(stderrFile, StandardCharsets.UTF_8);
        assertEquals(0, process.exitValue(), "stdout=" + stdout + "\nstderr=" + stderr);
        assertFalse(stderr.contains("JBossLoggerFinder"), "Unexpected stderr: " + stderr);
        assertFalse(stderr.contains("java.util.logging.manager"), "Unexpected stderr: " + stderr);
    }
}
