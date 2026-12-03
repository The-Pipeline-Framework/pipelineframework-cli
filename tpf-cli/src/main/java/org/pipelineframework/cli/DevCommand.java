package org.pipelineframework.cli;

import java.io.PrintWriter;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;

import org.pipelineframework.TpfLocalDevRuntime;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

/**
 * Local {@code tpf dev} command (ADR-0092): embeds TPF's standard Java execution engine
 * ({@code QueueAsyncCoordinator}, {@code PipelineExecutionService}, {@code CanonicalFunctionHostStep},
 * {@code HttpConnector}, {@code PolyglotConnectorProvider}, {@code AwaitCoordinator}) backed by
 * crash-safe fsynced disk stores for zero-Docker, zero-JDK local development and {@code SIGKILL}
 * recovery.
 */
@Command(
    mixinStandardHelpOptions = true,
    name = "dev",
    description = "Run the crash-safe local TPF execution engine against a foreign function/connector host.")
final class DevCommand implements Callable<Integer> {

    @Option(names = {"-p", "--pipeline"}, required = true, description = "Path to canonical v3 pipeline.yaml.")
    private Path pipeline;

    @Option(names = "--function-host", required = true, description = "Base URI of the foreign function host (e.g. http://127.0.0.1:4100).")
    private URI functionHost;

    @Option(names = "--connector-host", description = "Optional base URI of the Tier-2 custom connector host (defaults to --function-host).")
    private URI connectorHost;

    @Option(names = "--secret", description = "Shared HMAC-SHA256 secret (or set TPF_DEV_SECRET).")
    private String secret;

    @Option(names = "--data-dir", defaultValue = ".tpf/dev-state", description = "Directory for crash-safe fsynced execution and Await state.")
    private Path dataDir;

    @Option(names = "--port", defaultValue = "0", description = "Local HTTP port to bind on 127.0.0.1 (0 picks an ephemeral port).")
    private int port;

    @Option(names = "--max-retries", defaultValue = "2", description = "Coordinator max retry attempts for transient failures.")
    private int maxRetries;

    @Option(names = "--connector-secret", description = "Host-owned connector secret pair (key=value; repeatable).")
    private Map<String, String> connectorSecrets = new LinkedHashMap<>();

    @Option(names = "--allow-loopback-http", defaultValue = "true", negatable = true,
        description = "Allow plaintext HTTP on loopback addresses for local development (default: true).")
    private boolean allowLoopbackHttp;

    @Option(names = "--replay-dir",
        description = "Optional directory (or .json file path) to emit native TPF replay datasets for each execution.")
    private Path replayDir;

    @Option(names = "--timeout",
        description = "Optional per-step/execution timeout (e.g. 120s, 2m, PT120S, or plain seconds). Connector timeoutMs in pipeline.yaml are also honored automatically.")
    private String timeout;

    @Spec
    private CommandSpec spec;

    @Override
    public Integer call() {
        long startNanos = System.nanoTime();
        PrintWriter out = spec.commandLine().getOut();
        PrintWriter err = spec.commandLine().getErr();
        try {
            String effectiveSecret = resolveSecret(secret);
            URI effectiveConnectorHost = connectorHost != null ? connectorHost : functionHost;
            Optional<Duration> parsedTimeout = parseTimeout(timeout);
            TpfLocalDevRuntime.initializeNativeBootstrap();
            CountDownLatch stop = new CountDownLatch(1);
            try (TpfLocalDevRuntime runtime = new TpfLocalDevRuntime(
                pipeline,
                functionHost,
                Optional.of(effectiveConnectorHost),
                effectiveSecret,
                dataDir,
                maxRetries,
                Map.copyOf(connectorSecrets),
                allowLoopbackHttp,
                Optional.ofNullable(replayDir),
                parsedTimeout)) {
                runtime.startHttp(port, startNanos, out);
                Thread shutdownHook = new Thread(() -> {
                    runtime.close();
                    stop.countDown();
                }, "tpf-dev-shutdown");
                Runtime.getRuntime().addShutdownHook(shutdownHook);
                try {
                    stop.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } finally {
                    try {
                        Runtime.getRuntime().removeShutdownHook(shutdownHook);
                    } catch (IllegalStateException ignored) {
                        // JVM is already shutting down.
                    }
                }
            }
            return 0;
        } catch (Exception e) {
            return CliSupport.failure(e, err);
        }
    }

    static Optional<Duration> parseTimeout(String raw) {
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        String trimmed = raw.trim();
        Duration parsed;
        if (trimmed.regionMatches(true, 0, "PT", 0, 2) || trimmed.regionMatches(true, 0, "P", 0, 1)) {
            parsed = Duration.parse(trimmed.toUpperCase(Locale.ROOT));
        } else if (trimmed.endsWith("ms") || trimmed.endsWith("MS")) {
            parsed = Duration.ofMillis(Long.parseLong(trimmed.substring(0, trimmed.length() - 2).trim()));
        } else if (trimmed.endsWith("s") || trimmed.endsWith("S")) {
            parsed = Duration.ofSeconds(Long.parseLong(trimmed.substring(0, trimmed.length() - 1).trim()));
        } else if (trimmed.endsWith("m") || trimmed.endsWith("M")) {
            parsed = Duration.ofMinutes(Long.parseLong(trimmed.substring(0, trimmed.length() - 1).trim()));
        } else {
            parsed = Duration.ofSeconds(Long.parseLong(trimmed));
        }
        if (parsed.isZero() || parsed.isNegative()) {
            throw new IllegalArgumentException("--timeout must be positive: " + raw);
        }
        return Optional.of(parsed);
    }

    private static String resolveSecret(String flagValue) {
        if (flagValue != null && !flagValue.isBlank()) {
            return flagValue;
        }
        String env = System.getenv("TPF_DEV_SECRET");
        if (env != null && !env.isBlank()) {
            return env;
        }
        return "tpf-local-dev-secret";
    }
}
