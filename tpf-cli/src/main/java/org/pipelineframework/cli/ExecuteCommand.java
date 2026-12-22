package org.pipelineframework.cli;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.deployment.core.DeploymentEngine;
import org.pipelineframework.deployment.core.EnvironmentConfiguration;
import org.pipelineframework.deployment.core.EnvironmentCredentialResolver;
import org.pipelineframework.deployment.release.CredentialResolver;
import org.pipelineframework.deployment.target.remote.RemoteExecutionClient;
import org.pipelineframework.deployment.target.remote.RemoteHttpTargetConfiguration;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(
    mixinStandardHelpOptions = true,
    name = "execute",
    description = "Submit a canonical JSON input to a deployed remote-http environment and decode the result.")
final class ExecuteCommand implements Callable<Integer> {
    @Parameters(index = "0", description = "Named remote-http environment from tpf-deploy.yaml")
    private String environment;
    @Option(names = "--deployment-id", required = true, description = "Target deploymentId (e.g. dep_...)")
    private String deploymentId;
    @Option(
        names = "--input",
        description = "Inline JSON input string (mutually exclusive with --input-file)")
    private String input;
    @Option(
        names = "--input-file",
        description = "Path to a JSON input file (mutually exclusive with --input)")
    private Path inputFile;
    @Option(
        names = "--contract",
        description = "Path to compiled pipeline-contract.json (required unless --raw is set)")
    private Path contract;
    @Option(
        names = "--raw",
        description = "Send --input as an already-encoded SerializedTransitionPayload without canonical wrapping")
    private boolean raw;
    @Option(
        names = "--credential",
        description = "Override credential reference from tpf-deploy.yaml (e.g. env:TPF_EXECUTE_TOKEN)")
    private String credential;
    @Option(
        names = "--idempotency-key",
        description = "Stable client Idempotency-Key (auto-generated UUID if omitted)")
    private String idempotencyKey;
    @Option(names = "--config", defaultValue = "tpf-deploy.yaml", description = "Path to tpf-deploy.yaml")
    private Path config;
    @Option(
        names = "--wait",
        negatable = true,
        defaultValue = "true",
        description = "Wait for terminal execution state and fetch decoded result (default: true; use --no-wait to submit only)")
    private boolean wait;
    @Option(names = "--poll-interval", defaultValue = "2", description = "Polling interval in seconds when waiting (1-60)")
    private int pollIntervalSeconds;
    @Option(names = "--timeout", defaultValue = "120", description = "Maximum wait timeout in seconds (1-3600)")
    private int timeoutSeconds;
    @Option(names = "--output", defaultValue = "human", description = "Output format: human or json")
    private String output;
    @Spec private CommandSpec spec;

    private final CredentialResolver credentials;

    ExecuteCommand() {
        this(new EnvironmentCredentialResolver());
    }

    ExecuteCommand(CredentialResolver credentials) {
        this.credentials = Objects.requireNonNull(credentials, "credentials");
    }

    @Override
    public Integer call() {
        PrintWriter out = spec.commandLine().getOut();
        PrintWriter error = spec.commandLine().getErr();
        try {
            CliSupport.requireOutput(output);
            if (pollIntervalSeconds < 1 || pollIntervalSeconds > 60) {
                throw new IllegalArgumentException("--poll-interval must be between 1 and 60 seconds");
            }
            if (timeoutSeconds < 1 || timeoutSeconds > 3600) {
                throw new IllegalArgumentException("--timeout must be between 1 and 3600 seconds");
            }
            var loadedConfiguration = CliSupport.configuration(config);
            EnvironmentConfiguration envConfig = loadedConfiguration.environments().get(environment);
            if (envConfig == null) {
                throw new IllegalArgumentException("Unknown environment " + environment);
            }
            if (!DeploymentEngine.REMOTE_HTTP_TARGET_TYPE.equals(envConfig.targetType())) {
                throw new IllegalArgumentException(
                    "Execute requires a remote-http environment; found target type " + envConfig.targetType());
            }
            RemoteHttpTargetConfiguration configured =
                CliSupport.JSON.convertValue(envConfig.targetConfiguration(), RemoteHttpTargetConfiguration.class);
            RemoteHttpTargetConfiguration remoteConfig = (credential == null || credential.isBlank())
                ? configured
                : new RemoteHttpTargetConfiguration(
                    configured.endpoint(),
                    configured.organization(),
                    configured.application(),
                    configured.environment(),
                    configured.mode(),
                    credential.trim(),
                    configured.pollIntervalSeconds(),
                    configured.timeoutSeconds());

            byte[] inputBytes = loadInputBytes(input, inputFile);
            byte[] envelopeBytes;
            if (raw) {
                envelopeBytes = inputBytes;
            } else {
                Path contractPath = resolveContractPath(contract);
                PipelineContractDescriptor descriptor = PipelineJson.mapper().readValue(
                    Files.readAllBytes(contractPath), PipelineContractDescriptor.class);
                envelopeBytes = RemoteExecutionClient.encodeCanonicalInput(descriptor, inputBytes);
            }

            RemoteExecutionClient client = new RemoteExecutionClient(remoteConfig, credentials);
            RemoteExecutionClient.ExecutionOutcome outcome = client.execute(
                deploymentId,
                idempotencyKey,
                envelopeBytes,
                wait,
                Duration.ofSeconds(pollIntervalSeconds),
                Duration.ofSeconds(timeoutSeconds));

            Map<String, Object> response = new LinkedHashMap<>();
            response.put("operation", "execute");
            response.put("environment", environment);
            response.put("deploymentId", outcome.deploymentId());
            response.put("clientKey", outcome.clientKey());
            if (!outcome.executionId().isBlank()) {
                response.put("executionId", outcome.executionId());
            }
            response.put("status", outcome.status());
            if (outcome.decodedResult() != null) {
                response.put("result", outcome.decodedResult());
            }

            if (output.equals("json")) {
                CliSupport.json(out, response);
            } else {
                out.printf(
                    "%s deployment=%s execution=%s clientKey=%s%n",
                    outcome.status(),
                    outcome.deploymentId(),
                    outcome.executionId().isBlank() ? "(pending)" : outcome.executionId(),
                    outcome.clientKey());
                if (outcome.decodedResult() != null) {
                    out.println(CliSupport.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(outcome.decodedResult()));
                }
            }
            if (wait && !outcome.status().isBlank() && !"COMPLETED".equals(outcome.status())) {
                return CliSupport.RUNTIME_FAILURE;
            }
            return 0;
        } catch (Exception e) {
            return CliSupport.failure(e, error);
        }
    }

    private static byte[] loadInputBytes(String rawInput, Path rawInputFile) throws IOException {
        boolean hasInline = rawInput != null && !rawInput.isBlank();
        boolean hasFile = rawInputFile != null;
        if (hasInline == hasFile) {
            throw new IllegalArgumentException("Provide exactly one of --input <json> or --input-file <path>");
        }
        if (hasFile) {
            Path path = rawInputFile.toAbsolutePath().normalize();
            if (!Files.isRegularFile(path)) {
                throw new IllegalArgumentException("Execution input file does not exist: " + path);
            }
            return Files.readAllBytes(path);
        }
        return rawInput.trim().getBytes(StandardCharsets.UTF_8);
    }

    private static Path resolveContractPath(Path explicitContract) {
        if (explicitContract != null) {
            Path normalized = explicitContract.toAbsolutePath().normalize();
            if (!Files.isRegularFile(normalized)) {
                throw new IllegalArgumentException("Contract file does not exist: " + explicitContract);
            }
            return normalized;
        }
        for (Path candidate : java.util.List.of(
            Path.of("target/classes/META-INF/pipeline/pipeline-contract.json"),
            Path.of("app/target/classes/META-INF/pipeline/pipeline-contract.json"))) {
            if (Files.isRegularFile(candidate)) {
                return candidate.toAbsolutePath().normalize();
            }
        }
        throw new IllegalArgumentException(
            "Pass --contract <path/to/pipeline-contract.json> to wrap canonical JSON input, or pass --raw");
    }
}
