package org.pipelineframework.cli;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import org.pipelineframework.deployment.api.DeploymentException;
import org.pipelineframework.deployment.api.DeploymentResult;
import org.pipelineframework.deployment.api.DeploymentTargetProvider;
import org.pipelineframework.deployment.core.DeploymentConfiguration;
import org.pipelineframework.deployment.core.DeploymentEngine;
import org.pipelineframework.deployment.core.EnvironmentConfiguration;
import org.pipelineframework.deployment.core.EnvironmentCredentialResolver;
import org.pipelineframework.deployment.release.CredentialResolver;
import org.pipelineframework.deployment.release.LoadedRelease;
import org.pipelineframework.deployment.target.local.LocalProcessTargetProvider;
import org.pipelineframework.deployment.target.remote.RemoteArtifactUploader;
import org.pipelineframework.deployment.target.remote.RemoteHttpTargetConfiguration;
import org.pipelineframework.deployment.target.remote.RemoteHttpTargetProvider;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(
    mixinStandardHelpOptions = true,
    name = "deploy",
    description = "Deploy an already-produced immutable Release or build-to-deploy a compiled worker ZIP to a remote target.")
final class DeployCommand implements Callable<Integer> {
    @Parameters(index = "0", description = "Named environment from tpf-deploy.yaml") private String environment;
    @Option(
        names = "--release",
        description = "Path to pipeline-release.json (or template when used with --worker)")
    private Path release;
    @Option(names = "--config", defaultValue = "tpf-deploy.yaml") private Path config;
    @Option(
        names = "--artifact",
        description = "Upload and verify a local artifact file before deploying (<artifactId>=<path>; repeatable)")
    private List<String> artifacts = new ArrayList<>();
    @Option(
        names = "--worker",
        description = "Validate, upload, and deploy a compiled worker ZIP to a managed remote-http environment")
    private Path worker;
    @Option(
        names = "--polyglot-ts",
        description = "Bundle a TypeScript polyglot project via esbuild into a deterministic nodejs22.x ARM64 Lambda ZIP and deploy it")
    private Path polyglotTsDir;
    @Option(names = "--ts-entry", description = "Override pure function entrypoint file when deploying with --polyglot-ts")
    private Path tsEntry;
    @Option(names = "--ts-connector-entry", description = "Optional Tier-2 connector entrypoint file when deploying with --polyglot-ts")
    private Path tsConnectorEntry;
    @Option(names = "--ts-read-entry", description = "Optional read-query entrypoint file when deploying with --polyglot-ts")
    private Path tsReadEntry;
    @Option(
        names = "--polyglot-py",
        description = "Package a Python 3.13 polyglot project into a deterministic python3.13 ARM64 Lambda ZIP and deploy it")
    private Path polyglotPyDir;
    @Option(names = "--py-entry", description = "Override pure function entrypoint file when deploying with --polyglot-py")
    private Path pyEntry;
    @Option(names = "--py-connector-entry", description = "Optional Tier-2 connector entrypoint file when deploying with --polyglot-py")
    private Path pyConnectorEntry;
    @Option(names = "--py-read-entry", description = "Optional read-query entrypoint file when deploying with --polyglot-py")
    private Path pyReadEntry;
    @Option(names = "--py-vendor-dir", description = "Optional pure-Python vendor/site-packages directory when deploying with --polyglot-py")
    private Path pyVendorDir;
    @Option(names = "--read-queries", description = "Optional read-queries.source.json file when deploying with --polyglot-ts or --polyglot-py")
    private Path readQueriesSpec;
    @Option(names = "--esbuild", description = "Explicit path to esbuild binary when deploying with --polyglot-ts")
    private Path esbuildBin;
    @Option(names = "--release-version", description = "Override releaseVersion when deploying with --worker")
    private String releaseVersion;
    @Option(names = "--artifact-id", description = "Override worker artifactId when deploying with --worker")
    private String artifactId;
    @Option(names = "--entry-id", description = "Override deployment entryId when deploying with --worker")
    private String entryId;
    @Option(names = "--entry-class", description = "Override Lambda handler entryClass when deploying with --worker")
    private String entryClass;
    @Option(
        names = "--contract",
        description = "Cross-check compiled pipeline-contract.json against worker archive when deploying with --worker")
    private Path contract;
    @Option(
        names = "--write-release",
        description = "Write the synthesized s3:// pipeline-release.json to this path when deploying with --worker")
    private Path writeRelease;
    @Option(names = "--output", defaultValue = "human") private String output;
    @Spec private CommandSpec spec;

    private final CredentialResolver credentials;

    DeployCommand() {
        this(new EnvironmentCredentialResolver());
    }

    DeployCommand(CredentialResolver credentials) {
        this.credentials = Objects.requireNonNull(credentials, "credentials");
    }

    @Override
    public Integer call() {
        PrintWriter out = spec.commandLine().getOut();
        PrintWriter error = spec.commandLine().getErr();
        try {
            CliSupport.requireOutput(output);
            validateWorkerOptionCombinations();

            Map<String, DeploymentTargetProvider<?>> providers = Map.of(
                "local-process", new LocalProcessTargetProvider(),
                RemoteHttpTargetProvider.TARGET_TYPE, new RemoteHttpTargetProvider());
            DeploymentEngine engine = new DeploymentEngine(CliSupport.JSON, providers, credentials);

            if (worker != null) {
                return executeManagedWorkerDeploy(engine, out);
            }
            if (polyglotTsDir != null) {
                return executeManagedPolyglotTsDeploy(engine, out);
            }
            if (polyglotPyDir != null) {
                return executeManagedPolyglotPyDeploy(engine, out);
            }

            Path descriptor = new ReleasePathLocator().locate(release);
            DeploymentConfiguration loadedConfiguration = CliSupport.configuration(config);
            EnvironmentConfiguration envConfig = loadedConfiguration.environments().get(environment);
            if (envConfig == null) {
                throw new IllegalArgumentException("Unknown environment " + environment);
            }
            LoadedRelease releaseIdentity = engine.loadRelease(descriptor, envConfig);
            if (artifacts != null && !artifacts.isEmpty()) {
                uploadAndVerifyArtifacts(envConfig, releaseIdentity);
            }
            DeploymentResult result = engine.deploy(environment, releaseIdentity, Path.of(".tpf"), loadedConfiguration);
            emitDeployOutput(out, result, releaseIdentity, null);
            return 0;
        } catch (Exception e) {
            return CliSupport.failure(e, error);
        }
    }

    private Integer executeManagedWorkerDeploy(DeploymentEngine engine, PrintWriter out) throws Exception {
        DeploymentConfiguration loadedConfiguration = CliSupport.configuration(config);
        EnvironmentConfiguration envConfig = loadedConfiguration.environments().get(environment);
        if (envConfig == null) {
            throw new IllegalArgumentException("Unknown environment " + environment);
        }
        if (!DeploymentEngine.REMOTE_HTTP_TARGET_TYPE.equals(envConfig.targetType())) {
            throw new IllegalArgumentException(
                "--worker requires a remote-http managed environment; found target type " + envConfig.targetType());
        }
        RemoteHttpTargetConfiguration remoteConfig =
            CliSupport.JSON.convertValue(envConfig.targetConfiguration(), RemoteHttpTargetConfiguration.class);
        if (!remoteConfig.isManaged()) {
            throw new IllegalArgumentException(
                "--worker requires a remote-http environment with mode MANAGED; found mode " + remoteConfig.mode());
        }
        Path targetPath = writeRelease == null ? null : writeRelease.toAbsolutePath().normalize();
        if (targetPath != null) {
            validateWriteReleasePath(targetPath);
        }

        Path originalWorker = worker.toAbsolutePath().normalize();
        if (!Files.isRegularFile(originalWorker)) {
            throw new IllegalArgumentException("Worker archive does not exist: " + worker);
        }

        // Snapshot worker ZIP once so pre-flight validation and upload observe the exact same immutable bytes.
        Path stagedWorker = Files.createTempFile("tpf-worker-deploy-", ".zip");
        try {
            Files.copy(originalWorker, stagedWorker, StandardCopyOption.REPLACE_EXISTING);

            // 1. Local pre-flight validation BEFORE any network call.
            RemoteWorkerReleaseBuilder.PreparedRemoteWorker prepared = new RemoteWorkerReleaseBuilder().prepare(
                new RemoteWorkerReleaseBuilder.BuildOptions(
                    stagedWorker, release, contract, releaseVersion, artifactId, entryId, entryClass, originalWorker));
            WorkerEnvUsageDiagnostics.warnIfSystemGetenvUsed(originalWorker, spec.commandLine().getErr());

            // 2. Upload the validated worker snapshot via presigned intake.
            RemoteArtifactUploader uploader = new RemoteArtifactUploader(remoteConfig, credentials);
            RemoteArtifactUploader.UploadResult uploaded = uploader.upload(prepared.artifactId(), prepared.workerZip());
            if (!prepared.fileDigest().artifactDigest().equals(uploaded.artifactDigest())) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    "Uploaded worker digest " + uploaded.artifactDigest()
                        + " does not match local worker digest " + prepared.fileDigest().artifactDigest());
            }
            if (uploaded.versionId().isBlank()) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    "Worker upload returned no version ID; cannot pin the release artifact URI");
            }
            String pinnedArtifactUri = uploaded.pinnedArtifactUri();

            // 3. Synthesize or rewrite clean schema-v2 s3://-only pipeline-release.json (never mutating --release).
            byte[] remoteReleaseBytes = prepared.buildRemoteReleaseBytes(pinnedArtifactUri);
            LoadedRelease releaseIdentity = DeploymentEngine.loadRemoteS3Release(remoteReleaseBytes, prepared.contract());
            if (targetPath != null) {
                if (targetPath.getParent() != null) {
                    Files.createDirectories(targetPath.getParent());
                }
                validateWriteReleasePath(targetPath);
                Files.write(targetPath, remoteReleaseBytes, LinkOption.NOFOLLOW_LINKS,
                    StandardOpenOption.WRITE, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }

            // 4. Register, deploy, poll to ACTIVATED, and emit Live URLs.
            DeploymentResult result = engine.deployRemoteRelease(
                environment, remoteReleaseBytes, Path.of(".tpf"), loadedConfiguration, prepared.contract());
            emitDeployOutput(out, result, releaseIdentity, pinnedArtifactUri);
            return 0;
        } finally {
            Files.deleteIfExists(stagedWorker);
        }
    }

    private Integer executeManagedPolyglotTsDeploy(DeploymentEngine engine, PrintWriter out) throws Exception {
        return executeManagedPolyglotDeploy(engine, out, "--polyglot-ts", "tpf-ts-deploy-", stagedZip ->
            new PolyglotNodejs22ReleaseBuilder().build(new PolyglotNodejs22ReleaseBuilder.BuildOptions(
                polyglotTsDir, null, tsEntry, tsConnectorEntry, tsReadEntry, readQueriesSpec,
                esbuildBin, releaseVersion, artifactId, entryId, stagedZip)));
    }

    private Integer executeManagedPolyglotPyDeploy(DeploymentEngine engine, PrintWriter out) throws Exception {
        return executeManagedPolyglotDeploy(engine, out, "--polyglot-py", "tpf-py-deploy-", stagedZip ->
            new PolyglotPython313ReleaseBuilder().build(new PolyglotPython313ReleaseBuilder.BuildOptions(
                polyglotPyDir, null, pyEntry, pyConnectorEntry, pyReadEntry, readQueriesSpec,
                pyVendorDir, releaseVersion, artifactId, entryId, stagedZip)));
    }

    @FunctionalInterface
    private interface PolyglotReleaseSupplier {
        PolyglotNodejs22ReleaseBuilder.PreparedPolyglotRelease prepare(Path stagedZip) throws Exception;
    }

    private Integer executeManagedPolyglotDeploy(
        DeploymentEngine engine,
        PrintWriter out,
        String flagName,
        String tempPrefix,
        PolyglotReleaseSupplier builder
    ) throws Exception {
        DeploymentConfiguration loadedConfiguration = CliSupport.configuration(config);
        EnvironmentConfiguration envConfig = loadedConfiguration.environments().get(environment);
        if (envConfig == null) {
            throw new IllegalArgumentException("Unknown environment " + environment);
        }
        if (!DeploymentEngine.REMOTE_HTTP_TARGET_TYPE.equals(envConfig.targetType())) {
            throw new IllegalArgumentException(
                flagName + " requires a remote-http managed environment; found target type " + envConfig.targetType());
        }
        RemoteHttpTargetConfiguration remoteConfig =
            CliSupport.JSON.convertValue(envConfig.targetConfiguration(), RemoteHttpTargetConfiguration.class);
        if (!remoteConfig.isManaged()) {
            throw new IllegalArgumentException(
                flagName + " requires a remote-http environment with mode MANAGED; found mode " + remoteConfig.mode());
        }
        Path targetPath = writeRelease == null ? null : writeRelease.toAbsolutePath().normalize();
        if (targetPath != null) {
            validateWriteReleasePath(targetPath);
        }
        Path stagedZip = Files.createTempFile(tempPrefix, ".zip");
        try {
            PolyglotNodejs22ReleaseBuilder.PreparedPolyglotRelease prepared = builder.prepare(stagedZip);
            RemoteArtifactUploader uploader = new RemoteArtifactUploader(remoteConfig, credentials);
            RemoteArtifactUploader.UploadResult uploaded = uploader.upload(prepared.artifactId(), prepared.bundleZip());
            if (!prepared.fileDigest().artifactDigest().equals(uploaded.artifactDigest())) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    "Uploaded polyglot bundle digest " + uploaded.artifactDigest()
                        + " does not match local bundle digest " + prepared.fileDigest().artifactDigest());
            }
            if (uploaded.versionId().isBlank()) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    "Polyglot bundle upload returned no version ID; cannot pin the release artifact URI");
            }
            String pinnedArtifactUri = uploaded.pinnedArtifactUri();
            byte[] remoteReleaseBytes = prepared.buildRemoteReleaseBytes(pinnedArtifactUri);
            LoadedRelease releaseIdentity = DeploymentEngine.loadRemoteS3Release(remoteReleaseBytes, prepared.contract());
            if (targetPath != null) {
                if (targetPath.getParent() != null) {
                    Files.createDirectories(targetPath.getParent());
                }
                validateWriteReleasePath(targetPath);
                Files.write(targetPath, remoteReleaseBytes, LinkOption.NOFOLLOW_LINKS,
                    StandardOpenOption.WRITE, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }
            DeploymentResult result = engine.deployRemoteRelease(
                environment, remoteReleaseBytes, Path.of(".tpf"), loadedConfiguration, prepared.contract());
            emitDeployOutput(out, result, releaseIdentity, pinnedArtifactUri);
            return 0;
        } finally {
            Files.deleteIfExists(stagedZip);
        }
    }

    private void validateWriteReleasePath(Path targetPath) throws IOException {
        if (release != null && isSameFileOrPath(targetPath, release)) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --release template in place");
        }
        if (worker != null && isSameFileOrPath(targetPath, worker)) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --worker archive");
        }
        if (polyglotTsDir != null) {
            if (isSameFileOrPath(targetPath, polyglotTsDir)) {
                throw new IllegalArgumentException(
                    "--write-release must not overwrite --polyglot-ts directory");
            }
            for (String discovered : List.of(
                "pipeline.yaml", "pipeline.tpl", "read-queries.source.json",
                "index.ts", "handler.ts", "src/index.ts", "src/handler.ts")) {
                Path candidate = polyglotTsDir.resolve(discovered);
                if (Files.exists(candidate) && isSameFileOrPath(targetPath, candidate)) {
                    throw new IllegalArgumentException(
                        "--write-release must not overwrite discovered TypeScript project file " + discovered);
                }
            }
        }
        if (tsEntry != null && isSameFileOrPath(targetPath, resolveRelativeTo(polyglotTsDir, tsEntry))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --ts-entry file");
        }
        if (tsConnectorEntry != null && isSameFileOrPath(targetPath, resolveRelativeTo(polyglotTsDir, tsConnectorEntry))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --ts-connector-entry file");
        }
        if (tsReadEntry != null && isSameFileOrPath(targetPath, resolveRelativeTo(polyglotTsDir, tsReadEntry))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --ts-read-entry file");
        }
        if (polyglotPyDir != null) {
            if (isSameFileOrPath(targetPath, polyglotPyDir)) {
                throw new IllegalArgumentException(
                    "--write-release must not overwrite --polyglot-py directory");
            }
            for (String discovered : List.of(
                "pipeline.tpl", "pipeline.yaml", "read-queries.source.json",
                "index.py", "handler.py", "src/index.py", "src/handler.py")) {
                Path candidate = polyglotPyDir.resolve(discovered);
                if (Files.exists(candidate) && isSameFileOrPath(targetPath, candidate)) {
                    throw new IllegalArgumentException(
                        "--write-release must not overwrite discovered Python project file " + discovered);
                }
            }
        }
        if (pyEntry != null && isSameFileOrPath(targetPath, resolveRelativeTo(polyglotPyDir, pyEntry))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --py-entry file");
        }
        if (pyConnectorEntry != null && isSameFileOrPath(targetPath, resolveRelativeTo(polyglotPyDir, pyConnectorEntry))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --py-connector-entry file");
        }
        if (pyReadEntry != null && isSameFileOrPath(targetPath, resolveRelativeTo(polyglotPyDir, pyReadEntry))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --py-read-entry file");
        }
        if (pyVendorDir != null && isSameFileOrPath(targetPath, resolveRelativeTo(polyglotPyDir, pyVendorDir))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --py-vendor-dir directory");
        }
        if (readQueriesSpec != null && isSameFileOrPath(targetPath,
            resolveRelativeTo(polyglotPyDir != null ? polyglotPyDir : polyglotTsDir, readQueriesSpec))) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --read-queries file");
        }
        if (config != null && isSameFileOrPath(targetPath, config)) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --config file");
        }
        if (contract != null && isSameFileOrPath(targetPath, contract)) {
            throw new IllegalArgumentException(
                "--write-release must not overwrite --contract file");
        }
        if (Files.isSymbolicLink(targetPath)) {
            throw new IllegalArgumentException("--write-release must not be a symbolic link");
        }
    }

    private static Path resolveRelativeTo(Path baseDir, Path candidate) {
        return (candidate.isAbsolute() || baseDir == null) ? candidate : baseDir.resolve(candidate);
    }

    private static boolean isSameFileOrPath(Path left, Path right) throws IOException {
        Path normalizedLeft = left.toAbsolutePath().normalize();
        Path normalizedRight = right.toAbsolutePath().normalize();
        if (normalizedLeft.equals(normalizedRight)) {
            return true;
        }
        return Files.exists(normalizedLeft) && Files.exists(normalizedRight)
            && Files.isSameFile(normalizedLeft, normalizedRight);
    }

    private void validateWorkerOptionCombinations() {
        int modeCount = (worker != null ? 1 : 0)
            + (polyglotTsDir != null ? 1 : 0)
            + (polyglotPyDir != null ? 1 : 0);
        if (modeCount > 1) {
            throw new IllegalArgumentException("--worker, --polyglot-ts, and --polyglot-py are mutually exclusive");
        }
        boolean hasTsOpts = tsEntry != null || tsConnectorEntry != null || tsReadEntry != null || esbuildBin != null;
        boolean hasPyOpts = pyEntry != null || pyConnectorEntry != null || pyReadEntry != null || pyVendorDir != null;
        if (worker != null) {
            if (artifacts != null && !artifacts.isEmpty()) {
                throw new IllegalArgumentException("--worker cannot be combined with --artifact");
            }
            if (hasTsOpts || hasPyOpts || readQueriesSpec != null) {
                throw new IllegalArgumentException(
                    "Polyglot build options cannot be combined with --worker");
            }
            return;
        }
        if (polyglotTsDir != null) {
            if (artifacts != null && !artifacts.isEmpty()) {
                throw new IllegalArgumentException("--polyglot-ts cannot be combined with --artifact");
            }
            if (hasPyOpts) {
                throw new IllegalArgumentException(
                    "--py-entry, --py-connector-entry, --py-read-entry, and --py-vendor-dir require --polyglot-py");
            }
            if (entryClass != null || contract != null) {
                throw new IllegalArgumentException("--entry-class and --contract are only supported with --worker");
            }
            return;
        }
        if (polyglotPyDir != null) {
            if (artifacts != null && !artifacts.isEmpty()) {
                throw new IllegalArgumentException("--polyglot-py cannot be combined with --artifact");
            }
            if (hasTsOpts) {
                throw new IllegalArgumentException(
                    "--ts-entry, --ts-connector-entry, --ts-read-entry, and --esbuild require --polyglot-ts");
            }
            if (entryClass != null || contract != null) {
                throw new IllegalArgumentException("--entry-class and --contract are only supported with --worker");
            }
            return;
        }
        if (hasTsOpts) {
            throw new IllegalArgumentException(
                "--ts-entry, --ts-connector-entry, --ts-read-entry, and --esbuild require --polyglot-ts");
        }
        if (hasPyOpts) {
            throw new IllegalArgumentException(
                "--py-entry, --py-connector-entry, --py-read-entry, and --py-vendor-dir require --polyglot-py");
        }
        if (readQueriesSpec != null) {
            throw new IllegalArgumentException("--read-queries requires --polyglot-ts or --polyglot-py");
        }
        if (releaseVersion != null || artifactId != null || entryId != null
            || entryClass != null || contract != null || writeRelease != null) {
            throw new IllegalArgumentException(
                "--release-version, --artifact-id, --entry-id, --entry-class, --contract, and --write-release require --worker, --polyglot-ts, or --polyglot-py");
        }
    }

    private void emitDeployOutput(
        PrintWriter out,
        DeploymentResult result,
        LoadedRelease releaseIdentity,
        String uploadedWorkerArtifactUri
    ) throws Exception {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("operation", "deploy");
        response.put("environment", environment);
        response.put("status", result.status().name());
        response.put("deploymentId", result.deploymentId());
        response.put("descriptorDigest", releaseIdentity.descriptorDigest());
        response.put("pipelineId", releaseIdentity.descriptor().pipelineId());
        response.put("contractVersion", releaseIdentity.descriptor().contractVersion());
        response.put("releaseVersion", releaseIdentity.descriptor().releaseVersion());
        response.put("registration", result.registration().name());
        response.put("physicalDeployment", result.physicalDeployment().name());
        response.put("runtimeVerification", result.runtimeVerification().name());
        response.put("activation", result.activation().name());
        if (!result.applicationId().isBlank()) {
            response.put("applicationId", result.applicationId());
        }
        if (!result.executionApiUrl().isBlank()) {
            response.put("executionApiUrl", result.executionApiUrl());
        }
        if (!result.consoleExecutionUrl().isBlank()) {
            response.put("consoleExecutionUrl", result.consoleExecutionUrl());
        }
        if (uploadedWorkerArtifactUri != null && !uploadedWorkerArtifactUri.isBlank()) {
            response.put("artifactUri", uploadedWorkerArtifactUri);
        }
        if (output.equals("json")) {
            CliSupport.json(out, response);
        } else {
            out.printf(
                "%s deployment %s for %s/%s/%s (%s)%n",
                result.status(), result.deploymentId(), response.get("pipelineId"), response.get("contractVersion"),
                response.get("releaseVersion"), response.get("descriptorDigest"));
            if (!result.executionApiUrl().isBlank()) {
                out.printf("Execution API URL: %s%n", result.executionApiUrl());
            }
            if (!result.consoleExecutionUrl().isBlank()) {
                out.printf("Console Execution URL: %s%n", result.consoleExecutionUrl());
            }
        }
    }

    private void uploadAndVerifyArtifacts(EnvironmentConfiguration envConfig, LoadedRelease releaseIdentity)
        throws Exception {
        if (!DeploymentEngine.REMOTE_HTTP_TARGET_TYPE.equals(envConfig.targetType())) {
            throw new IllegalArgumentException(
                "--artifact upload is supported only for remote-http environments; found target type "
                    + envConfig.targetType());
        }
        Map<String, Path> requested = parseArtifactArguments(artifacts);
        Map<String, PipelineReleaseArtifactDescriptor> declaredById = new LinkedHashMap<>();
        for (PipelineReleaseArtifactDescriptor artifact : releaseIdentity.descriptor().artifacts()) {
            declaredById.put(artifact.artifactId(), artifact);
        }
        // Fail fast against the immutable descriptor BEFORE uploading anything.
        for (Map.Entry<String, Path> entry : requested.entrySet()) {
            String artifactId = entry.getKey();
            PipelineReleaseArtifactDescriptor declared = declaredById.get(artifactId);
            if (declared == null) {
                throw new IllegalArgumentException(
                    "Artifact " + artifactId + " is not declared in pipeline-release.json");
            }
            RemoteArtifactUploader.FileDigest localDigest = RemoteArtifactUploader.digestFile(entry.getValue());
            if (!declared.digest().equals(localDigest.artifactDigest())) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    "Local artifact " + artifactId + " digest " + localDigest.artifactDigest()
                        + " does not match immutable pipeline-release.json digest " + declared.digest());
            }
        }
        RemoteHttpTargetConfiguration remoteConfig =
            CliSupport.JSON.convertValue(envConfig.targetConfiguration(), RemoteHttpTargetConfiguration.class);
        RemoteArtifactUploader uploader = new RemoteArtifactUploader(remoteConfig, credentials);
        for (Map.Entry<String, Path> entry : requested.entrySet()) {
            String artifactId = entry.getKey();
            PipelineReleaseArtifactDescriptor declared = declaredById.get(artifactId);
            RemoteArtifactUploader.UploadResult uploaded = uploader.upload(artifactId, entry.getValue());
            verifyUploadedArtifactMatchesDescriptor(uploaded, declared);
        }
    }

    static Map<String, Path> parseArtifactArguments(List<String> rawArguments) {
        Map<String, Path> parsed = new LinkedHashMap<>();
        for (String raw : rawArguments) {
            int separator = raw == null ? -1 : raw.indexOf('=');
            if (separator <= 0 || separator == raw.length() - 1) {
                throw new IllegalArgumentException(
                    "--artifact must use <artifactId>=<path>: " + raw);
            }
            String artifactId = RemoteArtifactUploader.validateArtifactId(raw.substring(0, separator).trim());
            String pathText = raw.substring(separator + 1).trim();
            if (pathText.isEmpty()) {
                throw new IllegalArgumentException("--artifact path is required for " + artifactId);
            }
            if (parsed.put(artifactId, Path.of(pathText)) != null) {
                throw new IllegalArgumentException("Duplicate --artifact entry for " + artifactId);
            }
        }
        return parsed;
    }

    static void verifyUploadedArtifactMatchesDescriptor(
        RemoteArtifactUploader.UploadResult uploaded,
        PipelineReleaseArtifactDescriptor declared
    ) throws DeploymentException {
        if (!declared.digest().equals(uploaded.artifactDigest())) {
            throw new DeploymentException(
                DeploymentException.FailureClass.TARGET,
                "Uploaded artifact " + declared.artifactId() + " digest " + uploaded.artifactDigest()
                    + " does not match immutable pipeline-release.json digest " + declared.digest());
        }
        if (declared.uri() != null && declared.uri().startsWith("s3://")) {
            String effectiveUri = uploaded.pinnedArtifactUri();
            if (!s3UriMatches(effectiveUri, declared.uri())) {
                throw new DeploymentException(
                    DeploymentException.FailureClass.TARGET,
                    "Uploaded artifact " + declared.artifactId() + " URI " + effectiveUri
                        + " does not match immutable pipeline-release.json URI " + declared.uri());
            }
        }
    }

    private static boolean s3UriMatches(String uploadedUri, String declaredUri) {
        String normalizedDeclared = normalizePercentEncodingCase(declaredUri);
        String normalizedUploaded = normalizePercentEncodingCase(uploadedUri);
        if (normalizedDeclared.equals(normalizedUploaded)) {
            return true;
        }
        // When the descriptor omits ?versionId=..., accept a version-pinned S3 URI for the exact same bucket/key.
        if (!normalizedDeclared.contains("?") && normalizedUploaded != null) {
            int queryIndex = normalizedUploaded.indexOf('?');
            if (queryIndex > 0 && normalizedDeclared.equals(normalizedUploaded.substring(0, queryIndex))) {
                return true;
            }
        }
        return false;
    }

    private static String normalizePercentEncodingCase(String uri) {
        if (uri == null || uri.indexOf('%') < 0) {
            return uri;
        }
        StringBuilder normalized = new StringBuilder(uri.length());
        for (int i = 0; i < uri.length(); i++) {
            char ch = uri.charAt(i);
            if (ch == '%' && i + 2 < uri.length()
                && isHexDigit(uri.charAt(i + 1)) && isHexDigit(uri.charAt(i + 2))) {
                normalized.append('%')
                    .append(Character.toUpperCase(uri.charAt(i + 1)))
                    .append(Character.toUpperCase(uri.charAt(i + 2)));
                i += 2;
            } else {
                normalized.append(ch);
            }
        }
        return normalized.toString();
    }

    private static boolean isHexDigit(char ch) {
        return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F');
    }
}
