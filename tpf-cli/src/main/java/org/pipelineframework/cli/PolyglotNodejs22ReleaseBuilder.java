package org.pipelineframework.cli;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.zip.Deflater;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;
import org.pipelineframework.compiler.polyglot.PolyglotCompiler;
import org.pipelineframework.compiler.polyglot.TypeScriptReadQueryEmitter;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.deployment.target.remote.RemoteArtifactUploader;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptorValidator;
import org.pipelineframework.orchestrator.release.PipelineReleasePackageVerifier;

/**
 * Bundles a TypeScript canonical v3 TPF project into a deterministic, platform-independent
 * single-bundle {@code .mjs} ARM64 Lambda ZIP via local {@code esbuild} (zero JDK, zero Maven,
 * zero Docker) and prepares a validated schema-v2 {@code s3://} {@code pipeline-release.json}
 * targeting {@value PipelineReleaseDeployment#PROFILE_AWS_DURABLE_NODEJS22_POLYGLOT_HOST_V1}.
 */
final class PolyglotNodejs22ReleaseBuilder {
    static final String PRIMARY_HANDLER = "index.handler";
    static final String CONNECTOR_HANDLER = "connector.handler";
    static final String READ_QUERY_HANDLER = "read.handler";
    static final String DEFAULT_ARTIFACT_ID = "ts-worker-zip";
    private static final LocalDateTime DETERMINISTIC_ZIP_LOCAL_TIME = LocalDateTime.of(1980, 2, 1, 0, 0, 0);
    private static final long MAX_COMPRESSED_ZIP_BYTES = 50L * 1024L * 1024L;
    private static final long MAX_UNCOMPRESSED_ZIP_BYTES = 250L * 1024L * 1024L;
    private static final int MAX_ESBUILD_LOG_BYTES = 1024 * 1024;
    private static final long ESBUILD_TIMEOUT_SECONDS = 120L;

    record BuildOptions(
        Path projectDir,
        Path pipelineYaml,
        Path entrySource,
        Path connectorEntrySource,
        Path readQueryEntrySource,
        Path readQueriesSpec,
        Path esbuildBin,
        String releaseVersion,
        String artifactId,
        String entryId,
        Path outputZip
    ) {}

    record PreparedPolyglotRelease(
        Path bundleZip,
        RemoteArtifactUploader.FileDigest fileDigest,
        PipelineContractDescriptor contract,
        String artifactId,
        String entryId,
        String releaseVersion,
        PipelineReleaseDescriptor validationDescriptor
    ) {
        PipelineReleaseDescriptor buildRemoteDescriptor(String pinnedS3Uri) {
            if (pinnedS3Uri == null || !pinnedS3Uri.startsWith("s3://")) {
                throw new IllegalArgumentException(
                    "Uploaded polyglot bundle URI must use s3://; received: " + pinnedS3Uri);
            }
            List<PipelineReleaseArtifactDescriptor> remoteArtifacts = new ArrayList<>();
            for (PipelineReleaseArtifactDescriptor artifact : validationDescriptor.artifacts()) {
                remoteArtifacts.add(new PipelineReleaseArtifactDescriptor(
                    artifact.artifactId(),
                    artifact.kind(),
                    artifactId.equals(artifact.artifactId()) ? pinnedS3Uri : artifact.uri(),
                    artifact.digest(),
                    artifact.stepIds(),
                    artifact.capabilities()));
            }
            return new PipelineReleaseDescriptor(
                validationDescriptor.schemaVersion(),
                validationDescriptor.pipelineId(),
                validationDescriptor.contractVersion(),
                validationDescriptor.releaseVersion(),
                validationDescriptor.compiledTruthArtifactId(),
                remoteArtifacts,
                validationDescriptor.deployment());
        }

        byte[] buildRemoteReleaseBytes(String pinnedS3Uri) throws IOException {
            PipelineReleaseDescriptor remoteDescriptor = buildRemoteDescriptor(pinnedS3Uri);
            return (PipelineJson.mapper()
                .writerWithDefaultPrettyPrinter()
                .writeValueAsString(remoteDescriptor) + "\n").getBytes(StandardCharsets.UTF_8);
        }
    }

    PreparedPolyglotRelease build(BuildOptions options) throws IOException, InterruptedException {
        Objects.requireNonNull(options, "options");
        Path projectDir = Objects.requireNonNull(options.projectDir(), "projectDir").toAbsolutePath().normalize().toRealPath();
        if (!Files.isDirectory(projectDir)) {
            throw new IllegalArgumentException("Polyglot TypeScript project directory does not exist: " + projectDir);
        }
        Path pipelineYaml = options.pipelineYaml() != null
            ? requireConfinedFile(projectDir, options.pipelineYaml(), "pipeline.yaml")
            : requireConfinedFile(projectDir, projectDir.resolve("pipeline.yaml"), "pipeline.yaml");
        Path entrySource = resolveRequiredEntry(projectDir, options.entrySource(),
            List.of("index.ts", "handler.ts", "src/index.ts", "src/handler.ts"), "pure function entrypoint");
        Path readQueriesSpec = options.readQueriesSpec() != null
            ? requireConfinedFile(projectDir, options.readQueriesSpec(), "read-queries specification")
            : (Files.exists(projectDir.resolve(TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE))
                ? requireConfinedFile(projectDir,
                    projectDir.resolve(TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE), "read-queries specification")
                : null);

        List<String> esbuildCommand = resolveEsbuildCommand(projectDir, options.esbuildBin());

        Path workDir = Files.createTempDirectory("tpf-ts-bundle-");
        try {
            Path genDir = workDir.resolve("generated");
            PolyglotCompiler.compile(
                PolyglotCompiler.Target.TYPESCRIPT,
                pipelineYaml,
                genDir,
                Optional.ofNullable(readQueriesSpec));

            // Copy generated stubs next to user source inside a clean build staging dir?
            // No: pass --node-paths / keep user entry referencing './generated/...' or compile directly with alias.
            Map<String, byte[]> zipEntries = new TreeMap<>();

            // 1. Always bundle pure business-function entrypoint -> index.mjs
            Path indexMjs = workDir.resolve("index.mjs");
            bundleEntrypoint(esbuildCommand, projectDir, entrySource, indexMjs);
            zipEntries.put("index.mjs", readBoundedFile(indexMjs, MAX_COMPRESSED_ZIP_BYTES, "index.mjs"));

            // 2. Optional Tier-2 connector entrypoint -> connector.mjs
            boolean hasConnector = options.connectorEntrySource() != null;
            if (hasConnector) {
                Path connSource = requireConfinedFile(projectDir, options.connectorEntrySource(), "connector entrypoint");
                Path connMjs = workDir.resolve("connector.mjs");
                bundleEntrypoint(esbuildCommand, projectDir, connSource, connMjs);
                zipEntries.put("connector.mjs", readBoundedFile(connMjs, MAX_COMPRESSED_ZIP_BYTES, "connector.mjs"));
            }

            // 3. Optional ADR 0013 read-query entrypoint -> read.mjs (requires read-queries.json)
            boolean hasReadQueries = Files.isRegularFile(genDir.resolve(PolyglotCompiler.READ_QUERIES_RELATIVE_PATH));
            Path readSource = options.readQueryEntrySource() != null
                ? requireConfinedFile(projectDir, options.readQueryEntrySource(), "read-query entrypoint")
                : null;
            if (readSource != null && !hasReadQueries) {
                throw new IllegalArgumentException(
                    "Read-query entrypoint supplied without " + TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE);
            }
            if (hasReadQueries) {
                if (readSource == null) {
                    throw new IllegalArgumentException(
                        "Project declares read queries (" + TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE
                            + ") but no --ts-read-entry handler was supplied");
                }
                Path readMjs = workDir.resolve("read.mjs");
                bundleEntrypoint(esbuildCommand, projectDir, readSource, readMjs);
                zipEntries.put("read.mjs", readBoundedFile(readMjs, MAX_COMPRESSED_ZIP_BYTES, "read.mjs"));
            }

            // 4. Include exact compiler-emitted META-INF/pipeline/** descriptors.
            Path metaDir = genDir.resolve("META-INF/pipeline");
            try (var stream = Files.walk(metaDir)) {
                List<Path> metaFiles = stream.filter(Files::isRegularFile).sorted().toList();
                for (Path metaFile : metaFiles) {
                    String rel = metaDir.relativize(metaFile).toString().replace('\\', '/');
                    zipEntries.put("META-INF/pipeline/" + rel, Files.readAllBytes(metaFile));
                }
            }

            // 5. Write deterministic ZIP (sorted entries + fixed timestamp + default compression).
            long totalUncompressed = 0L;
            for (var entry : zipEntries.entrySet()) {
                totalUncompressed += entry.getValue().length;
                if (totalUncompressed > MAX_UNCOMPRESSED_ZIP_BYTES) {
                    throw new IllegalArgumentException(
                        "Uncompressed polyglot bundle exceeds AWS Lambda 250 MiB limit");
                }
            }
            Path bundleZip = options.outputZip() != null
                ? options.outputZip().toAbsolutePath().normalize()
                : projectDir.resolve("dist/worker.zip");
            if (Files.isSymbolicLink(bundleZip)) {
                throw new IllegalArgumentException("Output bundle ZIP path must not be a symbolic link: " + bundleZip);
            }
            if (bundleZip.getParent() != null) {
                Files.createDirectories(bundleZip.getParent());
            }
            if (Files.isSymbolicLink(bundleZip)) {
                throw new IllegalArgumentException("Output bundle ZIP path must not be a symbolic link: " + bundleZip);
            }
            writeDeterministicZip(bundleZip, zipEntries);
            long compressedSize = Files.size(bundleZip);
            if (compressedSize > MAX_COMPRESSED_ZIP_BYTES) {
                Files.deleteIfExists(bundleZip);
                throw new IllegalArgumentException(
                    "Compressed polyglot Lambda ZIP (" + compressedSize + " bytes) exceeds 50 MiB limit");
            }

            try (ZipFile zip = new ZipFile(bundleZip.toFile())) {
                RemoteWorkerReleaseBuilder.validateZipSafety(zip, bundleZip.toString());
            }

            byte[] contractBytes = zipEntries.get(PolyglotCompiler.CONTRACT_RELATIVE_PATH);
            if (contractBytes == null) {
                throw new IllegalStateException("Compiled bundle missing " + PolyglotCompiler.CONTRACT_RELATIVE_PATH);
            }
            PipelineContractDescriptor contract = PipelineJson.mapper()
                .readValue(contractBytes, PipelineContractDescriptor.class);
            RemoteArtifactUploader.FileDigest digest = RemoteArtifactUploader.digestFile(bundleZip);
            String shortHash = digest.artifactDigest().substring("sha256:".length(), "sha256:".length() + 12);
            String artifactId = options.artifactId() != null && !options.artifactId().isBlank()
                ? RemoteArtifactUploader.validateArtifactId(options.artifactId().trim())
                : DEFAULT_ARTIFACT_ID;
            String entryId = options.entryId() != null && !options.entryId().isBlank()
                ? options.entryId().trim()
                : artifactId;
            String releaseVersion = options.releaseVersion() != null && !options.releaseVersion().isBlank()
                ? options.releaseVersion().trim()
                : sanitizePipelineId(contract.pipelineId()) + "-" + shortHash;

            List<String> stepIds = contract.steps().stream()
                .map(PipelineBundleStepDescriptor::authoredName)
                .toList();
            LinkedHashSet<String> capabilities = new LinkedHashSet<>();
            if (contract.capabilities().localTransitionExecution()) {
                capabilities.add("local");
            }
            capabilities.addAll(contract.capabilities().transitionWorkerProtocols());

            List<PipelineReleaseDeployment.Entry> entries = new ArrayList<>();
            entries.add(new PipelineReleaseDeployment.Entry(
                entryId,
                artifactId,
                PipelineReleaseDeployment.RUNTIME_NODEJS22,
                ".",
                PRIMARY_HANDLER,
                PipelineReleaseDeployment.TRIGGER_AWS_DURABLE_POLYGLOT_HOST,
                List.of(),
                "."));
            if (hasConnector) {
                entries.add(new PipelineReleaseDeployment.Entry(
                    entryId + "-conn",
                    artifactId,
                    PipelineReleaseDeployment.RUNTIME_NODEJS22,
                    ".",
                    CONNECTOR_HANDLER,
                    PipelineReleaseDeployment.TRIGGER_AWS_DURABLE_POLYGLOT_CONNECTOR_HOST,
                    List.of(),
                    "."));
            }
            if (hasReadQueries) {
                entries.add(new PipelineReleaseDeployment.Entry(
                    entryId + "-read",
                    artifactId,
                    PipelineReleaseDeployment.RUNTIME_NODEJS22,
                    ".",
                    READ_QUERY_HANDLER,
                    PipelineReleaseDeployment.TRIGGER_AWS_DURABLE_POLYGLOT_READ_QUERY_HOST,
                    List.of(),
                    "."));
            }

            PipelineReleaseDescriptor descriptor = new PipelineReleaseDescriptor(
                PipelineReleaseDescriptor.DEPLOYMENT_SCHEMA_VERSION,
                contract.pipelineId(),
                contract.contractVersion(),
                releaseVersion,
                artifactId,
                List.of(new PipelineReleaseArtifactDescriptor(
                    artifactId,
                    "lambda-zip",
                    bundleZip.toUri().toASCIIString(),
                    digest.artifactDigest(),
                    stepIds,
                    List.copyOf(capabilities))),
                new PipelineReleaseDeployment(
                    PipelineReleaseDeployment.PROFILE_AWS_DURABLE_NODEJS22_POLYGLOT_HOST_V1,
                    entries,
                    List.of(),
                    null,
                    PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1));

            PipelineReleaseDescriptorValidator validator = new PipelineReleaseDescriptorValidator();
            validator.validateHosted(descriptor);
            validator.validate(descriptor, contract);
            new PipelineReleasePackageVerifier().verify(descriptor, Map.of(artifactId, bundleZip), metaDir);

            return new PreparedPolyglotRelease(bundleZip, digest, contract, artifactId, entryId, releaseVersion, descriptor);
        } finally {
            deleteRecursively(workDir);
        }
    }

    static List<String> resolveEsbuildCommand(Path projectDir, Path explicitBin) {
        if (explicitBin != null) {
            Path normalized = explicitBin.toAbsolutePath().normalize();
            if (!Files.isExecutable(normalized)) {
                throw new IllegalArgumentException("Explicit esbuild binary is not executable: " + normalized);
            }
            return List.of(normalized.toString());
        }
        String envBin = System.getenv("TPF_ESBUILD_BIN");
        if (envBin != null && !envBin.isBlank()) {
            Path candidate = Path.of(envBin.trim()).toAbsolutePath().normalize();
            if (!Files.isExecutable(candidate)) {
                throw new IllegalArgumentException("TPF_ESBUILD_BIN is not executable: " + candidate);
            }
            return List.of(candidate.toString());
        }
        Path localBin = projectDir.resolve("node_modules/.bin/esbuild");
        if (Files.isExecutable(localBin)) {
            return List.of(localBin.toString());
        }
        if (commandOnPath("esbuild")) {
            return List.of("esbuild");
        }
        if (commandOnPath("npx")) {
            return List.of("npx", "--no-install", "esbuild");
        }
        throw new IllegalStateException(
            "esbuild was not found. Install esbuild in node_modules (devDependencies), put it on PATH, "
                + "or set TPF_ESBUILD_BIN / --esbuild.");
    }

    private static void bundleEntrypoint(
        List<String> esbuildCommand,
        Path projectDir,
        Path sourceFile,
        Path outputFile
    ) throws IOException, InterruptedException {
        List<String> cmd = new ArrayList<>(esbuildCommand);
        cmd.add(sourceFile.toString());
        cmd.add("--bundle");
        cmd.add("--platform=node");
        cmd.add("--target=node22");
        cmd.add("--format=esm");
        cmd.add("--external:@aws-sdk/*");
        cmd.add("--outfile=" + outputFile);

        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.directory(projectDir.toFile());
        pb.redirectErrorStream(true);
        Process process = pb.start();
        ByteArrayOutputStream logBuffer = new ByteArrayOutputStream();
        Thread reader = Thread.ofPlatform().daemon(true).start(() -> {
            try (var in = process.getInputStream()) {
                byte[] chunk = new byte[4096];
                int n;
                while ((n = in.read(chunk)) != -1) {
                    int remaining = MAX_ESBUILD_LOG_BYTES - logBuffer.size();
                    if (remaining > 0) {
                        logBuffer.write(chunk, 0, Math.min(n, remaining));
                    }
                }
            } catch (IOException ignored) {
                // Process terminated while reading.
            }
        });
        boolean finished = process.waitFor(ESBUILD_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
            reader.join(1000L);
            throw new IllegalStateException(
                "esbuild bundling timed out after " + ESBUILD_TIMEOUT_SECONDS + "s for " + sourceFile);
        }
        reader.join(5000L);
        String output = logBuffer.toString(StandardCharsets.UTF_8);
        int exit = process.exitValue();
        if (exit != 0) {
            throw new IllegalStateException(
                "esbuild bundling failed (exit " + exit + ") for " + sourceFile + ":\n" + output);
        }
    }

    static void writeDeterministicZip(Path destination, Map<String, byte[]> sortedEntries) throws IOException {
        try (var out = new ZipOutputStream(Files.newOutputStream(destination))) {
            out.setLevel(Deflater.DEFAULT_COMPRESSION);
            Map<String, byte[]> ordered = sortedEntries instanceof TreeMap<String, byte[]>
                ? sortedEntries
                : new TreeMap<>(sortedEntries);
            for (var entry : ordered.entrySet()) {
                ZipEntry zipEntry = new ZipEntry(entry.getKey());
                zipEntry.setTimeLocal(DETERMINISTIC_ZIP_LOCAL_TIME);
                out.putNextEntry(zipEntry);
                out.write(entry.getValue());
                out.closeEntry();
            }
        }
    }

    private static Path resolveRequiredEntry(
        Path projectDir,
        Path explicit,
        List<String> defaults,
        String label
    ) throws IOException {
        if (explicit != null) {
            return requireConfinedFile(projectDir, explicit, label);
        }
        for (String candidate : defaults) {
            Path path = projectDir.resolve(candidate);
            if (Files.exists(path)) {
                return requireConfinedFile(projectDir, path, label);
            }
        }
        throw new IllegalArgumentException(
            "Could not locate " + label + " in " + projectDir + " (checked " + defaults + ")");
    }

    private static Path requireConfinedFile(Path projectDir, Path candidate, String label) throws IOException {
        Path normalized = candidate.isAbsolute()
            ? candidate.toAbsolutePath().normalize()
            : projectDir.resolve(candidate).toAbsolutePath().normalize();
        if (!Files.exists(normalized)) {
            throw new IllegalArgumentException("Specified " + label + " does not exist: " + normalized);
        }
        Path real = normalized.toRealPath();
        if (!real.startsWith(projectDir)) {
            throw new IllegalArgumentException(
                "Specified " + label + " escapes project directory " + projectDir + ": " + real);
        }
        if (!Files.isRegularFile(real)) {
            throw new IllegalArgumentException("Specified " + label + " is not a regular file: " + real);
        }
        return real;
    }

    private static byte[] readBoundedFile(Path file, long maxBytes, String label) throws IOException {
        long size = Files.size(file);
        if (size > maxBytes) {
            throw new IllegalArgumentException(
                "Bundled output " + label + " (" + size + " bytes) exceeds limit of " + maxBytes + " bytes");
        }
        return Files.readAllBytes(file);
    }

    private static boolean commandOnPath(String executable) {
        String pathEnv = System.getenv("PATH");
        if (pathEnv == null || pathEnv.isBlank()) {
            return false;
        }
        for (String dir : pathEnv.split(java.io.File.pathSeparator)) {
            if (dir.isBlank()) continue;
            Path candidate = Path.of(dir).resolve(executable);
            if (Files.isExecutable(candidate)) {
                return true;
            }
        }
        return false;
    }

    private static String sanitizePipelineId(String pipelineId) {
        String sanitized = pipelineId.replaceAll("[^A-Za-z0-9._-]+", "-")
            .replaceAll("^-+|-+$", "");
        if (sanitized.isEmpty()) {
            return "release";
        }
        return sanitized.length() <= 32 ? sanitized : sanitized.substring(0, 32);
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (var stream = Files.walk(root)) {
            stream.sorted((a, b) -> b.compareTo(a)).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // Best-effort cleanup.
                }
            });
        } catch (IOException ignored) {
            // Best-effort cleanup.
        }
    }
}
