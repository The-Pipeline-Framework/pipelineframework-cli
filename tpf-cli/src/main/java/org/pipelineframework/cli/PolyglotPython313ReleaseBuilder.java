package org.pipelineframework.cli;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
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
 * Packages a Python 3.13 canonical v3 TPF project (zero JDK, zero Maven, zero Docker) into a
 * deterministic ARM64 Lambda ZIP containing {@code index.py}, optional {@code connector.py},
 * optional {@code read.py}, freshly compiled {@code tpf_generated/**} adapters, project Python
 * modules, optional pre-staged pure-Python {@code --py-vendor-dir} packages, and exact
 * compiler-emitted {@code META-INF/pipeline/**} descriptors, then prepares a validated schema-v2
 * {@code s3://} {@code pipeline-release.json} targeting
 * {@value PipelineReleaseDeployment#PROFILE_AWS_DURABLE_PYTHON313_POLYGLOT_HOST_V1}.
 */
final class PolyglotPython313ReleaseBuilder {
    static final String PRIMARY_HANDLER = "index.handler";
    static final String CONNECTOR_HANDLER = "connector.handler";
    static final String READ_QUERY_HANDLER = "read.handler";
    static final String DEFAULT_ARTIFACT_ID = "py-worker-zip";
    private static final String GENERATED_PACKAGE_PREFIX = "tpf_generated/";
    private static final LocalDateTime DETERMINISTIC_ZIP_LOCAL_TIME = LocalDateTime.of(1980, 2, 1, 0, 0, 0);
    private static final long MAX_COMPRESSED_ZIP_BYTES = 50L * 1024L * 1024L;
    private static final long MAX_UNCOMPRESSED_ZIP_BYTES = 250L * 1024L * 1024L;
    private static final int MAX_PACKAGE_FILES = 50_000;

    private static final Set<String> EXCLUDED_PROJECT_DIRS = Set.of(
        ".git",
        ".hg",
        ".svn",
        "__pycache__",
        ".venv",
        "venv",
        ".tox",
        ".eggs",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        "node_modules",
        "dist",
        "build",
        "target",
        "META-INF");

    private static final Set<String> EXCLUDED_VENDOR_DIRS = Set.of(
        ".git",
        ".hg",
        ".svn",
        "__pycache__",
        ".venv",
        "venv",
        ".tox",
        ".eggs",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        "node_modules",
        "META-INF");

    private static final java.util.regex.Pattern PYTHON_IDENTIFIER =
        java.util.regex.Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");

    record BuildOptions(
        Path projectDir,
        Path pipelineFile,
        Path entrySource,
        Path connectorEntrySource,
        Path readQueryEntrySource,
        Path readQueriesSpec,
        Path vendorDir,
        String releaseVersion,
        String artifactId,
        String entryId,
        Path outputZip
    ) {}

    PolyglotNodejs22ReleaseBuilder.PreparedPolyglotRelease build(BuildOptions options) throws IOException {
        Objects.requireNonNull(options, "options");
        Path rawProjectDir = Objects.requireNonNull(options.projectDir(), "projectDir").toAbsolutePath().normalize();
        if (!Files.exists(rawProjectDir)) {
            throw new IllegalArgumentException("Polyglot Python project directory does not exist: " + rawProjectDir);
        }
        Path projectDir = rawProjectDir.toRealPath();
        if (!Files.isDirectory(projectDir)) {
            throw new IllegalArgumentException("Polyglot Python project directory is not a directory: " + projectDir);
        }

        Path pipelineFile = resolvePipelineFile(projectDir, options.pipelineFile());
        Path entrySource = resolveRequiredEntry(projectDir, options.entrySource(),
            List.of("index.py", "handler.py", "src/index.py", "src/handler.py"), "pure function entrypoint");
        Path connectorSource = options.connectorEntrySource() != null
            ? requireConfinedFile(projectDir, options.connectorEntrySource(), "connector entrypoint")
            : null;
        Path readSource = options.readQueryEntrySource() != null
            ? requireConfinedFile(projectDir, options.readQueryEntrySource(), "read-query entrypoint")
            : null;
        Path readQueriesSpec = options.readQueriesSpec() != null
            ? requireConfinedFile(projectDir, options.readQueriesSpec(), "read-queries specification")
            : (Files.exists(projectDir.resolve(TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE))
                ? requireConfinedFile(projectDir,
                    projectDir.resolve(TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE), "read-queries specification")
                : null);
        Path vendorDir = options.vendorDir() != null
            ? requireConfinedDirectory(projectDir, options.vendorDir(), "Python vendor directory")
            : null;
        if (vendorDir != null && (vendorDir.equals(projectDir) || projectDir.startsWith(vendorDir))) {
            throw new IllegalArgumentException(
                "--py-vendor-dir must be a dedicated subdirectory inside the project directory, not the project root: "
                    + vendorDir);
        }

        String entryRel = relativeArchivePath(projectDir, entrySource, "pure function entrypoint");
        String primaryHandler = derivePythonHandler(entryRel, "pure function entrypoint");
        String connectorRel = connectorSource != null
            ? relativeArchivePath(projectDir, connectorSource, "connector entrypoint")
            : null;
        String connectorHandler = connectorRel != null
            ? derivePythonHandler(connectorRel, "connector entrypoint")
            : null;
        String readRel = readSource != null
            ? relativeArchivePath(projectDir, readSource, "read-query entrypoint")
            : null;
        String readHandler = readRel != null
            ? derivePythonHandler(readRel, "read-query entrypoint")
            : null;

        Path bundleZip = options.outputZip() != null
            ? options.outputZip().toAbsolutePath().normalize()
            : projectDir.resolve("dist/worker.zip");
        if (Files.isSymbolicLink(bundleZip)) {
            throw new IllegalArgumentException("Output bundle ZIP path must not be a symbolic link: " + bundleZip);
        }

        Path workDir = Files.createTempDirectory("tpf-py-bundle-");
        try {
            Path genDir = workDir.resolve("generated");
            PolyglotCompiler.compile(
                PolyglotCompiler.Target.PYTHON,
                pipelineFile,
                genDir,
                Optional.ofNullable(readQueriesSpec));

            boolean hasConnector = connectorSource != null;
            boolean hasReadQueries = Files.isRegularFile(genDir.resolve(PolyglotCompiler.READ_QUERIES_RELATIVE_PATH));
            if (readSource != null && !hasReadQueries) {
                throw new IllegalArgumentException(
                    "Read-query entrypoint supplied without " + TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE);
            }
            if (hasReadQueries && readSource == null) {
                throw new IllegalArgumentException(
                    "Project declares read queries (" + TypeScriptReadQueryEmitter.DEFAULT_SOURCE_FILE
                        + ") but no --py-read-entry handler was supplied");
            }

            Map<String, byte[]> zipEntries = new TreeMap<>();
            long[] totalUncompressed = {0L};

            // 1. Collect project .py modules preserving package layout (rejecting symlinks and skipped dirs).
            Set<Path> explicitEntryFiles = new LinkedHashSet<>();
            explicitEntryFiles.add(entrySource);
            Set<String> reservedHandlerPaths = new LinkedHashSet<>();
            reservedHandlerPaths.add(entryRel);
            if (connectorSource != null) {
                explicitEntryFiles.add(connectorSource);
                reservedHandlerPaths.add(connectorRel);
            }
            if (readSource != null) {
                explicitEntryFiles.add(readSource);
                reservedHandlerPaths.add(readRel);
            }
            collectProjectPythonFiles(projectDir, vendorDir, bundleZip, explicitEntryFiles, zipEntries, totalUncompressed);

            // 2. Stage freshly compiled TPF Python adapters under tpf_generated/ package so user code
            //    can import from tpf_generated.lambda_fn / lambda_connector / lambda_read / types without
            //    shadowing Python's stdlib types module at the ZIP root.
            putEntry(zipEntries, GENERATED_PACKAGE_PREFIX + "__init__.py", new byte[0], totalUncompressed);
            try (var stream = Files.list(genDir)) {
                List<Path> generatedPyFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".py"))
                    .sorted()
                    .toList();
                for (Path pyFile : generatedPyFiles) {
                    String name = pyFile.getFileName().toString();
                    putEntry(zipEntries, GENERATED_PACKAGE_PREFIX + name,
                        readBoundedFile(pyFile, MAX_COMPRESSED_ZIP_BYTES, name), totalUncompressed);
                }
            }

            // 3. Write required primary entrypoint and optional sibling entrypoints at their exact relative paths
            //    so nested layouts (e.g. src/index.py + src/helpers.py) keep handler and sibling imports aligned.
            putRequiredHandlerModule(zipEntries, entryRel, entrySource, totalUncompressed);
            if (hasConnector) {
                putRequiredHandlerModule(zipEntries, connectorRel, connectorSource, totalUncompressed);
            }
            if (hasReadQueries) {
                putRequiredHandlerModule(zipEntries, readRel, readSource, totalUncompressed);
            }

            // 4. Stage optional pre-installed pure-Python vendor/site-packages directory at ZIP root,
            //    failing closed on any collision with project modules, handler modules, or reserved TPF paths.
            if (vendorDir != null) {
                collectVendorFiles(vendorDir, reservedHandlerPaths, zipEntries, totalUncompressed);
            }

            // 5. Include exact compiler-emitted META-INF/pipeline/** descriptors.
            Path metaDir = genDir.resolve("META-INF/pipeline");
            try (var stream = Files.walk(metaDir)) {
                List<Path> metaFiles = stream.filter(Files::isRegularFile).sorted().toList();
                for (Path metaFile : metaFiles) {
                    String rel = metaDir.relativize(metaFile).toString().replace('\\', '/');
                    putEntry(zipEntries, "META-INF/pipeline/" + rel, Files.readAllBytes(metaFile), totalUncompressed);
                }
            }

            // 6. Write deterministic ZIP with pre- and post-createDirectories symlink checks and 50/250 MiB caps.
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
                    "Compressed polyglot Python Lambda ZIP (" + compressedSize + " bytes) exceeds 50 MiB limit");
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
                PipelineReleaseDeployment.RUNTIME_PYTHON313,
                ".",
                primaryHandler,
                PipelineReleaseDeployment.TRIGGER_AWS_DURABLE_POLYGLOT_HOST,
                List.of(),
                "."));
            if (hasConnector) {
                entries.add(new PipelineReleaseDeployment.Entry(
                    entryId + "-conn",
                    artifactId,
                    PipelineReleaseDeployment.RUNTIME_PYTHON313,
                    ".",
                    connectorHandler,
                    PipelineReleaseDeployment.TRIGGER_AWS_DURABLE_POLYGLOT_CONNECTOR_HOST,
                    List.of(),
                    "."));
            }
            if (hasReadQueries) {
                entries.add(new PipelineReleaseDeployment.Entry(
                    entryId + "-read",
                    artifactId,
                    PipelineReleaseDeployment.RUNTIME_PYTHON313,
                    ".",
                    readHandler,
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
                    PipelineReleaseDeployment.PROFILE_AWS_DURABLE_PYTHON313_POLYGLOT_HOST_V1,
                    entries,
                    List.of(),
                    null,
                    PipelineReleaseDeployment.WORKER_PROTOCOL_POLYGLOT_HOST_V1));

            PipelineReleaseDescriptorValidator validator = new PipelineReleaseDescriptorValidator();
            validator.validateHosted(descriptor);
            validator.validate(descriptor, contract);
            new PipelineReleasePackageVerifier().verify(descriptor, Map.of(artifactId, bundleZip), metaDir);

            return new PolyglotNodejs22ReleaseBuilder.PreparedPolyglotRelease(
                bundleZip, digest, contract, artifactId, entryId, releaseVersion, descriptor);
        } finally {
            deleteRecursively(workDir);
        }
    }

    private static void collectProjectPythonFiles(
        Path projectDir,
        Path vendorDir,
        Path outputZip,
        Set<Path> explicitEntryFiles,
        Map<String, byte[]> zipEntries,
        long[] totalUncompressed
    ) throws IOException {
        Files.walkFileTree(projectDir, EnumSet.noneOf(FileVisitOption.class), Integer.MAX_VALUE,
            new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) throws IOException {
                    if (dir.equals(projectDir)) {
                        return FileVisitResult.CONTINUE;
                    }
                    if (attrs.isSymbolicLink() || Files.isSymbolicLink(dir)) {
                        throw new IllegalArgumentException(
                            "Symbolic link directory is not permitted in Python project: " + dir);
                    }
                    String name = dir.getFileName().toString();
                    if (EXCLUDED_PROJECT_DIRS.contains(name) || name.startsWith(".")) {
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    if (vendorDir != null && dir.toRealPath().equals(vendorDir)) {
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    if (name.equals("tpf_generated")) {
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    if (file.equals(outputZip)) {
                        return FileVisitResult.CONTINUE;
                    }
                    String fileName = file.getFileName().toString();
                    if (attrs.isSymbolicLink() || Files.isSymbolicLink(file)) {
                        if (EXCLUDED_PROJECT_DIRS.contains(fileName) || fileName.startsWith(".")) {
                            return FileVisitResult.CONTINUE;
                        }
                        throw new IllegalArgumentException(
                            "Symbolic link is not permitted in Python project: " + file);
                    }
                    if (!attrs.isRegularFile()) {
                        return FileVisitResult.CONTINUE;
                    }
                    if (!fileName.endsWith(".py")) {
                        return FileVisitResult.CONTINUE;
                    }
                    Path real = file.toRealPath();
                    if (!real.startsWith(projectDir)) {
                        throw new IllegalArgumentException("Python source escapes project directory: " + real);
                    }
                    if (explicitEntryFiles.contains(real)) {
                        return FileVisitResult.CONTINUE;
                    }
                    String rel = projectDir.relativize(real).toString().replace('\\', '/');
                    putEntry(zipEntries, rel, readBoundedFile(real, MAX_COMPRESSED_ZIP_BYTES, rel), totalUncompressed);
                    return FileVisitResult.CONTINUE;
                }
            });
    }

    private static void collectVendorFiles(
        Path vendorDir,
        Set<String> reservedHandlerPaths,
        Map<String, byte[]> zipEntries,
        long[] totalUncompressed
    ) throws IOException {
        Files.walkFileTree(vendorDir, EnumSet.noneOf(FileVisitOption.class), Integer.MAX_VALUE,
            new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                    if (dir.equals(vendorDir)) {
                        return FileVisitResult.CONTINUE;
                    }
                    if (attrs.isSymbolicLink() || Files.isSymbolicLink(dir)) {
                        throw new IllegalArgumentException(
                            "Symbolic link directory is not permitted in --py-vendor-dir: " + dir);
                    }
                    String name = dir.getFileName().toString();
                    if (EXCLUDED_VENDOR_DIRS.contains(name) || name.startsWith(".")) {
                        return FileVisitResult.SKIP_SUBTREE;
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    if (attrs.isSymbolicLink() || Files.isSymbolicLink(file)) {
                        throw new IllegalArgumentException(
                            "Symbolic link is not permitted in --py-vendor-dir: " + file);
                    }
                    if (!attrs.isRegularFile()) {
                        return FileVisitResult.CONTINUE;
                    }
                    String fileName = file.getFileName().toString();
                    if (fileName.endsWith(".pyc") || fileName.endsWith(".pyo") || fileName.startsWith(".")) {
                        return FileVisitResult.CONTINUE;
                    }
                    Path real = file.toRealPath();
                    if (!real.startsWith(vendorDir)) {
                        throw new IllegalArgumentException("Vendor file escapes --py-vendor-dir: " + real);
                    }
                    String rel = vendorDir.relativize(real).toString().replace('\\', '/');
                    if (rel.startsWith("META-INF/pipeline/")
                        || rel.startsWith(GENERATED_PACKAGE_PREFIX)
                        || reservedHandlerPaths.contains(rel)
                        || zipEntries.containsKey(rel)
                        || shadowsExistingPythonModule(rel, zipEntries, reservedHandlerPaths)) {
                        throw new IllegalArgumentException(
                            "Vendor directory entry collides with project or reserved TPF path: " + rel);
                    }
                    putEntry(zipEntries, rel, readBoundedFile(real, MAX_COMPRESSED_ZIP_BYTES, rel), totalUncompressed);
                    return FileVisitResult.CONTINUE;
                }
            });
    }

    private static boolean shadowsExistingPythonModule(
        String rel,
        Map<String, byte[]> zipEntries,
        Set<String> reservedHandlerPaths
    ) {
        if (rel.endsWith("/__init__.py")) {
            String siblingModule = rel.substring(0, rel.length() - "/__init__.py".length()) + ".py";
            return zipEntries.containsKey(siblingModule) || reservedHandlerPaths.contains(siblingModule);
        }
        if (rel.endsWith(".py")) {
            String siblingPkg = rel.substring(0, rel.length() - ".py".length()) + "/__init__.py";
            return zipEntries.containsKey(siblingPkg) || reservedHandlerPaths.contains(siblingPkg);
        }
        return false;
    }

    private static String relativeArchivePath(Path projectDir, Path realFile, String label) {
        String rel = projectDir.relativize(realFile).toString().replace('\\', '/');
        if (!rel.endsWith(".py") || rel.startsWith("/") || rel.contains("..")) {
            throw new IllegalArgumentException("Python " + label + " must be a .py file inside projectDir: " + rel);
        }
        return rel;
    }

    private static String derivePythonHandler(String relativePyPath, String label) {
        String modulePath;
        if (relativePyPath.endsWith("/__init__.py")) {
            modulePath = relativePyPath.substring(0, relativePyPath.length() - "/__init__.py".length());
        } else if (relativePyPath.equals("__init__.py")) {
            throw new IllegalArgumentException(
                "Python " + label + " cannot be root __init__.py; provide a named module such as index.py");
        } else {
            modulePath = relativePyPath.substring(0, relativePyPath.length() - ".py".length());
        }
        for (String segment : modulePath.split("/", -1)) {
            if (!PYTHON_IDENTIFIER.matcher(segment).matches()) {
                throw new IllegalArgumentException(
                    "Python " + label + " path segment '" + segment + "' must be a valid Python identifier: " + relativePyPath);
            }
        }
        return modulePath + ".handler";
    }

    private static void putRequiredHandlerModule(
        Map<String, byte[]> zipEntries,
        String targetEntryName,
        Path sourceFile,
        long[] totalUncompressed
    ) throws IOException {
        byte[] bytes = readBoundedFile(sourceFile, MAX_COMPRESSED_ZIP_BYTES, targetEntryName);
        if (bytes.length == 0) {
            throw new IllegalArgumentException("Python handler module must not be empty: " + sourceFile);
        }
        putEntry(zipEntries, targetEntryName, bytes, totalUncompressed);
    }

    private static void putEntry(
        Map<String, byte[]> zipEntries,
        String entryName,
        byte[] bytes,
        long[] totalUncompressed
    ) {
        if (entryName.startsWith("/") || entryName.contains("\\") || entryName.contains("..")) {
            throw new IllegalArgumentException("Unsafe archive entry name: " + entryName);
        }
        byte[] previous = zipEntries.put(entryName, bytes);
        if (previous != null) {
            totalUncompressed[0] -= previous.length;
        }
        if (zipEntries.size() > MAX_PACKAGE_FILES) {
            throw new IllegalArgumentException(
                "Polyglot Python bundle exceeds maximum supported file count (" + MAX_PACKAGE_FILES + ")");
        }
        totalUncompressed[0] += bytes.length;
        if (totalUncompressed[0] > MAX_UNCOMPRESSED_ZIP_BYTES) {
            throw new IllegalArgumentException(
                "Uncompressed polyglot Python bundle exceeds AWS Lambda 250 MiB limit");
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

    private static Path resolvePipelineFile(Path projectDir, Path explicit) throws IOException {
        if (explicit != null) {
            return requireConfinedFile(projectDir, explicit, "pipeline file");
        }
        for (String candidate : List.of("pipeline.tpl", "pipeline.yaml")) {
            Path path = projectDir.resolve(candidate);
            if (Files.exists(path)) {
                return requireConfinedFile(projectDir, path, candidate);
            }
        }
        throw new IllegalArgumentException(
            "Could not locate pipeline.tpl or pipeline.yaml in " + projectDir);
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
        if (Files.isSymbolicLink(normalized)) {
            throw new IllegalArgumentException("Specified " + label + " must not be a symbolic link: " + normalized);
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

    private static Path requireConfinedDirectory(Path projectDir, Path candidate, String label) throws IOException {
        Path normalized = candidate.isAbsolute()
            ? candidate.toAbsolutePath().normalize()
            : projectDir.resolve(candidate).toAbsolutePath().normalize();
        if (!Files.exists(normalized)) {
            throw new IllegalArgumentException("Specified " + label + " does not exist: " + normalized);
        }
        if (Files.isSymbolicLink(normalized)) {
            throw new IllegalArgumentException("Specified " + label + " must not be a symbolic link: " + normalized);
        }
        Path real = normalized.toRealPath();
        if (!real.startsWith(projectDir)) {
            throw new IllegalArgumentException(
                "Specified " + label + " escapes project directory " + projectDir + ": " + real);
        }
        if (!Files.isDirectory(real)) {
            throw new IllegalArgumentException("Specified " + label + " is not a directory: " + real);
        }
        return real;
    }

    private static byte[] readBoundedFile(Path file, long maxBytes, String label) throws IOException {
        long size = Files.size(file);
        if (size > maxBytes) {
            throw new IllegalArgumentException(
                "Packaged file " + label + " (" + size + " bytes) exceeds limit of " + maxBytes + " bytes");
        }
        return Files.readAllBytes(file);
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
