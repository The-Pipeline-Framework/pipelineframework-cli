package org.pipelineframework.cli;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.deployment.core.DeploymentEngine;
import org.pipelineframework.deployment.release.ReleaseVerificationException;
import org.pipelineframework.deployment.target.remote.RemoteArtifactUploader;
import org.pipelineframework.orchestrator.PipelineBundleStepDescriptor;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptorValidator;
import org.pipelineframework.orchestrator.release.PipelineReleasePackageVerifier;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/**
 * Inspects a compiled TPF Quarkus Lambda worker ZIP locally, validates archive safety and compiled
 * truth before any network call, and synthesizes or rewrites a schema-v2 {@code s3://}-only
 * {@code pipeline-release.json} descriptor for managed remote HTTP deployment.
 */
final class RemoteWorkerReleaseBuilder {
    static final String DEFAULT_ENTRY_CLASS = "io.quarkus.amazon.lambda.http.LambdaHttpHandler";
    static final String DEFAULT_ARTIFACT_ID = "worker-zip";
    static final String MANAGED_REST_WORKER_PROFILE = "aws-durable-java21-rest-worker-v1";
    static final String MANAGED_REST_WORKER_TRIGGER = "AWS_DURABLE_REST_WORKER";
    private static final String COMPILED_TRUTH_PREFIX = "META-INF/pipeline/";
    private static final String CONTRACT_ENTRY = "META-INF/pipeline/pipeline-contract.json";
    private static final String SHADOW_URI_PREFIX = "file:///tpf-remote-s3-validated/";
    private static final int MAX_ARCHIVE_ENTRIES = 100_000;
    private static final int MAX_NESTED_JAR_BYTES = 64 * 1024 * 1024;
    private static final int MAX_METADATA_BYTES = 8 * 1024 * 1024;
    private static final int MAX_METADATA_FILES = 4096;
    private static final Pattern ENTRY_CLASS_PATTERN =
        Pattern.compile("^[A-Za-z_$][A-Za-z0-9_$]*(\\.[A-Za-z_$][A-Za-z0-9_$]*)*$");

    record BuildOptions(
        Path workerZip,
        Path releaseTemplate,
        Path contractOverride,
        String releaseVersion,
        String artifactId,
        String entryId,
        String entryClass,
        Path pomSourcePath
    ) {
        BuildOptions(
            Path workerZip,
            Path releaseTemplate,
            Path contractOverride,
            String releaseVersion,
            String artifactId,
            String entryId,
            String entryClass
        ) {
            this(workerZip, releaseTemplate, contractOverride, releaseVersion, artifactId, entryId, entryClass, null);
        }
    }

    private record PomCoordinates(String artifactId, String version) {}

    record PreparedRemoteWorker(
        Path workerZip,
        RemoteArtifactUploader.FileDigest fileDigest,
        PipelineContractDescriptor contract,
        String artifactId,
        String entryId,
        String releaseVersion,
        PipelineReleaseDescriptor validationDescriptor,
        Map<String, String> preservedS3Uris
    ) {
        PipelineReleaseDescriptor buildRemoteDescriptor(String pinnedWorkerS3Uri) {
            if (pinnedWorkerS3Uri == null || !pinnedWorkerS3Uri.startsWith("s3://")) {
                throw new IllegalArgumentException(
                    "Uploaded worker artifact URI must use s3://; received: " + pinnedWorkerS3Uri);
            }
            List<PipelineReleaseArtifactDescriptor> remoteArtifacts = new ArrayList<>(validationDescriptor.artifacts().size());
            for (PipelineReleaseArtifactDescriptor artifact : validationDescriptor.artifacts()) {
                String uri;
                if (artifactId.equals(artifact.artifactId())) {
                    uri = pinnedWorkerS3Uri;
                } else {
                    uri = preservedS3Uris.get(artifact.artifactId());
                    if (uri == null || !uri.startsWith("s3://")) {
                        throw new IllegalArgumentException(
                            "Non-s3 artifact URI remained in remote release for " + artifact.artifactId());
                    }
                }
                remoteArtifacts.add(new PipelineReleaseArtifactDescriptor(
                    artifact.artifactId(),
                    artifact.kind(),
                    uri,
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

        byte[] buildRemoteReleaseBytes(String pinnedWorkerS3Uri) throws IOException {
            PipelineReleaseDescriptor remoteDescriptor = buildRemoteDescriptor(pinnedWorkerS3Uri);
            String json = PipelineJson.mapper()
                .writerWithDefaultPrettyPrinter()
                .writeValueAsString(remoteDescriptor) + "\n";
            return json.getBytes(StandardCharsets.UTF_8);
        }
    }

    PreparedRemoteWorker prepare(BuildOptions options) throws IOException {
        Objects.requireNonNull(options, "options");
        Path workerZip = Objects.requireNonNull(options.workerZip(), "workerZip").toAbsolutePath().normalize();
        if (!Files.isRegularFile(workerZip)) {
            throw new IllegalArgumentException("Worker archive does not exist: " + options.workerZip());
        }
        RemoteArtifactUploader.FileDigest fileDigest = RemoteArtifactUploader.digestFile(workerZip);
        String digestHex = fileDigest.artifactDigest().substring("sha256:".length());

        PipelineReleaseDescriptor template = null;
        PipelineReleaseDeployment.Entry templateEntry = null;
        PipelineReleaseArtifactDescriptor templateWorkerArtifact = null;
        if (options.releaseTemplate() != null) {
            Path templatePath = options.releaseTemplate().toAbsolutePath().normalize();
            if (!Files.isRegularFile(templatePath)) {
                throw new IllegalArgumentException("Release template does not exist: " + options.releaseTemplate());
            }
            byte[] templateBytes = Files.readAllBytes(templatePath);
            template = PipelineJson.mapper().readValue(templateBytes, PipelineReleaseDescriptor.class);
            if (template == null || template.deployment() == null
                || template.deployment().entries() == null || template.deployment().entries().size() != 1) {
                throw new IllegalArgumentException(
                    "Release template used with --worker must be a schema-2 descriptor with exactly 1 deployment entry");
            }
            templateEntry = template.deployment().entries().getFirst();
            String templateArtifactId = templateEntry.artifactId();
            templateWorkerArtifact = template.artifacts().stream()
                .filter(candidate -> candidate != null && templateArtifactId.equals(candidate.artifactId()))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException(
                    "Release template deployment entry references unknown artifactId: " + templateArtifactId));
            if (!"lambda-zip".equals(templateWorkerArtifact.kind())) {
                throw new IllegalArgumentException(
                    "Release template worker artifact must have kind lambda-zip; found: " + templateWorkerArtifact.kind());
            }
            if (templateWorkerArtifact.digest() != null && !templateWorkerArtifact.digest().isBlank()
                && !fileDigest.artifactDigest().equals(templateWorkerArtifact.digest())) {
                throw new IllegalArgumentException(
                    "Worker archive digest " + fileDigest.artifactDigest()
                        + " does not match release template digest " + templateWorkerArtifact.digest());
            }
        }

        String explicitPackagePath = templateEntry != null && !isBlank(templateEntry.packagePath())
            ? templateEntry.packagePath().trim()
            : null;
        String entryClass = resolveEntryClass(options.entryClass(), templateEntry);

        String packagePath;
        Map<String, byte[]> compiledTruthFiles;
        String locatedEntryPackagePath;
        try (ZipFile zip = openAndValidateZip(workerZip)) {
            ArchivePackageInspection inspection = inspectArchivePackages(zip, explicitPackagePath, entryClass);
            packagePath = inspection.packagePath();
            compiledTruthFiles = inspection.compiledTruthFiles();
            locatedEntryPackagePath = inspection.entryPackagePath();
        }

        byte[] contractBytes = compiledTruthFiles.get(CONTRACT_ENTRY);
        if (contractBytes == null) {
            throw new IllegalArgumentException(
                "Worker archive is missing " + CONTRACT_ENTRY + " in packagePath '" + packagePath + "'");
        }
        JsonNode contractNode = PipelineJson.mapper().readTree(contractBytes);
        PipelineContractDescriptor contract = parseAndValidateContract(contractBytes);

        if (options.contractOverride() != null) {
            verifyContractOverrideMatches(options.contractOverride(), contractNode);
        }

        if (template != null) {
            if (!Objects.equals(template.pipelineId(), contract.pipelineId())) {
                throw new IllegalArgumentException(
                    "Release template pipelineId '" + template.pipelineId()
                        + "' does not match worker archive contract pipelineId '" + contract.pipelineId() + "'");
            }
            if (!Objects.equals(template.contractVersion(), contract.contractVersion())) {
                throw new IllegalArgumentException(
                    "Release template contractVersion '" + template.contractVersion()
                        + "' does not match worker archive contractVersion '" + contract.contractVersion() + "'");
            }
            if (isBlank(options.entryClass())
                && templateEntry.entryPackagePath() != null
                && !templateEntry.entryPackagePath().isBlank()
                && !templateEntry.entryPackagePath().equals(packagePath)
                && !templateEntry.entryPackagePath().equals(locatedEntryPackagePath)) {
                throw new IllegalArgumentException(
                    "Release template entryPackagePath '" + templateEntry.entryPackagePath()
                        + "' does not match located entryClass package '" + locatedEntryPackagePath + "'");
            }
        }

        Path pomLookupPath = options.pomSourcePath() != null
            ? options.pomSourcePath().toAbsolutePath().normalize()
            : workerZip;
        PomCoordinates pom = readAdjacentPom(pomLookupPath);
        String artifactId = resolveArtifactId(options.artifactId(), templateWorkerArtifact, pom);
        String entryId = resolveEntryId(options.entryId(), templateEntry, artifactId);
        String releaseVersion = resolveReleaseVersion(options.releaseVersion(), template, pom, contract, digestHex);
        String runtimeId = resolveRuntimeId(templateEntry, contract);

        Map<String, String> preservedS3Uris = new LinkedHashMap<>();
        PipelineReleaseDescriptor validationDescriptor = buildValidationDescriptor(
            workerZip,
            fileDigest,
            contract,
            template,
            templateEntry,
            templateWorkerArtifact,
            artifactId,
            entryId,
            releaseVersion,
            runtimeId,
            packagePath,
            locatedEntryPackagePath,
            entryClass,
            preservedS3Uris);

        validateLocallyBeforeUpload(validationDescriptor, contract, artifactId, workerZip, compiledTruthFiles);

        return new PreparedRemoteWorker(
            workerZip,
            fileDigest,
            contract,
            artifactId,
            entryId,
            releaseVersion,
            validationDescriptor,
            Map.copyOf(preservedS3Uris));
    }

    private static ZipFile openAndValidateZip(Path workerZip) throws IOException {
        ZipFile zip;
        try {
            zip = new ZipFile(workerZip.toFile());
        } catch (IOException e) {
            throw new IllegalArgumentException("Worker archive is not a valid ZIP file: " + workerZip, e);
        }
        try {
            validateZipSafety(zip, workerZip.toString());
            return zip;
        } catch (RuntimeException e) {
            zip.close();
            throw e;
        }
    }

    static void validateZipSafety(ZipFile zip, String label) {
        Enumeration<? extends ZipEntry> entries = zip.entries();
        if (!entries.hasMoreElements()) {
            throw new IllegalArgumentException("Worker archive is empty: " + label);
        }
        Set<String> seenNames = new HashSet<>();
        Set<String> seenNormalized = new HashSet<>();
        int count = 0;
        while (entries.hasMoreElements()) {
            count++;
            if (count > MAX_ARCHIVE_ENTRIES) {
                throw new IllegalArgumentException(
                    "Archive exceeds maximum supported entry count (" + MAX_ARCHIVE_ENTRIES + "): " + label);
            }
            ZipEntry entry = entries.nextElement();
            String name = entry.getName();
            validateArchiveEntryName(name, seenNames, seenNormalized, label);
        }
    }

    private static void validateArchiveEntryName(
        String name,
        Set<String> seenNames,
        Set<String> seenNormalized,
        String label
    ) {
        if (name == null || name.isEmpty()) {
            throw new IllegalArgumentException("Archive contains an empty entry name: " + label);
        }
        if (name.startsWith("/") || name.startsWith("\\") || name.indexOf('\\') >= 0) {
            throw new IllegalArgumentException("Unsafe archive entry path (zip-slip): " + name);
        }
        for (int i = 0; i < name.length(); i++) {
            char ch = name.charAt(i);
            if (ch < 0x20 || ch == 0x7f) {
                throw new IllegalArgumentException("Archive entry contains control characters: " + label);
            }
        }
        String trimmed = name.endsWith("/") ? name.substring(0, name.length() - 1) : name;
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Unsafe archive entry path: " + name);
        }
        for (String segment : trimmed.split("/", -1)) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new IllegalArgumentException("Unsafe archive entry path (zip-slip): " + name);
            }
        }
        if (!seenNames.add(name) || !seenNormalized.add(trimmed)) {
            throw new IllegalArgumentException("Duplicate archive entry: " + name);
        }
    }

    private record ArchivePackageInspection(
        String packagePath,
        Map<String, byte[]> compiledTruthFiles,
        String entryPackagePath
    ) {}

    private static boolean isLibJar(String name) {
        return name.startsWith("lib/") && name.indexOf('/', 4) < 0 && name.endsWith(".jar");
    }

    private static void validateClassMagic(ZipFile zip, ZipEntry entry, String packagePath) throws IOException {
        // Check the class file signature here; the worker loader validates the rest.
        try (DataInputStream bytes = new DataInputStream(zip.getInputStream(entry))) {
            if (bytes.readInt() == 0xCAFEBABE) {
                return;
            }
        } catch (EOFException truncated) {
            // A class file must contain all four signature bytes.
        }
        throw new IllegalArgumentException(
            "Invalid handler class file signature: " + entry.getName() + " in " + packagePath);
    }

    private static ArchivePackageInspection inspectArchivePackages(
        ZipFile zip,
        String explicitPackagePath,
        String entryClass
    ) throws IOException {
        String classResource = entryClass.replace('.', '/') + ".class";
        List<String> truthMatches = new ArrayList<>();
        Map<String, byte[]> selectedTruthFiles = null;
        List<String> entryMatches = new ArrayList<>();

        // Inspect archive root "."
        ZipEntry rootClassEntry = zip.getEntry(classResource);
        if (rootClassEntry != null && !rootClassEntry.isDirectory()) {
            validateClassMagic(zip, rootClassEntry, ".");
            entryMatches.add(".");
        }
        if (explicitPackagePath == null) {
            Map<String, byte[]> rootFiles = readCompiledTruthFromZip(zip);
            if (rootFiles.containsKey(CONTRACT_ENTRY)) {
                truthMatches.add(".");
                selectedTruthFiles = rootFiles;
            }
        } else if (".".equals(explicitPackagePath)) {
            selectedTruthFiles = readCompiledTruthFromZip(zip);
        } else {
            ZipEntry declaredEntry = zip.getEntry(explicitPackagePath);
            if (declaredEntry == null || declaredEntry.isDirectory()) {
                throw new IllegalArgumentException(
                    "Declared packagePath JAR is absent from worker archive: " + explicitPackagePath);
            }
        }

        // Collect all nested JARs to inspect in a single pass (each JAR extracted at most once).
        Set<String> jarsToInspect = new LinkedHashSet<>();
        List<String> sortedJars = new ArrayList<>();
        Enumeration<? extends ZipEntry> entries = zip.entries();
        while (entries.hasMoreElements()) {
            ZipEntry entry = entries.nextElement();
            if (entry.isDirectory()) {
                continue;
            }
            String name = entry.getName();
            if (explicitPackagePath == null) {
                if (name.endsWith(".jar")) {
                    sortedJars.add(name);
                }
            } else if (isLibJar(name) || explicitPackagePath.equals(name)) {
                sortedJars.add(name);
            }
        }
        sortedJars.sort(String::compareTo);
        jarsToInspect.addAll(sortedJars);

        for (String jarName : jarsToInspect) {
            ZipEntry jarEntry = zip.getEntry(jarName);
            if (jarEntry == null) {
                continue;
            }
            boolean checkTruth = explicitPackagePath == null || explicitPackagePath.equals(jarName);
            boolean checkEntryClass = isLibJar(jarName);
            Path tempJar = extractBoundedTempJar(zip, jarEntry);
            try (ZipFile nestedZip = new ZipFile(tempJar.toFile())) {
                validateZipSafety(nestedZip, jarName);
                if (checkTruth) {
                    Map<String, byte[]> nestedFiles = readCompiledTruthFromZip(nestedZip);
                    if (explicitPackagePath != null) {
                        selectedTruthFiles = nestedFiles;
                    } else if (nestedFiles.containsKey(CONTRACT_ENTRY)) {
                        truthMatches.add(jarName);
                        if (selectedTruthFiles == null) {
                            selectedTruthFiles = nestedFiles;
                        }
                    }
                }
                if (checkEntryClass) {
                    ZipEntry classEntry = nestedZip.getEntry(classResource);
                    if (classEntry != null && !classEntry.isDirectory()) {
                        validateClassMagic(nestedZip, classEntry, jarName);
                        entryMatches.add(jarName);
                    }
                }
            } finally {
                Files.deleteIfExists(tempJar);
            }
        }

        String resolvedPackagePath;
        if (explicitPackagePath != null) {
            resolvedPackagePath = explicitPackagePath;
        } else {
            if (truthMatches.isEmpty()) {
                throw new IllegalArgumentException(
                    "Worker archive is missing " + CONTRACT_ENTRY + " at archive root or inside any nested JAR");
            }
            if (truthMatches.size() > 1) {
                throw new IllegalArgumentException(
                    "Ambiguous compiled truth: " + CONTRACT_ENTRY + " found in multiple packages: "
                        + truthMatches + ". Provide --release with an explicit deployment entry packagePath.");
            }
            resolvedPackagePath = truthMatches.getFirst();
        }

        if (entryMatches.isEmpty()) {
            throw new IllegalArgumentException(
                "Entry class " + entryClass + " was not found at worker archive root or inside lib/*.jar");
        }
        if (entryMatches.size() > 1) {
            throw new IllegalArgumentException(
                "Entry class " + entryClass + " is shadowed across multiple locations: " + entryMatches);
        }
        return new ArchivePackageInspection(
            resolvedPackagePath,
            selectedTruthFiles == null ? Map.of() : selectedTruthFiles,
            entryMatches.getFirst());
    }

    private static Map<String, byte[]> readCompiledTruthFromZip(ZipFile zip) throws IOException {
        Map<String, byte[]> files = new LinkedHashMap<>();
        long totalBytes = 0L;
        Enumeration<? extends ZipEntry> entries = zip.entries();
        while (entries.hasMoreElements()) {
            ZipEntry entry = entries.nextElement();
            if (entry.isDirectory()) {
                continue;
            }
            String name = entry.getName();
            if (!name.startsWith(COMPILED_TRUTH_PREFIX)) {
                continue;
            }
            if (files.size() >= MAX_METADATA_FILES) {
                throw new IllegalArgumentException("Packaged Compiled Truth exceeds maximum file limit");
            }
            byte[] content;
            try (InputStream in = zip.getInputStream(entry)) {
                content = readBounded(in, MAX_METADATA_BYTES, "Compiled Truth entry " + name);
            }
            totalBytes += content.length;
            if (totalBytes > MAX_METADATA_BYTES) {
                throw new IllegalArgumentException("Packaged Compiled Truth exceeds 8 MiB size limit");
            }
            files.put(name, content);
        }
        return files;
    }

    private static PipelineContractDescriptor parseAndValidateContract(byte[] contractBytes) {
        PipelineContractDescriptor contract;
        try {
            contract = PipelineJson.mapper().readValue(contractBytes, PipelineContractDescriptor.class);
        } catch (JacksonException e) {
            throw new IllegalArgumentException(
                "Invalid " + CONTRACT_ENTRY + " inside worker archive: " + e.getMessage(), e);
        }
        if (contract == null) {
            throw new IllegalArgumentException(CONTRACT_ENTRY + " is empty or null");
        }
        if (isBlank(contract.pipelineId())) {
            throw new IllegalArgumentException(CONTRACT_ENTRY + " is missing required field pipelineId");
        }
        if (isBlank(contract.contractVersion())) {
            throw new IllegalArgumentException(CONTRACT_ENTRY + " is missing required field contractVersion");
        }
        if (isBlank(contract.module())) {
            throw new IllegalArgumentException(CONTRACT_ENTRY + " is missing required field module");
        }
        if (contract.steps() == null || contract.steps().isEmpty()) {
            throw new IllegalArgumentException(CONTRACT_ENTRY + " must declare at least one step");
        }
        for (PipelineBundleStepDescriptor step : contract.steps()) {
            if (step == null || isBlank(step.authoredName())) {
                throw new IllegalArgumentException(CONTRACT_ENTRY + " contains a step with missing authoredName");
            }
        }
        if (contract.canonicalTypes() == null || contract.canonicalTypes().isEmpty()) {
            throw new IllegalArgumentException(CONTRACT_ENTRY + " must declare non-empty canonicalTypes");
        }
        if (contract.capabilities() == null) {
            throw new IllegalArgumentException(CONTRACT_ENTRY + " is missing required field capabilities");
        }
        return contract;
    }

    private static void verifyContractOverrideMatches(Path contractOverridePath, JsonNode zipContractNode)
        throws IOException {
        Path normalized = contractOverridePath.toAbsolutePath().normalize();
        if (!Files.isRegularFile(normalized)) {
            throw new IllegalArgumentException("Contract file does not exist: " + contractOverridePath);
        }
        JsonNode overrideNode;
        try {
            overrideNode = PipelineJson.mapper().readTree(Files.readAllBytes(normalized));
        } catch (IOException | JacksonException e) {
            throw new IllegalArgumentException("Failed to parse --contract file: " + contractOverridePath, e);
        }
        if (!zipContractNode.equals(overrideNode)) {
            throw new IllegalArgumentException(
                "Supplied --contract does not match " + CONTRACT_ENTRY + " inside worker archive");
        }
    }

    private static Path extractBoundedTempJar(ZipFile zip, ZipEntry jarEntry) throws IOException {
        Path tempJar = Files.createTempFile("tpf-worker-lib-", ".jar");
        boolean success = false;
        try {
            try (InputStream in = zip.getInputStream(jarEntry);
                 OutputStream out = Files.newOutputStream(tempJar)) {
                byte[] buffer = new byte[64 * 1024];
                long total = 0L;
                int read;
                while ((read = in.read(buffer)) != -1) {
                    total += read;
                    if (total > MAX_NESTED_JAR_BYTES) {
                        throw new IllegalArgumentException(
                            "Nested JAR exceeds 64 MiB limit: " + jarEntry.getName());
                    }
                    out.write(buffer, 0, read);
                }
            }
            success = true;
            return tempJar;
        } finally {
            if (!success) {
                Files.deleteIfExists(tempJar);
            }
        }
    }

    private static byte[] readBounded(InputStream in, int maxBytes, String label) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int total = 0;
        int read;
        while ((read = in.read(buffer)) != -1) {
            total += read;
            if (total > maxBytes) {
                throw new IllegalArgumentException(label + " exceeds maximum allowed size (" + maxBytes + " bytes)");
            }
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    private static PipelineReleaseDescriptor buildValidationDescriptor(
        Path workerZip,
        RemoteArtifactUploader.FileDigest fileDigest,
        PipelineContractDescriptor contract,
        PipelineReleaseDescriptor template,
        PipelineReleaseDeployment.Entry templateEntry,
        PipelineReleaseArtifactDescriptor templateWorkerArtifact,
        String artifactId,
        String entryId,
        String releaseVersion,
        String runtimeId,
        String packagePath,
        String entryPackagePath,
        String entryClass,
        Map<String, String> preservedS3Uris
    ) {
        String localWorkerUri = workerZip.toUri().toASCIIString();
        if (template == null) {
            List<String> stepIds = contract.steps().stream()
                .map(PipelineBundleStepDescriptor::authoredName)
                .toList();
            LinkedHashSet<String> capabilities = new LinkedHashSet<>();
            if (contract.capabilities().localTransitionExecution()) {
                capabilities.add("local");
            }
            if (contract.capabilities().transitionWorkerProtocols() != null) {
                capabilities.addAll(contract.capabilities().transitionWorkerProtocols());
            }
            PipelineReleaseArtifactDescriptor workerArtifact = new PipelineReleaseArtifactDescriptor(
                artifactId,
                "lambda-zip",
                localWorkerUri,
                fileDigest.artifactDigest(),
                stepIds,
                List.copyOf(capabilities));
            PipelineReleaseDeployment.Entry entry = new PipelineReleaseDeployment.Entry(
                entryId,
                artifactId,
                runtimeId,
                packagePath,
                entryClass,
                MANAGED_REST_WORKER_TRIGGER,
                List.of(),
                entryPackagePath);
            PipelineReleaseDeployment deployment = new PipelineReleaseDeployment(
                MANAGED_REST_WORKER_PROFILE,
                List.of(entry),
                List.of(),
                null);
            return new PipelineReleaseDescriptor(
                PipelineReleaseDescriptor.DEPLOYMENT_SCHEMA_VERSION,
                contract.pipelineId(),
                contract.contractVersion(),
                releaseVersion,
                artifactId,
                List.of(workerArtifact),
                deployment);
        }

        String oldWorkerArtifactId = templateWorkerArtifact.artifactId();
        String compiledTruthArtifactId = template.compiledTruthArtifactId();
        if (oldWorkerArtifactId.equals(compiledTruthArtifactId)) {
            compiledTruthArtifactId = artifactId;
        }
        List<PipelineReleaseArtifactDescriptor> artifacts = new ArrayList<>();
        for (PipelineReleaseArtifactDescriptor candidate : template.artifacts()) {
            if (oldWorkerArtifactId.equals(candidate.artifactId())) {
                artifacts.add(new PipelineReleaseArtifactDescriptor(
                    artifactId,
                    candidate.kind(),
                    localWorkerUri,
                    fileDigest.artifactDigest(),
                    candidate.stepIds(),
                    candidate.capabilities()));
            } else if ("compiled-truth".equals(candidate.kind())
                && (candidate.uri() == null || !candidate.uri().startsWith("s3://"))) {
                // Strip local compiled-truth carrier and point compiledTruthArtifactId at the worker lambda-zip.
                if (candidate.artifactId().equals(compiledTruthArtifactId)) {
                    compiledTruthArtifactId = artifactId;
                }
            } else if (candidate.uri() != null && candidate.uri().startsWith("s3://")) {
                try {
                    DeploymentEngine.validateS3ArtifactUri(candidate.artifactId(), candidate.uri());
                } catch (ReleaseVerificationException invalid) {
                    throw new IllegalArgumentException(invalid.getMessage(), invalid);
                }
                preservedS3Uris.put(candidate.artifactId(), candidate.uri());
                artifacts.add(new PipelineReleaseArtifactDescriptor(
                    candidate.artifactId(),
                    candidate.kind(),
                    SHADOW_URI_PREFIX + candidate.artifactId(),
                    candidate.digest(),
                    candidate.stepIds(),
                    candidate.capabilities()));
            } else {
                throw new IllegalArgumentException(
                    "Release template contains non-s3 artifact '" + candidate.artifactId()
                        + "' (" + candidate.uri() + ") that cannot be uploaded by --worker");
            }
        }

        PipelineReleaseDeployment templateDeployment = template.deployment();
        PipelineReleaseDeployment.Entry updatedEntry = new PipelineReleaseDeployment.Entry(
            entryId,
            artifactId,
            runtimeId,
            packagePath,
            entryClass,
            templateEntry.trigger(),
            templateEntry.bindingIds(),
            entryPackagePath);
        PipelineReleaseDeployment.Check updatedCheck = templateDeployment.check();
        if (updatedCheck != null && templateEntry.entryId().equals(updatedCheck.entryId())
            && !entryId.equals(updatedCheck.entryId())) {
            updatedCheck = new PipelineReleaseDeployment.Check(
                entryId,
                updatedCheck.input(),
                updatedCheck.expectedResult(),
                updatedCheck.timeoutMillis());
        }
        PipelineReleaseDeployment deployment = new PipelineReleaseDeployment(
            templateDeployment.profile(),
            List.of(updatedEntry),
            templateDeployment.bindings(),
            updatedCheck);
        return new PipelineReleaseDescriptor(
            PipelineReleaseDescriptor.DEPLOYMENT_SCHEMA_VERSION,
            contract.pipelineId(),
            contract.contractVersion(),
            releaseVersion,
            compiledTruthArtifactId,
            artifacts,
            deployment);
    }

    private static void validateLocallyBeforeUpload(
        PipelineReleaseDescriptor validationDescriptor,
        PipelineContractDescriptor contract,
        String artifactId,
        Path workerZip,
        Map<String, byte[]> compiledTruthFiles
    ) throws IOException {
        PipelineReleaseDescriptorValidator validator = new PipelineReleaseDescriptorValidator();
        validator.validateHosted(validationDescriptor);
        validator.validate(validationDescriptor, contract);

        Path tempCompiledTruthDir = Files.createTempDirectory("tpf-worker-truth-");
        try {
            for (Map.Entry<String, byte[]> entry : compiledTruthFiles.entrySet()) {
                String relative = entry.getKey().substring(COMPILED_TRUTH_PREFIX.length());
                Path target = tempCompiledTruthDir.resolve(relative).normalize();
                if (!target.startsWith(tempCompiledTruthDir)) {
                    throw new IllegalArgumentException("Unsafe compiled truth entry: " + entry.getKey());
                }
                if (target.getParent() != null) {
                    Files.createDirectories(target.getParent());
                }
                Files.write(target, entry.getValue());
            }
            new PipelineReleasePackageVerifier().verify(
                validationDescriptor,
                Map.of(artifactId, workerZip),
                tempCompiledTruthDir);
        } finally {
            deleteRecursively(tempCompiledTruthDir);
        }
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
                    // Best-effort cleanup of temp directory.
                }
            });
        } catch (IOException ignored) {
            // Best-effort cleanup of temp directory.
        }
    }

    private static String resolveEntryClass(String explicitEntryClass, PipelineReleaseDeployment.Entry templateEntry) {
        String candidate;
        if (!isBlank(explicitEntryClass)) {
            candidate = explicitEntryClass.trim();
        } else if (templateEntry != null && !isBlank(templateEntry.entryClass())) {
            candidate = templateEntry.entryClass().trim();
        } else {
            candidate = DEFAULT_ENTRY_CLASS;
        }
        if (!ENTRY_CLASS_PATTERN.matcher(candidate).matches()) {
            throw new IllegalArgumentException("entryClass must be a valid Java binary class name: " + candidate);
        }
        return candidate;
    }

    private static String resolveArtifactId(
        String explicitArtifactId,
        PipelineReleaseArtifactDescriptor templateWorkerArtifact,
        PomCoordinates pom
    ) {
        if (!isBlank(explicitArtifactId)) {
            return RemoteArtifactUploader.validateArtifactId(explicitArtifactId.trim());
        }
        if (templateWorkerArtifact != null && !isBlank(templateWorkerArtifact.artifactId())) {
            return RemoteArtifactUploader.validateArtifactId(templateWorkerArtifact.artifactId().trim());
        }
        if (pom != null && !isBlank(pom.artifactId())) {
            try {
                return RemoteArtifactUploader.validateArtifactId(pom.artifactId().trim());
            } catch (IllegalArgumentException ignored) {
                // Fall back to default if pom.xml artifactId contains unsupported characters.
            }
        }
        return DEFAULT_ARTIFACT_ID;
    }

    private static String resolveEntryId(
        String explicitEntryId,
        PipelineReleaseDeployment.Entry templateEntry,
        String artifactId
    ) {
        if (!isBlank(explicitEntryId)) {
            return explicitEntryId.trim();
        }
        if (templateEntry != null && !isBlank(templateEntry.entryId())) {
            return templateEntry.entryId().trim();
        }
        return artifactId;
    }

    private static String resolveReleaseVersion(
        String explicitReleaseVersion,
        PipelineReleaseDescriptor template,
        PomCoordinates pom,
        PipelineContractDescriptor contract,
        String digestHex
    ) {
        if (!isBlank(explicitReleaseVersion)) {
            return explicitReleaseVersion.trim();
        }
        if (template != null && !isBlank(template.releaseVersion())) {
            return template.releaseVersion().trim();
        }
        String shortHash = digestHex.substring(0, 12);
        if (pom != null && !isBlank(pom.version()) && !pom.version().contains("${") && !pom.version().contains(" ")) {
            return pom.version().trim() + "-" + shortHash;
        }
        return shortPipelineId(contract.pipelineId()) + "-" + shortHash;
    }

    private static String resolveRuntimeId(
        PipelineReleaseDeployment.Entry templateEntry,
        PipelineContractDescriptor contract
    ) {
        if (templateEntry != null && !isBlank(templateEntry.runtimeId())) {
            return templateEntry.runtimeId().trim();
        }
        if (contract.placement() != null && contract.placement().present()
            && contract.placement().deployedModules() != null
            && !contract.placement().deployedModules().isEmpty()) {
            Set<String> modules = contract.placement().deployedModules();
            if (modules.size() == 1) {
                return modules.iterator().next();
            }
            if (modules.contains(contract.module())) {
                return contract.module();
            }
            throw new IllegalArgumentException(
                "Multi-module placement " + modules + " cannot be synthesized from a single --worker archive");
        }
        return contract.module();
    }

    private static String shortPipelineId(String pipelineId) {
        String sanitized = pipelineId.replaceAll("[^A-Za-z0-9._-]+", "-")
            .replaceAll("^-+|-+$", "");
        if (sanitized.isEmpty()) {
            return "release";
        }
        return sanitized.length() <= 32 ? sanitized : sanitized.substring(0, 32);
    }

    private static PomCoordinates readAdjacentPom(Path workerZip) {
        Path parent = workerZip.getParent();
        if (parent == null) {
            return null;
        }
        List<Path> candidates = new ArrayList<>();
        if (parent.getFileName() != null && "target".equals(parent.getFileName().toString())
            && parent.getParent() != null) {
            candidates.add(parent.getParent().resolve("pom.xml"));
        }
        candidates.add(parent.resolve("pom.xml"));

        for (Path pomPath : candidates) {
            if (!Files.isRegularFile(pomPath)) {
                continue;
            }
            try {
                DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
                factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
                factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
                factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
                factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
                factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
                factory.setXIncludeAware(false);
                factory.setExpandEntityReferences(false);
                Document doc = factory.newDocumentBuilder().parse(pomPath.toFile());
                Element root = doc.getDocumentElement();
                if (root == null) {
                    continue;
                }
                String artifactId = directChildText(root, "artifactId");
                String version = directChildText(root, "version");
                if (isBlank(version)) {
                    Element parentElement = directChildElement(root, "parent");
                    if (parentElement != null) {
                        version = directChildText(parentElement, "version");
                    }
                }
                return new PomCoordinates(artifactId, version);
            } catch (Exception ignored) {
                // Ignore malformed or unreadable adjacent pom.xml and fall back cleanly.
            }
        }
        return null;
    }

    private static Element directChildElement(Element parent, String tagName) {
        NodeList children = parent.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            Node child = children.item(i);
            if (child instanceof Element element && tagName.equals(element.getTagName())) {
                return element;
            }
        }
        return null;
    }

    private static String directChildText(Element parent, String tagName) {
        Element child = directChildElement(parent, tagName);
        if (child == null) {
            return "";
        }
        String text = child.getTextContent();
        return text == null ? "" : text.trim();
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
