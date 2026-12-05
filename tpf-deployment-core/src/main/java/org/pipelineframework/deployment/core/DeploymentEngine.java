package org.pipelineframework.deployment.core;

import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.deployment.api.DeploymentRequest;
import org.pipelineframework.deployment.api.DeploymentResult;
import org.pipelineframework.deployment.api.DeploymentServices;
import org.pipelineframework.deployment.api.DeploymentTargetProvider;
import org.pipelineframework.deployment.release.CredentialResolver;
import org.pipelineframework.deployment.release.LoadedRelease;
import org.pipelineframework.deployment.release.ReleaseLoader;
import org.pipelineframework.deployment.release.ReleaseVerificationException;
import org.pipelineframework.deployment.release.ReleaseVerifier;
import org.pipelineframework.deployment.release.ResolverProfile;
import org.pipelineframework.deployment.release.VerifiedRelease;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseArtifactDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptorValidator;
import org.pipelineframework.orchestrator.release.ResolvedPipelineRelease;

public final class DeploymentEngine {
    public static final String REMOTE_HTTP_TARGET_TYPE = "remote-http";
    private static final String REMOTE_S3_SHADOW_URI_PREFIX = "file:///tpf-remote-s3-validated/";
    private static final Pattern SAFE_ARTIFACT_ID = Pattern.compile("^[A-Za-z0-9._-]+$");
    private static final Pattern S3_BUCKET_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$");

    private final ObjectMapper mapper;
    private final Map<String, DeploymentTargetProvider<?>> providers;
    private final CredentialResolver credentials;

    public DeploymentEngine(
        ObjectMapper mapper,
        Map<String, DeploymentTargetProvider<?>> providers,
        CredentialResolver credentials
    ) {
        this.mapper = mapper;
        this.providers = Map.copyOf(providers);
        this.credentials = credentials;
    }

    public VerifiedRelease verify(Path release, Path workspace, ResolverProfile profile)
        throws IOException {
        Files.createDirectories(workspace);
        Path destination = Files.createTempDirectory(workspace, "verify-");
        return new ReleaseVerifier().verify(release, destination, profile, credentials);
    }

    public static boolean usesS3Artifacts(PipelineReleaseDescriptor descriptor) {
        if (descriptor == null || descriptor.artifacts() == null) {
            return false;
        }
        return descriptor.artifacts().stream()
            .anyMatch(artifact -> artifact != null && artifact.uri() != null && artifact.uri().startsWith("s3://"));
    }

    public LoadedRelease loadRelease(Path release, EnvironmentConfiguration environment) throws IOException {
        Path normalized = Objects.requireNonNull(release, "release").toAbsolutePath().normalize();
        byte[] originalBytes = Files.readAllBytes(normalized);
        PipelineReleaseDescriptor parsed = tryParseDescriptor(originalBytes);
        if (parsed != null && usesS3Artifacts(parsed)) {
            if (environment == null || !REMOTE_HTTP_TARGET_TYPE.equals(environment.targetType())) {
                String targetType = environment == null ? "unknown" : environment.targetType();
                throw new IllegalArgumentException(
                    "s3:// artifact URIs are supported only for remote-http environments; found target type " + targetType);
            }
            return loadRemoteS3Release(originalBytes, null);
        }
        return new ReleaseLoader().load(normalized);
    }

    public static LoadedRelease loadRemoteS3Release(
        byte[] originalBytes,
        PipelineContractDescriptor verifiedContract
    ) throws IOException {
        if (originalBytes == null || originalBytes.length == 0) {
            throw new IllegalArgumentException("Release descriptor bytes are required");
        }
        PipelineReleaseDescriptor descriptor;
        try {
            descriptor = PipelineJson.mapper().readValue(originalBytes, PipelineReleaseDescriptor.class);
        } catch (tools.jackson.core.JacksonException e) {
            throw new ReleaseVerificationException(
                ReleaseVerificationException.Category.DESCRIPTOR,
                "Failed to parse Pipeline Release Descriptor: " + e.getMessage(),
                e);
        }
        if (descriptor == null || descriptor.artifacts() == null || descriptor.artifacts().isEmpty()) {
            throw new IllegalArgumentException("Release descriptor must contain at least one artifact");
        }
        List<PipelineReleaseArtifactDescriptor> shadowArtifacts = new ArrayList<>(descriptor.artifacts().size());
        int index = 0;
        for (PipelineReleaseArtifactDescriptor artifact : descriptor.artifacts()) {
            if (artifact == null) {
                throw new IllegalArgumentException("Release artifacts must not contain null entries");
            }
            validateS3ArtifactUri(artifact.artifactId(), artifact.uri());
            String shadowSegment = (artifact.artifactId() != null && SAFE_ARTIFACT_ID.matcher(artifact.artifactId()).matches())
                ? artifact.artifactId()
                : "artifact-" + index;
            shadowArtifacts.add(new PipelineReleaseArtifactDescriptor(
                artifact.artifactId(),
                artifact.kind(),
                REMOTE_S3_SHADOW_URI_PREFIX + shadowSegment,
                artifact.digest(),
                artifact.stepIds(),
                artifact.capabilities()));
            index++;
        }
        PipelineReleaseDescriptor shadow = new PipelineReleaseDescriptor(
            descriptor.schemaVersion(),
            descriptor.pipelineId(),
            descriptor.contractVersion(),
            descriptor.releaseVersion(),
            descriptor.compiledTruthArtifactId(),
            shadowArtifacts,
            descriptor.deployment());
        PipelineReleaseDescriptorValidator validator = new PipelineReleaseDescriptorValidator();
        try {
            if (verifiedContract != null) {
                validator.validate(shadow, verifiedContract);
            } else {
                validator.validate(shadow);
            }
            if (shadow.deployment() != null) {
                validator.validateHosted(shadow);
            }
        } catch (IllegalArgumentException e) {
            throw new ReleaseVerificationException(
                ReleaseVerificationException.Category.DESCRIPTOR,
                e.getMessage(),
                e);
        }
        String digest = "sha256:" + sha256Hex(originalBytes);
        return new LoadedRelease(originalBytes, digest, descriptor);
    }

    public DeploymentResult deploy(
        String environmentName,
        Path release,
        Path workspace,
        DeploymentConfiguration configuration
    ) throws Exception {
        EnvironmentConfiguration environment = configuration.environments().get(environmentName);
        if (environment == null) throw new IllegalArgumentException("Unknown environment " + environmentName);
        LoadedRelease loaded = loadRelease(release, environment);
        return deploy(environmentName, loaded, workspace, configuration);
    }

    public DeploymentResult deploy(
        String environmentName,
        LoadedRelease loadedRelease,
        Path workspace,
        DeploymentConfiguration configuration
    ) throws Exception {
        Objects.requireNonNull(loadedRelease, "loadedRelease");
        EnvironmentConfiguration environment = configuration.environments().get(environmentName);
        if (environment == null) throw new IllegalArgumentException("Unknown environment " + environmentName);
        if (usesS3Artifacts(loadedRelease.descriptor())) {
            return deployRemoteRelease(environmentName, loadedRelease.originalBytes(), workspace, configuration, null);
        }
        var profile = configuration.resolverProfiles().get(environment.resolverProfile());
        Path verificationWorkspace = workspace.resolve("verification");
        Files.createDirectories(verificationWorkspace);
        Path descriptorSnapshot = Files.createTempFile(verificationWorkspace, "release-descriptor-", ".json");
        try {
            Files.write(descriptorSnapshot, loadedRelease.originalBytes());
            VerifiedRelease verified = verify(descriptorSnapshot, verificationWorkspace, profile);
            return executeLifecycle(environmentName, environment, verified);
        } finally {
            Files.deleteIfExists(descriptorSnapshot);
        }
    }

    public DeploymentResult deployRemoteRelease(
        String environmentName,
        byte[] descriptorBytes,
        Path workspace,
        DeploymentConfiguration configuration,
        PipelineContractDescriptor verifiedContract
    ) throws Exception {
        EnvironmentConfiguration environment = configuration.environments().get(environmentName);
        if (environment == null) {
            throw new IllegalArgumentException("Unknown environment " + environmentName);
        }
        if (!REMOTE_HTTP_TARGET_TYPE.equals(environment.targetType())) {
            throw new IllegalArgumentException(
                "s3:// artifact URIs are supported only for remote-http environments; found target type "
                    + environment.targetType());
        }
        LoadedRelease loaded = loadRemoteS3Release(descriptorBytes, verifiedContract);
        PipelineContractDescriptor contract = verifiedContract != null
            ? verifiedContract
            : placeholderRemoteContract(loaded.descriptor());
        ResolvedPipelineRelease resolved = new ResolvedPipelineRelease(
            loaded.descriptor(),
            contract,
            List.of(),
            workspace.toAbsolutePath().normalize());
        VerifiedRelease verified = new VerifiedRelease(loaded, resolved);
        return executeLifecycle(environmentName, environment, verified);
    }

    private DeploymentResult executeLifecycle(
        String environmentName,
        EnvironmentConfiguration environment,
        VerifiedRelease verified
    ) throws Exception {
        DeploymentTargetProvider<?> provider = providers.get(environment.targetType());
        if (provider == null) throw new IllegalArgumentException("Unknown deployment target type " + environment.targetType());
        var target = create(provider, environment, new DeploymentServices(credentials));
        String key = verified.loaded().descriptorDigest() + ":" + environmentName;
        var plan = target.plan(verified, new DeploymentRequest(
            environmentName, UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)).toString()));
        var registration = target.register(plan);
        var physical = target.materialize(plan, registration);
        var runtime = target.verifyRuntime(plan, physical);
        return target.activate(plan, runtime);
    }

    private <C> org.pipelineframework.deployment.api.DeploymentTarget create(
        DeploymentTargetProvider<C> provider,
        EnvironmentConfiguration environment,
        DeploymentServices services
    ) {
        C targetConfiguration = mapper.convertValue(environment.targetConfiguration(), provider.configurationType());
        return provider.create(targetConfiguration, services);
    }

    private static PipelineReleaseDescriptor tryParseDescriptor(byte[] rawBytes) {
        if (rawBytes == null || rawBytes.length == 0) {
            return null;
        }
        try {
            return PipelineJson.mapper().readValue(rawBytes, PipelineReleaseDescriptor.class);
        } catch (tools.jackson.core.JacksonException ignored) {
            return null;
        }
    }

    public static void validateS3ArtifactUri(String artifactId, String uriText) throws ReleaseVerificationException {
        String label = (artifactId == null || artifactId.isBlank()) ? "<unnamed>" : artifactId;
        if (uriText == null || !uriText.startsWith("s3://")) {
            throw new ReleaseVerificationException(
                ReleaseVerificationException.Category.DESCRIPTOR,
                "Remote S3 release requires all artifacts to use s3:// URIs (no mixed schemes); invalid URI for artifact "
                    + label + ": " + uriText,
                null);
        }
        for (int i = 0; i < uriText.length(); i++) {
            char ch = uriText.charAt(i);
            if (ch < 0x20 || ch == 0x7f || ch == '\\') {
                throw new ReleaseVerificationException(
                    ReleaseVerificationException.Category.DESCRIPTOR,
                    "Invalid characters in s3:// URI for artifact " + label,
                    null);
            }
        }
        URI parsed;
        try {
            parsed = URI.create(uriText);
        } catch (IllegalArgumentException e) {
            throw new ReleaseVerificationException(
                ReleaseVerificationException.Category.DESCRIPTOR,
                "Malformed s3:// URI for artifact " + label + ": " + e.getMessage(),
                e);
        }
        String bucket = parsed.getRawAuthority();
        String path = parsed.getRawPath();
        if (!"s3".equals(parsed.getScheme())
            || parsed.getRawUserInfo() != null
            || parsed.getPort() != -1
            || bucket == null || bucket.contains("..") || !S3_BUCKET_PATTERN.matcher(bucket).matches()
            || path == null || path.length() <= 1 || !path.startsWith("/")
            || parsed.getRawFragment() != null) {
            throw new ReleaseVerificationException(
                ReleaseVerificationException.Category.DESCRIPTOR,
                "Invalid s3:// URI for artifact " + label + ": expected s3://<bucket>/<key>[?versionId=<id>]",
                null);
        }
        for (String segment : path.substring(1).split("/", -1)) {
            if ("..".equals(segment) || ".".equals(segment)) {
                throw new ReleaseVerificationException(
                    ReleaseVerificationException.Category.DESCRIPTOR,
                    "Unsafe path segment in s3:// URI for artifact " + label,
                    null);
            }
        }
        String rawQuery = parsed.getRawQuery();
        if (rawQuery != null && (!rawQuery.startsWith("versionId=") || rawQuery.length() <= "versionId=".length()
            || rawQuery.contains("&"))) {
            throw new ReleaseVerificationException(
                ReleaseVerificationException.Category.DESCRIPTOR,
                "Unsupported query string in s3:// URI for artifact " + label + "; only ?versionId=<id> is allowed",
                null);
        }
    }

    private static PipelineContractDescriptor placeholderRemoteContract(PipelineReleaseDescriptor descriptor) {
        String contractVersion = descriptor.contractVersion();
        String contractHash = contractVersion != null && contractVersion.startsWith("sha256:")
            && contractVersion.length() == "sha256:".length() + 64
            ? contractVersion.substring("sha256:".length())
            : PipelineContractDescriptor.DEFAULT_CONTRACT_HASH;
        return new PipelineContractDescriptor(
            PipelineContractDescriptor.CURRENT_SCHEMA_VERSION,
            descriptor.pipelineId(),
            descriptor.contractVersion(),
            contractHash,
            "FUNCTION",
            "REST",
            "tpf-remote-s3",
            false,
            "monolith",
            List.of(),
            new PipelineBundleCapabilities(false, List.of()));
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 digest algorithm is unavailable", e);
        }
    }
}
