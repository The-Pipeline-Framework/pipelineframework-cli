package org.pipelineframework.deployment.target.local;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.pipelineframework.deployment.api.DeploymentException;
import org.pipelineframework.deployment.api.DeploymentPlan;
import org.pipelineframework.deployment.api.DeploymentRequest;
import org.pipelineframework.deployment.api.DeploymentResult;
import org.pipelineframework.deployment.api.DeploymentStatus;
import org.pipelineframework.deployment.api.DeploymentTarget;
import org.pipelineframework.deployment.api.PhysicalDeployment;
import org.pipelineframework.deployment.api.ReleaseRegistration;
import org.pipelineframework.deployment.api.RuntimeVerification;
import org.pipelineframework.deployment.api.StageState;
import org.pipelineframework.deployment.release.VerifiedRelease;
import org.pipelineframework.orchestrator.release.ResolvedPipelineReleaseArtifact;

final class LocalProcessTarget implements DeploymentTarget {
    private static final Object PROCESS_LOCK = new Object();
    private static final long STALE_EXIT_WAIT_SECONDS = 5L;

    private final LocalProcessTargetConfiguration configuration;
    private final Map<String, ResolvedPipelineReleaseArtifact> selected = new HashMap<>();
    private final List<Process> processes = new ArrayList<>();
    private final Map<String, Process> startedByUnit = new LinkedHashMap<>();
    private final List<ProcessHandle> activeHandles = new ArrayList<>();
    private final Map<String, ProcessHandle> activeByUnit = new LinkedHashMap<>();
    private Path deploymentDirectory;

    LocalProcessTarget(LocalProcessTargetConfiguration configuration) {
        this.configuration = configuration;
    }

    @Override
    public DeploymentPlan plan(VerifiedRelease release, DeploymentRequest request) throws DeploymentException {
        Map<String, ResolvedPipelineReleaseArtifact> available = new HashMap<>();
        release.resolved().artifacts().forEach(artifact -> available.put(artifact.descriptor().artifactId(), artifact));
        for (LocalProcessTargetConfiguration.Unit unit : configuration.units()) {
            ResolvedPipelineReleaseArtifact artifact = available.get(unit.artifactId());
            if (artifact == null) throw targetFailure("Unknown local unit artifactId " + unit.artifactId());
            if (!Set.of("jar", "native-binary").contains(artifact.descriptor().kind())) {
                throw targetFailure("Local process unit " + unit.artifactId() + " must be jar or native-binary");
            }
            if (selected.put(unit.artifactId(), artifact) != null) {
                throw targetFailure("Duplicate local unit artifactId " + unit.artifactId());
            }
        }
        return new DeploymentPlan(release, request, "local-process");
    }

    @Override
    public ReleaseRegistration register(DeploymentPlan plan) {
        return new ReleaseRegistration(plan.release().loaded().descriptorDigest(), StageState.NOT_REQUESTED);
    }

    @Override
    public PhysicalDeployment materialize(DeploymentPlan plan, ReleaseRegistration registration) throws DeploymentException {
        String releaseIdentity = plan.release().loaded().descriptorDigest().substring("sha256:".length(), "sha256:".length() + 16);
        String envName = plan.request() != null && plan.request().environment() != null
            ? plan.request().environment().trim()
            : "";
        String identity = envName.isEmpty()
            ? releaseIdentity
            : releaseIdentity + "-" + sha256Prefix(envName, 12);
        deploymentDirectory = configuration.workspace().toAbsolutePath().normalize().resolve(identity);
        try {
            Files.createDirectories(deploymentDirectory);
            synchronized (PROCESS_LOCK) {
                Path lockFile = deploymentDirectory.resolve(".tpf-deploy.lock");
                try (FileChannel channel = FileChannel.open(lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                     FileLock ignoredLock = channel.lock()) {
                    Map<String, String> expectedDigests = new LinkedHashMap<>();
                    for (LocalProcessTargetConfiguration.Unit unit : configuration.units()) {
                        expectedDigests.put(unit.artifactId(), launchConfigDigest(configuration, unit, envName));
                    }
                    ExistingDeployment existing = findExistingLiveDeployment(
                        deploymentDirectory, configuration.units(), expectedDigests);
                    if (existing.allMatching()) {
                        activeHandles.clear();
                        activeByUnit.clear();
                        activeHandles.addAll(existing.matchingHandles());
                        for (int i = 0; i < configuration.units().size() && i < existing.matchingHandles().size(); i++) {
                            activeByUnit.put(configuration.units().get(i).artifactId(), existing.matchingHandles().get(i));
                        }
                        return new PhysicalDeployment(identity, StageState.COMPLETED);
                    }
                    // Partial, stale, or reconfigured previous run: terminate and await exit before replacing.
                    for (ProcessHandle stale : existing.allLiveHandles()) {
                        terminateAndWait(stale);
                    }
                    activeHandles.clear();
                    activeByUnit.clear();
                    for (LocalProcessTargetConfiguration.Unit unit : configuration.units()) {
                        ResolvedPipelineReleaseArtifact artifact = selected.get(unit.artifactId());
                        Path executable = deploymentDirectory.resolve(unit.artifactId());
                        Files.copy(artifact.file(), executable, StandardCopyOption.REPLACE_EXISTING);
                        List<String> command = new ArrayList<>();
                        if (artifact.descriptor().kind().equals("jar")) {
                            command.add(configuration.javaExecutable());
                            command.add("-jar");
                        } else {
                            makeExecutable(executable);
                        }
                        command.add(executable.toString());
                        command.addAll(unit.arguments());
                        ProcessBuilder builder = new ProcessBuilder(command)
                            .directory(deploymentDirectory.toFile())
                            .redirectOutput(deploymentDirectory.resolve(unit.artifactId() + ".out.log").toFile())
                            .redirectError(deploymentDirectory.resolve(unit.artifactId() + ".err.log").toFile());
                        builder.environment().putAll(unit.environment());
                        Process started = builder.start();
                        processes.add(started);
                        startedByUnit.put(unit.artifactId(), started);
                        activeHandles.add(started.toHandle());
                        activeByUnit.put(unit.artifactId(), started.toHandle());
                        writePidRecord(
                            deploymentDirectory.resolve(unit.artifactId() + ".tpf-pid"),
                            started.toHandle(),
                            expectedDigests.get(unit.artifactId()));
                    }
                    return new PhysicalDeployment(identity, StageState.COMPLETED);
                }
            }
        } catch (IOException | IllegalArgumentException e) {
            terminateStartedProcesses();
            throw new DeploymentException(DeploymentException.FailureClass.TARGET, "Failed to start local deployment", e);
        }
    }

    @Override
    public RuntimeVerification verifyRuntime(DeploymentPlan plan, PhysicalDeployment deployment) throws DeploymentException {
        try {
            for (int index = 0; index < configuration.units().size(); index++) {
                LocalProcessTargetConfiguration.Unit unit = configuration.units().get(index);
                ProcessHandle handle = activeHandles.get(index);
                if (unit.readiness().http().isBlank()) {
                    if (!handle.isAlive()) throw new IOException("Process exited before activation: " + unit.artifactId());
                } else {
                    awaitHttp(unit, handle);
                }
            }
            return new RuntimeVerification(StageState.COMPLETED, "All local units are ready");
        } catch (IOException | IllegalArgumentException e) {
            terminateActiveProcesses();
            throw new DeploymentException(DeploymentException.FailureClass.RUNTIME, e.getMessage(), e);
        }
    }

    @Override
    public DeploymentResult activate(DeploymentPlan plan, RuntimeVerification verification) {
        return new DeploymentResult(
            deploymentDirectory.getFileName().toString(), DeploymentStatus.ACTIVE,
            StageState.NOT_REQUESTED, StageState.COMPLETED, verification.state(), StageState.COMPLETED,
            "Local deployment is active");
    }

    private static void awaitHttp(LocalProcessTargetConfiguration.Unit unit, ProcessHandle process) throws IOException {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        Instant deadline = Instant.now().plusSeconds(unit.readiness().timeoutSeconds());
        while (Instant.now().isBefore(deadline)) {
            if (!process.isAlive()) throw new IOException("Process exited before readiness: " + unit.artifactId());
            try {
                HttpResponse<Void> response = client.send(
                    HttpRequest.newBuilder(URI.create(unit.readiness().http())).timeout(Duration.ofSeconds(2)).GET().build(),
                    HttpResponse.BodyHandlers.discarding());
                if (response.statusCode() >= 200 && response.statusCode() < 300) return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while checking readiness", e);
            } catch (IOException ignored) {
                // Retry until the explicit readiness deadline.
            }
            try {
                Thread.sleep(200L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while checking readiness", e);
            }
        }
        throw new IOException("Readiness timed out for " + unit.artifactId());
    }

    private record ExistingDeployment(
        List<ProcessHandle> allLiveHandles,
        List<ProcessHandle> matchingHandles,
        boolean allMatching
    ) {
    }

    private static ExistingDeployment findExistingLiveDeployment(
        Path dir,
        List<LocalProcessTargetConfiguration.Unit> units,
        Map<String, String> expectedDigests
    ) {
        List<ProcessHandle> allLive = new ArrayList<>();
        List<ProcessHandle> matching = new ArrayList<>();
        for (LocalProcessTargetConfiguration.Unit unit : units) {
            Path pidFile;
            try {
                pidFile = dir.resolve(unit.artifactId() + ".tpf-pid");
            } catch (IllegalArgumentException invalidPath) {
                continue;
            }
            if (!Files.isRegularFile(pidFile)) {
                continue;
            }
            try {
                String content = Files.readString(pidFile).trim();
                String[] parts = content.split(":", 3);
                long pid = Long.parseLong(parts[0]);
                long expectedStartMs = parts.length > 1 ? Long.parseLong(parts[1]) : -1L;
                String recordedDigest = parts.length > 2 ? parts[2] : "";
                ProcessHandle.of(pid)
                    .filter(ProcessHandle::isAlive)
                    .filter(handle -> expectedStartMs < 0
                        || handle.info().startInstant().map(Instant::toEpochMilli).map(ms -> ms == expectedStartMs).orElse(true))
                    .ifPresent(handle -> {
                        allLive.add(handle);
                        if (expectedDigests.getOrDefault(unit.artifactId(), "").equals(recordedDigest)) {
                            matching.add(handle);
                        }
                    });
            } catch (IOException | IllegalArgumentException ignored) {
                // Ignore unreadable or corrupted PID tracking record.
            }
        }
        boolean allMatching = matching.size() == units.size() && allLive.size() == units.size();
        return new ExistingDeployment(allLive, matching, allMatching);
    }

    private static String launchConfigDigest(
        LocalProcessTargetConfiguration config,
        LocalProcessTargetConfiguration.Unit unit,
        String envName
    ) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            updateDigest(digest, "env:" + envName);
            updateDigest(digest, "java:" + (config.javaExecutable() == null ? "" : config.javaExecutable()));
            updateDigest(digest, "unit:" + unit.artifactId());
            for (String arg : unit.arguments()) {
                updateDigest(digest, "arg:" + arg);
            }
            for (Map.Entry<String, String> entry : new TreeMap<>(unit.environment()).entrySet()) {
                updateDigest(digest, "var:" + entry.getKey() + "=" + entry.getValue());
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static String sha256Prefix(String value, int hexLength) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            updateDigest(digest, value);
            return HexFormat.of().formatHex(digest.digest()).substring(0, hexLength);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static void updateDigest(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(Integer.toString(bytes.length).getBytes(StandardCharsets.UTF_8));
        digest.update((byte) ':');
        digest.update(bytes);
        digest.update((byte) '\n');
    }

    private static void terminateAndWait(ProcessHandle handle) throws IOException {
        if (!handle.isAlive()) {
            return;
        }
        handle.destroyForcibly();
        try {
            handle.onExit().get(STALE_EXIT_WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for stale process " + handle.pid() + " to exit", e);
        } catch (TimeoutException | ExecutionException e) {
            if (handle.isAlive()) {
                throw new IOException("Stale process " + handle.pid() + " did not terminate within "
                    + STALE_EXIT_WAIT_SECONDS + "s", e);
            }
        }
    }

    private static void writePidRecord(Path pidFile, ProcessHandle handle, String configDigest) throws IOException {
        long startMs = handle.info().startInstant().map(Instant::toEpochMilli).orElse(-1L);
        Files.writeString(pidFile, handle.pid() + ":" + startMs + ":" + configDigest);
    }

    private void terminateActiveProcesses() {
        terminateStartedProcesses();
        for (Map.Entry<String, ProcessHandle> entry : activeByUnit.entrySet()) {
            ProcessHandle handle = entry.getValue();
            if (handle.isAlive()) {
                try {
                    terminateAndWait(handle);
                } catch (IOException ignored) {
                }
            }
            if (deploymentDirectory != null && !handle.isAlive()) {
                try {
                    Files.deleteIfExists(deploymentDirectory.resolve(entry.getKey() + ".tpf-pid"));
                } catch (IOException | IllegalArgumentException ignored) {
                }
            }
        }
        activeByUnit.clear();
        activeHandles.clear();
    }

    void terminateStartedProcesses() {
        for (Map.Entry<String, Process> entry : startedByUnit.entrySet()) {
            Process process = entry.getValue();
            if (process.isAlive()) {
                process.destroyForcibly();
                try {
                    process.waitFor(STALE_EXIT_WAIT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (deploymentDirectory != null && !process.isAlive()) {
                try {
                    Files.deleteIfExists(deploymentDirectory.resolve(entry.getKey() + ".tpf-pid"));
                } catch (IOException | IllegalArgumentException ignored) {
                }
            }
        }
        startedByUnit.clear();
    }

    private static void makeExecutable(Path file) throws IOException {
        try {
            Set<PosixFilePermission> permissions = EnumSet.copyOf(Files.getPosixFilePermissions(file));
            permissions.add(PosixFilePermission.OWNER_EXECUTE);
            Files.setPosixFilePermissions(file, permissions);
        } catch (UnsupportedOperationException ignored) {
            if (!file.toFile().setExecutable(true, true)) throw new IOException("Could not make native artifact executable");
        }
    }

    private static DeploymentException targetFailure(String message) {
        return new DeploymentException(DeploymentException.FailureClass.TARGET, message);
    }
}
