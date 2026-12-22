package org.pipelineframework.cli;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import org.pipelineframework.deployment.core.DeploymentConfiguration;
import org.pipelineframework.deployment.core.DeploymentEngine;
import org.pipelineframework.deployment.core.EnvironmentConfiguration;
import org.pipelineframework.deployment.core.OAuthClient;
import org.pipelineframework.deployment.core.UserCredentialDirectory;
import org.pipelineframework.deployment.target.remote.RemoteHttpTargetConfiguration;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;
import picocli.CommandLine.Model.CommandSpec;
import tools.jackson.databind.JsonNode;

@Command(name="auth", mixinStandardHelpOptions=true, description="Manage human credentials for remote deployment targets (deploy never prompts).",
        subcommands={AuthCommand.Login.class, AuthCommand.Status.class, AuthCommand.Logout.class})
final class AuthCommand implements Runnable {
    @Spec CommandSpec spec;
    @Override public void run() { spec.commandLine().usage(spec.commandLine().getOut()); }

    private static final String DEFAULT_PROFILE = "remote";
    private static final String LEGACY_PROFILE = "cloud";

    static abstract class Credentials implements Callable<Integer> {
        @Option(names="--profile") String profile;
        @Option(names="--credential-dir", description="Mounted user credential directory") Path directory;
        @Spec CommandSpec spec;
        String selectedProfile() { return profile == null ? DEFAULT_PROFILE : profile; }
        UserCredentialDirectory store() {
            return new UserCredentialDirectory(directory == null ? UserCredentialDirectory.configured(System.getenv()) : directory);
        }
        int failure() {
            spec.commandLine().getErr().println("tpf: Remote authentication failed. Check the credential mount, retry, or run tpf auth login. No tokens printed.");
            return CliSupport.AUTH_FAILURE;
        }
    }
    @Command(name="login", mixinStandardHelpOptions=true, description="Explicit public-client device authorization; discovers issuer/client-id from --endpoint or tpf-deploy.yaml when omitted.")
    static final class Login extends Credentials {
        static final String DISCOVERY_PATH = "/.well-known/tpf-cli-auth";
        private static final int MAX_DISCOVERY_BYTES = 16 * 1024;
        private static final Duration DISCOVERY_TIMEOUT = Duration.ofSeconds(10);

        @Parameters(index="0", arity="0..1", description="Optional remote-http environment name from tpf-deploy.yaml for auth discovery")
        String environment;
        @Option(names="--endpoint", description="Remote target base URL for /.well-known/tpf-cli-auth discovery")
        URI endpoint;
        @Option(names="--config", defaultValue="tpf-deploy.yaml", description="Path to tpf-deploy.yaml for endpoint discovery")
        Path config;
        @Option(names="--issuer", description="OAuth/OIDC issuer URL (discovered from --endpoint or tpf-deploy.yaml when omitted)")
        URI issuer;
        @Option(names="--client-id", description="Public OAuth client ID (discovered from --endpoint or tpf-deploy.yaml when omitted)")
        String clientId;
        @Option(names="--verification-host", description="Additional trusted verification host (exact hostname; repeatable)")
        Set<String> verificationHosts = new LinkedHashSet<>();

        boolean trustedVerificationHost(URI resolvedIssuer, Set<String> trustedHosts, String host) {
            return host != null && (host.equalsIgnoreCase(resolvedIssuer.getHost())
                    || trustedHosts.stream().anyMatch(host::equalsIgnoreCase));
        }

        private record DiscoveredAuth(URI issuer, String clientId, Set<String> verificationHosts) {}

        private static final class UsageException extends IllegalArgumentException {
            UsageException(String message) { super(message); }
        }

        private DiscoveredAuth resolveAuthParameters() throws Exception {
            URI resolvedIssuer = issuer;
            String resolvedClientId = clientId == null ? null : clientId.trim();
            Set<String> trustedHosts = new LinkedHashSet<>(verificationHosts);

            if (resolvedIssuer == null || resolvedClientId == null || resolvedClientId.isBlank()) {
                URI discoveryBase = resolveDiscoveryEndpoint();
                if (discoveryBase == null) {
                    throw new UsageException(
                        "Missing --issuer and --client-id; pass them explicitly or provide --endpoint <url> or an environment in tpf-deploy.yaml");
                }
                DiscoveredAuth discovered = discover(discoveryBase);
                if (resolvedIssuer == null) resolvedIssuer = discovered.issuer();
                if (resolvedClientId == null || resolvedClientId.isBlank()) resolvedClientId = discovered.clientId();
                trustedHosts.addAll(discovered.verificationHosts());
            }
            if (resolvedIssuer == null || resolvedClientId == null || resolvedClientId.isBlank()) {
                throw new UsageException("Both issuer and client-id are required for device login");
            }
            validateHttpsOrLoopback(resolvedIssuer);
            return new DiscoveredAuth(resolvedIssuer, resolvedClientId, trustedHosts);
        }

        private URI resolveDiscoveryEndpoint() throws Exception {
            if (endpoint != null) {
                validateHttpsOrLoopback(endpoint);
                return endpoint;
            }
            Path configPath = config == null ? Path.of("tpf-deploy.yaml") : config;
            if (!Files.isRegularFile(configPath)) {
                if (environment != null && !environment.isBlank()) {
                    throw new UsageException("Deployment configuration does not exist: " + configPath);
                }
                return null;
            }
            DeploymentConfiguration loaded = CliSupport.configuration(configPath);
            EnvironmentConfiguration envConfig;
            if (environment != null && !environment.isBlank()) {
                envConfig = loaded.environments().get(environment.trim());
                if (envConfig == null) {
                    throw new UsageException("Unknown environment " + environment);
                }
            } else {
                var remoteEnvs = loaded.environments().entrySet().stream()
                    .filter(e -> DeploymentEngine.REMOTE_HTTP_TARGET_TYPE.equals(e.getValue().targetType()))
                    .toList();
                if (remoteEnvs.size() != 1) {
                    return null;
                }
                envConfig = remoteEnvs.getFirst().getValue();
            }
            if (!DeploymentEngine.REMOTE_HTTP_TARGET_TYPE.equals(envConfig.targetType())) {
                throw new UsageException(
                    "Auth discovery requires a remote-http environment; found target type " + envConfig.targetType());
            }
            RemoteHttpTargetConfiguration remoteConfig =
                CliSupport.JSON.convertValue(envConfig.targetConfiguration(), RemoteHttpTargetConfiguration.class);
            return remoteConfig.endpoint();
        }

        private static DiscoveredAuth discover(URI baseEndpoint) throws Exception {
            validateHttpsOrLoopback(baseEndpoint);
            String basePath = baseEndpoint.getRawPath();
            if (basePath == null || basePath.isBlank() || basePath.equals("/")) {
                basePath = "";
            } else if (basePath.endsWith("/")) {
                basePath = basePath.substring(0, basePath.length() - 1);
            }
            URI discoveryUri = URI.create(
                baseEndpoint.getScheme() + "://" + baseEndpoint.getRawAuthority() + basePath + DISCOVERY_PATH);
            HttpClient http = HttpClient.newBuilder()
                .connectTimeout(DISCOVERY_TIMEOUT)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
            HttpRequest request = HttpRequest.newBuilder(discoveryUri)
                .timeout(DISCOVERY_TIMEOUT)
                .header("Accept", "application/json")
                .GET()
                .build();
            HttpResponse<byte[]> response = http.send(
                request,
                HttpResponse.BodyHandlers.limiting(HttpResponse.BodyHandlers.ofByteArray(), MAX_DISCOVERY_BYTES));
            if (response.statusCode() != 200) {
                throw new IllegalStateException("Auth discovery returned HTTP " + response.statusCode());
            }
            byte[] body = response.body();
            if (body == null || body.length == 0 || body.length > MAX_DISCOVERY_BYTES) {
                throw new IllegalStateException("Invalid auth discovery response size");
            }
            JsonNode doc = CliSupport.JSON.readTree(new String(body, StandardCharsets.UTF_8));
            if (doc == null || !doc.isObject()) {
                throw new IllegalStateException("Invalid auth discovery JSON");
            }
            String rawIssuer = doc.path("issuer").asString("").trim();
            String rawClientId = doc.path("clientId").asString("").trim();
            if (rawIssuer.isEmpty() || rawClientId.isEmpty()) {
                throw new IllegalStateException("Auth discovery response is missing issuer or clientId");
            }
            URI discoveredIssuer = URI.create(rawIssuer);
            validateHttpsOrLoopback(discoveredIssuer);
            Set<String> hosts = new LinkedHashSet<>();
            JsonNode hostsNode = doc.get("verificationHosts");
            if (hostsNode != null && hostsNode.isArray()) {
                for (JsonNode entry : hostsNode) {
                    if (entry != null && entry.isString()) {
                        String host = entry.asString("").trim();
                        if (isValidHostname(host)) {
                            hosts.add(host);
                        }
                    }
                }
            }
            return new DiscoveredAuth(discoveredIssuer, rawClientId, hosts);
        }

        private static void validateHttpsOrLoopback(URI uri) {
            if (uri == null || uri.getHost() == null || uri.getHost().isBlank() || uri.getUserInfo() != null) {
                throw new IllegalArgumentException("Invalid auth URI");
            }
            String scheme = uri.getScheme();
            String host = uri.getHost();
            boolean loopback = "127.0.0.1".equals(host) || "localhost".equalsIgnoreCase(host) || "::1".equals(host) || "[::1]".equals(host);
            if (!"https".equalsIgnoreCase(scheme) && !("http".equalsIgnoreCase(scheme) && loopback)) {
                throw new IllegalArgumentException("Auth URI must use HTTPS except loopback testing");
            }
        }

        private static boolean isValidHostname(String host) {
            return host != null && !host.isBlank() && host.length() <= 253
                && host.matches("^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$");
        }

        @Override public Integer call() {
            try {
                DiscoveredAuth auth = resolveAuthParameters();
                URI resolvedIssuer = auth.issuer();
                String resolvedClientId = auth.clientId();
                var client = new OAuthClient(resolvedIssuer);
                var device = client.request("device_authorization", Map.of("client_id", resolvedClientId, "scope", "openid offline_access tpf:deploy"));
                String deviceCode = OAuthClient.text(device, "device_code");
                URI verification = URI.create(OAuthClient.text(device, "verification_uri"));
                if (!"https".equals(verification.getScheme()) && !("http".equals(verification.getScheme()) && "127.0.0.1".equals(verification.getHost())))
                    return failure();
                if (!trustedVerificationHost(resolvedIssuer, auth.verificationHosts(), verification.getHost()) || verification.getUserInfo() != null) return failure();
                long ttl = device.path("expires_in").asLong(0);
                int interval = device.path("interval").asInt(5);
                if (ttl <= 0 || ttl > 3600 || interval < 1 || interval > 60) return failure();
                var end = Instant.now().plusSeconds(ttl);
                // User code is the intended device-flow prompt, never an access/refresh/device token.
                spec.commandLine().getOut().printf("Open %s and enter code %s.%n", verification, OAuthClient.text(device, "user_code"));
                spec.commandLine().getOut().flush();
                while (Instant.now().isBefore(end)) {
                    Thread.sleep(interval * 1000L);
                    if (!Instant.now().isBefore(end)) return failure();
                    try {
                        var tokens = client.request("token", Map.of("grant_type", "urn:ietf:params:oauth:grant-type:device_code",
                                "client_id", resolvedClientId, "device_code", deviceCode));
                        store().save(selectedProfile(), resolvedIssuer, resolvedClientId, tokens);
                        spec.commandLine().getOut().println("Signed in. Credentials stored only in the user credential directory.");
                        return 0;
                    } catch (OAuthClient.OAuthFailure protocol) {
                        if (protocol.code.equals("slow_down")) interval += 5;
                        else if (!protocol.code.equals("authorization_pending")) return failure();
                    }
                }
                return failure();
            } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); return failure(); }
            catch (UsageException missingInput) {
                spec.commandLine().getErr().println("tpf: " + missingInput.getMessage());
                return CliSupport.INVALID_INPUT;
            }
            catch (Exception rejected) { return failure(); }
        }
    }
    @Command(name="status", mixinStandardHelpOptions=true, description="Check credentials without printing tokens; refresh if needed.")
    static final class Status extends Credentials {
        @Override public Integer call() {
            try {
                boolean present = store().resolve(selectedProfile()).isPresent();
                spec.commandLine().getOut().println(present ? "Signed in (local credentials available)." : "Not signed in. Run tpf auth login.");
                return present ? 0 : CliSupport.AUTH_FAILURE;
            } catch (Exception unavailable) { return failure(); }
        }
    }
    @Command(name="logout", mixinStandardHelpOptions=true, description="Remove local human credentials (remote and legacy cloud by default); does not revoke issued provider tokens.")
    static final class Logout extends Credentials {
        @Override public Integer call() {
            try {
                UserCredentialDirectory credentials = store();
                credentials.logout(selectedProfile());
                if (profile == null) credentials.logout(LEGACY_PROFILE);
                spec.commandLine().getOut().println("Signed out locally. Human credentials removed.");
                return 0;
            } catch (Exception unavailable) { return failure(); }
        }
    }
}
