package org.pipelineframework.deployment.target.remote;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;

public record RemoteHttpTargetConfiguration(
    URI endpoint,
    String organization,
    String application,
    String environment,
    String mode,
    String credential,
    Integer pollIntervalSeconds,
    Integer timeoutSeconds
) {
    public static final String MODE_SELF_MANAGED = "SELF_MANAGED";
    public static final String MODE_MANAGED = "MANAGED";
    public static final int DEFAULT_POLL_INTERVAL_SECONDS = 5;
    public static final int MAX_POLL_INTERVAL_SECONDS = 60;
    public static final int DEFAULT_TIMEOUT_SECONDS = 300;
    public static final int MAX_TIMEOUT_SECONDS = 3600;

    public RemoteHttpTargetConfiguration(
        URI endpoint,
        String organization,
        String application,
        String environment,
        String mode,
        String credential
    ) {
        this(endpoint, organization, application, environment, mode, credential, null, null);
    }

    public RemoteHttpTargetConfiguration {
        if (endpoint == null || organization == null || organization.isBlank() || application == null
            || application.isBlank() || environment == null || environment.isBlank()
            || credential == null || credential.isBlank()) {
            throw new IllegalArgumentException("Remote HTTP target endpoint, identity and credential are required");
        }
        validateEndpointUri(endpoint, "Remote HTTP target endpoint");
        mode = mode == null || mode.isBlank() ? MODE_SELF_MANAGED : mode.trim();
        if (!mode.equals(MODE_SELF_MANAGED) && !mode.equals(MODE_MANAGED)) {
            throw new IllegalArgumentException(
                "Unsupported remote deployment mode " + mode + "; expected SELF_MANAGED or MANAGED");
        }
        pollIntervalSeconds = pollIntervalSeconds == null ? DEFAULT_POLL_INTERVAL_SECONDS : pollIntervalSeconds;
        timeoutSeconds = timeoutSeconds == null ? DEFAULT_TIMEOUT_SECONDS : timeoutSeconds;
        if (pollIntervalSeconds < 1 || pollIntervalSeconds > MAX_POLL_INTERVAL_SECONDS) {
            throw new IllegalArgumentException(
                "Remote HTTP target pollIntervalSeconds must be between 1 and " + MAX_POLL_INTERVAL_SECONDS);
        }
        if (timeoutSeconds < 1 || timeoutSeconds > MAX_TIMEOUT_SECONDS) {
            throw new IllegalArgumentException(
                "Remote HTTP target timeoutSeconds must be between 1 and " + MAX_TIMEOUT_SECONDS);
        }
    }

    public boolean isManaged() {
        return MODE_MANAGED.equals(mode);
    }

    URI endpointUri(String path) {
        String normalizedPath = path == null ? "" : path.trim();
        if (!normalizedPath.isEmpty() && !normalizedPath.startsWith("/")) {
            normalizedPath = "/" + normalizedPath;
        }
        String basePath = endpoint.getRawPath();
        if (basePath == null || basePath.isBlank() || basePath.equals("/")) {
            basePath = "";
        } else if (basePath.endsWith("/")) {
            basePath = basePath.substring(0, basePath.length() - 1);
        }
        String endpointQuery = endpoint.getRawQuery();
        String combined = basePath + normalizedPath;
        int fragmentIndex = combined.indexOf('#');
        String beforeFragment = fragmentIndex >= 0 ? combined.substring(0, fragmentIndex) : combined;
        String fragment = fragmentIndex >= 0 ? combined.substring(fragmentIndex) : "";
        if (endpointQuery != null && !endpointQuery.isBlank()) {
            beforeFragment = beforeFragment + (beforeFragment.contains("?") ? "&" : "?") + endpointQuery;
        }
        return URI.create(endpoint.getScheme() + "://" + endpoint.getRawAuthority() + beforeFragment + fragment);
    }

    static String encodePathSegment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    static void validateEndpointUri(URI uri, String label) {
        String scheme = uri.getScheme();
        String host = uri.getHost();
        if (host == null || host.isBlank()
            || !("https".equalsIgnoreCase(scheme) || ("http".equalsIgnoreCase(scheme) && isLoopback(host)))) {
            throw new IllegalArgumentException(label + " must use HTTPS, except HTTP loopback testing");
        }
    }

    static boolean isLoopback(String host) {
        String normalized = host.startsWith("[") && host.endsWith("]")
            ? host.substring(1, host.length() - 1)
            : host;
        if (normalized.equalsIgnoreCase("localhost") || normalized.equals("::1")
            || normalized.equals("0:0:0:0:0:0:0:1")) {
            return true;
        }
        String[] octets = normalized.split("\\.", -1);
        if (octets.length != 4 || !octets[0].equals("127")) return false;
        try {
            for (String octet : octets) {
                int value = Integer.parseInt(octet);
                if (value < 0 || value > 255) return false;
            }
            return true;
        } catch (NumberFormatException ignored) {
            return false;
        }
    }
}
