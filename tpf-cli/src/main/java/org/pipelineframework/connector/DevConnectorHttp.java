package org.pipelineframework.connector;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import org.pipelineframework.type.CanonicalTypeCatalogue;

/**
 * Shared bounded-HTTP and canonical-schema helpers for Tier-1 protocol connectors bundled into the
 * native {@code tpf} CLI. Uses only JDK {@link HttpClient} and Jackson (zero reflection / GraalVM
 * Native Image compatible).
 */
public final class DevConnectorHttp {

    private static final ObjectMapper JSON = CanonicalTypeCatalogue.exactJsonMapper();

    private DevConnectorHttp() {
    }

    /**
     * Sends an HTTP request while enforcing both {@code maxResponseBytes} and the request timeout
     * across the entire response body transfer, cancelling the exchange if the deadline expires.
     */
    public static HttpResponse<byte[]> sendBounded(
        HttpClient client,
        HttpRequest request,
        int maxResponseBytes
    ) throws IOException, InterruptedException {
        Objects.requireNonNull(client, "client must not be null");
        Objects.requireNonNull(request, "request must not be null");
        if (maxResponseBytes <= 0) {
            throw new IllegalArgumentException("maxResponseBytes must be positive");
        }
        CompletableFuture<HttpResponse<byte[]>> future = client.sendAsync(
            request, info -> new BoundedBytesBodySubscriber(maxResponseBytes));
        try {
            Optional<Duration> timeout = request.timeout();
            if (timeout.isPresent()) {
                long nanos = Math.max(1L, timeout.orElseThrow().toNanos());
                return future.get(nanos, TimeUnit.NANOSECONDS);
            }
            return future.get();
        } catch (TimeoutException expired) {
            future.cancel(true);
            HttpTimeoutException timeoutException = new HttpTimeoutException("Connector HTTP response timed out");
            timeoutException.initCause(expired);
            throw timeoutException;
        } catch (InterruptedException interrupted) {
            future.cancel(true);
            throw interrupted;
        } catch (ExecutionException exec) {
            Throwable cause = exec.getCause();
            if (cause instanceof HttpTimeoutException timeout) {
                throw timeout;
            }
            if (cause instanceof IOException io) {
                throw io;
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IOException("Connector HTTP request failed", cause);
        }
    }

    /**
     * Resolves a relative segment path onto {@code baseUri}, preserving any existing path prefix
     * and rejecting base URIs with query strings or fragments.
     */
    public static URI resolvePath(URI baseUri, String relativePath) {
        Objects.requireNonNull(baseUri, "baseUri must not be null");
        Objects.requireNonNull(relativePath, "relativePath must not be null");
        if (baseUri.getRawQuery() != null || baseUri.getRawFragment() != null) {
            throw new IllegalArgumentException(
                "Connector baseUri must not contain a query string or fragment: " + baseUri);
        }
        String base = baseUri.toString();
        String rel = relativePath.startsWith("/") ? relativePath.substring(1) : relativePath;
        if (rel.isEmpty()) {
            return baseUri;
        }
        if (base.endsWith("/")) {
            return URI.create(base + rel);
        }
        return URI.create(base + "/" + rel);
    }

    /** URL-encodes a query or path segment value using UTF-8. */
    public static String urlEncode(String value) {
        return URLEncoder.encode(Objects.requireNonNull(value, "value must not be null"), StandardCharsets.UTF_8)
            .replace("+", "%20");
    }

    /** Searches the cause chain for an instance of {@code type}. */
    public static <T extends Throwable> Optional<T> findCause(Throwable root, Class<T> type) {
        Throwable cur = root;
        while (cur != null) {
            if (type.isInstance(cur)) {
                return Optional.of(type.cast(cur));
            }
            cur = cur.getCause();
        }
        return Optional.empty();
    }

    /** Validates {@code node} against {@code typeName} in {@code catalogue} and returns the canonicalized tree. */
    public static JsonNode validateCanonical(CanonicalTypeCatalogue catalogue, String typeName, JsonNode node) {
        String canonical = catalogue.validateAndCanonicalize(typeName, JSON.writeValueAsString(node));
        return JSON.readTree(canonical);
    }

    /** Returns the top-level JSON Schema properties declared for {@code typeName}, if it projects as an object. */
    public static Set<String> schemaProperties(CanonicalTypeCatalogue catalogue, String typeName) {
        try {
            JsonNode schema = JSON.readTree(catalogue.schema(typeName));
            JsonNode properties = schema.path("properties");
            if (!properties.isObject()) {
                return Set.of();
            }
            Set<String> names = new LinkedHashSet<>();
            properties.propertyNames().forEach(names::add);
            return Set.copyOf(names);
        } catch (RuntimeException ignored) {
            return Set.of();
        }
    }

    /** Returns the declared JSON Schema {@code type} of a top-level property on {@code typeName}, if present. */
    public static Optional<String> schemaPropertyType(
        CanonicalTypeCatalogue catalogue,
        String typeName,
        String propertyName
    ) {
        try {
            JsonNode schema = JSON.readTree(catalogue.schema(typeName));
            JsonNode prop = schema.path("properties").path(propertyName);
            if (!prop.isObject()) {
                return Optional.empty();
            }
            String type = prop.path("type").asString("");
            return type.isBlank() ? Optional.empty() : Optional.of(type);
        } catch (RuntimeException ignored) {
            return Optional.empty();
        }
    }

    /** Raised when an upstream HTTP response exceeds the configured byte cap. */
    public static final class ResponseTooLargeException extends IOException {
        public ResponseTooLargeException(int maxBytes) {
            super("Connector HTTP response exceeded maxResponseBytes (" + maxBytes + ")");
        }
    }

    /** Bounded {@link HttpResponse.BodySubscriber} cancelling reception immediately when {@code maxBytes} is exceeded. */
    private static final class BoundedBytesBodySubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final int maxBytes;
        private final CompletableFuture<byte[]> future = new CompletableFuture<>();
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();
        private volatile Flow.Subscription subscription;
        private int totalBytes;

        private BoundedBytesBodySubscriber(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return future;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> items) {
            if (future.isDone()) {
                return;
            }
            for (ByteBuffer buf : items) {
                int remaining = buf.remaining();
                if (remaining > maxBytes - totalBytes) {
                    Flow.Subscription sub = this.subscription;
                    if (sub != null) {
                        sub.cancel();
                    }
                    future.completeExceptionally(new ResponseTooLargeException(maxBytes));
                    return;
                }
                byte[] chunk = new byte[remaining];
                buf.get(chunk);
                out.write(chunk, 0, remaining);
                totalBytes += remaining;
            }
        }

        @Override
        public void onError(Throwable throwable) {
            future.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            if (!future.isDone()) {
                future.complete(out.toByteArray());
            }
        }
    }
}
