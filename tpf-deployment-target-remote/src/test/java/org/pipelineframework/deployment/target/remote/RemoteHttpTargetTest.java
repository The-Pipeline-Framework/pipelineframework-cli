package org.pipelineframework.deployment.target.remote;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.deployment.api.DeploymentException;
import org.pipelineframework.deployment.api.DeploymentRequest;
import org.pipelineframework.deployment.api.DeploymentServices;
import org.pipelineframework.deployment.api.DeploymentStatus;
import org.pipelineframework.deployment.api.StageState;
import org.pipelineframework.deployment.release.Credential;
import org.pipelineframework.deployment.release.LoadedRelease;
import org.pipelineframework.deployment.release.VerifiedRelease;
import org.pipelineframework.orchestrator.PipelineBundleCapabilities;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;
import org.pipelineframework.orchestrator.release.ResolvedPipelineRelease;

class RemoteHttpTargetTest {
    @TempDir Path temporaryDirectory;

    @Test
    void clientContractMatchesPublishedOpenApiFixture() throws Exception {
        String contract = Files.readString(Path.of("..", "api", "remote-deployment-v1.openapi.yaml"));

        assertTrue(contract.contains(RemoteHttpTarget.DEPLOYMENT_PATH
            .formatted("{organization}", "{application}", "{environment}")));
        assertTrue(contract.contains(RemoteHttpTarget.RESUME_PATH
            .formatted("{organization}", "{application}", "{environment}", "{deploymentId}")));
        assertTrue(contract.contains(RemoteArtifactUploader.PRESIGN_PATH
            .formatted("{organization}", "{application}", "{environment}")));
        assertTrue(contract.contains(RemoteHttpTarget.RELEASE_MEDIA_TYPE + ":"));
        assertTrue(contract.contains("REGISTERED"));
        assertTrue(contract.contains("SELF_MANAGED"));
        assertTrue(contract.contains("MANAGED"));
        assertTrue(contract.contains("ACTIVATED"));
        assertTrue(contract.contains("applicationId:"));
        assertTrue(contract.contains("executionApiPath:"));
        assertTrue(contract.contains("consoleExecutionPath:"));
    }

    @Test
    void transmitsExactDescriptorBytesAndStopsAtRegistered() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":1}\n".getBytes(StandardCharsets.UTF_8);
        AtomicReference<byte[]> received = new AtomicReference<>();
        AtomicReference<String> idempotency = new AtomicReference<>();
        AtomicReference<String> query = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/remote/api/v1/organizations/example/applications/payments/environments/staging/deployments", exchange -> {
            received.set(exchange.getRequestBody().readAllBytes());
            idempotency.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            query.set(exchange.getRequestURI().getRawQuery());
            assertEquals("Bearer secret", exchange.getRequestHeaders().getFirst("Authorization"));
            assertEquals("SELF_MANAGED", exchange.getRequestHeaders().getFirst("X-TPF-Deployment-Mode"));
            byte[] response = "{\"deploymentId\":\"deployment-1\",\"status\":\"REGISTERED\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var configuration = new RemoteHttpTargetConfiguration(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/remote?tenant=example"),
                "example", "payments", "staging", "SELF_MANAGED", "remote");
            RemoteHttpTarget target = (RemoteHttpTarget) new RemoteHttpTargetProvider().create(
                configuration,
                new DeploymentServices(reference -> Optional.of(new Credential.Bearer("secret"))));
            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "key-1"));
            var registration = target.register(plan);
            var physical = target.materialize(plan, registration);
            var runtime = target.verifyRuntime(plan, physical);
            var result = target.activate(plan, runtime);

            assertArrayEquals(descriptorBytes, received.get());
            assertEquals("key-1", idempotency.get());
            assertEquals("tenant=example", query.get());
            assertEquals("deployment-1", result.deploymentId());
            assertEquals(DeploymentStatus.REGISTERED, result.status());
            assertEquals(StageState.NOT_REQUESTED, result.physicalDeployment());
            assertEquals(StageState.NOT_REQUESTED, result.runtimeVerification());
            assertEquals(StageState.NOT_REQUESTED, result.activation());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedImmediateActivationCompletesAllStagesWithoutPolling() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2,\"releaseVersion\":\"1.0.0\"}\n".getBytes(StandardCharsets.UTF_8);
        AtomicReference<byte[]> received = new AtomicReference<>();
        AtomicInteger resumeCalls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/prod/deployments", exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/resume")) {
                resumeCalls.incrementAndGet();
                exchange.sendResponseHeaders(500, -1);
                exchange.close();
                return;
            }
            received.set(exchange.getRequestBody().readAllBytes());
            assertEquals("MANAGED", exchange.getRequestHeaders().getFirst("X-TPF-Deployment-Mode"));
            assertEquals("Bearer tpf_tok_live", exchange.getRequestHeaders().getFirst("Authorization"));
            byte[] response = "{\"deploymentId\":\"dep-managed-1\",\"status\":\"ACTIVATED\",\"activationId\":\"act-99\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var configuration = new RemoteHttpTargetConfiguration(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                "acme", "orders", "prod", "MANAGED", "env:TPF_REMOTE_TOKEN", 2, 30);
            var clock = new MutableClock(Instant.parse("2026-11-27T00:00:00Z"));
            RemoteHttpTarget target = new RemoteHttpTarget(
                configuration,
                new DeploymentServices(ref -> Optional.of(new Credential.Bearer("tpf_tok_live"))),
                HttpClient.newHttpClient(),
                clock,
                clock::advance);

            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("prod", "key-managed-1"));
            var registration = target.register(plan);
            var physical = target.materialize(plan, registration);
            var runtime = target.verifyRuntime(plan, physical);
            var result = target.activate(plan, runtime);

            assertArrayEquals(descriptorBytes, received.get());
            assertEquals(0, resumeCalls.get());
            assertEquals("dep-managed-1", result.deploymentId());
            assertEquals(DeploymentStatus.ACTIVATED, result.status());
            assertEquals(StageState.COMPLETED, result.registration());
            assertEquals(StageState.COMPLETED, result.physicalDeployment());
            assertEquals(StageState.COMPLETED, result.runtimeVerification());
            assertEquals(StageState.COMPLETED, result.activation());
            assertTrue(result.message().contains("act-99"));
            assertEquals(
                "http://127.0.0.1:" + server.getAddress().getPort()
                    + "/api/v1/organizations/acme/applications/orders/environments/prod/executions?deploymentId=dep-managed-1",
                result.executionApiUrl());
            assertEquals("", result.consoleExecutionUrl());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedResolvesServerProvidedAndFallbackLiveUrlsFromRegisterAndResume() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2,\"releaseVersion\":\"3.0.0\"}\n".getBytes(StandardCharsets.UTF_8);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/explicit/api/v1/organizations/acme/applications/orders/environments/prod/deployments/dep-live-1/resume", exchange -> {
            byte[] response = ("{\"deploymentId\":\"dep-live-1\",\"status\":\"ACTIVATED\",\"activationId\":\"act-live-1\","
                + "\"executionApiPath\":\"/api/v1/organizations/acme/applications/orders/environments/prod/executions?deploymentId=dep-live-1\","
                + "\"consoleExecutionPath\":\"/applications/app-uuid-1/deployments/dep-live-1/executions\"}")
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/explicit/api/v1/organizations/acme/applications/orders/environments/prod/deployments", exchange -> {
            byte[] response = "{\"deploymentId\":\"dep-live-1\",\"status\":\"WAITING_FOR_WORKER\",\"applicationId\":\"app-uuid-1\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/fallback/api/v1/organizations/acme/applications/orders/environments/prod/deployments", exchange -> {
            byte[] response = "{\"deploymentId\":\"dep-live-2\",\"status\":\"ACTIVATED\",\"applicationId\":\"app-uuid-2\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var services = new DeploymentServices(ref -> Optional.of(new Credential.Bearer("tpf_tok_live_url")));
            var clock = new MutableClock(Instant.parse("2026-12-01T00:00:00Z"));

            RemoteHttpTarget explicitTarget = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + port + "/explicit?tenant=acme"),
                    "acme", "orders", "prod", "MANAGED", "remote", 2, 30),
                services, HttpClient.newHttpClient(), clock, clock::advance);
            var explicitPlan = explicitTarget.plan(verified(descriptorBytes), new DeploymentRequest("prod", "k-exp"));
            var explicitResult = explicitTarget.activate(
                explicitPlan,
                explicitTarget.verifyRuntime(explicitPlan, explicitTarget.materialize(explicitPlan, explicitTarget.register(explicitPlan))));
            assertEquals("app-uuid-1", explicitResult.applicationId());
            assertEquals(
                "http://127.0.0.1:" + port
                    + "/explicit/api/v1/organizations/acme/applications/orders/environments/prod/executions?deploymentId=dep-live-1&tenant=acme",
                explicitResult.executionApiUrl());
            assertEquals(
                "http://127.0.0.1:" + port
                    + "/explicit/applications/app-uuid-1/deployments/dep-live-1/executions?tenant=acme",
                explicitResult.consoleExecutionUrl());

            RemoteHttpTarget fallbackTarget = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + port + "/fallback"),
                    "acme", "orders", "prod", "MANAGED", "remote", 2, 30),
                services, HttpClient.newHttpClient(), clock, clock::advance);
            var fallbackPlan = fallbackTarget.plan(verified(descriptorBytes), new DeploymentRequest("prod", "k-fb"));
            var fallbackResult = fallbackTarget.activate(
                fallbackPlan,
                fallbackTarget.verifyRuntime(fallbackPlan, fallbackTarget.materialize(fallbackPlan, fallbackTarget.register(fallbackPlan))));
            assertEquals("app-uuid-2", fallbackResult.applicationId());
            assertEquals(
                "http://127.0.0.1:" + port
                    + "/fallback/api/v1/organizations/acme/applications/orders/environments/prod/executions?deploymentId=dep-live-2",
                fallbackResult.executionApiUrl());
            assertEquals(
                "http://127.0.0.1:" + port + "/fallback/applications/app-uuid-2/deployments/dep-live-2/executions",
                fallbackResult.consoleExecutionUrl());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedMultiStepResumePollingAdvancesFromWaitingForWorkerToActivated() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2,\"releaseVersion\":\"2.0.0\"}\n".getBytes(StandardCharsets.UTF_8);
        AtomicInteger resumeAttempts = new AtomicInteger();
        AtomicInteger sleepCount = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments/dep-2/resume", exchange -> {
            assertEquals("POST", exchange.getRequestMethod());
            assertEquals("Bearer tpf_tok_poll", exchange.getRequestHeaders().getFirst("Authorization"));
            int attempt = resumeAttempts.incrementAndGet();
            int code;
            String json;
            if (attempt == 1) {
                code = 202;
                json = "{\"deploymentId\":\"dep-2\",\"status\":\"WAITING_FOR_WORKER\"}";
            } else if (attempt == 2) {
                code = 202;
                json = "{\"deploymentId\":\"dep-2\",\"status\":\"WAITING_FOR_ROUTING\"}";
            } else {
                code = 200;
                json = "{\"deploymentId\":\"dep-2\",\"status\":\"ACTIVATED\",\"activationId\":\"act-2\"}";
            }
            byte[] response = json.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(code, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            assertEquals("MANAGED", exchange.getRequestHeaders().getFirst("X-TPF-Deployment-Mode"));
            byte[] response = "{\"deploymentId\":\"dep-2\",\"status\":\"WAITING_FOR_WORKER\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var configuration = new RemoteHttpTargetConfiguration(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                "acme", "orders", "staging", "MANAGED", "env:TPF_REMOTE_TOKEN", 5, 60);
            var clock = new MutableClock(Instant.parse("2026-11-27T00:00:00Z"));
            RemoteHttpTarget target = new RemoteHttpTarget(
                configuration,
                new DeploymentServices(ref -> Optional.of(new Credential.Bearer("tpf_tok_poll"))),
                HttpClient.newHttpClient(),
                clock,
                delay -> {
                    sleepCount.incrementAndGet();
                    assertEquals(Duration.ofSeconds(5), delay);
                    clock.advance(delay);
                });

            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "key-poll"));
            var registration = target.register(plan);
            var physical = target.materialize(plan, registration);
            var runtime = target.verifyRuntime(plan, physical);
            var result = target.activate(plan, runtime);

            assertEquals(3, resumeAttempts.get());
            assertEquals(3, sleepCount.get());
            assertEquals("dep-2", result.deploymentId());
            assertEquals(DeploymentStatus.ACTIVATED, result.status());
            assertEquals(StageState.COMPLETED, result.registration());
            assertEquals(StageState.COMPLETED, result.physicalDeployment());
            assertEquals(StageState.COMPLETED, result.runtimeVerification());
            assertEquals(StageState.COMPLETED, result.activation());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedFailsFastOnWorkerFailureDuringRegisterAndResume() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2}\n".getBytes(StandardCharsets.UTF_8);
        AtomicInteger resumeAttempts = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/init-fail/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            byte[] response = ("{\"deploymentId\":\"dep-fail-1\",\"status\":\"WAITING_FOR_WORKER\","
                + "\"workerFailure\":{\"status\":\"FAILED\",\"errorCode\":\"ARTIFACT_MISSING\","
                + "\"reason\":\"Worker archive s3://bucket/missing.zip was not found\"}}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/resume-fail/api/v1/organizations/acme/applications/orders/environments/staging/deployments/dep-fail-2/resume", exchange -> {
            resumeAttempts.incrementAndGet();
            byte[] response = ("{\"deploymentId\":\"dep-fail-2\",\"status\":\"WAITING_FOR_WORKER\","
                + "\"failure\":{\"status\":\"FAILED\",\"errorCode\":\"ROLLBACK_COMPLETE\","
                + "\"reason\":\"Stack rolled back: invalid Lambda handler\"}}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/resume-fail/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            byte[] response = "{\"deploymentId\":\"dep-fail-2\",\"status\":\"WAITING_FOR_WORKER\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var services = new DeploymentServices(ref -> Optional.of(new Credential.Bearer("tpf_tok_secret")));
            var clock = new MutableClock(Instant.parse("2026-11-27T00:00:00Z"));

            RemoteHttpTarget initTarget = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/init-fail"),
                    "acme", "orders", "staging", "MANAGED", "remote", 5, 60),
                services, HttpClient.newHttpClient(), clock, clock::advance);
            var initPlan = initTarget.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k1"));
            DeploymentException initError = assertThrows(DeploymentException.class, () -> initTarget.register(initPlan));
            assertEquals(DeploymentException.FailureClass.TARGET, initError.failureClass());
            assertTrue(initError.getMessage().contains("ARTIFACT_MISSING"));
            assertTrue(initError.getMessage().contains("was not found"));
            assertFalse(initError.getMessage().contains("tpf_tok_secret"));

            RemoteHttpTarget resumeTarget = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/resume-fail"),
                    "acme", "orders", "staging", "MANAGED", "remote", 5, 60),
                services, HttpClient.newHttpClient(), clock, clock::advance);
            var resumePlan = resumeTarget.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k2"));
            var registration = resumeTarget.register(resumePlan);
            DeploymentException resumeError = assertThrows(
                DeploymentException.class, () -> resumeTarget.materialize(resumePlan, registration));
            assertEquals(DeploymentException.FailureClass.TARGET, resumeError.failureClass());
            assertEquals(1, resumeAttempts.get());
            assertTrue(resumeError.getMessage().contains("ROLLBACK_COMPLETE"));
            assertTrue(resumeError.getMessage().contains("invalid Lambda handler"));
            assertFalse(resumeError.getMessage().contains("tpf_tok_secret"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedTimesOutWhenDeploymentRemainsWaiting() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2}\n".getBytes(StandardCharsets.UTF_8);
        AtomicInteger resumeAttempts = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments/dep-slow/resume", exchange -> {
            resumeAttempts.incrementAndGet();
            byte[] response = "{\"deploymentId\":\"dep-slow\",\"status\":\"WAITING_FOR_WORKER\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            byte[] response = "{\"deploymentId\":\"dep-slow\",\"status\":\"WAITING_FOR_WORKER\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var clock = new MutableClock(Instant.parse("2026-11-27T00:00:00Z"));
            RemoteHttpTarget target = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                    "acme", "orders", "staging", "MANAGED", "remote", 4, 10),
                new DeploymentServices(ref -> Optional.of(new Credential.Bearer("secret"))),
                HttpClient.newHttpClient(),
                clock,
                clock::advance);
            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-timeout"));
            var registration = target.register(plan);
            DeploymentException error = assertThrows(
                DeploymentException.class, () -> target.materialize(plan, registration));
            assertEquals(DeploymentException.FailureClass.TARGET, error.failureClass());
            assertTrue(error.getMessage().contains("Timed out after 10s"));
            assertTrue(error.getMessage().contains("WAITING_FOR_WORKER"));
            assertEquals(2, resumeAttempts.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managed202RegisteredPollsResumeToActivatedWhile201RegisteredRemainsSynchronous() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2}\n".getBytes(StandardCharsets.UTF_8);
        AtomicInteger resumeAttempts = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments/dep-202-reg/resume", exchange -> {
            int attempt = resumeAttempts.incrementAndGet();
            int code = attempt == 1 ? 202 : 200;
            String body = attempt == 1
                ? "{\"deploymentId\":\"dep-202-reg\",\"status\":\"REGISTERED\"}"
                : "{\"deploymentId\":\"dep-202-reg\",\"status\":\"ACTIVATED\",\"activationId\":\"act-202\"}";
            byte[] response = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(code, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            byte[] response = "{\"deploymentId\":\"dep-202-reg\",\"status\":\"REGISTERED\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(202, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var clock = new MutableClock(Instant.parse("2026-11-27T00:00:00Z"));
            RemoteHttpTarget target = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                    "acme", "orders", "staging", "MANAGED", "remote", 5, 60),
                new DeploymentServices(ref -> Optional.of(new Credential.Bearer("secret"))),
                HttpClient.newHttpClient(),
                clock,
                clock::advance);
            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-202-reg"));
            var result = target.activate(plan, target.verifyRuntime(plan, target.materialize(plan, target.register(plan))));
            assertEquals(2, resumeAttempts.get());
            assertEquals(DeploymentStatus.ACTIVATED, result.status());
            assertEquals(StageState.COMPLETED, result.registration());
            assertEquals(StageState.COMPLETED, result.physicalDeployment());
            assertEquals(StageState.COMPLETED, result.runtimeVerification());
            assertEquals(StageState.COMPLETED, result.activation());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedAuthErrorsDoNotLeakBearerToken() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2}\n".getBytes(StandardCharsets.UTF_8);
        String secretToken = "tpf_tok_super_secret_bearer_value";
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/unauth/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            byte[] response = ("unauthorized " + secretToken).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(401, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.createContext("/forbid/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            byte[] response = ("forbidden " + secretToken).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(403, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            var services = new DeploymentServices(ref -> Optional.of(new Credential.Bearer(secretToken)));
            for (String prefix : List.of("/unauth", "/forbid")) {
                RemoteHttpTarget target = new RemoteHttpTarget(
                    new RemoteHttpTargetConfiguration(
                        URI.create("http://127.0.0.1:" + server.getAddress().getPort() + prefix),
                        "acme", "orders", "staging", "MANAGED", "remote"),
                    services);
                var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-auth"));
                DeploymentException error = assertThrows(DeploymentException.class, () -> target.register(plan));
                assertEquals(DeploymentException.FailureClass.AUTHENTICATION, error.failureClass());
                assertFalse(error.getMessage().contains(secretToken));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void managedAcceptsSynchronous201RegisteredStatus() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2}\n".getBytes(StandardCharsets.UTF_8);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            byte[] response = "{\"deploymentId\":\"dep-sync\",\"status\":\"REGISTERED\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            RemoteHttpTarget target = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort()),
                    "acme", "orders", "staging", "MANAGED", "remote"),
                new DeploymentServices(ref -> Optional.of(new Credential.Bearer("secret"))));
            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-sync"));
            var result = target.activate(plan, target.verifyRuntime(plan, target.materialize(plan, target.register(plan))));
            assertEquals(DeploymentStatus.REGISTERED, result.status());
            assertEquals(StageState.COMPLETED, result.registration());
            assertEquals(StageState.NOT_REQUESTED, result.activation());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void configurationValidatesModePollSettingsAndJacksonDefaults() {
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        RemoteHttpTargetConfiguration omitted = mapper.convertValue(Map.of(
            "endpoint", "https://api.example.test",
            "organization", "acme",
            "application", "orders",
            "environment", "staging",
            "credential", "env:TPF_REMOTE_TOKEN"), RemoteHttpTargetConfiguration.class);
        assertEquals("SELF_MANAGED", omitted.mode());
        assertFalse(omitted.isManaged());
        assertEquals(RemoteHttpTargetConfiguration.DEFAULT_POLL_INTERVAL_SECONDS, omitted.pollIntervalSeconds());
        assertEquals(RemoteHttpTargetConfiguration.DEFAULT_TIMEOUT_SECONDS, omitted.timeoutSeconds());

        RemoteHttpTargetConfiguration managed = mapper.convertValue(Map.of(
            "endpoint", "https://api.example.test",
            "organization", "acme",
            "application", "orders",
            "environment", "prod",
            "mode", "MANAGED",
            "credential", "env:TPF_REMOTE_TOKEN",
            "pollIntervalSeconds", 10,
            "timeoutSeconds", 600), RemoteHttpTargetConfiguration.class);
        assertEquals("MANAGED", managed.mode());
        assertTrue(managed.isManaged());
        assertEquals(10, managed.pollIntervalSeconds());
        assertEquals(600, managed.timeoutSeconds());

        assertThrows(IllegalArgumentException.class, () -> new RemoteHttpTargetConfiguration(
            URI.create("https://api.example.test"), "acme", "orders", "prod", "UNKNOWN", "remote"));
        assertThrows(IllegalArgumentException.class, () -> new RemoteHttpTargetConfiguration(
            URI.create("https://api.example.test"), "acme", "orders", "prod", "MANAGED", "remote", 0, 300));
        assertThrows(IllegalArgumentException.class, () -> new RemoteHttpTargetConfiguration(
            URI.create("https://api.example.test"), "acme", "orders", "prod", "MANAGED", "remote", 5, 0));
    }

    @Test
    void requiresHttpsExceptForLoopbackHttp() {
        assertDoesNotThrow(() -> configuration(URI.create("https://api.example.test/remote?tenant=example")));
        assertDoesNotThrow(() -> configuration(URI.create("http://localhost:8080")));
        assertDoesNotThrow(() -> configuration(URI.create("http://127.42.0.1:8080")));
        assertDoesNotThrow(() -> configuration(URI.create("http://[::1]:8080")));
        assertThrows(IllegalArgumentException.class,
            () -> configuration(URI.create("http://api.example.test")));
        assertThrows(IllegalArgumentException.class,
            () -> configuration(URI.create("ftp://127.0.0.1/releases")));
    }

    @Test
    void endpointUriPlacesEndpointQueryBeforeFragmentAndPreservesExistingQuery() {
        RemoteHttpTargetConfiguration cfg = configuration(URI.create("https://api.example.test/remote?tenant=example"));
        assertEquals(
            "https://api.example.test/remote/applications/app_1/deployments/dep_1/executions?tenant=example#details",
            cfg.endpointUri("/applications/app_1/deployments/dep_1/executions#details").toASCIIString());
        assertEquals(
            "https://api.example.test/remote/executions?deploymentId=dep_1&tenant=example#top",
            cfg.endpointUri("/executions?deploymentId=dep_1#top").toASCIIString());
    }

    @Test
    void resolveLiveUrlsHandlesCaseInsensitiveSchemeAndNeverFailsActivationOnMalformedOptionalUrl() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2}".getBytes(StandardCharsets.UTF_8);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] response = ("""
                {
                  "deploymentId": "dep-urls",
                  "status": "ACTIVATED",
                  "activationId": "act-urls",
                  "applicationId": "app_123",
                  "executionApiPath": "HTTPS://exec.example.test/runs?deploymentId=dep-urls",
                  "consoleExecutionPath": "https://bad host/console"
                }
                """).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            RemoteHttpTarget target = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + port),
                    "acme", "orders", "staging", "MANAGED", "remote"),
                new DeploymentServices(ref -> Optional.of(new Credential.Bearer("secret"))));
            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-urls"));
            var result = target.activate(plan, target.verifyRuntime(plan, target.materialize(plan, target.register(plan))));
            assertEquals(DeploymentStatus.ACTIVATED, result.status());
            assertEquals("HTTPS://exec.example.test/runs?deploymentId=dep-urls", result.executionApiUrl());
            assertEquals(
                "http://127.0.0.1:" + port + "/applications/app_123/deployments/dep-urls/executions",
                result.consoleExecutionUrl());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void resolveLiveUrlsValidatesSchemeRelativeAuthorityWithoutJoiningEndpointPath() throws Exception {
        byte[] descriptorBytes = "{\"schemaVersion\":2}".getBytes(StandardCharsets.UTF_8);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/v1/organizations/acme/applications/orders/environments/staging/deployments", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] response = ("""
                {
                  "deploymentId": "dep-auth",
                  "status": "ACTIVATED",
                  "activationId": "act-auth",
                  "executionApiPath": "//127.0.0.1:%d/live/runs?deploymentId=dep-auth",
                  "consoleExecutionPath": "//evil.example.test/console"
                }
                """.formatted(port)).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        try {
            RemoteHttpTarget target = new RemoteHttpTarget(
                new RemoteHttpTargetConfiguration(
                    URI.create("http://127.0.0.1:" + port),
                    "acme", "orders", "staging", "MANAGED", "remote"),
                new DeploymentServices(ref -> Optional.of(new Credential.Bearer("secret"))));
            var plan = target.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-auth"));
            var result = target.activate(plan, target.verifyRuntime(plan, target.materialize(plan, target.register(plan))));
            assertEquals(DeploymentStatus.ACTIVATED, result.status());
            assertEquals("http://127.0.0.1:" + port + "/live/runs?deploymentId=dep-auth", result.executionApiUrl());
            assertEquals("", result.consoleExecutionUrl());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void surfacesSanitizedErrorBodiesAndRedactsSecretsAndHtml() throws Exception {
        String secretToken = "tpf_tok_secret_deploy_999";
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/plain403/api/v1/organizations/example/applications/payments/environments/staging/deployments", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] body = ("Cloud permission is required for Bearer " + secretToken).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/plain");
            exchange.sendResponseHeaders(403, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/json503/api/v1/organizations/example/applications/payments/environments/staging/deployments", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] body = "{\"errorCode\":\"BILLING_TIMEOUT\",\"message\":\"Billing standing authority is temporarily unavailable\"}"
                .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(503, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/html502/api/v1/organizations/example/applications/payments/environments/staging/deployments", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] body = "<html><body><h1>502 Bad Gateway</h1></body></html>".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/html");
            exchange.sendResponseHeaders(502, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        try {
            var services = new DeploymentServices(ref -> Optional.of(new Credential.Bearer(secretToken)));
            byte[] descriptorBytes = "{\"schemaVersion\":1}\n".getBytes(StandardCharsets.UTF_8);

            RemoteHttpTarget t403 = new RemoteHttpTarget(configuration(URI.create("http://127.0.0.1:" + port + "/plain403")), services);
            DeploymentException e403 = assertThrows(DeploymentException.class,
                () -> t403.register(t403.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-403"))));
            assertEquals(DeploymentException.FailureClass.AUTHENTICATION, e403.failureClass());
            assertTrue(e403.getMessage().contains("Cloud permission is required"), e403.getMessage());
            assertFalse(e403.getMessage().contains(secretToken), e403.getMessage());

            RemoteHttpTarget t503 = new RemoteHttpTarget(configuration(URI.create("http://127.0.0.1:" + port + "/json503")), services);
            DeploymentException e503 = assertThrows(DeploymentException.class,
                () -> t503.register(t503.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-503"))));
            assertTrue(e503.getMessage().contains("HTTP 503"), e503.getMessage());
            assertTrue(e503.getMessage().contains("BILLING_TIMEOUT: Billing standing authority is temporarily unavailable"),
                e503.getMessage());

            RemoteHttpTarget t502 = new RemoteHttpTarget(configuration(URI.create("http://127.0.0.1:" + port + "/html502")), services);
            DeploymentException e502 = assertThrows(DeploymentException.class,
                () -> t502.register(t502.plan(verified(descriptorBytes), new DeploymentRequest("staging", "k-502"))));
            assertEquals("Remote target returned HTTP 502", e502.getMessage());

            // Declaration-free XML suppression, escaped &amp; secret redaction, and 240-char truncation cap
            assertEquals("", RemoteHttpTarget.formatErrorDetail(fakeResponse(503, "application/xml",
                "<Error><Message>Unavailable</Message></Error>")));
            assertEquals("", RemoteHttpTarget.formatErrorDetail(fakeResponse(503, "text/plain",
                "<Error><Message>Unavailable</Message></Error>")));
            String ampRedacted = RemoteHttpTarget.sanitizeErrorText(
                "failed at https://bucket.example/o?x=1&amp;X-Amz-Signature=super-secret-sig");
            assertFalse(ampRedacted.contains("super-secret-sig"), ampRedacted);
            String longInput = "a".repeat(241);
            String truncated = RemoteHttpTarget.sanitizeErrorText(longInput);
            assertEquals(240, truncated.length());
            assertTrue(truncated.endsWith("..."));
            assertEquals("a".repeat(240), RemoteHttpTarget.sanitizeErrorText("a".repeat(240)));
        } finally {
            server.stop(0);
        }
    }

    private static java.net.http.HttpResponse<byte[]> fakeResponse(int status, String contentType, String body) {
        var headers = java.net.http.HttpHeaders.of(
            Map.of("Content-Type", List.of(contentType)), (k, v) -> true);
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        return new java.net.http.HttpResponse<>() {
            @Override public int statusCode() { return status; }
            @Override public java.net.http.HttpRequest request() { return null; }
            @Override public Optional<java.net.http.HttpResponse<byte[]>> previousResponse() { return Optional.empty(); }
            @Override public java.net.http.HttpHeaders headers() { return headers; }
            @Override public byte[] body() { return bytes; }
            @Override public Optional<javax.net.ssl.SSLSession> sslSession() { return Optional.empty(); }
            @Override public URI uri() { return URI.create("http://127.0.0.1/"); }
            @Override public HttpClient.Version version() { return HttpClient.Version.HTTP_1_1; }
        };
    }

    private static RemoteHttpTargetConfiguration configuration(URI endpoint) {
        return new RemoteHttpTargetConfiguration(
            endpoint, "example", "payments", "staging", "SELF_MANAGED", "remote");
    }

    private VerifiedRelease verified(byte[] bytes) {
        PipelineReleaseDescriptor descriptor = new PipelineReleaseDescriptor(
            PipelineReleaseDescriptor.CURRENT_SCHEMA_VERSION,
            "orders", "sha256:" + "a".repeat(64), "release-1", "carrier", List.of());
        PipelineContractDescriptor contract = new PipelineContractDescriptor(
            PipelineContractDescriptor.CURRENT_SCHEMA_VERSION,
            "orders", "sha256:" + "a".repeat(64), "a".repeat(64), "COMPUTE", "REST", "app", false, "monolith",
            List.of(), new PipelineBundleCapabilities(false, List.of()));
        LoadedRelease loaded = new LoadedRelease(bytes, "sha256:" + "b".repeat(64), descriptor);
        return new VerifiedRelease(loaded, new ResolvedPipelineRelease(
            descriptor, contract, List.of(), temporaryDirectory.resolve("truth")));
    }

    private static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant start) {
            this.current = start;
        }

        void advance(Duration delta) {
            this.current = this.current.plus(delta);
        }

        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return current; }
    }
}
