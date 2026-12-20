package org.pipelineframework;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import tools.jackson.core.JsonGenerator;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.smallrye.mutiny.Uni;
import org.pipelineframework.awaitable.AwaitCompletionCommand;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.awaitable.AwaitCreateCommand;
import org.pipelineframework.awaitable.AwaitExecutionContextHolder;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitSuspendedException;
import org.pipelineframework.awaitable.AwaitUnitCreateCommand;
import org.pipelineframework.awaitable.AwaitUnitOccurrence;
import org.pipelineframework.awaitable.AwaitUnitRecord;
import org.pipelineframework.awaitable.spi.AwaitInteractionStore;
import org.pipelineframework.awaitable.spi.AwaitUnitStore;
import org.pipelineframework.checkpoint.CheckpointPublicationService;
import org.pipelineframework.cli.LocalFileDevStores;
import org.pipelineframework.command.CommandDescriptor;
import org.pipelineframework.command.CommandDuplicatePolicy;
import org.pipelineframework.command.CommandStepSupport;
import org.pipelineframework.command.NativeCommandSelector;
import org.pipelineframework.config.ParallelismPolicy;
import org.pipelineframework.config.PipelineConfig;
import org.pipelineframework.config.PipelineStepConfig;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.config.pipeline.PipelineYamlConfig;
import org.pipelineframework.config.pipeline.PipelineYamlConfigLoader;
import org.pipelineframework.config.pipeline.PipelineYamlConnectorBinding;
import org.pipelineframework.config.pipeline.PipelineYamlOperationSelection;
import org.pipelineframework.config.pipeline.PipelineYamlStep;
import org.pipelineframework.config.template.PipelineTemplateConfig;
import org.pipelineframework.config.template.PipelineTemplateConfigLoader;
import org.pipelineframework.config.template.PipelineTemplateStep;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandPolicy;
import org.pipelineframework.connector.ConnectionResolutionException;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorBindingDefinition;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorBindingRegistry;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorProvider;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderLease;
import org.pipelineframework.connector.ConnectorRegistry;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.ResolvedConnection;
import org.pipelineframework.connector.embedding.DevEmbeddingQueryConnector;
import org.pipelineframework.connector.gmail.DevGmailQueryConnector;
import org.pipelineframework.connector.graphql.DevGraphQlConnector;
import org.pipelineframework.connector.http.DevHttpConnectorFactory;
import org.pipelineframework.connector.http.HttpAuthorizationMaterial;
import org.pipelineframework.connector.http.HttpAuthorizationProvider;
import org.pipelineframework.connector.http.HttpClientConnection;
import org.pipelineframework.connector.http.HttpConnector;
import org.pipelineframework.connector.llm.DevLlmQueryConnector;
import org.pipelineframework.connector.mcp.DevMcpConnector;
import org.pipelineframework.connector.mcp.McpJsonSchema;
import org.pipelineframework.connector.objectingest.DevObjectIngestConnector;
import org.pipelineframework.connector.polyglot.PolyglotConnectorConnection;
import org.pipelineframework.connector.polyglot.PolyglotConnectorProvider;
import org.pipelineframework.connector.polyglot.PolyglotConnectorSpec;
import org.pipelineframework.invocation.PipelineInvocationRuntime;
import org.pipelineframework.objectpublish.ObjectPublishCompletionService;
import org.pipelineframework.orchestrator.CanonicalFunctionHostManyToManyStep;
import org.pipelineframework.orchestrator.CanonicalFunctionHostManyToOneStep;
import org.pipelineframework.orchestrator.CanonicalFunctionHostOneToManyStep;
import org.pipelineframework.orchestrator.CanonicalFunctionHostStep;
import org.pipelineframework.orchestrator.CoordinationHost;
import org.pipelineframework.orchestrator.DeadLetterEnvelope;
import org.pipelineframework.orchestrator.DeadLetterPublisher;
import org.pipelineframework.orchestrator.ExecutionRecord;
import org.pipelineframework.orchestrator.ExecutionResultShape;
import org.pipelineframework.orchestrator.ExecutionResultShapeResolver;
import org.pipelineframework.orchestrator.ExecutionStatus;
import org.pipelineframework.orchestrator.ExecutionWorkItem;
import org.pipelineframework.orchestrator.JsonDurablePayloadCodec;
import org.pipelineframework.orchestrator.JsonTransitionPayloadCodec;
import org.pipelineframework.orchestrator.LocalControlPlaneAdmissionPolicy;
import org.pipelineframework.orchestrator.OrchestratorIdempotencyPolicy;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.orchestrator.PipelineReleaseIdentityResolver;
import org.pipelineframework.orchestrator.PipelineTransitionWorker;
import org.pipelineframework.orchestrator.SerializedTransitionPayload;
import org.pipelineframework.orchestrator.TransitionAwaitSuspension;
import org.pipelineframework.orchestrator.TransitionCommandEnvelope;
import org.pipelineframework.orchestrator.TransitionResultEnvelope;
import org.pipelineframework.orchestrator.TransitionWorkerExecutionMode;
import org.pipelineframework.orchestrator.TransitionWorkerExecutor;
import org.pipelineframework.orchestrator.TypedDurablePayload;
import org.pipelineframework.orchestrator.WorkDispatcher;
import org.pipelineframework.orchestrator.controlplane.InMemoryControlPlaneJournal;
import org.pipelineframework.orchestrator.controlplane.SegmentBoundaryLedger;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Tracer;
import org.pipelineframework.compiler.polyglot.PolyglotCompiler;
import org.pipelineframework.processor.util.PipelineContractMetadataGenerator;
import org.pipelineframework.query.NativeQuerySelector;
import org.pipelineframework.query.QueryStepDescriptor;
import org.pipelineframework.query.QueryStepSupport;
import org.pipelineframework.step.ConfigFactory;
import org.pipelineframework.step.ConfigurableStep;
import org.pipelineframework.step.StepOneToOne;
import org.pipelineframework.telemetry.FilePipelineReplayExporter;
import org.pipelineframework.telemetry.NoOpDevTelemetry;
import org.pipelineframework.telemetry.PipelineReplayTopology;
import org.pipelineframework.telemetry.PipelineRunTelemetry;
import org.pipelineframework.telemetry.PipelineStepTelemetry;
import org.pipelineframework.telemetry.PipelineTelemetry;
import org.pipelineframework.telemetry.TelemetryRuntime;
import org.pipelineframework.telemetry.TelemetryStepIdentity;
import org.pipelineframework.type.CanonicalTypeCatalogue;

/**
 * Standalone {@code tpf dev} execution engine (ADR-0092).
 *
 * <p>Wires TPF's standard execution engine ({@link QueueAsyncCoordinator},
 * {@link PipelineExecutionService}, {@link PipelineRunner}, {@link PipelineStepExecutor},
 * {@link ExecutionFailureHandler}, {@link AwaitCoordinator}, {@link CanonicalFunctionHostStep},
 * {@link CanonicalFunctionHostOneToManyStep}, {@link CanonicalFunctionHostManyToOneStep},
 * Tier-1 {@link HttpConnector}, and Tier-2 {@link PolyglotConnectorProvider}) against crash-safe
 * fsynced disk stores ({@link LocalFileDevStores}) with zero CDI container and zero Docker.</p>
 */
public final class TpfLocalDevRuntime implements AutoCloseable {

    private static final ObjectMapper JSON = PipelineJson.rebuild()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .enable(tools.jackson.core.StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
        .build();
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration DEFAULT_STEP_TIMEOUT = Duration.ofSeconds(10);

    private final PipelineTemplateConfig template;
    private final PipelineContractDescriptor contract;
    private final String catalogFingerprint;
    private final Map<String, String> definitionFingerprints;
    private final CanonicalTypeCatalogue catalogue;
    private final LocalFileDevStores stores;
    private final QueueAsyncCoordinator coordinator;
    private final PipelineExecutionService executionService;
    private final ClassLoader orderClassLoader;
    private final Object queueLock = new Object();
    private final Queue<ExecutionWorkItem> workQueue = new ConcurrentLinkedQueue<>();
    private final Queue<DeadLetterEnvelope> deadLetters = new ConcurrentLinkedQueue<>();
    private final Map<Integer, String> awaitOutputTypes = new LinkedHashMap<>();
    private final ScheduledExecutorService retryScheduler;
    private final List<ExecutorService> managedExecutors = new ArrayList<>();
    private final Optional<ConnectorBindingRegistry> bindingRegistry;
    private final Optional<ConnectorRuntimeContext> connectorRuntimeContext;
    private final Optional<Path> replayOutputPath;
    private final Optional<FilePipelineReplayExporter> replayExporter;
    private final Duration stepTimeout;
    private final Duration runTimeout;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile HttpServer httpServer;

    public static void initializeNativeBootstrap() {
        io.quarkus.runtime.ssl.SslContextConfiguration.setSslNativeEnabled(true);
        io.quarkus.runtime.configuration.QuarkusConfigFactory.setConfig(
            new io.smallrye.config.SmallRyeConfigBuilder().build());
    }

    public TpfLocalDevRuntime(
        Path pipelineYaml,
        URI functionHostUri,
        Optional<URI> connectorHostUri,
        String sharedSecret,
        Path dataDir,
        int maxRetries,
        Map<String, String> connectorSecrets,
        boolean allowLoopbackHttp
    ) throws IOException {
        this(pipelineYaml, functionHostUri, connectorHostUri, sharedSecret, dataDir,
            maxRetries, connectorSecrets, allowLoopbackHttp, Optional.empty(), Optional.empty());
    }

    public TpfLocalDevRuntime(
        Path pipelineYaml,
        URI functionHostUri,
        Optional<URI> connectorHostUri,
        String sharedSecret,
        Path dataDir,
        int maxRetries,
        Map<String, String> connectorSecrets,
        boolean allowLoopbackHttp,
        Optional<Path> replayOutputPath
    ) throws IOException {
        this(pipelineYaml, functionHostUri, connectorHostUri, sharedSecret, dataDir,
            maxRetries, connectorSecrets, allowLoopbackHttp, replayOutputPath, Optional.empty());
    }

    public TpfLocalDevRuntime(
        Path pipelineYaml,
        URI functionHostUri,
        Optional<URI> connectorHostUri,
        String sharedSecret,
        Path dataDir,
        int maxRetries,
        Map<String, String> connectorSecrets,
        boolean allowLoopbackHttp,
        Optional<Path> replayOutputPath,
        Optional<Duration> requestedTimeout
    ) throws IOException {
        Objects.requireNonNull(pipelineYaml, "pipelineYaml must not be null");
        Objects.requireNonNull(functionHostUri, "functionHostUri must not be null");
        Objects.requireNonNull(connectorHostUri, "connectorHostUri must not be null");
        Objects.requireNonNull(sharedSecret, "sharedSecret must not be null");
        Objects.requireNonNull(dataDir, "dataDir must not be null");
        Objects.requireNonNull(connectorSecrets, "connectorSecrets must not be null");
        Objects.requireNonNull(replayOutputPath, "replayOutputPath must not be null");
        Objects.requireNonNull(requestedTimeout, "requestedTimeout must not be null");
        requestedTimeout.ifPresent(d -> {
            if (d.isZero() || d.isNegative()) {
                throw new IllegalArgumentException("requestedTimeout must be positive");
            }
        });
        this.replayOutputPath = replayOutputPath.map(p -> p.toAbsolutePath().normalize());
        this.stepTimeout = requestedTimeout.orElse(DEFAULT_STEP_TIMEOUT);
        ensureContextManagerProviderInitialized();

        this.retryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "tpf-dev-retry-scheduler");
            t.setDaemon(true);
            return t;
        });

        JsonTransitionPayloadCodec payloadCodec = new JsonTransitionPayloadCodec();
        this.stores = new LocalFileDevStores(dataDir, payloadCodec);
        try {
            this.template = new PipelineTemplateConfigLoader().load(pipelineYaml);
            PipelineYamlConfig yamlConfig = new PipelineYamlConfigLoader().load(pipelineYaml);
            String contractJson = new PipelineContractMetadataGenerator().renderPolyglotContract(template, yamlConfig);
            this.contract = JSON.readValue(contractJson, PipelineContractDescriptor.class);

            JsonNode contractTree = JSON.readTree(contractJson);
            this.catalogFingerprint = contractTree.path("canonicalCatalogFingerprint").asString();
            Map<String, Map<String, Object>> canonicalTypesMap = JSON.convertValue(
                contractTree.path("canonicalTypes"),
                new TypeReference<>() { });
            this.catalogue = CanonicalTypeCatalogue.fromCanonicalTypes(canonicalTypesMap);
            Map<String, String> fps = new LinkedHashMap<>();
            contractTree.path("canonicalTypes").properties().forEach(entry ->
                fps.put(entry.getKey(), entry.getValue().path("definitionFingerprint").asString()));
            this.definitionFingerprints = Map.copyOf(fps);

            this.runTimeout = computeRunTimeout(template, yamlConfig, this.stepTimeout, requestedTimeout);
            long leaseMs = Math.max(Duration.ofMinutes(2).toMillis(), this.runTimeout.toMillis() + 30_000L);
            PipelineOrchestratorConfig config = DevConfigs.orchestratorConfig(contract.pipelineId(), maxRetries, leaseMs);
            PipelineStepConfig stepConfig = DevConfigs.stepConfig(this.replayOutputPath);

            ConnectorSupportHolder connectorHolder = buildConnectorSupport(
                yamlConfig, connectorHostUri.orElse(functionHostUri), sharedSecret, connectorSecrets,
                allowLoopbackHttp, config);
            this.bindingRegistry = connectorHolder.bindingRegistry();
            this.connectorRuntimeContext = connectorHolder.runtimeContext();

            List<Object> steps = new ArrayList<>();
            List<Map<String, Object>> edges = new ArrayList<>();
            buildStepsAndEdges(
                yamlConfig, functionHostUri, sharedSecret, allowLoopbackHttp, connectorHolder, steps, edges);

            Files.createDirectories(dataDir);
            Path orderFile = dataDir.resolve("meta-order.json");
            Files.write(orderFile, JSON.writeValueAsBytes(Map.of(
                "order", edges.stream().map(e -> e.get("stepClass")).toList(),
                "boundarySchemaVersion", 1,
                "stepBoundaries", edges,
                "definitionBoundaries", List.of())));
            var orderUrl = orderFile.toUri().toURL();
            this.orderClassLoader = new ClassLoader(TpfLocalDevRuntime.class.getClassLoader()) {
                @Override
                public Enumeration<java.net.URL> getResources(String name) throws IOException {
                    return "META-INF/pipeline/order.json".equals(name)
                        ? Collections.enumeration(List.of(orderUrl))
                        : super.getResources(name);
                }
            };

            DurableLocalAwaitCoordinator awaitCoordinator = new DurableLocalAwaitCoordinator(
                stores.interactionStore, stores.unitStore);

            WorkDispatcher dispatcher = new WorkDispatcher() {
                @Override public Uni<Void> enqueueNow(ExecutionWorkItem item) {
                    workQueue.add(item);
                    return Uni.createFrom().voidItem();
                }
                @Override public Uni<Void> enqueueDelayed(ExecutionWorkItem item, Duration delay) {
                    long delayMs = delay == null ? 50L : Math.max(1L, delay.toMillis());
                    if (!closed.get()) {
                        retryScheduler.schedule(() -> {
                            if (!closed.get()) {
                                try {
                                    sweepAndDrain(System.currentTimeMillis());
                                } catch (RuntimeException ignored) {
                                }
                            }
                        }, delayMs, TimeUnit.MILLISECONDS);
                    }
                    return Uni.createFrom().voidItem();
                }
                @Override public String providerName() { return "local-dev-queue"; }
                @Override public Optional<String> startupValidationError() { return Optional.empty(); }
            };
            DeadLetterPublisher dlq = new DeadLetterPublisher() {
                @Override public Uni<Void> publish(DeadLetterEnvelope envelope) {
                    deadLetters.add(envelope);
                    return Uni.createFrom().voidItem();
                }
                @Override public Optional<String> startupValidationError() { return Optional.empty(); }
            };

            SegmentBoundaryLedger ledger = new SegmentBoundaryLedger(new InMemoryControlPlaneJournal());
            ExecutionFailureHandler failureHandler = new ExecutionFailureHandler();
            failureHandler.orchestratorConfig = config;
            failureHandler.segmentBoundaryLedger = ledger;

            PipelineReleaseIdentityResolver identityResolver = new PipelineReleaseIdentityResolver() {
                @Override public Optional<PipelineContractDescriptor> compiledContract() {
                    return Optional.of(contract);
                }
            };

            this.coordinator = new QueueAsyncCoordinator();
            coordinator.orchestratorConfig = config;
            coordinator.executionStateStore = stores.executionStore;
            coordinator.workDispatcher = dispatcher;
            coordinator.deadLetterPublisher = dlq;
            coordinator.awaitCoordinator = awaitCoordinator;
            coordinator.checkpointPublicationService = new CheckpointPublicationService() {
                @Override public boolean enabled() { return false; }
                @Override public Uni<Void> publishIfConfigured(ExecutionRecord<Object, Object> r, Object payload) {
                    return Uni.createFrom().voidItem();
                }
            };
            coordinator.objectPublishCompletionService = new ObjectPublishCompletionService() {
                @Override public boolean enabled() { return false; }
            };
            coordinator.executionInputPolicy = new ExecutionInputPolicy();
            coordinator.executionInputPolicy.orchestratorConfig = config;
            coordinator.executionResultShapeResolver = new ExecutionResultShapeResolver() {
                @Override public ExecutionResultShape resolve() { return ExecutionResultShape.SINGLE; }
            };
            coordinator.executionFailureHandler = failureHandler;
            coordinator.segmentBoundaryLedger = ledger;
            coordinator.controlPlaneAdmissionPolicy = new LocalControlPlaneAdmissionPolicy();
            coordinator.releaseIdentityResolver = identityResolver;
            coordinator.transitionPayloadCodec = payloadCodec;
            coordinator.transitionWorkerExecutor = new TransitionWorkerExecutor(config, new PipelineInvocationRuntime());

            PipelineConfig pipelineConfig = new PipelineConfig();
            pipelineConfig.defaults().retryLimit(0);
            PipelineRunTelemetry runTelemetry;
            PipelineStepTelemetry.Seam stepTelemetry;
            if (this.replayOutputPath.isPresent()) {
                Path targetReplay = this.replayOutputPath.orElseThrow();
                String topologyJson = PolyglotCompiler.renderReplayTopologyJson(template, yamlConfig);
                PipelineReplayTopology replayTopology = PipelineJson.mapper()
                    .readValue(topologyJson, PipelineReplayTopology.class);
                FilePipelineReplayExporter exporter = new FilePipelineReplayExporter(targetReplay);
                this.replayExporter = Optional.of(exporter);
                TelemetryRuntime noopOtelRuntime = new TelemetryRuntime() {
                    @Override public Meter meter(String scope) { return OpenTelemetry.noop().getMeter(scope); }
                    @Override public Tracer tracer(String scope) { return OpenTelemetry.noop().getTracer(scope); }
                    @Override public void flush() { }
                };
                PipelineTelemetry replayTelemetry = new PipelineTelemetry(
                    stepConfig, exporter, replayTopology, noopOtelRuntime);
                runTelemetry = replayTelemetry;
                stepTelemetry = replayTelemetry;
            } else {
                this.replayExporter = Optional.empty();
                NoOpDevTelemetry noop = new NoOpDevTelemetry();
                runTelemetry = noop;
                stepTelemetry = noop;
            }

            PipelineRunner runner = new PipelineRunner();
            runner.configFactory = new ConfigFactory();
            runner.pipelineConfig = pipelineConfig;
            runner.runTelemetry = runTelemetry;
            runner.stepTelemetry = stepTelemetry;
            runner.stepOrderer = new PipelineStepOrderer() {
                @Override List<Object> orderSteps(List<Object> inputSteps) { return inputSteps; }
            };
            runner.parallelismPolicyResolver = new PipelineParallelismPolicyResolver() {
                @Override ParallelismPolicy resolveParallelismPolicy(PipelineConfig c) { return ParallelismPolicy.SEQUENTIAL; }
                @Override int resolveMaxConcurrency(PipelineConfig c) { return 1; }
            };
            runner.cacheSupportFactory = new PipelineCacheSupportFactory(null, null, "none") {
                @Override PipelineRunner.CacheReadSupport buildCacheReadSupport() { return null; }
            };
            runner.stepExecutor = new PipelineStepExecutor();

            LocalPipelineControlPlane localControlPlane = new LocalPipelineControlPlane() {
                @Override public void initializeQueueMode() { }
            };
            localControlPlane.queueAsyncCoordinator = coordinator;

            this.executionService = new PipelineExecutionService();
            executionService.orchestratorConfig = config;
            executionService.pipelineConfig = pipelineConfig;
            executionService.pipelineRunner = runner;
            executionService.healthCheckService = new HealthCheckService() {
                @Override public boolean checkHealthOfDependentServices(List<Object> s) { return true; }
            };
            executionService.controlPlane = localControlPlane;
            executionService.configFactory = new ConfigFactory();
            executionService.pipelineStepResolver = new PipelineStepResolver() {
                @Override List<Object> loadPipelineSteps() { return List.copyOf(steps); }
            };
            executionService.pipelineStepConfig = stepConfig;
            executionService.stepOrderer = runner.stepOrderer;
            executionService.awaitCoordinator = awaitCoordinator;
            executionService.executionHooks = new ExecutionHooks();
            executionService.executionInputPolicy = coordinator.executionInputPolicy;
            executionService.transitionPayloadCodec = payloadCodec;
            executionService.releaseIdentityResolver = identityResolver;
            localControlPlane.pipelineExecutionService = executionService;
            executionService.runStartupHealthChecks();

            // Run an initial recovery sweep and schedule periodic sweeps so persisted WAIT_RETRY
            // records, expired leases, and retries whose timer fires slightly early always advance.
            retryScheduler.scheduleWithFixedDelay(() -> {
                if (!closed.get()) {
                    try {
                        sweepAndDrain(System.currentTimeMillis());
                    } catch (RuntimeException ignored) {
                    }
                }
            }, 0L, 250L, TimeUnit.MILLISECONDS);
        } catch (IOException | RuntimeException | Error e) {
            close();
            throw e;
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        HttpServer server = this.httpServer;
        if (server != null) {
            server.stop(1);
            this.httpServer = null;
        }
        retryScheduler.shutdownNow();
        for (ExecutorService exec : managedExecutors) {
            exec.shutdown();
        }
        awaitExecutorTermination(retryScheduler);
        for (ExecutorService exec : managedExecutors) {
            awaitExecutorTermination(exec);
        }
        if (bindingRegistry != null && bindingRegistry.isPresent()
            && connectorRuntimeContext != null && connectorRuntimeContext.isPresent()) {
            try {
                bindingRegistry.orElseThrow().stop(connectorRuntimeContext.orElseThrow())
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            } catch (Exception ignored) {
            }
        }
        if (replayExporter != null && replayExporter.isPresent()) {
            try {
                replayExporter.orElseThrow().close();
            } catch (Exception ignored) {
            }
        }
        synchronized (queueLock) {
            stores.close();
        }
    }

    private static void awaitExecutorTermination(ExecutorService exec) {
        try {
            if (!exec.awaitTermination(5, TimeUnit.SECONDS)) {
                exec.shutdownNow();
                exec.awaitTermination(2, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            exec.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private ConnectorSupportHolder buildConnectorSupport(
        PipelineYamlConfig yamlConfig,
        URI connectorHostUri,
        String sharedSecret,
        Map<String, String> connectorSecrets,
        boolean allowLoopbackHttp,
        PipelineOrchestratorConfig orchestratorConfig
    ) {
        Map<String, PipelineYamlStep> yamlByToken = indexYamlSteps(yamlConfig);
        List<PolyglotConnectorSpec.QueryOperationSpec> polyglotQueries = new ArrayList<>();
        List<PolyglotConnectorSpec.CommandOperationSpec> polyglotCommands = new ArrayList<>();
        Map<String, PolyglotBindingSpec> polyglotBindings = new LinkedHashMap<>();

        List<DevHttpConnectorFactory.OperationSpec> httpOps = new ArrayList<>();
        Map<String, HttpBindingSpec> httpBindings = new LinkedHashMap<>();

        List<DevMcpConnector.OperationSpec> mcpOps = new ArrayList<>();
        Map<String, McpBindingSpec> mcpBindings = new LinkedHashMap<>();

        List<DevObjectIngestConnector.OperationSpec> objectOps = new ArrayList<>();
        Map<String, ObjectBindingSpec> objectBindings = new LinkedHashMap<>();

        List<DevLlmQueryConnector.OperationSpec> llmOps = new ArrayList<>();
        Map<String, LlmBindingSpec> llmBindings = new LinkedHashMap<>();

        List<DevEmbeddingQueryConnector.OperationSpec> embeddingOps = new ArrayList<>();
        Map<String, EmbeddingBindingSpec> embeddingBindings = new LinkedHashMap<>();

        List<DevGraphQlConnector.OperationSpec> graphqlOps = new ArrayList<>();
        Map<String, GraphQlBindingSpec> graphqlBindings = new LinkedHashMap<>();

        List<DevGmailQueryConnector.OperationSpec> gmailOps = new ArrayList<>();
        Map<String, GmailBindingSpec> gmailBindings = new LinkedHashMap<>();

        for (PipelineTemplateStep step : template.steps()) {
            PipelineYamlStep ys = yamlByToken.get(normalizeToken(step.name()));
            if (ys == null || ys.operationSelection().isEmpty()) {
                continue;
            }
            PipelineYamlOperationSelection sel = ys.operationSelection().orElseThrow();
            PipelineYamlConnectorBinding binding = yamlConfig.connectors().get(sel.using());
            if (binding == null) {
                continue;
            }
            String provider = binding.provider();
            String kind = ys.kind().trim().toLowerCase(Locale.ROOT);
            int major = sel.operationVersion();
            Map<String, Object> cfg = binding.config() == null ? Map.of() : binding.config();

            if ("polyglot.connector".equalsIgnoreCase(provider)) {
                Optional<Integer> declaredTimeoutMs = parsePositiveInt(cfg.get("timeoutMs"));
                polyglotBindings.putIfAbsent(sel.using(),
                    new PolyglotBindingSpec(ConnectorBindingName.of(sel.using()), declaredTimeoutMs));
                if ("query".equals(kind)) {
                    polyglotQueries.add(new PolyglotConnectorSpec.QueryOperationSpec(
                        sel.operation(), major, step.inputTypeName(), step.outputTypeName()));
                } else if ("command".equals(kind)) {
                    boolean reconcile = Boolean.parseBoolean(String.valueOf(cfg.getOrDefault("reconciliationSupported", false)));
                    Optional<String> refKind = Optional.ofNullable(cfg.get("receiptReferenceKind"))
                        .map(Object::toString).filter(v -> !v.isBlank());
                    polyglotCommands.add(new PolyglotConnectorSpec.CommandOperationSpec(
                        sel.operation(), major, step.inputTypeName(), step.outputTypeName(), reconcile, refKind));
                }
            } else if ("http.client".equalsIgnoreCase(provider)) {
                HttpBindingSpec httpSpec = httpBindings.computeIfAbsent(sel.using(),
                    name -> parseHttpBindingSpec(name, cfg, connectorSecrets));
                ConnectorOperationKind opKind = "query".equals(kind)
                    ? ConnectorOperationKind.QUERY
                    : ConnectorOperationKind.COMMAND;
                httpOps.add(parseHttpOperationSpec(
                    sel.operation(), opKind, major, step.inputTypeName(), step.outputTypeName(),
                    cfg, httpSpec.authScheme()));
            } else if ("mcp.client".equalsIgnoreCase(provider)) {
                mcpBindings.computeIfAbsent(sel.using(),
                    name -> parseMcpBindingSpec(name, cfg, connectorSecrets));
                ConnectorOperationKind opKind = "query".equals(kind)
                    ? ConnectorOperationKind.QUERY
                    : ConnectorOperationKind.COMMAND;
                mcpOps.add(parseMcpOperationSpec(
                    sel.operation(), opKind, major, step.inputTypeName(), step.outputTypeName(), cfg));
            } else if (isObjectIngestProvider(provider)) {
                objectBindings.computeIfAbsent(sel.using(),
                    name -> parseObjectBindingSpec(name, cfg));
                ConnectorOperationKind opKind = "query".equals(kind)
                    ? ConnectorOperationKind.QUERY
                    : ConnectorOperationKind.COMMAND;
                objectOps.add(new DevObjectIngestConnector.OperationSpec(
                    sel.operation(), opKind, major, step.inputTypeName(), step.outputTypeName()));
            } else if (isLlmQueryProvider(provider)) {
                if (!"query".equals(kind)) {
                    throw new IllegalArgumentException("llm.query only supports kind: query (step '" + step.name() + "')");
                }
                llmBindings.computeIfAbsent(sel.using(),
                    name -> parseLlmBindingSpec(name, cfg, connectorSecrets));
                llmOps.add(parseLlmOperationSpec(
                    toKebabCase(step.name()), sel.operation(), major, step.inputTypeName(), step.outputTypeName(), cfg));
            } else if (isEmbeddingQueryProvider(provider)) {
                if (!"query".equals(kind)) {
                    throw new IllegalArgumentException("embedding.query only supports kind: query (step '" + step.name() + "')");
                }
                embeddingBindings.computeIfAbsent(sel.using(),
                    name -> parseEmbeddingBindingSpec(name, provider, cfg, connectorSecrets));
                embeddingOps.add(parseEmbeddingOperationSpec(
                    toKebabCase(step.name()), sel.operation(), major, step.inputTypeName(), step.outputTypeName(), cfg));
            } else if (isGraphQlProvider(provider)) {
                graphqlBindings.computeIfAbsent(sel.using(),
                    name -> parseGraphQlBindingSpec(name, cfg, connectorSecrets));
                ConnectorOperationKind opKind = "query".equals(kind)
                    ? ConnectorOperationKind.QUERY
                    : ConnectorOperationKind.COMMAND;
                graphqlOps.add(parseGraphQlOperationSpec(
                    toKebabCase(step.name()), sel.operation(), opKind, major, step.inputTypeName(), step.outputTypeName(), cfg));
            } else if (isGmailQueryProvider(provider)) {
                if (!"query".equals(kind)) {
                    throw new IllegalArgumentException("google.gmail only supports kind: query (step '" + step.name() + "')");
                }
                gmailBindings.computeIfAbsent(sel.using(),
                    name -> parseGmailBindingSpec(name, cfg, connectorSecrets));
                gmailOps.add(parseGmailOperationSpec(
                    toKebabCase(step.name()), sel.operation(), major, step.inputTypeName(), step.outputTypeName(), cfg));
            }
        }

        if (polyglotQueries.isEmpty() && polyglotCommands.isEmpty()
            && httpOps.isEmpty() && mcpOps.isEmpty() && objectOps.isEmpty()
            && llmOps.isEmpty() && embeddingOps.isEmpty() && graphqlOps.isEmpty() && gmailOps.isEmpty()) {
            return new ConnectorSupportHolder(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        }

        HttpClient pinnedHttpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
        Map<String, HttpBindingSpec> httpByConnection = new LinkedHashMap<>();
        for (HttpBindingSpec spec : httpBindings.values()) {
            HttpBindingSpec existing = httpByConnection.putIfAbsent(spec.connectionRef(), spec);
            if (existing != null
                && (!existing.baseUri().equals(spec.baseUri())
                    || !existing.authScheme().equals(spec.authScheme())
                    || !existing.bearerToken().equals(spec.bearerToken()))) {
                throw new IllegalArgumentException(
                    "Conflicting http.client configuration for connection '" + spec.connectionRef()
                        + "' across bindings '" + existing.bindingName().value()
                        + "' and '" + spec.bindingName().value() + "'");
            }
        }
        Map<String, McpBindingSpec> mcpByConnection = new LinkedHashMap<>();
        for (McpBindingSpec spec : mcpBindings.values()) {
            McpBindingSpec existing = mcpByConnection.putIfAbsent(spec.connectionRef(), spec);
            if (existing != null
                && (!existing.endpointUri().equals(spec.endpointUri())
                    || !existing.bearerToken().equals(spec.bearerToken())
                    || existing.maxResponseBytes() != spec.maxResponseBytes())) {
                throw new IllegalArgumentException(
                    "Conflicting mcp.client configuration for connection '" + spec.connectionRef()
                        + "' across bindings '" + existing.bindingName().value()
                        + "' and '" + spec.bindingName().value() + "'");
            }
        }
        Map<String, LlmBindingSpec> llmByConnection = new LinkedHashMap<>();
        for (LlmBindingSpec spec : llmBindings.values()) {
            LlmBindingSpec existing = llmByConnection.putIfAbsent(spec.connectionRef(), spec);
            if (existing != null
                && (!existing.baseUri().equals(spec.baseUri())
                    || existing.protocol() != spec.protocol()
                    || !existing.apiKey().equals(spec.apiKey())
                    || !existing.defaultModel().equals(spec.defaultModel())
                    || !existing.requestTimeout().equals(spec.requestTimeout())
                    || existing.maxResponseBytes() != spec.maxResponseBytes()
                    || !existing.anthropicVersion().equals(spec.anthropicVersion()))) {
                throw new IllegalArgumentException(
                    "Conflicting llm.query configuration for connection '" + spec.connectionRef()
                        + "' across bindings '" + existing.bindingName().value()
                        + "' and '" + spec.bindingName().value() + "'");
            }
        }
        Map<String, EmbeddingBindingSpec> embeddingByConnection = new LinkedHashMap<>();
        for (EmbeddingBindingSpec spec : embeddingBindings.values()) {
            EmbeddingBindingSpec existing = embeddingByConnection.putIfAbsent(spec.connectionRef(), spec);
            if (existing != null
                && (!existing.baseUri().equals(spec.baseUri())
                    || existing.protocol() != spec.protocol()
                    || !existing.apiKey().equals(spec.apiKey())
                    || !existing.defaultModel().equals(spec.defaultModel())
                    || !existing.requestTimeout().equals(spec.requestTimeout())
                    || existing.maxResponseBytes() != spec.maxResponseBytes())) {
                throw new IllegalArgumentException(
                    "Conflicting embedding.query configuration for connection '" + spec.connectionRef()
                        + "' across bindings '" + existing.bindingName().value()
                        + "' and '" + spec.bindingName().value() + "'");
            }
        }
        Map<String, GraphQlBindingSpec> graphqlByConnection = new LinkedHashMap<>();
        for (GraphQlBindingSpec spec : graphqlBindings.values()) {
            GraphQlBindingSpec existing = graphqlByConnection.putIfAbsent(spec.connectionRef(), spec);
            if (existing != null
                && (!existing.endpointUri().equals(spec.endpointUri())
                    || !existing.bearerToken().equals(spec.bearerToken())
                    || !existing.apiKeyHeader().equals(spec.apiKeyHeader())
                    || !existing.apiKey().equals(spec.apiKey())
                    || !existing.requestTimeout().equals(spec.requestTimeout())
                    || existing.maxResponseBytes() != spec.maxResponseBytes())) {
                throw new IllegalArgumentException(
                    "Conflicting graphql configuration for connection '" + spec.connectionRef()
                        + "' across bindings '" + existing.bindingName().value()
                        + "' and '" + spec.bindingName().value() + "'");
            }
        }
        Map<String, GmailBindingSpec> gmailByConnection = new LinkedHashMap<>();
        for (GmailBindingSpec spec : gmailBindings.values()) {
            GmailBindingSpec existing = gmailByConnection.putIfAbsent(spec.connectionRef(), spec);
            if (existing != null
                && (!existing.baseUri().equals(spec.baseUri())
                    || !existing.userId().equals(spec.userId())
                    || !existing.bearerToken().equals(spec.bearerToken())
                    || !existing.requestTimeout().equals(spec.requestTimeout())
                    || existing.maxResponseBytes() != spec.maxResponseBytes())) {
                throw new IllegalArgumentException(
                    "Conflicting google.gmail configuration for connection '" + spec.connectionRef()
                        + "' across bindings '" + existing.bindingName().value()
                        + "' and '" + spec.bindingName().value() + "'");
            }
        }

        ConnectionResolver resolver = new ConnectionResolver() {
            @Override
            public <T extends ResolvedConnection> CompletionStage<T> resolve(ConnectionResolutionRequest<T> request) {
                if (request.connectionType().equals(PolyglotConnectorConnection.class)) {
                    PolyglotConnectorConnection conn = new PolyglotConnectorConnection(
                        connectorHostUri, sharedSecret, connectorSecrets, allowLoopbackHttp);
                    if (LoopbackConnectorAuthenticator.isPlaintextLoopbackHttp(conn.hostUri())) {
                        return LoopbackConnectorAuthenticator.authenticateAsync(
                                pinnedHttpClient, conn.hostUri(), sharedSecret, Duration.ofSeconds(5))
                            .thenApply(ignored -> request.connectionType().cast(conn));
                    }
                    return CompletableFuture.completedStage(request.connectionType().cast(conn));
                }
                if (request.connectionType().equals(HttpClientConnection.class)) {
                    HttpBindingSpec spec = httpByConnection.get(request.reference().value());
                    if (spec == null) {
                        return CompletableFuture.failedStage(
                            new ConnectionResolutionException("Unknown HTTP connection: " + request.reference().value()));
                    }
                    HttpAuthorizationProvider authProvider = spec.bearerToken().isPresent()
                        ? authReq -> CompletableFuture.completedStage(new HttpAuthorizationMaterial(
                            Map.of("Authorization", List.of("Bearer " + spec.bearerToken().orElseThrow())),
                            Map.of(),
                            Map.of()))
                        : HttpAuthorizationProvider.none();
                    Set<String> schemes = spec.authScheme().map(Set::of).orElseGet(Set::of);
                    HttpClientConnection conn = new HttpClientConnection(
                        pinnedHttpClient, spec.baseUri(), schemes, authProvider);
                    return CompletableFuture.completedStage(request.connectionType().cast(conn));
                }
                if (request.connectionType().equals(DevMcpConnector.Connection.class)) {
                    McpBindingSpec spec = mcpByConnection.get(request.reference().value());
                    if (spec == null) {
                        return CompletableFuture.failedStage(
                            new ConnectionResolutionException("Unknown MCP connection: " + request.reference().value()));
                    }
                    DevMcpConnector.Connection conn = new DevMcpConnector.Connection(
                        pinnedHttpClient, spec.endpointUri(), spec.bearerToken(), spec.maxResponseBytes());
                    return CompletableFuture.completedStage(request.connectionType().cast(conn));
                }
                if (request.connectionType().equals(DevLlmQueryConnector.Connection.class)) {
                    LlmBindingSpec spec = llmByConnection.get(request.reference().value());
                    if (spec == null) {
                        return CompletableFuture.failedStage(
                            new ConnectionResolutionException("Unknown llm.query connection: " + request.reference().value()));
                    }
                    DevLlmQueryConnector.Connection conn = new DevLlmQueryConnector.Connection(
                        pinnedHttpClient, spec.baseUri(), spec.protocol(), spec.apiKey(),
                        spec.defaultModel(), spec.requestTimeout(), spec.maxResponseBytes(), spec.anthropicVersion());
                    return CompletableFuture.completedStage(request.connectionType().cast(conn));
                }
                if (request.connectionType().equals(DevEmbeddingQueryConnector.Connection.class)) {
                    EmbeddingBindingSpec spec = embeddingByConnection.get(request.reference().value());
                    if (spec == null) {
                        return CompletableFuture.failedStage(
                            new ConnectionResolutionException("Unknown embedding.query connection: " + request.reference().value()));
                    }
                    DevEmbeddingQueryConnector.Connection conn = new DevEmbeddingQueryConnector.Connection(
                        pinnedHttpClient, spec.baseUri(), spec.protocol(), spec.apiKey(),
                        spec.defaultModel(), spec.requestTimeout(), spec.maxResponseBytes());
                    return CompletableFuture.completedStage(request.connectionType().cast(conn));
                }
                if (request.connectionType().equals(DevGraphQlConnector.Connection.class)) {
                    GraphQlBindingSpec spec = graphqlByConnection.get(request.reference().value());
                    if (spec == null) {
                        return CompletableFuture.failedStage(
                            new ConnectionResolutionException("Unknown graphql connection: " + request.reference().value()));
                    }
                    DevGraphQlConnector.Connection conn = new DevGraphQlConnector.Connection(
                        pinnedHttpClient, spec.endpointUri(), spec.bearerToken(), spec.apiKeyHeader(),
                        spec.apiKey(), spec.requestTimeout(), spec.maxResponseBytes());
                    return CompletableFuture.completedStage(request.connectionType().cast(conn));
                }
                if (request.connectionType().equals(DevGmailQueryConnector.Connection.class)) {
                    GmailBindingSpec spec = gmailByConnection.get(request.reference().value());
                    if (spec == null) {
                        return CompletableFuture.failedStage(
                            new ConnectionResolutionException("Unknown google.gmail connection: " + request.reference().value()));
                    }
                    DevGmailQueryConnector.Connection conn = new DevGmailQueryConnector.Connection(
                        pinnedHttpClient, spec.baseUri(), spec.userId(), spec.bearerToken(),
                        spec.requestTimeout(), spec.maxResponseBytes());
                    return CompletableFuture.completedStage(request.connectionType().cast(conn));
                }
                return CompletableFuture.failedStage(
                    new ConnectionResolutionException("Unknown connection type: " + request.connectionType().getName()));
            }
        };

        ExecutorService connectorExec = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "tpf-dev-connector");
            t.setDaemon(true);
            return t;
        });
        managedExecutors.add(connectorExec);
        ConnectorRuntimeContext runtimeContext = ConnectorRuntimeContext.of(
            "tpf-local-dev", connectorExec, Clock.systemUTC(), Optional.of(resolver));

        List<ConnectorProvider<?>> providers = new ArrayList<>();
        List<ConnectorBindingDefinition> bindingDefs = new ArrayList<>();

        if (!polyglotQueries.isEmpty() || !polyglotCommands.isEmpty()) {
            PolyglotConnectorSpec spec = new PolyglotConnectorSpec(catalogue, polyglotQueries, polyglotCommands);
            providers.add(new PolyglotConnectorProvider(spec));
            int defaultConnectorTimeoutMs = (int) Math.min(Integer.MAX_VALUE, stepTimeout.toMillis());
            for (PolyglotBindingSpec polyglotBinding : polyglotBindings.values()) {
                Map<String, Object> bindingConfig = new LinkedHashMap<>();
                bindingConfig.put("connection", "local-polyglot-host");
                int effectiveTimeoutMs = Math.max(
                    defaultConnectorTimeoutMs,
                    polyglotBinding.timeoutMs().orElse(defaultConnectorTimeoutMs));
                bindingConfig.put("timeoutMs", effectiveTimeoutMs);
                bindingDefs.add(new ConnectorBindingDefinition(
                    polyglotBinding.bindingName(),
                    PolyglotConnectorProvider.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(bindingConfig)));
            }
        }

        if (!httpOps.isEmpty()) {
            providers.add(DevHttpConnectorFactory.create(catalogue, httpOps));
            for (HttpBindingSpec spec : httpBindings.values()) {
                bindingDefs.add(new ConnectorBindingDefinition(
                    spec.bindingName(),
                    HttpConnector.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(Map.of(
                        "connection", spec.connectionRef(),
                        "maxRequestBytes", spec.maxRequestBytes(),
                        "maxResponseBytes", spec.maxResponseBytes()))));
            }
        }

        if (!mcpOps.isEmpty()) {
            providers.add(new DevMcpConnector(catalogue, mcpOps));
            for (McpBindingSpec spec : mcpBindings.values()) {
                bindingDefs.add(new ConnectorBindingDefinition(
                    spec.bindingName(),
                    DevMcpConnector.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(Map.of("connection", spec.connectionRef()))));
            }
        }

        if (!objectOps.isEmpty()) {
            providers.add(new DevObjectIngestConnector(catalogue, objectOps));
            for (ObjectBindingSpec spec : objectBindings.values()) {
                bindingDefs.add(new ConnectorBindingDefinition(
                    spec.bindingName(),
                    DevObjectIngestConnector.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(Map.of(
                        "root", spec.root(),
                        "maxBytes", spec.maxBytes()))));
            }
        }

        if (!llmOps.isEmpty()) {
            providers.add(new DevLlmQueryConnector(catalogue, llmOps));
            for (LlmBindingSpec spec : llmBindings.values()) {
                bindingDefs.add(new ConnectorBindingDefinition(
                    spec.bindingName(),
                    DevLlmQueryConnector.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(Map.of("connection", spec.connectionRef()))));
            }
        }

        if (!embeddingOps.isEmpty()) {
            providers.add(new DevEmbeddingQueryConnector(catalogue, embeddingOps));
            for (EmbeddingBindingSpec spec : embeddingBindings.values()) {
                bindingDefs.add(new ConnectorBindingDefinition(
                    spec.bindingName(),
                    DevEmbeddingQueryConnector.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(Map.of("connection", spec.connectionRef()))));
            }
        }

        if (!graphqlOps.isEmpty()) {
            providers.add(new DevGraphQlConnector(catalogue, graphqlOps));
            for (GraphQlBindingSpec spec : graphqlBindings.values()) {
                bindingDefs.add(new ConnectorBindingDefinition(
                    spec.bindingName(),
                    DevGraphQlConnector.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(Map.of("connection", spec.connectionRef()))));
            }
        }

        if (!gmailOps.isEmpty()) {
            providers.add(new DevGmailQueryConnector(catalogue, gmailOps));
            for (GmailBindingSpec spec : gmailBindings.values()) {
                bindingDefs.add(new ConnectorBindingDefinition(
                    spec.bindingName(),
                    DevGmailQueryConnector.PROVIDER_ID,
                    1,
                    new ConnectorConfigurationDocument(Map.of("connection", spec.connectionRef()))));
            }
        }

        ConnectorBindingRegistry registry = ConnectorBindingRegistry.fromProviders(
            bindingDefs,
            providers,
            p -> {
                ConnectorProvider<?> leased = p instanceof DevMcpConnector mcp ? mcp.copy()
                    : p instanceof DevObjectIngestConnector obj ? obj.copy()
                    : p instanceof DevLlmQueryConnector llm ? llm.copy()
                    : p instanceof DevEmbeddingQueryConnector emb ? emb.copy()
                    : p instanceof DevGraphQlConnector gql ? gql.copy()
                    : p instanceof DevGmailQueryConnector gmail ? gmail.copy()
                    : p;
                return ConnectorProviderLease.of(leased, () -> { });
            });
        registry.start(runtimeContext).toCompletableFuture().join();

        CommandStepSupport commandSupport = new CommandStepSupport(
            new ConnectorRegistry(List.of()), registry, runtimeContext,
            List.of(stores.commandEffectStore), orchestratorConfig);
        QueryStepSupport querySupport = new QueryStepSupport(
            List.of(), List.of(stores.queryCaptureStore), registry, runtimeContext);
        return new ConnectorSupportHolder(
            Optional.of(querySupport), Optional.of(commandSupport),
            Optional.of(registry), Optional.of(runtimeContext));
    }

    private void buildStepsAndEdges(
        PipelineYamlConfig yamlConfig,
        URI functionHostUri,
        String sharedSecret,
        boolean allowLoopbackHttp,
        ConnectorSupportHolder connectorHolder,
        List<Object> steps,
        List<Map<String, Object>> edges
    ) {
        Map<String, PipelineYamlStep> yamlByToken = indexYamlSteps(yamlConfig);
        for (int i = 0; i < template.steps().size(); i++) {
            PipelineTemplateStep step = template.steps().get(i);
            PipelineYamlStep ys = yamlByToken.get(normalizeToken(step.name()));
            String kind = ys == null ? "internal" : ys.kind().trim().toLowerCase(Locale.ROOT);
            String stepId = toKebabCase(step.name());
            String inputType = step.inputTypeName();
            String outputType = step.outputTypeName();
            String inputFp = definitionFingerprints.get(inputType);
            String outputFp = definitionFingerprints.get(outputType);
            boolean isAwait = "await".equals(kind)
                || "awaitable".equals(kind)
                || stepId.startsWith("await-");

            Object instance;
            if (isAwait) {
                awaitOutputTypes.put(i, outputType);
                instance = new DurableCanonicalAwaitStep(
                    stores.unitStore, stores.interactionStore, i, stepId, outputType);
            } else if (("query".equals(kind) || "command".equals(kind))
                && ys != null && ys.operationSelection().isPresent()) {
                PipelineYamlOperationSelection sel = ys.operationSelection().orElseThrow();
                PipelineYamlConnectorBinding binding = yamlConfig.connectors().get(sel.using());
                boolean isPolyglot = binding != null && "polyglot.connector".equalsIgnoreCase(binding.provider());
                boolean isHttp = binding != null && "http.client".equalsIgnoreCase(binding.provider());
                boolean isMcp = binding != null && "mcp.client".equalsIgnoreCase(binding.provider());
                boolean isObjectIngest = binding != null && isObjectIngestProvider(binding.provider());
                boolean isLlm = binding != null && isLlmQueryProvider(binding.provider());
                boolean isEmbedding = binding != null && isEmbeddingQueryProvider(binding.provider());
                boolean isGraphQl = binding != null && isGraphQlProvider(binding.provider());
                boolean isGmail = binding != null && isGmailQueryProvider(binding.provider());
                if (isPolyglot || isHttp || isMcp || isObjectIngest || isLlm || isEmbedding || isGraphQl || isGmail) {
                    ConnectorProviderId providerId = isHttp
                        ? HttpConnector.PROVIDER_ID
                        : isMcp ? DevMcpConnector.PROVIDER_ID
                        : isObjectIngest ? DevObjectIngestConnector.PROVIDER_ID
                        : isLlm ? DevLlmQueryConnector.PROVIDER_ID
                        : isEmbedding ? DevEmbeddingQueryConnector.PROVIDER_ID
                        : isGraphQl ? DevGraphQlConnector.PROVIDER_ID
                        : isGmail ? DevGmailQueryConnector.PROVIDER_ID
                        : PolyglotConnectorProvider.PROVIDER_ID;
                    int major = sel.operationVersion();
                    if ("query".equals(kind)) {
                        QueryStepDescriptor desc = QueryStepDescriptor.nativeQuery(
                            stepId,
                            JsonNode.class.getName(),
                            JsonNode.class.getName(),
                            "ONE_TO_ONE",
                            new NativeQuerySelector(
                                ConnectorBindingName.of(sel.using()),
                                new ConnectorOperationIdentity(
                                    providerId, sel.operation(),
                                    ConnectorOperationKind.QUERY, major),
                                1),
                            Map.of());
                        instance = new LocalConnectorQueryStep(
                            connectorHolder.querySupport().orElseThrow(),
                            desc, outputType, outputFp, catalogFingerprint);
                    } else {
                        Map<String, Object> cfg = binding.config() == null ? Map.of() : binding.config();
                        boolean reconcile = isPolyglot
                            && Boolean.parseBoolean(String.valueOf(cfg.getOrDefault("reconciliationSupported", false)));
                        boolean hasIdempotency = isHttp
                            ? hasHttpIdempotencyHeader(cfg, sel.operation())
                            : isMcp
                                ? hasMcpProviderIdempotency(cfg, sel.operation())
                                : !isGraphQl || hasGraphQlIdempotencyHeader(cfg, sel.operation());
                        CommandDescriptor desc = CommandDescriptor.nativeCommand(
                            stepId,
                            new NativeCommandSelector(
                                Optional.of(ConnectorBindingName.of(sel.using())),
                                new ConnectorOperationIdentity(
                                    providerId, sel.operation(),
                                    ConnectorOperationKind.COMMAND, major),
                                1,
                                new CommandPolicy(hasIdempotency, hasIdempotency, reconcile, Optional.empty(),
                                    Optional.of(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED), false)),
                            JsonNode.class.getName(),
                            JsonNode.class.getName(),
                            stepId + "-id",
                            CommandDuplicatePolicy.RETURN_RECORDED,
                            Map.of());
                        instance = new LocalConnectorCommandStep(
                            connectorHolder.commandSupport().orElseThrow(),
                            desc, stepId, outputType, outputFp, catalogFingerprint);
                    }
                } else {
                    throw new IllegalArgumentException(
                        "Unsupported local dev connector provider '"
                            + (binding == null ? sel.using() : binding.provider()) + "' on step '" + step.name() + "'");
                }
            } else {
                String card = normalizeCardinality(step.cardinality());
                Optional<String> cmdId = Optional.of("cmd-" + stepId);
                instance = switch (card) {
                    case "ONE_TO_ONE" -> new CanonicalFunctionHostStep(
                        new CanonicalFunctionHostStep.Spec(
                            stepId, i, inputType, inputFp, outputType, outputFp,
                            catalogFingerprint, catalogue, functionHostUri, sharedSecret,
                            stepTimeout, cmdId).withDispatchIntentStore(stores.dispatchIntentStore),
                        allowLoopbackHttp);
                    case "ONE_TO_MANY" -> new CanonicalFunctionHostOneToManyStep(
                        new CanonicalFunctionHostOneToManyStep.Spec(
                            stepId, i, inputType, inputFp, outputType, outputFp,
                            catalogFingerprint, catalogue, functionHostUri, sharedSecret,
                            stepTimeout, stepTimeout, cmdId, stores.dispatchIntentStore,
                            4 * 1024 * 1024),
                        allowLoopbackHttp);
                    case "MANY_TO_ONE" -> new CanonicalFunctionHostManyToOneStep(
                        new CanonicalFunctionHostManyToOneStep.Spec(
                            stepId, i, inputType, inputFp, outputType, outputFp,
                            catalogFingerprint, catalogue, functionHostUri, sharedSecret,
                            stepTimeout, cmdId, stores.dispatchIntentStore,
                            4 * 1024 * 1024),
                        allowLoopbackHttp);
                    case "MANY_TO_MANY" -> new CanonicalFunctionHostManyToManyStep(
                        new CanonicalFunctionHostManyToManyStep.Spec(
                            stepId, i, inputType, inputFp, outputType, outputFp,
                            catalogFingerprint, catalogue, functionHostUri, sharedSecret,
                            stepTimeout, stepTimeout, cmdId, stores.dispatchIntentStore,
                            4 * 1024 * 1024),
                        allowLoopbackHttp);
                    default -> throw new IllegalArgumentException(
                        "Cardinality '" + card + "' is not supported by tpf dev (ADR-0092)");
                };
            }
            steps.add(instance);
            edges.add(Map.of(
                "stepClass", instance.getClass().getName(),
                "inputTypeId", inputType,
                "outputTypeId", outputType));
        }
    }

    public void drainQueue() {
        synchronized (queueLock) {
            int safety = 0;
            while (!workQueue.isEmpty() && safety++ < 50) {
                ExecutionWorkItem item = workQueue.poll();
                if (item == null) {
                    break;
                }
                PipelineTransitionWorker tcclWorker = new PipelineTransitionWorker() {
                    @Override
                    public Uni<TransitionResultEnvelope> executeTransition(TransitionCommandEnvelope command) {
                        ClassLoader previous = Thread.currentThread().getContextClassLoader();
                        Thread.currentThread().setContextClassLoader(orderClassLoader);
                        try {
                            return executionService.executeTransition(command);
                        } finally {
                            Thread.currentThread().setContextClassLoader(previous);
                        }
                    }
                    @Override public String providerName() { return executionService.providerName(); }
                };
                ClassLoader previous = Thread.currentThread().getContextClassLoader();
                Thread.currentThread().setContextClassLoader(orderClassLoader);
                try {
                    coordinator.processExecutionWorkItem(item, tcclWorker).await().atMost(runTimeout);
                } finally {
                    Thread.currentThread().setContextClassLoader(previous);
                }
            }
        }
    }

    private Map<String, Object> sweepAndDrain(long nowEpochMs) {
        synchronized (queueLock) {
            var result = coordinator.sweepOnce(nowEpochMs).await().atMost(runTimeout);
            drainQueue();
            return Map.of(
                "dueDispatched", result.dispatchedExecutionCount(),
                "timedOut", result.timedOutAwaitCount());
        }
    }

    public HttpServer startHttp(int port, long startupStartNanos, PrintWriter out) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        ExecutorService httpExec = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "tpf-dev-http");
            t.setDaemon(true);
            return t;
        });
        managedExecutors.add(httpExec);
        server.setExecutor(httpExec);
        server.createContext("/health", ex -> respond(ex, 200, Map.of(
            "status", "UP",
            "pid", ProcessHandle.current().pid(),
            "pipelineId", contract.pipelineId(),
            "contractVersion", contract.contractVersion(),
            "catalogFingerprint", catalogFingerprint,
            "replayEnabled", replayExporter.isPresent(),
            "stepTimeoutMs", stepTimeout.toMillis(),
            "runTimeoutMs", runTimeout.toMillis())));
        server.createContext("/runs", this::handleRuns);
        server.createContext("/awaits/complete", this::handleAwaitComplete);
        server.createContext("/sweep", this::handleSweep);
        server.start();
        this.httpServer = server;
        long startupMs = (System.nanoTime() - startupStartNanos) / 1_000_000L;
        out.println("READY " + server.getAddress().getPort() + " " + startupMs);
        out.flush();
        return server;
    }

    private void handleRuns(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            if ("POST".equals(ex.getRequestMethod()) && "/runs".equals(path)) {
                if (rejectUntrustedRequest(ex, true)) {
                    return;
                }
                JsonNode body = JSON.readTree(ex.getRequestBody().readAllBytes());
                String tenant = body.path("tenantId").asString("default");
                String key = body.path("executionKey").asString();
                String inputType = template.steps().getFirst().inputTypeName();
                byte[] canonicalBytes = JSON.writeValueAsBytes(body.path("payload"));
                TypedDurablePayload input = new TypedDurablePayload(
                    inputType,
                    definitionFingerprints.get(inputType),
                    catalogFingerprint,
                    JsonDurablePayloadCodec.ENCODING,
                    JsonDurablePayloadCodec.ENCODING_VERSION,
                    canonicalBytes);
                Map<String, Object> view;
                synchronized (queueLock) {
                    var accepted = coordinator.executePipelineAsync(input, tenant, key, false).await().atMost(runTimeout);
                    drainQueue();
                    view = executionView(tenant, accepted.executionId());
                }
                respond(ex, 200, view);
                return;
            }
            if ("GET".equals(ex.getRequestMethod()) && path.startsWith("/runs/")) {
                String[] parts = path.substring("/runs/".length()).split("/");
                if (parts.length == 2) {
                    respond(ex, 200, executionView(parts[0], parts[1]));
                    return;
                }
            }
            respond(ex, 404, Map.of("error", "not_found"));
        } catch (Exception e) {
            respond(ex, 500, Map.of("error", e.getClass().getSimpleName(), "message", String.valueOf(e.getMessage())));
        }
    }

    private void handleAwaitComplete(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                ex.getResponseHeaders().set("Allow", "POST");
                respond(ex, 405, Map.of("error", "method_not_allowed"));
                return;
            }
            if (rejectUntrustedRequest(ex, true)) {
                return;
            }
            JsonNode body = JSON.readTree(ex.getRequestBody().readAllBytes());
            String tenant = body.path("tenantId").asString("default");
            String interactionId = body.path("interactionId").asString("");
            String correlationId = body.path("correlationId").asString("");
            String completionId = body.path("completionId").asString("comp-" + System.nanoTime());

            Optional<AwaitInteractionRecord> found = !interactionId.isBlank()
                ? stores.interactionStore.get(tenant, interactionId).await().atMost(runTimeout)
                : (!correlationId.isBlank()
                    ? stores.interactionStore.findByCorrelation(tenant, correlationId).await().atMost(runTimeout)
                    : Optional.empty());
            AwaitInteractionRecord interaction = found.orElseThrow(() -> new IllegalArgumentException(
                !interactionId.isBlank()
                    ? "Unknown Await interactionId: " + interactionId
                    : "Unknown Await correlationId: " + correlationId));
            String resolvedInteractionId = interaction.interactionId();
            String resolvedCorrelationId = !correlationId.isBlank()
                ? correlationId
                : (interaction.correlationId() == null ? "" : interaction.correlationId());

            String outputType = awaitOutputTypes.getOrDefault(interaction.stepIndex(), interaction.outputType());
            TypedDurablePayload responsePayload = new TypedDurablePayload(
                outputType,
                definitionFingerprints.get(outputType),
                catalogFingerprint,
                JsonDurablePayloadCodec.ENCODING,
                JsonDurablePayloadCodec.ENCODING_VERSION,
                JSON.writeValueAsBytes(body.path("payload")));
            Map<String, Object> resp;
            synchronized (queueLock) {
                var result = coordinator.completeAwait(new AwaitCompletionCommand(
                    tenant, resolvedInteractionId, resolvedCorrelationId, completionId, responsePayload,
                    "local-dev-completer", System.currentTimeMillis())).await().atMost(runTimeout);
                drainQueue();
                resp = new LinkedHashMap<>(executionView(tenant, result.record().executionId()));
                resp.put("duplicate", result.duplicate());
            }
            respond(ex, 200, resp);
        } catch (Exception e) {
            respond(ex, 500, Map.of("error", e.getClass().getSimpleName(), "message", String.valueOf(e.getMessage())));
        }
    }

    private void handleSweep(HttpExchange ex) throws IOException {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                ex.getResponseHeaders().set("Allow", "POST");
                respond(ex, 405, Map.of("error", "method_not_allowed"));
                return;
            }
            if (rejectUntrustedRequest(ex, false)) {
                return;
            }
            byte[] raw = ex.getRequestBody().readAllBytes();
            JsonNode body = raw.length == 0 ? JSON.createObjectNode() : JSON.readTree(raw);
            long now = body.path("nowEpochMs").asLong(System.currentTimeMillis());
            respond(ex, 200, sweepAndDrain(now));
        } catch (Exception e) {
            respond(ex, 500, Map.of("error", e.getClass().getSimpleName(), "message", String.valueOf(e.getMessage())));
        }
    }

    private Map<String, Object> executionView(String tenantId, String executionId) throws IOException {
        ExecutionRecord<Object, Object> rec = stores.executionStore.getExecution(tenantId, executionId)
            .await().atMost(runTimeout).orElseThrow();
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("executionId", rec.executionId());
        view.put("tenantId", rec.tenantId());
        view.put("status", rec.status().name());
        view.put("version", rec.version());
        view.put("currentStepIndex", rec.currentStepIndex());
        view.put("attempt", rec.attempt());
        view.put("failedStepIndex", rec.failedStepIndex());
        rec.failedCommandId().ifPresent(v -> view.put("failedCommandId", v));
        if (rec.errorCode() != null) view.put("errorCode", rec.errorCode());
        if (rec.errorMessage() != null) view.put("errorMessage", rec.errorMessage());
        view.put("deadLetterCount", deadLetters.size());
        if (rec.awaitUnitId() != null) {
            List<AwaitInteractionRecord> ints = stores.interactionStore.findByUnit(tenantId, rec.awaitUnitId())
                .await().atMost(runTimeout);
            if (!ints.isEmpty()) {
                AwaitInteractionRecord first = ints.getFirst();
                view.put("interactionId", first.interactionId());
                view.put("correlationId", first.correlationId());
                Object reqPayload = first.requestPayload();
                Object decodedReq = reqPayload instanceof SerializedTransitionPayload s
                    ? coordinator.transitionPayloadCodec.decode(s)
                    : reqPayload;
                if (decodedReq instanceof TypedDurablePayload typedReq) {
                    view.put("awaitRequestPayload", JSON.readTree(typedReq.payload()));
                }
            }
        }
        if (rec.status() == ExecutionStatus.SUCCEEDED) {
            Object raw = coordinator.getExecutionResultPayload(tenantId, executionId).await().atMost(runTimeout);
            Object decoded = raw instanceof SerializedTransitionPayload s
                ? coordinator.transitionPayloadCodec.decode(s)
                : raw;
            if (decoded instanceof TypedDurablePayload typed) {
                view.put("resultTypeId", typed.canonicalTypeId());
                view.put("result", JSON.readTree(typed.payload()));
            }
        }
        return view;
    }

    private static HttpBindingSpec parseHttpBindingSpec(
        String bindingName,
        Map<String, Object> cfg,
        Map<String, String> connectorSecrets
    ) {
        String rawBaseUri = optionalString(cfg.get("baseUri"))
            .orElseThrow(() -> new IllegalArgumentException(
                "http.client binding '" + bindingName + "' requires config.baseUri"));
        URI baseUri = URI.create(rawBaseUri);
        String connectionRef = optionalString(cfg.get("connection")).orElse(bindingName);
        Optional<String> secretKey = optionalString(cfg.get("bearerTokenSecret"));
        Optional<String> bearerToken = secretKey
            .flatMap(k -> Optional.ofNullable(connectorSecrets.get(k)))
            .or(() -> optionalString(cfg.get("bearerToken")));
        Optional<String> authScheme = optionalString(cfg.get("authScheme"))
            .or(() -> bearerToken.isPresent() ? Optional.of("bearer") : Optional.empty());
        int maxRequestBytes = parsePositiveInt(cfg.get("maxRequestBytes"), 65536);
        int maxResponseBytes = parsePositiveInt(cfg.get("maxResponseBytes"), 65536);
        return new HttpBindingSpec(
            ConnectorBindingName.of(bindingName), connectionRef, baseUri,
            authScheme, bearerToken, maxRequestBytes, maxResponseBytes);
    }

    @SuppressWarnings("unchecked")
    private static DevHttpConnectorFactory.OperationSpec parseHttpOperationSpec(
        String operationId,
        ConnectorOperationKind kind,
        int majorVersion,
        String inputType,
        String outputType,
        Map<String, Object> bindingCfg,
        Optional<String> defaultAuthScheme
    ) {
        Map<String, Object> opCfg = Map.of();
        Object opsObj = bindingCfg.get("operations");
        if (opsObj instanceof Map<?, ?> opsMap && opsMap.get(operationId) instanceof Map<?, ?> found) {
            opCfg = (Map<String, Object>) found;
        }
        String defaultMethod = kind == ConnectorOperationKind.QUERY ? "GET" : "POST";
        String method = optionalString(opCfg.get("method")).orElse(defaultMethod);
        String path = optionalString(opCfg.get("path"))
            .orElse("/" + operationId.replace('.', '/'));
        List<String> queryParams = parseStringList(opCfg.get("queryParams"));
        List<String> headerParams = parseStringList(opCfg.get("headerParams"));
        Optional<String> idempotencyHeader = optionalString(opCfg.get("idempotencyHeader"));
        String successStatus = optionalString(opCfg.get("successStatus")).orElse("200");
        Optional<String> authScheme = optionalString(opCfg.get("authScheme")).or(() -> defaultAuthScheme);
        return new DevHttpConnectorFactory.OperationSpec(
            operationId, kind, majorVersion, inputType, outputType,
            method, path, queryParams, headerParams, idempotencyHeader, successStatus, authScheme);
    }

    private static boolean hasHttpIdempotencyHeader(Map<String, Object> bindingCfg, String operationId) {
        Object opsObj = bindingCfg.get("operations");
        if (opsObj instanceof Map<?, ?> opsMap && opsMap.get(operationId) instanceof Map<?, ?> opCfg) {
            return optionalString(opCfg.get("idempotencyHeader")).isPresent();
        }
        return false;
    }

    private static boolean isObjectIngestProvider(String provider) {
        return "object.ingest".equalsIgnoreCase(provider)
            || "filesystem.objects".equalsIgnoreCase(provider);
    }

    private static boolean isLlmQueryProvider(String provider) {
        return "llm.query".equalsIgnoreCase(provider);
    }

    private static boolean isEmbeddingQueryProvider(String provider) {
        return "embedding.query".equalsIgnoreCase(provider)
            || "embedding.query.ollama".equalsIgnoreCase(provider);
    }

    private static boolean isGraphQlProvider(String provider) {
        return "graphql".equalsIgnoreCase(provider)
            || "graphql.client".equalsIgnoreCase(provider)
            || "graphql.smallrye".equalsIgnoreCase(provider);
    }

    private static boolean isGmailQueryProvider(String provider) {
        return "google.gmail".equalsIgnoreCase(provider)
            || "gmail.query".equalsIgnoreCase(provider);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> operationConfigMap(Map<String, Object> bindingCfg, String operationId) {
        Object opsObj = bindingCfg.get("operations");
        if (opsObj instanceof Map<?, ?> opsMap && opsMap.get(operationId) instanceof Map<?, ?> found) {
            return (Map<String, Object>) found;
        }
        return Map.of();
    }

    private static Optional<String> resolveSecret(
        Map<String, Object> cfg,
        Map<String, String> connectorSecrets,
        String secretKeyField,
        String fallbackSecretKeyField,
        String literalField
    ) {
        return optionalString(cfg.get(secretKeyField))
            .or(() -> optionalString(cfg.get(fallbackSecretKeyField)))
            .flatMap(k -> Optional.ofNullable(connectorSecrets.get(k)))
            .or(() -> optionalString(cfg.get(literalField)));
    }

    private static LlmBindingSpec parseLlmBindingSpec(
        String bindingName,
        Map<String, Object> cfg,
        Map<String, String> connectorSecrets
    ) {
        DevLlmQueryConnector.Protocol protocol = DevLlmQueryConnector.Protocol.parse(
            optionalString(cfg.get("protocol")).orElse("openai"));
        String defaultUri = switch (protocol) {
            case OPENAI -> "https://api.openai.com/v1";
            case OLLAMA -> "http://127.0.0.1:11434";
            case ANTHROPIC -> "https://api.anthropic.com/v1";
        };
        URI baseUri = requireBaseUriWithoutQueryOrFragment(
            URI.create(optionalString(cfg.get("baseUri"))
                .or(() -> optionalString(cfg.get("endpointUri")))
                .orElse(defaultUri)),
            bindingName,
            "llm.query");
        String connectionRef = optionalString(cfg.get("connection")).orElse(bindingName);
        Optional<String> apiKey = resolveSecret(cfg, connectorSecrets, "apiKeySecret", "bearerTokenSecret", "apiKey")
            .or(() -> optionalString(cfg.get("bearerToken")));
        String defaultModel = optionalString(cfg.get("model")).orElse("");
        Duration requestTimeout = Duration.ofMillis(parsePositiveInt(cfg.get("timeoutMs"), 60_000));
        int maxResponseBytes = parsePositiveInt(cfg.get("maxResponseBytes"), 2 * 1024 * 1024);
        String anthropicVersion = optionalString(cfg.get("anthropicVersion"))
            .orElse(DevLlmQueryConnector.DEFAULT_ANTHROPIC_VERSION);
        return new LlmBindingSpec(
            ConnectorBindingName.of(bindingName), connectionRef, baseUri, protocol,
            apiKey, defaultModel, requestTimeout, maxResponseBytes, anthropicVersion);
    }

    private static DevLlmQueryConnector.OperationSpec parseLlmOperationSpec(
        String stepId,
        String operationId,
        int majorVersion,
        String inputType,
        String outputType,
        Map<String, Object> bindingCfg
    ) {
        Map<String, Object> opCfg = operationConfigMap(bindingCfg, operationId);
        Optional<String> model = optionalString(opCfg.get("model")).or(() -> optionalString(bindingCfg.get("model")));
        Optional<String> systemPrompt = optionalString(opCfg.get("systemPrompt"))
            .or(() -> optionalString(bindingCfg.get("systemPrompt")));
        Optional<String> promptField = optionalString(opCfg.get("promptField"))
            .or(() -> optionalString(bindingCfg.get("promptField")));
        Optional<String> promptPath = optionalString(opCfg.get("promptPath"))
            .or(() -> optionalString(bindingCfg.get("promptPath")));
        Object carryFieldsCfg = opCfg.get("carryFields");
        Map<String, String> carryFields = carryFieldsCfg != null
            ? parseCarryFields(carryFieldsCfg)
            : parseCarryFields(bindingCfg.get("carryFields"));
        Optional<Double> temperature = optionalDouble(opCfg.get("temperature"))
            .or(() -> optionalDouble(bindingCfg.get("temperature")));
        Optional<Integer> maxTokens = optionalPositiveInt(opCfg.get("maxTokens"))
            .or(() -> optionalPositiveInt(bindingCfg.get("maxTokens")));
        return new DevLlmQueryConnector.OperationSpec(
            stepId, operationId, majorVersion, inputType, outputType,
            model, systemPrompt, promptField, promptPath, carryFields, temperature, maxTokens);
    }

    private static Map<String, String> parseCarryFields(Object raw) {
        if (raw == null) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>();
        if (raw instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    String key = entry.getKey().toString().trim();
                    String path = entry.getValue().toString().trim();
                    if (!key.isEmpty() && !path.isEmpty()) {
                        out.put(key, path);
                    }
                }
            }
            return Map.copyOf(out);
        }
        if (raw instanceof List<?> list) {
            for (Object item : list) {
                if (item != null) {
                    String name = item.toString().trim();
                    if (!name.isEmpty()) {
                        out.put(name, name);
                    }
                }
            }
            return Map.copyOf(out);
        }
        throw new IllegalArgumentException("llm.query config.carryFields must be a map or list of field names");
    }

    private static EmbeddingBindingSpec parseEmbeddingBindingSpec(
        String bindingName,
        String provider,
        Map<String, Object> cfg,
        Map<String, String> connectorSecrets
    ) {
        String defaultProtocol = "embedding.query.ollama".equalsIgnoreCase(provider) ? "ollama" : "openai";
        DevEmbeddingQueryConnector.Protocol protocol = DevEmbeddingQueryConnector.Protocol.parse(
            optionalString(cfg.get("protocol")).orElse(defaultProtocol));
        String defaultUri = protocol == DevEmbeddingQueryConnector.Protocol.OLLAMA
            ? "http://127.0.0.1:11434"
            : "https://api.openai.com/v1";
        URI baseUri = requireBaseUriWithoutQueryOrFragment(
            URI.create(optionalString(cfg.get("baseUri"))
                .or(() -> optionalString(cfg.get("endpointUri")))
                .orElse(defaultUri)),
            bindingName,
            "embedding.query");
        String connectionRef = optionalString(cfg.get("connection")).orElse(bindingName);
        Optional<String> apiKey = resolveSecret(cfg, connectorSecrets, "apiKeySecret", "bearerTokenSecret", "apiKey")
            .or(() -> optionalString(cfg.get("bearerToken")));
        String defaultModel = optionalString(cfg.get("model")).orElse("");
        Duration requestTimeout = Duration.ofMillis(parsePositiveInt(cfg.get("timeoutMs"), 30_000));
        int maxResponseBytes = parsePositiveInt(cfg.get("maxResponseBytes"), 4 * 1024 * 1024);
        return new EmbeddingBindingSpec(
            ConnectorBindingName.of(bindingName), connectionRef, baseUri, protocol,
            apiKey, defaultModel, requestTimeout, maxResponseBytes);
    }

    private static DevEmbeddingQueryConnector.OperationSpec parseEmbeddingOperationSpec(
        String stepId,
        String operationId,
        int majorVersion,
        String inputType,
        String outputType,
        Map<String, Object> bindingCfg
    ) {
        Map<String, Object> opCfg = operationConfigMap(bindingCfg, operationId);
        Optional<String> model = optionalString(opCfg.get("model")).or(() -> optionalString(bindingCfg.get("model")));
        Optional<String> textField = optionalString(opCfg.get("textField"))
            .or(() -> optionalString(bindingCfg.get("textField")));
        Optional<Integer> dimensions = optionalPositiveInt(opCfg.get("dimensions"))
            .or(() -> optionalPositiveInt(bindingCfg.get("dimensions")));
        return new DevEmbeddingQueryConnector.OperationSpec(
            stepId, operationId, majorVersion, inputType, outputType, model, textField, dimensions);
    }

    private static GraphQlBindingSpec parseGraphQlBindingSpec(
        String bindingName,
        Map<String, Object> cfg,
        Map<String, String> connectorSecrets
    ) {
        String rawEndpoint = optionalString(cfg.get("endpointUri"))
            .or(() -> optionalString(cfg.get("baseUri")))
            .orElseThrow(() -> new IllegalArgumentException(
                "graphql binding '" + bindingName + "' requires config.endpointUri"));
        URI endpointUri = URI.create(rawEndpoint);
        String connectionRef = optionalString(cfg.get("connection")).orElse(bindingName);
        Optional<String> bearerToken = optionalString(cfg.get("bearerTokenSecret"))
            .flatMap(k -> Optional.ofNullable(connectorSecrets.get(k)))
            .or(() -> optionalString(cfg.get("bearerToken")));
        Optional<String> apiKeyHeader = optionalString(cfg.get("apiKeyHeader"));
        Optional<String> apiKey = optionalString(cfg.get("apiKeySecret"))
            .flatMap(k -> Optional.ofNullable(connectorSecrets.get(k)))
            .or(() -> optionalString(cfg.get("apiKey")));
        Duration requestTimeout = Duration.ofMillis(parsePositiveInt(cfg.get("timeoutMs"), 15_000));
        int maxResponseBytes = parsePositiveInt(cfg.get("maxResponseBytes"), 2 * 1024 * 1024);
        return new GraphQlBindingSpec(
            ConnectorBindingName.of(bindingName), connectionRef, endpointUri,
            bearerToken, apiKeyHeader, apiKey, requestTimeout, maxResponseBytes);
    }

    private static DevGraphQlConnector.OperationSpec parseGraphQlOperationSpec(
        String stepId,
        String operationId,
        ConnectorOperationKind kind,
        int majorVersion,
        String inputType,
        String outputType,
        Map<String, Object> bindingCfg
    ) {
        Map<String, Object> opCfg = operationConfigMap(bindingCfg, operationId);
        Optional<String> document = optionalString(opCfg.get("document"))
            .or(() -> optionalString(opCfg.get("query")))
            .or(() -> optionalString(bindingCfg.get("document")));
        Optional<String> operationName = optionalString(opCfg.get("operationName"));
        Optional<String> dataPath = optionalString(opCfg.get("dataPath"));
        Optional<String> idempotencyHeader = kind == ConnectorOperationKind.COMMAND
            ? optionalString(opCfg.get("idempotencyHeader"))
                .or(() -> optionalString(bindingCfg.get("idempotencyHeader")))
            : Optional.empty();
        return new DevGraphQlConnector.OperationSpec(
            stepId, operationId, kind, majorVersion, inputType, outputType,
            document, operationName, dataPath, idempotencyHeader);
    }

    private static boolean hasGraphQlIdempotencyHeader(Map<String, Object> bindingCfg, String operationId) {
        Map<String, Object> opCfg = operationConfigMap(bindingCfg, operationId);
        return optionalString(opCfg.get("idempotencyHeader"))
            .or(() -> optionalString(bindingCfg.get("idempotencyHeader")))
            .isPresent();
    }

    private static GmailBindingSpec parseGmailBindingSpec(
        String bindingName,
        Map<String, Object> cfg,
        Map<String, String> connectorSecrets
    ) {
        URI baseUri = requireBaseUriWithoutQueryOrFragment(
            URI.create(optionalString(cfg.get("baseUri"))
                .or(() -> optionalString(cfg.get("endpointUri")))
                .orElse(DevGmailQueryConnector.DEFAULT_BASE_URI.toString())),
            bindingName,
            "google.gmail");
        String connectionRef = optionalString(cfg.get("connection")).orElse(bindingName);
        String userId = optionalString(cfg.get("userId")).orElse(DevGmailQueryConnector.DEFAULT_USER_ID);
        Optional<String> bearerToken = resolveSecret(
            cfg, connectorSecrets, "bearerTokenSecret", "oauthTokenSecret", "bearerToken");
        Duration requestTimeout = Duration.ofMillis(parsePositiveInt(cfg.get("timeoutMs"), 15_000));
        int maxResponseBytes = parsePositiveInt(cfg.get("maxResponseBytes"), 4 * 1024 * 1024);
        return new GmailBindingSpec(
            ConnectorBindingName.of(bindingName), connectionRef, baseUri, userId,
            bearerToken, requestTimeout, maxResponseBytes);
    }

    private static DevGmailQueryConnector.OperationSpec parseGmailOperationSpec(
        String stepId,
        String operationId,
        int majorVersion,
        String inputType,
        String outputType,
        Map<String, Object> bindingCfg
    ) {
        Map<String, Object> opCfg = operationConfigMap(bindingCfg, operationId);
        Optional<Integer> defaultMaxResults = optionalPositiveInt(opCfg.get("maxResults"))
            .or(() -> optionalPositiveInt(bindingCfg.get("maxResults")));
        Optional<String> defaultFormat = optionalString(opCfg.get("format"))
            .or(() -> optionalString(bindingCfg.get("format")));
        return new DevGmailQueryConnector.OperationSpec(
            stepId, operationId, majorVersion, inputType, outputType, defaultMaxResults, defaultFormat);
    }

    private static URI requireBaseUriWithoutQueryOrFragment(URI uri, String bindingName, String provider) {
        if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException(
                provider + " binding '" + bindingName
                    + "' config.baseUri must not contain a query string or fragment: " + uri);
        }
        return uri;
    }

    private static Optional<Integer> optionalPositiveInt(Object raw) {
        if (raw == null) {
            return Optional.empty();
        }
        try {
            int parsed = Integer.parseInt(raw.toString().trim());
            return parsed > 0 ? Optional.of(parsed) : Optional.empty();
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    private static Optional<Double> optionalDouble(Object raw) {
        if (raw == null) {
            return Optional.empty();
        }
        try {
            double parsed = Double.parseDouble(raw.toString().trim());
            return Double.isFinite(parsed) ? Optional.of(parsed) : Optional.empty();
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    private static McpBindingSpec parseMcpBindingSpec(
        String bindingName,
        Map<String, Object> cfg,
        Map<String, String> connectorSecrets
    ) {
        String rawEndpoint = optionalString(cfg.get("endpointUri"))
            .or(() -> optionalString(cfg.get("baseUri")))
            .orElseThrow(() -> new IllegalArgumentException(
                "mcp.client binding '" + bindingName + "' requires config.endpointUri"));
        URI endpointUri = URI.create(rawEndpoint);
        String connectionRef = optionalString(cfg.get("connection")).orElse(bindingName);
        Optional<String> secretKey = optionalString(cfg.get("bearerTokenSecret"));
        Optional<String> bearerToken = secretKey
            .flatMap(k -> Optional.ofNullable(connectorSecrets.get(k)))
            .or(() -> optionalString(cfg.get("bearerToken")));
        int maxResponseBytes = parsePositiveInt(cfg.get("maxResponseBytes"), 1_048_576);
        return new McpBindingSpec(
            ConnectorBindingName.of(bindingName), connectionRef, endpointUri, bearerToken, maxResponseBytes);
    }

    @SuppressWarnings("unchecked")
    private static DevMcpConnector.OperationSpec parseMcpOperationSpec(
        String operationId,
        ConnectorOperationKind kind,
        int majorVersion,
        String inputType,
        String outputType,
        Map<String, Object> bindingCfg
    ) {
        final Map<String, Object> opCfg = bindingCfg.get("operations") instanceof Map<?, ?> opsMap
            && opsMap.get(operationId) instanceof Map<?, ?> found
            ? (Map<String, Object>) found
            : Map.of();
        String toolName = optionalString(opCfg.get("toolName"))
            .or(() -> optionalString(opCfg.get("tool")))
            .orElse(operationId);
        Optional<McpJsonSchema> inputSchema = Optional.empty();
        Object rawSchema = opCfg.get("inputSchema");
        if (rawSchema instanceof String schemaText && !schemaText.isBlank()) {
            inputSchema = Optional.of(new McpJsonSchema(schemaText));
        } else if (rawSchema instanceof Map<?, ?> schemaMap) {
            try {
                inputSchema = Optional.of(new McpJsonSchema(JSON.writeValueAsString(schemaMap)));
            } catch (tools.jackson.core.JacksonException e) {
                throw new IllegalArgumentException("Invalid mcp.client inputSchema for operation " + operationId, e);
            }
        }
        boolean providerIdempotencySupported = hasMcpProviderIdempotency(bindingCfg, operationId);
        return new DevMcpConnector.OperationSpec(
            operationId, kind, majorVersion, toolName, inputType, outputType, inputSchema,
            providerIdempotencySupported);
    }

    @SuppressWarnings("unchecked")
    private static boolean hasMcpProviderIdempotency(Map<String, Object> bindingCfg, String operationId) {
        if (bindingCfg == null) {
            return false;
        }
        Map<String, Object> opCfg = bindingCfg.get("operations") instanceof Map<?, ?> opsMap
            && opsMap.get(operationId) instanceof Map<?, ?> found
            ? (Map<String, Object>) found
            : Map.of();
        Object raw = opCfg.get("providerIdempotencySupported");
        return Boolean.TRUE.equals(raw) || "true".equalsIgnoreCase(String.valueOf(raw));
    }

    private static ObjectBindingSpec parseObjectBindingSpec(String bindingName, Map<String, Object> cfg) {
        String root = optionalString(cfg.get("root"))
            .orElseThrow(() -> new IllegalArgumentException(
                "object.ingest binding '" + bindingName + "' requires config.root"));
        long maxBytes = parsePositiveLong(cfg.get("maxBytes"), 4L * 1024L * 1024L);
        return new ObjectBindingSpec(ConnectorBindingName.of(bindingName), root, maxBytes);
    }

    private static long parsePositiveLong(Object raw, long defaultValue) {
        if (raw == null) {
            return defaultValue;
        }
        try {
            long parsed = Long.parseLong(raw.toString().trim());
            return parsed > 0 ? parsed : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static Optional<String> optionalString(Object raw) {
        if (raw == null) {
            return Optional.empty();
        }
        String text = raw.toString().trim();
        return text.isEmpty() ? Optional.empty() : Optional.of(text);
    }

    private static List<String> parseStringList(Object raw) {
        if (raw instanceof List<?> list) {
            return list.stream().filter(Objects::nonNull).map(Object::toString).toList();
        }
        return List.of();
    }

    private static int parsePositiveInt(Object raw, int defaultValue) {
        if (raw == null) {
            return defaultValue;
        }
        try {
            int parsed = Integer.parseInt(raw.toString().trim());
            return parsed > 0 ? parsed : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private boolean rejectUntrustedRequest(HttpExchange ex, boolean requireJsonContentType) throws IOException {
        String hostHeader = ex.getRequestHeaders().getFirst("Host");
        if (hostHeader != null && !hostHeader.isBlank() && !isLoopbackHostHeader(hostHeader)) {
            respond(ex, 403, Map.of("error", "forbidden_host", "message", "Untrusted Host header"));
            return true;
        }
        String origin = ex.getRequestHeaders().getFirst("Origin");
        if (origin != null && !origin.isBlank() && !isAllowedLoopbackOrigin(origin, ex.getLocalAddress().getPort())) {
            respond(ex, 403, Map.of("error", "forbidden_origin", "message", "Untrusted browser Origin header"));
            return true;
        }
        String secFetchSite = ex.getRequestHeaders().getFirst("Sec-Fetch-Site");
        if (secFetchSite != null && !secFetchSite.isBlank()) {
            String normalizedSite = secFetchSite.trim().toLowerCase(Locale.ROOT);
            if (!"same-origin".equals(normalizedSite) && !"none".equals(normalizedSite)) {
                respond(ex, 403, Map.of("error", "forbidden_origin", "message", "Cross-site browser request rejected"));
                return true;
            }
        }
        String contentType = ex.getRequestHeaders().getFirst("Content-Type");
        if (contentType != null && !contentType.isBlank()) {
            String mediaType = contentType.split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
            if (!"application/json".equals(mediaType)) {
                respond(ex, 415, Map.of("error", "unsupported_media_type", "message", "Expected application/json"));
                return true;
            }
        } else if (requireJsonContentType) {
            respond(ex, 415, Map.of("error", "unsupported_media_type", "message", "Content-Type: application/json is required"));
            return true;
        }
        return false;
    }

    private boolean isLoopbackHostHeader(String rawHost) {
        try {
            URI parsed = URI.create("http://" + rawHost.trim());
            String host = parsed.getHost();
            return isLoopbackHostName(host);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private boolean isAllowedLoopbackOrigin(String origin, int listenerPort) {
        try {
            URI parsed = URI.create(origin.trim());
            if (!"http".equalsIgnoreCase(parsed.getScheme())) {
                return false;
            }
            if (!isLoopbackHostName(parsed.getHost())) {
                return false;
            }
            int originPort = parsed.getPort() == -1 ? 80 : parsed.getPort();
            return listenerPort > 0 && originPort == listenerPort;
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static boolean isLoopbackHostName(String host) {
        if (host == null) {
            return false;
        }
        String normalized = host.toLowerCase(Locale.ROOT);
        return "127.0.0.1".equals(normalized) || "localhost".equals(normalized)
            || "::1".equals(normalized) || "[::1]".equals(normalized);
    }

    private static void respond(HttpExchange ex, int status, Object body) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(body);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static Map<String, PipelineYamlStep> indexYamlSteps(PipelineYamlConfig yamlConfig) {
        Map<String, PipelineYamlStep> byToken = new LinkedHashMap<>();
        for (PipelineYamlStep s : yamlConfig.steps()) {
            if (s != null && s.name() != null) {
                byToken.put(normalizeToken(s.name()), s);
            }
        }
        return byToken;
    }

    private static String normalizeToken(String raw) {
        return raw.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]", "");
    }

    private static String toKebabCase(String raw) {
        String spaced = raw.replaceAll("([a-z0-9])([A-Z])", "$1-$2")
            .replaceAll("[^a-zA-Z0-9]+", "-")
            .toLowerCase(Locale.ROOT);
        String trimmed = spaced.replaceAll("^-+|-+$", "");
        return trimmed.isEmpty() ? "step" : trimmed;
    }

    private static String normalizeCardinality(String raw) {
        if (raw == null || raw.isBlank()) {
            return "ONE_TO_ONE";
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "ONE_TO_ONE", "UNARY" -> "ONE_TO_ONE";
            case "ONE_TO_MANY", "EXPANSION" -> "ONE_TO_MANY";
            case "MANY_TO_ONE", "REDUCTION" -> "MANY_TO_ONE";
            case "MANY_TO_MANY", "BIDIRECTIONAL", "DUPLEX" -> "MANY_TO_MANY";
            default -> raw.trim().toUpperCase(Locale.ROOT);
        };
    }

    private record HttpBindingSpec(
        ConnectorBindingName bindingName,
        String connectionRef,
        URI baseUri,
        Optional<String> authScheme,
        Optional<String> bearerToken,
        int maxRequestBytes,
        int maxResponseBytes
    ) {
    }

    private record McpBindingSpec(
        ConnectorBindingName bindingName,
        String connectionRef,
        URI endpointUri,
        Optional<String> bearerToken,
        int maxResponseBytes
    ) {
    }

    private record LlmBindingSpec(
        ConnectorBindingName bindingName,
        String connectionRef,
        URI baseUri,
        DevLlmQueryConnector.Protocol protocol,
        Optional<String> apiKey,
        String defaultModel,
        Duration requestTimeout,
        int maxResponseBytes,
        String anthropicVersion
    ) {
    }

    private record EmbeddingBindingSpec(
        ConnectorBindingName bindingName,
        String connectionRef,
        URI baseUri,
        DevEmbeddingQueryConnector.Protocol protocol,
        Optional<String> apiKey,
        String defaultModel,
        Duration requestTimeout,
        int maxResponseBytes
    ) {
    }

    private record GraphQlBindingSpec(
        ConnectorBindingName bindingName,
        String connectionRef,
        URI endpointUri,
        Optional<String> bearerToken,
        Optional<String> apiKeyHeader,
        Optional<String> apiKey,
        Duration requestTimeout,
        int maxResponseBytes
    ) {
    }

    private record GmailBindingSpec(
        ConnectorBindingName bindingName,
        String connectionRef,
        URI baseUri,
        String userId,
        Optional<String> bearerToken,
        Duration requestTimeout,
        int maxResponseBytes
    ) {
    }

    private static Duration computeRunTimeout(
        PipelineTemplateConfig template,
        PipelineYamlConfig yamlConfig,
        Duration stepTimeout,
        Optional<Duration> requestedTimeout
    ) {
        Map<String, PipelineYamlStep> yamlByToken = indexYamlSteps(yamlConfig);
        long totalBudgetMs = 0L;
        for (PipelineTemplateStep step : template.steps()) {
            long stepBudgetMs = stepTimeout.toMillis();
            PipelineYamlStep ys = yamlByToken.get(normalizeToken(step.name()));
            if (ys != null && ys.operationSelection().isPresent()) {
                PipelineYamlConnectorBinding binding = yamlConfig.connectors().get(ys.operationSelection().orElseThrow().using());
                if (binding != null) {
                    long providerDefaultMs = defaultConnectorTimeoutMs(binding.provider());
                    stepBudgetMs = Math.max(stepBudgetMs, providerDefaultMs);
                    if (binding.config() != null) {
                        Optional<Integer> declaredMs = parsePositiveInt(binding.config().get("timeoutMs"));
                        if (declaredMs.isPresent()) {
                            stepBudgetMs = Math.max(stepBudgetMs, declaredMs.orElseThrow());
                        }
                    }
                }
            }
            totalBudgetMs = Math.addExact(totalBudgetMs, stepBudgetMs);
        }
        long effectiveMs = Math.max(DEFAULT_TIMEOUT.toMillis(), totalBudgetMs + 15_000L);
        if (requestedTimeout.isPresent()) {
            effectiveMs = Math.max(effectiveMs, requestedTimeout.orElseThrow().toMillis());
        }
        return Duration.ofMillis(effectiveMs);
    }

    private static long defaultConnectorTimeoutMs(String provider) {
        if (provider == null) {
            return 0L;
        }
        if (isLlmQueryProvider(provider)) {
            return 60_000L;
        }
        if ("mcp.client".equalsIgnoreCase(provider.trim())) {
            // Budget covers tool call + 404 session re-initialize + initialized notification + retry.
            return 60_000L;
        }
        if (isEmbeddingQueryProvider(provider) || isGraphQlProvider(provider) || isGmailQueryProvider(provider)) {
            return 30_000L;
        }
        return 0L;
    }

    private static Optional<Integer> parsePositiveInt(Object raw) {
        if (raw == null) {
            return Optional.empty();
        }
        try {
            int value = raw instanceof Number n ? n.intValue() : Integer.parseInt(raw.toString().trim());
            return value > 0 ? Optional.of(value) : Optional.empty();
        } catch (NumberFormatException ignored) {
            return Optional.empty();
        }
    }

    private record PolyglotBindingSpec(
        ConnectorBindingName bindingName,
        Optional<Integer> timeoutMs
    ) {
    }

    private record ObjectBindingSpec(
        ConnectorBindingName bindingName,
        String root,
        long maxBytes
    ) {
    }

    private record ConnectorSupportHolder(
        Optional<QueryStepSupport> querySupport,
        Optional<CommandStepSupport> commandSupport,
        Optional<ConnectorBindingRegistry> bindingRegistry,
        Optional<ConnectorRuntimeContext> runtimeContext
    ) {
    }

    private static final class LocalConnectorQueryStep extends ConfigurableStep
        implements StepOneToOne<TypedDurablePayload, TypedDurablePayload>, TelemetryStepIdentity {
        private final QueryStepSupport querySupport;
        private final QueryStepDescriptor descriptor;
        private final String outputType;
        private final String outputFingerprint;
        private final String catalogFingerprint;

        private LocalConnectorQueryStep(
            QueryStepSupport querySupport,
            QueryStepDescriptor descriptor,
            String outputType,
            String outputFingerprint,
            String catalogFingerprint
        ) {
            this.querySupport = querySupport;
            this.descriptor = descriptor;
            this.outputType = outputType;
            this.outputFingerprint = outputFingerprint;
            this.catalogFingerprint = catalogFingerprint;
        }

        @Override
        public String telemetryStepKey() {
            return TelemetryStepIdentity.polyglotKey(descriptor.stepId());
        }

        @Override
        public Uni<TypedDurablePayload> applyOneToOne(TypedDurablePayload input) {
            try {
                JsonNode node = JSON.readTree(input.payload());
                return querySupport.queryOneToOne(descriptor, node, JsonNode.class)
                    .map(outNode -> {
                        try {
                            return new TypedDurablePayload(
                                outputType, outputFingerprint, catalogFingerprint,
                                JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
                                JSON.writeValueAsBytes(outNode));
                        } catch (tools.jackson.core.JacksonException e) {
                            throw new IllegalStateException("Failed serializing query output", e);
                        }
                    });
            } catch (tools.jackson.core.JacksonException e) {
                return Uni.createFrom().failure(e);
            }
        }
    }

    private static final class LocalConnectorCommandStep extends ConfigurableStep
        implements StepOneToOne<TypedDurablePayload, TypedDurablePayload>, TelemetryStepIdentity {
        private final CommandStepSupport commandSupport;
        private final CommandDescriptor descriptor;
        private final String stepId;
        private final String outputType;
        private final String outputFingerprint;
        private final String catalogFingerprint;

        private LocalConnectorCommandStep(
            CommandStepSupport commandSupport,
            CommandDescriptor descriptor,
            String stepId,
            String outputType,
            String outputFingerprint,
            String catalogFingerprint
        ) {
            this.commandSupport = commandSupport;
            this.descriptor = descriptor;
            this.stepId = stepId;
            this.outputType = outputType;
            this.outputFingerprint = outputFingerprint;
            this.catalogFingerprint = catalogFingerprint;
        }

        @Override
        public String telemetryStepKey() {
            return TelemetryStepIdentity.polyglotKey(stepId);
        }

        @Override
        public Uni<TypedDurablePayload> applyOneToOne(TypedDurablePayload input) {
            try {
                JsonNode node = JSON.readTree(input.payload());
                String commandId = stepId + "-" + java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(input.payload())).substring(0, 16);
                return commandSupport.<JsonNode, JsonNode>execute(descriptor, (d, i) -> commandId, node)
                    .map(outNode -> {
                        try {
                            return new TypedDurablePayload(
                                outputType, outputFingerprint, catalogFingerprint,
                                JsonDurablePayloadCodec.ENCODING, JsonDurablePayloadCodec.ENCODING_VERSION,
                                JSON.writeValueAsBytes(outNode));
                        } catch (tools.jackson.core.JacksonException e) {
                            throw new IllegalStateException("Failed serializing command output", e);
                        }
                    });
            } catch (Exception e) {
                return Uni.createFrom().failure(e);
            }
        }
    }

    private static final class DurableCanonicalAwaitStep extends ConfigurableStep
        implements StepOneToOne<TypedDurablePayload, TypedDurablePayload>, TelemetryStepIdentity {
        private final AwaitUnitStore unitStore;
        private final AwaitInteractionStore interactionStore;
        private final int stepIndex;
        private final String stepId;
        private final String outputType;

        private DurableCanonicalAwaitStep(
            AwaitUnitStore unitStore,
            AwaitInteractionStore interactionStore,
            int stepIndex,
            String stepId,
            String outputType
        ) {
            this.unitStore = unitStore;
            this.interactionStore = interactionStore;
            this.stepIndex = stepIndex;
            this.stepId = stepId;
            this.outputType = outputType;
        }

        @Override
        public String telemetryStepKey() {
            return TelemetryStepIdentity.polyglotKey(stepId);
        }

        @Override
        public Uni<TypedDurablePayload> applyOneToOne(TypedDurablePayload input) {
            var ctx = AwaitExecutionContextHolder.get();
            if (ctx == null) {
                return Uni.createFrom().failure(new IllegalStateException("Missing AwaitExecutionContext"));
            }
            long now = System.currentTimeMillis();
            long deadlineMs = now + Duration.ofMinutes(10).toMillis();
            long ttlEpochS = (now / 1000L) + 3600L;
            String unitId = new AwaitUnitOccurrence(
                ctx.tenantId(), ctx.executionId(), ctx.identityScope(), stepId, stepIndex,
                ctx.awaitOccurrenceCause().orElseThrow()).unitId();
            String correlationId = "corr-" + ctx.executionId() + "-step" + stepIndex;
            return unitStore.createOrGet(new AwaitUnitCreateCommand(
                    ctx.tenantId(), unitId, ctx.executionId(), stepId, stepIndex, "ONE_TO_ONE",
                    now, ttlEpochS))
                .chain(() -> interactionStore.createOrGet(new AwaitCreateCommand(
                    ctx.tenantId(), ctx.executionId(), stepId, stepIndex,
                    outputType, outputType,
                    "causation-" + ctx.executionId(), "idem-" + ctx.executionId(), correlationId,
                    input, "reviewer", "approvals", "callback", unitId, null,
                    Map.of("transport", "callback"), now, deadlineMs, ttlEpochS, Optional.empty())))
                .chain(created -> unitStore.attachPrimaryInteraction(
                        ctx.tenantId(), unitId, created.record().interactionId(), now + 1L)
                    .chain(() -> unitStore.markDispatchComplete(ctx.tenantId(), unitId, 1, now + 2L))
                    .chain(() -> Uni.createFrom().failure(new AwaitSuspendedException(
                        ctx.tenantId(), ctx.executionId(), unitId, stepIndex))));
        }
    }

    private static final class DurableLocalAwaitCoordinator extends AwaitCoordinator {
        private final AwaitInteractionStore interactions;
        private final AwaitUnitStore units;

        private DurableLocalAwaitCoordinator(AwaitInteractionStore interactions, AwaitUnitStore units) {
            this.interactions = interactions;
            this.units = units;
        }

        @Override public Uni<Void> importSuspension(TransitionAwaitSuspension suspension) { return Uni.createFrom().voidItem(); }
        @Override public Uni<TransitionAwaitSuspension> suspensionSnapshot(AwaitSuspendedException s) {
            return Uni.createFrom().item(new TransitionAwaitSuspension(s.tenantId(), s.executionId(), s.unitId(), s.stepIndex()));
        }
        @Override public Uni<org.pipelineframework.awaitable.AwaitCompletionResult> complete(AwaitCompletionCommand cmd) {
            return interactions.complete(cmd);
        }
        @Override public Uni<AwaitUnitRecord> recordCompletion(AwaitInteractionRecord record, long nowEpochMs) {
            return units.markCompleted(record.tenantId(), record.unitId(), nowEpochMs)
                .map(u -> u.orElseThrow(() -> new IllegalStateException("Await unit OCC conflict")));
        }
        @Override public Uni<AwaitUnitRecord> getUnit(String tenantId, String unitId) {
            return units.get(tenantId, unitId)
                .map(u -> u.orElseThrow(() -> new IllegalStateException("Await unit not found")));
        }
        @Override public Uni<Object> loadResumePayload(String tenantId, String unitId) {
            return resumeInteraction(tenantId, unitId).map(AwaitInteractionRecord::responsePayload);
        }
        @Override public Uni<Object> loadResumeInput(String tenantId, String unitId) {
            return resumeInteraction(tenantId, unitId).map(AwaitInteractionRecord::responsePayload);
        }
        @Override public Uni<List<AwaitInteractionRecord>> findDueTimeoutConsequences(long now, int limit) {
            return interactions.findDueTimeoutConsequences(now, limit);
        }
        @Override public Uni<List<AwaitInteractionRecord>> findTimedOut(long now, int limit) {
            return interactions.findTimedOut(now, limit);
        }
        private Uni<AwaitInteractionRecord> resumeInteraction(String tenantId, String unitId) {
            return getUnit(tenantId, unitId)
                .chain(u -> interactions.get(tenantId, u.primaryInteractionId()))
                .map(r -> r.orElseThrow(() -> new IllegalStateException("Await interaction not found")));
        }
    }

    /**
     * Eagerly initializes MicroProfile Context Propagation's singleton provider on a single
     * synchronized path before {@code tpf dev} starts worker or HTTP threads.
     *
     * <p>{@code ContextManagerProvider.instance()} in MicroProfile Context Propagation 1.3 has a
     * non-synchronized check-then-CAS ServiceLoader loop that throws
     * {@code IllegalStateException("ContextManagerProvider already set")} when two threads race
     * on first access after process startup.</p>
     */
    public static synchronized void ensureContextManagerProviderInitialized() {
        try {
            org.eclipse.microprofile.context.spi.ContextManagerProvider.instance();
        } catch (IllegalStateException ignored) {
            // Provider is already initialized or absent from the classpath.
        }
    }

    private static final class DevConfigs {
        private DevConfigs() { }

        private static PipelineOrchestratorConfig orchestratorConfig(String pipelineId, int maxRetries, long leaseMs) {
            return new PipelineOrchestratorConfig() {
                @Override public OrchestratorMode mode() { return OrchestratorMode.QUEUE_ASYNC; }
                @Override public CoordinationHost coordinationHost() { return CoordinationHost.NATIVE; }
                @Override public boolean processLoopsDisabled() { return false; }
                @Override public String defaultTenant() { return "default"; }
                @Override public String pipelineId() { return pipelineId; }
                @Override public String releaseVersion() { return "dev-local"; }
                @Override public int executionTtlDays() { return 1; }
                @Override public long leaseMs() { return leaseMs; }
                @Override public int maxRetries() { return maxRetries; }
                @Override public Optional<Duration> maxCircuitDeferral() { return Optional.empty(); }
                @Override public Duration retryDelay() { return Duration.ofMillis(150); }
                @Override public double retryMultiplier() { return 1.0d; }
                @Override public Duration sweepInterval() { return Duration.ofSeconds(30); }
                @Override public int sweepLimit() { return 50; }
                @Override public OrchestratorIdempotencyPolicy idempotencyPolicy() { return OrchestratorIdempotencyPolicy.CLIENT_KEY_REQUIRED; }
                @Override public String stateProvider() { return ""; }
                @Override public String dispatcherProvider() { return ""; }
                @Override public String dlqProvider() { return ""; }
                @Override public Optional<String> queueUrl() { return Optional.empty(); }
                @Override public Optional<String> dlqUrl() { return Optional.empty(); }
                @Override public Optional<String> resumeTokenSecret() { return Optional.empty(); }
                @Override public DynamoConfig dynamo() { return null; }
                @Override public SqsConfig sqs() { return null; }
                @Override public TenancyConfig tenancy() { return null; }
                @Override public QuotaConfig quotas() { return null; }
                @Override public ControlPlaneConfig controlPlane() { return null; }
                @Override public AdminConfig admin() { return null; }
                @Override public ReleasesConfig releases() { return null; }
                @Override public WorkerConfig worker() { return WORKER_CONFIG; }
                @Override public boolean strictStartup() { return false; }
            };
        }

        private static final PipelineOrchestratorConfig.WorkerConfig WORKER_CONFIG =
            new PipelineOrchestratorConfig.WorkerConfig() {
                @Override public PipelineOrchestratorConfig.WorkerAwaitAuthorityConfig awaitAuthority() { return null; }
                @Override public String targetingMode() { return "local"; }
                @Override public Map<String, PipelineOrchestratorConfig.RegisteredRestTargetConfig> targets() { return Map.of(); }
                @Override public boolean allowLoopbackHttp() { return true; }
                @Override public TransitionWorkerExecutionMode executionMode() { return TransitionWorkerExecutionMode.SAME_THREAD; }
                @Override public int maxInFlight() { return 16; }
                @Override public Duration saturatedDelay() { return Duration.ofMillis(50); }
                @Override public List<String> allowedPayloadPrefixes() { return List.of(); }
                @Override public Optional<String> artifactId() { return Optional.empty(); }
                @Override public Optional<String> artifactDigest() { return Optional.empty(); }
                @Override public PipelineOrchestratorConfig.RestWorkerConfig rest() { return null; }
                @Override public PipelineOrchestratorConfig.GrpcWorkerConfig grpc() { return null; }
                @Override public PipelineOrchestratorConfig.SqsWorkerConfig sqs() { return null; }
                @Override public PipelineOrchestratorConfig.WorkerLifecycleConfig lifecycle() { return null; }
            };

        private static PipelineStepConfig stepConfig(Optional<Path> replayOutputPath) {
            Optional<String> replayFilePath = replayOutputPath.map(Path::toString);
            boolean replayActive = replayFilePath.isPresent();
            PipelineStepConfig.TelemetryConfig telemetryConfig = !replayActive ? null : new PipelineStepConfig.TelemetryConfig() {
                @Override public Boolean enabled() { return true; }
                @Override public Optional<String> itemInputType() { return Optional.empty(); }
                @Override public Optional<String> itemOutputType() { return Optional.empty(); }
                @Override public Optional<String> pipelineName() { return Optional.empty(); }
                @Override public PipelineStepConfig.TracingConfig tracing() {
                    return new PipelineStepConfig.TracingConfig() {
                        @Override public Boolean enabled() { return true; }
                        @Override public Boolean perItem() { return true; }
                        @Override public Boolean clientSpansForce() { return false; }
                        @Override public Optional<String> clientSpansAllowlist() { return Optional.empty(); }
                    };
                }
                @Override public PipelineStepConfig.MetricsConfig metrics() {
                    return () -> false;
                }
                @Override public PipelineStepConfig.ReplayConfig replay() {
                    return new PipelineStepConfig.ReplayConfig() {
                        @Override public Boolean enabled() { return true; }
                        @Override public String exporter() { return "file"; }
                        @Override public Optional<String> filePath() { return replayFilePath; }
                    };
                }
            };
            PipelineStepConfig.StepConfig defaultStepConfig = new PipelineStepConfig.StepConfig() {
                @Override public Integer retryLimit() { return 0; }
                @Override public Long retryWaitMs() { return 150L; }
                @Override public Boolean recoverOnFailure() { return false; }
                @Override public Long maxBackoff() { return 30_000L; }
                @Override public Boolean jitter() { return false; }
                @Override public Integer backpressureBufferCapacity() { return 128; }
                @Override public String backpressureStrategy() { return "BUFFER"; }
            };
            return new PipelineStepConfig() {
                @Override public StepConfig defaults() { return defaultStepConfig; }
                @Override public ParallelismPolicy parallelism() { return ParallelismPolicy.SEQUENTIAL; }
                @Override public Integer maxConcurrency() { return 1; }
                @Override public Integer maxRecursiveDepth() { return 64; }
                @Override public AwaitAdmissionConfig awaitAdmission() { return null; }
                @Override public CallbackConfig callback() { return () -> true; }
                @Override public HealthConfig health() {
                    return new HealthConfig() {
                        @Override public Boolean enabled() { return false; }
                        @Override public Duration startupTimeout() { return Duration.ofSeconds(5); }
                        @Override public String restPath() { return "/q/health"; }
                    };
                }
                @Override public CacheConfig cache() {
                    return new CacheConfig() {
                        @Override public Optional<String> provider() { return Optional.empty(); }
                        @Override public String policy() { return "prefer-cache"; }
                        @Override public Optional<Duration> ttl() { return Optional.empty(); }
                        @Override public CaffeineConfig caffeine() { return null; }
                        @Override public RedisConfig redis() { return null; }
                    };
                }
                @Override public TelemetryConfig telemetry() { return telemetryConfig; }
                @Override public KillSwitchConfig killSwitch() {
                    return () -> new RetryAmplificationGuardConfig() {
                        @Override public Boolean enabled() { return false; }
                        @Override public Duration window() { return Duration.ofSeconds(30); }
                        @Override public Double inflightSlopeThreshold() { return 10.0d; }
                        @Override public org.pipelineframework.telemetry.RetryAmplificationGuardMode mode() {
                            return org.pipelineframework.telemetry.RetryAmplificationGuardMode.FAIL_FAST;
                        }
                        @Override public Integer sustainSamples() { return 3; }
                    };
                }
                @Override public Map<String, StepConfig> step() { return Map.of(); }
                @Override public Map<String, ModuleConfig> module() { return Map.of(); }
                @Override public ClientConfig client() { return null; }
            };
        }
    }
}
