package org.pipelineframework.cli;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.stream.StreamSupport;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.polyglot.PolyglotConnectorProvider;
import org.pipelineframework.orchestrator.release.PipelineContractDescriptor;
import org.pipelineframework.orchestrator.release.PipelineReleaseDeployment;
import org.pipelineframework.orchestrator.release.PipelineReleaseDescriptor;

class NativeReachabilityMetadataTest {
    @Test
    void registersCanonicalConstructorsForTheReleaseClosure() throws Exception {
        var metadata = metadata();
        for (var record : List.of(PipelineContractDescriptor.class, PipelineReleaseDescriptor.class,
            PipelineReleaseDeployment.class, PipelineReleaseDeployment.Entry.class,
            PipelineReleaseDeployment.Binding.class, PipelineReleaseDeployment.Check.class)) {
            // PipelineContractDescriptor is constructor-only input metadata.
            assertRecordRegistration(metadata, record, record != PipelineContractDescriptor.class);
        }
    }

    @Test
    void registersPolyglotConnectorConfigurationRecords() throws Exception {
        var metadata = metadata();
        assertRecordRegistration(metadata, PolyglotConnectorProvider.ProviderConfig.class, true);
        assertRecordRegistration(metadata, PolyglotConnectorProvider.OperationConfig.class, true);
    }

    private static void assertRecordRegistration(JsonNode metadata, Class<? extends Record> record, boolean accessors) {
        var methods = registration(metadata, record.getName()).path("methods");
        var constructors = StreamSupport.stream(methods.spliterator(), false)
            .filter(method -> "<init>".equals(method.path("name").asString()))
            .map(method -> StreamSupport.stream(method.path("parameterTypes").spliterator(), false)
                .map(JsonNode::asText).toList())
            .toList();
        var signature = Arrays.stream(record.getRecordComponents())
            .map(component -> component.getType().getName()).toList();
        assertTrue(constructors.contains(signature),
            () -> "Native metadata must register the canonical constructor of " + record.getName() + ": " + signature);
        if (!accessors) {
            return;
        }
        for (var component : record.getRecordComponents()) {
            assertTrue(StreamSupport.stream(methods.spliterator(), false)
                .anyMatch(method -> component.getAccessor().getName().equals(method.path("name").asString())
                    && method.path("parameterTypes").isArray() && method.path("parameterTypes").isEmpty()),
                () -> "Native metadata must register accessor " + record.getName() + "." + component.getName() + "()");
        }
    }

    @Test
    void registersTheReleaseMixinThatOmitsAbsentDeploymentFromSchemaOne() throws Exception {
        var mixin = registration(metadata(), "org.pipelineframework.config.pipeline.PipelineJson$PipelineReleaseDescriptorMixin");
        assertTrue(StreamSupport.stream(mixin.path("methods").spliterator(), false)
            .anyMatch(method -> "deployment".equals(method.path("name").asString())
                && method.path("parameterTypes").isArray() && method.path("parameterTypes").isEmpty()));
    }

    @Test
    void registersPolyglotGenerateAndDevSubcommandsAndCanonicalPayloadClosure() throws Exception {
        var metadata = metadata();
        for (String type : List.of(
            "org.pipelineframework.cli.ArtifactCommand",
            "org.pipelineframework.cli.ArtifactUploadCommand",
            "org.pipelineframework.cli.GenerateCommand",
            "org.pipelineframework.cli.DevCommand",
            "org.pipelineframework.connector.mcp.DevMcpConnector$Config",
            "org.pipelineframework.connector.mcp.DevMcpConnector$OperationConfig",
            "org.pipelineframework.connector.objectingest.DevObjectIngestConnector$Config",
            "org.pipelineframework.connector.objectingest.DevObjectIngestConnector$OperationConfig",
            "org.pipelineframework.connector.llm.DevLlmQueryConnector$Config",
            "org.pipelineframework.connector.embedding.DevEmbeddingQueryConnector$Config",
            "org.pipelineframework.connector.graphql.DevGraphQlConnector$Config",
            "org.pipelineframework.connector.graphql.DevGraphQlConnector$OperationConfig",
            "org.pipelineframework.connector.gmail.DevGmailQueryConnector$Config",
            "org.pipelineframework.orchestrator.TypedDurablePayload",
            "org.pipelineframework.orchestrator.SerializedTransitionPayload",
            "org.pipelineframework.orchestrator.ExecutionInputSnapshot",
            "org.pipelineframework.telemetry.PipelineReplayDocument",
            "org.pipelineframework.telemetry.PipelineReplayTopology",
            "org.pipelineframework.telemetry.PipelineReplayTopology$Step",
            "org.pipelineframework.telemetry.PipelineReplayTopology$Transition",
            "org.pipelineframework.telemetry.PipelineReplayRunParameters",
            "org.pipelineframework.telemetry.PipelineReplayParameterSection",
            "org.pipelineframework.telemetry.PipelineReplayParameterEntry",
            "org.pipelineframework.telemetry.PipelineExecutionEvent"
        )) {
            assertNotNull(registration(metadata, type));
        }
        assertTrue(StreamSupport.stream(registration(metadata, "org.pipelineframework.cli.DevCommand").path("fields").spliterator(), false)
            .anyMatch(field -> "replayDir".equals(field.path("name").asString())),
            "Native metadata must register DevCommand.replayDir");
        assertTrue(StreamSupport.stream(registration(metadata, "org.pipelineframework.cli.DevCommand").path("fields").spliterator(), false)
            .anyMatch(field -> "timeout".equals(field.path("name").asString())),
            "Native metadata must register DevCommand.timeout");
        var remoteConfig = org.pipelineframework.deployment.target.remote.RemoteHttpTargetConfiguration.class;
        var constructors = StreamSupport.stream(registration(metadata, remoteConfig.getName()).path("methods").spliterator(), false)
            .filter(method -> "<init>".equals(method.path("name").asString()))
            .map(method -> StreamSupport.stream(method.path("parameterTypes").spliterator(), false)
                .map(JsonNode::asText).toList())
            .toList();
        var signature = Arrays.stream(remoteConfig.getRecordComponents())
            .map(component -> component.getType().getName()).toList();
        assertTrue(constructors.contains(signature),
            () -> "Native metadata must register canonical constructor of RemoteHttpTargetConfiguration: " + signature);
        for (String field : List.of(
            "artifacts", "worker", "releaseVersion", "artifactId", "entryId", "entryClass", "contract", "writeRelease"
        )) {
            assertTrue(StreamSupport.stream(registration(metadata, "org.pipelineframework.cli.DeployCommand").path("fields").spliterator(), false)
                .anyMatch(entry -> field.equals(entry.path("name").asString())),
                "Native metadata must register DeployCommand." + field);
        }
    }

    private static JsonNode metadata() throws Exception {
        String resource = "META-INF/native-image/org.pipelineframework/tpf-cli/reachability-metadata.json";
        try (var input = NativeReachabilityMetadataTest.class.getClassLoader().getResourceAsStream(resource)) {
            assertNotNull(input, "Native reachability metadata must be packaged with the CLI");
            return tools.jackson.databind.json.JsonMapper.builder().build().readTree(input);
        }
    }

    private static JsonNode registration(JsonNode metadata, String type) {
        return StreamSupport.stream(metadata.path("reflection").spliterator(), false)
            .filter(entry -> type.equals(entry.path("type").asString()))
            .findFirst().orElseThrow(() -> new AssertionError("Missing native metadata for " + type));
    }
}
