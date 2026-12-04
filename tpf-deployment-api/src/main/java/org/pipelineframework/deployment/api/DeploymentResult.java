package org.pipelineframework.deployment.api;

public record DeploymentResult(
    String deploymentId,
    DeploymentStatus status,
    StageState registration,
    StageState physicalDeployment,
    StageState runtimeVerification,
    StageState activation,
    String message,
    String applicationId,
    String executionApiUrl,
    String consoleExecutionUrl
) {
    public DeploymentResult(
        String deploymentId,
        DeploymentStatus status,
        StageState registration,
        StageState physicalDeployment,
        StageState runtimeVerification,
        StageState activation,
        String message
    ) {
        this(
            deploymentId,
            status,
            registration,
            physicalDeployment,
            runtimeVerification,
            activation,
            message,
            "",
            "",
            "");
    }

    public DeploymentResult {
        deploymentId = deploymentId == null ? "" : deploymentId;
        message = message == null ? "" : message;
        applicationId = applicationId == null ? "" : applicationId;
        executionApiUrl = executionApiUrl == null ? "" : executionApiUrl;
        consoleExecutionUrl = consoleExecutionUrl == null ? "" : consoleExecutionUrl;
        if (status == null || registration == null || physicalDeployment == null
            || runtimeVerification == null || activation == null) {
            throw new IllegalArgumentException("Deployment result states are required");
        }
    }
}
