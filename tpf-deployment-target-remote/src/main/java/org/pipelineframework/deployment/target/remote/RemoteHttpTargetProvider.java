package org.pipelineframework.deployment.target.remote;

import org.pipelineframework.deployment.api.DeploymentServices;
import org.pipelineframework.deployment.api.DeploymentTarget;
import org.pipelineframework.deployment.api.DeploymentTargetProvider;

public final class RemoteHttpTargetProvider implements DeploymentTargetProvider<RemoteHttpTargetConfiguration> {
    public static final String TARGET_TYPE = "remote-http";

    @Override
    public String type() {
        return TARGET_TYPE;
    }

    @Override
    public Class<RemoteHttpTargetConfiguration> configurationType() {
        return RemoteHttpTargetConfiguration.class;
    }

    @Override
    public DeploymentTarget create(RemoteHttpTargetConfiguration configuration, DeploymentServices services) {
        return new RemoteHttpTarget(configuration, services);
    }
}
