# The Pipeline Framework CLI

`tpf` verifies and deploys an existing `pipeline-release.json`. Install it once, then run it directly from your
application directory. Native downloads need neither Java nor Docker.

## Install

Supported hosts are macOS Apple Silicon and Ubuntu 24.04 Linux x64/ARM64 or a compatible glibc system.
Check [available downloads](https://github.com/The-Pipeline-Framework/pipelineframework-cli/releases) before installing.

For a published stable release, use Homebrew:

```sh
brew install The-Pipeline-Framework/tap/tpf
tpf --version
```

For a development snapshot (nightly unstable channel), install the separate `tpf-nightly` Homebrew formula
(which conflicts with stable `tpf` and tracks the [`latest` prerelease](https://github.com/The-Pipeline-Framework/pipelineframework-cli/releases/tag/latest)):

```sh
brew install The-Pipeline-Framework/tap/tpf-nightly
tpf --version
```

Or download your platform's checksummed ZIP directly from the
[`latest` prerelease](https://github.com/The-Pipeline-Framework/pipelineframework-cli/releases/tag/latest).
Snapshots retain a version such as `27.1.1-SNAPSHOT`. The nightly channel is separate from stable releases and does
not update the stable `tpf` Homebrew formula.

Follow [Install the TPF CLI](https://pipelineframework.org/deploy/cli-installation) for archive installation,
upgrades, platform limits and the secondary Docker/Podman option. macOS archives are initially unsigned.

## First use

```sh
cd /path/to/your/application
tpf --help
tpf release verify --help
tpf release verify --release target/pipeline-release.json
```

To prepare a local release for a pipeline with `PIPELINE_RUNTIME` placement
and separate Lambda ingress and worker ZIPs, package the application first and run:

```sh
tpf release prepare --release-version 0.1.0-SNAPSHOT \
  --contract app/target/classes/META-INF/pipeline/pipeline-contract.json \
  --ingress function-http/target/function.zip \
  --worker function-worker/target/function.zip
```

TPF derives step and capability associations for the worker from the compiled
contract and packages the compiler metadata alongside the descriptor. This
command emits local file references and performs no upload or deployment.


Without `--release`, the CLI discovers `pipeline-release.json` or `target/pipeline-release.json` in the current
directory. If both exist, select one explicitly. Native installation reads your host files directly; no mounts are needed.

Maven produces the descriptor during `verify`; optional standard `mvn deploy` publishes its Maven artefacts.
Preserve the descriptor for later CLI verification and deployment. See
[Maven Release production](https://pipelineframework.org/deploy/release-descriptors) for plugin configuration.

## Deploy

Configure a named environment in `tpf-deploy.yaml`, then run `tpf deploy <environment>` with a preserved descriptor
or `tpf deploy <environment> --worker target/function.zip` for a managed remote HTTP target.
Remote commands target any control plane implementing the open
[TPF Remote Deployment Protocol](api/remote-deployment-v1.openapi.yaml) with an Application, Environment, and
authorised credentials. Human users sign in explicitly; CI uses service credentials without interactive login.

- [Configure verification and deployment](https://pipelineframework.org/deploy/deployment-cli)
- [Human remote authentication](https://pipelineframework.org/deploy/deployment-cli#human-remote-deployment)
- [CI remote authentication](https://pipelineframework.org/deploy/deployment-cli#ci-remote-deployment)

For source builds, validation and publication procedures, see [Contributing](CONTRIBUTING.md).

## Embedded Release verification

`org.pipelineframework:pipelineframework-release-resolver` is the build-tool-neutral verification
library used by the CLI and runtime consumers. Its bytecode targets Java 21 so a
Java 21 Coordinator can use the same descriptor and artifact validation. This
does not lower the Java 25 source-build baseline of the CLI or its other modules.
