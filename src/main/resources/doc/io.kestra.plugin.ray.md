# How to use the Ray plugin

Submit and monitor [Ray](https://docs.ray.io) jobs from Kestra, on an existing cluster through the Ray Jobs REST API or on an ephemeral cluster through KubeRay `RayJob` resources.

## Authentication

- `io.kestra.plugin.ray.job.*`: `address` is the Ray dashboard URL (for example `http://ray-head:8265`). `token` is optional and sent as a `Bearer` header, store it as a [secret](https://kestra.io/docs/concepts/secret). `options` sets HTTP timeouts, proxy and SSL.
- `io.kestra.plugin.ray.kuberay.RayJob`: uses the shared Kubernetes `connection` (`masterUrl`, `oauthToken`, certificates). Without it, the client uses the in-cluster or kubeconfig credentials. Both can be set once with [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults).

## Tasks

### Ray Jobs API

- `job.Submit`: required `address`, `entrypoint`. Optional `runtimeEnv`, `entrypointNumCpus`, `entrypointNumGpus`, `entrypointResources`, `metadata`, `wait` (default `true`), `pollFrequency` (default 5s), `namespaceFiles`, `inputFiles`. Outputs `submissionId`, `status`, `startTime`, `endTime`, `dashboardUrl` and the values the job prints as `::{"outputs": {...}}::`.
- `job.Get`: required `address`, `submissionId`. Returns the status, message and metadata.
- `job.Stop`: required `address`, `submissionId`. Returns whether the job was stopped.

### KubeRay

- `kuberay.RayJob`: required `namespace`, `entrypoint`, `rayClusterSpec`. Optional `connection`, `runtimeEnv`, `shutdownAfterJobFinishes` (default `true`), `ttlSecondsAfterFinished`, `pollFrequency`. Requires the KubeRay operator.

## Behavior to know

- The Ray job (or `RayJob`) is named from the task run and tagged with it (job metadata or resource label), so a restarted Kestra Worker reattaches to a running one, or collects one that succeeded, instead of submitting a second one. A job that ended `FAILED` or `STOPPED` is never reused: a retry creates a new one named `kestra-<taskRunId>-1`, `-2`, and so on.
- Killing the execution or hitting the task `timeout` stops the Ray job (or deletes the `RayJob`). A graceful Worker shutdown does not.
- `job.Submit` uploads `namespaceFiles` and `inputFiles` as the job working directory (a zip stored in the Ray cluster as `_ray_pkg_<hash>.zip`) and overrides `runtimeEnv.working_dir`.
- A task that reattaches emits the job logs again from the start.
- Ray returns the whole job log on every poll, so log lines appear with a delay of up to `pollFrequency`.
