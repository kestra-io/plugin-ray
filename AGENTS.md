# Kestra Ray Plugin

## What

- Provides plugin components under `io.kestra.plugin.ray.job` (Ray Jobs REST API) and `io.kestra.plugin.ray.kuberay` (KubeRay `RayJob`).
- Tasks: `job.Submit`, `job.Get`, `job.Stop`, `kuberay.RayJob`.

## Why

- Calling `ray job submit` from a script task does not reattach to a running Ray job after a Worker restart, does not stop it on kill or timeout, and has no structured outputs.
- These tasks name the Ray job (or `RayJob`) after the task run to reattach, stop or delete it on `kill()`, and expose submission ID, status and dashboard URL.

## How

### Architecture

Single-module plugin. Source packages under `io.kestra.plugin.ray`:

- `RayTasks` (`nextName` used by `RayJob`, `pollFrequency`) and `JobStatus` are shared by both packages. Transient-error polling lives in `AbstractRayJob`.
- `job`: `AbstractRayJob` (address, token, HTTP client helpers, 404 lookup), `JobDetails` (Ray job JSON), `Submit`, `Get`, `Stop`. Uses the Kestra core HTTP client, no Ray SDK.
- `kuberay`: `RayJob`, built on the fabric8 client and the `Connection` model of `plugin-kubernetes-lib`.

Infrastructure dependencies (`docker-compose-ci.yml`, started by `.github/setup-unit.sh`):

- `ray-head`: Ray head node with the dashboard on port 8265, used by the `job` tests. The `kuberay` tests use the fabric8 mock server.

### Key Plugin Classes

- `io.kestra.plugin.ray.job.Submit`
- `io.kestra.plugin.ray.job.Get`
- `io.kestra.plugin.ray.job.Stop`
- `io.kestra.plugin.ray.kuberay.RayJob`

### Project Structure

```
plugin-ray/
├── src/main/java/io/kestra/plugin/ray/{job,kuberay}/
├── src/test/java/io/kestra/plugin/ray/{job,kuberay}/
├── docker-compose-ci.yml
├── build.gradle
└── README.md
```

## Local rules

- Base the wording on the implemented packages and classes, not on template README text.
- The job name is `kestra-<taskRunId>`, and the Ray job metadata (`kestra_task_run_id`) or the RayJob label (`kestra.io/taskrun-id`) carries the task run. `FAILED` and `STOPPED` jobs are never reused so a Kestra retry reruns. `taskrun.attemptsCount` cannot be used: a Worker resubmission increments it like a retry.
- `Submit` probes `kestra-<taskRunId>`, `kestra-<taskRunId>-1`, ... until the first 404, reuses a non-terminal or `SUCCEEDED` job, and otherwise submits under the first free name.
- `RayJob` lists by the `kestra.io/taskrun-id` label (keeps working when the TTL deletes an older job), reattaches to a non-terminal one, else collects a `SUCCEEDED` one, else creates `base` or `base-<highest suffix + 1>` through `RayTasks.nextName`.
- `kill()` stops or deletes the job, `stop()` is not overridden so a graceful Worker shutdown leaves the job for reattachment.

## References

- https://kestra.io/docs/plugin-developer-guide
- https://kestra.io/docs/plugin-developer-guide/contribution-guidelines
