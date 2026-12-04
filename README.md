# slo_omni

APISIX accepts tasks on 127.0.0.1:9080 and overwrites X-SLO-Ingress-Ms with the gateway request start time. The Python scheduler stores accepted tasks in Redis (named volume, AOF and fsync always). The deployment is single tenant on a trusted local network. Media belong in object storage. Submit references in input_refs.

Run docker compose up -d --build, then python3 scripts/smoke.py. Configure image mirrors in .env when needed. To stop without deleting tasks use docker compose down. /healthz at the gateway checks gateway liveness. The scheduler healthcheck pings Redis.

## Task API

POST /v1/tasks accepts task_type, optional model, priority (high/normal/low), slo_ms, parameters (width, height, num_frames, steps, prompt) and input_refs. Example:
```sh
curl -i http://127.0.0.1:9080/v1/tasks -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' -d '{"task_type":"T2I","slo_ms":60000,"parameters":{"width":1024,"height":1024,"steps":9}}'
```
202 means persisted and queued. Replaying the same key and payload returns 200 and the same task. Changed payload with the same key returns 409. GET /v1/tasks/{id} reads status. DELETE cancels queued work, returns 409 for a running job. Terminal records and dedup keys are retained for 24 hours. Policy failures return 422, a full pool returns 429, and Redis errors return 503.

## Policy

Edit scheduler/profiles.json and rebuild after calibrating on the actual model version, GPU layout and batch size. The T2I entry uses a rounded warm runtime reference. Video workflows have placeholder model aliases, resource estimates and dedicated logical pools. No audio-inclusive benchmark is available. The estimator scales up for larger spatial/temporal volumes, extra steps and reference inputs. Outside the supported volume range (1/16 to 8 times the reference) submission fails. Memory estimates are group totals. Current estimates support classification, not a GPU fit guarantee.

Deadline = trusted ingress + budget. Latest start = deadline - estimated runtime - max(100 ms, 10% runtime). Negative slack is rejected at submission. Queued tasks that pass latest start become expired under the current fixed execution profile. Urgent slack is at most 25% of runtime, normal at most 100%, otherwise relaxed. Redis sorted sets hold task IDs by latest start; a due-time index drives migration. Each execution pool accepts at most POOL_LIMIT active tasks (queued and running). SERVICE_CLASS_CAP limits the highest class for this local tenant (default standard).

## Worker contract (Compose network only)

POST /internal/claim with execution_pool and optional lease_ms (1000 to 600000) returns the payload, task_id and lease_token. Empty pools return 404. Retry 409 retry_claim. Classes share service by normalized estimated runtime with weights 4:2:1. Inside a class the highest urgency bucket is served first, ordered by latest start. Each claim atomically removes the task from its bucket. Renew before expiry via POST /internal/tasks/{id}/renew with lease_token and lease_ms. Finish via POST /internal/tasks/{id}/complete with lease_token and state completed or failed. An expired lease requeues feasible work or marks it expired. Workers must tolerate redelivery and fence result writes by attempt/token. No GPU worker is launched by this stack.

The gateway exposes only public task routes and forwards X-Request-Id. No authentication, multi-tenant isolation, HA, or end-to-end GPU deadline guarantee is configured. Replacing a bind-mounted route file may require docker compose up -d --force-recreate apisix.


## llm-d dispatch

Start the project from this directory with
`docker compose -f compose.yaml -f compose.routing.yaml up -d --build`.
APISIX accepts POST /v1/tasks. SLO classifies and queues the task. A dispatcher
claims work, renews its lease while executing, forwards the original generation
parameters and model through an internal Envoy listener, and records the final
result under the same lease token. GET /v1/tasks/{id} returns routing_result
(executor and outputs, or an error). The original task ID is the backend
idempotency key; executors must deduplicate retries and fence writes by attempt.
The dispatcher does not expose an HTTP listener.

The project has a private Envoy and the llm-d v1.0.0 Endpoint Picker in
file-discovery mode. The EPP scores available replicas using the queue scorer.
An executing replica must implement POST /v1/slo/execute, accept streamed HTTP
request bodies, and return 200 JSON containing task_id, executor and a nonempty
outputs array of small media references after completion. A model server with a
different API needs an executor adapter. Serve /metrics for the EPP's queue
metrics scraper. Disk-based registration is trusted operator configuration.

routing/routes.json maps execution pools to router URLs; restart dispatcher
after editing that map. routing/epp/endpoints.yaml uses the JSON subset of YAML
so both the EPP and dispatcher can read the same inventory. Replace it atomically
in its mounted directory. Example for a replica which can execute image tasks
(replace the documentation IP and port with an actual reachable executor):

```json
{"endpoints":[{"name":"image-1","address":"192.0.2.10","port":"8000","labels":{"slo-pool-image":"true"}}]}
```

The default EPP pool is a set of interchangeable executors. The dispatcher
enables each SLO pool only when all listed replicas advertise its capability.
For a shared multimodal executor, set one label per supported pool on every
replica. Register only ready endpoints and drain before changing capabilities.
The inventory starts empty. In that state SLO keeps its usual queue and expiry
policy. A transport error, HTTP error or invalid backend result marks the
attempt failed. The client may query the reason. No GPU models are started.

Run `bash scripts/test_llmd.sh` to check four task types in a disposable Compose
project with its own gateway, Redis, Envoy, EPP and two loopback CPU executors.
It verifies classification, forwarding of prompt and request identity, selected
executor, and fenced result readback. The test removes its containers and volume.

## Resource group admission and concurrent dispatch

scheduler/resource_groups.json assigns each pool to exactly one capacity domain.
The default image group has two logical slots (two independent image replicas);
the three video pools share one logical slot (one three-GPU replica). Set slots
to the measured number of simultaneous requests on the deployed resources.
Drain active work before moving pools between groups. After changing the file
rebuild the scheduler and restart the dispatcher. These limits describe leased
work; endpoints must stop or deduplicate stale attempts if a worker loses a lease.

Submission atomically simulates the current group backlog on the earliest free
slot, including remaining estimated service plus safety margins for running tasks.
The simulation and claims use weighted service across business classes and order
by latest start within each class across eligible pools. A candidate that would
miss its own latest start or violate another feasible commitment receives 429
queue_deadline_infeasible. A request infeasible on an idle GPU still receives 422.
Predictions assume the configured compatible capacity is online; an empty
endpoint inventory keeps the dispatcher idle. Overrunning tasks keep their actual
slot until completion or lease expiry. Admission times are estimates.

New task fields: resource_group, enqueued_at_ms, predicted_queue_ms,
predicted_start_ms, predicted_finish_ms, started_at_ms, finished_at_ms and
queue_wait_ms. queue_wait_ms accumulates time waiting for each claim, excluding
gateway processing and execution. Slots and claims update together on one Redis
primary, including failure, cancellation of queued tasks and lease recovery.
One independent Redis lease per task prevents double-counting across dispatchers.

On the A800 host run bash scripts/test_gpu_slots.sh for an isolated end-to-end
burst of 12 image and 5 text-to-video requests, with two dispatcher processes.
It uses the installed SGLang benchmark environment and host model checkpoints.
GPU warmup is excluded. The default CPU regression across all four request types
can be run with PROBE_DELAY=1 SLOT_REPORT="$PWD/slots-cpu.json" bash scripts/test_llmd.sh.
Reports include actual task records, rejection reasons, peak lease concurrency,
on-time completions divided by all submitted and by admitted requests,
median wait and nearest-rank P95 across tasks that started.

## Warm Wan runtime calibration

The T2VA reference configuration supports a measured warm video-only estimate in
scheduler/profiles.json under warm_video_profile. The policy matches dimensions,
frame count and steps exactly, requires no reference inputs and uses 24 fps.
Extra generation options fall back to the existing estimator. The calibrated
duration is the nearest-rank empirical P95, rounded up to milliseconds; the
admission planner adds its usual safety margin separately.

scripts/routing/sample_video_p95.py samples two already warmed three-card Wan
benchmark replicas in an isolated resident-worker directory. It verifies 25-frame
640x640 MP4s and records each generation time and seed in calibration.json.
scripts/routing/slot_bench.py sends a fixed-seed 12-image/5-video burst through
the isolated gateway. With before.json, after.json and calibration.json in one
run directory, run python3 scripts/routing/compare_video_calibration.py RUN_DIR
to verify the input match and summarize acceptance, on-time completion and wait.
