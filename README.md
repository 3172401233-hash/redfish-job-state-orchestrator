# Redfish Job State Orchestrator

Zero-dependency Node.js 24.16.0 ESM implementation for safe Redfish firmware-update
orchestration across asynchronous execution, BMC restarts, client retries, and multiple
recovery executors.

The implementation enforces the target invariants in the included fault model:

- One logical firmware update has exactly one durable job and one BMC update creation.
- Duplicate submissions with the same `Idempotency-Key` return the same job.
- Identical active firmware requests also reuse the same job when a retry omits or changes the key.
- After a BMC restart, recovery reuses the existing Redfish Task instead of creating a
  second firmware update.
- Two executors recovering the same job are serialized by a durable lease and monotonic
  fencing token; only the lease owner drives the job.
- Terminal states (`succeeded`, `failed`, `cancelled`) never transition back to `running`;
  stale BMC observations are counted as blocked regressions.
- Every BMC API call passes through a token-bucket quota and concurrency governor.
- The durable control plane is benchmarked with P95 well below 500 ms.

## Commands

```bash
node --version   # v24.16.0
npm test         # node:test suite
npm run demo     # end-to-end duplicate/restart/recovery scenario
npm run bench    # ControlPlane latency benchmark
```

In the local Node v24.16.0 environment, `BENCH_REQUESTS=1000 npm run bench` measured an
overall ControlPlane P95 of about 24 ms for 2,100 timed submit/get calls with distinct
firmware payloads (submit P95 about 28 ms, get P95 about 14 ms). The threshold asserted
by `test/quota-latency.test.js` is 500 ms.

## Architecture

- `src/state-machine.js`: canonical job states, legal transitions, Redfish TaskState
  mapping, revision increments, and monotonic observation reconciliation.
- `src/canonical-json.js`: deterministic request hashes for idempotency key/body conflict
  detection.
- `src/job-store.js`: snapshot repository with atomic temp-file rename, per-file
  in-process serialization, and cross-process `wx` lock file.
- `src/file-lock.js`: stale-aware exclusive lock used by `JsonJobStore`.
- `src/quota.js`: token bucket and bounded-concurrency BMC quota governor.
- `src/bmc-simulator.js`: in-memory Redfish BMC with Tasks, idempotent update creation,
  restart simulation, transient failures, and fencing-token rejection.
- `src/bmc-client.js`: quota-wrapped Redfish client with `createFirmwareUpdate`,
  `getTask`, and `cancelTask`.
- `src/orchestrator.js`: idempotent submission, durable cancellation/offline events,
  atomic lease claim, fencing-token generation, recovery/reconciliation, polling, and
  retry handling.
- `src/control-plane.js`: framework-agnostic control methods plus P50/P95/P99 latency
  statistics.
- `src/http-server.js`: optional Redfish-style HTTP adapter for submit/get/cancel and
  `/control/metrics`.
- `test/`: `node:test` coverage for state monotonicity, duplicate submissions, dual
  executor recovery, cross-process claim, batch 100% reuse, offline cancellation, quota,
  P95, and HTTP routes.

## Core Flow

1. A client submits `bmcId`, firmware image/version/target, and an idempotency key.
2. The store transaction atomically checks the idempotency record and creates the local
   job plus record. Concurrent retries either find the committed record or share the same
   in-process run.
3. An executor claims the non-terminal job. A claim contains `ownerExecutorId`, a
   monotonically increasing `fencingToken`, and a lease expiry. A second active claimant
   receives `claimed-by-other` and does not execute.
4. For a new job, the owner calls BMC update creation with the stable
   `redfish-update:<jobId>` idempotency key and its fencing token, then persists the
   returned Redfish Task ID before polling.
5. For recovery after BMC restart, the owner polls the existing Redfish Task and applies
   observations through the monotonic state machine. It never creates another update.
6. Cancellation and offline events are durable control intents. The active owner observes
   them and calls the BMC cancel action; a completion race can still resolve to
   `succeeded` because terminal transitions are governed by the state table.
7. A terminal local job is immutable. A stale post-restart `Running` observation is
   blocked and increments `regressionBlocked`.

## HTTP Example

```bash
# The test suite starts the adapter on an ephemeral port and exercises these routes:
POST /redfish/v1/UpdateService/update
GET  /redfish/v1/TaskService/Tasks/:jobId
POST /redfish/v1/TaskService/Tasks/:jobId/Cancel
GET  /control/metrics
```

The HTTP adapter accepts the standard `Idempotency-Key` request header and returns a
202 response with the local task location.

## Production Replacement Points

The included BMC is a deterministic simulator and the JSON store is a zero-dependency
durable reference. In production, replace them with:

- A relational/transactional store or consistent KV with conditional compare-and-set on
  `revision`/claim token.
- A real Redfish transport implementing the same `transport.request` interface, with
  TLS, timeouts, retries, and Redfish idempotency headers where supported.
- A distributed lease/leader-election service or database lease with heartbeat and
  fencing tokens persisted at the BMC/control plane.
- A real BMC quota configuration per customer/BMC model, including rate windows,
  concurrency limits, and 429 backoff.
- Persisted metrics/audit logs for duplicate prevention, blocked regressions, recovery
  reuse rate, and control-request latency.
