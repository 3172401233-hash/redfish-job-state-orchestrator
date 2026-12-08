import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
  JsonJobStore,
  BmcApiClient,
  BmcQuotaGovernor,
  RedfishBmcSimulator,
  RedfishJobOrchestrator,
} from '../src/index.js';

export async function createHarness(options = {}) {
  const dir = await mkdtemp(path.join(os.tmpdir(), 'redfish-job-orchestrator-'));
  const file = path.join(dir, 'jobs.json');
  const storeA = new JsonJobStore({ file });
  const storeB = new JsonJobStore({ file });
  const bmcSimulator = new RedfishBmcSimulator({ now: options.now });
  const quota = new BmcQuotaGovernor({
    requestsPerSecond: options.requestsPerSecond ?? 1000,
    burst: options.burst ?? 1000,
    maxConcurrent: options.maxConcurrent ?? 16,
    now: options.quotaNow,
    sleep: options.quotaSleep,
  });
  const bmc = new BmcApiClient({ transport: bmcSimulator, quota });

  const common = {
    bmc,
    now: options.now,
    pollIntervalMs: options.pollIntervalMs ?? 0,
    retryDelayMs: options.retryDelayMs ?? 0,
    leaseTtlMs: options.leaseTtlMs ?? 60_000,
    maxPolls: options.maxPolls ?? 100,
  };
  const a = new RedfishJobOrchestrator({
    ...common,
    store: storeA,
    executorId: options.executorA ?? 'executor-a',
  });
  const b = new RedfishJobOrchestrator({
    ...common,
    store: storeB,
    executorId: options.executorB ?? 'executor-b',
  });

  return {
    dir,
    file,
    store: storeA,
    storeA,
    storeB,
    bmc,
    bmcSimulator,
    a,
    b,
    cleanup: () => rm(dir, { recursive: true, force: true }),
  };
}

export function firmwareRequest(overrides = {}) {
  return {
    bmcId: 'bmc-1',
    imageUri: 'redfish://firmware/image-1.2.3.pkg',
    firmwareVersion: '1.2.3',
    target: '/redfish/v1/Systems/1',
    idempotencyKey: `client-key-${Math.random().toString(36).slice(2)}`,
    ...overrides,
  };
}

export async function seedRecoverableJob(harness, overrides = {}) {
  const index = overrides.index ?? Math.floor(Math.random() * 1_000_000);
  const jobId = overrides.jobId ?? `job_seed_${index}`;
  const redfishJobId = overrides.redfishJobId ?? `redfish-seed-${index}`;
  const now = Date.now();

  harness.bmcSimulator.seedRunningTask({
    id: redfishJobId,
    progress: overrides.progress ?? 40,
    imageUri: overrides.imageUri ?? 'redfish://firmware/seed-1.0.0.pkg',
    firmwareVersion: overrides.firmwareVersion ?? '1.0.0',
    ...overrides.bmc,
  });

  await harness.storeA.transact((snapshot) => {
    snapshot.jobs[jobId] = {
      id: jobId,
      schema: 'redfish-job@1',
      bmcId: overrides.bmcId ?? 'bmc-1',
      idempotencyKey: null,
      requestHash: `seed-hash-${index}`,
      request: {
        imageUri: overrides.imageUri ?? 'redfish://firmware/seed-1.0.0.pkg',
        firmwareVersion: overrides.firmwareVersion ?? '1.0.0',
        target: '/redfish/v1/Systems/1',
      },
      status: overrides.status ?? 'running',
      phase: overrides.phase ?? 'flashing',
      progress: overrides.progress ?? 40,
      revision: overrides.revision ?? 3,
      createdAt: now - 10_000,
      updatedAt: now - 1_000,
      history: [
        { seq: 1, at: now - 10_000, type: 'created', to: 'queued' },
        { seq: 2, at: now - 9_000, type: 'status-transition', from: 'queued', to: 'running' },
        { seq: 3, at: now - 1_000, type: 'executor-claim', executorId: 'executor-old', fencingToken: 1 },
      ],
      cancelRequested: false,
      cancelReason: null,
      cancelRequestedAt: null,
      redfishJobId,
      fencingToken: overrides.fencingToken ?? 1,
      claim: overrides.claim ?? {
        ownerExecutorId: 'executor-old',
        fencingToken: 1,
        claimedAt: now - 5_000,
        leaseExpiresAt: now - 1_000,
        leaseVersion: 1,
      },
      recoveryCount: 0,
      claimCount: 1,
      regressionBlocked: 0,
      connectionState: 'online',
      lastError: null,
      terminalEvidence: null,
    };
  });

  return { jobId, redfishJobId };
}

export function sumMetrics(orchestrators, name) {
  return orchestrators.reduce((total, orchestrator) => total + (orchestrator.getMetrics()[name] ?? 0), 0);
}
