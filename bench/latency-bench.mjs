import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
  JsonJobStore,
  BmcApiClient,
  BmcQuotaGovernor,
  RedfishBmcSimulator,
  RedfishJobOrchestrator,
  ControlPlane,
} from '../src/index.js';

const requestCount = Number(process.env.BENCH_REQUESTS ?? 1000);
const dir = await mkdtemp(path.join(os.tmpdir(), 'redfish-job-bench-'));
try {
  const store = new JsonJobStore({ file: path.join(dir, 'jobs.json') });
  const bmc = new BmcApiClient({
    transport: new RedfishBmcSimulator(),
    quota: new BmcQuotaGovernor({ requestsPerSecond: 10_000, burst: 10_000 }),
  });
  const orchestrator = new RedfishJobOrchestrator({
    store,
    bmc,
    executorId: 'bench-executor',
    pollIntervalMs: 0,
    retryDelayMs: 0,
  });
  const control = new ControlPlane(orchestrator);

  for (let index = 0; index < 100; index += 1) {
    await control.submitUpdate({
      bmcId: 'bmc-bench',
      imageUri: `redfish://firmware/warm-${index}.pkg`,
      firmwareVersion: `0.${index}.0`,
      idempotencyKey: `warm-${index}`,
    });
  }

  for (let index = 0; index < requestCount; index += 1) {
    const submitted = await control.submitUpdate({
      bmcId: 'bmc-bench',
      imageUri: `redfish://firmware/image-${index}.pkg`,
      firmwareVersion: `1.${index}.0`,
      idempotencyKey: `bench-${index}`,
    });
    await control.getJob(submitted.jobId);
  }

  const report = control.latencyReport();
  console.log(JSON.stringify({ requestCount, report }, null, 2));
  if (report.overall.p95Ms >= 500) {
    console.error(`P95 超出 500ms: ${report.overall.p95Ms}ms`);
    process.exitCode = 1;
  }
} finally {
  await rm(dir, { recursive: true, force: true });
}
