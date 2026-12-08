import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { createHarness, firmwareRequest } from '../test-support/harness.mjs';
import {
  ControlPlane,
  TokenBucket,
  BmcApiClient,
  BmcQuotaGovernor,
  RedfishBmcSimulator,
} from '../src/index.js';

function percentile(values, percent) {
  const sorted = [...values].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((percent / 100) * sorted.length) - 1);
  return sorted[Math.max(0, index)];
}

describe('BMC API 配额', () => {
  test('TokenBucket 按补充速率放行，耗尽后等待对应令牌', async () => {
    let virtualNow = 0;
    const sleeps = [];
    const bucket = new TokenBucket({
      capacity: 2,
      refillPerSecond: 10,
      now: () => virtualNow,
      sleep: async (ms) => {
        sleeps.push(ms);
        virtualNow += ms;
      },
    });

    assert.equal(bucket.tryTake(1, 0), true);
    assert.equal(bucket.tryTake(1, 0), true);
    assert.equal(bucket.tryTake(1, 0), false);

    await bucket.acquire(1);
    assert.deepEqual(sleeps, [100]);
    assert.equal(bucket.tryTake(1, virtualNow), false);
    virtualNow += 100;
    assert.equal(bucket.tryTake(1, virtualNow), true);
  });

  test('BmcApiClient 的所有请求都经过配额治理器', async () => {
    const simulator = new RedfishBmcSimulator();
    simulator.seedRunningTask({ id: 'quota-task' });
    const quota = new BmcQuotaGovernor({
      requestsPerSecond: 10_000,
      burst: 10_000,
      maxConcurrent: 4,
    });
    const client = new BmcApiClient({ transport: simulator, quota });

    for (let index = 0; index < 12; index += 1) {
      const task = await client.getTask('quota-task');
      assert.equal(task.id, 'quota-task');
    }

    assert.equal(client.stats.requests, 12);
    assert.equal(client.stats.success, 12);
    assert.equal(client.stats.errors, 0);
    assert.equal(quota.snapshot().active, 0);
  });
});

describe('控制请求延迟', () => {
  test('持久化控制面混合提交与查询的 P95 低于 500ms', async (t) => {
    const h = await createHarness({
      requestsPerSecond: 10_000,
      burst: 10_000,
    });
    t.after(() => h.cleanup());

    const control = new ControlPlane(h.a);
    for (let index = 0; index < 40; index += 1) {
      await h.a.submitUpdate(firmwareRequest({
        idempotencyKey: `warm-${index}`,
        imageUri: `redfish://firmware/warm-${index}.pkg`,
        firmwareVersion: `0.${index}.0`,
      }));
    }

    const measured = [];
    const requestCount = 240;
    for (let index = 0; index < requestCount; index += 1) {
      const started = performance.now();
      const submitted = await control.submitUpdate(
        firmwareRequest({
          idempotencyKey: `p95-submit-${index}`,
          imageUri: `redfish://firmware/image-${index}.pkg`,
          firmwareVersion: `1.${index}.0`,
        }),
      );
      measured.push(performance.now() - started);

      const getStarted = performance.now();
      await control.getJob(submitted.jobId);
      measured.push(performance.now() - getStarted);
    }

    const p95 = percentile(measured, 95);
    const report = control.latencyReport();
    assert.equal(report.overall.count, requestCount * 2);
    assert.ok(
      report.overall.p95Ms < 500,
      `ControlPlane P95=${report.overall.p95Ms}ms, local P95=${p95.toFixed(3)}ms`,
    );
    assert.ok(p95 < 500, `直接测量 P95=${p95.toFixed(3)}ms`);
  });
});
