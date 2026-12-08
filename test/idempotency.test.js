import { afterEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { createHarness, firmwareRequest } from '../test-support/harness.mjs';
import { IdempotencyConflictError } from '../src/index.js';

describe('客户端重复提交', () => {
  const harnesses = [];
  afterEach(async () => {
    while (harnesses.length) await harnesses.pop().cleanup();
  });

  test('两个执行器上的并发同键提交只创建一个 Job 和一条幂等记录', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const request = firmwareRequest({ idempotencyKey: 'concurrent-key-1' });

    const [first, second] = await Promise.all([
      h.a.submitUpdate(request),
      h.b.submitUpdate(request),
    ]);

    assert.equal(first.jobId, second.jobId);
    assert.equal(first.idempotentReplay || second.idempotentReplay, true);

    const snapshot = await h.storeA.readSnapshot();
    assert.equal(Object.keys(snapshot.jobs).length, 1);
    assert.equal(Object.keys(snapshot.idempotency).length, 1);

    const recovery = await Promise.all([h.a.recoverAll(), h.b.recoverAll()]);
    const outcomes = recovery.flat();
    assert.equal(outcomes.filter((item) => item.outcome === 'succeeded').length, 1);
    assert.equal(h.bmcSimulator.updateStarts.length, 1);
    assert.equal(h.bmcSimulator.jobs.size, 1);

    const finalJob = await h.a.getJob(first.jobId);
    assert.equal(finalJob.status, 'succeeded');
    assert.equal(finalJob.progress, 100);

    const retry = await h.a.submitUpdate(request);
    assert.equal(retry.jobId, first.jobId);
    assert.equal(retry.idempotentReplay, true);
    await h.b.recoverAll();
    assert.equal(h.bmcSimulator.updateStarts.length, 1);
  });

  test('同一幂等键携带不同请求体返回冲突，不会创建第二个更新', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const key = 'conflict-key-1';
    await h.a.submitUpdate(firmwareRequest({
      idempotencyKey: key,
      firmwareVersion: '1.0.0',
    }));

    await assert.rejects(
      h.b.submitUpdate(firmwareRequest({
        idempotencyKey: key,
        firmwareVersion: '2.0.0',
      })),
      IdempotencyConflictError,
    );

    const snapshot = await h.storeB.readSnapshot();
    assert.equal(Object.keys(snapshot.jobs).length, 1);
    assert.equal(h.bmcSimulator.updateStarts.length, 0);
  });

  test('没有幂等键时，相同活动请求指纹也复用同一个 Job', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const request = firmwareRequest({ idempotencyKey: null });
    const first = await h.a.submitUpdate(request);
    const second = await h.b.submitUpdate(request);
    assert.equal(first.jobId, second.jobId);
    assert.equal(second.replayReason, 'active-fingerprint');

    await h.a.recoverJob(first.jobId);
    assert.equal(h.bmcSimulator.updateStarts.length, 1);
  });

  test('客户端更换幂等键但固件请求相同且任务活动时，仍复用原 Job', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const base = firmwareRequest({ idempotencyKey: 'stable-firmware-request' });
    const first = await h.a.submitUpdate(base);
    const retryWithNewKey = await h.b.submitUpdate({
      ...base,
      idempotencyKey: 'client-generated-new-key',
    });

    assert.equal(retryWithNewKey.jobId, first.jobId);
    assert.equal(retryWithNewKey.replayReason, 'active-fingerprint');

    const snapshot = await h.storeA.readSnapshot();
    assert.equal(Object.keys(snapshot.jobs).length, 1);
    assert.equal(Object.keys(snapshot.idempotency).length, 2);

    await Promise.all([h.a.recoverAll(), h.b.recoverAll()]);
    assert.equal(h.bmcSimulator.updateStarts.length, 1);
    const finalJob = await h.a.getJob(first.jobId);
    assert.equal(finalJob.status, 'succeeded');
  });
});
