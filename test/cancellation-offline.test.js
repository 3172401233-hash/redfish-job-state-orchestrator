import { afterEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { createHarness, seedRecoverableJob } from '../test-support/harness.mjs';
import { ConflictError } from '../src/index.js';

describe('离线事件与取消', () => {
  const harnesses = [];
  afterEach(async () => {
    while (harnesses.length) await harnesses.pop().cleanup();
  });

  test('BMC 离线事件携带取消意图时，恢复后复用 Job 并取消到终态', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const { jobId, redfishJobId } = await seedRecoverableJob(h, {
      index: 4001,
      redfishJobId: 'redfish-offline-cancel',
    });

    const offline = await h.a.applyOfflineEvent({
      bmcId: 'bmc-1',
      jobId,
      reason: 'bmc-restart-offline',
      cancel: true,
    });
    assert.equal(offline.jobs[0].status, 'cancelling');
    assert.equal(offline.jobs[0].cancelRequested, true);

    h.bmcSimulator.failNextRequests(2);
    const result = await h.a.recoverJob(jobId);

    assert.equal(result.outcome, 'cancelled');
    assert.equal(result.reusedExisting, true);
    const job = await h.a.getJob(jobId);
    assert.equal(job.status, 'cancelled');
    assert.equal(job.cancelRequested, true);
    assert.equal(job.redfishJobId, redfishJobId);

    const bmcTask = h.bmcSimulator.getTaskRecord(redfishJobId);
    assert.equal(bmcTask.taskState, 'Cancelled');
    assert.equal(h.bmcSimulator.updateStarts.length, 0);
    assert.equal(h.a.getMetrics()['bmc.transientRetry.cancel-task'], 2);
  });

  test('客户端取消请求先持久化，另一个执行器恢复时执行取消', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const { jobId, redfishJobId } = await seedRecoverableJob(h, {
      index: 4002,
      redfishJobId: 'redfish-client-cancel',
    });

    const cancelResponse = await h.b.cancelJob(jobId, 'operator-retry-cancel');
    assert.equal(cancelResponse.cancelAccepted, true);
    assert.equal(cancelResponse.status, 'cancelling');

    const result = await h.a.recoverJob(jobId);
    assert.equal(result.outcome, 'cancelled');
    assert.equal(h.bmcSimulator.getTaskRecord(redfishJobId).taskState, 'Cancelled');

    const duplicateCancel = await h.b.cancelJob(jobId);
    assert.equal(duplicateCancel.cancelAccepted, false);
    assert.equal(duplicateCancel.duplicateCancel, true);
  });

  test('已成功任务不能被取消请求回退或覆盖', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const { jobId } = await seedRecoverableJob(h, { index: 4003 });

    await h.a.recoverJob(jobId);
    const completed = await h.a.getJob(jobId);
    assert.equal(completed.status, 'succeeded');

    await assert.rejects(
      h.b.cancelJob(jobId, 'late-cancel'),
      (error) => error instanceof ConflictError && error.code === 'JOB_TERMINAL',
    );

    const after = await h.b.getJob(jobId);
    assert.equal(after.status, 'succeeded');
    assert.equal(after.cancelRequested, false);
  });
});
