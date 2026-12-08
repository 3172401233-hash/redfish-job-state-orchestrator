import { afterEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { createHarness, seedRecoverableJob, sumMetrics } from '../test-support/harness.mjs';
import { StaleFencingTokenError } from '../src/index.js';

describe('BMC 重启后的双执行器恢复', () => {
  const harnesses = [];
  afterEach(async () => {
    while (harnesses.length) await harnesses.pop().cleanup();
  });

  test('同一个 Redfish Job 被两个执行器恢复时只有一个执行者', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const { jobId, redfishJobId } = await seedRecoverableJob(h, { index: 1001 });

    h.bmcSimulator.restart();
    const [claimA, claimB] = await Promise.all([
      h.a.claimJob(jobId),
      h.b.claimJob(jobId),
    ]);
    const claims = [claimA, claimB];
    const claimed = claims.filter((result) => result.outcome === 'claimed');
    const observers = claims.filter((result) => result.outcome === 'claimed-by-other');
    assert.equal(claimed.length, 1);
    assert.equal(observers.length, 1);
    assert.equal(claimed[0].claim.fencingToken, 2);

    const winnerOrchestrator = claimed[0].claim.ownerExecutorId === 'executor-a' ? h.a : h.b;
    const winner = await winnerOrchestrator.recoverJob(jobId);
    assert.equal(winner.outcome, 'succeeded');
    assert.equal(winner.reusedExisting, true);
    assert.equal(winner.claim.fencingToken, 2);

    assert.equal(h.bmcSimulator.updateStarts.length, 0);
    assert.equal(h.bmcSimulator.jobs.size, 1);
    assert.equal(h.bmcSimulator.getTaskRecord(redfishJobId).taskState, 'Completed');

    const job = await h.a.getJob(jobId);
    assert.equal(job.status, 'succeeded');
    assert.equal(job.redfishJobId, redfishJobId);
    assert.equal(job.regressionBlocked, 0);
    assert.ok(job.revision > 3);

    const repeated = await Promise.all([
      h.a.recoverJob(jobId),
      h.b.recoverJob(jobId),
    ]);
    assert.deepEqual(repeated.map((result) => result.outcome), ['terminal', 'terminal']);

    const record = await h.b.getJobRecord(jobId);
    const transitions = record.history
      .filter((event) => event.type === 'status-transition')
      .map((event) => [event.from, event.to]);
    assert.deepEqual(transitions.at(-1), ['running', 'succeeded']);
    assert.equal(sumMetrics([h.a, h.b], 'recovery.reuseSucceeded'), 1);
  });

  test('已完成任务在 BMC 重启后收到 Running 观测也不会回退', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const { jobId, redfishJobId } = await seedRecoverableJob(h, {
      index: 1002,
      status: 'succeeded',
      revision: 9,
      fencingToken: 2,
    });

    await h.storeA.transact((snapshot) => {
      const job = snapshot.jobs[jobId];
      job.status = 'succeeded';
      job.phase = 'completed';
      job.terminalAt = Date.now() - 1_000;
      job.terminalEvidence = { taskState: 'Completed', firmwareVersion: '1.0.0' };
      job.claim = null;
      job.revision = 9;
    });

    const synced = await h.a.syncJobFromBmc(jobId);
    assert.equal(synced.status, 'succeeded');
    assert.equal(synced.regressionBlocked, 1);
    assert.equal(synced.redfishJobId, redfishJobId);

    const recovery = await h.b.recoverJob(jobId);
    assert.equal(recovery.outcome, 'terminal');
    const dto = await h.b.getJob(jobId);
    assert.equal(dto.status, 'succeeded');
    assert.equal(dto.regressionBlocked, 1);
  });

  test('批量重启恢复 30 个任务时每个任务恰好成功一次且复用率为 100%', async () => {
    const h = await createHarness();
    harnesses.push(h);
    const seeded = [];

    for (let index = 0; index < 30; index += 1) {
      seeded.push(await seedRecoverableJob(h, {
        index: 2000 + index,
        jobId: `job-batch-${index}`,
        redfishJobId: `redfish-batch-${index}`,
      }));
    }

    const [resultsA, resultsB] = await Promise.all([
      h.a.recoverAll(),
      h.b.recoverAll(),
    ]);
    const byJob = new Map();
    for (const result of [...resultsA, ...resultsB]) {
      const list = byJob.get(result.job.id) ?? [];
      list.push(result);
      byJob.set(result.job.id, list);
    }

    assert.equal(byJob.size, 30);
    for (const [jobId, results] of byJob) {
      const successes = results.filter((result) => result.outcome === 'succeeded');
      assert.equal(successes.length, 1, `${jobId} 必须只有一个成功执行者`);
      for (const result of results) {
        assert.ok(
          ['succeeded', 'claimed-by-other', 'terminal'].includes(result.outcome),
          `意外恢复结果: ${result.outcome}`,
        );
      }
      const dto = await h.a.getJob(jobId);
      assert.equal(dto.status, 'succeeded');
      const expected = seeded.find((item) => item.jobId === jobId);
      assert.equal(dto.redfishJobId, expected.redfishJobId);
    }

    assert.equal(h.bmcSimulator.updateStarts.length, 0);
    assert.equal(h.bmcSimulator.jobs.size, 30);
    assert.equal(sumMetrics([h.a, h.b], 'recovery.reuseAttempts'), 30);
    assert.equal(sumMetrics([h.a, h.b], 'recovery.reuseSucceeded'), 30);

    const secondRound = await Promise.all([
      h.a.recoverAll(),
      h.b.recoverAll(),
    ]);
    const nonTerminal = secondRound.flat().filter((result) => result.outcome !== 'terminal');
    assert.equal(nonTerminal.length, 0);
  });

  test('BMC 侧 fencing 校验拒绝旧 token 的取消请求', async () => {
    const h = await createHarness();
    harnesses.push(h);
    h.bmcSimulator.seedRunningTask({ id: 'redfish-fence', fencingToken: 2 });

    await assert.rejects(
      h.bmc.cancelTask('redfish-fence', { fencingToken: 1 }),
      StaleFencingTokenError,
    );

    const cancelled = await h.bmc.cancelTask('redfish-fence', { fencingToken: 3 });
    assert.equal(cancelled.taskState, 'Cancelled');
    assert.equal(h.bmcSimulator.getTaskRecord('redfish-fence').acceptedFencingToken, 3);
  });
});
