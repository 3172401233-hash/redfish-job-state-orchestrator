import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHarness, seedRecoverableJob } from '../test-support/harness.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const workerPath = path.join(here, '..', 'test-support', 'claim-worker.mjs');

function runClaimWorker(file, jobId, executorId) {
  return new Promise((resolve, reject) => {
    const child = spawn(
      process.execPath,
      [workerPath, '--file', file, '--job-id', jobId, '--executor-id', executorId],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => { stdout += chunk; });
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    child.on('error', reject);
    child.on('close', (code) => {
      if (code !== 0) {
        reject(new Error(`claim worker ${executorId} exited ${code}: ${stderr}`));
        return;
      }
      resolve(JSON.parse(stdout));
    });
  });
}

describe('跨进程恢复', () => {
  test('两个独立执行器进程并发认领同一持久化 Job 时只有一个成功', async (t) => {
    const h = await createHarness();
    t.after(() => h.cleanup());
    const { jobId } = await seedRecoverableJob(h, {
      index: 5001,
      jobId: 'job-cross-process',
      redfishJobId: 'redfish-cross-process',
    });

    const [claimA, claimB] = await Promise.all([
      runClaimWorker(h.file, jobId, 'cross-executor-a'),
      runClaimWorker(h.file, jobId, 'cross-executor-b'),
    ]);

    const claims = [claimA, claimB];
    const claimed = claims.filter((claim) => claim.outcome === 'claimed');
    const other = claims.filter((claim) => claim.outcome === 'claimed-by-other');
    assert.equal(claimed.length, 1);
    assert.equal(other.length, 1);
    assert.equal(claimed[0].token, 2);

    const snapshot = await h.storeA.readSnapshot();
    const persisted = snapshot.jobs[jobId];
    assert.equal(persisted.claim.ownerExecutorId, claimed[0].executorId);
    assert.equal(persisted.fencingToken, 2);
    await assert.rejects(fs.access(`${h.file}.lock`), { code: 'ENOENT' });
  });
});
