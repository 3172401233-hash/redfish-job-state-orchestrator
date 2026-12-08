import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import {
  JobStatus,
  canTransition,
  assertTransition,
  advanceJob,
  reconcileObserved,
  mapRedfishTaskState,
  statusToRedfishTaskState,
} from '../src/index.js';

function baseJob(overrides = {}) {
  return {
    id: 'job-1',
    status: JobStatus.RUNNING,
    revision: 1,
    history: [],
    ...overrides,
  };
}

describe('Redfish 状态机', () => {
  test('只允许定义过的异步任务迁移，终态不可离开', () => {
    assert.equal(canTransition(JobStatus.QUEUED, JobStatus.RUNNING), true);
    assert.equal(canTransition(JobStatus.RUNNING, JobStatus.CANCELLING), true);
    assert.equal(canTransition(JobStatus.CANCELLING, JobStatus.CANCELLED), true);
    assert.equal(canTransition(JobStatus.CANCELLING, JobStatus.SUCCEEDED), true);
    assert.equal(canTransition(JobStatus.SUCCEEDED, JobStatus.RUNNING), false);
    assert.equal(canTransition(JobStatus.FAILED, JobStatus.RUNNING), false);
    assert.equal(canTransition(JobStatus.CANCELLED, JobStatus.RUNNING), false);
    assert.throws(
      () => assertTransition(JobStatus.SUCCEEDED, JobStatus.RUNNING),
      /非法任务状态迁移/,
    );
  });

  test('Redfish TaskState 规范化为内部单调状态', () => {
    assert.equal(mapRedfishTaskState('New'), JobStatus.QUEUED);
    assert.equal(mapRedfishTaskState('Running'), JobStatus.RUNNING);
    assert.equal(mapRedfishTaskState('Completed'), JobStatus.SUCCEEDED);
    assert.equal(mapRedfishTaskState('Exception'), JobStatus.FAILED);
    assert.equal(mapRedfishTaskState('Cancelled'), JobStatus.CANCELLED);
    assert.equal(statusToRedfishTaskState(JobStatus.SUCCEEDED), 'Completed');
  });

  test('每次有效迁移递增 revision 并追加历史', () => {
    const first = advanceJob(baseJob(), JobStatus.CANCELLING, { at: 100, reason: 'cancel' });
    assert.equal(first.changed, true);
    assert.equal(first.job.revision, 2);
    assert.equal(first.job.history.length, 1);
    assert.deepEqual(first.job.history[0], {
      seq: 2,
      at: 100,
      type: 'status-transition',
      from: 'running',
      to: 'cancelling',
      reason: 'cancel',
    });

    const second = advanceJob(first.job, JobStatus.CANCELLED, { at: 200 });
    assert.equal(second.job.revision, 3);
    assert.equal(second.job.history.length, 2);
    assert.equal(second.job.terminalAt, 200);
  });

  test('已完成任务收到 BMC Running 观测时阻止状态回退并计数', () => {
    const completed = baseJob({
      status: JobStatus.SUCCEEDED,
      revision: 5,
      terminalAt: 1000,
      terminalEvidence: { taskState: 'Completed', firmwareVersion: '1.2.3' },
    });

    const result = reconcileObserved(
      completed,
      { taskState: 'Running', progress: 12 },
      { at: 1100, source: 'post-restart-stale-poll' },
    );

    assert.equal(result.blocked, true);
    assert.equal(result.job.status, JobStatus.SUCCEEDED);
    assert.equal(result.job.revision, 6);
    assert.equal(result.job.regressionBlocked, 1);
    assert.equal(result.job.progress, 12);
    assert.match(result.job.history.at(-1).type, /regression-blocked/);
  });

  test('取消竞态中 BMC 先完成时允许 cancelling 转为 succeeded', () => {
    const cancelling = baseJob({ status: JobStatus.CANCELLING, cancelRequested: true });
    const result = reconcileObserved(
      cancelling,
      { taskState: 'Completed', progress: 100 },
      { at: 200 },
    );
    assert.equal(result.blocked, false);
    assert.equal(result.job.status, JobStatus.SUCCEEDED);
    assert.equal(result.job.progress, 100);
  });

  test('非终态旧观测不能绕过状态机直接回退', () => {
    const cancelling = baseJob({ status: JobStatus.CANCELLING, cancelRequested: true });
    const result = reconcileObserved(
      cancelling,
      { taskState: 'Running', progress: 80 },
      { at: 300 },
    );
    assert.equal(result.job.status, JobStatus.CANCELLING);
    assert.equal(result.blocked, false);
  });
});
