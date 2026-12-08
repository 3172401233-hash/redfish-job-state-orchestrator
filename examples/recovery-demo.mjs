import { createHarness, firmwareRequest, seedRecoverableJob } from '../test-support/harness.mjs';

const h = await createHarness();

function invariant(condition, message) {
  if (!condition) {
    console.error(`INVARIANT VIOLATION: ${message}`);
    process.exitCode = 1;
  } else {
    console.log(`PASS: ${message}`);
  }
}

try {
  console.log('\n[1] 客户端使用同一个 Idempotency-Key 并发重试两个执行器');
  const request = firmwareRequest({ idempotencyKey: 'demo-redfish-key-001' });
  const [submissionA, submissionB] = await Promise.all([
    h.a.submitUpdate(request),
    h.b.submitUpdate(request),
  ]);
  console.log({
    sameJob: submissionA.jobId === submissionB.jobId,
    jobId: submissionA.jobId,
    replay: [submissionA.idempotentReplay, submissionB.idempotentReplay],
  });
  invariant(submissionA.jobId === submissionB.jobId, '并发幂等提交返回同一个 Job');

  const submittedRecovery = await Promise.all([
    h.a.recoverAll(),
    h.b.recoverAll(),
  ]);
  console.log('初始提交恢复结果:', submittedRecovery.flat().map((item) => ({
    jobId: item.job.id,
    outcome: item.outcome,
  })));
  invariant(h.bmcSimulator.updateStarts.length === 1, '客户端重试只触发一次 BMC 固件更新创建');

  console.log('\n[2] BMC 重启后，两个执行器同时恢复同一个已有 Redfish Job');
  const recovered = await seedRecoverableJob(h, {
    index: 71770,
    jobId: 'demo-recovery-job',
    redfishJobId: 'demo-redfish-recovery',
  });
  h.bmcSimulator.restart();

  const claims = await Promise.all([
    h.a.claimJob(recovered.jobId),
    h.b.claimJob(recovered.jobId),
  ]);
  console.log('原子认领结果:', claims.map((claim) => ({
    executor: claim.claim?.ownerExecutorId ?? null,
    outcome: claim.outcome,
    fencingToken: claim.claim?.fencingToken ?? null,
  })));

  const winnerClaim = claims.find((claim) => claim.outcome === 'claimed');
  invariant(Boolean(winnerClaim), '两个执行器中恰好一个获得恢复租约');
  invariant(claims.filter((claim) => claim.outcome === 'claimed-by-other').length === 1, '另一个执行器成为观察者');

  const winner = winnerClaim.claim.ownerExecutorId === 'executor-a' ? h.a : h.b;
  const recoveryResult = await winner.recoverJob(recovered.jobId);
  const finalJob = await h.a.getJob(recovered.jobId);
  const repeatedRecovery = await Promise.all([
    h.a.recoverJob(recovered.jobId),
    h.b.recoverJob(recovered.jobId),
  ]);

  console.log('恢复执行结果:', {
    outcome: recoveryResult.outcome,
    reusedExistingRedfishJob: recoveryResult.reusedExisting,
    finalStatus: finalJob.status,
    progress: finalJob.progress,
    regressionBlocked: finalJob.regressionBlocked,
    repeatedRecoveryOutcomes: repeatedRecovery.map((item) => item.outcome),
    bmcCreateCalls: h.bmcSimulator.updateStarts.length,
    bmcJobs: h.bmcSimulator.jobs.size,
  });

  invariant(recoveryResult.outcome === 'succeeded', '恢复后的 Job 成功完成');
  invariant(recoveryResult.reusedExisting === true, '恢复时复用原 Redfish Job');
  invariant(finalJob.status === 'succeeded', '最终状态为 succeeded');
  invariant(finalJob.regressionBlocked === 0, '正常恢复路径没有状态回退');
  invariant(repeatedRecovery.every((item) => item.outcome === 'terminal'), '完成后重复恢复只跳过终态');
  invariant(h.bmcSimulator.updateStarts.length === 1, '恢复过程没有创建第二次固件更新');

  console.log('\n[3] 执行器指标');
  console.log('executor-a:', h.a.getMetrics());
  console.log('executor-b:', h.b.getMetrics());
  console.log('BMC quota snapshot:', h.bmc.quotaSnapshot());
} finally {
  await h.cleanup();
}
