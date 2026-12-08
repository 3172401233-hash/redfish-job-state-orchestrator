import { randomUUID } from 'node:crypto';
import { sha256Hex, newId } from './canonical-json.js';
import { CounterMetrics } from './metrics.js';
import { MemoryJobStore } from './job-store.js';
import {
  JobStatus,
  JobPhase,
  isTerminalStatus,
  reconcileObserved,
  advanceJob,
  statusToRedfishTaskState,
} from './state-machine.js';
import {
  ValidationError,
  NotFoundError,
  ConflictError,
  IdempotencyConflictError,
  LeaseLostError,
  BmcUnavailableError,
  QuotaExceededError,
} from './errors.js';

function clone(value) {
  return structuredClone(value);
}

function firstField(input, names) {
  for (const name of names) {
    const value = input?.[name];
    if (value !== undefined && value !== null && value !== '') return value;
  }
  return undefined;
}

function requireString(value, label) {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new ValidationError(`${label} 必须是非空字符串`);
  }
  return value.trim();
}

function isTransientBmcError(error) {
  return error instanceof BmcUnavailableError
    || error instanceof QuotaExceededError
    || error?.code === 'BMC_UNAVAILABLE'
    || error?.code === 'BMC_QUOTA_EXCEEDED';
}

export class RedfishJobOrchestrator {
  constructor(options = {}) {
    if (!options.bmc) {
      throw new ValidationError('RedfishJobOrchestrator 需要注入 bmc 客户端');
    }
    this.store = options.store ?? new MemoryJobStore();
    this.bmc = options.bmc;
    this.executorId = options.executorId ?? `executor_${randomUUID()}`;
    this.now = options.now ?? (() => Date.now());
    this.leaseTtlMs = Number(options.leaseTtlMs ?? 30_000);
    this.pollIntervalMs = Number(options.pollIntervalMs ?? 0);
    this.retryDelayMs = Number(options.retryDelayMs ?? 5);
    this.maxPolls = Number(options.maxPolls ?? 100);
    this.maxTransientErrors = Number(options.maxTransientErrors ?? 20);
    this.sleep = options.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
    this.metrics = options.metrics ?? new CounterMetrics();
    this.activeRuns = new Map();
  }

  getMetrics() {
    return this.metrics.snapshot();
  }

  normalizeUpdateInput(input = {}) {
    const bmcId = requireString(firstField(input, ['bmcId', 'BmcId', 'bmc_id']), 'bmcId');
    const imageUri = requireString(
      firstField(input, ['imageUri', 'ImageURI', 'image']),
      'imageUri',
    );
    const firmwareVersion = requireString(
      firstField(input, ['firmwareVersion', 'FirmwareVersion', 'version']),
      'firmwareVersion',
    );
    const target = firstField(input, ['target', 'Target']);
    const idempotencyKey = firstField(input, [
      'idempotencyKey',
      'IdempotencyKey',
      'Idempotency-Key',
      'idempotency-key',
    ]);

    return {
      bmcId,
      imageUri,
      firmwareVersion,
      target: target ?? null,
      idempotencyKey: idempotencyKey == null ? null : String(idempotencyKey).trim(),
    };
  }

  async submitUpdate(input) {
    const request = this.normalizeUpdateInput(input);
    const requestHash = sha256Hex(request);
    const requestFingerprint = sha256Hex({
      bmcId: request.bmcId,
      imageUri: request.imageUri,
      firmwareVersion: request.firmwareVersion,
      target: request.target,
    });
    const durableKey = request.idempotencyKey ? `${request.bmcId}:${request.idempotencyKey}` : null;

    let createdJob = null;
    let replayJob = null;
    let replayReason = null;

    await this.store.transact((snapshot) => {
      const now = this.now();
      if (durableKey) {
        const record = snapshot.idempotency[durableKey];
        if (record) {
          if (record.requestHash !== requestHash) {
            throw new IdempotencyConflictError(durableKey);
          }
          const existing = snapshot.jobs[record.jobId];
          if (!existing) {
            throw new ConflictError(`幂等记录 ${durableKey} 指向的任务缺失`, 'IDEMPOTENCY_RECORD_BROKEN');
          }
          replayJob = clone(existing);
          replayReason = 'idempotency-key';
          this.metrics.increment('submissions.idempotentReplay');
          return;
        }
      }

      const activeDuplicate = Object.values(snapshot.jobs).find((job) => (
        job.bmcId === request.bmcId
        && (
          job.requestFingerprint === requestFingerprint
          || (!job.requestFingerprint && job.requestHash === requestFingerprint)
        )
        && !isTerminalStatus(job.status)
      ));
      if (activeDuplicate) {
        replayJob = clone(activeDuplicate);
        replayReason = 'active-fingerprint';
        if (durableKey && !snapshot.idempotency[durableKey]) {
          snapshot.idempotency[durableKey] = {
            key: durableKey,
            requestHash,
            jobId: activeDuplicate.id,
            createdAt: now,
            aliasedToActiveJob: true,
          };
        }
        this.metrics.increment('submissions.fingerprintReplay');
        return;
      }

      const job = {
        id: newId('job'),
        schema: 'redfish-job@1',
        bmcId: request.bmcId,
        idempotencyKey: request.idempotencyKey,
        requestHash,
        requestFingerprint,
        request: {
          imageUri: request.imageUri,
          firmwareVersion: request.firmwareVersion,
          target: request.target,
        },
        status: JobStatus.QUEUED,
        phase: JobPhase.QUEUED,
        progress: 0,
        revision: 1,
        createdAt: now,
        updatedAt: now,
        history: [{
          seq: 1,
          at: now,
          type: 'created',
          from: null,
          to: JobStatus.QUEUED,
          reason: 'client-submit',
        }],
        cancelRequested: false,
        cancelReason: null,
        cancelRequestedAt: null,
        redfishJobId: null,
        fencingToken: 0,
        claim: null,
        recoveryCount: 0,
        claimCount: 0,
        regressionBlocked: 0,
        connectionState: 'unknown',
        lastError: null,
        terminalEvidence: null,
      };

      snapshot.jobs[job.id] = job;
      if (durableKey) {
        snapshot.idempotency[durableKey] = {
          key: durableKey,
          requestHash,
          jobId: job.id,
          createdAt: now,
        };
      }
      createdJob = clone(job);
      this.metrics.increment('submissions.created');
    });

    const job = createdJob ?? replayJob;
    return this.toDto(job, {
      idempotentReplay: Boolean(replayJob),
      replayReason,
    });
  }

  async getJob(jobId) {
    const job = await this.store.getJob(jobId);
    if (!job) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
    return this.toDto(job);
  }

  async getJobRecord(jobId) {
    const job = await this.store.getJob(jobId);
    if (!job) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
    return job;
  }

  async syncJobFromBmc(jobId, options = {}) {
    const current = await this.store.getJob(jobId);
    if (!current) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
    if (!current.redfishJobId) {
      throw new ConflictError(`任务 ${jobId} 尚未关联 Redfish Job`, 'REDFISH_JOB_MISSING');
    }

    const task = await this.#callBmc(jobId, 'sync-job', () => (
      this.bmc.getTask(current.redfishJobId)
    ));

    return this.store.transact((snapshot) => {
      const job = snapshot.jobs[jobId];
      if (!job) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
      const reconciliation = reconcileObserved(job, task, {
        at: this.now(),
        source: options.source ?? 'manual-sync',
        reason: options.reason ?? 'sync-from-bmc',
      });
      snapshot.jobs[jobId] = reconciliation.job;
      if (reconciliation.blocked) this.metrics.increment('state.regressionBlocked');
      return clone(reconciliation.job);
    });
  }

  async listJobs(filter = {}) {
    const snapshot = await this.store.readSnapshot();
    return Object.values(snapshot.jobs)
      .filter((job) => !filter.bmcId || job.bmcId === filter.bmcId)
      .filter((job) => !filter.status || job.status === filter.status)
      .sort((a, b) => a.createdAt - b.createdAt || a.id.localeCompare(b.id))
      .map((job) => this.toDto(job));
  }

  async cancelJob(jobId, reason = 'client-cancel') {
    let result;

    await this.store.transact((snapshot) => {
      const job = snapshot.jobs[jobId];
      if (!job) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);

      if (isTerminalStatus(job.status)) {
        if (job.status === JobStatus.CANCELLED) {
          result = { job: clone(job), accepted: false, duplicate: true };
          return;
        }
        throw new ConflictError(
          `任务已处于终态 ${job.status}，状态单调约束禁止取消`,
          'JOB_TERMINAL',
        );
      }

      if (job.cancelRequested) {
        result = { job: clone(job), accepted: false, duplicate: true };
        return;
      }

      const at = this.now();
      let updated = {
        ...job,
        cancelRequested: true,
        cancelReason: String(reason),
        cancelRequestedAt: at,
      };

      if (updated.status === JobStatus.QUEUED || updated.status === JobStatus.RUNNING) {
        updated = advanceJob(updated, JobStatus.CANCELLING, { at, reason }).job;
      } else {
        updated = {
          ...updated,
          revision: (updated.revision ?? 0) + 1,
          updatedAt: at,
          history: [...(updated.history ?? []), {
            seq: updated.revision,
            at,
            type: 'cancel-requested',
            reason: String(reason),
          }].slice(-100),
        };
      }

      snapshot.jobs[jobId] = updated;
      result = { job: clone(updated), accepted: true, duplicate: false };
      this.metrics.increment('cancel.requested');
    });

    return {
      ...this.toDto(result.job),
      cancelAccepted: result.accepted,
      duplicateCancel: result.duplicate,
    };
  }

  async applyOfflineEvent(event = {}) {
    const bmcId = requireString(event.bmcId ?? event.BmcId, 'bmcId');
    const reason = String(event.reason ?? event.message ?? 'bmc-offline');
    const shouldCancel = event.cancel === true
      || event.cancelJobs === true
      || event.action === 'cancel-jobs';
    const jobId = event.jobId ?? null;
    const returnedJobs = [];

    await this.store.transact((snapshot) => {
      snapshot.bmcState ??= {};
      const connection = snapshot.bmcState[bmcId] ?? {
        bmcId,
        online: true,
        restartCount: 0,
      };
      connection.online = false;
      connection.lastOfflineAt = this.now();
      connection.lastReason = reason;
      snapshot.bmcState[bmcId] = connection;

      const targets = [];
      if (jobId) {
        const job = snapshot.jobs[jobId];
        if (!job) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
        if (!isTerminalStatus(job.status)) targets.push(job);
      } else {
        for (const job of Object.values(snapshot.jobs)) {
          if (job.bmcId === bmcId && !isTerminalStatus(job.status)) targets.push(job);
        }
      }

      const at = this.now();
      for (const job of targets) {
        let updated = {
          ...job,
          connectionState: 'offline',
          lastOfflineAt: at,
          lastError: reason,
          revision: (job.revision ?? 0) + 1,
          updatedAt: at,
          history: [...(job.history ?? []), {
            seq: (job.revision ?? 0) + 1,
            at,
            type: 'offline-event',
            reason,
          }].slice(-100),
        };

        if (shouldCancel && !updated.cancelRequested) {
          updated.cancelRequested = true;
          updated.cancelReason = `offline:${reason}`;
          updated.cancelRequestedAt = at;
          if (updated.status === JobStatus.QUEUED || updated.status === JobStatus.RUNNING) {
            updated = advanceJob(updated, JobStatus.CANCELLING, {
              at,
              reason: `offline:${reason}`,
            }).job;
          }
        }

        snapshot.jobs[updated.id] = updated;
        returnedJobs.push(clone(updated));
      }

      this.metrics.increment('offline.events');
    });

    return {
      bmcId,
      online: false,
      jobs: returnedJobs.map((job) => this.toDto(job)),
    };
  }

  async markBmcOnline(bmcId, options = {}) {
    await this.store.transact((snapshot) => {
      snapshot.bmcState ??= {};
      const connection = snapshot.bmcState[bmcId] ?? { bmcId, online: true, restartCount: 0 };
      connection.online = true;
      connection.lastOnlineAt = this.now();
      if (options.restarted) connection.restartCount = (connection.restartCount ?? 0) + 1;
      snapshot.bmcState[bmcId] = connection;
    });
  }

  async recoverAll(options = {}) {
    const snapshot = await this.store.readSnapshot();
    const jobs = Object.values(snapshot.jobs)
      .filter((job) => !options.bmcId || job.bmcId === options.bmcId)
      .sort((a, b) => a.createdAt - b.createdAt || a.id.localeCompare(b.id));

    const results = [];
    for (const job of jobs) {
      results.push(await this.recoverJob(job.id, options));
    }
    return results;
  }

  async recoverJob(jobId, options = {}) {
    const existingRun = this.activeRuns.get(jobId);
    if (existingRun) return existingRun;

    const run = this.#recoverJobOnce(jobId, options).finally(() => {
      this.activeRuns.delete(jobId);
    });
    this.activeRuns.set(jobId, run);
    return run;
  }

  async #recoverJobOnce(jobId, options = {}) {
    const claimResult = await this.claimJob(jobId, options);

    if (claimResult.outcome === 'terminal') {
      this.metrics.increment('recovery.terminalSkipped');
      return {
        outcome: 'terminal',
        job: claimResult.job,
        claim: null,
        reusedExisting: Boolean(claimResult.job.redfishJobId),
      };
    }

    if (claimResult.outcome === 'claimed-by-other') {
      this.metrics.increment('recovery.observer');
      return {
        outcome: 'claimed-by-other',
        job: claimResult.job,
        claim: claimResult.claim,
        reusedExisting: Boolean(claimResult.job.redfishJobId),
      };
    }

    const claim = claimResult.claim;
    const reusedExisting = Boolean(claimResult.job.redfishJobId);
    if (reusedExisting) this.metrics.increment('recovery.reuseAttempts');

    try {
      const job = await this.#executeClaimedJob(jobId, claim);
      if (reusedExisting && job.redfishJobId) {
        this.metrics.increment('recovery.reuseSucceeded');
      }
      this.metrics.increment(`job.terminal.${job.status}`);
      return {
        outcome: job.status === JobStatus.SUCCEEDED
          ? 'succeeded'
          : job.status === JobStatus.CANCELLED
            ? 'cancelled'
            : 'failed',
        job,
        claim,
        reusedExisting,
      };
    } catch (error) {
      this.metrics.increment('recovery.executionErrors');
      throw error;
    }
  }

  async claimJob(jobId, options = {}) {
    const executorId = options.executorId ?? this.executorId;
    const leaseTtlMs = Number(options.leaseTtlMs ?? this.leaseTtlMs);

    return this.store.transact((snapshot) => {
      const current = snapshot.jobs[jobId];
      if (!current) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);

      if (isTerminalStatus(current.status)) {
        return { outcome: 'terminal', job: clone(current), claim: null };
      }

      const existingClaim = current.claim;
      const leaseActive = Boolean(existingClaim && Number(existingClaim.leaseExpiresAt) > this.now());

      if (leaseActive && existingClaim.ownerExecutorId !== executorId) {
        return {
          outcome: 'claimed-by-other',
          job: clone(current),
          claim: clone(existingClaim),
        };
      }

      if (leaseActive && existingClaim.ownerExecutorId === executorId) {
        return {
          outcome: 'already-owned',
          job: clone(current),
          claim: clone(existingClaim),
        };
      }

      const at = this.now();
      const token = (Number(current.fencingToken) || 0) + 1;
      const claim = {
        ownerExecutorId: executorId,
        fencingToken: token,
        claimedAt: at,
        leaseExpiresAt: at + leaseTtlMs,
        leaseVersion: (existingClaim?.leaseVersion ?? 0) + 1,
      };

      let updated = {
        ...current,
        fencingToken: token,
        claim,
        claimCount: (current.claimCount ?? 0) + 1,
        updatedAt: at,
      };
      if (current.redfishJobId) {
        updated.recoveryCount = (current.recoveryCount ?? 0) + 1;
      }

      if (updated.status === JobStatus.QUEUED) {
        updated = advanceJob(updated, JobStatus.RUNNING, {
          at,
          reason: `executor-claim:${executorId}`,
        }).job;
      } else {
        updated.revision = (updated.revision ?? 0) + 1;
        updated.history = [...(updated.history ?? []), {
          seq: updated.revision,
          at,
          type: 'executor-claim',
          executorId,
          fencingToken: token,
        }].slice(-100);
      }

      snapshot.jobs[jobId] = updated;
      this.metrics.increment(current.redfishJobId ? 'recovery.claimsExisting' : 'execution.claimsNew');
      return { outcome: 'claimed', job: clone(updated), claim: clone(claim) };
    });
  }

  async renewClaim(jobId, claim) {
    return this.store.transact((snapshot) => {
      const job = snapshot.jobs[jobId];
      if (!job) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
      if (!job.claim
        || job.claim.fencingToken !== claim.fencingToken
        || job.claim.ownerExecutorId !== claim.ownerExecutorId) {
        throw new LeaseLostError(jobId);
      }

      const at = this.now();
      const nextClaim = {
        ...job.claim,
        leaseExpiresAt: at + this.leaseTtlMs,
        renewedAt: at,
        leaseVersion: (job.claim.leaseVersion ?? 1) + 1,
      };
      const updated = {
        ...job,
        claim: nextClaim,
        revision: (job.revision ?? 0) + 1,
        updatedAt: at,
      };
      snapshot.jobs[jobId] = updated;
      return { job: clone(updated), claim: clone(nextClaim) };
    });
  }

  #assertClaim(job, claim) {
    if (!job.claim
      || job.claim.fencingToken !== claim.fencingToken
      || job.claim.ownerExecutorId !== claim.ownerExecutorId) {
      throw new LeaseLostError(job.id);
    }
    if (Number(job.claim.leaseExpiresAt) <= this.now()) {
      throw new LeaseLostError(job.id, '任务租约已经过期');
    }
  }

  async #executeClaimedJob(jobId, initialClaim) {
    let claim = initialClaim;
    let job = await this.store.getJob(jobId);
    this.#assertClaim(job, claim);

    let polls = 0;
    let lastRenewAt = this.now();

    for (;;) {
      job = await this.store.getJob(jobId);
      this.#assertClaim(job, claim);

      if (isTerminalStatus(job.status)) return job;

      if (job.cancelRequested) {
        return this.#cancelClaimedJob(job, claim);
      }

      if (polls >= this.maxPolls) {
        throw new Error(`Redfish Job ${jobId} 轮询次数超过上限 ${this.maxPolls}`);
      }

      if (this.now() - lastRenewAt > this.leaseTtlMs / 3) {
        const renewed = await this.renewClaim(jobId, claim);
        claim = renewed.claim;
        lastRenewAt = this.now();
      }

      if (!job.redfishJobId) {
        job = await this.#createRedfishJob(job, claim);
      } else {
        const task = await this.#callBmc(job.id, 'get-task', () => (
          this.bmc.getTask(job.redfishJobId)
        ));
        job = await this.#observeTask(job.id, task, {
          claim,
          source: 'poll',
          reason: 'redfish-poll',
        });
      }

      polls += 1;
      if (isTerminalStatus(job.status)) return job;
      await this.sleep(this.pollIntervalMs);
    }
  }

  async #createRedfishJob(job, claim) {
    const input = job.request;
    const created = await this.#callBmc(job.id, 'create-update', () => (
      this.bmc.createFirmwareUpdate({
        imageUri: input.imageUri,
        firmwareVersion: input.firmwareVersion,
        target: input.target,
        idempotencyKey: `redfish-update:${job.id}`,
        fencingToken: claim.fencingToken,
      })
    ));

    return this.#observeTask(job.id, created.task, {
      claim,
      source: created.duplicate ? 'idempotent-create-replay' : 'create',
      reason: 'redfish-job-created',
      patch: {
        bmcCreateDuplicate: Boolean(created.duplicate),
      },
    });
  }

  async #cancelClaimedJob(job, claim) {
    if (!job.redfishJobId) {
      return this.#finalizeLocally(job.id, JobStatus.CANCELLED, claim, {
        reason: 'cancel-before-redfish-job-created',
        evidence: { source: 'local-cancel' },
      });
    }

    await this.#callBmc(job.id, 'cancel-task', () => (
      this.bmc.cancelTask(job.redfishJobId, { fencingToken: claim.fencingToken })
    ));

    let observed = await this.#observeTask(
      job.id,
      {
        id: job.redfishJobId,
        taskState: 'Cancelled',
        progress: job.progress,
        stage: JobPhase.CANCELING,
      },
      { claim, source: 'cancel-ack', reason: 'redfish-cancel-accepted' },
    );

    let polls = 0;
    while (!isTerminalStatus(observed.status)) {
      if (polls >= this.maxPolls) {
        throw new Error(`Redfish Job ${job.id} 取消后轮询超过上限 ${this.maxPolls}`);
      }
      const task = await this.#callBmc(job.id, 'cancel-poll', () => (
        this.bmc.getTask(job.redfishJobId)
      ));
      observed = await this.#observeTask(job.id, task, {
        claim,
        source: 'cancel-poll',
        reason: 'redfish-cancel-poll',
      });
      polls += 1;
      await this.sleep(this.pollIntervalMs);
    }

    return observed;
  }

  async #observeTask(jobId, task, options) {
    const { claim, source, reason, patch } = options;
    return this.store.transact((snapshot) => {
      const current = snapshot.jobs[jobId];
      if (!current) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
      this.#assertClaim(current, claim);

      const reconciliation = reconcileObserved(current, task, {
        at: this.now(),
        source,
        reason,
      });
      let updated = reconciliation.job;
      if (patch) updated = { ...updated, ...patch };
      snapshot.jobs[jobId] = updated;

      if (reconciliation.blocked) {
        this.metrics.increment('state.regressionBlocked');
      }
      if (isTerminalStatus(updated.status)) {
        this.metrics.increment(`state.terminal.${updated.status}`);
      }
      return clone(updated);
    });
  }

  async #finalizeLocally(jobId, status, claim, options = {}) {
    return this.store.transact((snapshot) => {
      const current = snapshot.jobs[jobId];
      if (!current) throw new NotFoundError(`Redfish Job 不存在: ${jobId}`);
      this.#assertClaim(current, claim);

      const advanced = advanceJob(current, status, {
        at: this.now(),
        reason: options.reason ?? 'local-finalize',
        evidence: options.evidence,
      });
      snapshot.jobs[jobId] = advanced.job;
      return clone(advanced.job);
    });
  }

  async #callBmc(jobId, label, operation) {
    let attempt = 0;
    for (;;) {
      try {
        return await operation();
      } catch (error) {
        if (!isTransientBmcError(error) || attempt >= this.maxTransientErrors) {
          throw error;
        }
        attempt += 1;
        this.metrics.increment(`bmc.transientRetry.${label}`);
        await this.sleep(this.retryDelayMs * attempt);
      }
    }
  }

  toDto(job, extra = {}) {
    if (!job) return null;
    return {
      id: job.id,
      jobId: job.id,
      '@odata.type': '#Task.v1_7_0.Task',
      '@odata.id': `/redfish/v1/TaskService/Tasks/${job.id}`,
      name: `Redfish firmware job ${job.id}`,
      status: job.status,
      state: job.status,
      taskState: statusToRedfishTaskState(job.status),
      phase: job.phase,
      progress: job.progress ?? 0,
      bmcId: job.bmcId,
      redfishJobId: job.redfishJobId ?? null,
      redfishTaskLocation: job.redfishJobId
        ? `/redfish/v1/TaskService/Tasks/${job.redfishJobId}`
        : null,
      idempotencyKey: job.idempotencyKey ?? null,
      cancelRequested: Boolean(job.cancelRequested),
      connectionState: job.connectionState ?? 'unknown',
      revision: job.revision ?? 0,
      fencingToken: job.fencingToken ?? 0,
      executorId: job.claim?.ownerExecutorId ?? null,
      leaseExpiresAt: job.claim?.leaseExpiresAt ?? null,
      recoveryCount: job.recoveryCount ?? 0,
      claimCount: job.claimCount ?? 0,
      regressionBlocked: job.regressionBlocked ?? 0,
      createdAt: job.createdAt,
      updatedAt: job.updatedAt,
      terminalAt: job.terminalAt ?? null,
      lastError: job.lastError ?? null,
      request: job.request ?? null,
      ...extra,
    };
  }
}
