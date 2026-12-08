import { InvalidTransitionError } from './errors.js';

export const JobStatus = Object.freeze({
  QUEUED: 'queued',
  RUNNING: 'running',
  CANCELLING: 'cancelling',
  SUCCEEDED: 'succeeded',
  FAILED: 'failed',
  CANCELLED: 'cancelled',
});

export const JobPhase = Object.freeze({
  CREATED: 'created',
  QUEUED: 'queued',
  UPLOADING: 'uploading',
  FLASHING: 'flashing',
  BMC_RESTART: 'bmc-restart',
  VERIFYING: 'verifying',
  CANCELING: 'canceling',
  COMPLETED: 'completed',
  FAILED: 'failed',
  CANCELLED: 'cancelled',
});

export const TERMINAL_STATUSES = Object.freeze(new Set([
  JobStatus.SUCCEEDED,
  JobStatus.FAILED,
  JobStatus.CANCELLED,
]));

export const TRANSITIONS = Object.freeze({
  [JobStatus.QUEUED]: new Set([
    JobStatus.RUNNING,
    JobStatus.CANCELLING,
    JobStatus.SUCCEEDED,
    JobStatus.FAILED,
    JobStatus.CANCELLED,
  ]),
  [JobStatus.RUNNING]: new Set([
    JobStatus.CANCELLING,
    JobStatus.SUCCEEDED,
    JobStatus.FAILED,
    JobStatus.CANCELLED,
  ]),
  [JobStatus.CANCELLING]: new Set([
    JobStatus.CANCELLED,
    JobStatus.SUCCEEDED,
    JobStatus.FAILED,
  ]),
  [JobStatus.SUCCEEDED]: new Set(),
  [JobStatus.FAILED]: new Set(),
  [JobStatus.CANCELLED]: new Set(),
});

const REDFISH_STATE_TO_STATUS = Object.freeze({
  New: JobStatus.QUEUED,
  Starting: JobStatus.RUNNING,
  Running: JobStatus.RUNNING,
  Suspending: JobStatus.CANCELLING,
  Suspended: JobStatus.CANCELLED,
  Interrupted: JobStatus.FAILED,
  Completed: JobStatus.SUCCEEDED,
  Exception: JobStatus.FAILED,
  Cancelled: JobStatus.CANCELLED,
  Canceled: JobStatus.CANCELLED,
});

const STATUS_TO_REDFISH_STATE = Object.freeze({
  [JobStatus.QUEUED]: 'New',
  [JobStatus.RUNNING]: 'Running',
  [JobStatus.CANCELLING]: 'Suspending',
  [JobStatus.SUCCEEDED]: 'Completed',
  [JobStatus.FAILED]: 'Exception',
  [JobStatus.CANCELLED]: 'Cancelled',
});

export function isTerminalStatus(status) {
  return TERMINAL_STATUSES.has(status);
}

export function canTransition(from, to) {
  return from === to || Boolean(TRANSITIONS[from]?.has(to));
}

export function assertTransition(from, to) {
  if (!canTransition(from, to)) {
    throw new InvalidTransitionError(from, to);
  }
}

export function mapRedfishTaskState(taskState) {
  if (taskState == null) return null;
  return REDFISH_STATE_TO_STATUS[String(taskState).trim()] ?? null;
}

export function statusToRedfishTaskState(status) {
  return STATUS_TO_REDFISH_STATE[status] ?? 'Running';
}

function appendHistory(job, event) {
  return [...(job.history ?? []), event].slice(-100);
}

export function advanceJob(job, nextStatus, options = {}) {
  if (job.status === nextStatus) {
    return { job, changed: false };
  }
  assertTransition(job.status, nextStatus);

  const at = options.at ?? Date.now();
  const event = {
    seq: (job.revision ?? 0) + 1,
    at,
    type: 'status-transition',
    from: job.status,
    to: nextStatus,
    reason: options.reason ?? null,
    ...(options.details ?? {}),
  };

  const nextJob = {
    ...job,
    status: nextStatus,
    revision: (job.revision ?? 0) + 1,
    updatedAt: at,
    history: appendHistory(job, event),
  };

  if (isTerminalStatus(nextStatus)) {
    nextJob.terminalAt = at;
    if (options.evidence) {
      nextJob.terminalEvidence = options.evidence;
    }
  }

  return { job: nextJob, changed: true, event };
}

function clampProgress(value) {
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return undefined;
  return Math.min(100, Math.max(0, Math.round(numeric)));
}

export function reconcileObserved(job, observed = {}, options = {}) {
  const at = options.at ?? Date.now();
  const source = options.source ?? 'bmc';
  const observedStatus = observed.status ?? mapRedfishTaskState(observed.taskState);
  const progress = clampProgress(observed.progress);

  const patches = {
    updatedAt: at,
    lastObservedAt: at,
  };
  if (progress !== undefined) patches.progress = progress;
  if (observed.stage) patches.phase = observed.stage;
  if (observed.redfishJobId || observed.id) patches.redfishJobId = observed.redfishJobId ?? observed.id;

  if (isTerminalStatus(job.status)) {
    if (observedStatus && observedStatus !== job.status) {
      const event = {
        seq: (job.revision ?? 0) + 1,
        at,
        type: 'status-regression-blocked',
        source,
        from: job.status,
        observed: observedStatus,
        observedTaskState: observed.taskState ?? null,
      };
      return {
        job: {
          ...job,
          ...patches,
          regressionBlocked: (job.regressionBlocked ?? 0) + 1,
          revision: (job.revision ?? 0) + 1,
          history: appendHistory(job, event),
        },
        blocked: true,
        changed: false,
      };
    }

    return {
      job: {
        ...job,
        ...patches,
        ...(observed.evidence ? { terminalEvidence: observed.evidence } : {}),
      },
      blocked: false,
      changed: false,
    };
  }

  let target = observedStatus ?? job.status;
  if (job.status === JobStatus.CANCELLING && !isTerminalStatus(target)) {
    target = JobStatus.CANCELLING;
  }
  if (
    job.cancelRequested
    && (job.status === JobStatus.QUEUED || job.status === JobStatus.RUNNING)
    && !isTerminalStatus(target)
  ) {
    target = JobStatus.CANCELLING;
  }

  if (target === job.status) {
    return { job: { ...job, ...patches }, blocked: false, changed: false };
  }

  if (!canTransition(job.status, target)) {
    const event = {
      seq: (job.revision ?? 0) + 1,
      at,
      type: 'illegal-observation-blocked',
      source,
      from: job.status,
      observed: target,
    };
    return {
      job: {
        ...job,
        ...patches,
        regressionBlocked: (job.regressionBlocked ?? 0) + 1,
        revision: (job.revision ?? 0) + 1,
        history: appendHistory(job, event),
      },
      blocked: true,
      changed: false,
    };
  }

  const advanced = advanceJob({ ...job, ...patches }, target, {
    at,
    reason: options.reason ?? 'bmc-observation',
    evidence: observed.evidence,
    details: { source },
  });

  return { job: advanced.job, blocked: false, changed: advanced.changed };
}
