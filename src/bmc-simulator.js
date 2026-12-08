import {
  BmcUnavailableError,
  IdempotencyConflictError,
  NotFoundError,
  StaleFencingTokenError,
} from './errors.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function headerValue(headers, name) {
  const wanted = name.toLowerCase();
  const entry = Object.entries(headers ?? {}).find(([key]) => key.toLowerCase() === wanted);
  return entry?.[1] ?? null;
}

function fingerprintUpdate(body = {}) {
  return JSON.stringify({
    ImageURI: body.ImageURI ?? body.imageUri ?? null,
    FirmwareVersion: body.FirmwareVersion ?? body.firmwareVersion ?? null,
    Target: body.Target ?? body.target ?? null,
  });
}

export class RedfishBmcSimulator {
  constructor(options = {}) {
    this.now = options.now ?? (() => Date.now());
    this.latencyMs = options.latencyMs ?? 0;
    this.online = true;
    this.restartCount = 0;
    this.lastRestartAt = null;
    this.jobs = new Map();
    this.updateRequests = new Map();
    this.updateStarts = [];
    this.failureQueue = [];
    this.sequence = 0;
  }

  async request(request = {}) {
    if (this.latencyMs > 0) await sleep(this.latencyMs);

    const failure = this.failureQueue.shift();
    if (failure) {
      failure.remaining -= 1;
      if (failure.remaining > 0) this.failureQueue.unshift(failure);
      throw failure.error ?? new BmcUnavailableError('BMC 模拟临时故障');
    }

    if (this.online === false) {
      throw new BmcUnavailableError('BMC 处于离线/重启状态');
    }

    const method = String(request.method ?? 'GET').toUpperCase();
    const url = new URL(request.path ?? '/', 'http://redfish-bmc.invalid');
    const pathname = url.pathname;

    if (method === 'POST' && pathname === '/redfish/v1/UpdateService/update') {
      return this.#createUpdate(request.headers, request.body);
    }

    const taskMatch = pathname.match(/^\/redfish\/v1\/TaskService\/Tasks\/([^/]+)$/);
    if (method === 'GET' && taskMatch) {
      return this.#getTask(decodeURIComponent(taskMatch[1]));
    }

    const cancelMatch = pathname.match(/^\/redfish\/v1\/TaskService\/Tasks\/([^/]+)\/Cancel$/);
    if (method === 'POST' && cancelMatch) {
      return this.#cancelTask(decodeURIComponent(cancelMatch[1]), request.headers);
    }

    throw new NotFoundError(`BMC 模拟未实现路由: ${method} ${pathname}`);
  }

  failNextRequests(count = 1, error) {
    this.failureQueue.push({
      remaining: count,
      error: error ?? new BmcUnavailableError('BMC 暂时不可用'),
    });
  }

  setOnline(online) {
    this.online = Boolean(online);
  }

  restart() {
    this.restartCount += 1;
    this.lastRestartAt = this.now();
    for (const task of this.jobs.values()) {
      if (task.taskState !== 'Completed' && task.taskState !== 'Cancelled' && task.taskState !== 'Exception') {
        task.stage = 'bmc-restart';
        task.progressPercent = Math.min(task.progressPercent, 20);
        task.stepIndex = 0;
        task.progressSteps = [60, 80, 100];
        task.events.push({ at: this.now(), type: 'bmc-restart', restartCount: this.restartCount });
        task.updatedAt = this.now();
      }
    }
    return this.restartCount;
  }

  async reboot({ downtimeMs = 0 } = {}) {
    this.online = false;
    this.restart();
    if (downtimeMs > 0) await sleep(downtimeMs);
    this.online = true;
    return this.restartCount;
  }

  seedRunningTask(options = {}) {
    const id = options.id ?? `redfish-job-seed-${++this.sequence}`;
    if (this.jobs.has(id)) throw new Error(`BMC 任务已存在: ${id}`);
    const now = this.now();
    const task = {
      id,
      taskState: 'Running',
      taskStatus: 'OK',
      progressPercent: options.progress ?? 40,
      stage: options.stage ?? 'flashing',
      imageUri: options.imageUri ?? 'redfish://firmware/seed-1.0.0.pkg',
      firmwareVersion: options.firmwareVersion ?? '1.0.0',
      target: options.target ?? '/redfish/v1/Systems/1',
      updateKey: options.updateKey ?? null,
      acceptedFencingToken: options.fencingToken ?? 1,
      createdAt: now,
      updatedAt: now,
      pollCount: 0,
      stepIndex: 0,
      progressSteps: options.progressSteps ?? [60, 80, 100],
      events: [{ at: now, type: 'seeded' }],
    };
    this.jobs.set(id, task);
    if (task.updateKey) {
      this.updateRequests.set(task.updateKey, {
        taskId: id,
        requestFingerprint: fingerprintUpdate({
          ImageURI: task.imageUri,
          FirmwareVersion: task.firmwareVersion,
          Target: task.target,
        }),
      });
    }
    return this.#taskDto(task);
  }

  getTaskRecord(id) {
    return this.jobs.get(id) ?? null;
  }

  #createUpdate(headers, body) {
    const key = headerValue(headers, 'idempotency-key');
    const fingerprint = fingerprintUpdate(body);
    const token = Number(headerValue(headers, 'x-fencing-token') ?? 0);

    if (key && this.updateRequests.has(key)) {
      const record = this.updateRequests.get(key);
      if (record.requestFingerprint !== fingerprint) {
        throw new IdempotencyConflictError(key);
      }
      const existing = this.jobs.get(record.taskId);
      if (!existing) throw new NotFoundError(`幂等记录指向的任务不存在: ${record.taskId}`);
      if (Number.isInteger(token) && token < existing.acceptedFencingToken) {
        throw new StaleFencingTokenError(existing.id, existing.acceptedFencingToken, token);
      }
      if (Number.isInteger(token) && token > existing.acceptedFencingToken) {
        existing.acceptedFencingToken = token;
      }
      return {
        status: 200,
        headers: { Location: `/redfish/v1/TaskService/Tasks/${existing.id}` },
        body: { ...this.#taskDto(existing), duplicate: true },
        duplicate: true,
      };
    }

    const id = `redfish-job-${String(++this.sequence).padStart(6, '0')}`;
    const now = this.now();
    const task = {
      id,
      taskState: 'Running',
      taskStatus: 'OK',
      progressPercent: 8,
      stage: JobStage.UPLOADING,
      imageUri: body.ImageURI ?? body.imageUri ?? null,
      firmwareVersion: body.FirmwareVersion ?? body.firmwareVersion ?? null,
      target: body.Target ?? body.target ?? null,
      updateKey: key,
      acceptedFencingToken: Number.isInteger(token) ? token : 0,
      createdAt: now,
      updatedAt: now,
      pollCount: 0,
      stepIndex: 0,
      progressSteps: [25, 50, 75, 100],
      events: [{ at: now, type: 'created' }],
    };
    this.jobs.set(id, task);
    if (key) this.updateRequests.set(key, { taskId: id, requestFingerprint: fingerprint });
    this.updateStarts.push({ taskId: id, key, token, at: now, fingerprint });
    return {
      status: 202,
      headers: { Location: `/redfish/v1/TaskService/Tasks/${id}` },
      body: this.#taskDto(task),
    };
  }

  #getTask(id) {
    const task = this.jobs.get(id);
    if (!task) throw new NotFoundError(`Redfish Task 不存在: ${id}`);
    this.#advance(task);
    return { status: 200, headers: {}, body: this.#taskDto(task) };
  }

  #cancelTask(id, headers) {
    const task = this.jobs.get(id);
    if (!task) throw new NotFoundError(`Redfish Task 不存在: ${id}`);
    const token = Number(headerValue(headers, 'x-fencing-token') ?? 0);
    if (Number.isInteger(token) && token > 0 && token < task.acceptedFencingToken) {
      throw new StaleFencingTokenError(id, task.acceptedFencingToken, token);
    }
    if (Number.isInteger(token) && token > task.acceptedFencingToken) {
      task.acceptedFencingToken = token;
    }

    if (task.taskState !== 'Completed' && task.taskState !== 'Cancelled' && task.taskState !== 'Exception') {
      task.taskState = 'Cancelled';
      task.taskStatus = 'OK';
      task.stage = JobStage.CANCELLED;
      task.updatedAt = this.now();
      task.events.push({ at: this.now(), type: 'cancelled' });
    }
    return { status: 200, headers: {}, body: this.#taskDto(task) };
  }

  #advance(task) {
    if (['Completed', 'Cancelled', 'Exception'].includes(task.taskState)) return;
    task.pollCount += 1;

    if (task.stage === JobStage.BMC_RESTART) {
      task.stage = JobStage.VERIFYING;
      task.progressPercent = Math.max(task.progressPercent, 60);
      task.progressSteps = [80, 100];
      task.stepIndex = 0;
    }

    if (task.stepIndex < task.progressSteps.length) {
      task.progressPercent = task.progressSteps[task.stepIndex];
      task.stepIndex += 1;
    }

    if (task.progressPercent >= 100) {
      task.taskState = 'Completed';
      task.taskStatus = 'OK';
      task.stage = JobStage.COMPLETED;
      task.completedAt = this.now();
      task.events.push({ at: this.now(), type: 'completed' });
    }
    task.updatedAt = this.now();
    if (task.events.length < 80) {
      task.events.push({ at: this.now(), type: 'poll', progress: task.progressPercent });
    }
  }

  #taskDto(task) {
    return {
      '@odata.type': '#Task.v1_7_0.Task',
      '@odata.id': `/redfish/v1/TaskService/Tasks/${task.id}`,
      Id: task.id,
      Name: `Firmware update ${task.firmwareVersion ?? 'unknown'}`,
      TaskState: task.taskState,
      TaskStatus: task.taskStatus,
      PercentComplete: task.progressPercent,
      Stage: task.stage,
      ImageURI: task.imageUri,
      FirmwareVersion: task.firmwareVersion,
      Target: task.target,
      RestartCount: this.restartCount,
      Oem: {
        updateKey: task.updateKey,
        acceptedFencingToken: task.acceptedFencingToken,
        pollCount: task.pollCount,
      },
    };
  }
}

const JobStage = Object.freeze({
  UPLOADING: 'uploading',
  FLASHING: 'flashing',
  BMC_RESTART: 'bmc-restart',
  VERIFYING: 'verifying',
  CANCELLED: 'cancelled',
  COMPLETED: 'completed',
});
