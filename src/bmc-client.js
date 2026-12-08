import { BmcQuotaGovernor, NullQuota } from './quota.js';
import { RedfishBmcSimulator } from './bmc-simulator.js';

export function mapRedfishTask(body = {}) {
  const id = body.Id ?? body.id ?? null;
  const progressValue = body.PercentComplete ?? body.progress ?? 0;
  return {
    id,
    redfishJobId: id,
    taskState: body.TaskState ?? body.taskState ?? 'Running',
    taskStatus: body.TaskStatus ?? body.taskStatus ?? 'OK',
    progress: Number.isFinite(Number(progressValue)) ? Number(progressValue) : 0,
    stage: body.Stage ?? body.stage ?? null,
    imageUri: body.ImageURI ?? body.imageUri ?? null,
    firmwareVersion: body.FirmwareVersion ?? body.firmwareVersion ?? null,
    target: body.Target ?? body.target ?? null,
    duplicate: Boolean(body.duplicate),
    raw: body,
  };
}

export class BmcApiClient {
  constructor(options = {}) {
    this.transport = options.transport ?? new RedfishBmcSimulator();
    this.quota = options.quota ?? new BmcQuotaGovernor({
      requestsPerSecond: options.requestsPerSecond ?? 1000,
      burst: options.burst ?? 1000,
      maxConcurrent: options.maxConcurrent ?? 16,
    });
    this.stats = { requests: 0, success: 0, errors: 0 };
  }

  async request(method, path, requestOptions = {}) {
    this.stats.requests += 1;
    await this.quota.acquire();
    try {
      const response = await this.transport.request({
        method,
        path,
        headers: requestOptions.headers ?? {},
        body: requestOptions.body ?? null,
      });
      this.stats.success += 1;
      return response;
    } catch (error) {
      this.stats.errors += 1;
      throw error;
    } finally {
      this.quota.release();
    }
  }

  async createFirmwareUpdate(input) {
    const response = await this.request('POST', '/redfish/v1/UpdateService/update', {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': input.idempotencyKey,
        'X-Fencing-Token': String(input.fencingToken ?? 0),
      },
      body: {
        ImageURI: input.imageUri,
        FirmwareVersion: input.firmwareVersion,
        Target: input.target ?? null,
      },
    });
    return {
      status: response.status,
      headers: response.headers ?? {},
      duplicate: Boolean(response.duplicate ?? response.body?.duplicate),
      task: mapRedfishTask(response.body),
    };
  }

  async getTask(taskId) {
    const response = await this.request(
      'GET',
      `/redfish/v1/TaskService/Tasks/${encodeURIComponent(taskId)}`,
    );
    return mapRedfishTask(response.body);
  }

  async cancelTask(taskId, options = {}) {
    const response = await this.request(
      'POST',
      `/redfish/v1/TaskService/Tasks/${encodeURIComponent(taskId)}/Cancel`,
      {
        headers: {
          'Content-Type': 'application/json',
          'X-Fencing-Token': String(options.fencingToken ?? 0),
        },
        body: {},
      },
    );
    return mapRedfishTask(response.body);
  }

  quotaSnapshot() {
    return this.quota.snapshot?.() ?? { enabled: false };
  }
}

export { BmcQuotaGovernor, NullQuota, RedfishBmcSimulator };
