import { LatencyStats } from './metrics.js';

export class ControlPlane {
  constructor(orchestrator, options = {}) {
    this.orchestrator = orchestrator;
    this.latency = options.latency ?? new LatencyStats(options.maxSamples ?? 5000);
    this.methodLatency = new Map();
  }

  async #measure(method, operation) {
    const startedAt = performance.now();
    try {
      return await operation();
    } finally {
      const durationMs = performance.now() - startedAt;
      this.latency.record(durationMs);
      if (!this.methodLatency.has(method)) {
        this.methodLatency.set(method, new LatencyStats());
      }
      this.methodLatency.get(method).record(durationMs);
    }
  }

  async submitUpdate(request = {}, headers = {}) {
    const idempotencyKey = headers['idempotency-key']
      ?? headers['Idempotency-Key']
      ?? request.idempotencyKey
      ?? null;
    return this.#measure('submitUpdate', () => this.orchestrator.submitUpdate({
      ...request,
      idempotencyKey,
    }));
  }

  async getJob(jobId) {
    return this.#measure('getJob', () => this.orchestrator.getJob(jobId));
  }

  async cancelJob(jobId, reason) {
    return this.#measure('cancelJob', () => this.orchestrator.cancelJob(jobId, reason));
  }

  async listJobs(filter) {
    return this.#measure('listJobs', () => this.orchestrator.listJobs(filter));
  }

  async recoverAll(options) {
    return this.#measure('recoverAll', () => this.orchestrator.recoverAll(options));
  }

  latencyReport() {
    return {
      overall: this.latency.snapshot(),
      byMethod: Object.fromEntries(
        [...this.methodLatency.entries()].map(([method, stats]) => [method, stats.snapshot()]),
      ),
    };
  }
}
