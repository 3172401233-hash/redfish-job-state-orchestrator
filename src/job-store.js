import fs from 'node:fs/promises';
import fssync from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { withFileLock } from './file-lock.js';

export const STORE_SCHEMA = 'redfish-job-store@1';

export function createSnapshot() {
  return {
    schema: STORE_SCHEMA,
    version: 1,
    jobs: {},
    idempotency: {},
    bmcState: {},
    metrics: {},
  };
}

function cloneJson(value) {
  return structuredClone(value);
}

const processLocks = new Map();

function withProcessLock(file, operation) {
  const previous = processLocks.get(file) ?? Promise.resolve();
  const run = previous.then(operation, operation);
  processLocks.set(file, run.catch(() => {}));
  return run;
}

export class MemoryJobStore {
  constructor(snapshot = createSnapshot()) {
    this.snapshot = snapshot;
  }

  async readSnapshot() {
    return cloneJson(this.snapshot);
  }

  async transact(operation) {
    return operation(this.snapshot);
  }

  async getJob(jobId) {
    const job = this.snapshot.jobs[jobId];
    return job ? cloneJson(job) : null;
  }
}

export class JsonJobStore {
  constructor(options = {}) {
    if (!options.file) {
      throw new Error('JsonJobStore requires options.file');
    }
    this.file = path.resolve(options.file);
    this.lockPath = `${this.file}.lock`;
    this.lockOptions = options.lock ?? {};
    this.tmpCounter = 0;
    fssync.mkdirSync(path.dirname(this.file), { recursive: true });
  }

  async readSnapshot() {
    try {
      const raw = await fs.readFile(this.file, 'utf8');
      const parsed = JSON.parse(raw);
      return {
        ...createSnapshot(),
        ...parsed,
        jobs: parsed.jobs ?? {},
        idempotency: parsed.idempotency ?? {},
        bmcState: parsed.bmcState ?? {},
        metrics: parsed.metrics ?? {},
      };
    } catch (error) {
      if (error.code === 'ENOENT') return createSnapshot();
      throw error;
    }
  }

  async writeSnapshot(snapshot) {
    const tmpFile = `${this.file}.tmp-${process.pid}-${++this.tmpCounter}-${randomUUID()}`;
    await fs.writeFile(tmpFile, JSON.stringify(snapshot, null, 2), 'utf8');
    await fs.rename(tmpFile, this.file);
  }

  async transact(operation) {
    return withProcessLock(this.file, () => this.#transactWithFileLock(operation));
  }

  async #transactWithFileLock(operation) {
    return withFileLock(this.lockPath, async () => {
      const snapshot = await this.readSnapshot();
      const result = await operation(snapshot);
      await this.writeSnapshot(snapshot);
      return result;
    }, this.lockOptions);
  }

  async getJob(jobId) {
    const snapshot = await this.readSnapshot();
    const job = snapshot.jobs[jobId];
    return job ? cloneJson(job) : null;
  }
}
