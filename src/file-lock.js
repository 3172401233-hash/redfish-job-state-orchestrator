import fs from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { LockTimeoutError } from './errors.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export async function withFileLock(lockPath, operation, options = {}) {
  const {
    staleMs = 10_000,
    timeoutMs = 15_000,
    retryDelayMs = 5,
    now = () => Date.now(),
  } = options;

  const deadline = now() + timeoutMs;
  const token = randomUUID();
  let handle = null;
  let acquired = false;

  try {
    for (;;) {
      try {
        handle = await fs.open(lockPath, 'wx');
        acquired = true;
        await handle.writeFile(JSON.stringify({ pid: process.pid, token, acquiredAt: now() }), 'utf8');
        break;
      } catch (error) {
        if (handle) {
          await handle.close().catch(() => {});
          handle = null;
        }
        if (error.code !== 'EEXIST') throw error;

        let stale = false;
        try {
          const stat = await fs.stat(lockPath);
          stale = now() - stat.mtimeMs > staleMs;
        } catch {
          stale = true;
        }

        if (stale) {
          await fs.unlink(lockPath, { force: true }).catch(() => {});
          continue;
        }

        if (now() >= deadline) {
          throw new LockTimeoutError(lockPath);
        }

        await sleep(retryDelayMs + Math.floor(Math.random() * retryDelayMs));
      }
    }

    return await operation();
  } finally {
    if (handle) {
      await handle.close().catch(() => {});
    }
    if (acquired) {
      await fs.unlink(lockPath, { force: true }).catch(() => {});
    }
  }
}

export const withDirectoryLock = withFileLock;
