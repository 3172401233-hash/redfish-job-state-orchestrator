const defaultSleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class TokenBucket {
  constructor(options = {}) {
    this.capacity = positiveNumber(options.capacity ?? options.burst ?? 100);
    this.refillPerSecond = positiveNumber(options.refillPerSecond ?? options.requestsPerSecond ?? 100);
    this.now = options.now ?? (() => performance.now());
    this.sleep = options.sleep ?? defaultSleep;
    this.tokens = this.capacity;
    this.updatedAt = this.now();
  }

  refill(nowMs = this.now()) {
    const elapsedSeconds = Math.max(0, (nowMs - this.updatedAt) / 1000);
    this.tokens = Math.min(this.capacity, this.tokens + elapsedSeconds * this.refillPerSecond);
    this.updatedAt = nowMs;
    return this.tokens;
  }

  tryTake(count = 1, nowMs = this.now()) {
    this.refill(nowMs);
    if (this.tokens + 1e-9 < count) return false;
    this.tokens -= count;
    return true;
  }

  async acquire(count = 1) {
    for (;;) {
      const nowMs = this.now();
      if (this.tryTake(count, nowMs)) return;
      const deficit = Math.max(0, count - this.tokens);
      const waitMs = Math.ceil((deficit / this.refillPerSecond) * 1000);
      await this.sleep(Math.max(1, waitMs));
    }
  }

  snapshot() {
    this.refill();
    return {
      capacity: this.capacity,
      refillPerSecond: this.refillPerSecond,
      availableTokens: Number(this.tokens.toFixed(3)),
    };
  }
}

function positiveNumber(value) {
  const numeric = Number(value);
  if (!Number.isFinite(numeric) || numeric <= 0) {
    throw new Error(`配额参数必须是正数，收到: ${String(value)}`);
  }
  return numeric;
}

export class BmcQuotaGovernor {
  constructor(options = {}) {
    this.bucket = new TokenBucket({
      capacity: options.burst ?? options.capacity ?? options.requestsPerSecond ?? 1000,
      refillPerSecond: options.requestsPerSecond ?? options.refillPerSecond ?? 1000,
      now: options.now,
      sleep: options.sleep,
    });
    this.maxConcurrent = Math.max(1, Number(options.maxConcurrent ?? 16));
    this.active = 0;
    this.waiting = 0;
    this.slotWaiters = [];
  }

  async acquire() {
    await this.bucket.acquire(1);
    if (this.active >= this.maxConcurrent) {
      await new Promise((resolve, reject) => {
        this.waiting += 1;
        this.slotWaiters.push({ resolve, reject });
      });
    }
    this.active += 1;
  }

  release() {
    this.active = Math.max(0, this.active - 1);
    const waiter = this.slotWaiters.shift();
    if (waiter) {
      this.waiting = Math.max(0, this.waiting - 1);
      waiter.resolve();
    }
  }

  snapshot() {
    return {
      ...this.bucket.snapshot(),
      maxConcurrent: this.maxConcurrent,
      active: this.active,
      waiting: this.waiting,
    };
  }
}

export class NullQuota {
  async acquire() {}

  release() {}

  snapshot() {
    return { enabled: false };
  }
}
