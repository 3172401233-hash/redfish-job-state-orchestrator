export class CounterMetrics {
  constructor() {
    this.counters = new Map();
  }

  increment(name, value = 1) {
    this.counters.set(name, (this.counters.get(name) ?? 0) + value);
    return this.counters.get(name);
  }

  get(name) {
    return this.counters.get(name) ?? 0;
  }

  snapshot() {
    return Object.fromEntries([...this.counters.entries()].sort(([a], [b]) => a.localeCompare(b)));
  }
}

export class LatencyStats {
  constructor(maxSamples = 2000) {
    this.maxSamples = maxSamples;
    this.samples = [];
    this.count = 0;
    this.totalMs = 0;
  }

  record(durationMs) {
    const value = Number(durationMs);
    if (!Number.isFinite(value) || value < 0) return;
    this.samples.push(value);
    if (this.samples.length > this.maxSamples) {
      this.samples.shift();
    }
    this.count += 1;
    this.totalMs += value;
  }

  percentile(percent) {
    if (this.samples.length === 0) return 0;
    const sorted = [...this.samples].sort((a, b) => a - b);
    const index = Math.min(sorted.length - 1, Math.ceil((percent / 100) * sorted.length) - 1);
    return sorted[Math.max(0, index)];
  }

  snapshot() {
    if (this.samples.length === 0) {
      return { count: 0, p50Ms: 0, p95Ms: 0, p99Ms: 0, maxMs: 0, meanMs: 0 };
    }
    return {
      count: this.count,
      p50Ms: Number(this.percentile(50).toFixed(3)),
      p95Ms: Number(this.percentile(95).toFixed(3)),
      p99Ms: Number(this.percentile(99).toFixed(3)),
      maxMs: Number(Math.max(...this.samples).toFixed(3)),
      meanMs: Number((this.totalMs / this.count).toFixed(3)),
    };
  }
}
