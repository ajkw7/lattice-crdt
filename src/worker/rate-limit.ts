export const MAX_MSGS_PER_WINDOW = 60;
export const WINDOW_MS = 10_000;
export const MAX_RATE_LIMIT_STRIKES = 3;

export interface RateLimitResult {
  allowed: boolean;
  /** Refused messages within the current window. */
  strikes: number;
}

interface BucketEntry {
  timestamps: number[];
  strikes: number[];
}

function dropExpired(times: number[], cutoff: number): void {
  while (times.length > 0 && times[0] <= cutoff) {
    times.shift();
  }
}

/**
 * Pure per-socket sliding-window rate limiter.
 * Keeps no timers so it is safe inside hibernating Durable Objects.
 */
export class RateLimiter {
  private readonly maxMsgs: number;
  private readonly windowMs: number;
  private readonly entries = new WeakMap<object, BucketEntry>();

  constructor(maxMsgs: number = MAX_MSGS_PER_WINDOW, windowMs: number = WINDOW_MS) {
    this.maxMsgs = maxMsgs;
    this.windowMs = windowMs;
  }

  check(socket: object, now: number = Date.now()): RateLimitResult {
    let entry = this.entries.get(socket);
    if (!entry) {
      entry = { timestamps: [], strikes: [] };
      this.entries.set(socket, entry);
    }

    const cutoff = now - this.windowMs;
    dropExpired(entry.timestamps, cutoff);
    dropExpired(entry.strikes, cutoff);

    if (entry.timestamps.length >= this.maxMsgs) {
      entry.strikes.push(now);
      return { allowed: false, strikes: entry.strikes.length };
    }

    entry.timestamps.push(now);
    return { allowed: true, strikes: entry.strikes.length };
  }

  remove(socket: object): void {
    this.entries.delete(socket);
  }
}
