export const MAX_MSGS_PER_WINDOW = 60;
export const WINDOW_MS = 10_000;
export const MAX_RATE_LIMIT_STRIKES = 3;

export interface RateLimitResult {
  allowed: boolean;
  strikes: number;
}

interface BucketEntry {
  timestamps: number[];
  strikes: number;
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
      entry = { timestamps: [], strikes: 0 };
      this.entries.set(socket, entry);
    }

    const cutoff = now - this.windowMs;
    while (entry.timestamps.length > 0 && entry.timestamps[0] <= cutoff) {
      entry.timestamps.shift();
    }

    if (entry.timestamps.length >= this.maxMsgs) {
      entry.strikes += 1;
      return { allowed: false, strikes: entry.strikes };
    }

    entry.timestamps.push(now);
    return { allowed: true, strikes: entry.strikes };
  }

  remove(socket: object): void {
    this.entries.delete(socket);
  }
}
