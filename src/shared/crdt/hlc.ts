export interface HlcTimestamp {
  wallTime: number;
  counter: number;
  nodeId: string;
}

/**
 * Strict total order over Hybrid Logical Clock timestamps.
 * Returns < 0 if a < b, 0 if equal, > 0 if a > b.
 */
export function compareHlc(a: HlcTimestamp, b: HlcTimestamp): number {
  if (a.wallTime !== b.wallTime) {
    return a.wallTime - b.wallTime;
  }
  if (a.counter !== b.counter) {
    return a.counter - b.counter;
  }
  if (a.nodeId < b.nodeId) return -1;
  if (a.nodeId > b.nodeId) return 1;
  return 0;
}

export function formatHlc(ts: HlcTimestamp): string {
  return `${ts.wallTime}:${ts.counter.toString(36)}@${ts.nodeId}`;
}

export class HlcClock {
  private wallTime: number;
  private counter: number;
  private readonly nodeId: string;

  constructor(nodeId: string, initial?: HlcTimestamp) {
    this.nodeId = nodeId;
    this.wallTime = initial ? initial.wallTime : 0;
    this.counter = initial ? initial.counter : 0;
  }

  /**
   * Generate a monotonically increasing timestamp for a local event.
   */
  tick(now: number = Date.now()): HlcTimestamp {
    if (now > this.wallTime) {
      this.wallTime = now;
      this.counter = 0;
    } else {
      this.counter += 1;
    }
    return this.current();
  }

  /**
   * Advance local clock on receiving a remote timestamp.
   */
  receive(remote: HlcTimestamp, now: number = Date.now()): HlcTimestamp {
    const maxWall = Math.max(this.wallTime, remote.wallTime, now);

    if (maxWall === this.wallTime && maxWall === remote.wallTime) {
      this.counter = Math.max(this.counter, remote.counter) + 1;
    } else if (maxWall === this.wallTime) {
      this.counter += 1;
    } else if (maxWall === remote.wallTime) {
      this.wallTime = remote.wallTime;
      this.counter = remote.counter + 1;
    } else {
      this.wallTime = maxWall;
      this.counter = 0;
    }

    return this.current();
  }

  current(): HlcTimestamp {
    return {
      wallTime: this.wallTime,
      counter: this.counter,
      nodeId: this.nodeId
    };
  }

  clone(): HlcClock {
    return new HlcClock(this.nodeId, this.current());
  }
}
