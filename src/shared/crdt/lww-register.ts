import { compareHlc, type HlcTimestamp } from './hlc.js';

export interface LwwSnapshot<T> {
  value: T;
  timestamp: HlcTimestamp;
}

/**
 * Last-Write-Wins Register keyed by Hybrid Logical Clock timestamp.
 * Ties are deterministically broken by replica nodeId via compareHlc.
 */
export class LwwRegister<T> {
  private value: T;
  private timestamp: HlcTimestamp;

  constructor(initialValue: T, initialTimestamp: HlcTimestamp = { wallTime: 0, counter: 0, nodeId: '' }) {
    this.value = initialValue;
    this.timestamp = { ...initialTimestamp };
  }

  apply(value: T, timestamp: HlcTimestamp): boolean {
    if (compareHlc(timestamp, this.timestamp) > 0) {
      this.value = value;
      this.timestamp = { ...timestamp };
      return true;
    }
    return false;
  }

  merge(other: LwwRegister<T>): boolean {
    return this.apply(other.value, other.timestamp);
  }

  get(): T {
    return this.value;
  }

  getTimestamp(): HlcTimestamp {
    return { ...this.timestamp };
  }

  snapshot(): LwwSnapshot<T> {
    return {
      value: this.value,
      timestamp: { ...this.timestamp }
    };
  }
}
