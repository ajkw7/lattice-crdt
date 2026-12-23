import type { SeqRanges, VersionVector } from './types.js';

/** Sets of op sequence numbers per replica, stored as sorted, non-touching inclusive ranges. */
export class SeqRangeSet {
  private readonly byReplica = new Map<string, Array<[number, number]>>();

  /** Adds a range and joins it with those it overlaps or touches. */
  add(replicaId: string, from: number, to = from): void {
    const ranges = this.byReplica.get(replicaId) ?? [];
    this.byReplica.set(replicaId, ranges);
    const start = lowerBound(ranges, from - 1);
    let end = start;
    let low = from;
    let high = to;
    while (end < ranges.length && ranges[end][0] <= to + 1) {
      low = Math.min(low, ranges[end][0]);
      high = Math.max(high, ranges[end][1]);
      end += 1;
    }
    ranges.splice(start, end - start, [low, high]);
  }

  addAll(ranges: SeqRanges): void {
    for (const [replicaId, list] of Object.entries(ranges)) {
      for (const [from, to] of list) this.add(replicaId, from, to);
    }
  }

  has(replicaId: string, seq: number): boolean {
    const ranges = this.byReplica.get(replicaId);
    if (!ranges) return false;
    const range = ranges[lowerBound(ranges, seq)];
    return range !== undefined && range[0] <= seq;
  }

  /** The ranges, or the parts of them, that `known` does not cover. */
  since(known: VersionVector = {}): SeqRanges {
    const result: Array<[string, Array<[number, number]>]> = [];
    for (const [replicaId, ranges] of this.byReplica) {
      const seq = known[replicaId] ?? 0;
      const rest = ranges
        .filter(([, to]) => to > seq)
        .map(([from, to]): [number, number] => [Math.max(from, seq + 1), to]);
      if (rest.length > 0) result.push([replicaId, rest]);
    }
    return Object.fromEntries(result);
  }
}

/** Index of the first range that ends at or after `seq`. */
function lowerBound(ranges: ReadonlyArray<[number, number]>, seq: number): number {
  let low = 0;
  let high = ranges.length;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (ranges[middle][1] < seq) low = middle + 1;
    else high = middle;
  }
  return low;
}

export function isSeqRanges(value: unknown): value is SeqRanges {
  return (
    typeof value === 'object' &&
    value !== null &&
    Object.values(value).every(
      (list) =>
        Array.isArray(list) &&
        list.every(
          (range) =>
            Array.isArray(range) &&
            range.length === 2 &&
            range.every((seq) => Number.isSafeInteger(seq) && seq >= 1) &&
            range[0] <= range[1]
        )
    )
  );
}
