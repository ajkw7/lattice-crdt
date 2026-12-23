import { compactOps, hasStandardId } from '../protocol/compaction.js';
import { isSameJson } from '../protocol/op-runs.js';
import { SeqRangeSet } from '../protocol/seq-ranges.js';
import { computeMissingOps, seqsBeyond } from '../protocol/sync-helpers.js';
import type { CrdtOp, SeqRanges, VersionVector } from '../protocol/types.js';

export const DEFAULT_ROOM_ID = 'workspace-main';
export const DEFAULT_COMPACT_AFTER = 5000;

export function sanitizeRoomId(roomId: string): string {
  return roomId.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 80) || DEFAULT_ROOM_ID;
}

export interface RoomCompactionSnapshot {
  kept: CrdtOp[];
  dropped: SeqRanges;
}

/**
 * Pure, runtime-agnostic room operation log state shared by the Node server
 * and the Cloudflare Durable Object. Performs zero I/O and has no `node:` imports.
 */
export class RoomOpState {
  readonly roomId: string;
  opLog: CrdtOp[] = [];
  opsById = new Map<string, CrdtOp>();
  versionVector: VersionVector = {};
  seenSeqByReplica = new Map<string, Set<number>>();
  /** Ops that compaction dropped. The version vector covers them like stored ones. */
  dropped = new SeqRangeSet();
  /** Ops stored since the last compaction. */
  opsSinceCompaction = 0;

  constructor(roomId: string) {
    this.roomId = sanitizeRoomId(roomId);
  }

  advanceVersionVector(replicaId: string, seq: number): void {
    const current = this.versionVector[replicaId] ?? 0;
    let seen = this.seenSeqByReplica.get(replicaId);
    if (!seen) {
      seen = new Set<number>();
      this.seenSeqByReplica.set(replicaId, seen);
    }
    seen.add(seq);

    let next = current;
    while (seen.has(next + 1)) {
      next += 1;
      seen.delete(next);
    }
    this.versionVector[replicaId] = next;
  }

  addDroppedRanges(ranges: SeqRanges): void {
    this.dropped.addAll(ranges);
    for (const [replicaId, list] of Object.entries(ranges)) {
      for (const [from, to] of list) {
        for (let seq = from; seq <= to; seq++) {
          this.advanceVersionVector(replicaId, seq);
        }
      }
    }
  }

  wasDropped(op: CrdtOp): boolean {
    return hasStandardId(op) && this.dropped.has(op.replicaId, op.seq);
  }

  isKnown(op: CrdtOp): boolean {
    return this.opsById.has(op.opId) || this.wasDropped(op);
  }

  addToMemory(op: CrdtOp): void {
    this.opsById.set(op.opId, op);
    this.opLog.push(op);
    this.opsSinceCompaction += 1;
    this.advanceVersionVector(op.replicaId, op.seq);
  }

  /** Returns only ops not already stored or dropped, deduplicating within the batch. */
  dedupeNewOps(ops: readonly CrdtOp[]): CrdtOp[] {
    const accepted = new Map<string, CrdtOp>();
    for (const op of ops) {
      if (!this.isKnown(op) && !accepted.has(op.opId)) {
        accepted.set(op.opId, op);
      }
    }
    return Array.from(accepted.values());
  }

  /** Appends already-deduplicated or raw ops to memory and returns the newly added ops. */
  appendOps(ops: readonly CrdtOp[]): CrdtOp[] {
    const newOps = this.dedupeNewOps(ops);
    for (const op of newOps) {
      this.addToMemory(op);
    }
    return newOps;
  }

  shouldCompact(compactAfter: number = DEFAULT_COMPACT_AFTER): boolean {
    const lastKept = this.opLog.length - this.opsSinceCompaction;
    return this.opsSinceCompaction >= Math.max(compactAfter, lastKept / 2);
  }

  /** Computes the next compacted state without mutating this instance. */
  planCompaction(): RoomCompactionSnapshot {
    const { kept, dropped } = compactOps(this.opLog);
    const allDropped = new SeqRangeSet();
    allDropped.addAll(this.dropped.since());
    for (const op of dropped) {
      allDropped.add(op.replicaId, op.seq);
    }
    return { kept, dropped: allDropped.since() };
  }

  /** Applies a compaction result to memory. */
  applyCompaction(snapshot: RoomCompactionSnapshot): void {
    const allDropped = new SeqRangeSet();
    allDropped.addAll(snapshot.dropped);
    this.dropped = allDropped;
    this.opLog = snapshot.kept;
    this.opsById = new Map(snapshot.kept.map((op) => [op.opId, op]));
    this.opsSinceCompaction = 0;
  }

  /**
   * False when the room has no op with this id, or a different one. After compaction a dropped op
   * is recognised by its id only, and a deleted character without comparing its value. Clients
   * compact too, so either side may have the blank value.
   */
  hasExactOp(op: CrdtOp): boolean {
    const stored = this.opsById.get(op.opId);
    if (!stored) return this.wasDropped(op);
    const blanked =
      stored.type === 'doc:text-insert' && op.type === stored.type && (stored.value === '' || op.value === '');
    return blanked ? isSameJson({ ...stored, value: '' }, { ...op, value: '' }) : isSameJson(stored, op);
  }

  getOpsSince(clientVV: VersionVector, known?: SeqRangeSet): CrdtOp[] {
    return computeMissingOps(this.opLog, clientVV, known);
  }

  /** Seqs that are stored or dropped here although the room's version vector does not cover them. */
  getSeqsBeyondVersionVector(): SeqRanges {
    const seqs = seqsBeyond(this.opLog, this.versionVector);
    seqs.addAll(this.dropped.since(this.versionVector));
    return seqs.since();
  }

  /** Seqs in the server's version vector that the client lacks and that no longer exist as ops. */
  getDroppedSince(clientVV: VersionVector): SeqRanges {
    return this.dropped.since(clientVV);
  }

  getVersionVector(): VersionVector {
    return { ...this.versionVector };
  }

  getAllOps(): CrdtOp[] {
    return this.opLog.slice();
  }
}
