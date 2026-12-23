import { compactOps } from '../../shared/protocol/compaction.js';
import { SeqRangeSet } from '../../shared/protocol/seq-ranges.js';
import { isValidCrdtOp } from '../../shared/protocol/sync-helpers.js';
import type { CrdtOp, PeerProfile, SeqRanges } from '../../shared/protocol/types.js';

export interface LocalMetadata {
  profile: PeerProfile;
  lastActiveDocId: string | null;
  seeded: boolean;
  /** Ops the server dropped as ineffective, so that a reload does not ask for them again. */
  droppedSeqs?: SeqRanges;
}

/** A replica id that a closed tab no longer uses, with the last seq it gave to an op. */
export interface FreeReplicaId {
  replicaId: string;
  lastSeq: number;
}

export interface StorageAdapter {
  loadAllOps(namespace: string): Promise<CrdtOp[]>;
  /** Ops that `compactLog` removed. They count as seen, though `loadAllOps` no longer returns them. */
  loadDroppedSeqs(namespace: string): Promise<SeqRanges>;
  /**
   * Removes stored ops that no longer have an effect, all in one step or not at all. Only ops that
   * the server has according to `isAcknowledged` and that are not in the outbox are touched. Does
   * nothing and returns false until `minOps` such ops, and half as many as were last kept, are new.
   */
  compactLog(namespace: string, isAcknowledged: (op: CrdtOp) => boolean, minOps: number): Promise<boolean>;
  saveOps(namespace: string, ops: readonly CrdtOp[]): Promise<void>;
  loadOutbox(namespace: string): Promise<CrdtOp[]>;
  saveOutboxOps(namespace: string, ops: readonly CrdtOp[]): Promise<void>;
  removeOutboxOps(namespace: string, opIds: readonly string[]): Promise<void>;
  loadMeta(namespace: string): Promise<LocalMetadata | null>;
  saveMeta(namespace: string, meta: LocalMetadata): Promise<void>;
  clearNamespace(namespace: string): Promise<void>;
  /** Offers the id of a closing tab to later ones. */
  freeReplicaId(namespace: string, free: FreeReplicaId): Promise<void>;
  /** Removes a free id for good before returning it, so that no two tabs get the same one. */
  takeReplicaId(namespace: string): Promise<FreeReplicaId | null>;
}

/** The stored log: `packed` is what the last compaction kept, `loose` what was stored since. */
export interface StoredLog {
  packed: readonly CrdtOp[];
  loose: readonly CrdtOp[];
  dropped: SeqRanges;
  isInOutbox: (op: CrdtOp) => boolean;
}

export interface LogCompaction {
  packed: CrdtOp[];
  dropped: SeqRanges;
  /** The loose ops that `packed` and `dropped` now cover. The other loose ones stay as they are. */
  absorbed: CrdtOp[];
}

/** Works out a compaction for `StorageAdapter.compactLog`, or null when it is not due yet. */
export function planCompaction(
  log: StoredLog,
  isAcknowledged: (op: CrdtOp) => boolean,
  minOps: number
): LogCompaction | null {
  const isSettled = (op: CrdtOp) => isAcknowledged(op) && !log.isInOutbox(op) && isValidCrdtOp(op);
  const absorbed = log.loose.filter(isSettled);
  if (absorbed.length < Math.max(minOps, log.packed.length / 2)) return null;

  // Another tab may have stored an op again after it was packed.
  const byId = new Map([...log.packed, ...absorbed].map((op) => [op.opId, op]));
  const settled: CrdtOp[] = [];
  // A server that lost data gets packed ops again, so they can be back in the outbox.
  const unsettled: CrdtOp[] = [];
  for (const op of byId.values()) (isSettled(op) ? settled : unsettled).push(op);

  const { kept, dropped } = compactOps(settled);
  const allDropped = new SeqRangeSet();
  allDropped.addAll(log.dropped);
  for (const op of dropped) allDropped.add(op.replicaId, op.seq);
  return { packed: [...kept, ...unsettled], dropped: allDropped.since(), absorbed };
}

interface NamespaceBucket {
  packed: CrdtOp[];
  dropped: SeqRanges;
  ops: Map<string, CrdtOp>;
  outbox: Map<string, CrdtOp>;
  meta: LocalMetadata | null;
  freeIds: FreeReplicaId[];
}

/**
 * In-memory StorageAdapter for unit tests, integration tests, and fallback
 * environments where IndexedDB is unavailable.
 */
export class MemoryStorageAdapter implements StorageAdapter {
  private readonly buckets = new Map<string, NamespaceBucket>();

  private getBucket(namespace: string): NamespaceBucket {
    let bucket = this.buckets.get(namespace);
    if (!bucket) {
      bucket = {
        packed: [],
        dropped: {},
        ops: new Map<string, CrdtOp>(),
        outbox: new Map<string, CrdtOp>(),
        meta: null,
        freeIds: []
      };
      this.buckets.set(namespace, bucket);
    }
    return bucket;
  }

  async loadAllOps(namespace: string): Promise<CrdtOp[]> {
    const { packed, ops } = this.getBucket(namespace);
    return [...packed, ...ops.values()];
  }

  async loadDroppedSeqs(namespace: string): Promise<SeqRanges> {
    return this.getBucket(namespace).dropped;
  }

  async compactLog(namespace: string, isAcknowledged: (op: CrdtOp) => boolean, minOps: number): Promise<boolean> {
    const bucket = this.getBucket(namespace);
    const { packed, dropped, ops, outbox } = bucket;
    const plan = planCompaction(
      { packed, dropped, loose: Array.from(ops.values()), isInOutbox: (op) => outbox.has(op.opId) },
      isAcknowledged,
      minOps
    );
    if (!plan) return false;
    bucket.packed = plan.packed;
    bucket.dropped = plan.dropped;
    for (const op of plan.absorbed) ops.delete(op.opId);
    return true;
  }

  async saveOps(namespace: string, ops: readonly CrdtOp[]): Promise<void> {
    const bucket = this.getBucket(namespace);
    for (const op of ops) {
      bucket.ops.set(op.opId, op);
    }
  }

  async loadOutbox(namespace: string): Promise<CrdtOp[]> {
    return Array.from(this.getBucket(namespace).outbox.values());
  }

  async saveOutboxOps(namespace: string, ops: readonly CrdtOp[]): Promise<void> {
    const bucket = this.getBucket(namespace);
    for (const op of ops) {
      bucket.outbox.set(op.opId, op);
    }
  }

  async removeOutboxOps(namespace: string, opIds: readonly string[]): Promise<void> {
    const bucket = this.getBucket(namespace);
    for (const id of opIds) {
      bucket.outbox.delete(id);
    }
  }

  async loadMeta(namespace: string): Promise<LocalMetadata | null> {
    const meta = this.getBucket(namespace).meta;
    return meta ? { ...meta, profile: { ...meta.profile } } : null;
  }

  async saveMeta(namespace: string, meta: LocalMetadata): Promise<void> {
    this.getBucket(namespace).meta = { ...meta, profile: { ...meta.profile } };
  }

  async clearNamespace(namespace: string): Promise<void> {
    this.buckets.delete(namespace);
  }

  async freeReplicaId(namespace: string, free: FreeReplicaId): Promise<void> {
    this.getBucket(namespace).freeIds.push({ ...free });
  }

  async takeReplicaId(namespace: string): Promise<FreeReplicaId | null> {
    return this.getBucket(namespace).freeIds.shift() ?? null;
  }
}
