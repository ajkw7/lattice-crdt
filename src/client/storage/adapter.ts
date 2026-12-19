import type { CrdtOp, PeerProfile } from '../../shared/protocol/types.js';

export interface LocalMetadata {
  profile: PeerProfile;
  lastActiveDocId: string | null;
  seeded: boolean;
}

export interface StorageAdapter {
  loadAllOps(namespace: string): Promise<CrdtOp[]>;
  saveOps(namespace: string, ops: readonly CrdtOp[]): Promise<void>;
  loadOutbox(namespace: string): Promise<CrdtOp[]>;
  saveOutboxOps(namespace: string, ops: readonly CrdtOp[]): Promise<void>;
  removeOutboxOps(namespace: string, opIds: readonly string[]): Promise<void>;
  loadMeta(namespace: string): Promise<LocalMetadata | null>;
  saveMeta(namespace: string, meta: LocalMetadata): Promise<void>;
  clearNamespace(namespace: string): Promise<void>;
}

interface NamespaceBucket {
  ops: Map<string, CrdtOp>;
  outbox: Map<string, CrdtOp>;
  meta: LocalMetadata | null;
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
        ops: new Map<string, CrdtOp>(),
        outbox: new Map<string, CrdtOp>(),
        meta: null
      };
      this.buckets.set(namespace, bucket);
    }
    return bucket;
  }

  async loadAllOps(namespace: string): Promise<CrdtOp[]> {
    return Array.from(this.getBucket(namespace).ops.values());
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
}
