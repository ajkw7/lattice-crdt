import type { RgaId } from '../crdt/rga-text.js';
import { hasStandardId } from './compaction.js';
import { SeqRangeSet } from './seq-ranges.js';
import type { CrdtOp, VersionVector } from './types.js';

export function mergeVersionVectors(a: VersionVector, b: VersionVector): VersionVector {
  const merged: VersionVector = { ...a };
  for (const [replicaId, seq] of Object.entries(b)) {
    if (merged[replicaId] === undefined || seq > merged[replicaId]) {
      merged[replicaId] = seq;
    }
  }
  return merged;
}

/**
 * Returns operations in `ops` that are strictly newer than `targetVV` for their replica and that
 * the target did not list in `known`.
 */
export function computeMissingOps(ops: readonly CrdtOp[], targetVV: VersionVector, known?: SeqRangeSet): CrdtOp[] {
  return ops.filter(
    (op) => op.seq > (targetVV[op.replicaId] ?? 0) && !(known && hasStandardId(op) && known.has(op.replicaId, op.seq))
  );
}

/**
 * The seqs of ops that `vv` does not cover. A version vector stops at the first missing seq, and
 * after a server lost its data the seqs that compaction dropped everywhere stay missing.
 */
export function seqsBeyond(ops: readonly CrdtOp[], vv: VersionVector): SeqRangeSet {
  const seqs = new SeqRangeSet();
  for (const op of ops) {
    if (op.seq > (vv[op.replicaId] ?? 0) && hasStandardId(op)) seqs.add(op.replicaId, op.seq);
  }
  return seqs;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function isHlc(value: unknown): boolean {
  return (
    isObject(value) &&
    typeof value.wallTime === 'number' &&
    Number.isFinite(value.wallTime) &&
    typeof value.counter === 'number' &&
    Number.isFinite(value.counter) &&
    typeof value.nodeId === 'string'
  );
}

export function isRgaId(value: unknown): value is RgaId {
  return (
    isObject(value) &&
    typeof value.lamport === 'number' &&
    Number.isFinite(value.lamport) &&
    typeof value.replicaId === 'string'
  );
}

const VALID_PRIORITIES = new Set(['low', 'medium', 'high']);

export function isValidCrdtOp(value: unknown): value is CrdtOp {
  if (!isObject(value)) return false;
  if (typeof value.opId !== 'string' || value.opId.length === 0) return false;
  if (typeof value.replicaId !== 'string' || value.replicaId.length === 0) return false;
  if (typeof value.seq !== 'number' || !Number.isInteger(value.seq) || value.seq < 1) return false;
  if (!isHlc(value.hlc)) return false;
  if (typeof value.type !== 'string') return false;

  switch (value.type) {
    case 'doc:add':
      return typeof value.docId === 'string' && typeof value.tag === 'string';
    case 'doc:remove':
      return typeof value.docId === 'string' && Array.isArray(value.observedTags);
    case 'doc:set-title':
      return typeof value.docId === 'string' && typeof value.title === 'string';
    case 'doc:set-accent':
      return typeof value.docId === 'string' && typeof value.accent === 'string';
    case 'doc:tag-add':
      return (
        typeof value.docId === 'string' &&
        typeof value.tagName === 'string' &&
        typeof value.tag === 'string'
      );
    case 'doc:tag-remove':
      return (
        typeof value.docId === 'string' &&
        typeof value.tagName === 'string' &&
        Array.isArray(value.observedTags)
      );
    case 'doc:text-insert':
      return (
        typeof value.docId === 'string' &&
        isRgaId(value.id) &&
        (value.originLeft === null || isRgaId(value.originLeft)) &&
        typeof value.value === 'string'
      );
    case 'doc:text-delete':
      return typeof value.docId === 'string' && isRgaId(value.targetId);
    case 'task:add':
      return (
        typeof value.docId === 'string' &&
        typeof value.taskId === 'string' &&
        typeof value.tag === 'string' &&
        isRgaId(value.orderId) &&
        (value.originLeft === null || isRgaId(value.originLeft))
      );
    case 'task:remove':
      return (
        typeof value.docId === 'string' &&
        typeof value.taskId === 'string' &&
        Array.isArray(value.observedTags)
      );
    case 'task:set-title':
      return (
        typeof value.docId === 'string' &&
        typeof value.taskId === 'string' &&
        typeof value.title === 'string'
      );
    case 'task:set-done':
      return (
        typeof value.docId === 'string' &&
        typeof value.taskId === 'string' &&
        typeof value.done === 'boolean'
      );
    case 'task:set-priority':
      return (
        typeof value.docId === 'string' &&
        typeof value.taskId === 'string' &&
        typeof value.priority === 'string' &&
        VALID_PRIORITIES.has(value.priority)
      );
    default:
      return false;
  }
}
