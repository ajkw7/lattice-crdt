import { compareHlc } from '../crdt/hlc.js';
import { rgaIdKey } from '../crdt/rga-text.js';
import type { CrdtOp } from './types.js';

export interface CompactionResult {
  /** The ops to keep, grouped by replica and in seq order. */
  kept: CrdtOp[];
  dropped: CrdtOp[];
}

/** Only ops with the standard id can be recognised by replica and seq once they are gone. */
export function hasStandardId(op: CrdtOp): boolean {
  return op.opId === `${op.replicaId}:${op.seq}`;
}

/** The ops of each replica together and in seq order, as runs need them. */
export function groupByReplica(ops: readonly CrdtOp[]): CrdtOp[] {
  const byReplica = new Map<string, CrdtOp[]>();
  for (const op of ops) {
    const list = byReplica.get(op.replicaId);
    if (list) list.push(op);
    else byReplica.set(op.replicaId, [op]);
  }
  return Array.from(byReplica.values()).flatMap((list) => list.sort((a, b) => a.seq - b.seq));
}

/** Ops with the same key are alternatives: only the one with the newest timestamp has an effect. */
function alternativeKey(op: CrdtOp): string | null {
  switch (op.type) {
    case 'doc:set-title':
    case 'doc:set-accent':
      return JSON.stringify([op.type, op.docId]);
    case 'task:set-title':
    case 'task:set-done':
    case 'task:set-priority':
      return JSON.stringify([op.type, op.docId, op.taskId]);
    case 'doc:text-delete':
      return JSON.stringify([op.type, op.docId, rgaIdKey(op.targetId)]);
    default:
      return null;
  }
}

/** Documents that were removed. Clients never add a document again, they make a new one. */
function findRemovedDocs(ops: readonly CrdtOp[]): Set<string> {
  const removedTags = new Map<string, Set<string>>();
  for (const op of ops) {
    if (op.type !== 'doc:remove') continue;
    const tags = removedTags.get(op.docId) ?? new Set<string>();
    removedTags.set(op.docId, tags);
    for (const tag of op.observedTags) tags.add(tag);
  }
  const removed = new Set<string>();
  const alive = new Set<string>();
  for (const op of ops) {
    if (op.type !== 'doc:add') continue;
    (removedTags.get(op.docId)?.has(op.tag) ? removed : alive).add(op.docId);
  }
  for (const docId of alive) removed.delete(docId);
  return removed;
}

/**
 * Drops ops that no longer have any effect: overwritten titles, accents and task fields, second
 * deletes of one character, and the content of removed documents. The value of a deleted character
 * is blanked, but its insert stays: a client that was offline may still send text that was typed
 * after that character, and without the insert that text would have no position.
 *
 * Every kept op can still be sent to a client on its own, whichever of the dropped ones it has.
 */
export function compactOps(ops: readonly CrdtOp[]): CompactionResult {
  const removedDocs = findRemovedDocs(ops);
  const newest = new Map<string, CrdtOp>();
  const deletedChars = new Set<string>();
  for (const op of ops) {
    const key = alternativeKey(op);
    if (key === null) continue;
    const other = newest.get(key);
    if (!other || compareHlc(op.hlc, other.hlc) > 0) newest.set(key, op);
    if (op.type === 'doc:text-delete') deletedChars.add(key);
  }

  const kept: CrdtOp[] = [];
  const dropped: CrdtOp[] = [];
  for (const op of ops) {
    const key = alternativeKey(op);
    const overwritten = key !== null && compareHlc(op.hlc, newest.get(key)!.hlc) < 0;
    const inRemovedDoc = op.type !== 'doc:add' && op.type !== 'doc:remove' && removedDocs.has(op.docId);
    if ((overwritten || inRemovedDoc) && hasStandardId(op)) {
      dropped.push(op);
      continue;
    }
    const blank =
      op.type === 'doc:text-insert' &&
      op.value !== '' &&
      deletedChars.has(JSON.stringify(['doc:text-delete', op.docId, rgaIdKey(op.id)]));
    kept.push(blank ? { ...op, value: '' } : op);
  }
  return { kept: groupByReplica(kept), dropped };
}
