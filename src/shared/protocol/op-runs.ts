import type { RgaId } from '../crdt/rga-text.js';
import { isRgaId, isValidCrdtOp } from './sync-helpers.js';
import type { CrdtOp } from './types.js';
import { hasStandardId } from './compaction.js';

type InsertOp = Extract<CrdtOp, { type: 'doc:text-insert' }>;
type DeleteOp = Extract<CrdtOp, { type: 'doc:text-delete' }>;

interface RunBase {
  docId: string;
  replicaId: string;
  /** The first op's seq; the others follow without gaps. */
  seq: number;
  /**
   * Timestamps as groups of three numbers: how many ops, their wall time (after the first group,
   * the difference to the group before), and the counter of the first, which then goes up by one.
   */
  clock: number[];
}

/** Characters typed one after another by one replica. */
interface InsertRun extends RunBase {
  type: 'run:insert';
  lamport: number;
  originLeft: RgaId | null;
  /** Null when the characters were deleted and their values blanked. */
  text: string | null;
}

/** Characters of one replica deleted in the order they were typed (step 1) or backwards (-1). */
interface DeleteRun extends RunBase {
  type: 'run:delete';
  targetId: RgaId;
  step: 1 | -1;
}

/** Characters typed or deleted in a row; `unpackLine` turns it back into the exact ops. */
export type OpRun = InsertRun | DeleteRun;

/** Compares plain JSON values; the browser has no built-in for it. */
export function isSameJson(a: unknown, b: unknown): boolean {
  if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null) return Object.is(a, b);
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  const keys = Object.keys(a);
  return (
    keys.length === Object.keys(b).length &&
    keys.every((key) => Object.hasOwn(b, key) && isSameJson((a as Record<string, unknown>)[key], (b as Record<string, unknown>)[key]))
  );
}

function packClock(ops: readonly CrdtOp[]): number[] {
  const clock: number[] = [];
  let previousWall = 0;
  for (let i = 0; i < ops.length; ) {
    const { wallTime, counter } = ops[i].hlc;
    let count = 1;
    while (
      i + count < ops.length &&
      ops[i + count].hlc.wallTime === wallTime &&
      ops[i + count].hlc.counter === counter + count
    ) {
      count += 1;
    }
    clock.push(count, wallTime - previousWall, counter);
    previousWall = wallTime;
    i += count;
  }
  return clock;
}

/** The step from one delete to the next, or null when they cannot be in one run. */
function deleteStep(a: DeleteOp, b: DeleteOp): 1 | -1 | null {
  const step = b.targetId.lamport - a.targetId.lamport;
  return a.targetId.replicaId === b.targetId.replicaId && (step === 1 || step === -1) ? step : null;
}

function followsInsert(a: InsertOp, b: InsertOp): boolean {
  return (
    b.id.lamport === a.id.lamport + 1 &&
    b.originLeft?.lamport === a.id.lamport &&
    b.originLeft.replicaId === a.id.replicaId &&
    (a.value === '') === (b.value === '')
  );
}

/** Number of ops from `start` that can form one run. */
function runLength(ops: readonly CrdtOp[], start: number): number {
  let step: 1 | -1 | null = null;
  let end = start + 1;
  for (; end < ops.length; end++) {
    const a = ops[end - 1];
    const b = ops[end];
    if (b.replicaId !== a.replicaId || b.seq !== a.seq + 1 || b.docId !== a.docId) break;
    if (a.type === 'doc:text-insert' && b.type === 'doc:text-insert') {
      if (!followsInsert(a, b)) break;
    } else if (a.type === 'doc:text-delete' && b.type === 'doc:text-delete') {
      const next = deleteStep(a, b);
      if (next === null || (step !== null && next !== step)) break;
      step = next;
    } else {
      break;
    }
  }
  return end - start;
}

function packRun(ops: readonly CrdtOp[]): OpRun | null {
  const first = ops[0];
  const base = { docId: first.docId, replicaId: first.replicaId, seq: first.seq, clock: packClock(ops) };
  if (first.type === 'doc:text-insert') {
    const text = first.value === '' ? null : (ops as InsertOp[]).map((op) => op.value).join('');
    return { type: 'run:insert', ...base, lamport: first.id.lamport, originLeft: first.originLeft, text };
  }
  if (first.type === 'doc:text-delete') {
    const step = deleteStep(first, ops[1] as DeleteOp);
    return step && { type: 'run:delete', ...base, targetId: first.targetId, step };
  }
  return null;
}

function unpackRun(run: OpRun): CrdtOp[] {
  const chars = run.type === 'run:insert' && run.text !== null ? Array.from(run.text) : null;
  const ops: CrdtOp[] = [];
  let wallTime = 0;
  for (let group = 0; group < run.clock.length; group += 3) {
    const [count, wallDelta, counter] = run.clock.slice(group, group + 3);
    wallTime += wallDelta;
    for (let i = 0; i < count; i++) {
      const n = ops.length;
      const envelope = {
        opId: `${run.replicaId}:${run.seq + n}`,
        replicaId: run.replicaId,
        seq: run.seq + n,
        hlc: { wallTime, counter: counter + i, nodeId: run.replicaId }
      };
      if (run.type === 'run:insert') {
        if (chars && n >= chars.length) throw new Error('Run has fewer characters than timestamps');
        ops.push({
          ...envelope,
          type: 'doc:text-insert',
          docId: run.docId,
          id: { lamport: run.lamport + n, replicaId: run.replicaId },
          originLeft: n === 0 ? run.originLeft : { lamport: run.lamport + n - 1, replicaId: run.replicaId },
          value: chars ? chars[n] : ''
        });
      } else {
        ops.push({
          ...envelope,
          type: 'doc:text-delete',
          docId: run.docId,
          targetId: { lamport: run.targetId.lamport + n * run.step, replicaId: run.targetId.replicaId }
        });
      }
    }
  }
  if (chars && chars.length !== ops.length) throw new Error('Run has more characters than timestamps');
  return ops;
}

/** Joins characters typed or deleted in a row; all other ops are passed on as they are. */
export function* packRuns(ops: readonly CrdtOp[]): Generator<CrdtOp | OpRun> {
  for (let i = 0; i < ops.length; ) {
    const length = runLength(ops, i);
    const slice = ops.slice(i, i + length);
    i += length;
    if (length > 1 && slice.every(hasStandardId)) {
      const run = packRun(slice);
      // Unusual ops, for example with extra fields, do not survive packing and are kept in full.
      if (isSameJson(unpackLine(run), slice)) {
        yield run!;
        continue;
      }
    }
    yield* slice;
  }
}

/** Turns ops into lines of a stored log. */
export function* packOps(ops: readonly CrdtOp[]): Generator<string> {
  for (const entry of packRuns(ops)) yield JSON.stringify(entry);
}

/** The ops in one parsed line, or null when it holds neither an op nor a run. */
export function unpackLine(value: unknown): CrdtOp[] | null {
  if (isValidCrdtOp(value)) return [value];
  if (typeof value !== 'object' || value === null) return null;
  const run = value as OpRun;
  const known =
    (run.type === 'run:insert' && (run.text === null || typeof run.text === 'string')) ||
    (run.type === 'run:delete' && isRgaId(run.targetId) && (run.step === 1 || run.step === -1));
  if (!known || !Array.isArray(run.clock) || !run.clock.every(Number.isFinite)) return null;
  try {
    const ops = unpackRun(run);
    return ops.length > 0 && ops.every(isValidCrdtOp) ? ops : null;
  } catch {
    return null;
  }
}
