import { describe, expect, it } from 'vitest';
import { LwwRegister } from '../src/shared/crdt/lww-register.js';
import { OrSet } from '../src/shared/crdt/or-set.js';
import { RgaText, type RgaDiffOp } from '../src/shared/crdt/rga-text.js';

function mulberry32(seed: number): () => number {
  let a = seed;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function shuffle<T>(arr: readonly T[], rng: () => number): T[] {
  const copy = arr.slice();
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

describe('LwwRegister', () => {
  it('is commutative, idempotent, and breaks ties by nodeId', () => {
    const r1 = new LwwRegister<string>('init');
    const r2 = new LwwRegister<string>('init');

    const tA = { wallTime: 1000, counter: 0, nodeId: 'a' };
    const tB = { wallTime: 1000, counter: 0, nodeId: 'b' };

    r1.apply('from-a', tA);
    r1.apply('from-b', tB);
    r1.apply('from-b', tB); // idempotent

    r2.apply('from-b', tB);
    r2.apply('from-a', tA);

    expect(r1.get()).toBe('from-b');
    expect(r2.get()).toBe('from-b');
  });
});

describe('OrSet', () => {
  it('implements add-wins over concurrent removes', () => {
    const s1 = new OrSet();
    const s2 = new OrSet();

    s1.applyAdd('crdt', 't1');
    s2.applyAdd('crdt', 't1');

    // Replica 1 removes tag t1, Replica 2 concurrently re-adds with tag t2
    s1.applyRemove('crdt', ['t1']);
    s2.applyAdd('crdt', 't2');

    // Merge ops
    s1.applyAdd('crdt', 't2');
    s2.applyRemove('crdt', ['t1']);

    expect(s1.has('crdt')).toBe(true);
    expect(s2.has('crdt')).toBe(true);
    expect(s1.values()).toEqual(['crdt']);
    expect(s2.values()).toEqual(['crdt']);
  });

  it('handles out-of-order remove arriving before add', () => {
    const s = new OrSet();
    s.applyRemove('offline', ['tag-1']);
    expect(s.has('offline')).toBe(false);

    // Late arrival of the removed add must stay deleted
    expect(s.applyAdd('offline', 'tag-1')).toBe(false);
    expect(s.has('offline')).toBe(false);

    // A fresh concurrent tag still wins
    expect(s.applyAdd('offline', 'tag-2')).toBe(true);
    expect(s.has('offline')).toBe(true);
  });
});

describe('RgaText', () => {
  it('merges concurrent multi-character inserts without interleaving', () => {
    const base = new RgaText();
    const initOps = base.computeLocalDiffOps('Hello !', 'seed');

    const rA = new RgaText();
    const rB = new RgaText();
    for (const op of initOps) {
      if (op.kind === 'insert') {
        rA.applyInsert(op.id, op.originLeft, op.value);
        rB.applyInsert(op.id, op.originLeft, op.value);
      }
    }

    const opsA = rA.computeLocalDiffOps('Hello Alice!', 'a');
    const opsB = rB.computeLocalDiffOps('Hello Bob!', 'b');

    for (const op of opsB) {
      if (op.kind === 'insert') rA.applyInsert(op.id, op.originLeft, op.value);
      else rA.applyDelete(op.targetId);
    }
    for (const op of opsA) {
      if (op.kind === 'insert') rB.applyInsert(op.id, op.originLeft, op.value);
      else rB.applyDelete(op.targetId);
    }

    expect(rA.toString()).toBe(rB.toString());
    expect(['Hello BobAlice!', 'Hello AliceBob!']).toContain(rA.toString());
  });

  it('buffers out-of-order child inserts and delete-before-insert ops', () => {
    const t = new RgaText();
    const id1 = { lamport: 1, replicaId: 'a' };
    const id2 = { lamport: 2, replicaId: 'a' };
    const id3 = { lamport: 3, replicaId: 'a' };

    // Deliver completely backwards: delete(id2), insert(id3 after id2), insert(id2 after id1), insert(id1)
    t.applyDelete(id2);
    t.applyInsert(id3, id2, 'C');
    expect(t.toString()).toBe('');

    t.applyInsert(id2, id1, 'B');
    expect(t.toString()).toBe('');
    expect(t.stats().pendingInserts).toBe(2);

    t.applyInsert(id1, null, 'A');
    expect(t.toString()).toBe('AC');
    expect(t.stats().pendingInserts).toBe(0);
    expect(t.stats().pendingDeletes).toBe(0);
    expect(t.stats().tombstoneCount).toBe(1);
  });

  it('preserves cursor anchors across remote insertions and deletions', () => {
    const t = new RgaText();
    t.computeLocalDiffOps('Hello world', 'a');

    // Cursor right after "Hello " (index 6)
    const anchor = t.anchorAt(6);
    expect(t.resolveAnchor(anchor)).toBe(6);

    // Remote inserts ">> " at the beginning
    const p1 = { lamport: 100, replicaId: 'b' };
    const p2 = { lamport: 101, replicaId: 'b' };
    const p3 = { lamport: 102, replicaId: 'b' };
    t.applyInsert(p1, null, '>');
    t.applyInsert(p2, p1, '>');
    t.applyInsert(p3, p2, ' ');

    expect(t.toString()).toBe('>> Hello world');
    expect(t.resolveAnchor(anchor)).toBe(9);
  });

  it('takes and returns cursor offsets in UTF-16 units, like the DOM', () => {
    const local = new RgaText();
    const remote = new RgaText();
    const text = '\u{1f600}a\u{1f469}\u200d\u{1f4bb}b';
    for (const op of local.computeLocalDiffOps(text, 'a')) {
      if (op.kind === 'insert') remote.applyInsert(op.id, op.originLeft, op.value);
    }

    // Every offset a caret can have, as local and as remote cursor.
    let offset = 0;
    for (const ch of ['', ...Array.from(text)]) {
      offset += ch.length;
      const anchor = local.anchorAt(offset);
      expect(local.resolveAnchor(anchor)).toBe(offset);
      expect(remote.resolveAnchor(anchor)).toBe(offset);
    }
    expect(offset).toBe(text.length);
    expect(local.resolveAnchor(local.anchorAt(999))).toBe(text.length);
    // Inside a surrogate pair there is no character boundary; the one before is used.
    expect(local.resolveAnchor(local.anchorAt(1))).toBe(0);

    // A selection of "a" stays on "a" when someone inserts an emoji before it.
    const selection = [local.anchorAt(2), local.anchorAt(3)];
    local.applyInsert({ lamport: 100, replicaId: 'b' }, null, '\u{1f389}');
    const [start, end] = selection.map((anchor) => local.resolveAnchor(anchor));
    expect(local.toString().slice(start, end)).toBe('a');
  });

  it('converges across 20 randomized arrival permutations from 4 replicas', () => {
    const replicas = ['r1', 'r2', 'r3', 'r4'];
    const allOps: RgaDiffOp[] = [];
    const base = new RgaText();
    const seedOps = base.computeLocalDiffOps('start', 'seed');
    allOps.push(...seedOps);

    for (let idx = 0; idx < replicas.length; idx++) {
      const r = new RgaText();
      for (const op of seedOps) {
        if (op.kind === 'insert') r.applyInsert(op.id, op.originLeft, op.value);
      }
      const nextText = idx % 2 === 0 ? `start-${replicas[idx]}` : `${replicas[idx]}-start`;
      allOps.push(...r.computeLocalDiffOps(nextText, replicas[idx]));
    }

    const reference = new RgaText();
    for (const op of allOps) {
      if (op.kind === 'insert') reference.applyInsert(op.id, op.originLeft, op.value);
      else reference.applyDelete(op.targetId);
    }
    const expected = reference.toString();

    const rng = mulberry32(42);
    for (let trial = 0; trial < 20; trial++) {
      const permuted = shuffle(allOps, rng);
      const clone = new RgaText();
      for (const op of permuted) {
        if (op.kind === 'insert') clone.applyInsert(op.id, op.originLeft, op.value);
        else clone.applyDelete(op.targetId);
      }
      expect(clone.toString()).toBe(expected);
      expect(clone.stats().pendingInserts).toBe(0);
      expect(clone.stats().pendingDeletes).toBe(0);
    }
  });
});
