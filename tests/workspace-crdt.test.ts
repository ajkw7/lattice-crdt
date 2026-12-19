import { describe, expect, it } from 'vitest';
import { createSeedOps, WorkspaceCRDT } from '../src/shared/crdt/workspace-crdt.js';

function shuffle<T>(items: readonly T[], seed: number): T[] {
  let s = seed;
  const rng = () => {
    s = (s * 1664525 + 1013904223) >>> 0;
    return s / 0x100000000;
  };
  const copy = items.slice();
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

describe('WorkspaceCRDT', () => {
  it('deduplicates deterministic seed ops identically across replicas', () => {
    const a = new WorkspaceCRDT('peer-a');
    const b = new WorkspaceCRDT('peer-b');

    const seedA = createSeedOps();
    const seedB = createSeedOps();
    a.applyOps(seedA);
    b.applyOps(seedB);

    // Cross-apply seeds: should be 100% no-op
    expect(a.applyOps(seedB)).toHaveLength(0);
    expect(b.applyOps(seedA)).toHaveLength(0);
    expect(a.exportDebugSnapshot().documents).toEqual(b.exportDebugSnapshot().documents);
  });

  it('converges documents, tags, text, and tasks under shuffled op delivery', () => {
    const rA = new WorkspaceCRDT('peer-a');
    const rB = new WorkspaceCRDT('peer-b');
    const seed = createSeedOps();
    rA.applyOps(seed);
    rB.applyOps(seed);

    const { docId, ops: createOps } = rA.createDocument('Architecture Notes', '#818cf8');
    const initTextOps = rA.updateDocumentText(docId, 'Draft spec');
    rB.applyOps([...createOps, ...initTextOps]);

    // Divergent concurrent edits
    const opsA = [
      ...rA.setDocumentTitle(docId, 'Architecture v2'),
      ...rA.addTag(docId, 'crdt'),
      ...rA.addTag(docId, 'design'),
      ...rA.updateDocumentText(docId, 'Draft spec — offline A'),
      ...rA.addTask(docId, 'Write tests', 'high').ops
    ];

    const taskB = rB.addTask(docId, 'Deploy server', 'medium');
    const opsB = [
      ...rB.setDocumentTitle(docId, 'Architecture Final'),
      ...rB.addTag(docId, 'websocket'),
      ...rB.updateDocumentText(docId, 'Draft spec — offline B'),
      ...taskB.ops,
      ...rB.setTaskDone(docId, taskB.taskId, true)
    ];

    const combined = shuffle([...seed, ...createOps, ...initTextOps, ...opsA, ...opsB], 1337);

    const rC = new WorkspaceCRDT('peer-c');
    rC.applyOps(combined);

    rA.applyOps(opsB);
    rB.applyOps(opsA);

    const docA = rA.getDocument(docId);
    const docB = rB.getDocument(docId);
    const docC = rC.getDocument(docId);

    expect(docA).not.toBeNull();
    expect(docA).toEqual(docB);
    expect(docA).toEqual(docC);
    expect(docA!.tags).toEqual(['crdt', 'design', 'websocket']);
    expect(docA!.tasks).toHaveLength(2);
  });
});
