import { spawn } from 'node:child_process';
import * as fs from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { build } from 'vite';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { packOps, unpackLine } from '../src/server/op-runs.js';
import { RoomStore } from '../src/server/room-store.js';
import { createSeedOps, WorkspaceCRDT } from '../src/shared/crdt/workspace-crdt.js';
import { SeqRangeSet } from '../src/shared/protocol/seq-ranges.js';
import type { CrdtOp } from '../src/shared/protocol/types.js';

vi.mock('node:fs', async (importOriginal) => {
  const actual = await importOriginal<typeof import('node:fs')>();
  return {
    ...actual,
    writeFileSync: vi.fn(actual.writeFileSync),
    fsyncSync: vi.fn(actual.fsyncSync),
    renameSync: vi.fn(actual.renameSync)
  };
});

const ROOM = 'room';

function random(seed: number): (below: number) => number {
  let s = seed;
  return (below) => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return Math.floor((s / 0x100000000) * below);
  };
}

/** One browser: what is in memory, and what of it survives closing the tab. */
class Client {
  crdt!: WorkspaceCRDT;
  private stored = new Map<string, CrdtOp>();
  private dropped = new SeqRangeSet();
  private loads = 0;

  /** A client of an older version ignores `droppedSeqs`. */
  constructor(private readonly name: string, private readonly understandsDropped: boolean) {
    this.reload();
  }

  reload(): void {
    this.crdt = new WorkspaceCRDT(`${this.name}${this.loads++}`);
    this.crdt.applyOps(Array.from(this.stored.values()));
    this.crdt.skipSeqs(this.dropped.since());
  }

  edit(make: (crdt: WorkspaceCRDT) => CrdtOp[]): void {
    for (const op of make(this.crdt)) this.stored.set(op.opId, op);
  }

  /** `isSaved` decides which received ops reach local storage before the tab closes. */
  sync(stores: RoomStore[], isSaved: () => boolean = () => true): void {
    const [store] = stores;
    const vv = this.crdt.getVersionVector();
    const missing = store.getOpsSince(ROOM, vv);
    const dropped = store.getDroppedSince(ROOM, vv);
    const push = this.crdt.getOpsSince(store.getVersionVector(ROOM));
    for (const op of this.crdt.applyOps(missing)) if (isSaved()) this.stored.set(op.opId, op);
    if (this.understandsDropped) {
      this.dropped.addAll(dropped);
      this.crdt.skipSeqs(dropped);
    }
    for (const s of stores) s.appendOps(ROOM, push);
    for (const op of push) expect(store.hasExactOp(ROOM, op)).toBe(true);
  }
}

function randomEdit(crdt: WorkspaceCRDT, rnd: (below: number) => number): CrdtOp[] {
  const docs = crdt.listDocuments();
  if (docs.length === 0 || (docs.length < 4 && rnd(12) === 0)) return crdt.createDocument(`Doc ${rnd(100)}`).ops;
  const doc = crdt.getDocument(docs[rnd(docs.length)].id)!;
  const task = doc.tasks[rnd(doc.tasks.length)];
  switch (rnd(12)) {
    case 0:
      return crdt.setDocumentTitle(doc.id, `Title ${rnd(1000)}`);
    case 1:
      return crdt.addTask(doc.id, `Task ${rnd(100)}`).ops;
    case 2:
      return task ? crdt.setTaskTitle(doc.id, task.id, `Task ${rnd(100)}`) : [];
    case 3:
      return task ? crdt.setTaskDone(doc.id, task.id, rnd(2) === 0) : [];
    case 4:
      return task && rnd(3) === 0 ? crdt.deleteTask(doc.id, task.id) : crdt.addTag(doc.id, `tag${rnd(5)}`);
    case 5:
      return crdt.removeTag(doc.id, `tag${rnd(5)}`);
    case 6:
      return rnd(6) === 0 ? crdt.deleteDocument(doc.id) : crdt.setDocumentAccent(doc.id, `#${rnd(10)}`);
    default: {
      const chars = Array.from(doc.text);
      const at = rnd(chars.length + 1);
      const words = ['hello ', '\u{1f600}', 'x', 'lattice', '', ''];
      chars.splice(at, rnd(8), ...Array.from(words[rnd(words.length)]));
      return crdt.updateDocumentText(doc.id, chars.join(''));
    }
  }
}

function documentsOf(store: RoomStore): unknown {
  const crdt = new WorkspaceCRDT('reader');
  crdt.applyOps(store.getAllOps(ROOM));
  return crdt.exportDebugSnapshot().documents;
}

/** Types and deletes text and retypes a title, as one replica. */
function typingHistory(replicaId = 'writer', rounds = 40): CrdtOp[] {
  const crdt = new WorkspaceCRDT(replicaId);
  const { docId, ops } = crdt.createDocument('');
  for (let i = 0; i < rounds; i++) {
    ops.push(...crdt.setDocumentTitle(docId, `Title ${i}`));
    ops.push(...crdt.updateDocumentText(docId, `kept ${i} and some more text`));
    ops.push(...crdt.updateDocumentText(docId, `kept ${i}`));
  }
  return ops;
}

describe('room compaction', () => {
  let dir: string;
  let file: string;

  beforeEach(() => {
    dir = fs.mkdtempSync(join(tmpdir(), 'lattice-compact-'));
    file = join(dir, `${ROOM}.ndjson`);
  });
  afterEach(() => {
    vi.restoreAllMocks();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it.each(Array.from({ length: 25 }, (_, i) => i + 1))(
    'converges with offline clients, closed tabs, restarts and compactions (seed %i)',
    (seed) => {
      const rnd = random(seed);
      let now = 1_700_000_000_000;
      vi.spyOn(Date, 'now').mockImplementation(() => (now += rnd(3)));

      const options = { compactAfter: 15 };
      let store = new RoomStore(dir, options);
      const everything = new RoomStore(null, { compactAfter: Infinity });
      const clients = [new Client('a', true), new Client('b', true), new Client('c', true), new Client('old', false)];
      // The last two are offline most of the time.
      const chanceToSync = [2, 3, 60, 40];

      for (let step = 0; step < 500; step++) {
        const i = rnd(clients.length);
        const client = clients[i];
        client.edit((crdt) => randomEdit(crdt, rnd));
        if (rnd(chanceToSync[i]) === 0) {
          const losesSome = rnd(3) === 0;
          client.sync([store, everything], () => !losesSome || rnd(2) === 0);
          if (losesSome) client.reload();
        }
        if (rnd(60) === 0) store = new RoomStore(dir, options);
      }
      for (let round = 0; round < 2; round++) for (const client of clients) client.sync([store, everything]);

      const expected = documentsOf(everything);
      expect(documentsOf(store)).toEqual(expected);
      expect(documentsOf(new RoomStore(dir, options))).toEqual(expected);
      for (const client of clients) expect(client.crdt.exportDebugSnapshot().documents).toEqual(expected);

      expect(store.getAllOps(ROOM).length).toBeLessThan(everything.getAllOps(ROOM).length);
      expect(store.getVersionVector(ROOM)).toEqual(everything.getVersionVector(ROOM));
      // Nobody asks for dropped ops again, not even after a reload.
      clients[0].reload();
      expect(store.getOpsSince(ROOM, clients[0].crdt.getVersionVector())).toEqual([]);
    }
  );

  it('loads a log of an older version, compacts it once and removes deleted text', () => {
    const ops = typingHistory();
    fs.writeFileSync(file, ops.map((op) => `${JSON.stringify(op)}\n`).join(''));
    const before = documentsOf(new RoomStore(dir));
    const sizeBefore = fs.statSync(file).size;

    const store = new RoomStore(dir, { compactAfter: 100 });
    const compacted = fs.readFileSync(file, 'utf8');
    expect(compacted.length).toBeLessThan(sizeBefore / 10);
    expect(compacted).not.toContain('some more');
    expect(documentsOf(store)).toEqual(before);
    expect(store.getVersionVector(ROOM)).toEqual({ writer: ops.length });

    const reloaded = new RoomStore(dir, { compactAfter: 100 });
    expect(reloaded.getAllOps(ROOM)).toEqual(store.getAllOps(ROOM));
    expect(fs.readFileSync(file, 'utf8')).toBe(compacted);
    expect(fs.readdirSync(dir)).toEqual([`${ROOM}.ndjson`]);
  });

  it('acknowledges ops again that were dropped or blanked, and does not store them twice', () => {
    const ops = typingHistory();
    const store = new RoomStore(dir, { compactAfter: 100 });
    store.appendOps(ROOM, ops);
    const kept = store.getAllOps(ROOM);
    expect(kept.length).toBeLessThan(ops.length);
    expect(store.appendOps(ROOM, ops)).toEqual([]);
    expect(ops.every((op) => store.hasExactOp(ROOM, op))).toBe(true);
    expect(store.getAllOps(ROOM)).toEqual(kept);

    const insert = kept.find((op) => op.type === 'doc:text-insert' && op.value !== '')!;
    expect(store.hasExactOp(ROOM, { ...insert, value: 'other' } as CrdtOp)).toBe(false);
  });

  it('keeps the position of text typed offline after a character that was deleted meanwhile', () => {
    const online = new WorkspaceCRDT('online');
    const { docId, ops } = online.createDocument('Doc');
    ops.push(...online.updateDocumentText(docId, 'one two'));
    const offline = new WorkspaceCRDT('offline');
    offline.applyOps(ops);
    const typed = offline.updateDocumentText(docId, 'one two!!!');

    const store = new RoomStore(dir, { compactAfter: 10 });
    store.appendOps(ROOM, [...ops, ...online.updateDocumentText(docId, 'one ')]);
    expect(store.getAllOps(ROOM).some((op) => op.type === 'doc:text-insert' && op.value === '')).toBe(true);
    store.appendOps(ROOM, typed);
    expect(documentsOf(store)).toMatchObject([{ text: 'one !!!' }]);
  });

  it('copies lines it cannot read', () => {
    const foreign = ['{"type":"from-a-newer-version"}', '{"opId":"torn'];
    const lines = typingHistory().map((op) => JSON.stringify(op));
    fs.writeFileSync(file, [...foreign, ...lines, ''].join('\n'));
    new RoomStore(dir, { compactAfter: 100 });
    const content = fs.readFileSync(file, 'utf8').split('\n');
    expect(content[0]).toContain('"compacted"');
    expect(content).toEqual(expect.arrayContaining(foreign));
  });

  it('packs runs without loss and writes unusual ops in full', () => {
    const typed = typingHistory('w', 3);
    const backspaced = new WorkspaceCRDT('b');
    const { docId, ops } = backspaced.createDocument('');
    for (const text of ['abc\u{1f600}', 'abc', 'ab', 'a', '']) ops.push(...backspaced.updateDocumentText(docId, text));
    const plain: CrdtOp[] = Array.from({ length: 3 }, (_, i) => ({
      opId: `x:${i + 1}`,
      replicaId: 'x',
      seq: i + 1,
      hlc: { wallTime: 5, counter: i, nodeId: 'x' },
      type: 'doc:text-insert',
      docId: 'd',
      id: { lamport: i + 1, replicaId: 'x' },
      originLeft: i === 0 ? null : { lamport: i, replicaId: 'x' },
      value: 'v'
    }));
    const withChange = (change: object) => plain.map((op, i) => (i === 1 ? ({ ...op, ...change } as CrdtOp) : op));
    const cases = [
      createSeedOps(),
      typed,
      ops,
      plain,
      withChange({ value: 'two' }),
      withChange({ extra: true }),
      withChange({ opId: 'custom' }),
      withChange({ value: '\ud83d' }),
      withChange({ hlc: { wallTime: 0.1, counter: 7.5, nodeId: 'other' } })
    ];
    for (const original of cases) {
      const lines = Array.from(packOps(original));
      expect(lines.flatMap((line) => unpackLine(JSON.parse(line)))).toEqual(original);
    }
    expect(Array.from(packOps(plain))).toHaveLength(1);
    expect(unpackLine({ ...JSON.parse(Array.from(packOps(plain))[0]), text: 'v' })).toBeNull();
  });

  describe('interrupted compaction', () => {
    const ops = typingHistory();

    it.each(['writeFileSync', 'fsyncSync', 'renameSync'] as const)('keeps every edit when %s fails', async (step) => {
      vi.spyOn(console, 'warn').mockImplementation(() => undefined);
      const store = new RoomStore(dir, { compactAfter: 200 });
      store.appendOps(ROOM, ops.slice(0, 150));
      const write = (await vi.importActual<typeof import('node:fs')>('node:fs')).writeFileSync;
      if (step === 'writeFileSync') {
        // The append itself works; the third write is in the middle of the temp file.
        let calls = 0;
        vi.mocked(fs.writeFileSync).mockImplementation((...args) => {
          if (++calls === 3) throw new Error('disk full');
          return write(...args);
        });
      } else {
        vi.mocked(fs[step]).mockImplementationOnce(() => {
          throw new Error('disk full');
        });
      }
      expect(store.appendOps(ROOM, ops.slice(150))).toHaveLength(ops.length - 150);
      vi.mocked(fs.writeFileSync).mockImplementation(write);

      expect(console.warn).toHaveBeenCalledOnce();
      expect(store.getAllOps(ROOM)).toEqual(ops);
      expect(fs.readdirSync(dir)).toEqual([`${ROOM}.ndjson`]);
      expect(new RoomStore(dir).getAllOps(ROOM)).toEqual(ops);
      // The next attempt succeeds.
      expect(new RoomStore(dir, { compactAfter: 200 }).getAllOps(ROOM).length).toBeLessThan(ops.length);
    });

    it('ignores a partial temp file and replaces it later', () => {
      fs.writeFileSync(file, ops.map((op) => `${JSON.stringify(op)}\n`).join(''));
      fs.writeFileSync(`${file}.tmp`, '{"type":"compacted","version":1,"dropp');
      expect(new RoomStore(dir).getAllOps(ROOM)).toEqual(ops);
      new RoomStore(dir, { compactAfter: 100 });
      expect(fs.readdirSync(dir)).toEqual([`${ROOM}.ndjson`]);
    });

    it('loses no acknowledged edit when the process is killed', async () => {
      const outDir = join(dir, 'build');
      await build({
        configFile: false,
        logLevel: 'silent',
        build: { ssr: 'src/server/room-store.ts', outDir, rollupOptions: { output: { entryFileNames: 'store.mjs' } } }
      });
      const data = join(dir, 'data');
      const opsFile = join(dir, 'ops.json');
      const history = typingHistory('writer', 400);
      fs.writeFileSync(opsFile, JSON.stringify(history));
      const script = join(dir, 'writer.mjs');
      fs.writeFileSync(
        script,
        `import { RoomStore } from ${JSON.stringify(pathToFileURL(join(outDir, 'store.mjs')).href)};
         import { readFileSync, writeSync } from 'node:fs';
         const ops = JSON.parse(readFileSync(process.argv[2], 'utf8'));
         const store = new RoomStore(process.argv[3], { compactAfter: 25 });
         let next = store.getVersionVector('${ROOM}').writer ?? 0;
         while (next < ops.length) {
           store.appendOps('${ROOM}', ops.slice(next, next + 7));
           next = Math.min(ops.length, next + 7);
           writeSync(1, next + '\\n');
         }`
      );

      const rnd = random(7);
      let acknowledged = 0;
      let kills = 0;
      for (let round = 0; round < 8; round++) {
        await new Promise<void>((resolve, reject) => {
          const child = spawn(process.execPath, [script, opsFile, data], { stdio: ['ignore', 'pipe', 'inherit'] });
          let output = '';
          let timer: ReturnType<typeof setTimeout> | null = null;
          child.stdout.on('data', (chunk: Buffer) => {
            output += chunk.toString();
            timer ??= setTimeout(() => child.kill('SIGKILL'), rnd(120));
          });
          child.on('error', reject);
          child.on('close', (_code, signal) => {
            if (timer) clearTimeout(timer);
            if (signal) kills += 1;
            const complete = output.slice(0, output.lastIndexOf('\n') + 1).trim();
            if (complete) acknowledged = Number(complete.split('\n').pop());
            resolve();
          });
        });
        const store = new RoomStore(data, { compactAfter: Infinity });
        const seen = store.getVersionVector(ROOM).writer ?? 0;
        expect(seen).toBeGreaterThanOrEqual(acknowledged);
        const reference = new RoomStore(null, { compactAfter: Infinity });
        reference.appendOps(ROOM, history.slice(0, seen));
        expect(documentsOf(store)).toEqual(documentsOf(reference));
        if (seen === history.length) break;
      }
      expect(kills).toBeGreaterThan(0);
    }, 60_000);
  });
});
