import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { IDBFactory, IDBKeyRange, IDBObjectStore } from 'fake-indexeddb';
import WebSocket from 'ws';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createReplicaId } from '../src/client/replica-id.js';
import { MemoryStorageAdapter, type StorageAdapter } from '../src/client/storage/adapter.js';
import { IndexedDBStorageAdapter } from '../src/client/storage/indexeddb.js';
import { SyncEngine } from '../src/client/sync/sync-engine.js';
import type { WebSocketLike } from '../src/client/sync/ws-transport.js';
import { RoomStore } from '../src/server/room-store.js';
import { createSyncServer, type SyncServerInstance } from '../src/server/sync-server.js';
import { WorkspaceCRDT } from '../src/shared/crdt/workspace-crdt.js';
import { groupByReplica } from '../src/shared/protocol/compaction.js';
import { packRuns, unpackLine } from '../src/shared/protocol/op-runs.js';
import { SeqRangeSet } from '../src/shared/protocol/seq-ranges.js';
import type { ClientWsMessage, CrdtOp, ServerWsMessage, VersionVector } from '../src/shared/protocol/types.js';

const ROOM = 'room';
const NS = 'room::default';

function random(seed: number): (below: number) => number {
  let s = seed;
  return (below) => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    return Math.floor((s / 0x100000000) * below);
  };
}

function randomEdit(crdt: WorkspaceCRDT, rnd: (below: number) => number): CrdtOp[] {
  const docs = crdt.listDocuments();
  if (docs.length === 0 || (docs.length < 3 && rnd(12) === 0)) return crdt.createDocument(`Doc ${rnd(100)}`).ops;
  const doc = crdt.getDocument(docs[rnd(docs.length)].id)!;
  const task = doc.tasks[rnd(doc.tasks.length)];
  switch (rnd(10)) {
    case 0:
      return crdt.setDocumentTitle(doc.id, `Title ${rnd(1000)}`);
    case 1:
      return crdt.addTask(doc.id, `Task ${rnd(100)}`).ops;
    case 2:
      return task ? crdt.setTaskDone(doc.id, task.id, rnd(2) === 0) : [];
    case 3:
      return task && rnd(3) === 0 ? crdt.deleteTask(doc.id, task.id) : crdt.addTag(doc.id, `tag${rnd(5)}`);
    case 4:
      return rnd(8) === 0 ? crdt.deleteDocument(doc.id) : crdt.removeTag(doc.id, `tag${rnd(5)}`);
    default: {
      const chars = Array.from(doc.text);
      const words = ['hello ', '\u{1f600}', 'x', '', ''];
      chars.splice(rnd(chars.length + 1), rnd(6), ...Array.from(words[rnd(words.length)]));
      return crdt.updateDocumentText(doc.id, chars.join(''));
    }
  }
}

/** Types and deletes text and retypes a title, as one replica. */
function typingHistory(replicaId = 'writer', rounds = 20): { crdt: WorkspaceCRDT; docId: string; ops: CrdtOp[] } {
  const crdt = new WorkspaceCRDT(replicaId);
  const { docId, ops } = crdt.createDocument('');
  for (let i = 0; i < rounds; i++) {
    ops.push(...crdt.setDocumentTitle(docId, `Title ${i}`));
    ops.push(...crdt.updateDocumentText(docId, `kept ${i} and some more text`));
    ops.push(...crdt.updateDocumentText(docId, `kept ${i}`));
  }
  return { crdt, docId, ops };
}

/** Ops that a server with this version vector has. */
function upTo(vv: VersionVector): (op: CrdtOp) => boolean {
  return (op) => op.seq <= (vv[op.replicaId] ?? 0);
}

/** What a tab has after it is opened. */
async function open(storage: StorageAdapter, replicaId = 'reader'): Promise<WorkspaceCRDT> {
  const crdt = new WorkspaceCRDT(replicaId);
  crdt.applyOps(await storage.loadAllOps(NS));
  crdt.applyOps(await storage.loadOutbox(NS));
  crdt.skipSeqs(await storage.loadDroppedSeqs(NS));
  return crdt;
}

function stateOf(crdt: WorkspaceCRDT): unknown {
  return { documents: crdt.exportDebugSnapshot().documents, versionVector: crdt.getVersionVector() };
}

function documentsOf(ops: readonly CrdtOp[]): unknown {
  const crdt = new WorkspaceCRDT('reader');
  crdt.applyOps(ops);
  return crdt.exportDebugSnapshot().documents;
}

/** Every record of a store, however it is keyed. */
function rawRecords(storeName: string): Promise<Array<Record<string, unknown>>> {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open('lattice_db_v1', 1);
    request.onerror = () => reject(request.error);
    request.onsuccess = () => {
      const all = request.result.transaction(storeName).objectStore(storeName).getAll();
      all.onsuccess = () => {
        request.result.close();
        resolve(all.result);
      };
    };
  });
}

type Break = 'throw' | 'abort';

/** Makes the packed record number `n` fail, as a full disk or a closed tab would. */
function breakPackedWrite(n: number, how: Break): { restore: () => void } {
  const put = IDBObjectStore.prototype.put;
  let calls = 0;
  const spy = vi.spyOn(IDBObjectStore.prototype, 'put').mockImplementation(function (this: IDBObjectStore, value, key) {
    if (Array.isArray((value as { namespace?: unknown }).namespace) && this.name === 'ops' && ++calls === n) {
      if (how === 'throw') throw new Error('QuotaExceededError');
      const request = put.call(this as never, value, key);
      this.transaction.abort();
      return request as never;
    }
    return put.call(this as never, value, key) as never;
  } as never);
  return { restore: () => spy.mockRestore() };
}

beforeEach(() => {
  vi.stubGlobal('indexedDB', new IDBFactory());
  vi.stubGlobal('IDBKeyRange', IDBKeyRange);
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe('compaction of the browser storage', () => {
  const { ops } = typingHistory();
  const everythingAcknowledged = upTo({ writer: ops.length });

  it('opens a database of the previous version, compacts it and keeps the outbox', async () => {
    const unsent = new WorkspaceCRDT('other');
    unsent.applyOps(ops);
    const waiting = unsent.updateDocumentText(unsent.listDocuments()[0].id, 'kept');
    // Written the way the previous version did it.
    await new Promise<void>((resolve, reject) => {
      const request = indexedDB.open('lattice_db_v1', 1);
      request.onupgradeneeded = () => {
        for (const name of ['ops', 'outbox']) {
          request.result.createObjectStore(name, { keyPath: 'key' }).createIndex('namespace', 'namespace', { unique: false });
        }
        request.result.createObjectStore('meta', { keyPath: 'namespace' });
      };
      request.onsuccess = () => {
        const tx = request.result.transaction(['ops', 'outbox', 'meta'], 'readwrite');
        for (const op of [...ops, ...waiting]) tx.objectStore('ops').put({ key: `${NS}::${op.opId}`, namespace: NS, op });
        for (const op of waiting) tx.objectStore('outbox').put({ key: `${NS}::${op.opId}`, namespace: NS, op });
        tx.objectStore('meta').put({ namespace: NS, meta: { profile: {}, lastActiveDocId: 'd', seeded: true } });
        tx.oncomplete = () => {
          request.result.close();
          resolve();
        };
        tx.onerror = () => reject(tx.error);
      };
    });

    const storage = new IndexedDBStorageAdapter();
    const before = stateOf(await open(storage));
    const sizeBefore = JSON.stringify(await rawRecords('ops')).length;
    expect(await storage.compactLog(NS, everythingAcknowledged, 100)).toBe(true);

    expect(stateOf(await open(storage))).toEqual(before);
    expect(await storage.loadOutbox(NS)).toEqual(waiting);
    expect((await storage.loadMeta(NS))?.lastActiveDocId).toBe('d');
    const records = await rawRecords('ops');
    expect(JSON.stringify(records).length).toBeLessThan(sizeBefore / 5);
    // The previous version only sees records of the plain namespace, and all of those are still ops.
    expect(records.filter((r) => r.namespace === NS).map((r) => (r.op as CrdtOp).opId)).toEqual(
      waiting.map((op) => op.opId)
    );
    // Not due again until there are enough new ops.
    expect(await storage.compactLog(NS, everythingAcknowledged, 1)).toBe(false);
  });

  it.each([
    ['IndexedDB', () => new IndexedDBStorageAdapter()],
    ['memory', () => new MemoryStorageAdapter()]
  ])('never touches ops that are in the outbox or that the server may not have (%s)', async (_name, create) => {
    const storage = create();
    await storage.saveOps(NS, ops);
    const overwritten = ops.filter((op) => op.type === 'doc:set-title');
    const inOutbox = overwritten[1];
    await storage.saveOutboxOps(NS, [inOutbox]);
    const acknowledged = overwritten[10].seq;

    expect(await storage.compactLog(NS, upTo({ writer: acknowledged }), 1)).toBe(true);
    const kept = await storage.loadAllOps(NS);
    const byId = new Map(kept.map((op) => [op.opId, op]));
    for (const op of [inOutbox, ...ops.filter((o) => o.seq > acknowledged)]) expect(byId.get(op.opId)).toEqual(op);
    expect(byId.has(overwritten[2].opId)).toBe(false);
    expect(await storage.loadOutbox(NS)).toEqual([inOutbox]);
    expect(stateOf(await open(storage))).toEqual({ documents: documentsOf(ops), versionVector: { writer: ops.length } });
  });

  it.each<[Break, number]>([
    ['throw', 1],
    ['throw', 2],
    ['abort', 1],
    ['abort', 2]
  ])('leaves the stored log as it was when it fails halfway (%s at record %i)', async (how, n) => {
    const storage = new IndexedDBStorageAdapter();
    await storage.saveOps(NS, ops);
    // Once for the first compaction, and once with a packed log to replace.
    for (let round = 0; round < 2; round++) {
      const before = await rawRecords('ops');
      const broken = breakPackedWrite(n, how);
      await expect(storage.compactLog(NS, everythingAcknowledged, 1)).rejects.toThrow();
      broken.restore();
      expect(await rawRecords('ops')).toEqual(before);
      expect(await storage.compactLog(NS, everythingAcknowledged, 1)).toBe(true);
      expect(documentsOf(await storage.loadAllOps(NS))).toEqual(documentsOf(ops));
      await storage.saveOps(NS, ops);
    }
  });

  it('works while other tabs write, compact and read', async () => {
    const tabs = [new IndexedDBStorageAdapter(), new IndexedDBStorageAdapter(), new IndexedDBStorageAdapter()];
    await tabs[0].saveOps(NS, ops.slice(0, 300));
    const work: Array<Promise<unknown>> = [];
    const reads: Array<Promise<CrdtOp[]>> = [];
    for (let at = 300; at < ops.length; at += 50) {
      const batch = ops.slice(at, at + 50);
      work.push(tabs[1].saveOps(NS, batch), tabs[2].saveOutboxOps(NS, batch));
      work.push(tabs[0].compactLog(NS, upTo({ writer: at }), 1), tabs[2].compactLog(NS, upTo({ writer: at + 25 }), 1));
      // Another tab can store an op again that was dropped already.
      work.push(tabs[2].saveOps(NS, ops.slice(at - 100, at)));
      reads.push(tabs[1].loadAllOps(NS));
      work.push(tabs[2].removeOutboxOps(NS, batch.map((op) => op.opId)));
    }
    await Promise.all(work);
    for (const [i, read] of reads.entries()) {
      expect(documentsOf(await read)).toEqual(documentsOf(ops.slice(0, 350 + i * 50)));
    }
    await tabs[0].compactLog(NS, everythingAcknowledged, 1);
    expect(stateOf(await open(tabs[1]))).toEqual({ documents: documentsOf(ops), versionVector: { writer: ops.length } });

    await tabs[2].clearNamespace(NS);
    expect(await rawRecords('ops')).toEqual([]);
  });

  it('splits a large log into several records and keeps namespaces apart', async () => {
    const large = ops.map((op) => (op.type === 'doc:add' ? { ...op, tag: 'x'.repeat(700_000) } : op));
    const big = typingHistory('second', 1).ops.map((op) => (op.type === 'doc:add' ? { ...op, tag: 'y'.repeat(700_000) } : op));
    const storage = new IndexedDBStorageAdapter();
    await storage.saveOps(NS, [...large, ...big]);
    await storage.saveOps(`${NS}2`, ops);
    expect(await storage.compactLog(NS, upTo({ writer: 1e6, second: 1e6 }), 1)).toBe(true);
    expect((await rawRecords('ops')).filter((r) => Array.isArray(r.key)).length).toBe(3);
    expect(documentsOf(await storage.loadAllOps(NS))).toEqual(documentsOf([...large, ...big]));
    expect(await storage.loadAllOps(`${NS}2`)).toHaveLength(ops.length);
    await storage.clearNamespace(NS);
    expect(await storage.loadAllOps(`${NS}2`)).toHaveLength(ops.length);
  });

  it.each(Array.from({ length: 20 }, (_, i) => i + 1))(
    'converges with several tabs, crashes and failing compactions (seed %i)',
    async (seed) => {
      const rnd = random(seed);
      let now = 1_700_000_000_000;
      vi.spyOn(Date, 'now').mockImplementation(() => (now += rnd(3)));

      const server = new RoomStore(null, { compactAfter: 40 });
      const everything = new RoomStore(null, { compactAfter: Infinity });
      /** Edits whose write finished before their tab went away. */
      const durable = new Map<string, CrdtOp>();
      let loads = 0;

      class Tab {
        readonly storage = new IndexedDBStorageAdapter();
        crdt!: WorkspaceCRDT;
        outbox = new Map<string, CrdtOp>();

        async load(): Promise<this> {
          this.crdt = await open(this.storage, `tab${loads++}`);
          this.outbox = new Map((await this.storage.loadOutbox(NS)).map((op) => [op.opId, op]));
          return this;
        }

        async edit(): Promise<void> {
          const made = randomEdit(this.crdt, rnd);
          for (const op of made) this.outbox.set(op.opId, op);
          // The tab may go away between the two writes.
          await this.storage.saveOps(NS, made);
          for (const op of made) durable.set(op.opId, op);
          if (rnd(10) > 0) await this.storage.saveOutboxOps(NS, made);
        }

        async sync(): Promise<void> {
          const vv = this.crdt.getVersionVector();
          const applied = this.crdt.applyOps(server.getOpsSince(ROOM, vv));
          this.crdt.skipSeqs(server.getDroppedSince(ROOM, vv));
          for (const op of this.crdt.getOpsSince(server.getVersionVector(ROOM))) this.outbox.set(op.opId, op);
          const push = Array.from(this.outbox.values());
          for (const store of [server, everything]) store.appendOps(ROOM, push);
          for (const op of push) expect(server.hasExactOp(ROOM, op)).toBe(true);
          this.outbox.clear();
          await this.storage.saveOps(NS, rnd(4) === 0 ? applied.filter(() => rnd(2) === 0) : applied);
          await this.storage.removeOutboxOps(NS, push.map((op) => op.opId));
        }

        async compact(): Promise<void> {
          const vv = server.getVersionVector(ROOM);
          if (rnd(3) === 0) {
            const before = await rawRecords('ops');
            const broken = breakPackedWrite(1 + rnd(2), rnd(2) ? 'throw' : 'abort');
            const failed = await this.storage.compactLog(NS, upTo(vv), 5).then(() => false, () => true);
            broken.restore();
            if (failed) expect(await rawRecords('ops')).toEqual(before);
            return;
          }
          const before = await open(this.storage);
          await this.storage.compactLog(NS, upTo(vv), 5);
          expect(stateOf(await open(this.storage))).toEqual(stateOf(before));
        }
      }

      const tabs = [await new Tab().load(), await new Tab().load(), await new Tab().load()];
      for (let step = 0; step < 150; step++) {
        const i = rnd(tabs.length);
        // Tabs work at the same time, except where a compaction is checked or broken.
        await Promise.all([tabs[i].edit(), tabs[(i + 1) % tabs.length].edit()]);
        if (rnd(4) === 0) await tabs[i].sync();
        if (rnd(8) === 0) await tabs[rnd(tabs.length)].compact();
        if (rnd(10) === 0) {
          const vv = server.getVersionVector(ROOM);
          await Promise.all([tabs[0].storage.compactLog(NS, upTo(vv), 5), tabs[1].edit(), tabs[2].storage.compactLog(NS, upTo(vv), 5)]);
        }
        if (rnd(15) === 0) tabs[i] = await new Tab().load();
      }

      // All tabs are gone. What they stored is enough to bring the server up to date.
      const last = await new Tab().load();
      await last.sync();
      for (const op of durable.values()) expect(server.hasExactOp(ROOM, op)).toBe(true);
      const expected = documentsOf(everything.getAllOps(ROOM));
      expect(last.crdt.exportDebugSnapshot().documents).toEqual(expected);
      expect(documentsOf(server.getAllOps(ROOM))).toEqual(expected);
      expect((await last.storage.loadAllOps(NS)).length).toBeLessThan(everything.getAllOps(ROOM).length);
    },
    30_000
  );
});

describe('compaction and packed ops between SyncEngine and server', () => {
  let dir: string;
  let server: SyncServerInstance;
  let engines: SyncEngine[];
  /** Turns the client into one of the previous version, or the server, as the server ignores the field. */
  let withoutRuns: boolean;
  let welcomes: Array<Extract<ServerWsMessage, { type: 'sync:welcome' }>>;
  /** Ids of the ops that clients sent, in order. */
  let sentOps: string[];
  /** Removes the fields that a client or server of an older version does not know. */
  let withoutKnownSeqs: boolean;

  function createEngine(storage: StorageAdapter, compactAfter = 50): SyncEngine {
    const engine = new SyncEngine({
      roomId: ROOM,
      namespace: NS,
      replicaId: createReplicaId(),
      displayName: 'Test',
      color: '#38bdf8',
      wsUrl: server.address().wsUrl,
      storage,
      seedIfEmpty: false,
      disableBroadcastChannel: true,
      retryDelayMs: 100,
      compactAfter,
      webSocketFactory: (url) => {
        const socket = new WebSocket(url);
        socket.on('error', () => undefined);
        socket.on('message', (raw) => {
          const msg = JSON.parse(raw.toString()) as ServerWsMessage;
          if (msg.type === 'sync:welcome') welcomes.push(msg);
        });
        const emit = socket.emit.bind(socket);
        if (withoutKnownSeqs) {
          socket.emit = ((event: string, ...args: unknown[]) => {
            if (event !== 'message') return emit(event, ...args);
            const msg = JSON.parse(String(args[0])) as Record<string, unknown>;
            delete msg.knownSeqs;
            return emit(event, Buffer.from(JSON.stringify(msg)), false);
          }) as typeof socket.emit;
        }
        const send = socket.send.bind(socket);
        socket.send = ((data: string) => {
          const msg = JSON.parse(data) as ClientWsMessage;
          if (withoutRuns && msg.type === 'sync:hello') delete msg.acceptsRuns;
          if (withoutKnownSeqs && msg.type === 'sync:hello') delete msg.knownSeqs;
          if (msg.type === 'sync:ops') sentOps.push(...msg.ops.map((op) => op.opId));
          send(JSON.stringify(msg));
        }) as typeof socket.send;
        return socket as unknown as WebSocketLike;
      }
    });
    engines.push(engine);
    return engine;
  }

  async function start(): Promise<void> {
    server = createSyncServer({ port: 0, dataDir: dir });
    await server.start();
  }

  async function connected(storage: StorageAdapter, compactAfter?: number): Promise<SyncEngine> {
    const engine = createEngine(storage, compactAfter);
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus, { timeout: 5000 }).toBe('synced');
    return engine;
  }

  const compactions = (engine: SyncEngine) =>
    engine.getSnapshot().events.filter((event) => event.summary === 'Compacted the local log').length;

  function edit(engine: SyncEngine, rounds: number): void {
    const docId = engine.getSnapshot().documents[0]?.id ?? engine.createDocument('Doc');
    for (let i = 0; i < rounds; i++) {
      engine.setDocumentTitle(docId, `Title ${i}`);
      engine.updateDocumentText(docId, `text ${i} that grows`);
      engine.updateDocumentText(docId, `text ${i}`);
    }
  }

  beforeEach(async () => {
    dir = mkdtempSync(join(tmpdir(), 'lattice-local-'));
    engines = [];
    withoutRuns = false;
    welcomes = [];
    sentOps = [];
    withoutKnownSeqs = false;
    await start();
  });

  afterEach(async () => {
    for (const engine of engines) engine.dispose();
    await server.stop();
    rmSync(dir, { recursive: true, force: true });
  });

  it('compacts while editing, sends offline edits afterwards and continues the replica id', async () => {
    const storage = new IndexedDBStorageAdapter();
    const first = await connected(storage);
    edit(first, 20);
    await expect.poll(() => compactions(first), { timeout: 5000 }).toBeGreaterThan(0);
    await expect.poll(() => first.getSnapshot().outboxCount).toBe(0);
    first.setNetworkMode('offline');
    edit(first, 3);
    const unsent = first.getSnapshot().outboxCount;
    const { documents } = first.crdt.exportDebugSnapshot();
    await expect.poll(async () => (await storage.loadOutbox(NS)).length).toBe(unsent);
    await first.releaseReplicaId();
    first.dispose();

    const second = await connected(new IndexedDBStorageAdapter());
    expect(second.crdt.replicaId).toBe(first.crdt.replicaId);
    expect(second.crdt.getAllOps().length).toBeLessThan(first.crdt.getAllOps().length);
    expect(second.crdt.exportDebugSnapshot().documents).toEqual(documents);
    expect(second.getSnapshot()).toMatchObject({ outboxCount: 0, rejectedCount: 0 });
    expect(documentsOf(server.roomStore.getAllOps(ROOM))).toEqual(documents);
    // Dropped ops are not asked for again.
    expect(welcomes.at(-1)).toMatchObject({ missingOps: [], packedOps: [] });
  });

  it('compacts edits made offline once the server has all of them', async () => {
    const storage = new IndexedDBStorageAdapter();
    const engine = await connected(storage);
    engine.setNetworkMode('offline');
    edit(engine, 60);
    const total = engine.crdt.getAllOps().length;
    await expect.poll(async () => (await storage.loadAllOps(NS)).length, { timeout: 5000 }).toBe(total);
    expect(total).toBeGreaterThan(500); // More than one batch.
    engine.setNetworkMode('online');
    await expect.poll(() => compactions(engine), { timeout: 5000 }).toBe(1);
    expect((await storage.loadAllOps(NS)).length).toBeLessThan(total);
    expect(documentsOf(await storage.loadAllOps(NS))).toEqual(engine.crdt.exportDebugSnapshot().documents);
  }, 20_000);

  it('acknowledges the blanked insert of a client that compacted before the server did', () => {
    const { ops } = typingHistory('writer', 2);
    server.roomStore.appendOps(ROOM, ops);
    const insert = ops.find((op) => op.type === 'doc:text-insert')!;
    expect(server.roomStore.hasExactOp(ROOM, { ...insert, value: '' } as CrdtOp)).toBe(true);
    expect(server.roomStore.hasExactOp(ROOM, { ...insert, value: 'other' } as CrdtOp)).toBe(false);
    expect(server.roomStore.hasExactOp(ROOM, { ...insert, value: '', docId: 'other' } as CrdtOp)).toBe(false);
  });

  it('goes on without a storage error when compaction fails', async () => {
    const storage = new IndexedDBStorageAdapter();
    const compact = vi.spyOn(storage, 'compactLog').mockRejectedValue(new Error('QuotaExceededError'));
    const engine = await connected(storage);
    edit(engine, 10);
    await expect.poll(() => engine.getSnapshot().events.some((e) => e.summary.includes('Could not compact'))).toBe(true);
    await expect.poll(() => engine.getSnapshot().outboxCount).toBe(0);
    expect(engine.getSnapshot()).toMatchObject({ storageError: null, unsavedCount: 0 });
    compact.mockRestore();
    edit(engine, 10);
    await expect.poll(() => compactions(engine), { timeout: 5000 }).toBeGreaterThan(0);
  });

  it('restores a server that lost its data from compacted logs', async () => {
    const storages = [new MemoryStorageAdapter(), new MemoryStorageAdapter()];
    const compacting = await connected(storages[0]);
    const other = await connected(storages[1], Infinity);
    edit(compacting, 20);
    await expect.poll(() => compactions(compacting), { timeout: 5000 }).toBeGreaterThan(0);
    await expect.poll(() => compacting.getSnapshot().outboxCount).toBe(0);
    await expect.poll(() => other.crdt.getAllOps().length).toBe(compacting.crdt.getAllOps().length);
    const { documents } = compacting.crdt.exportDebugSnapshot();
    for (const engine of engines) engine.dispose();
    await server.stop();
    rmSync(dir, { recursive: true, force: true });
    dir = mkdtempSync(join(tmpdir(), 'lattice-local-'));
    await start();

    // Reloaded, so that it only has what is stored: blank text where the other one has characters.
    const reloaded = await Promise.all([connected(storages[1], Infinity), connected(storages[0])]);
    for (const engine of reloaded) {
      await expect.poll(() => engine.getSnapshot().outboxCount).toBe(0);
      expect(engine.getSnapshot().rejectedCount).toBe(0);
      expect(engine.crdt.exportDebugSnapshot().documents).toEqual(documents);
    }
    expect(documentsOf(server.roomStore.getAllOps(ROOM))).toEqual(documents);
  }, 20_000);

  describe('after the server lost its data', () => {
    async function loseServerData(): Promise<void> {
      for (const engine of engines) engine.dispose();
      await server.stop();
      rmSync(dir, { recursive: true, force: true });
      dir = mkdtempSync(join(tmpdir(), 'lattice-local-'));
      await start();
    }

    /** A new page on the same storage. Returns what the client sent and what the server sent it. */
    async function visit(storage: StorageAdapter): Promise<{ engine: SyncEngine; sent: string[]; received: number }> {
      // Like closed tabs, they leave their replica id to the next one.
      for (const earlier of engines.splice(0)) {
        await earlier.releaseReplicaId();
        earlier.dispose();
      }
      sentOps = [];
      welcomes = [];
      const engine = await connected(storage);
      await expect.poll(() => welcomes.length, { timeout: 5000 }).toBe(1);
      await expect.poll(() => engine.getSnapshot().outboxCount, { timeout: 5000 }).toBe(0);
      const received = welcomes.flatMap((w) => w.missingOps.concat((w.packedOps ?? []).flatMap((e) => unpackLine(e)!)));
      return { engine, sent: sentOps, received: received.length };
    }

    /** Edits until the stored log was compacted, and closes the page. */
    async function editAndCompact(storage: StorageAdapter, rounds = 20): Promise<string> {
      const { engine } = await visit(storage);
      edit(engine, rounds);
      await expect.poll(() => compactions(engine), { timeout: 5000 }).toBeGreaterThan(0);
      await expect.poll(() => engine.getSnapshot().outboxCount, { timeout: 5000 }).toBe(0);
      expect(Object.keys(await storage.loadDroppedSeqs(NS)).length).toBeGreaterThan(0);
      engine.dispose();
      return JSON.stringify(engine.crdt.exportDebugSnapshot().documents);
    }

    const serverDocuments = () => JSON.stringify(documentsOf(server.roomStore.getAllOps(ROOM)));

    it('one compacted client refills it once, also after a second loss', async () => {
      const storage = new MemoryStorageAdapter();
      const documents = await editAndCompact(storage);
      const { replicaId } = engines[0].crdt;
      await engines[0].releaseReplicaId();
      for (let loss = 0; loss < 2; loss++) {
        await loseServerData();
        expect((await visit(storage)).sent.length).toBeGreaterThan(0);
        expect(serverDocuments()).toBe(documents);
        expect(await visit(storage)).toMatchObject({ sent: [], received: 0 });
      }
      // Compaction goes on, though the server's version vector no longer moves for the old replica.
      const droppedCount = async () =>
        ((await storage.loadDroppedSeqs(NS))[replicaId] ?? []).reduce((sum, [from, to]) => sum + to - from + 1, 0);
      const before = await droppedCount();
      const { engine } = await visit(storage);
      expect(engine.crdt.replicaId).toBe(replicaId);
      engine.dispose();
      await engine.releaseReplicaId();
      await editAndCompact(storage);
      expect(await droppedCount()).toBeGreaterThan(before + 10);
    }, 30_000);

    it('clients that compacted different parts refill it, and only new edits are sent later', async () => {
      const storages = [new MemoryStorageAdapter(), new MemoryStorageAdapter(), new IndexedDBStorageAdapter()];
      for (const storage of storages) await editAndCompact(storage);
      const dropped = await Promise.all(storages.map((storage) => storage.loadDroppedSeqs(NS)));
      expect(new Set(dropped.map((ranges) => JSON.stringify(ranges))).size).toBe(3);

      for (let loss = 0; loss < 2; loss++) {
        await loseServerData();
        for (const storage of [...storages, ...storages]) await visit(storage);
        for (const storage of storages) expect(await visit(storage)).toMatchObject({ sent: [], received: 0 });
        // Someone who joins after the loss never hears of the seqs in the gaps.
        const joined = new MemoryStorageAdapter();
        await visit(joined);
        expect(await visit(joined)).toMatchObject({ sent: [], received: 0 });

        const { engine } = await visit(storages[loss]);
        engine.setNetworkMode('offline');
        edit(engine, 3);
        const offline = engine.getSnapshot().outboxOps.map((op) => op.opId);
        await expect.poll(async () => (await storages[loss].loadOutbox(NS)).length).toBe(offline.length);
        engine.dispose();
        expect((await visit(storages[loss])).sent).toEqual(offline);
        expect(serverDocuments()).toBe(JSON.stringify(engine.crdt.exportDebugSnapshot().documents));
      }
    }, 60_000);

    it('stays in sync with older versions, which send everything above a gap again', async () => {
      const storage = new MemoryStorageAdapter();
      const documents = await editAndCompact(storage);
      await loseServerData();
      withoutKnownSeqs = true;
      await visit(storage);
      const again = await visit(storage);
      expect(again.sent.length).toBeGreaterThan(0);
      expect(again.engine.getSnapshot().rejectedCount).toBe(0);
      expect(serverDocuments()).toBe(documents);
      withoutKnownSeqs = false;
      expect((await visit(storage)).sent).toEqual([]);
    }, 30_000);
  });

  it.each(Array.from({ length: 25 }, (_, i) => i + 1))(
    'loses and repeats nothing when the server loses its data several times (seed %i)',
    async (seed) => {
      const rnd = random(seed);
      let now = 1_700_000_000_000;
      vi.spyOn(Date, 'now').mockImplementation(() => (now += rnd(3)));
      const newStore = () => new RoomStore(null, { compactAfter: seed % 2 ? 60 : Infinity });
      let store = newStore();
      const everything = new RoomStore(null, { compactAfter: Infinity });
      let loads = 0;

      class Client {
        private readonly storage = new MemoryStorageAdapter();
        /** What the server dropped; SyncEngine keeps it in the metadata. */
        private readonly dropped = new SeqRangeSet();
        crdt = new WorkspaceCRDT(`c${loads++}`);

        /** The old one neither sends nor reads `knownSeqs`. */
        constructor(private readonly old = false) {}

        async edit(): Promise<void> {
          const made = randomEdit(this.crdt, rnd);
          everything.appendOps(ROOM, made);
          await this.storage.saveOps(NS, made);
        }

        async reload(): Promise<void> {
          this.crdt = await open(this.storage, `c${loads++}`);
          this.crdt.skipSeqs(this.dropped.since());
        }

        /** Returns how many ops went over the wire. */
        async sync(): Promise<number> {
          const vv = this.crdt.getVersionVector();
          const mine = new SeqRangeSet();
          const theirs = new SeqRangeSet();
          if (!this.old) {
            mine.addAll(this.crdt.getSeqsBeyondVersionVector());
            theirs.addAll(store.getSeqsBeyondVersionVector(ROOM));
          }
          const missing = store.getOpsSince(ROOM, vv, mine);
          const serverVV = store.getVersionVector(ROOM);
          const applied = this.crdt.applyOps(missing);
          this.dropped.addAll(store.getDroppedSince(ROOM, vv));
          this.crdt.skipSeqs(this.dropped.since());
          await this.storage.saveOps(NS, applied);
          const push = this.crdt.getOpsSince(serverVV, theirs);
          store.appendOps(ROOM, push);
          // Whatever was not sent is really there, or was made ineffective by an op that is.
          for (const op of this.crdt.getAllOps()) expect(store.hasExactOp(ROOM, op)).toBe(true);
          if (rnd(2) === 0) await this.storage.compactLog(NS, (op) => store.hasExactOp(ROOM, op), 5);
          return missing.length + push.length;
        }
      }

      const clients = [new Client(), new Client(), new Client(), new Client(true)];
      for (let step = 0; step < 300; step++) {
        const client = clients[rnd(clients.length)];
        await client.edit();
        if (rnd(4) === 0) await client.sync();
        if (rnd(12) === 0) await client.reload();
        if (rnd(100) === 0) store = newStore();
      }
      store = newStore();
      clients.push(new Client());
      for (let round = 0; round < 2; round++) for (const client of clients) await client.sync();

      const expected = documentsOf(everything.getAllOps(ROOM));
      expect(documentsOf(store.getAllOps(ROOM))).toEqual(expected);
      for (const client of clients) {
        expect(client.crdt.exportDebugSnapshot().documents).toEqual(expected);
        await client.reload();
        const repeated = await client.sync();
        if (client !== clients[3]) expect(repeated).toBe(0);
        expect(client.crdt.exportDebugSnapshot().documents).toEqual(expected);
      }
    }
  );

  it.each([
    ['packed for a client that accepts it', false],
    ['one by one for or from an older version', true]
  ])('sends a new client the room %s', async (_name, old) => {
    const { ops } = typingHistory('writer', 100);
    server.roomStore.appendOps(ROOM, ops);
    withoutRuns = old;
    const engine = await connected(new MemoryStorageAdapter());
    const [welcome] = welcomes;
    if (old) {
      expect(welcome).not.toHaveProperty('packedOps');
      expect(welcome.missingOps).toEqual(ops);
    } else {
      expect(welcome.missingOps).toEqual([]);
      expect(JSON.stringify(welcome).length).toBeLessThan(JSON.stringify(ops).length / 8);
    }
    expect(engine.crdt.exportDebugSnapshot().documents).toEqual(documentsOf(ops));
    expect(engine.crdt.getAllOps()).toEqual(ops);
  });

  it.each(Array.from({ length: 20 }, (_, i) => i + 1))('packs any part of a room without loss (seed %i)', (seed) => {
    const rnd = random(seed);
    const store = new RoomStore(null, { compactAfter: seed % 2 ? 100 : Infinity });
    const crdts = ['a', 'b', 'c'].map((name) => new WorkspaceCRDT(name));
    for (let step = 0; step < 200; step++) {
      const crdt = crdts[rnd(3)];
      store.appendOps(ROOM, randomEdit(crdt, rnd));
      if (rnd(3) === 0) crdt.applyOps(store.getOpsSince(ROOM, crdt.getVersionVector()));
    }
    const vv = store.getVersionVector(ROOM);
    for (const known of [{}, { a: rnd(vv.a), c: rnd(vv.c) }, vv]) {
      const missing = store.getOpsSince(ROOM, known);
      const sent = JSON.parse(JSON.stringify(Array.from(packRuns(groupByReplica(missing))))) as unknown[];
      expect(sent.length).toBeLessThanOrEqual(missing.length);
      const received = sent.flatMap((entry) => unpackLine(entry)!);
      expect(received).toEqual(groupByReplica(missing));
      expect(new Set(received.map((op) => op.opId))).toEqual(new Set(missing.map((op) => op.opId)));
    }
  });
});
