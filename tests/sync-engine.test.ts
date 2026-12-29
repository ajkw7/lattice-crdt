import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket from 'ws';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createReplicaId } from '../src/client/replica-id.js';
import { MemoryStorageAdapter, type StorageAdapter } from '../src/client/storage/adapter.js';
import { IndexedDBStorageAdapter } from '../src/client/storage/indexeddb.js';
import { splitJsonText, SyncEngine } from '../src/client/sync/sync-engine.js';
import type { WebSocketLike } from '../src/client/sync/ws-transport.js';
import { createSyncServer, type SyncServerInstance } from '../src/server/sync-server.js';
import { MAX_OP_CHARS, type ClientWsMessage, type CrdtOp } from '../src/shared/protocol/types.js';

const ROOM = 'engine-room';

function titleOp(replicaId: string, seq: number, title: string): CrdtOp {
  return {
    opId: `${replicaId}:${seq}`,
    replicaId,
    seq,
    hlc: { wallTime: seq, counter: 0, nodeId: replicaId },
    type: 'doc:set-title',
    docId: 'd',
    title
  };
}

/** Memory storage that can be made to fail, like a full or blocked IndexedDB. */
class UnreliableStorage extends MemoryStorageAdapter {
  failing = false;

  private check(): void {
    if (this.failing) throw new Error('QuotaExceededError');
  }

  override async loadAllOps(ns: string): Promise<CrdtOp[]> {
    this.check();
    return super.loadAllOps(ns);
  }

  override async saveOps(ns: string, ops: readonly CrdtOp[]): Promise<void> {
    this.check();
    return super.saveOps(ns, ops);
  }

  override async saveOutboxOps(ns: string, ops: readonly CrdtOp[]): Promise<void> {
    this.check();
    return super.saveOutboxOps(ns, ops);
  }

  override async clearNamespace(ns: string): Promise<void> {
    this.check();
    return super.clearNamespace(ns);
  }
}

describe('SyncEngine against a real server', () => {
  let dir: string;
  let server: SyncServerInstance;
  let sent: ClientWsMessage[];
  const engines: SyncEngine[] = [];
  /** Lets a test drop the connection instead of delivering a message. */
  let loseMessage: (msg: ClientWsMessage) => boolean;
  let connects: number;

  function sentOpBatches(): string[][] {
    return sent.flatMap((m) => (m.type === 'sync:ops' ? [m.ops.map((op) => op.opId)] : []));
  }

  function createEngine(
    storage: StorageAdapter = new MemoryStorageAdapter(),
    wsUrl = server.address().wsUrl,
    seedIfEmpty = false
  ): SyncEngine {
    const engine = new SyncEngine({
      roomId: ROOM,
      namespace: 'ns',
      replicaId: createReplicaId(),
      displayName: 'Test',
      color: '#38bdf8',
      wsUrl,
      storage,
      seedIfEmpty,
      disableBroadcastChannel: true,
      retryDelayMs: 100,
      webSocketFactory: (url) => {
        connects += 1;
        const socket = new WebSocket(url);
        // Closing a socket that is still connecting emits an error after its handlers are gone.
        socket.on('error', () => undefined);
        const send = socket.send.bind(socket);
        socket.send = ((data: string) => {
          const msg = JSON.parse(data) as ClientWsMessage;
          sent.push(msg);
          if (loseMessage(msg)) socket.terminate();
          else send(data);
        }) as typeof socket.send;
        return socket as unknown as WebSocketLike;
      }
    });
    engines.push(engine);
    return engine;
  }

  beforeEach(async () => {
    dir = mkdtempSync(join(tmpdir(), 'lattice-engine-'));
    server = createSyncServer({ port: 0, dataDir: dir });
    await server.start();
    sent = [];
    connects = 0;
    loseMessage = () => false;
  });

  afterEach(async () => {
    for (const e of engines.splice(0)) e.dispose();
    await server.stop();
    rmSync(dir, { recursive: true, force: true });
  });

  it('gives every page load its own replica id', () => {
    const ids = new Set(Array.from({ length: 100 }, () => createReplicaId()));
    expect(ids.size).toBe(100);
    expect(createReplicaId('peer-a')).toMatch(/^peer-a-[0-9a-f]{20}$/);
    // The server keeps at most 64 characters.
    expect(createReplicaId('x'.repeat(200)).length).toBeLessThanOrEqual(64);
  });

  it('shows "synced" only after the server answered', async () => {
    loseMessage = (msg) => msg.type === 'sync:hello';
    const engine = createEngine();
    const seen: string[] = [];
    engine.subscribe(() => seen.push(engine.getSnapshot().syncStatus));
    await engine.init();
    await expect.poll(() => connects).toBeGreaterThan(1);
    expect(seen).toContain('syncing');
    expect(seen).not.toContain('synced');

    loseMessage = () => false;
    await expect.poll(() => engine.getSnapshot().syncStatus, { timeout: 5000 }).toBe('synced');
    // A new connection has to be answered again.
    seen.length = 0;
    engine.setNetworkMode('offline');
    engine.setNetworkMode('online');
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    expect(seen.indexOf('syncing')).toBeGreaterThanOrEqual(0);
    expect(seen.indexOf('syncing')).toBeLessThan(seen.indexOf('synced'));
  });

  it('fetches received edits again that were not stored before the tab closed', async () => {
    const ops = Array.from({ length: 6 }, (_, i) => titleOp('peer', i + 1, `t${i + 1}`));
    server.roomStore.appendOps(ROOM, ops.slice(0, 2));
    const storage = new UnreliableStorage();
    const first = createEngine(storage);
    await first.init();
    await expect.poll(async () => (await storage.loadAllOps('ns')).length).toBe(2);

    storage.failing = true;
    server.roomStore.appendOps(ROOM, ops.slice(2, 5));
    first.setNetworkMode('offline');
    first.setNetworkMode('online');
    await expect.poll(() => first.crdt.getVersionVector().peer).toBe(5);
    first.dispose();
    storage.failing = false;
    // A later edit that did get stored must not hide the gap.
    await storage.saveOps('ns', [ops[5]]);

    const second = createEngine(storage);
    await second.init();
    expect(second.crdt.getVersionVector()).toEqual({ peer: 2 });
    await expect.poll(async () => (await storage.loadAllOps('ns')).length).toBe(6);
  });

  it('counts edits the server dropped as seen, also after a reload', async () => {
    const ops = Array.from({ length: 6000 }, (_, i) => titleOp('peer', i + 1, `t${i + 1}`));
    server.roomStore.appendOps(ROOM, ops);
    expect(server.roomStore.getAllOps(ROOM)).toEqual([ops[5999]]);
    const storage = new MemoryStorageAdapter();
    const first = createEngine(storage);
    await first.init();
    await expect.poll(async () => (await storage.loadMeta('ns'))?.droppedSeqs).toEqual({ peer: [[1, 5999]] });
    first.dispose();

    const second = createEngine(storage);
    await second.init();
    expect(second.crdt.getVersionVector()).toEqual({ peer: 6000 });
    await expect.poll(() => second.getSnapshot().syncStatus).toBe('synced');
  });

  describe('replica ids of closed tabs', () => {
    async function session(storage: StorageAdapter, edit = true): Promise<SyncEngine> {
      const engine = createEngine(storage);
      await engine.init();
      await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
      if (edit) engine.createDocument('Doc');
      await expect.poll(() => engine.getSnapshot().outboxCount).toBe(0);
      return engine;
    }
    const replicaCount = () => Object.keys(server.roomStore.getVersionVector(ROOM)).length;

    it('are used again, so that sessions do not add up in the version vector', async () => {
      const storage = new MemoryStorageAdapter();
      for (let i = 0; i < 5; i++) {
        const engine = await session(storage);
        await engine.releaseReplicaId();
        engine.dispose();
      }
      expect(replicaCount()).toBe(1);
      const reader = await session(new MemoryStorageAdapter(), false);
      expect(reader.getSnapshot().documents).toHaveLength(5);
      expect(reader.getSnapshot().rejectedCount).toBe(0);
    });

    it('are never shared by open tabs, and not used again after a crash', async () => {
      const storage = new MemoryStorageAdapter();
      await (await session(storage)).releaseReplicaId();
      const tabs = [await session(storage), await session(storage), await session(storage)];
      expect(new Set(tabs.map((tab) => tab.getSnapshot().profile.replicaId)).size).toBe(3);
      // None of the three was closed properly, so their ids stay taken.
      const next = await session(storage);
      expect(tabs.map((tab) => tab.crdt.replicaId)).not.toContain(next.crdt.replicaId);
      expect(replicaCount()).toBe(4);
    });

    it('are abandoned when some of their edits are not stored', async () => {
      const storage = new UnreliableStorage();
      const first = await session(storage);
      storage.failing = true;
      first.createDocument('Synced, but not stored');
      await expect.poll(() => first.getSnapshot().outboxCount).toBe(0);
      storage.failing = false;
      await first.releaseReplicaId();
      first.dispose();

      const second = await session(storage);
      expect(second.crdt.replicaId).not.toBe(first.crdt.replicaId);
      expect(second.getSnapshot()).toMatchObject({ rejectedCount: 0, documents: { length: 3 } });
    });

    it('are replaced when the server knows later edits, as after restoring a backup', async () => {
      const storage = new MemoryStorageAdapter();
      const first = await session(storage);
      const id = first.crdt.replicaId;
      await first.releaseReplicaId();
      first.dispose();
      server.roomStore.appendOps(ROOM, [titleOp(id, first.crdt.lastSeq + 1, 'from the other copy')]);

      const second = await session(storage);
      expect(second.crdt.replicaId).not.toBe(id);
      expect(second.getSnapshot()).toMatchObject({ rejectedCount: 0, peers: [] });
    });
  });

  it('connects again when it is started after being disposed', async () => {
    const engine = createEngine();
    void engine.init();
    engine.dispose();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    expect(connects).toBe(1);
    engine.dispose();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
  });

  it('does not report the starter document as unsaved edits', async () => {
    const storage = new UnreliableStorage();
    storage.failing = true;
    const engine = createEngine(storage, undefined, true);
    await engine.init();
    expect(engine.crdt.getAllOps().length).toBeGreaterThan(700);
    expect(engine.getSnapshot()).toMatchObject({ storageError: 'QuotaExceededError', unsavedCount: 0 });
    engine.createDocument('Doc');
    expect(engine.getSnapshot().unsavedCount).toBe(3);
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
  });

  it('syncs edits stored under an earlier replica id and reports rejected ones', async () => {
    server.roomStore.appendOps(ROOM, [titleOp('old', 1, 'from another tab')]);
    const storage = new MemoryStorageAdapter();
    const stored = [titleOp('old', 1, 'conflicting'), titleOp('old', 2, 'unsynced')];
    await storage.saveOps('ns', stored);
    await storage.saveOutboxOps('ns', stored);

    const engine = createEngine(storage);
    await engine.init();
    await expect.poll(() => engine.getSnapshot().rejectedCount).toBe(1);
    expect(server.roomStore.getAllOps(ROOM).map((o) => o.opId)).toEqual(['old:1', 'old:2']);
    expect((await storage.loadOutbox('ns')).map((o) => o.opId)).toEqual(['old:1']);
    expect(engine.getSnapshot().syncStatus).toBe('synced');
  });

  it('sends a large outbox once, in order, in bounded batches', async () => {
    const storage = new MemoryStorageAdapter();
    const ops = Array.from({ length: 1200 }, (_, i) => titleOp('old', i + 1, `t${i}`));
    ops.push(titleOp('old', 1201, 'x'.repeat(150_000)), titleOp('old', 1202, 'y'.repeat(150_000)));
    // IndexedDB returns records in key order, where old:10 comes before old:2.
    await storage.saveOutboxOps('ns', [...ops].sort((a, b) => (a.opId < b.opId ? -1 : 1)));

    const engine = createEngine(storage);
    await engine.init();
    await expect.poll(() => engine.getSnapshot().outboxCount, { timeout: 5000 }).toBe(0);

    const batches = sentOpBatches();
    expect(Math.max(...batches.map((b) => b.length))).toBeLessThanOrEqual(500);
    // Version vectors only hold the highest seq, so a gap would hide edits from other peers.
    expect(batches.flat()).toEqual(ops.map((op) => op.opId));
    expect(batches.some((b) => b.includes('old:1201') && b.includes('old:1202'))).toBe(false);
    expect(server.roomStore.getAllOps(ROOM)).toHaveLength(1202);
  });

  it('syncs an edit over the 4 MiB message limit, in order and after a disconnect halfway', async () => {
    const reader = createEngine();
    await reader.init();
    await expect.poll(() => reader.getSnapshot().syncStatus).toBe('synced');

    // Characters that take three bytes, quotes that get escaped twice, and pairs that a cut may split.
    const title = '\u20ac"\u{1f600}'.repeat(1_100_000);
    let parts = 0;
    let connections = 0;
    loseMessage = (msg) => {
      if (msg.type === 'sync:hello') connections += 1;
      return msg.type === 'sync:ops-part' && ++parts === 3;
    };
    const writer = createEngine();
    await writer.init();
    await expect.poll(() => writer.getSnapshot().syncStatus).toBe('synced');
    const docId = writer.createDocument('before');
    writer.setDocumentTitle(docId, title);
    writer.setDocumentAccent(docId, '#000000');
    const expected = writer.crdt.getAllOps().map((op) => op.opId);

    await expect.poll(() => writer.getSnapshot().outboxCount, { timeout: 15_000 }).toBe(0);
    expect(connections).toBe(2);
    expect(server.roomStore.getAllOps(ROOM).map((op) => op.opId)).toEqual(expected);
    await expect.poll(() => reader.crdt.getAllOps().length, { timeout: 5000 }).toBe(expected.length);
    expect(reader.crdt.getAllOps().map((op) => op.opId)).toEqual(expected);
    expect(reader.crdt.getDocument(docId)?.title === title).toBe(true);
  }, 30_000);

  it('reports an edit that is too large even in parts, and syncs the others', async () => {
    const engine = createEngine();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    const docId = engine.createDocument('Doc');
    engine.setDocumentTitle(docId, 'x'.repeat(MAX_OP_CHARS));
    engine.setDocumentAccent(docId, '#000000');
    await expect.poll(() => engine.getSnapshot().outboxCount, { timeout: 5000 }).toBe(1);
    expect(engine.getSnapshot()).toMatchObject({ rejectedCount: 1, syncStatus: 'synced' });
  }, 15_000);

  it('cuts text into parts by their size in bytes inside a message, and never within a character', () => {
    const text = JSON.stringify('a"\\\u00e9\u20ac\u{1f600}\n'.repeat(500));
    for (const maxBytes of [6, 7, 50, 1000]) {
      const parts = splitJsonText(text, maxBytes);
      expect(parts.join('')).toBe(text);
      // Without the quotes around the string. A lone half of a pair would take six bytes.
      expect(Math.max(...parts.map((part) => Buffer.byteLength(JSON.stringify(part)) - 2))).toBeLessThanOrEqual(maxBytes);
    }
    expect(splitJsonText(text, 1_000_000)).toEqual([text]);
  });

  it('merges cursor moves and edits made in quick succession, and sends the newest cursor', async () => {
    const reader = createEngine();
    await reader.init();
    const engine = createEngine();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    const docId = engine.createDocument('Doc');
    sent = [];
    for (let i = 1; i <= 50; i++) {
      engine.updateDocumentText(docId, 'a'.repeat(i));
      engine.updatePresence({
        activeDocId: docId, cursorAnchor: null, selectionEndAnchor: null, cursorIndex: i, isTyping: true
      });
    }
    await expect.poll(() => engine.getSnapshot().outboxCount).toBe(0);
    await expect
      .poll(() => reader.getSnapshot().peers.find((p) => p.replicaId === engine.crdt.replicaId)?.cursorIndex)
      .toBe(50);
    expect(sent.length).toBeLessThanOrEqual(4);
  });

  it('sends edits that wait for the pause when the page is closed', async () => {
    const engine = createEngine();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    const docId = engine.createDocument('Doc');
    // The server answers long before the pause is over.
    await expect.poll(() => engine.getSnapshot().outboxCount, { interval: 5 }).toBe(0);
    engine.setDocumentTitle(docId, 'last words');
    const last = `${engine.crdt.replicaId}:${engine.crdt.lastSeq}`;
    void engine.releaseReplicaId();
    expect(sentOpBatches().flat()).toContain(last);
  });

  it('does not send edits again while they wait for an acknowledgement', async () => {
    const engine = createEngine();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    const docId = engine.createDocument('Doc');
    for (let i = 1; i <= 20; i++) engine.updateDocumentText(docId, 'a'.repeat(i));
    await expect.poll(() => engine.getSnapshot().outboxCount).toBe(0);

    const ids = sentOpBatches().flat();
    expect(new Set(ids).size).toBe(ids.length);
    expect(server.roomStore.getAllOps(ROOM)).toHaveLength(ids.length);
  });

  it('sends unacknowledged edits again after a reconnect', async () => {
    let lost = 0;
    loseMessage = (msg) => msg.type === 'sync:ops' && lost++ === 0;
    const engine = createEngine();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    engine.createDocument('Doc');
    await expect.poll(() => engine.getSnapshot().outboxCount, { timeout: 5000 }).toBe(0);
    expect(lost).toBe(2);
    expect(server.roomStore.getAllOps(ROOM).length).toBeGreaterThan(0);
  });

  it('reports edits that are not stored locally and stores them later', async () => {
    const storage = new UnreliableStorage();
    const engine = createEngine(storage);
    await engine.init();
    engine.setNetworkMode('offline');
    expect(engine.getSnapshot()).toMatchObject({ storageError: null, unsavedCount: 0 });

    storage.failing = true;
    engine.createDocument('Doc');
    await expect.poll(() => engine.getSnapshot().storageError).toBe('QuotaExceededError');
    engine.createDocument('Doc 2');
    const total = engine.getSnapshot().outboxCount;
    expect(engine.getSnapshot().unsavedCount).toBe(total);
    await expect(engine.resetLocalState()).rejects.toThrow('QuotaExceededError');
    expect(engine.getSnapshot().outboxCount).toBe(total);

    storage.failing = false;
    await expect.poll(() => engine.getSnapshot().storageError).toBeNull();
    expect(engine.getSnapshot().unsavedCount).toBe(0);
    expect(await storage.loadAllOps('ns')).toHaveLength(total);
    expect(await storage.loadOutbox('ns')).toHaveLength(total);
  });

  it('starts without local storage and picks up stored edits once it works', async () => {
    const storage = new UnreliableStorage();
    await storage.saveOps('ns', [titleOp('old', 1, 'unsynced')]);
    await storage.saveOutboxOps('ns', [titleOp('old', 1, 'unsynced')]);
    storage.failing = true;

    const engine = createEngine(storage);
    await engine.init();
    expect(engine.getSnapshot()).toMatchObject({ initialized: true, storageError: 'QuotaExceededError' });
    engine.createDocument('Doc');
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    // Already on the server, so storing it late must not queue it again.
    storage.failing = false;
    await expect.poll(() => server.roomStore.getAllOps(ROOM).some((op) => op.opId === 'old:1')).toBe(true);
    await expect.poll(async () => (await storage.loadOutbox('ns')).length).toBe(0);
    expect((await storage.loadAllOps('ns')).length).toBe(server.roomStore.getAllOps(ROOM).length);
    expect(engine.getSnapshot().storageError).toBeNull();
  });

  it('reports a wrong room token and stops retrying', async () => {
    await server.stop();
    server = createSyncServer({ port: 0, dataDir: dir, roomToken: 'right' });
    await server.start();
    const { wsUrl } = server.address();

    const engine = createEngine(undefined, `${wsUrl}?token=wrong`);
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus, { timeout: 3000 }).toBe('unauthorized');
    // The first retry would come within 750 ms.
    await new Promise((r) => setTimeout(r, 1000));
    expect(connects).toBe(1);
    expect(engine.getSnapshot().syncStatus).toBe('unauthorized');

    const allowed = createEngine(undefined, `${wsUrl}?token=right`);
    await allowed.init();
    await expect.poll(() => allowed.getSnapshot().syncStatus, { timeout: 3000 }).toBe('synced');
  });

  it('keeps retrying while the server is unreachable', async () => {
    const { wsUrl } = server.address();
    await server.stop();
    const engine = createEngine(undefined, wsUrl);
    await engine.init();
    await expect.poll(() => connects, { timeout: 5000 }).toBeGreaterThan(1);
    expect(engine.getSnapshot().syncStatus).toBe('reconnecting');
  });

  it('starts in memory when the local database never opens', async () => {
    vi.stubGlobal('indexedDB', { open: () => ({}) });
    try {
      const engine = createEngine(new IndexedDBStorageAdapter(50));
      await engine.init();
      expect(engine.getSnapshot()).toMatchObject({ initialized: true, storageError: expect.stringMatching(/did not open/) });
      engine.createDocument('Doc');
      expect(engine.getSnapshot().unsavedCount).toBeGreaterThan(0);
      await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('retries when the server could not store the edits', async () => {
    const engine = createEngine();
    await engine.init();
    await expect.poll(() => engine.getSnapshot().syncStatus).toBe('synced');
    const blocked = join(dir, `${ROOM}.ndjson`);
    mkdirSync(blocked);
    engine.createDocument('Doc');
    await expect.poll(() => engine.getSnapshot().events.some((e) => e.summary.includes('PERSIST_FAILED'))).toBe(true);
    expect(engine.getSnapshot().syncStatus).toBe('syncing');
    rmSync(blocked, { recursive: true });
    await expect.poll(() => engine.getSnapshot().outboxCount, { timeout: 3000 }).toBe(0);
    expect(server.roomStore.getAllOps(ROOM).length).toBeGreaterThan(0);
  });
});
