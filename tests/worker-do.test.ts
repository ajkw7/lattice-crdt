import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MemoryStorageAdapter } from '../src/client/storage/adapter.js';
import { SyncEngine } from '../src/client/sync/sync-engine.js';
import type { WebSocketLike } from '../src/client/sync/ws-transport.js';
import type { CrdtOp, ServerWsMessage } from '../src/shared/protocol/types.js';
import type {
  CfWebSocket,
  CfWebSocketRequestResponsePair,
  DurableObjectState,
  SqlStorage,
  SqlStorageCursor,
  WorkerEnv
} from '../src/worker/cf-types.js';
import worker from '../src/worker/index.js';
import { MAX_MSGS_PER_WINDOW, WINDOW_MS } from '../src/worker/rate-limit.js';
import {
  AUTO_PING_REQUEST,
  AUTO_PING_RESPONSE,
  MAX_DROPPED_PRESENCE,
  MAX_PRESENCE_PER_WINDOW,
  MAX_ROOM_CLIENTS,
  MAX_ROOM_OPS,
  MAX_WORKER_MESSAGE_BYTES,
  MAX_WORKER_OP_BYTES,
  RoomDurableObject
} from '../src/worker/room-do.js';

class MockWebSocket implements CfWebSocket {
  readyState = 1;
  sent: string[] = [];
  closedWith: { code?: number; reason?: string } | null = null;
  accepted = false;
  private attachment: unknown = null;

  send(message: string | ArrayBuffer | ArrayBufferView): void {
    if (this.readyState !== 1) throw new Error('WebSocket is not open');
    if (typeof message === 'string') {
      this.sent.push(message);
    } else {
      this.sent.push(new TextDecoder().decode(message));
    }
  }

  close(code?: number, reason?: string): void {
    this.readyState = 3;
    this.closedWith = { code, reason };
  }

  accept(): void {
    this.accepted = true;
  }

  serializeAttachment(value: unknown): void {
    this.attachment = value === undefined ? undefined : JSON.parse(JSON.stringify(value));
  }

  deserializeAttachment(): unknown {
    return this.attachment === null ? null : JSON.parse(JSON.stringify(this.attachment));
  }

  parsedSent(): ServerWsMessage[] {
    return this.sent.map((raw) => JSON.parse(raw) as ServerWsMessage);
  }
}

class MockCursor<T> implements SqlStorageCursor<T> {
  readonly rowsRead: number;
  readonly rowsWritten: number;
  private readonly rows: T[];

  constructor(rows: T[], rowsWritten = 0) {
    this.rows = rows;
    this.rowsRead = rows.length;
    this.rowsWritten = rowsWritten;
  }

  toArray(): T[] {
    return this.rows.slice();
  }

  one(): T {
    if (this.rows.length !== 1) throw new Error(`Expected 1 row, got ${this.rows.length}`);
    return this.rows[0];
  }

  [Symbol.iterator](): IterableIterator<T> {
    return this.rows[Symbol.iterator]();
  }
}

interface StoredOpRow {
  op_id: string;
  seq_order: number;
  replica_id: string;
  seq: number;
  payload: string;
}

class MockSqlStorage implements SqlStorage {
  ops = new Map<string, StoredOpRow>();
  meta = new Map<string, string>();
  opInserts = 0;

  exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]): SqlStorageCursor<T> {
    const q = query.trim().replace(/\s+/g, ' ').toUpperCase();
    if (q.startsWith('CREATE TABLE')) {
      return new MockCursor<T>([]);
    }
    if (q.startsWith('SELECT VALUE FROM ROOM_META WHERE KEY = ?')) {
      const key = String(bindings[0]);
      const val = this.meta.get(key);
      return new MockCursor<T>(val === undefined ? [] : ([{ value: val }] as T[]));
    }
    if (q.startsWith('INSERT OR REPLACE INTO ROOM_META')) {
      this.meta.set(String(bindings[0]), String(bindings[1]));
      return new MockCursor<T>([], 1);
    }
    if (q.startsWith('SELECT SEQ_ORDER, PAYLOAD FROM OPS ORDER BY SEQ_ORDER ASC')) {
      const sorted = Array.from(this.ops.values())
        .sort((a, b) => a.seq_order - b.seq_order)
        .map((row) => ({ seq_order: row.seq_order, payload: row.payload }));
      return new MockCursor<T>(sorted as T[]);
    }
    if (q.startsWith('INSERT') && q.includes('INTO OPS')) this.opInserts += 1;
    if (q.startsWith('INSERT OR IGNORE INTO OPS')) {
      const opId = String(bindings[0]);
      if (!this.ops.has(opId)) {
        this.ops.set(opId, {
          op_id: opId,
          seq_order: Number(bindings[1]),
          replica_id: String(bindings[2]),
          seq: Number(bindings[3]),
          payload: String(bindings[4])
        });
        return new MockCursor<T>([], 1);
      }
      return new MockCursor<T>([], 0);
    }
    if (q.startsWith('INSERT INTO OPS')) {
      const opId = String(bindings[0]);
      this.ops.set(opId, {
        op_id: opId,
        seq_order: Number(bindings[1]),
        replica_id: String(bindings[2]),
        seq: Number(bindings[3]),
        payload: String(bindings[4])
      });
      return new MockCursor<T>([], 1);
    }
    if (q.startsWith('DELETE FROM OPS')) {
      const count = this.ops.size;
      this.ops.clear();
      return new MockCursor<T>([], count);
    }
    throw new Error(`Unsupported SQL in mock: ${query}`);
  }
}

class MockDurableObjectState implements DurableObjectState {
  readonly storage: { sql: MockSqlStorage };
  sockets: MockWebSocket[] = [];
  autoResponse: CfWebSocketRequestResponsePair | null = null;

  constructor(sql: MockSqlStorage = new MockSqlStorage()) {
    this.storage = { sql };
  }

  acceptWebSocket(ws: CfWebSocket): void {
    const mock = ws as MockWebSocket;
    mock.accepted = true;
    this.sockets.push(mock);
  }

  getWebSockets(): CfWebSocket[] {
    return this.sockets.filter((s) => s.readyState === 1);
  }

  setWebSocketAutoResponse(pair?: CfWebSocketRequestResponsePair): void {
    this.autoResponse = pair ?? null;
  }
}

function makeDocAddOp(replicaId: string, seq: number, docId: string): CrdtOp {
  return {
    opId: `${replicaId}:${seq}`,
    replicaId,
    seq,
    hlc: { wallTime: 1000 + seq, counter: 0, nodeId: replicaId },
    type: 'doc:add',
    docId,
    tag: `${replicaId}-${seq}`
  };
}

function makeTitleOp(replicaId: string, seq: number, title: string): CrdtOp {
  return {
    opId: `${replicaId}:${seq}`,
    replicaId,
    seq,
    hlc: { wallTime: 1000 + seq, counter: 0, nodeId: replicaId },
    type: 'doc:set-title',
    docId: 'doc-1',
    title
  };
}

function makeUpgradeRequest(room: string, replica: string): Request {
  return new Request(`https://example.workers.dev/ws?room=${encodeURIComponent(room)}&replica=${encodeURIComponent(replica)}`, {
    headers: { Upgrade: 'websocket' }
  });
}

describe('RoomDurableObject & Cloudflare Worker', () => {
  const originalGlobals = {
    WebSocketPair: (globalThis as Record<string, unknown>).WebSocketPair,
    WebSocketRequestResponsePair: (globalThis as Record<string, unknown>).WebSocketRequestResponsePair,
    Response: globalThis.Response
  };

  let lastServerSockets: MockWebSocket[] = [];

  beforeEach(() => {
    lastServerSockets = [];

    (globalThis as Record<string, unknown>).WebSocketRequestResponsePair = class {
      constructor(
        public readonly request: string,
        public readonly response: string
      ) {}
    };

    (globalThis as Record<string, unknown>).WebSocketPair = class {
      0: MockWebSocket;
      1: MockWebSocket;
      constructor() {
        const client = new MockWebSocket();
        const server = new MockWebSocket();
        lastServerSockets.push(server);
        this[0] = client;
        this[1] = server;
      }
    };

    // Node's Response rejects status 101; wrap only 101 responses for unit testing.
    const NativeResponse = originalGlobals.Response;
    (globalThis as Record<string, unknown>).Response = class MockFriendlyResponse extends NativeResponse {
      readonly webSocket?: CfWebSocket | null;
      constructor(body?: BodyInit | null, init?: ResponseInit) {
        if (init?.status === 101) {
          super(body ?? null, { ...init, status: 200 });
          Object.defineProperty(this, 'status', { value: 101 });
          this.webSocket = init.webSocket ?? null;
        } else {
          super(body ?? null, init);
        }
      }
    };
  });

  afterEach(() => {
    vi.useRealTimers();
    (globalThis as Record<string, unknown>).WebSocketPair = originalGlobals.WebSocketPair;
    (globalThis as Record<string, unknown>).WebSocketRequestResponsePair = originalGlobals.WebSocketRequestResponsePair;
    globalThis.Response = originalGlobals.Response;
  });

  function makeEnv(overrides: Partial<WorkerEnv> = {}): WorkerEnv {
    return {
      ROOMS: {
        idFromName: (name) => ({ toString: () => name }),
        get: () => ({
          fetch: async () => new Response('forwarded', { status: 200 })
        })
      },
      ...overrides
    };
  }

  async function connectSocket(
    roomDo: RoomDurableObject,
    room: string,
    replica: string
  ): Promise<MockWebSocket> {
    const res = await roomDo.fetch(makeUpgradeRequest(room, replica));
    expect(res.status).toBe(101);
    const server = lastServerSockets[lastServerSockets.length - 1];
    expect(server.accepted).toBe(true);
    return server;
  }

  it('registers static ping/pong auto-response for hibernation', () => {
    const ctx = new MockDurableObjectState();
    new RoomDurableObject(ctx, makeEnv());
    expect(ctx.autoResponse?.request).toBe(AUTO_PING_REQUEST);
    expect(ctx.autoResponse?.response).toBe(AUTO_PING_RESPONSE);
  });

  it('syncs ops across multiple clients with welcome, ack, and broadcast', async () => {
    const ctx = new MockDurableObjectState();
    const roomDo = new RoomDurableObject(ctx, makeEnv());

    const wsA = await connectSocket(roomDo, 'room-1', 'rep-a');
    const wsB = await connectSocket(roomDo, 'room-1', 'rep-b');

    await roomDo.webSocketMessage(
      wsA,
      JSON.stringify({
        type: 'sync:hello',
        roomId: 'room-1',
        replicaId: 'rep-a',
        versionVector: {},
        profile: { replicaId: 'rep-a', displayName: 'Alice', color: '#38bdf8' }
      })
    );
    await roomDo.webSocketMessage(
      wsB,
      JSON.stringify({
        type: 'sync:hello',
        roomId: 'room-1',
        replicaId: 'rep-b',
        versionVector: {},
        profile: { replicaId: 'rep-b', displayName: 'Bob', color: '#f97316' }
      })
    );

    const welcomeA = wsA.parsedSent().find((m) => m.type === 'sync:welcome');
    const welcomeB = wsB.parsedSent().find((m) => m.type === 'sync:welcome');
    expect(welcomeA).toBeDefined();
    expect(welcomeB).toBeDefined();

    const op = makeDocAddOp('rep-a', 1, 'doc-1');
    await roomDo.webSocketMessage(wsA, JSON.stringify({ type: 'sync:ops', roomId: 'room-1', ops: [op] }));

    const ackA = wsA.parsedSent().find((m) => m.type === 'sync:ack');
    expect(ackA).toMatchObject({
      type: 'sync:ack',
      roomId: 'room-1',
      opIds: ['rep-a:1'],
      serverVersionVector: { 'rep-a': 1 }
    });

    const opsB = wsB.parsedSent().find((m) => m.type === 'sync:ops');
    expect(opsB).toMatchObject({
      type: 'sync:ops',
      roomId: 'room-1',
      ops: [op],
      serverVersionVector: { 'rep-a': 1 }
    });
  });

  it('keeps presence alive when another tab shares the same replicaId', async () => {
    const ctx = new MockDurableObjectState();
    const roomDo = new RoomDurableObject(ctx, makeEnv());

    const tab1 = await connectSocket(roomDo, 'room-1', 'rep-a');
    const tab2 = await connectSocket(roomDo, 'room-1', 'rep-a');
    const peer = await connectSocket(roomDo, 'room-1', 'rep-b');

    for (const sock of [tab1, tab2]) {
      await roomDo.webSocketMessage(
        sock,
        JSON.stringify({
          type: 'sync:hello',
          roomId: 'room-1',
          replicaId: 'rep-a',
          versionVector: {},
          profile: { replicaId: 'rep-a', displayName: 'Alice', color: '#38bdf8' }
        })
      );
    }
    await roomDo.webSocketMessage(
      peer,
      JSON.stringify({
        type: 'sync:hello',
        roomId: 'room-1',
        replicaId: 'rep-b',
        versionVector: {},
        profile: { replicaId: 'rep-b', displayName: 'Bob', color: '#f97316' }
      })
    );

    const beforeCount = peer.parsedSent().filter((m) => m.type === 'presence:state').length;

    // Closing tab1 should NOT remove rep-a or broadcast a removal since tab2 is still open.
    tab1.readyState = 3;
    await roomDo.webSocketClose(tab1);
    const afterTab1 = peer.parsedSent().filter((m) => m.type === 'presence:state');
    expect(afterTab1.length).toBe(beforeCount);

    // Closing tab2 removes rep-a and broadcasts updated presence.
    tab2.readyState = 3;
    await roomDo.webSocketClose(tab2);
    const afterTab2 = peer.parsedSent().filter((m) => m.type === 'presence:state');
    expect(afterTab2.length).toBe(beforeCount + 1);
    const lastPresence = afterTab2[afterTab2.length - 1];
    expect(lastPresence.type === 'presence:state' && lastPresence.peers.map((p) => p.replicaId)).toEqual(['rep-b']);
  });

  it('reloads persisted ops from SQLite after hibernation', async () => {
    const sharedSql = new MockSqlStorage();
    const ctx1 = new MockDurableObjectState(sharedSql);
    const do1 = new RoomDurableObject(ctx1, makeEnv());

    const ws1 = await connectSocket(do1, 'room-hib', 'rep-1');
    const op = makeDocAddOp('rep-1', 1, 'doc-hib');
    await do1.webSocketMessage(ws1, JSON.stringify({ type: 'sync:ops', roomId: 'room-hib', ops: [op] }));

    // Simulate hibernation: fresh DurableObject instance with same SQLite storage.
    const ctx2 = new MockDurableObjectState(sharedSql);
    const do2 = new RoomDurableObject(ctx2, makeEnv());
    const ws2 = await connectSocket(do2, 'room-hib', 'rep-2');

    await do2.webSocketMessage(
      ws2,
      JSON.stringify({
        type: 'sync:hello',
        roomId: 'room-hib',
        replicaId: 'rep-2',
        versionVector: {},
        profile: { replicaId: 'rep-2', displayName: 'Peer', color: '#22c55e' }
      })
    );

    const welcome = ws2.parsedSent().find((m) => m.type === 'sync:welcome');
    expect(welcome).toMatchObject({
      type: 'sync:welcome',
      roomId: 'room-hib',
      serverVersionVector: { 'rep-1': 1 },
      missingOps: [op]
    });
  });

  it('enforces MAX_ROOM_CLIENTS with HTTP 429', async () => {
    const ctx = new MockDurableObjectState();
    const roomDo = new RoomDurableObject(ctx, makeEnv());

    for (let i = 0; i < MAX_ROOM_CLIENTS; i++) {
      await connectSocket(roomDo, 'room-cap', `rep-${i}`);
    }
    const res = await roomDo.fetch(makeUpgradeRequest('room-cap', 'rep-overflow'));
    expect(res.status).toBe(429);
  });

  it('rate-limits noisy sockets and closes on repeated abuse', async () => {
    const ctx = new MockDurableObjectState();
    const roomDo = new RoomDurableObject(ctx, makeEnv());
    const ws = await connectSocket(roomDo, 'room-rl', 'rep-noisy');

    for (let i = 0; i < MAX_MSGS_PER_WINDOW; i++) {
      await roomDo.webSocketMessage(ws, JSON.stringify({ type: 'ping' }));
    }
    await roomDo.webSocketMessage(ws, JSON.stringify({ type: 'ping' }));
    await roomDo.webSocketMessage(ws, JSON.stringify({ type: 'ping' }));
    await roomDo.webSocketMessage(ws, JSON.stringify({ type: 'ping' }));

    const errors = ws.parsedSent().filter((m) => m.type === 'error' && m.code === 'RATE_LIMITED');
    expect(errors.length).toBeGreaterThanOrEqual(1);
    expect(ws.closedWith?.code).toBe(1008);
  });

  it('forgets refused messages once the window has passed', async () => {
    vi.useFakeTimers();
    const roomDo = new RoomDurableObject(new MockDurableObjectState(), makeEnv());
    const ws = await connectSocket(roomDo, 'room-rl', 'rep-busy');
    for (let round = 0; round < 3; round++) {
      for (let i = 0; i < MAX_MSGS_PER_WINDOW + 2; i++) {
        await roomDo.webSocketMessage(ws, JSON.stringify({ type: 'ping' }));
      }
      expect(ws.closedWith).toBeNull();
      vi.advanceTimersByTime(WINDOW_MS);
    }
  });

  const cursorUpdate = JSON.stringify({ type: 'presence:update', roomId: 'r', presence: { isTyping: true } });

  it('keeps a client connected that sends two cursor updates with every typed character', async () => {
    vi.useFakeTimers();
    const roomDo = new RoomDurableObject(new MockDurableObjectState(), makeEnv());
    const ws = await connectSocket(roomDo, 'room-old', 'rep-old');
    for (let seq = 1; seq <= 150; seq++) {
      const ops = [makeDocAddOp('rep-old', seq, `doc-${seq}`)];
      await roomDo.webSocketMessage(ws, JSON.stringify({ type: 'sync:ops', roomId: 'room-old', ops }));
      await roomDo.webSocketMessage(ws, cursorUpdate);
      await roomDo.webSocketMessage(ws, cursorUpdate);
      vi.advanceTimersByTime(200);
    }
    expect(ws.closedWith).toBeNull();
    const types = ws.parsedSent().map((m) => m.type);
    expect(types).not.toContain('error');
    expect(types.filter((type) => type === 'sync:ack')).toHaveLength(150);
  });

  it('stops passing on a flood of cursor updates and closes the socket', async () => {
    const roomDo = new RoomDurableObject(new MockDurableObjectState(), makeEnv());
    const ws = await connectSocket(roomDo, 'room-flood', 'rep-a');
    const peer = await connectSocket(roomDo, 'room-flood', 'rep-b');
    for (let i = 0; i < MAX_PRESENCE_PER_WINDOW + MAX_DROPPED_PRESENCE - 1; i++) {
      await roomDo.webSocketMessage(ws, cursorUpdate);
    }
    expect(peer.sent).toHaveLength(MAX_PRESENCE_PER_WINDOW);
    expect(ws.closedWith).toBeNull();
    await roomDo.webSocketMessage(ws, cursorUpdate);
    expect(ws.closedWith?.code).toBe(1008);
  });

  /** Sends ops in full batches, a second apart so that they stay within the rate limit. */
  async function sendOps(roomDo: RoomDurableObject, ws: MockWebSocket, ops: CrdtOp[]): Promise<ServerWsMessage[]> {
    ws.sent = [];
    for (let i = 0; i < ops.length; i += 500) {
      await roomDo.webSocketMessage(ws, JSON.stringify({ type: 'sync:ops', roomId: 'r', ops: ops.slice(i, i + 500) }));
      vi.advanceTimersByTime(1000);
    }
    return ws.parsedSent();
  }

  it('does not rewrite a compacted room after every hibernation', async () => {
    vi.useFakeTimers();
    const sql = new MockSqlStorage();
    let seq = 0;
    const adds = (count: number) => Array.from({ length: count }, () => makeDocAddOp('rep-a', ++seq, `doc-${seq}`));
    const wake = async () => {
      const roomDo = new RoomDurableObject(new MockDurableObjectState(sql), makeEnv());
      return { roomDo, ws: await connectSocket(roomDo, 'room-hib', 'rep-a') };
    };
    const first = await wake();
    await sendOps(first.roomDo, first.ws, adds(6000));

    for (let i = 0; i < 3; i++) {
      const { roomDo, ws } = await wake();
      sql.opInserts = 0;
      await sendOps(roomDo, ws, adds(1));
      expect(sql.opInserts).toBe(1);
    }

    // A room of an older version has no count. It is compacted once more, which stores one.
    sql.meta.delete('kept');
    const old = await wake();
    expect(await sendOps(old.roomDo, old.ws, adds(1))).toMatchObject([{ type: 'sync:ack' }]);
    expect(sql.meta.get('kept')).toBe(String(seq));
    const next = await wake();
    sql.opInserts = 0;
    await sendOps(next.roomDo, next.ws, adds(1));
    expect(sql.opInserts).toBe(1);
    expect(sql.ops.size).toBe(seq);
  });

  it('compacts a full room when that frees space, and only then', async () => {
    vi.useFakeTimers();
    const sql = new MockSqlStorage();
    const roomDo = new RoomDurableObject(new MockDurableObjectState(sql), makeEnv());
    const ws = await connectSocket(roomDo, 'room-full', 'rep-a');
    let seq = 0;
    const adds = (count: number) => Array.from({ length: count }, () => makeDocAddOp('rep-a', ++seq, `doc-${seq}`));
    const titles = (count: number) => Array.from({ length: count }, () => makeTitleOp('rep-a', ++seq, `t${seq}`));
    await sendOps(roomDo, ws, adds(15_000));
    await sendOps(roomDo, ws, titles(5000));
    expect(sql.ops.size).toBe(MAX_ROOM_OPS);

    const last = titles(1);
    expect(await sendOps(roomDo, ws, last)).toMatchObject([{ type: 'sync:ack', opIds: [last[0].opId] }]);
    expect(sql.ops.size).toBe(15_002);

    await sendOps(roomDo, ws, adds(4998));
    sql.opInserts = 0;
    expect(await sendOps(roomDo, ws, titles(1))).toMatchObject([{ type: 'error', code: 'ROOM_FULL' }]);
    expect(sql.opInserts).toBe(0);
  });

  it('refuses an op that is too large even in parts, once and without an error', async () => {
    const sql = new MockSqlStorage();
    const roomDo = new RoomDurableObject(new MockDurableObjectState(sql), makeEnv());
    const ws = await connectSocket(roomDo, 'room-parts', 'rep-a');
    const sendInParts = async (op: CrdtOp) => {
      ws.sent = [];
      const text = JSON.stringify(op);
      const total = Math.ceil(text.length / 200_000);
      for (let index = 0; index < total; index++) {
        const data = text.slice(index * 200_000, (index + 1) * 200_000);
        await roomDo.webSocketMessage(
          ws,
          JSON.stringify({ type: 'sync:ops-part', roomId: 'r', opId: op.opId, index, total, data })
        );
      }
      return ws.parsedSent();
    };
    expect(await sendInParts(makeTitleOp('rep-a', 1, 'x'.repeat(MAX_WORKER_OP_BYTES + 500_000)))).toMatchObject([
      { type: 'sync:ack', opIds: [], rejectedOpIds: ['rep-a:1'] }
    ]);
    expect(sql.ops.size).toBe(0);
    expect(await sendInParts(makeTitleOp('rep-a', 2, 'x'.repeat(MAX_WORKER_OP_BYTES - 1000)))).toMatchObject([
      { type: 'sync:ack', opIds: ['rep-a:2'] }
    ]);
  });

  describe('with a SyncEngine', () => {
    let engine: SyncEngine;
    let connects: number;
    /** Size and time of every message the client sent. */
    let messages: Array<{ bytes: number; at: number }>;

    function createEngine(storage: MemoryStorageAdapter): SyncEngine {
      const roomDo = new RoomDurableObject(new MockDurableObjectState(), makeEnv());
      return new SyncEngine({
        roomId: 'room-1',
        namespace: 'ns',
        replicaId: 'rep-a',
        displayName: 'Test',
        color: '#38bdf8',
        wsUrl: 'ws://example.test/ws',
        storage,
        seedIfEmpty: false,
        disableBroadcastChannel: true,
        webSocketFactory: () => {
          connects += 1;
          const client: WebSocketLike = {
            readyState: 0, send: () => undefined, close: () => undefined,
            onopen: null, onclose: null, onerror: null, onmessage: null
          };
          const socket = client as { -readonly [K in keyof WebSocketLike]: WebSocketLike[K] };
          void connectSocket(roomDo, 'room-1', 'rep-a').then((server) => {
            server.send = (data) => void setTimeout(() => socket.onmessage?.({ data }), 5);
            server.close = () => {
              server.readyState = 3;
              socket.readyState = 3;
              setTimeout(() => socket.onclose?.({}), 5);
            };
            socket.send = (data) => {
              messages.push({ bytes: Buffer.byteLength(data), at: Date.now() });
              setTimeout(() => {
                if (server.readyState === 1) void roomDo.webSocketMessage(server, data);
              }, 5);
            };
            socket.readyState = 1;
            socket.onopen?.({});
          });
          return client;
        }
      });
    }

    beforeEach(() => {
      vi.useFakeTimers();
      connects = 0;
      messages = [];
    });

    afterEach(() => engine.dispose());

    it('stays connected and below the message limit during fast typing', async () => {
      engine = createEngine(new MemoryStorageAdapter());
      await engine.init();
      await vi.advanceTimersByTimeAsync(100);
      const docId = engine.createDocument('Doc');
      for (let i = 1; i <= 300; i++) {
        engine.updateDocumentText(docId, 'a'.repeat(i));
        for (const isTyping of [true, false]) {
          engine.updatePresence({
            activeDocId: docId, cursorAnchor: null, selectionEndAnchor: null, cursorIndex: i, isTyping
          });
        }
        await vi.advanceTimersByTimeAsync(100);
      }
      await vi.advanceTimersByTimeAsync(1000);
      expect(connects).toBe(1);
      expect(engine.getSnapshot()).toMatchObject({ outboxCount: 0, rejectedCount: 0, syncStatus: 'synced' });
      const busiest = messages.map(({ at }) => messages.filter((m) => m.at >= at && m.at < at + WINDOW_MS).length);
      expect(Math.max(...busiest)).toBeLessThan(MAX_MSGS_PER_WINDOW);
    });

    it('syncs an outbox with large edits, and reports the one the server cannot store', async () => {
      const storage = new MemoryStorageAdapter();
      await storage.saveOutboxOps('ns', [
        makeTitleOp('old', 1, '\u20ac"'.repeat(100_000)),
        makeTitleOp('old', 2, 'x'.repeat(MAX_WORKER_OP_BYTES)),
        // Together over the limit, although each of them fits.
        ...Array.from({ length: 10 }, (_, i) => makeTitleOp('old', i + 3, '\u20ac'.repeat(30_000)))
      ]);
      engine = createEngine(storage);
      await engine.init();
      await vi.advanceTimersByTimeAsync(30_000);
      expect(engine.getSnapshot()).toMatchObject({ outboxCount: 1, rejectedCount: 1, syncStatus: 'synced' });
      expect(engine.getSnapshot().outboxOps.map((op) => op.opId)).toEqual(['old:2']);
      expect(connects).toBe(1);
      expect(Math.max(...messages.map((m) => m.bytes))).toBeLessThanOrEqual(MAX_WORKER_MESSAGE_BYTES);
    });
  });

  it('rejects oversized WebSocket messages', async () => {
    const ctx = new MockDurableObjectState();
    const roomDo = new RoomDurableObject(ctx, makeEnv());
    const ws = await connectSocket(roomDo, 'room-big', 'rep-big');

    const huge = 'x'.repeat(MAX_WORKER_MESSAGE_BYTES + 1);
    await roomDo.webSocketMessage(ws, huge);

    const err = ws.parsedSent().find((m) => m.type === 'error');
    expect(err).toMatchObject({ type: 'error', code: 'MESSAGE_TOO_LARGE' });
    expect(ws.closedWith?.code).toBe(1009);
  });

  it('enforces ROOM_TOKEN auth on /api/access and /ws', async () => {
    const env = makeEnv({ ROOM_TOKEN: 's3cr3t-token' });

    const health = await worker.fetch(new Request('https://example.workers.dev/api/health'), env);
    expect(health.status).toBe(200);

    const accessNoToken = await worker.fetch(new Request('https://example.workers.dev/api/access'), env);
    expect(accessNoToken.status).toBe(401);

    const accessBadToken = await worker.fetch(new Request('https://example.workers.dev/api/access?token=wrong'), env);
    expect(accessBadToken.status).toBe(401);

    const accessGoodToken = await worker.fetch(
      new Request('https://example.workers.dev/api/access?token=s3cr3t-token'),
      env
    );
    expect(accessGoodToken.status).toBe(204);

    const wsBadToken = await worker.fetch(new Request('https://example.workers.dev/ws?room=r1&token=wrong'), env);
    expect(wsBadToken.status).toBe(401);

    const wsGoodToken = await worker.fetch(
      new Request('https://example.workers.dev/ws?room=r1&token=s3cr3t-token'),
      env
    );
    expect(wsGoodToken.status).toBe(200);
  });
});
