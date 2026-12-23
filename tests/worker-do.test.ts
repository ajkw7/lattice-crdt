import { afterEach, beforeEach, describe, expect, it } from 'vitest';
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
import { MAX_MSGS_PER_WINDOW } from '../src/worker/rate-limit.js';
import {
  AUTO_PING_REQUEST,
  AUTO_PING_RESPONSE,
  MAX_ROOM_CLIENTS,
  MAX_WORKER_MESSAGE_BYTES,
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
