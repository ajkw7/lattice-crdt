import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket from 'ws';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createSyncServer, type SyncServerInstance, type SyncServerOptions } from '../src/server/sync-server.js';
import { initials } from '../src/client/components/TopBar.js';
import type { CrdtOp, ServerWsMessage } from '../src/shared/protocol/types.js';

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

class TestClient {
  readonly messages: ServerWsMessage[] = [];
  closed = false;

  private constructor(readonly socket: WebSocket) {
    socket.on('message', (raw) => this.messages.push(JSON.parse(raw.toString()) as ServerWsMessage));
    socket.on('close', () => (this.closed = true));
    socket.on('error', () => undefined);
  }

  static async open(url: string, options: WebSocket.ClientOptions = {}): Promise<TestClient> {
    const client = new TestClient(new WebSocket(url, options));
    await new Promise<void>((resolve, reject) => {
      client.socket.once('open', resolve);
      client.socket.once('error', reject);
    });
    return client;
  }

  send(msg: unknown): void {
    this.socket.send(JSON.stringify(msg));
  }

  async next<T extends ServerWsMessage['type']>(type: T): Promise<Extract<ServerWsMessage, { type: T }>> {
    for (let i = 0; i < 100; i++) {
      const idx = this.messages.findIndex((m) => m.type === type);
      if (idx >= 0) return this.messages.splice(idx, 1)[0] as Extract<ServerWsMessage, { type: T }>;
      await new Promise((r) => setTimeout(r, 20));
    }
    throw new Error(`No ${type} message received`);
  }
}

describe('sync server hardening', () => {
  let dir: string;
  let server: SyncServerInstance;

  async function start(options: SyncServerOptions = {}): Promise<void> {
    server = createSyncServer({ port: 0, dataDir: join(dir, 'data'), staticDir: join(dir, 'static'), ...options });
    await server.start();
  }

  function rawRequest(text: string): Promise<string> {
    return new Promise((resolve, reject) => {
      const socket = connect(server.address().port, '127.0.0.1', () => socket.write(text));
      let out = '';
      const timer = setTimeout(() => {
        socket.destroy();
        reject(new Error(`No response to ${JSON.stringify(text)}`));
      }, 1500);
      socket.on('data', (d) => (out += d.toString()));
      socket.on('error', () => undefined);
      socket.on('close', () => {
        clearTimeout(timer);
        resolve(out);
      });
    });
  }

  async function expectAlive(): Promise<void> {
    const res = await fetch(`${server.address().httpUrl}/api/health`);
    expect(res.status).toBe(200);
    const client = await TestClient.open(server.address().wsUrl);
    client.send({ type: 'ping', ts: 1 });
    await client.next('pong');
    client.socket.close();
  }

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'lattice-hardening-'));
    mkdirSync(join(dir, 'static'));
    writeFileSync(join(dir, 'static', 'index.html'), '<html></html>');
  });

  afterEach(async () => {
    await server.stop();
    rmSync(dir, { recursive: true, force: true });
  });

  it('does not acknowledge a different op that reuses an op id', async () => {
    await start();
    const url = `${server.address().wsUrl}?room=r`;
    const first = await TestClient.open(url);
    first.send({ type: 'sync:ops', roomId: 'r', ops: [titleOp('tab', 1, 'mine')] });
    expect((await first.next('sync:ack')).opIds).toEqual(['tab:1']);

    const second = await TestClient.open(url);
    second.send({
      type: 'sync:ops',
      roomId: 'r',
      ops: [titleOp('tab', 1, 'other'), titleOp('tab', 2, 'x'), titleOp('tab', 2, 'y'), { opId: 'tab:3' }]
    });
    const ack = await second.next('sync:ack');
    expect(ack.opIds).toEqual([]);
    expect(ack.rejectedOpIds).toEqual(['tab:1', 'tab:2', 'tab:3']);

    // Sending the very same op again is the normal retry and stays acknowledged.
    second.send({ type: 'sync:ops', roomId: 'r', ops: [titleOp('tab', 1, 'mine'), titleOp('tab', 2, 'x')] });
    expect((await second.next('sync:ack')).opIds).toEqual(['tab:1', 'tab:2']);
    expect(server.roomStore.getAllOps('r')).toHaveLength(2);
  });

  it('validates presence and forces the sender\'s own replica id', async () => {
    await start();
    const url = `${server.address().wsUrl}?room=p`;
    const watcher = await TestClient.open(url);
    const sender = await TestClient.open(url);
    sender.send({ type: 'sync:hello', replicaId: 'me', versionVector: {}, profile: { displayName: 5, color: 'url(//evil)' } });
    await sender.next('sync:welcome');
    expect((await watcher.next('presence:state')).peers).toMatchObject([
      { replicaId: 'me', displayName: 'me', color: '#38bdf8' }
    ]);

    sender.send({
      type: 'presence:update',
      presence: {
        replicaId: 'victim',
        displayName: { bad: true },
        color: 7,
        activeDocId: {},
        cursorAnchor: { lamport: 'x' },
        selectionEndAnchor: { lamport: 3, replicaId: 'a', extra: 1 },
        cursorIndex: 'NaN',
        isTyping: 'yes',
        lastSeen: null,
        extra: 'x'.repeat(100)
      }
    });
    const { peers } = await watcher.next('presence:state');
    expect(peers).toEqual([
      {
        replicaId: 'me',
        displayName: 'me',
        color: '#38bdf8',
        activeDocId: null,
        cursorAnchor: null,
        selectionEndAnchor: { lamport: 3, replicaId: 'a' },
        cursorIndex: null,
        isTyping: false,
        lastSeen: expect.any(Number)
      }
    ]);

    // Announcing a new id moves the entry instead of leaving a ghost behind.
    sender.send({ type: 'sync:hello', replicaId: 'renamed', versionVector: {}, profile: { displayName: 'Ann', color: '#ABC' } });
    expect((await watcher.next('presence:state')).peers).toMatchObject([{ replicaId: 'renamed', displayName: 'Ann', color: '#ABC' }]);
    sender.socket.close();
    expect((await watcher.next('presence:state')).peers).toEqual([]);
  });

  describe('access control', () => {
    /** 'open', or the HTTP status the upgrade was refused with. */
    function connectResult(url: string, options: WebSocket.ClientOptions): Promise<string | number> {
      return new Promise((resolve) => {
        const socket = new WebSocket(url, options);
        socket.on('open', () => {
          socket.close();
          resolve('open');
        });
        socket.on('unexpected-response', (_req, res) => {
          res.resume();
          resolve(res.statusCode ?? 0);
        });
        socket.on('error', () => undefined);
      });
    }

    it('only accepts same-origin, dev-server and configured origins', async () => {
      await start({ allowedOrigins: ['https://notes.example'] });
      const { wsUrl, port } = server.address();
      const tryOrigin = (origin?: string, host?: string) =>
        connectResult(wsUrl, { origin, headers: host ? { Host: host } : {} });

      expect(await tryOrigin()).toBe('open');
      expect(await tryOrigin(`http://127.0.0.1:${port}`)).toBe('open');
      expect(await tryOrigin(`http://localhost:${port}`, `localhost:${port}`)).toBe('open');
      expect(await tryOrigin('http://localhost:5173')).toBe('open');
      expect(await tryOrigin('http://127.0.0.1:5173')).toBe('open');
      expect(await tryOrigin('https://notes.example')).toBe('open');

      expect(await tryOrigin('https://evil.example')).toBe(403);
      expect(await tryOrigin(`http://127.0.0.1:${port + 1}`)).toBe(403);
      expect(await tryOrigin('null')).toBe(403);
      // A name an attacker points at 127.0.0.1 (DNS rebinding) looks same-origin.
      expect(await tryOrigin(`http://evil.example:${port}`, `evil.example:${port}`)).toBe(403);
    });

    it('requires the room token when one is set', async () => {
      await start({ roomToken: 's3cret&#' });
      const { wsUrl } = server.address();
      expect(await connectResult(wsUrl, {})).toBe(401);
      expect(await connectResult(`${wsUrl}?token=wrong`, {})).toBe(401);
      expect(await connectResult(`${wsUrl}?token=${encodeURIComponent('s3cret&#')}`, {})).toBe('open');
    });

    it('tells a client over HTTP whether its room token is accepted', async () => {
      await start({ roomToken: 's3cret&#' });
      const { httpUrl } = server.address();
      const status = async (query: string) => (await fetch(`${httpUrl}/api/access${query}`)).status;
      expect(await status('')).toBe(401);
      expect(await status('?token=wrong')).toBe(401);
      expect(await status(`?token=${encodeURIComponent('s3cret&#')}`)).toBe(204);
    });

    it('refuses to start beyond loopback without a room token', async () => {
      await start();
      for (const host of ['0.0.0.0', '::', '', 'example.test']) {
        const open = createSyncServer({ port: 0, host });
        // Checked before listening, so nothing is exposed.
        await expect(open.start()).rejects.toThrow(/ROOM_TOKEN/);
      }
    });

    it('does not list rooms on the public health endpoint', async () => {
      await start();
      server.roomStore.appendOps('private-room', [titleOp('a', 1, 'x')]);
      const res = await fetch(`${server.address().httpUrl}/api/health`);
      expect(await res.json()).toEqual({ ok: true, uptimeMs: expect.any(Number) });
    });
  });

  it('shows initials for any peer name', () => {
    expect(initials('Ada Lovelace')).toBe('AL');
    expect(initials('  bob ')).toBe('BO');
    for (const bad of ['', '   ', undefined, null, 5, {}]) expect(initials(bad)).toBe('?');
  });

  describe('one client cannot crash the process', () => {
    it.each([
      ['malformed percent-encoding', '/%E0%A4%A', 400],
      ['a target that is not a relative URL', '//', 200],
      ['a target that is not a path', 'http://[bad/', 400]
    ])('answers %s', async (_name, target, status) => {
      await start();
      const res = await rawRequest(`GET ${target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n`);
      expect(res).toContain(`HTTP/1.1 ${status} `);
      await expectAlive();
    });

    it('ignores an unparsable Host header', async () => {
      await start();
      const res = await rawRequest('GET /api/health HTTP/1.1\r\nHost: a b:c\r\nConnection: close\r\n\r\n');
      expect(res).toMatch(/^HTTP\/1\.1 (200|400)/);
      const upgrade = 'Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n';
      await rawRequest(`GET /ws HTTP/1.1\r\nHost: a b:c\r\n${upgrade}\r\n`).catch(() => undefined);
      await expectAlive();
    });

    it('survives malformed and oversized frames', async () => {
      await start();
      const bad = await TestClient.open(server.address().wsUrl);
      // An unmasked client frame with reserved bits set violates the protocol.
      (bad.socket as unknown as { _socket: { write(b: Buffer): void } })._socket.write(Buffer.from([0xff, 0xff, 0xff]));
      const big = await TestClient.open(server.address().wsUrl);
      big.socket.send('x'.repeat(5 * 1024 * 1024));
      await expect.poll(() => bad.closed && big.closed, { timeout: 3000 }).toBe(true);
      await expectAlive();
    });

    it('survives messages with wrong field types', async () => {
      await start();
      const client = await TestClient.open(server.address().wsUrl);
      for (const type of ['sync:hello', 'sync:ops', 'presence:update', 'ping']) {
        for (const junk of [null, 1, 'x', [], [null], { replicaId: 1 }]) {
          client.send({ type, replicaId: junk, versionVector: junk, profile: junk, ops: junk, presence: junk, ts: junk });
        }
      }
      client.send({ type: 'ping', ts: 42 });
      await expect.poll(() => client.messages.some((m) => m.type === 'pong' && m.ts === 42)).toBe(true);
      await expectAlive();
    });

    it('refuses parts of an op that are out of order, malformed or too long in total', async () => {
      await start();
      const client = await TestClient.open(`${server.address().wsUrl}?room=parts`);
      const text = JSON.stringify(titleOp('a', 1, 'one'));
      const part = (index: unknown, data: unknown, total: unknown = 2, opId: unknown = 'a:1') =>
        client.send({ type: 'sync:ops-part', roomId: 'parts', opId, index, total, data });

      part(1, text);
      expect((await client.next('error')).code).toBe('BAD_PART');
      part(0, text.slice(0, 9));
      part(1, text.slice(9), 2, 'b:1');
      expect((await client.next('error')).code).toBe('BAD_PART');
      part(0, 7);
      expect((await client.next('error')).code).toBe('BAD_PART');
      part(0, 'not json', 1);
      expect((await client.next('error')).code).toBe('BAD_JSON');
      for (let i = 0; i < 12; i++) part(i, 'x'.repeat(3_000_000), 100);
      expect((await client.next('error')).code).toBe('OP_TOO_LARGE');
      expect(server.roomStore.getAllOps('parts')).toEqual([]);

      part(0, text.slice(0, 9));
      part(1, text.slice(9));
      expect((await client.next('sync:ack')).opIds).toEqual(['a:1']);
      await expectAlive();
    });

    it('reports a failed append instead of acknowledging it, and accepts a retry', async () => {
      await start();
      const blocker = join(dir, 'data', 'full.ndjson');
      mkdirSync(blocker);
      const client = await TestClient.open(`${server.address().wsUrl}?room=full`);
      const ops = [titleOp('a', 1, 'one')];
      client.send({ type: 'sync:ops', roomId: 'full', ops });
      expect((await client.next('error')).code).toBe('PERSIST_FAILED');
      expect(client.messages.some((m) => m.type === 'sync:ack')).toBe(false);
      expect(server.roomStore.getAllOps('full')).toEqual([]);

      rmSync(blocker, { recursive: true });
      client.send({ type: 'sync:ops', roomId: 'full', ops });
      expect((await client.next('sync:ack')).opIds).toEqual(['a:1']);
      expect(server.roomStore.getAllOps('full')).toEqual(ops);
      await expectAlive();
    });
  });
});
