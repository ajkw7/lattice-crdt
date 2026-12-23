import { createHash, timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { extname, join, normalize, resolve } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket, WebSocketServer, type RawData } from 'ws';
import type { RgaId } from '../shared/crdt/rga-text.js';
import { groupByReplica } from '../shared/protocol/compaction.js';
import { packRuns } from '../shared/protocol/op-runs.js';
import { isSeqRanges, SeqRangeSet } from '../shared/protocol/seq-ranges.js';
import { isRgaId, isValidCrdtOp } from '../shared/protocol/sync-helpers.js';
import {
  MAX_OP_CHARS,
  type ClientWsMessage,
  type CrdtOp,
  type PresenceState,
  type ServerWsMessage
} from '../shared/protocol/types.js';
import { RoomStore } from './room-store.js';

export interface SyncServerOptions {
  port?: number;
  host?: string;
  dataDir?: string | null;
  staticDir?: string | null;
  /** Origins that may connect besides the server's own and the Vite dev server. */
  allowedOrigins?: readonly string[];
  /** When set, WebSocket clients must pass it as `?token=`. Required for non-loopback hosts. */
  roomToken?: string | null;
}

export interface SyncServerInstance {
  start(): Promise<void>;
  stop(): Promise<void>;
  address(): { host: string; port: number; wsUrl: string; httpUrl: string };
  roomStore: RoomStore;
}

interface ClientSession {
  socket: WebSocket;
  roomId: string;
  replicaId: string;
}

const MIME_TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.webmanifest': 'application/manifest+json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.woff2': 'font/woff2'
};

/** Clients send at most about 1M characters per message; the rest is headroom for multi-byte text. */
const MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;

/** Parses a request target without trusting the Host header. Null when it is malformed. */
function parseRequestUrl(target: string | undefined): URL | null {
  if (!target?.startsWith('/')) return null;
  try {
    return new URL(`http://localhost${target}`);
  } catch {
    return null;
  }
}

const DEV_SERVER_ORIGINS = ['http://localhost:5173', 'http://127.0.0.1:5173', 'http://[::1]:5173'];

function isLoopbackHost(host: string): boolean {
  return host === 'localhost' || host === '::1' || host === '[::1]' || /^127(\.\d{1,3}){3}$/.test(host);
}

function secretsMatch(a: string, b: string): boolean {
  const digest = (value: string) => createHash('sha256').update(value).digest();
  return timingSafeEqual(digest(a), digest(b));
}

function decodePath(pathname: string): string | null {
  try {
    return decodeURIComponent(pathname);
  } catch {
    return null;
  }
}

function sendJson(socket: WebSocket, msg: ServerWsMessage): void {
  if (socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(msg));
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

const MAX_REPLICA_ID_LENGTH = 64;
const MAX_DISPLAY_NAME_LENGTH = 80;
const DEFAULT_PEER_COLOR = '#38bdf8';

/** Builds presence from untrusted input: only known fields, and always the session's own id. */
function toPresence(replicaId: string, raw: unknown): PresenceState {
  const input = isObject(raw) ? raw : {};
  const anchor = (value: unknown): RgaId | null =>
    isRgaId(value) ? { lamport: value.lamport, replicaId: value.replicaId } : null;
  return {
    replicaId,
    displayName:
      typeof input.displayName === 'string' && input.displayName.trim()
        ? input.displayName.slice(0, MAX_DISPLAY_NAME_LENGTH)
        : replicaId,
    color:
      typeof input.color === 'string' && /^#[0-9a-f]{3,8}$/i.test(input.color)
        ? input.color
        : DEFAULT_PEER_COLOR,
    activeDocId: typeof input.activeDocId === 'string' ? input.activeDocId : null,
    cursorAnchor: anchor(input.cursorAnchor),
    selectionEndAnchor: anchor(input.selectionEndAnchor),
    cursorIndex: Number.isInteger(input.cursorIndex) ? (input.cursorIndex as number) : null,
    isTyping: input.isTyping === true,
    lastSeen: Date.now()
  };
}

export function createSyncServer(options: SyncServerOptions = {}): SyncServerInstance {
  const host = options.host ?? '127.0.0.1';
  const requestedPort = options.port ?? 3000;
  const staticDir = options.staticDir ? resolve(options.staticDir) : null;
  const roomStore = new RoomStore(options.dataDir ?? null);
  const startedAt = Date.now();
  const roomToken = options.roomToken || null;
  const allowedOrigins = new Set([...DEV_SERVER_ORIGINS, ...(options.allowedOrigins ?? [])]);

  const roomSockets = new Map<string, Set<ClientSession>>();
  const roomPresence = new Map<string, Map<string, PresenceState>>();

  function getRoomSockets(roomId: string): Set<ClientSession> {
    let set = roomSockets.get(roomId);
    if (!set) {
      set = new Set<ClientSession>();
      roomSockets.set(roomId, set);
    }
    return set;
  }

  function getRoomPresence(roomId: string): Map<string, PresenceState> {
    let map = roomPresence.get(roomId);
    if (!map) {
      map = new Map<string, PresenceState>();
      roomPresence.set(roomId, map);
    }
    return map;
  }

  function broadcastPresence(roomId: string, excludeSocket?: WebSocket): void {
    const peers = Array.from(getRoomPresence(roomId).values());
    const msg: ServerWsMessage = {
      type: 'presence:state',
      roomId,
      peers
    };
    for (const session of getRoomSockets(roomId)) {
      if (excludeSocket && session.socket === excludeSocket) continue;
      sendJson(session.socket, msg);
    }
  }

  /** Another connection may use the same replica id, for example right after a reconnect. */
  function dropPresenceIfGone(roomId: string, replicaId: string): boolean {
    for (const session of getRoomSockets(roomId)) {
      if (session.replicaId === replicaId) return false;
    }
    getRoomPresence(roomId).delete(replicaId);
    return true;
  }

  /** Browsers always send Origin on WebSocket upgrades; other clients may leave it out. */
  function isAllowedOrigin(origin: string | undefined, hostHeader: string | undefined): boolean {
    if (origin === undefined || allowedOrigins.has(origin)) return true;
    try {
      const own = new URL(origin);
      const requested = new URL(`${own.protocol}//${hostHeader}`);
      // On loopback, any other name was pointed here by someone else (DNS rebinding).
      if (isLoopbackHost(host) && !isLoopbackHost(requested.hostname)) return false;
      return own.host !== '' && own.host === requested.host;
    } catch {
      return false;
    }
  }

  function hasRoomAccess(url: URL | null): boolean {
    return !roomToken || secretsMatch(url?.searchParams.get('token') ?? '', roomToken);
  }

  function handleHttpRequest(req: IncomingMessage, res: ServerResponse): void {
    try {
      respond(req, res);
    } catch (err) {
      console.error('Request failed:', err);
      if (!res.headersSent) res.writeHead(500);
      res.end();
    }
  }

  function respond(req: IncomingMessage, res: ServerResponse): void {
    const reqUrl = parseRequestUrl(req.url);
    const decodedPath = reqUrl && decodePath(reqUrl.pathname);
    if (!reqUrl || decodedPath === null) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Bad request' }));
      return;
    }

    if (reqUrl.pathname === '/api/health') {
      const body = JSON.stringify({
        ok: true,
        uptimeMs: Date.now() - startedAt
      });
      res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Cache-Control': 'no-store'
      });
      res.end(body);
      return;
    }

    // Browsers hide why a WebSocket was refused, so the client asks here after a failed connect.
    if (reqUrl.pathname === '/api/access') {
      res.writeHead(hasRoomAccess(reqUrl) ? 204 : 401, { 'Cache-Control': 'no-store' });
      res.end();
      return;
    }

    if (staticDir && existsSync(staticDir) && req.method === 'GET') {
      const relative = decodedPath === '/' ? 'index.html' : decodedPath.replace(/^\/+/, '');
      const normalized = normalize(relative);
      if (normalized.startsWith('..')) {
        res.writeHead(403);
        res.end('Forbidden');
        return;
      }

      let filePath = join(staticDir, normalized);
      if (!existsSync(filePath) || statSync(filePath).isDirectory()) {
        // SPA fallback
        if (!extname(relative)) {
          filePath = join(staticDir, 'index.html');
        }
      }

      if (existsSync(filePath) && statSync(filePath).isFile()) {
        const ext = extname(filePath).toLowerCase();
        const contentType = MIME_TYPES[ext] ?? 'application/octet-stream';
        const content = readFileSync(filePath);
        res.writeHead(200, {
          'Content-Type': contentType,
          'Cache-Control': ext === '.html' || filePath.endsWith('sw.js') ? 'no-cache' : 'public, max-age=3600'
        });
        res.end(content);
        return;
      }
    }

    res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Not found' }));
  }

  const httpServer = createServer(handleHttpRequest);
  const wss = new WebSocketServer({
    server: httpServer,
    path: '/ws',
    maxPayload: MAX_PAYLOAD_BYTES,
    verifyClient: ({ req }, done) => {
      if (!isAllowedOrigin(req.headers.origin, req.headers.host)) {
        done(false, 403);
      } else if (!hasRoomAccess(parseRequestUrl(req.url))) {
        done(false, 401);
      } else {
        done(true);
      }
    }
  });
  // ws repeats HTTP server errors here, and an 'error' event without a listener is fatal.
  wss.on('error', (err) => console.error('WebSocket server error:', err.message));

  wss.on('connection', (socket: WebSocket, req: IncomingMessage) => {
    // Protocol violations and oversized frames end up here; ws then closes the socket itself.
    socket.on('error', (err) => console.warn('WebSocket client error:', err.message));

    const params = parseRequestUrl(req.url)?.searchParams;
    const roomId = (params?.get('room') ?? 'workspace-main')
      .replace(/[^a-zA-Z0-9_-]/g, '_')
      .slice(0, 80) || 'workspace-main';
    const replicaId = (params?.get('replica') ?? `anon-${Math.random().toString(36).slice(2, 8)}`)
      .slice(0, MAX_REPLICA_ID_LENGTH);

    const session: ClientSession = { socket, roomId, replicaId };
    getRoomSockets(roomId).add(session);
    let partialOp: { opId: string; total: number; text: string; nextIndex: number } | null = null;

    socket.on('message', (raw) => {
      try {
        handleMessage(raw);
      } catch (err) {
        console.error('Failed to handle a client message:', err);
        sendJson(socket, { type: 'error', code: 'INTERNAL', message: 'The server could not handle the message' });
      }
    });

    /** Stores and acknowledges ops from this client and passes the new ones on to the room. */
    function storeOps(ops: readonly unknown[]): void {
      const validOps = ops.filter(isValidCrdtOp);
      let accepted: CrdtOp[];
      try {
        accepted = roomStore.appendOps(roomId, validOps);
      } catch (err) {
        console.error(`Failed to store ops for room ${roomId}:`, err);
        sendJson(socket, { type: 'error', code: 'PERSIST_FAILED', message: 'The server could not store the edits' });
        return;
      }
      const serverVersionVector = roomStore.getVersionVector(roomId);

      const rejected = new Set<string>();
      for (const op of ops) {
        if (!isObject(op) || typeof op.opId !== 'string') continue;
        if (!isValidCrdtOp(op) || !roomStore.hasExactOp(roomId, op)) rejected.add(op.opId);
      }

      sendJson(socket, {
        type: 'sync:ack',
        roomId,
        opIds: validOps.map((op) => op.opId).filter((id) => !rejected.has(id)),
        ...(rejected.size > 0 ? { rejectedOpIds: Array.from(rejected) } : {}),
        serverVersionVector
      });

      if (accepted.length > 0) {
        const broadcast: ServerWsMessage = {
          type: 'sync:ops',
          roomId,
          ops: accepted,
          serverVersionVector
        };
        for (const other of getRoomSockets(roomId)) {
          if (other.socket !== socket) {
            sendJson(other.socket, broadcast);
          }
        }
      }
    }

    /** Collects the parts of one large op and stores it once the last part is here. */
    function receiveOpPart(msg: Extract<ClientWsMessage, { type: 'sync:ops-part' }>): void {
      if (msg.index === 0) partialOp = { opId: msg.opId, total: msg.total, text: '', nextIndex: 0 };
      const partial = partialOp;
      if (
        !partial ||
        typeof msg.data !== 'string' ||
        msg.opId !== partial.opId ||
        msg.total !== partial.total ||
        msg.index !== partial.nextIndex
      ) {
        partialOp = null;
        sendJson(socket, { type: 'error', code: 'BAD_PART', message: 'Unexpected part of an op' });
        return;
      }
      if (partial.text.length + msg.data.length > MAX_OP_CHARS) {
        partialOp = null;
        sendJson(socket, { type: 'error', code: 'OP_TOO_LARGE', message: 'The op is too large' });
        return;
      }
      partial.text += msg.data;
      partial.nextIndex += 1;
      if (partial.nextIndex !== partial.total) return;

      partialOp = null;
      let op: unknown;
      try {
        op = JSON.parse(partial.text);
      } catch {
        sendJson(socket, { type: 'error', code: 'BAD_JSON', message: 'Failed to parse a reassembled op' });
        return;
      }
      storeOps([op]);
    }

    function handleMessage(raw: RawData): void {
      let msg: ClientWsMessage;
      try {
        const parsed: unknown = JSON.parse(raw.toString());
        if (!isObject(parsed) || typeof parsed.type !== 'string') {
          sendJson(socket, { type: 'error', code: 'BAD_MESSAGE', message: 'Invalid message envelope' });
          return;
        }
        msg = parsed as ClientWsMessage;
      } catch {
        sendJson(socket, { type: 'error', code: 'BAD_JSON', message: 'Failed to parse JSON message' });
        return;
      }

      switch (msg.type) {
        case 'sync:hello': {
          if (typeof msg.replicaId === 'string' && msg.replicaId) {
            const previousId = session.replicaId;
            session.replicaId = msg.replicaId.slice(0, MAX_REPLICA_ID_LENGTH);
            dropPresenceIfGone(roomId, previousId);
          }
          const clientVV = isObject(msg.versionVector) ? msg.versionVector : {};
          const clientKnown = new SeqRangeSet();
          if (isSeqRanges(msg.knownSeqs)) clientKnown.addAll(msg.knownSeqs);
          const missingOps = roomStore.getOpsSince(roomId, clientVV, clientKnown);
          const knownSeqs = roomStore.getSeqsBeyondVersionVector(roomId);
          const droppedSeqs = roomStore.getDroppedSince(roomId, clientVV);
          const serverVersionVector = roomStore.getVersionVector(roomId);

          const presenceMap = getRoomPresence(roomId);
          const { displayName, color } = isObject(msg.profile) ? msg.profile : {};
          presenceMap.set(session.replicaId, toPresence(session.replicaId, { displayName, color }));

          sendJson(socket, {
            type: 'sync:welcome',
            roomId,
            serverVersionVector,
            ...(msg.acceptsRuns === true
              ? { missingOps: [], packedOps: Array.from(packRuns(groupByReplica(missingOps))) }
              : { missingOps }),
            ...(Object.keys(droppedSeqs).length > 0 ? { droppedSeqs } : {}),
            ...(Object.keys(knownSeqs).length > 0 ? { knownSeqs } : {}),
            peers: Array.from(presenceMap.values())
          });

          broadcastPresence(roomId, socket);
          break;
        }

        case 'sync:ops': {
          if (!Array.isArray(msg.ops)) {
            sendJson(socket, { type: 'error', code: 'BAD_OPS', message: 'ops must be an array' });
            return;
          }

          storeOps(msg.ops);
          break;
        }

        case 'sync:ops-part': {
          receiveOpPart(msg);
          break;
        }

        case 'presence:update': {
          if (isObject(msg.presence)) {
            getRoomPresence(roomId).set(session.replicaId, toPresence(session.replicaId, msg.presence));
            broadcastPresence(roomId, socket);
          }
          break;
        }

        case 'ping': {
          sendJson(socket, { type: 'pong', ts: typeof msg.ts === 'number' ? msg.ts : Date.now() });
          break;
        }

        default: {
          sendJson(socket, { type: 'error', code: 'UNKNOWN_TYPE', message: 'Unsupported message type' });
        }
      }
    }

    socket.on('close', () => {
      const sockets = getRoomSockets(roomId);
      sockets.delete(session);
      if (dropPresenceIfGone(roomId, session.replicaId)) {
        broadcastPresence(roomId);
      }
      if (sockets.size === 0) {
        roomSockets.delete(roomId);
      }
    });
  });

  let actualPort = requestedPort;

  return {
    roomStore,
    start(): Promise<void> {
      return new Promise((resolvePromise, reject) => {
        if (!isLoopbackHost(host) && !roomToken) {
          reject(new Error(`Refusing to listen on ${host || 'all interfaces'} without a room token (set ROOM_TOKEN)`));
          return;
        }
        httpServer.once('error', reject);
        httpServer.listen(requestedPort, host, () => {
          httpServer.off('error', reject);
          const addr = httpServer.address() as AddressInfo | null;
          actualPort = addr ? addr.port : requestedPort;
          resolvePromise();
        });
      });
    },
    stop(): Promise<void> {
      return new Promise((resolvePromise) => {
        for (const client of wss.clients) {
          client.terminate();
        }
        wss.close(() => {
          httpServer.close(() => resolvePromise());
        });
      });
    },
    address() {
      return {
        host,
        port: actualPort,
        httpUrl: `http://${host}:${actualPort}`,
        wsUrl: `ws://${host}:${actualPort}/ws`
      };
    }
  };
}
