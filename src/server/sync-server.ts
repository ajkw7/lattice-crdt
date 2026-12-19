import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { extname, join, normalize, resolve } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket, WebSocketServer } from 'ws';
import { isValidCrdtOp } from '../shared/protocol/sync-helpers.js';
import type {
  ClientWsMessage,
  PresenceState,
  ServerWsMessage
} from '../shared/protocol/types.js';
import { RoomStore } from './room-store.js';

export interface SyncServerOptions {
  port?: number;
  host?: string;
  dataDir?: string | null;
  staticDir?: string | null;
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

function sendJson(socket: WebSocket, msg: ServerWsMessage): void {
  if (socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(msg));
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

export function createSyncServer(options: SyncServerOptions = {}): SyncServerInstance {
  const host = options.host ?? '127.0.0.1';
  const requestedPort = options.port ?? 3000;
  const staticDir = options.staticDir ? resolve(options.staticDir) : null;
  const roomStore = new RoomStore(options.dataDir ?? null);
  const startedAt = Date.now();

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

  function handleHttpRequest(req: IncomingMessage, res: ServerResponse): void {
    const reqUrl = new URL(req.url ?? '/', `http://${req.headers.host ?? `${host}:${requestedPort}`}`);

    if (reqUrl.pathname === '/api/health') {
      const body = JSON.stringify({
        ok: true,
        uptimeMs: Date.now() - startedAt,
        rooms: roomStore.getRoomSummaries().map((summary) => ({
          ...summary,
          connectedClients: roomSockets.get(summary.roomId)?.size ?? 0
        }))
      });
      res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Cache-Control': 'no-store'
      });
      res.end(body);
      return;
    }

    if (staticDir && existsSync(staticDir) && req.method === 'GET') {
      const decodedPath = decodeURIComponent(reqUrl.pathname);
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
        res.writeHead(200, {
          'Content-Type': contentType,
          'Cache-Control': ext === '.html' || filePath.endsWith('sw.js') ? 'no-cache' : 'public, max-age=3600'
        });
        res.end(readFileSync(filePath));
        return;
      }
    }

    res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Not found' }));
  }

  const httpServer = createServer(handleHttpRequest);
  const wss = new WebSocketServer({ server: httpServer, path: '/ws' });

  wss.on('connection', (socket: WebSocket, req: IncomingMessage) => {
    const reqUrl = new URL(req.url ?? '/ws', `http://${req.headers.host ?? `${host}:${requestedPort}`}`);
    const roomId = (reqUrl.searchParams.get('room') ?? 'workspace-main')
      .replace(/[^a-zA-Z0-9_-]/g, '_')
      .slice(0, 80) || 'workspace-main';
    const replicaId = (reqUrl.searchParams.get('replica') ?? `anon-${Math.random().toString(36).slice(2, 8)}`)
      .slice(0, 64);

    const session: ClientSession = { socket, roomId, replicaId };
    getRoomSockets(roomId).add(session);

    socket.on('message', (raw) => {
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
          session.replicaId = msg.replicaId || session.replicaId;
          const clientVV = isObject(msg.versionVector) ? msg.versionVector : {};
          const missingOps = roomStore.getOpsSince(roomId, clientVV);
          const serverVersionVector = roomStore.getVersionVector(roomId);

          const presenceMap = getRoomPresence(roomId);
          presenceMap.set(session.replicaId, {
            replicaId: session.replicaId,
            displayName: msg.profile?.displayName ?? session.replicaId,
            color: msg.profile?.color ?? '#38bdf8',
            activeDocId: null,
            cursorAnchor: null,
            selectionEndAnchor: null,
            cursorIndex: null,
            isTyping: false,
            lastSeen: Date.now()
          });

          sendJson(socket, {
            type: 'sync:welcome',
            roomId,
            serverVersionVector,
            missingOps,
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

          const validOps = msg.ops.filter(isValidCrdtOp);
          const accepted = roomStore.appendOps(roomId, validOps);
          const serverVersionVector = roomStore.getVersionVector(roomId);

          sendJson(socket, {
            type: 'sync:ack',
            roomId,
            opIds: validOps.map((op) => op.opId),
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
          break;
        }

        case 'presence:update': {
          if (isObject(msg.presence) && typeof msg.presence.replicaId === 'string') {
            getRoomPresence(roomId).set(msg.presence.replicaId, {
              ...msg.presence,
              lastSeen: Date.now()
            });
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
    });

    socket.on('close', () => {
      const sockets = getRoomSockets(roomId);
      sockets.delete(session);
      const stillConnected = Array.from(sockets).some((s) => s.replicaId === session.replicaId);
      if (!stillConnected) {
        getRoomPresence(roomId).delete(session.replicaId);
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
