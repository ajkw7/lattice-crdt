import type { RgaId } from '../shared/crdt/rga-text.js';
import { groupByReplica } from '../shared/protocol/compaction.js';
import { packRuns } from '../shared/protocol/op-runs.js';
import { isSeqRanges, SeqRangeSet } from '../shared/protocol/seq-ranges.js';
import { isRgaId, isValidCrdtOp } from '../shared/protocol/sync-helpers.js';
import {
  type ClientWsMessage,
  type CrdtOp,
  type PresenceState,
  type ServerWsMessage
} from '../shared/protocol/types.js';
import { DEFAULT_ROOM_ID, RoomOpState, sanitizeRoomId, type RoomCompactionSnapshot } from '../shared/sync/room-state.js';
import type { CfWebSocket, DurableObjectState, WorkerEnv } from './cf-types.js';
import { MAX_RATE_LIMIT_STRIKES, RateLimiter } from './rate-limit.js';

export const MAX_ROOM_CLIENTS = 32;
export const MAX_WORKER_MESSAGE_BYTES = 256 * 1024;
/** Largest op, as UTF-8 bytes of JSON. It fits one SQLite row, and its parts fit the rate limit. */
export const MAX_WORKER_OP_BYTES = 2_000_000;
export const MAX_ROOM_OPS = 20_000;
/** A room at `MAX_ROOM_OPS` is compacted only if that frees this many ops, as it rewrites every row. */
export const MIN_OPS_FREED_WHEN_FULL = 500;
/**
 * Cursor updates have their own budget, since clients of older versions send several per keystroke.
 * Those over the budget are dropped; only a flood closes the socket.
 */
export const MAX_PRESENCE_PER_WINDOW = 120;
export const MAX_DROPPED_PRESENCE = 1000;
export const AUTO_PING_REQUEST = '{"type":"ping"}';
export const AUTO_PING_RESPONSE = '{"type":"pong"}';

const WS_OPEN = 1;
const MAX_PRESENCE_MESSAGE_BYTES = 4096;
const MAX_REPLICA_ID_LENGTH = 64;
const MAX_DISPLAY_NAME_LENGTH = 80;
const DEFAULT_PEER_COLOR = '#38bdf8';

interface SocketAttachment {
  replicaId: string;
  roomId: string;
  presence: PresenceState | null;
}

interface PartialOpState {
  opId: string;
  total: number;
  text: string;
  bytes: number;
  nextIndex: number;
}

interface OpRow {
  seq_order: number;
  payload: string;
}

interface MetaRow {
  value: string;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function isSocketAttachment(value: unknown): value is SocketAttachment {
  return isObject(value) && typeof value.replicaId === 'string' && typeof value.roomId === 'string';
}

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

function sendJson(socket: CfWebSocket, msg: ServerWsMessage): void {
  if (socket.readyState !== WS_OPEN) return;
  try {
    socket.send(JSON.stringify(msg));
  } catch {
    // Socket may have closed between readyState check and send.
  }
}

function messageByteLength(message: string | ArrayBuffer): number {
  if (typeof message === 'string') {
    return new TextEncoder().encode(message).byteLength;
  }
  return message.byteLength;
}

function decodeMessage(message: string | ArrayBuffer): string {
  if (typeof message === 'string') return message;
  return new TextDecoder().decode(message);
}

/**
 * SQLite-backed Cloudflare Durable Object for a single collaborative room.
 * Designed for the Workers Free plan with hibernating WebSockets and zero R2/KV/Queues.
 */
export class RoomDurableObject {
  private readonly ctx: DurableObjectState;
  private readonly rateLimiter = new RateLimiter();
  private readonly presenceLimiter = new RateLimiter(MAX_PRESENCE_PER_WINDOW);
  private readonly partialOps = new WeakMap<CfWebSocket, PartialOpState>();
  private room: RoomOpState | null = null;
  private nextSeqOrder = 0;

  constructor(ctx: DurableObjectState, _env: WorkerEnv) {
    this.ctx = ctx;
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair(AUTO_PING_REQUEST, AUTO_PING_RESPONSE));
    this.initSchema();
  }

  private initSchema(): void {
    this.ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS ops (
        op_id TEXT PRIMARY KEY,
        seq_order INTEGER NOT NULL,
        replica_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        payload TEXT NOT NULL
      )
    `);
    this.ctx.storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS room_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      )
    `);
  }

  private readMeta(key: string): string | null {
    const rows = this.ctx.storage.sql.exec<MetaRow>('SELECT value FROM room_meta WHERE key = ?', key).toArray();
    return rows.length > 0 ? rows[0].value : null;
  }

  private writeMeta(key: string, value: string): void {
    this.ctx.storage.sql.exec('INSERT OR REPLACE INTO room_meta (key, value) VALUES (?, ?)', key, value);
  }

  private ensureRoom(roomIdHint: string = DEFAULT_ROOM_ID): RoomOpState {
    if (this.room) return this.room;

    const state = new RoomOpState(this.readMeta('room_id') ?? sanitizeRoomId(roomIdHint));

    const dropped = this.readMeta('dropped');
    if (dropped !== null) {
      try {
        const parsed: unknown = JSON.parse(dropped);
        if (isSeqRanges(parsed)) {
          state.addDroppedRanges(parsed);
        }
      } catch {
        // Ignore corrupt metadata; ops table remains authoritative.
      }
    }

    const opRows = this.ctx.storage.sql
      .exec<OpRow>('SELECT seq_order, payload FROM ops ORDER BY seq_order ASC')
      .toArray();
    let maxOrder = -1;
    for (const row of opRows) {
      if (row.seq_order > maxOrder) maxOrder = row.seq_order;
      try {
        const parsed: unknown = JSON.parse(row.payload);
        if (isValidCrdtOp(parsed) && !state.isKnown(parsed)) {
          state.addToMemory(parsed);
        }
      } catch {
        // Skip unreadable row rather than wedging the room.
      }
    }
    // Rooms compacted by an older version have no count; all their ops then count as new.
    const kept = Number(this.readMeta('kept') ?? 0);
    if (Number.isInteger(kept) && kept > 0) {
      state.opsSinceCompaction = Math.max(0, state.opsSinceCompaction - kept);
    }
    this.nextSeqOrder = maxOrder + 1;
    this.room = state;
    return state;
  }

  private getAttachment(ws: CfWebSocket): SocketAttachment {
    const raw = ws.deserializeAttachment();
    if (isSocketAttachment(raw)) return raw;
    return { replicaId: 'unknown', roomId: DEFAULT_ROOM_ID, presence: null };
  }

  private collectPeers(exclude?: CfWebSocket): PresenceState[] {
    const peers = new Map<string, PresenceState>();
    for (const sock of this.ctx.getWebSockets()) {
      if (exclude && sock === exclude) continue;
      const att = this.getAttachment(sock);
      if (att.presence) {
        peers.set(att.replicaId, att.presence);
      }
    }
    return Array.from(peers.values());
  }

  private broadcastPresence(roomId: string, exclude?: CfWebSocket): void {
    const msg: ServerWsMessage = {
      type: 'presence:state',
      roomId,
      peers: this.collectPeers()
    };
    for (const sock of this.ctx.getWebSockets()) {
      if (exclude && sock === exclude) continue;
      sendJson(sock, msg);
    }
  }

  private broadcastOps(roomId: string, ops: CrdtOp[], serverVersionVector: Record<string, number>, exclude: CfWebSocket): void {
    const msg: ServerWsMessage = {
      type: 'sync:ops',
      roomId,
      ops,
      serverVersionVector
    };
    for (const sock of this.ctx.getWebSockets()) {
      if (sock === exclude) continue;
      sendJson(sock, msg);
    }
  }

  private persistOps(room: RoomOpState, newOps: readonly CrdtOp[]): void {
    for (const op of newOps) {
      this.ctx.storage.sql.exec(
        'INSERT OR IGNORE INTO ops (op_id, seq_order, replica_id, seq, payload) VALUES (?, ?, ?, ?, ?)',
        op.opId,
        this.nextSeqOrder,
        op.replicaId,
        op.seq,
        JSON.stringify(op)
      );
      this.nextSeqOrder += 1;
    }
    this.writeMeta('room_id', room.roomId);
  }

  private compactRoom(room: RoomOpState, snapshot: RoomCompactionSnapshot = room.planCompaction()): void {
    this.ctx.storage.sql.exec('DELETE FROM ops');
    let order = 0;
    for (const op of snapshot.kept) {
      this.ctx.storage.sql.exec(
        'INSERT INTO ops (op_id, seq_order, replica_id, seq, payload) VALUES (?, ?, ?, ?, ?)',
        op.opId,
        order,
        op.replicaId,
        op.seq,
        JSON.stringify(op)
      );
      order += 1;
    }
    this.nextSeqOrder = order;
    this.writeMeta('dropped', JSON.stringify(snapshot.dropped));
    this.writeMeta('kept', String(snapshot.kept.length));
    room.applyCompaction(snapshot);
  }

  /** Makes room in a full room, however few ops are new since the last compaction. */
  private compactFullRoom(room: RoomOpState): void {
    if (room.opsSinceCompaction <= 0) return;
    const snapshot = room.planCompaction();
    if (room.opLog.length - snapshot.kept.length < MIN_OPS_FREED_WHEN_FULL) return;
    this.compactRoom(room, snapshot);
  }

  private storeOps(ws: CfWebSocket, room: RoomOpState, ops: readonly unknown[]): void {
    const validOps = ops.filter(isValidCrdtOp);
    const newOps = room.dedupeNewOps(validOps);

    if (room.opLog.length + newOps.length > MAX_ROOM_OPS) {
      this.compactFullRoom(room);
    }

    if (room.opLog.length + newOps.length > MAX_ROOM_OPS) {
      sendJson(ws, {
        type: 'error',
        code: 'ROOM_FULL',
        message: `Room operation limit (${MAX_ROOM_OPS}) reached`
      });
      return;
    }

    if (newOps.length > 0) {
      this.persistOps(room, newOps);
      for (const op of newOps) {
        room.addToMemory(op);
      }
      if (room.shouldCompact()) {
        this.compactRoom(room);
      }
    }

    const serverVersionVector = room.getVersionVector();
    const rejected = new Set<string>();
    for (const op of ops) {
      if (!isObject(op) || typeof op.opId !== 'string') continue;
      if (!isValidCrdtOp(op) || !room.hasExactOp(op)) {
        rejected.add(op.opId);
      }
    }

    sendJson(ws, {
      type: 'sync:ack',
      roomId: room.roomId,
      opIds: validOps.map((op) => op.opId).filter((id) => !rejected.has(id)),
      ...(rejected.size > 0 ? { rejectedOpIds: Array.from(rejected) } : {}),
      serverVersionVector
    });

    if (newOps.length > 0) {
      this.broadcastOps(room.roomId, newOps, serverVersionVector, ws);
    }
  }

  private receiveOpPart(
    ws: CfWebSocket,
    room: RoomOpState,
    msg: Extract<ClientWsMessage, { type: 'sync:ops-part' }>
  ): void {
    if (msg.index === 0) {
      this.partialOps.set(ws, { opId: msg.opId, total: msg.total, text: '', bytes: 0, nextIndex: 0 });
    }
    const partial = this.partialOps.get(ws);
    if (
      !partial ||
      typeof msg.data !== 'string' ||
      msg.opId !== partial.opId ||
      msg.total !== partial.total ||
      msg.index !== partial.nextIndex
    ) {
      this.partialOps.delete(ws);
      sendJson(ws, { type: 'error', code: 'BAD_PART', message: 'Unexpected part of an op' });
      return;
    }
    partial.nextIndex += 1;
    const isLast = partial.nextIndex === partial.total;
    if (isLast) this.partialOps.delete(ws);
    // The remaining parts of a refused op are still taken, but not kept.
    if (partial.bytes > MAX_WORKER_OP_BYTES) return;

    partial.bytes += messageByteLength(msg.data);
    if (partial.bytes > MAX_WORKER_OP_BYTES) {
      partial.text = '';
      // Not an error message: clients would send the op again.
      sendJson(ws, {
        type: 'sync:ack',
        roomId: room.roomId,
        opIds: [],
        rejectedOpIds: [msg.opId],
        serverVersionVector: room.getVersionVector()
      });
      return;
    }
    partial.text += msg.data;
    if (!isLast) return;

    let op: unknown;
    try {
      op = JSON.parse(partial.text);
    } catch {
      sendJson(ws, { type: 'error', code: 'BAD_JSON', message: 'Failed to parse a reassembled op' });
      return;
    }
    this.storeOps(ws, room, [op]);
  }

  async fetch(request: Request): Promise<Response> {
    if (request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') {
      return new Response('Expected WebSocket upgrade', { status: 426 });
    }

    if (this.ctx.getWebSockets().length >= MAX_ROOM_CLIENTS) {
      return new Response('Room is full', { status: 429 });
    }

    const url = new URL(request.url);
    const roomId = sanitizeRoomId(url.searchParams.get('room') ?? DEFAULT_ROOM_ID);
    const replicaId = (url.searchParams.get('replica') ?? `anon-${Math.random().toString(36).slice(2, 8)}`).slice(
      0,
      MAX_REPLICA_ID_LENGTH
    );

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ replicaId, roomId, presence: null } satisfies SocketAttachment);

    return new Response(null, { status: 101, webSocket: client });
  }

  /** Counts a message against its budget. False when it must not be handled any further. */
  private isWithinRate(ws: CfWebSocket, isCursorUpdate: boolean): boolean {
    if (isCursorUpdate) {
      const limit = this.presenceLimiter.check(ws);
      if (limit.strikes >= MAX_DROPPED_PRESENCE) ws.close(1008, 'Rate limit exceeded');
      return limit.allowed;
    }
    const limit = this.rateLimiter.check(ws);
    if (limit.allowed) return true;
    sendJson(ws, {
      type: 'error',
      code: 'RATE_LIMITED',
      message: 'Rate limit exceeded'
    });
    if (limit.strikes >= MAX_RATE_LIMIT_STRIKES) {
      ws.close(1008, 'Rate limit exceeded');
    }
    return false;
  }

  async webSocketMessage(ws: CfWebSocket, message: string | ArrayBuffer): Promise<void> {
    const bytes = messageByteLength(message);
    if (bytes > MAX_WORKER_MESSAGE_BYTES) {
      sendJson(ws, {
        type: 'error',
        code: 'MESSAGE_TOO_LARGE',
        message: 'Message exceeds maximum allowed size'
      });
      ws.close(1009, 'Message too large');
      return;
    }

    let parsed: unknown;
    let isJson = true;
    try {
      parsed = JSON.parse(decodeMessage(message));
    } catch {
      isJson = false;
    }
    const isCursorUpdate =
      isObject(parsed) && parsed.type === 'presence:update' && bytes <= MAX_PRESENCE_MESSAGE_BYTES;
    if (!this.isWithinRate(ws, isCursorUpdate)) return;

    if (!isJson) {
      sendJson(ws, { type: 'error', code: 'BAD_JSON', message: 'Failed to parse JSON message' });
      return;
    }
    if (!isObject(parsed) || typeof parsed.type !== 'string') {
      sendJson(ws, { type: 'error', code: 'BAD_MESSAGE', message: 'Invalid message envelope' });
      return;
    }
    const msg = parsed as ClientWsMessage;

    if (msg.type === 'ping') {
      sendJson(ws, typeof msg.ts === 'number' ? { type: 'pong', ts: msg.ts } : { type: 'pong' });
      return;
    }

    const attachment = this.getAttachment(ws);
    const room = this.ensureRoom(attachment.roomId);

    switch (msg.type) {
      case 'sync:hello': {
        const nextReplicaId =
          typeof msg.replicaId === 'string' && msg.replicaId
            ? msg.replicaId.slice(0, MAX_REPLICA_ID_LENGTH)
            : attachment.replicaId;
        const { displayName, color } = isObject(msg.profile) ? msg.profile : {};
        const presence = toPresence(nextReplicaId, { displayName, color });
        ws.serializeAttachment({
          replicaId: nextReplicaId,
          roomId: room.roomId,
          presence
        } satisfies SocketAttachment);

        const clientVV = isObject(msg.versionVector) ? msg.versionVector : {};
        const clientKnown = new SeqRangeSet();
        if (isSeqRanges(msg.knownSeqs)) clientKnown.addAll(msg.knownSeqs);
        const missingOps = room.getOpsSince(clientVV, clientKnown);
        const knownSeqs = room.getSeqsBeyondVersionVector();
        const droppedSeqs = room.getDroppedSince(clientVV);

        sendJson(ws, {
          type: 'sync:welcome',
          roomId: room.roomId,
          serverVersionVector: room.getVersionVector(),
          ...(msg.acceptsRuns === true
            ? { missingOps: [], packedOps: Array.from(packRuns(groupByReplica(missingOps))) }
            : { missingOps }),
          ...(Object.keys(droppedSeqs).length > 0 ? { droppedSeqs } : {}),
          ...(Object.keys(knownSeqs).length > 0 ? { knownSeqs } : {}),
          maxOpBytes: MAX_WORKER_OP_BYTES,
          peers: this.collectPeers()
        });

        this.broadcastPresence(room.roomId, ws);
        break;
      }

      case 'sync:ops': {
        if (!Array.isArray(msg.ops)) {
          sendJson(ws, { type: 'error', code: 'BAD_OPS', message: 'ops must be an array' });
          return;
        }
        this.storeOps(ws, room, msg.ops);
        break;
      }

      case 'sync:ops-part': {
        this.receiveOpPart(ws, room, msg);
        break;
      }

      case 'presence:update': {
        if (isObject(msg.presence)) {
          const updated = toPresence(attachment.replicaId, msg.presence);
          ws.serializeAttachment({
            replicaId: attachment.replicaId,
            roomId: room.roomId,
            presence: updated
          } satisfies SocketAttachment);
          this.broadcastPresence(room.roomId, ws);
        }
        break;
      }

      default: {
        sendJson(ws, { type: 'error', code: 'UNKNOWN_TYPE', message: 'Unsupported message type' });
      }
    }
  }

  private handleDisconnect(ws: CfWebSocket): void {
    this.rateLimiter.remove(ws);
    this.presenceLimiter.remove(ws);
    this.partialOps.delete(ws);

    const closing = this.getAttachment(ws);
    ws.serializeAttachment({ replicaId: closing.replicaId, roomId: closing.roomId, presence: null });

    let stillConnected = false;
    for (const sock of this.ctx.getWebSockets()) {
      if (sock === ws) continue;
      if (this.getAttachment(sock).replicaId === closing.replicaId) {
        stillConnected = true;
        break;
      }
    }

    if (!stillConnected) {
      this.broadcastPresence(closing.roomId, ws);
    }
  }

  async webSocketClose(ws: CfWebSocket): Promise<void> {
    this.handleDisconnect(ws);
  }

  async webSocketError(ws: CfWebSocket): Promise<void> {
    this.handleDisconnect(ws);
  }
}
