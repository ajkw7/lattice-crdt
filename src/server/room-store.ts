import { appendFileSync, existsSync, mkdirSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { computeMissingOps, isValidCrdtOp } from '../shared/protocol/sync-helpers.js';
import type { CrdtOp, VersionVector } from '../shared/protocol/types.js';

interface RoomState {
  roomId: string;
  opLog: CrdtOp[];
  opIds: Set<string>;
  versionVector: VersionVector;
  seenSeqByReplica: Map<string, Set<number>>;
}

function sanitizeRoomId(roomId: string): string {
  return roomId.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 80) || 'workspace-main';
}

export class RoomStore {
  private readonly rooms = new Map<string, RoomState>();
  private readonly dataDir: string | null;

  constructor(dataDir: string | null = null) {
    this.dataDir = dataDir;
    if (this.dataDir) {
      mkdirSync(this.dataDir, { recursive: true });
      this.loadFromDisk();
    }
  }

  private getOrCreateRoom(roomId: string): RoomState {
    const safeId = sanitizeRoomId(roomId);
    let room = this.rooms.get(safeId);
    if (!room) {
      room = {
        roomId: safeId,
        opLog: [],
        opIds: new Set<string>(),
        versionVector: {},
        seenSeqByReplica: new Map<string, Set<number>>()
      };
      this.rooms.set(safeId, room);
    }
    return room;
  }

  private advanceVersionVector(room: RoomState, replicaId: string, seq: number): void {
    const current = room.versionVector[replicaId] ?? 0;
    let seen = room.seenSeqByReplica.get(replicaId);
    if (!seen) {
      seen = new Set<number>();
      room.seenSeqByReplica.set(replicaId, seen);
    }
    seen.add(seq);

    let next = current;
    while (seen.has(next + 1)) {
      next += 1;
      seen.delete(next);
    }
    room.versionVector[replicaId] = next;
  }

  private loadFromDisk(): void {
    if (!this.dataDir || !existsSync(this.dataDir)) return;
    const files = readdirSync(this.dataDir).filter((f) => f.endsWith('.ndjson'));

    for (const file of files) {
      const roomId = file.slice(0, -'.ndjson'.length);
      const room = this.getOrCreateRoom(roomId);
      const content = readFileSync(join(this.dataDir, file), 'utf8');
      const lines = content.split(/\r?\n/);

      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          const parsed: unknown = JSON.parse(line);
          if (isValidCrdtOp(parsed) && !room.opIds.has(parsed.opId)) {
            room.opIds.add(parsed.opId);
            room.opLog.push(parsed);
            this.advanceVersionVector(room, parsed.replicaId, parsed.seq);
          }
        } catch {
          // Ignore trailing partial line after an abrupt crash
        }
      }
    }
  }

  appendOps(roomId: string, ops: readonly CrdtOp[]): CrdtOp[] {
    const room = this.getOrCreateRoom(roomId);
    const accepted: CrdtOp[] = [];

    for (const op of ops) {
      if (room.opIds.has(op.opId)) continue;
      room.opIds.add(op.opId);
      room.opLog.push(op);
      this.advanceVersionVector(room, op.replicaId, op.seq);
      accepted.push(op);
    }

    if (accepted.length > 0 && this.dataDir) {
      const filePath = join(this.dataDir, `${room.roomId}.ndjson`);
      const chunk = accepted.map((op) => JSON.stringify(op)).join('\n') + '\n';
      appendFileSync(filePath, chunk, 'utf8');
    }

    return accepted;
  }

  getOpsSince(roomId: string, clientVV: VersionVector): CrdtOp[] {
    const room = this.getOrCreateRoom(roomId);
    return computeMissingOps(room.opLog, clientVV);
  }

  getVersionVector(roomId: string): VersionVector {
    const room = this.getOrCreateRoom(roomId);
    return { ...room.versionVector };
  }

  getAllOps(roomId: string): CrdtOp[] {
    const room = this.getOrCreateRoom(roomId);
    return room.opLog.slice();
  }

  getRoomSummaries(): Array<{ roomId: string; opCount: number; versionVector: VersionVector }> {
    return Array.from(this.rooms.values()).map((room) => ({
      roomId: room.roomId,
      opCount: room.opLog.length,
      versionVector: { ...room.versionVector }
    }));
  }
}
