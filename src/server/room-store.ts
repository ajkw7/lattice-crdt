import {
  closeSync,
  existsSync,
  fstatSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  readSync,
  renameSync,
  rmSync,
  writeFileSync
} from 'node:fs';
import { dirname, join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { isSeqRanges, SeqRangeSet } from '../shared/protocol/seq-ranges.js';
import { computeMissingOps, seqsBeyond } from '../shared/protocol/sync-helpers.js';
import type { CrdtOp, SeqRanges, VersionVector } from '../shared/protocol/types.js';
import { compactOps, hasStandardId } from './compaction.js';
import { packOps, unpackLine } from './op-runs.js';

interface RoomState {
  roomId: string;
  /** Name of the room's log file; null until the room has one. */
  file: string | null;
  opLog: CrdtOp[];
  opsById: Map<string, CrdtOp>;
  versionVector: VersionVector;
  seenSeqByReplica: Map<string, Set<number>>;
  /** Ops that compaction dropped. The version vector covers them like stored ones. */
  dropped: SeqRangeSet;
  /** Ops stored since the last compaction. */
  opsSinceCompaction: number;
  /** Lines of the log that could not be read; compaction copies them. */
  unreadLines: string[];
}

/** First line of a compacted log. The ops follow, and new ones are appended after them. */
interface CompactionHeader {
  type: 'compacted';
  version: 1;
  dropped: SeqRanges;
  /** Number of ops written with the header, to tell them from those appended later. */
  kept: number;
}

function isCompactionHeader(value: unknown): value is CompactionHeader {
  const header = value as Partial<CompactionHeader> | null;
  return header?.type === 'compacted' && header.version === 1 && Number.isInteger(header.kept) && isSeqRanges(header.dropped);
}

function sanitizeRoomId(roomId: string): string {
  return roomId.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 80) || 'workspace-main';
}

const LOG_SUFFIX = '.ndjson';
const TEMP_SUFFIX = '.tmp';

/** A log is compacted once it gained this many ops, and half as many as compaction last kept. */
const DEFAULT_COMPACT_AFTER = 5000;

/**
 * Room names are case-sensitive but file names on Windows and macOS are not, so capitals
 * are written as `~` plus the lower-case letter. `~` cannot occur in a room name.
 */
function escapeRoomId(roomId: string): string {
  return roomId.replace(/[A-Z]/g, (letter) => `~${letter.toLowerCase()}`);
}

/** Older versions named files after the room without escaping; those names stay valid. */
function roomIdFromFile(file: string): string {
  const name = file.slice(0, -LOG_SUFFIX.length);
  return name.replace(/~([a-z])/g, (_match, letter: string) => letter.toUpperCase()).replace(/~$/, '');
}

/**
 * Appends complete lines. If a crash or a full disk left the file without a final
 * newline, one is added first so that the torn line cannot swallow the new ones.
 */
function appendLines(filePath: string, lines: readonly string[]): void {
  const fd = openSync(filePath, 'a+');
  try {
    const { size } = fstatSync(fd);
    const last = Buffer.alloc(1);
    const unterminated = size > 0 && readSync(fd, last, 0, 1, size - 1) === 1 && last[0] !== 0x0a;
    writeFileSync(fd, `${unterminated ? '\n' : ''}${lines.join('\n')}\n`, 'utf8');
  } finally {
    closeSync(fd);
  }
}

/**
 * Replaces a file in one step: after a crash at any point, the old or the new content is
 * there in full. A temp file left behind is ignored and overwritten by the next attempt.
 */
function replaceFile(filePath: string, lines: Iterable<string>): void {
  const tempPath = `${filePath}${TEMP_SUFFIX}`;
  try {
    const fd = openSync(tempPath, 'w');
    try {
      for (const line of lines) writeFileSync(fd, `${line}\n`, 'utf8');
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(tempPath, filePath);
  } catch (err) {
    rmSync(tempPath, { force: true });
    throw err;
  }
  // Windows cannot sync a directory. Without it a power cut may bring back the old, complete file.
  if (process.platform === 'win32') return;
  const dirFd = openSync(dirname(filePath), 'r');
  try {
    fsyncSync(dirFd);
  } finally {
    closeSync(dirFd);
  }
}

export class RoomStore {
  private readonly rooms = new Map<string, RoomState>();
  private readonly dataDir: string | null;
  private readonly compactAfter: number;

  constructor(dataDir: string | null = null, options: { compactAfter?: number } = {}) {
    this.dataDir = dataDir;
    this.compactAfter = options.compactAfter ?? DEFAULT_COMPACT_AFTER;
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
        file: null,
        opLog: [],
        opsById: new Map<string, CrdtOp>(),
        versionVector: {},
        seenSeqByReplica: new Map<string, Set<number>>(),
        dropped: new SeqRangeSet(),
        opsSinceCompaction: 0,
        unreadLines: []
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
    const files = readdirSync(this.dataDir).filter((f) => f.endsWith(LOG_SUFFIX));

    for (const file of files) {
      const roomId = roomIdFromFile(file);
      const room = this.getOrCreateRoom(roomId);
      if (room.roomId === roomId) room.file = file;
      const content = readFileSync(join(this.dataDir, file), 'utf8');
      const lines = content.split(/\r?\n/);

      for (const line of lines) {
        if (!line.trim()) continue;
        // A crash can leave a partial line.
        if (!this.loadLine(room, line)) room.unreadLines.push(line);
      }
      this.compactIfDue(room);
    }
  }

  private loadLine(room: RoomState, line: string): boolean {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      return false;
    }
    if (isCompactionHeader(parsed)) {
      room.opsSinceCompaction -= parsed.kept;
      room.dropped.addAll(parsed.dropped);
      for (const [replicaId, ranges] of Object.entries(parsed.dropped)) {
        for (const [from, to] of ranges) {
          for (let seq = from; seq <= to; seq++) this.advanceVersionVector(room, replicaId, seq);
        }
      }
      return true;
    }
    const ops = unpackLine(parsed);
    if (!ops) return false;
    for (const op of ops) {
      if (!this.isKnown(room, op)) this.addToMemory(room, op);
    }
    return true;
  }

  private addToMemory(room: RoomState, op: CrdtOp): void {
    room.opsById.set(op.opId, op);
    room.opLog.push(op);
    room.opsSinceCompaction += 1;
    this.advanceVersionVector(room, op.replicaId, op.seq);
  }

  private wasDropped(room: RoomState, op: CrdtOp): boolean {
    return hasStandardId(op) && room.dropped.has(op.replicaId, op.seq);
  }

  private isKnown(room: RoomState, op: CrdtOp): boolean {
    return room.opsById.has(op.opId) || this.wasDropped(room, op);
  }

  private compactIfDue(room: RoomState): void {
    const lastKept = room.opLog.length - room.opsSinceCompaction;
    if (room.opsSinceCompaction < Math.max(this.compactAfter, lastKept / 2)) return;
    try {
      this.compact(room);
    } catch (err) {
      // The log is still complete, so go on with it and try again after as many new ops.
      room.opsSinceCompaction = 0;
      console.warn(`Failed to compact room ${room.roomId}:`, err);
    }
  }

  private compact(room: RoomState): void {
    const { kept, dropped } = compactOps(room.opLog);
    const allDropped = new SeqRangeSet();
    allDropped.addAll(room.dropped.since());
    for (const op of dropped) allDropped.add(op.replicaId, op.seq);

    if (this.dataDir) {
      if (!room.file) return;
      const header: CompactionHeader = { type: 'compacted', version: 1, dropped: allDropped.since(), kept: kept.length };
      const lines = function* (): Generator<string> {
        yield JSON.stringify(header);
        yield* room.unreadLines;
        yield* packOps(kept);
      };
      replaceFile(join(this.dataDir, room.file), lines());
    }
    room.dropped = allDropped;
    room.opLog = kept;
    room.opsById = new Map(kept.map((op) => [op.opId, op]));
    room.opsSinceCompaction = 0;
  }

  /** Picks a name for a new log that no other room's log has, even where case is ignored. */
  private newFileName(roomId: string): string {
    const name = escapeRoomId(roomId);
    const taken = Array.from(this.rooms.values()).some(
      (room) => room.file?.toLowerCase() === `${name}${LOG_SUFFIX}`
    );
    // Only an unescaped file of an older version, such as Room.ndjson, can be in the way.
    return `${name}${taken ? '~' : ''}${LOG_SUFFIX}`;
  }

  /** Throws, with the room unchanged, when the ops cannot be written to disk. */
  appendOps(roomId: string, ops: readonly CrdtOp[]): CrdtOp[] {
    const room = this.getOrCreateRoom(roomId);
    const accepted = new Map<string, CrdtOp>();
    for (const op of ops) {
      if (!this.isKnown(room, op) && !accepted.has(op.opId)) {
        accepted.set(op.opId, op);
      }
    }
    const newOps = Array.from(accepted.values());

    if (newOps.length > 0 && this.dataDir) {
      const file = room.file ?? this.newFileName(room.roomId);
      appendLines(join(this.dataDir, file), newOps.map((op) => JSON.stringify(op)));
      room.file = file;
    }

    for (const op of newOps) this.addToMemory(room, op);
    if (newOps.length > 0) this.compactIfDue(room);
    return newOps;
  }

  /**
   * False when the room has no op with this id, or a different one. After compaction a dropped op
   * is recognised by its id only, and a deleted character without comparing its value. Clients
   * compact too, so either side may have the blank value.
   */
  hasExactOp(roomId: string, op: CrdtOp): boolean {
    const room = this.getOrCreateRoom(roomId);
    const stored = room.opsById.get(op.opId);
    if (!stored) return this.wasDropped(room, op);
    const blanked =
      stored.type === 'doc:text-insert' && op.type === stored.type && (stored.value === '' || op.value === '');
    return blanked ? isDeepStrictEqual({ ...stored, value: '' }, { ...op, value: '' }) : isDeepStrictEqual(stored, op);
  }

  getOpsSince(roomId: string, clientVV: VersionVector, known?: SeqRangeSet): CrdtOp[] {
    const room = this.getOrCreateRoom(roomId);
    return computeMissingOps(room.opLog, clientVV, known);
  }

  /** Seqs that are stored or dropped here although the room's version vector does not cover them. */
  getSeqsBeyondVersionVector(roomId: string): SeqRanges {
    const room = this.getOrCreateRoom(roomId);
    const seqs = seqsBeyond(room.opLog, room.versionVector);
    seqs.addAll(room.dropped.since(room.versionVector));
    return seqs.since();
  }

  /** Seqs in the server's version vector that the client lacks and that no longer exist as ops. */
  getDroppedSince(roomId: string, clientVV: VersionVector): SeqRanges {
    return this.getOrCreateRoom(roomId).dropped.since(clientVV);
  }

  getVersionVector(roomId: string): VersionVector {
    const room = this.getOrCreateRoom(roomId);
    return { ...room.versionVector };
  }

  getAllOps(roomId: string): CrdtOp[] {
    const room = this.getOrCreateRoom(roomId);
    return room.opLog.slice();
  }
}
