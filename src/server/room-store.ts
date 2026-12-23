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
import { isSeqRanges, SeqRangeSet } from '../shared/protocol/seq-ranges.js';
import type { CrdtOp, SeqRanges, VersionVector } from '../shared/protocol/types.js';
import { DEFAULT_COMPACT_AFTER, RoomOpState, sanitizeRoomId } from '../shared/sync/room-state.js';
import { packOps, unpackLine } from './op-runs.js';

interface RoomRecord {
  state: RoomOpState;
  /** Name of the room's log file; null until the room has one. */
  file: string | null;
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

const LOG_SUFFIX = '.ndjson';
const TEMP_SUFFIX = '.tmp';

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
  private readonly rooms = new Map<string, RoomRecord>();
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

  private getOrCreateRoom(roomId: string): RoomRecord {
    const safeId = sanitizeRoomId(roomId);
    let room = this.rooms.get(safeId);
    if (!room) {
      room = {
        state: new RoomOpState(safeId),
        file: null,
        unreadLines: []
      };
      this.rooms.set(safeId, room);
    }
    return room;
  }

  private loadFromDisk(): void {
    if (!this.dataDir || !existsSync(this.dataDir)) return;
    const files = readdirSync(this.dataDir).filter((f) => f.endsWith(LOG_SUFFIX));

    for (const file of files) {
      const roomId = roomIdFromFile(file);
      const room = this.getOrCreateRoom(roomId);
      if (room.state.roomId === roomId) room.file = file;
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

  private loadLine(room: RoomRecord, line: string): boolean {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      return false;
    }
    if (isCompactionHeader(parsed)) {
      room.state.opsSinceCompaction -= parsed.kept;
      room.state.addDroppedRanges(parsed.dropped);
      return true;
    }
    const ops = unpackLine(parsed);
    if (!ops) return false;
    room.state.appendOps(ops);
    return true;
  }

  private compactIfDue(room: RoomRecord): void {
    if (!room.state.shouldCompact(this.compactAfter)) return;
    try {
      this.compact(room);
    } catch (err) {
      // The log is still complete, so go on with it and try again after as many new ops.
      room.state.opsSinceCompaction = 0;
      console.warn(`Failed to compact room ${room.state.roomId}:`, err);
    }
  }

  private compact(room: RoomRecord): void {
    const snapshot = room.state.planCompaction();

    if (this.dataDir) {
      if (!room.file) return;
      const header: CompactionHeader = {
        type: 'compacted',
        version: 1,
        dropped: snapshot.dropped,
        kept: snapshot.kept.length
      };
      const lines = function* (): Generator<string> {
        yield JSON.stringify(header);
        yield* room.unreadLines;
        yield* packOps(snapshot.kept);
      };
      replaceFile(join(this.dataDir, room.file), lines());
    }
    room.state.applyCompaction(snapshot);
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
    const newOps = room.state.dedupeNewOps(ops);

    if (newOps.length > 0 && this.dataDir) {
      const file = room.file ?? this.newFileName(room.state.roomId);
      appendLines(join(this.dataDir, file), newOps.map((op) => JSON.stringify(op)));
      room.file = file;
    }

    for (const op of newOps) room.state.addToMemory(op);
    if (newOps.length > 0) this.compactIfDue(room);
    return newOps;
  }

  hasExactOp(roomId: string, op: CrdtOp): boolean {
    return this.getOrCreateRoom(roomId).state.hasExactOp(op);
  }

  getOpsSince(roomId: string, clientVV: VersionVector, known?: SeqRangeSet): CrdtOp[] {
    return this.getOrCreateRoom(roomId).state.getOpsSince(clientVV, known);
  }

  getSeqsBeyondVersionVector(roomId: string): SeqRanges {
    return this.getOrCreateRoom(roomId).state.getSeqsBeyondVersionVector();
  }

  getDroppedSince(roomId: string, clientVV: VersionVector): SeqRanges {
    return this.getOrCreateRoom(roomId).state.getDroppedSince(clientVV);
  }

  getVersionVector(roomId: string): VersionVector {
    return this.getOrCreateRoom(roomId).state.getVersionVector();
  }

  getAllOps(roomId: string): CrdtOp[] {
    return this.getOrCreateRoom(roomId).state.getAllOps();
  }
}
