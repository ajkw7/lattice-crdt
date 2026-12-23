import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { RoomStore } from '../src/server/room-store.js';
import type { CrdtOp } from '../src/shared/protocol/types.js';

function op(seq: number, title = `t${seq}`): CrdtOp {
  return {
    opId: `a:${seq}`,
    replicaId: 'a',
    seq,
    hlc: { wallTime: seq, counter: 0, nodeId: 'a' },
    type: 'doc:set-title',
    docId: 'd',
    title
  };
}

describe('RoomStore durability', () => {
  let dir: string;
  let file: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'lattice-store-'));
    file = join(dir, 'room.ndjson');
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  it.each([
    ['torn', JSON.stringify(op(2)).slice(0, 40), [1, 3]],
    ['complete but unterminated', JSON.stringify(op(2)), [1, 2, 3]]
  ])('keeps the next edit after a %s final line', (_name, tail, expected) => {
    writeFileSync(file, `${JSON.stringify(op(1))}\n${tail}`);
    new RoomStore(dir).appendOps('room', [op(3)]);
    const seqs = new RoomStore(dir).getAllOps('room').map((o) => o.seq);
    expect(seqs).toEqual(expected);
  });

  it('loads an existing log and does not rewrite it', () => {
    const log = `${JSON.stringify(op(1))}\r\n\n${JSON.stringify(op(2))}\nnot json\n${JSON.stringify(op(1))}\n`;
    writeFileSync(file, log);
    const store = new RoomStore(dir);
    expect(store.getAllOps('room')).toEqual([op(1), op(2)]);
    expect(store.getVersionVector('room')).toEqual({ a: 2 });
    store.appendOps('room', [op(3)]);
    expect(readFileSync(file, 'utf8')).toBe(`${log}${JSON.stringify(op(3))}\n`);
  });

  it('leaves memory unchanged when the write fails, so a retry is stored', () => {
    const store = new RoomStore(dir);
    mkdirSync(file);
    expect(() => store.appendOps('room', [op(1)])).toThrow();
    expect(store.getAllOps('room')).toEqual([]);
    expect(store.getVersionVector('room')).toEqual({});

    rmSync(file, { recursive: true });
    expect(store.appendOps('room', [op(1), op(1)])).toEqual([op(1)]);
    expect(new RoomStore(dir).getAllOps('room')).toEqual([op(1)]);
  });

  it('keeps rooms apart whose names differ only by case', () => {
    const names = ['room', 'Room', 'rOOm', 'ROOM'];
    const store = new RoomStore(dir);
    names.forEach((name, i) => store.appendOps(name, [op(i + 1, name)]));

    const files = readdirSync(dir).map((f) => f.toLowerCase());
    expect(new Set(files).size).toBe(names.length);
    const reloaded = new RoomStore(dir);
    names.forEach((name, i) => expect(reloaded.getAllOps(name)).toEqual([op(i + 1, name)]));
  });

  it.each([
    ['Room', 'room'],
    ['room', 'Room']
  ])('still uses an existing %s.ndjson and gives %s a file of its own', (existing, other) => {
    writeFileSync(join(dir, `${existing}.ndjson`), `${JSON.stringify(op(1))}\n`);
    const store = new RoomStore(dir);
    expect(store.getAllOps(existing)).toEqual([op(1)]);
    expect(store.getAllOps(other)).toEqual([]);
    store.appendOps(other, [op(5)]);
    store.appendOps(existing, [op(2)]);

    expect(readFileSync(join(dir, `${existing}.ndjson`), 'utf8')).toBe(`${JSON.stringify(op(1))}\n${JSON.stringify(op(2))}\n`);
    const reloaded = new RoomStore(dir);
    expect(reloaded.getAllOps(existing)).toEqual([op(1), op(2)]);
    expect(reloaded.getAllOps(other)).toEqual([op(5)]);
    expect(readdirSync(dir)).toHaveLength(2);
  });
});
