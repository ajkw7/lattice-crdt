import { describe, expect, it } from 'vitest';
import { compareHlc, formatHlc, HlcClock } from '../src/shared/crdt/hlc.js';

describe('HlcClock', () => {
  it('ticks monotonically even when wall clock goes backward', () => {
    const clock = new HlcClock('node-a');
    const t1 = clock.tick(1000);
    const t2 = clock.tick(900);
    const t3 = clock.tick(900);

    expect(compareHlc(t1, t2)).toBeLessThan(0);
    expect(compareHlc(t2, t3)).toBeLessThan(0);
    expect(t2.wallTime).toBe(1000);
    expect(t2.counter).toBe(1);
    expect(t3.counter).toBe(2);
  });

  it('advances ahead of remote clocks with higher wall time or counter', () => {
    const clock = new HlcClock('node-a');
    clock.tick(1000);

    const rAhead = { wallTime: 5000, counter: 4, nodeId: 'node-b' };
    const afterRemote = clock.receive(rAhead, 1200);
    expect(compareHlc(afterRemote, rAhead)).toBeGreaterThan(0);
    expect(afterRemote.wallTime).toBe(5000);
    expect(afterRemote.counter).toBe(5);

    const rSameWall = { wallTime: 5000, counter: 2, nodeId: 'node-c' };
    const afterSameWall = clock.receive(rSameWall, 4000);
    expect(afterSameWall.wallTime).toBe(5000);
    expect(afterSameWall.counter).toBe(6);
  });

  it('defines a strict total order breaking ties by nodeId', () => {
    const a = { wallTime: 100, counter: 2, nodeId: 'alpha' };
    const b = { wallTime: 100, counter: 2, nodeId: 'beta' };
    const c = { wallTime: 100, counter: 3, nodeId: 'alpha' };

    expect(compareHlc(a, b)).toBeLessThan(0);
    expect(compareHlc(b, a)).toBeGreaterThan(0);
    expect(compareHlc(a, c)).toBeLessThan(0);
    expect(compareHlc(b, c)).toBeLessThan(0);
    expect(compareHlc(a, a)).toBe(0);
    expect(formatHlc(a)).toContain('@alpha');
  });
});
