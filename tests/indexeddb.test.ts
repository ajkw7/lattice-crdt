import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { IndexedDBStorageAdapter } from '../src/client/storage/indexeddb.js';
import type { CrdtOp } from '../src/shared/protocol/types.js';

const op: CrdtOp = {
  opId: 'a:1',
  replicaId: 'a',
  seq: 1,
  hlc: { wallTime: 1, counter: 0, nodeId: 'a' },
  type: 'doc:set-title',
  docId: 'd',
  title: 't'
};

interface FakeTx {
  error: Error | null;
  oncomplete?: () => void;
  onerror?: () => void;
  onabort?: () => void;
  objectStore(): unknown;
}

/** Just enough of IndexedDB to make opens and transactions fail on demand. */
class FakeIndexedDb {
  opens = 0;
  failOpen = false;
  /** While true, opens stay pending until `finishOpen` is called. */
  holdOpen = false;
  finishOpen: () => void = () => undefined;
  outcome: 'complete' | 'abort' = 'complete';
  connections: Array<{ onclose?: () => void; onversionchange?: () => void; close: () => void; closed: boolean }> = [];

  open(): unknown {
    this.opens += 1;
    const request: Record<string, unknown> = { error: new Error('open refused') };
    const fail = this.failOpen;
    const finish = () => {
      if (!fail) request.result = this.connect();
      (request[fail ? 'onerror' : 'onsuccess'] as () => void)();
    };
    if (this.holdOpen) this.finishOpen = finish;
    else setTimeout(finish, 0);
    return request;
  }

  private connect(): unknown {
    const connection = {
      closed: false,
      close() {
        connection.closed = true;
      },
      transaction: (): FakeTx => {
        if (connection.closed) throw new Error('InvalidStateError');
        const makeRequest = (result: unknown) => {
          const request: { result: unknown; onsuccess?: () => void } = { result };
          setTimeout(() => request.onsuccess?.(), 0);
          return request;
        };
        const tx: FakeTx = {
          error: this.outcome === 'abort' ? new Error('QuotaExceededError') : null,
          objectStore: () => ({
            put: () => makeRequest(undefined),
            delete: () => makeRequest(undefined),
            get: () => makeRequest(undefined),
            index: () => ({ getAll: () => makeRequest([]), getAllKeys: () => makeRequest(['k']) })
          })
        };
        const outcome = this.outcome;
        // A quota failure at commit time fires abort only, without any error event.
        setTimeout(() => (outcome === 'abort' ? tx.onabort?.() : tx.oncomplete?.()), 10);
        return tx;
      }
    };
    this.connections.push(connection);
    return connection;
  }
}

function settle(promise: Promise<unknown>): Promise<string> {
  return Promise.race([
    promise.then(
      () => 'resolved',
      (err: Error) => err.message
    ),
    new Promise<string>((resolve) => setTimeout(() => resolve('still pending'), 300))
  ]);
}

describe('IndexedDBStorageAdapter failures', () => {
  let db: FakeIndexedDb;
  let storage: IndexedDBStorageAdapter;

  beforeEach(() => {
    db = new FakeIndexedDb();
    vi.stubGlobal('indexedDB', db);
    vi.stubGlobal('IDBKeyRange', { only: (v: unknown) => v, bound: (v: unknown) => v });
    storage = new IndexedDBStorageAdapter();
  });

  afterEach(() => vi.unstubAllGlobals());

  it('rejects every write whose transaction is aborted', async () => {
    db.outcome = 'abort';
    expect(await settle(storage.saveOps('ns', [op]))).toBe('QuotaExceededError');
    expect(await settle(storage.saveOutboxOps('ns', [op]))).toBe('QuotaExceededError');
    expect(await settle(storage.removeOutboxOps('ns', ['a:1']))).toBe('QuotaExceededError');
    expect(await settle(storage.clearNamespace('ns'))).toBe('QuotaExceededError');

    db.outcome = 'complete';
    expect(await settle(storage.saveOps('ns', [op]))).toBe('resolved');
    expect(await settle(storage.clearNamespace('ns'))).toBe('resolved');
  });

  it('opens the database again after a failed open', async () => {
    db.failOpen = true;
    expect(await settle(storage.saveOps('ns', [op]))).toBe('open refused');
    db.failOpen = false;
    expect(await settle(storage.saveOps('ns', [op]))).toBe('resolved');
    expect(db.opens).toBe(2);
  });

  it('gives up waiting for an open that takes too long, and uses it once it succeeds', async () => {
    db.holdOpen = true;
    storage = new IndexedDBStorageAdapter(30);
    expect(await settle(storage.saveOps('ns', [op]))).toBe('The local database did not open in time');
    expect(await settle(storage.loadAllOps('ns'))).toBe('The local database did not open in time');
    db.finishOpen();
    expect(await settle(storage.saveOps('ns', [op]))).toBe('resolved');
    expect(db.opens).toBe(1);
  });

  it('opens the database again after the browser closed the connection', async () => {
    await storage.saveOps('ns', [op]);
    db.connections[0].closed = true;
    db.connections[0].onclose?.();
    expect(await settle(storage.saveOps('ns', [op]))).toBe('resolved');
  });
});
