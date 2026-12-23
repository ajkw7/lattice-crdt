import { packOps, unpackLine } from '../../shared/protocol/op-runs.js';
import type { CrdtOp, SeqRanges } from '../../shared/protocol/types.js';
import { planCompaction, type FreeReplicaId, type LocalMetadata, type StorageAdapter } from './adapter.js';

const DB_NAME = 'lattice_db_v1';
const DB_VERSION = 1;
const STORE_OPS = 'ops';
const STORE_OUTBOX = 'outbox';
const STORE_META = 'meta';
const DEFAULT_OPEN_TIMEOUT_MS = 5000;

interface StoredOpRecord {
  key: string;
  namespace: string;
  op: CrdtOp;
}

interface StoredMetaRecord {
  namespace: string;
  meta: LocalMetadata;
}

/**
 * Free replica ids are records of their own in the meta store, because a new store would need a
 * database upgrade, which open tabs can block. Array keys never clash with the namespace strings.
 */
interface StoredFreeId extends FreeReplicaId {
  namespace: [typeof FREE_ID_KEY, string, string];
}
const FREE_ID_KEY = 'free-replica-id';

function freeIdRange(namespace: string): IDBKeyRange {
  return IDBKeyRange.bound([FREE_ID_KEY, namespace], [FREE_ID_KEY, namespace, []]);
}

/**
 * A compacted log: record 0 holds the dropped seqs, the others hold the kept ops in the line format
 * of the server's room files. They are in the ops store next to the ops stored since, one record
 * each. The array in `namespace` hides them from older versions, which then get what they miss from
 * the server.
 */
interface PackedHeader {
  key: [typeof PACKED_KEY, string, 0];
  namespace: [typeof PACKED_KEY, string];
  dropped: SeqRanges;
}
interface PackedLines {
  key: [typeof PACKED_KEY, string, number];
  namespace: [typeof PACKED_KEY, string];
  lines: string[];
}
const PACKED_KEY = 'packed-log';
/** Browsers limit the size of one record; a longer line gets a record of its own. */
const PACKED_RECORD_CHARS = 1_000_000;

function packedRange(namespace: string): IDBKeyRange {
  return IDBKeyRange.bound([PACKED_KEY, namespace], [PACKED_KEY, namespace, []]);
}

function* packedRecords(namespace: string, lines: Iterable<string>): Generator<PackedLines> {
  let index = 1;
  let batch: string[] = [];
  let chars = 0;
  const record = (): PackedLines => ({
    key: [PACKED_KEY, namespace, index++],
    namespace: [PACKED_KEY, namespace],
    lines: batch
  });
  for (const line of lines) {
    if (batch.length > 0 && chars + line.length > PACKED_RECORD_CHARS) {
      yield record();
      batch = [];
      chars = 0;
    }
    batch.push(line);
    chars += line.length;
  }
  if (batch.length > 0) yield record();
}

/** Reads packed records; lines that are damaged or from a newer version are returned as they are. */
function readPacked(records: ReadonlyArray<PackedHeader | PackedLines>): {
  ops: CrdtOp[];
  dropped: SeqRanges;
  unreadLines: string[];
} {
  const ops: CrdtOp[] = [];
  const unreadLines: string[] = [];
  let dropped: SeqRanges = {};
  for (const record of records) {
    if ('dropped' in record) {
      dropped = record.dropped;
      continue;
    }
    for (const line of record.lines) {
      const unpacked = parseLine(line);
      if (!unpacked) unreadLines.push(line);
      else for (const op of unpacked) ops.push(op);
    }
  }
  return { ops, dropped, unreadLines };
}

function parseLine(line: string): CrdtOp[] | null {
  try {
    return unpackLine(JSON.parse(line));
  } catch {
    return null;
  }
}

function recordKey(namespace: string, opId: string): string {
  return `${namespace}::${opId}`;
}

export class IndexedDBStorageAdapter implements StorageAdapter {
  private dbPromise: Promise<IDBDatabase> | null = null;

  constructor(private readonly openTimeoutMs = DEFAULT_OPEN_TIMEOUT_MS) {}

  /**
   * Browsers sometimes never answer an open request. Callers then get an error, so the app can
   * go on in memory. The request stays pending, and a later call uses it if it succeeds after all.
   */
  private async openDb(): Promise<IDBDatabase> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(
        () => reject(new Error('The local database did not open in time')),
        this.openTimeoutMs
      );
    });
    try {
      return await Promise.race([this.requestDb(), timeout]);
    } finally {
      clearTimeout(timer);
    }
  }

  private requestDb(): Promise<IDBDatabase> {
    if (this.dbPromise) return this.dbPromise;

    this.dbPromise = new Promise((resolve, reject) => {
      const request = indexedDB.open(DB_NAME, DB_VERSION);

      request.onupgradeneeded = () => {
        const db = request.result;
        if (!db.objectStoreNames.contains(STORE_OPS)) {
          const opsStore = db.createObjectStore(STORE_OPS, { keyPath: 'key' });
          opsStore.createIndex('namespace', 'namespace', { unique: false });
        }
        if (!db.objectStoreNames.contains(STORE_OUTBOX)) {
          const outboxStore = db.createObjectStore(STORE_OUTBOX, { keyPath: 'key' });
          outboxStore.createIndex('namespace', 'namespace', { unique: false });
        }
        if (!db.objectStoreNames.contains(STORE_META)) {
          db.createObjectStore(STORE_META, { keyPath: 'namespace' });
        }
      };

      request.onsuccess = () => {
        const db = request.result;
        // Browsers close connections on their own, for example when site data is cleared.
        db.onclose = () => this.forgetDb();
        db.onversionchange = () => {
          db.close();
          this.forgetDb();
        };
        resolve(db);
      };
      request.onerror = () => {
        this.forgetDb();
        reject(request.error ?? new Error('Failed to open IndexedDB'));
      };
    });

    return this.dbPromise;
  }

  /** Makes the next call open the database again. */
  private forgetDb(): void {
    this.dbPromise = null;
  }

  /**
   * Runs one transaction and resolves with the request's result once it has completed.
   * A full disk or quota may only show up as an abort, without any error event.
   */
  private async run<T>(
    stores: string | string[],
    mode: IDBTransactionMode,
    name: string,
    work: (tx: IDBTransaction) => IDBRequest<T> | void,
    options?: IDBTransactionOptions
  ): Promise<T | undefined> {
    const db = await this.openDb();
    return new Promise((resolve, reject) => {
      let tx: IDBTransaction;
      try {
        tx = db.transaction(stores, mode, options);
      } catch (err) {
        this.forgetDb();
        throw err;
      }
      const fail = () => reject(tx.error ?? new Error(`IndexedDB ${name} failed`));
      tx.onerror = fail;
      tx.onabort = fail;
      const request = work(tx);
      tx.oncomplete = () => resolve(request ? request.result : undefined);
    });
  }

  private async getAllByNamespace<T>(storeName: string, namespace: string): Promise<T[]> {
    const rows = await this.run<T[]>(storeName, 'readonly', `read of ${storeName}`, (tx) =>
      tx.objectStore(storeName).index('namespace').getAll(IDBKeyRange.only(namespace))
    );
    return rows ?? [];
  }

  private async putOps(storeName: string, name: string, namespace: string, ops: readonly CrdtOp[]): Promise<void> {
    if (ops.length === 0) return;
    await this.run(storeName, 'readwrite', name, (tx) => {
      const store = tx.objectStore(storeName);
      for (const op of ops) {
        const record: StoredOpRecord = { key: recordKey(namespace, op.opId), namespace, op };
        store.put(record);
      }
    });
  }

  async loadAllOps(namespace: string): Promise<CrdtOp[]> {
    let packed!: IDBRequest<Array<PackedHeader | PackedLines>>;
    // One transaction, so that a compaction by another tab is seen in full or not at all.
    const rows = await this.run<StoredOpRecord[]>(STORE_OPS, 'readonly', 'loadAllOps', (tx) => {
      const index = tx.objectStore(STORE_OPS).index('namespace');
      packed = index.getAll(IDBKeyRange.only([PACKED_KEY, namespace]));
      return index.getAll(IDBKeyRange.only(namespace));
    });
    return readPacked(packed.result).ops.concat((rows ?? []).map((row) => row.op));
  }

  async loadDroppedSeqs(namespace: string): Promise<SeqRanges> {
    const header = await this.run<PackedHeader | undefined>(STORE_OPS, 'readonly', 'loadDroppedSeqs', (tx) =>
      tx.objectStore(STORE_OPS).get([PACKED_KEY, namespace, 0])
    );
    return header?.dropped ?? {};
  }

  /**
   * Everything happens in one transaction: writes of other tabs wait for it, and when a tab is
   * closed, crashes or runs out of space halfway, the browser restores the log as it was.
   */
  async compactLog(namespace: string, isAcknowledged: (op: CrdtOp) => boolean, minOps: number): Promise<boolean> {
    let compacted = false;
    let error: unknown;
    const work = (tx: IDBTransaction) => {
      const store = tx.objectStore(STORE_OPS);
      const index = store.index('namespace');
      const compact = (
        records: Array<PackedHeader | PackedLines>,
        rows: StoredOpRecord[],
        outboxKeys: Set<IDBValidKey>
      ) => {
        const { ops, dropped, unreadLines } = readPacked(records);
        const isInOutbox = (op: CrdtOp) => outboxKeys.has(recordKey(namespace, op.opId));
        const plan = planCompaction(
          { packed: ops, dropped, loose: rows.map((row) => row.op), isInOutbox },
          isAcknowledged,
          minOps
        );
        if (!plan) return;
        store.delete(packedRange(namespace));
        for (const op of plan.absorbed) store.delete(recordKey(namespace, op.opId));
        const header: PackedHeader = {
          key: [PACKED_KEY, namespace, 0],
          namespace: [PACKED_KEY, namespace],
          dropped: plan.dropped
        };
        store.put(header);
        const lines = function* (): Generator<string> {
          yield* unreadLines;
          yield* packOps(plan.packed);
        };
        for (const record of packedRecords(namespace, lines())) store.put(record);
        compacted = true;
      };

      const count = index.count(IDBKeyRange.only(namespace));
      count.onsuccess = () => {
        if (count.result < minOps) return;
        const packed = index.getAll(IDBKeyRange.only([PACKED_KEY, namespace]));
        const loose = index.getAll(IDBKeyRange.only(namespace));
        const outbox = tx.objectStore(STORE_OUTBOX).index('namespace').getAllKeys(IDBKeyRange.only(namespace));
        // Requests are answered in order, so the other two have their results by now.
        outbox.onsuccess = () => {
          try {
            compact(packed.result, loose.result, new Set(outbox.result));
          } catch (err) {
            error = err;
            tx.abort();
          }
        };
      };
    };
    try {
      // Strict: the originals are deleted, so the packed copy has to be on the disk.
      await this.run([STORE_OPS, STORE_OUTBOX], 'readwrite', 'compactLog', work, { durability: 'strict' });
    } catch (err) {
      throw error ?? err;
    }
    return compacted;
  }

  async saveOps(namespace: string, ops: readonly CrdtOp[]): Promise<void> {
    await this.putOps(STORE_OPS, 'saveOps', namespace, ops);
  }

  async loadOutbox(namespace: string): Promise<CrdtOp[]> {
    const rows = await this.getAllByNamespace<StoredOpRecord>(STORE_OUTBOX, namespace);
    return rows.map((row) => row.op);
  }

  async saveOutboxOps(namespace: string, ops: readonly CrdtOp[]): Promise<void> {
    await this.putOps(STORE_OUTBOX, 'saveOutboxOps', namespace, ops);
  }

  async removeOutboxOps(namespace: string, opIds: readonly string[]): Promise<void> {
    if (opIds.length === 0) return;
    await this.run(STORE_OUTBOX, 'readwrite', 'removeOutboxOps', (tx) => {
      const store = tx.objectStore(STORE_OUTBOX);
      for (const opId of opIds) {
        store.delete(recordKey(namespace, opId));
      }
    });
  }

  async loadMeta(namespace: string): Promise<LocalMetadata | null> {
    const row = await this.run<StoredMetaRecord | undefined>(STORE_META, 'readonly', 'loadMeta', (tx) =>
      tx.objectStore(STORE_META).get(namespace)
    );
    return row ? row.meta : null;
  }

  async saveMeta(namespace: string, meta: LocalMetadata): Promise<void> {
    await this.run(STORE_META, 'readwrite', 'saveMeta', (tx) => {
      const record: StoredMetaRecord = { namespace, meta };
      tx.objectStore(STORE_META).put(record);
    });
  }

  async clearNamespace(namespace: string): Promise<void> {
    await this.run([STORE_OPS, STORE_OUTBOX, STORE_META], 'readwrite', 'clearNamespace', (tx) => {
      for (const storeName of [STORE_OPS, STORE_OUTBOX]) {
        const store = tx.objectStore(storeName);
        const keys = store.index('namespace').getAllKeys(IDBKeyRange.only(namespace));
        keys.onsuccess = () => {
          for (const key of keys.result) {
            store.delete(key);
          }
        };
      }
      tx.objectStore(STORE_OPS).delete(packedRange(namespace));
      tx.objectStore(STORE_META).delete(namespace);
      tx.objectStore(STORE_META).delete(freeIdRange(namespace));
    });
  }

  async freeReplicaId(namespace: string, free: FreeReplicaId): Promise<void> {
    await this.run(STORE_META, 'readwrite', 'freeReplicaId', (tx) => {
      const record: StoredFreeId = { ...free, namespace: [FREE_ID_KEY, namespace, free.replicaId] };
      tx.objectStore(STORE_META).put(record);
      // The page is closing and may not live to see the request succeed.
      tx.commit();
    });
  }

  async takeReplicaId(namespace: string): Promise<FreeReplicaId | null> {
    let taken: FreeReplicaId | null = null;
    // Strict: if a crash brought the record back, a later tab would use the same seqs again.
    await this.run(
      STORE_META,
      'readwrite',
      'takeReplicaId',
      (tx) => {
        const store = tx.objectStore(STORE_META);
        const request = store.openCursor(freeIdRange(namespace));
        request.onsuccess = () => {
          const cursor = request.result;
          if (!cursor) return;
          const { replicaId, lastSeq } = cursor.value as StoredFreeId;
          taken = { replicaId, lastSeq };
          cursor.delete();
        };
      },
      { durability: 'strict' }
    );
    return taken;
  }
}
