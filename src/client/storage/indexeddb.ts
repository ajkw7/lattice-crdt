import type { CrdtOp } from '../../shared/protocol/types.js';
import type { LocalMetadata, StorageAdapter } from './adapter.js';

const DB_NAME = 'lattice_db_v1';
const DB_VERSION = 1;
const STORE_OPS = 'ops';
const STORE_OUTBOX = 'outbox';
const STORE_META = 'meta';

interface StoredOpRecord {
  key: string;
  namespace: string;
  op: CrdtOp;
}

interface StoredMetaRecord {
  namespace: string;
  meta: LocalMetadata;
}

function recordKey(namespace: string, opId: string): string {
  return `${namespace}::${opId}`;
}

export class IndexedDBStorageAdapter implements StorageAdapter {
  private dbPromise: Promise<IDBDatabase> | null = null;

  private openDb(): Promise<IDBDatabase> {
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

      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error ?? new Error('Failed to open IndexedDB'));
    });

    return this.dbPromise;
  }

  private async getAllByNamespace<T>(storeName: string, namespace: string): Promise<T[]> {
    const db = await this.openDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(storeName, 'readonly');
      const store = tx.objectStore(storeName);
      const index = store.index('namespace');
      const req = index.getAll(IDBKeyRange.only(namespace));

      req.onsuccess = () => resolve((req.result as T[]) ?? []);
      req.onerror = () => reject(req.error ?? new Error(`IndexedDB read failed on ${storeName}`));
    });
  }

  async loadAllOps(namespace: string): Promise<CrdtOp[]> {
    const rows = await this.getAllByNamespace<StoredOpRecord>(STORE_OPS, namespace);
    return rows.map((row) => row.op);
  }

  async saveOps(namespace: string, ops: readonly CrdtOp[]): Promise<void> {
    if (ops.length === 0) return;
    const db = await this.openDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_OPS, 'readwrite');
      const store = tx.objectStore(STORE_OPS);
      for (const op of ops) {
        const record: StoredOpRecord = { key: recordKey(namespace, op.opId), namespace, op };
        store.put(record);
      }
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error ?? new Error('IndexedDB saveOps failed'));
    });
  }

  async loadOutbox(namespace: string): Promise<CrdtOp[]> {
    const rows = await this.getAllByNamespace<StoredOpRecord>(STORE_OUTBOX, namespace);
    return rows.map((row) => row.op);
  }

  async saveOutboxOps(namespace: string, ops: readonly CrdtOp[]): Promise<void> {
    if (ops.length === 0) return;
    const db = await this.openDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_OUTBOX, 'readwrite');
      const store = tx.objectStore(STORE_OUTBOX);
      for (const op of ops) {
        const record: StoredOpRecord = { key: recordKey(namespace, op.opId), namespace, op };
        store.put(record);
      }
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error ?? new Error('IndexedDB saveOutboxOps failed'));
    });
  }

  async removeOutboxOps(namespace: string, opIds: readonly string[]): Promise<void> {
    if (opIds.length === 0) return;
    const db = await this.openDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_OUTBOX, 'readwrite');
      const store = tx.objectStore(STORE_OUTBOX);
      for (const opId of opIds) {
        store.delete(recordKey(namespace, opId));
      }
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error ?? new Error('IndexedDB removeOutboxOps failed'));
    });
  }

  async loadMeta(namespace: string): Promise<LocalMetadata | null> {
    const db = await this.openDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_META, 'readonly');
      const req = tx.objectStore(STORE_META).get(namespace);
      req.onsuccess = () => {
        const row = req.result as StoredMetaRecord | undefined;
        resolve(row ? row.meta : null);
      };
      req.onerror = () => reject(req.error ?? new Error('IndexedDB loadMeta failed'));
    });
  }

  async saveMeta(namespace: string, meta: LocalMetadata): Promise<void> {
    const db = await this.openDb();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_META, 'readwrite');
      const record: StoredMetaRecord = { namespace, meta };
      tx.objectStore(STORE_META).put(record);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error ?? new Error('IndexedDB saveMeta failed'));
    });
  }

  async clearNamespace(namespace: string): Promise<void> {
    const db = await this.openDb();
    const deleteFromIndex = (store: IDBObjectStore): Promise<void> =>
      new Promise((resolve, reject) => {
        const index = store.index('namespace');
        const req = index.getAllKeys(IDBKeyRange.only(namespace));
        req.onsuccess = () => {
          for (const key of req.result) {
            store.delete(key);
          }
          resolve();
        };
        req.onerror = () => reject(req.error ?? new Error('IndexedDB clearNamespace failed'));
      });

    const tx = db.transaction([STORE_OPS, STORE_OUTBOX, STORE_META], 'readwrite');
    await Promise.all([
      deleteFromIndex(tx.objectStore(STORE_OPS)),
      deleteFromIndex(tx.objectStore(STORE_OUTBOX))
    ]);
    tx.objectStore(STORE_META).delete(namespace);

    return new Promise((resolve, reject) => {
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error ?? new Error('IndexedDB clearNamespace tx failed'));
    });
  }
}
